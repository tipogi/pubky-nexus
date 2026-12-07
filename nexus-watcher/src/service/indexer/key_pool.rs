use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use nexus_common::db::{fetch_all_rows_from_graph, queries, GraphResult};
use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::WatcherConfig;
use pubky::PublicKey;
use pubky_social_specs::PubkyId;
use tokio::sync::watch::{self, Receiver};
use tokio::sync::{Mutex, Semaphore, SemaphorePermit};
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use super::key_pass::{
    keys_with_cursors, run_passes, unfinished_keys, KeyOutcome, KeyPass, PlannedKey,
    StopsRunOnPanic,
};
use super::stop_signal::StopSignal;
use super::{run_on_own_task, RunError, RunOutcome};
use crate::errors::EventProcessorError;
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::homeserver::HomeserverClient;
use crate::service::runner::{order_unfinished_first, UserNotFoundBackoff};
use crate::service::{WritePermits, KEY_BASED_RUN_BUDGET, KEY_BASED_SLOW_RUN_MARGIN};

/// The watcher's indexing: every bound key read from one pool, each on the homeserver it is
/// hosted on. There is no loop per homeserver, and a key on the primary homeserver is read
/// by the same code as a key on any other.
///
/// Each call of [`Self::run`] is one **cycle**:
///
/// 1. **Plan.** One graph read returns every key with its homeserver, and the cursor of
///    each (key, homeserver) pair is read from Redis. See [`Self::plan`].
/// 2. **Pool.** Each key gets its pass on a tokio task of its own, up to
///    [`WatcherConfig::key_pool_concurrency`] keys in progress at once. A key starts when
///    another one ends.
/// 3. **A key's pass.** One `/events-stream` request to the key's homeserver, of which at
///    most [`WatcherConfig::hs_request_concurrency`] are in flight per homeserver. With no
///    events the pass ends there; with events it is [`KeyPass::settle`].
/// 4. **A homeserver fails.** The homeserver is marked down for the cycle
///    ([`CycleHomeserver::mark_down`]) and only its keys leave it: see [`Self::key_pass`].
///    Keys of other homeservers go on.
/// 5. **End.** The cycle waits for every task, and never aborts one. The keys it did not
///    finish come first in the next cycle.
///
/// A cycle has one time budget ([`KEY_BASED_RUN_BUDGET`]). Once it is spent no key starts,
/// the keys handling events finish the event they are on and write their cursor, and the
/// next cycle starts with the keys left. A spent budget is not a failure.
///
/// Order between two keys' events is not kept: a reply, tag or follow handled before its
/// target goes to the retry queue as a missing dependency.
pub(crate) struct KeyPool {
    /// A key's pass, shared by every key of every cycle
    pass: Arc<KeyPass>,

    /// The configured primary homeserver: always selected by the plan, whatever
    /// [`Self::monitored_homeservers_limit`] is
    primary_homeserver: PubkyId,

    /// See [`WatcherConfig::monitored_homeservers_limit`]
    monitored_homeservers_limit: usize,

    /// HS PKs that must never be indexed. The plan leaves their keys out, and a key's
    /// pass checks its own homeserver again before its request.
    hs_blacklist: HsBlacklist,

    /// See [`WatcherConfig::key_pool_concurrency`]
    key_concurrency: usize,

    /// See [`WatcherConfig::hs_request_concurrency`]
    hs_request_concurrency: usize,

    /// The keys the last cycle left unfinished, in the order the next one takes them: one
    /// list for the pool. Kept in memory only: after a restart, a cycle starts from the
    /// first key.
    unfinished: Mutex<Vec<String>>,

    shutdown_rx: Receiver<bool>,
}

/// A homeserver in one cycle: what the keys read on it share. Dropped when the cycle ends.
struct CycleHomeserver {
    id: PubkyId,

    /// The places for `/events-stream` requests in flight on this homeserver
    request_slots: Semaphore,

    /// Set once one of its events requests shows the homeserver is failing
    /// ([`EventProcessorError::is_homeserver_failure`]). A channel, so every key waiting on
    /// the homeserver is woken at once.
    down: watch::Sender<bool>,
}

impl CycleHomeserver {
    fn new(id: PubkyId, request_concurrency: usize) -> Self {
        Self {
            id,
            request_slots: Semaphore::new(request_concurrency.max(1)),
            down: watch::channel(false).0,
        }
    }

    /// Waits for a place among the requests in flight on this homeserver. The place is
    /// given back when the permit is dropped.
    async fn request_slot(&self) -> Option<SemaphorePermit<'_>> {
        // Acquiring fails only on a closed semaphore, and this one is never closed
        self.request_slots.acquire().await.ok()
    }

    /// Marks the homeserver down for the cycle after `err`, the failure of one of its
    /// events requests, and wakes its keys that wait on it. Logs the line that names the
    /// homeserver once: a homeserver already marked stays as it is.
    fn mark_down(&self, err: &EventProcessorError) {
        let already_down = self.down.send_replace(true);
        if already_down {
            return;
        }

        warn!(
            homeserver = %self.id, action = "mark_hs_down", ?err,
            "Homeserver marked down for this cycle; its keys not read yet are left to a later one",
        );
    }

    /// Whether the homeserver was marked down in this cycle.
    fn is_down(&self) -> bool {
        *self.down.borrow()
    }

    /// Resolves once the homeserver is marked down, at once if it already is. Any number
    /// of keys may wait on it.
    async fn marked_down(&self) {
        let mut down_rx = self.down.subscribe();
        // The sender is `self.down`, so the channel is open while this waits
        let _ = down_rx.wait_for(|down| *down).await;
    }
}

/// A cycle's plan: its keys, in the order they start, and the homeservers they are read on.
struct Plan {
    keys: Vec<PoolKey>,
    homeservers: Vec<Arc<CycleHomeserver>>,
}

/// A key of a cycle's plan, with what it shares with the other keys of its homeserver.
#[derive(Clone)]
struct PoolKey {
    planned: PlannedKey,
    homeserver: Arc<CycleHomeserver>,
}

/// How a key's pass in a cycle went.
struct KeyReport {
    pk: PublicKey,
    /// How the pass ended. `None` when the key was not read: the cycle stopped or its
    /// homeserver was marked down before the homeserver answered, or its request failed
    /// with the error that marks the homeserver down.
    outcome: Option<KeyOutcome>,
    /// How many events the homeserver answered the key's request with. `None` when it gave
    /// no such answer.
    events: Option<usize>,
    /// Whether the key was left because its homeserver was marked down: before its
    /// request, or while it waited for the answer
    skipped_for_down_homeserver: bool,
}

impl KeyReport {
    fn not_read(pk: PublicKey) -> Self {
        Self {
            pk,
            outcome: None,
            events: None,
            skipped_for_down_homeserver: false,
        }
    }
}

/// What a cycle did: the counts of its log line, and the keys it left unfinished.
struct CycleSummary {
    keys_planned: usize,
    /// Keys whose homeserver answered their request, with events or with none
    keys_read: usize,
    keys_with_events: usize,
    /// Keys left unread because their homeserver was marked down
    keys_skipped_down: usize,
    homeservers_marked_down: usize,
    /// The keys the cycle did not finish, in the order the next one takes them
    unfinished: Vec<String>,
}

impl CycleSummary {
    fn of(plan: &Plan, reports: Vec<KeyReport>) -> Self {
        let keys_read = reports.iter().filter(|key| key.events.is_some()).count();
        let keys_with_events = reports
            .iter()
            .filter(|key| key.events.is_some_and(|events| events > 0))
            .count();
        let keys_skipped_down = reports
            .iter()
            .filter(|key| key.skipped_for_down_homeserver)
            .count();
        let homeservers_marked_down = plan
            .homeservers
            .iter()
            .filter(|homeserver| homeserver.is_down())
            .count();
        let outcome_of: HashMap<PublicKey, KeyOutcome> = reports
            .into_iter()
            .filter_map(|key| Some((key.pk, key.outcome?)))
            .collect();

        Self {
            keys_planned: plan.keys.len(),
            keys_read,
            keys_with_events,
            keys_skipped_down,
            homeservers_marked_down,
            unfinished: unfinished_keys(plan.keys.iter().map(|key| &key.planned.pk), &outcome_of),
        }
    }

    /// Logs the cycle's one line.
    fn log(&self, duration: Duration) {
        info!(
            keys_planned = self.keys_planned,
            keys_read = self.keys_read,
            keys_with_events = self.keys_with_events,
            keys_skipped_down = self.keys_skipped_down,
            keys_unfinished = self.unfinished.len(),
            homeservers_marked_down = self.homeservers_marked_down,
            duration_ms = duration.as_millis(),
            "Cycle ended",
        );
    }
}

impl KeyPool {
    /// Creates the pool as `config` asks, sharing the given client, handler, scheduler and
    /// write permits
    pub(crate) fn new(
        config: &WatcherConfig,
        client: Arc<dyn HomeserverClient>,
        event_handler: Arc<dyn EventHandler>,
        retry_scheduler: Arc<RetryScheduler>,
        write_permits: WritePermits,
        shutdown_rx: Receiver<bool>,
    ) -> Self {
        let pass = KeyPass {
            limit: config.key_based_events_limit,
            write_permits,
            event_handler,
            client,
            user_not_found_backoff: Arc::new(UserNotFoundBackoff::default()),
            retry_scheduler,
        };

        Self {
            pass: Arc::new(pass),
            primary_homeserver: config.homeserver.clone(),
            monitored_homeservers_limit: config.monitored_homeservers_limit,
            hs_blacklist: HsBlacklist::from_config(&config.stack),
            key_concurrency: usize::from(config.key_pool_concurrency),
            hs_request_concurrency: usize::from(config.hs_request_concurrency),
            unfinished: Mutex::new(Vec::new()),
            shutdown_rx,
        }
    }

    /// Runs one cycle on its own task, and waits for it to end: see [`run_on_own_task`].
    /// The span names no homeserver: a cycle reads the keys of every homeserver.
    ///
    /// A cycle that spent its budget is not an error: it read what it had time for, and
    /// the next one starts with the keys it left.
    pub(crate) async fn run(self: Arc<Self>) -> Result<(), RunError> {
        let slow_run_threshold = KEY_BASED_RUN_BUDGET + KEY_BASED_SLOW_RUN_MARGIN;
        let cycle = run_on_own_task("KeyPool", None, slow_run_threshold, self.cycle()).await;

        match cycle {
            Err(RunError::BudgetSpent) => Ok(()),
            ended => ended,
        }
    }

    /// One cycle: plans the keys, gives each its pass, waits for every pass, and records
    /// the keys left unfinished. Logs one line with what it did.
    async fn cycle(self: Arc<Self>) -> Result<RunOutcome, EventProcessorError> {
        let started = Instant::now();
        let stop = Arc::new(StopSignal::new(
            self.shutdown_rx.clone(),
            KEY_BASED_RUN_BUDGET,
        ));

        let plan = self
            .plan()
            .await
            .inspect_err(|e| error!(error = ?e, "Failed to plan the cycle"))?;

        let reports = run_passes(
            plan.keys.iter().cloned(),
            self.key_concurrency,
            &stop,
            |key| {
                let (pool, stop) = (self.clone(), stop.clone());
                async move { pool.key_pass(key, &stop).await }
            },
        )
        .await;

        let summary = CycleSummary::of(&plan, reports);
        if stop.budget_spent() {
            info!(
                action = "stop_cycle",
                budget_secs = KEY_BASED_RUN_BUDGET.as_secs(),
                keys_left = summary.unfinished.len(),
                "Cycle budget spent; the next cycle starts with the keys left",
            );
        }
        summary.log(started.elapsed());
        *self.unfinished.lock().await = summary.unfinished;

        stop.outcome()
    }

    /// The plan: the keys this cycle reads, in the order they start, each with the
    /// homeserver it is hosted on and its stored cursor there.
    ///
    /// One graph read returns every key whose `HOSTED_BY` binding is not stale, with its
    /// homeserver, leaving out the blacklisted homeservers and the ones outside the trust
    /// selection (see [`queries::get::get_keys_by_selected_homeserver`]). The cursors are
    /// then read from Redis, per homeserver. The keys the last cycle left unfinished come
    /// first, and the keys a previous `404` backs off for this cycle (see
    /// [`UserNotFoundBackoff`]) are left out.
    ///
    /// Every graph and Redis read a cycle makes before it handles a key is made here.
    #[tracing::instrument(name = "dx.users.resolve", skip_all)]
    async fn plan(&self) -> Result<Plan, EventProcessorError> {
        let mut keys = Vec::new();
        let mut homeservers = Vec::new();
        for (hs_id, user_ids) in self.keys_by_selected_homeserver().await? {
            // A format-valid id need not be a curve point, and then no key's stream on it
            // can be read. That never changes, so its keys are left out instead of failing
            // each of them.
            let Some(homeserver_id) = PubkyId::try_from(hs_id.as_str())
                .ok()
                .filter(|id| id.to_public_key().is_ok())
            else {
                warn!(homeserver = %hs_id, "Homeserver ID is not a valid public key, skipping its keys");
                continue;
            };

            let homeserver = Arc::new(CycleHomeserver::new(
                homeserver_id,
                self.hs_request_concurrency,
            ));
            for (pk, cursor) in keys_with_cursors(&hs_id, &user_ids).await? {
                keys.push(PoolKey {
                    planned: PlannedKey {
                        pk,
                        homeserver: homeserver.id.clone(),
                        cursor,
                    },
                    homeserver: homeserver.clone(),
                });
            }
            homeservers.push(homeserver);
        }
        debug!(key_count = keys.len(), "Resolved keys");

        order_unfinished_first(&self.unfinished.lock().await, &mut keys, |key| {
            &key.planned.pk
        });

        let not_found_backoff = &self.pass.user_not_found_backoff;
        let mut planned = Vec::with_capacity(keys.len());
        for key in keys {
            if not_found_backoff.consume_skip(&key.planned.pk).await {
                continue;
            }
            planned.push(key);
        }

        Ok(Plan {
            keys: planned,
            homeservers,
        })
    }

    /// The plan's graph read: each selected homeserver's ID with the IDs of the users bound
    /// to it.
    async fn keys_by_selected_homeserver(&self) -> GraphResult<Vec<(String, Vec<String>)>> {
        let query = queries::get::get_keys_by_selected_homeserver(
            self.primary_homeserver.as_ref(),
            self.monitored_homeservers_limit,
            &self.hs_blacklist.ids(),
        );
        let rows = fetch_all_rows_from_graph(query).await?;

        rows.into_iter()
            .map(|row| Ok((row.get("homeserver_id")?, row.get("user_ids")?)))
            .collect()
    }

    /// One key's pass in a cycle: the fetch ([`KeyPass::fetch`]) under one of its
    /// homeserver's request places, then what the fetch gave ([`KeyPass::settle`]).
    ///
    /// A key waiting for its homeserver's place keeps its place in the pool. The key is
    /// left unread, which moves no cursor and so loses no event, when:
    /// - the cycle stops before its homeserver answers;
    /// - its homeserver is marked down before its request is sent, or while it waits for
    ///   the answer: the pass is woken and dropped.
    ///
    /// Once the key's events are being handled the pass is never left before it returns: a
    /// stop of the cycle is read between two events, and a homeserver marked down
    /// meanwhile does not cut it short. A `PUT` among them whose content the homeserver no
    /// longer serves fails as that one event and goes to the retry queue.
    ///
    /// An error that says the key's homeserver is failing
    /// ([`EventProcessorError::is_homeserver_failure`]) marks that homeserver down for the
    /// cycle, and the cycle goes on. A failure of Nexus's own Neo4j or Redis marks no
    /// homeserver and sets `stop`, as does a spent budget.
    #[tracing::instrument(
        name = "dx.user_events.process",
        skip_all,
        fields(user_id = %key.planned.pk.z32(), homeserver = %key.planned.homeserver)
    )]
    async fn key_pass(&self, key: PoolKey, stop: &StopSignal) -> KeyReport {
        let _stops_run_on_panic = StopsRunOnPanic(stop);
        let PoolKey {
            planned: key,
            homeserver,
        } = key;
        let mut report = KeyReport::not_read(key.pk.clone());

        // Blacklisted HSs must never be indexed. The plan already leaves their keys out,
        // so reaching here is unexpected.
        if self.hs_blacklist.is_blacklisted(key.homeserver.as_ref()) {
            error!(
                action = "skip_user",
                "Refusing to read a key on a blacklisted HS"
            );
            return report;
        }

        let fetch = async {
            // Held for the request alone: the key's events are handled without it
            let _request_slot = homeserver.request_slot().await;
            self.pass.fetch(&key).await
        };
        let fetched = tokio::select! {
            biased;
            () = stop.stopped() => return report,
            // Checked before the request is sent, and again whenever the pass is woken
            // while it waits for a place or for the answer
            () = homeserver.marked_down() => {
                debug!(action = "skip_user", "Homeserver is marked down; leaving the key unread");
                report.skipped_for_down_homeserver = true;
                return report;
            }
            fetched = fetch => fetched,
        };
        report.events = fetched.as_ref().ok().map(Vec::len);

        let end = self.pass.settle(&key, fetched, stop).await;
        match end.stops_reading {
            Some(err) if err.is_homeserver_failure() => homeserver.mark_down(&err),
            Some(err) => {
                error!(
                    action = "abort_cycle",
                    ?err,
                    "Got should-not-retry-now error while processing key; ending the cycle",
                );
                stop.fail(err);
            }
            None => {}
        }
        report.outcome = end.outcome;

        // Checked after a key, not before, so a cycle makes progress even when its plan
        // spent the budget
        if report.outcome.is_some() {
            stop.check_budget();
        }

        report
    }
}
