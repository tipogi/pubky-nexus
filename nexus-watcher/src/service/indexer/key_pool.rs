use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_common::db::{fetch_all_rows_from_graph, queries, GraphResult};
use nexus_common::models::homeserver::{Homeserver, HsBlacklist};
use nexus_common::WatcherConfig;
use pubky::PublicKey;
use pubky_social_specs::PubkyId;
use tokio::sync::watch::{self, Receiver};
use tokio::sync::{Mutex, Semaphore, SemaphorePermit};
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use super::cycle_tail::CycleTail;
use super::key_pass::{
    keys_with_cursors, run_passes, unfinished_keys, KeyOutcome, KeyPass, PlannedKey,
    StopsRunOnPanic,
};
use super::stop_signal::StopSignal;
use super::{run_on_own_task, RunError, RunOutcome};
use crate::errors::EventProcessorError;
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::homeserver::{HomeserverClient, HsStreamEvent};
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
/// 5. **End.** The cycle waits for every task, and never aborts one. A key still waiting
///    for its answer once every other pass has ended and no key is left to start gives
///    its request up, after [`UNANSWERED_REQUEST_FLOOR`] at least: see [`CycleTail`].
///    Its homeserver is not marked down. The keys the cycle did not finish come first in
///    the next cycle. Each homeserver marked down gets `down_until`
///    written on its `:Homeserver` node: see [`Self::record_homeserver_states`].
///
/// The plans of later cycles leave the keys of a marked homeserver out until its
/// `down_until` passes, also after a restart of the watcher. Then its keys are planned
/// again, with no place ahead of the others: the list of unfinished keys holds only keys of
/// the last plan. If the homeserver answers, the mark is removed; if it fails, it is marked again
/// for the same pause ([`WatcherConfig::hs_down_recheck_secs`]). There is no growing pause
/// and no separate checker: [`WatcherConfig::hs_request_concurrency`] bounds how many
/// requests a homeserver that is still down receives before it is marked again.
///
/// A cycle has one time budget ([`KEY_BASED_RUN_BUDGET`]). Once it is spent no key starts,
/// the keys handling events finish the event they are on and write their cursor, and the
/// next cycle starts with the keys left. A spent budget is not a failure.
///
/// A key's pass has a time limit of its own
/// ([`KEY_PASS_TIME_LIMIT`](crate::service::constants::KEY_PASS_TIME_LIMIT)), counted from
/// the moment it holds its write permit. A pass that spends it starts no further event,
/// writes the cursor it reached and gives back its permit and its place in the pool. Its key
/// is not among the keys left: it takes its usual place in the next cycle.
///
/// Order between two keys' events is not kept: a reply, tag or follow handled before its
/// target goes to the retry queue as a missing dependency.
///
/// [`UNANSWERED_REQUEST_FLOOR`]: crate::service::constants::UNANSWERED_REQUEST_FLOOR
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

    /// How long a homeserver marked down stays out of the plan, see
    /// [`WatcherConfig::hs_down_recheck_secs`]
    hs_down_recheck: Duration,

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

    /// Whether the plan found a `down_until` that has passed on its node: the homeserver
    /// was marked down, and this cycle tries it again
    was_down: bool,

    /// Whether the homeserver answered an events request in this cycle, with events, with
    /// none or with a `404` for the user
    answered: AtomicBool,
}

impl CycleHomeserver {
    fn new(id: PubkyId, request_concurrency: usize, was_down: bool) -> Self {
        Self {
            id,
            request_slots: Semaphore::new(request_concurrency.max(1)),
            down: watch::channel(false).0,
            was_down,
            answered: AtomicBool::new(false),
        }
    }

    /// Whether the cycle found the homeserver up again: it carried a mark that has passed,
    /// it answered, and no request of the cycle marked it down.
    fn came_back(&self) -> bool {
        self.was_down && self.answered.load(Ordering::SeqCst) && !self.is_down()
    }

    /// Notes what an events request to the homeserver gave. An answer with events, with
    /// none, or with a `404` for the user says the homeserver is up.
    fn note_fetch(&self, fetched: &Result<Vec<HsStreamEvent>, EventProcessorError>) {
        let answered = match fetched {
            Ok(_) => true,
            Err(err) => err.is_not_found(),
        };
        if answered {
            self.answered.store(true, Ordering::SeqCst);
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

/// A row of the plan's graph read: a selected homeserver with the users bound to it.
struct SelectedHomeserver {
    id: String,
    /// Whether its node carries a `down_until` that has passed
    was_down: bool,
    user_ids: Vec<String>,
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
    /// Whether the key gave its request up at the end of the cycle, with no answer
    left_unanswered: bool,
}

impl KeyReport {
    fn not_read(pk: PublicKey) -> Self {
        Self {
            pk,
            outcome: None,
            events: None,
            skipped_for_down_homeserver: false,
            left_unanswered: false,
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
    /// Keys that gave their request up at the end of the cycle, with no answer
    keys_left_unanswered: usize,
    homeservers_marked_down: usize,
    homeservers_came_back: usize,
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
        let keys_left_unanswered = reports.iter().filter(|key| key.left_unanswered).count();
        let homeservers_marked_down = plan
            .homeservers
            .iter()
            .filter(|homeserver| homeserver.is_down())
            .count();
        let homeservers_came_back = plan
            .homeservers
            .iter()
            .filter(|homeserver| homeserver.came_back())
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
            keys_left_unanswered,
            homeservers_marked_down,
            homeservers_came_back,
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
            keys_left_unanswered = self.keys_left_unanswered,
            keys_unfinished = self.unfinished.len(),
            homeservers_marked_down = self.homeservers_marked_down,
            homeservers_came_back = self.homeservers_came_back,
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
            hs_down_recheck: Duration::from_secs(config.hs_down_recheck_secs),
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

        let tail = Arc::new(CycleTail::new(plan.keys.len()));
        let reports = run_passes(
            plan.keys.iter().cloned(),
            self.key_concurrency,
            &stop,
            |key| {
                let (pool, stop, tail) = (self.clone(), stop.clone(), tail.clone());
                async move { pool.key_pass(key, &stop, &tail).await }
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

        let recorded = self.record_homeserver_states(&plan.homeservers).await;

        // The error that ended the cycle comes before one of recording its marks
        let outcome = stop.outcome()?;
        recorded?;
        Ok(outcome)
    }

    /// Records in the graph each homeserver whose state changed in the cycle, once every
    /// task has ended:
    /// - a homeserver marked down gets `down_until`, now plus
    ///   [`WatcherConfig::hs_down_recheck_secs`], whether or not it carried a mark;
    /// - a homeserver that answered and carried a `down_until` that had passed has it
    ///   removed.
    ///
    /// Nothing is written for any other homeserver, so an idle cycle writes nothing to the
    /// graph. A write that fails does not keep the others from being tried; the first
    /// such error is returned. A mark that is not written loses nothing: the homeserver is
    /// planned again and marked by the next cycle.
    async fn record_homeserver_states(
        &self,
        homeservers: &[Arc<CycleHomeserver>],
    ) -> Result<(), EventProcessorError> {
        let pause_ms = u64::try_from(self.hs_down_recheck.as_millis()).unwrap_or(u64::MAX);
        let mut first_error = None;

        for homeserver in homeservers {
            let hs_id: &str = homeserver.id.as_ref();
            let recorded = if homeserver.is_down() {
                // The line that names the homeserver was logged when it was marked
                Homeserver::set_down_until(hs_id, pause_ms)
                    .await
                    .inspect(|()| {
                        debug!(
                            homeserver = %hs_id,
                            down_for_secs = self.hs_down_recheck.as_secs(),
                            "Wrote down_until on the homeserver's node",
                        )
                    })
            } else if homeserver.came_back() {
                Homeserver::remove_down_until(hs_id).await.inspect(|()| {
                    info!(
                        homeserver = %hs_id, action = "mark_hs_up",
                        "Homeserver answered again; its down mark is removed",
                    )
                })
            } else {
                continue;
            };

            if let Err(e) = recorded {
                error!(homeserver = %hs_id, error = ?e, "Failed to record the homeserver's state");
                first_error.get_or_insert(e);
            }
        }

        match first_error {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// The plan: the keys this cycle reads, in the order they start, each with the
    /// homeserver it is hosted on and its stored cursor there.
    ///
    /// One graph read returns every key whose `HOSTED_BY` binding is not stale, with its
    /// homeserver, leaving out the blacklisted homeservers, the ones marked down and the
    /// ones outside the trust selection (see
    /// [`queries::get::get_keys_by_selected_homeserver`]). The cursors are
    /// then read from Redis, per homeserver. The keys the last cycle left unfinished come
    /// first, and the keys a previous `404` backs off for this cycle (see
    /// [`UserNotFoundBackoff`]) are left out.
    ///
    /// Every graph and Redis read a cycle makes before it handles a key is made here.
    #[tracing::instrument(name = "dx.users.resolve", skip_all)]
    async fn plan(&self) -> Result<Plan, EventProcessorError> {
        let mut keys = Vec::new();
        let mut homeservers = Vec::new();
        for selected in self.keys_by_selected_homeserver().await? {
            let SelectedHomeserver {
                id: hs_id,
                was_down,
                user_ids,
            } = selected;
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
                was_down,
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

    /// The plan's graph read: each selected homeserver's ID, whether it carries a
    /// `down_until` that has passed, and the IDs of the users bound to it. A homeserver
    /// whose `down_until` is in the future has no row, so the cycle spends no request and
    /// no cursor read on its keys.
    async fn keys_by_selected_homeserver(&self) -> GraphResult<Vec<SelectedHomeserver>> {
        let query = queries::get::get_keys_by_selected_homeserver(
            self.primary_homeserver.as_ref(),
            self.monitored_homeservers_limit,
            &self.hs_blacklist.ids(),
        );
        let rows = fetch_all_rows_from_graph(query).await?;

        rows.into_iter()
            .map(|row| {
                Ok(SelectedHomeserver {
                    id: row.get("homeserver_id")?,
                    was_down: row.get("was_down")?,
                    user_ids: row.get("user_ids")?,
                })
            })
            .collect()
    }

    /// One key's pass in a cycle: the fetch ([`KeyPass::fetch`]) under one of its
    /// homeserver's request places, then what the fetch gave ([`KeyPass::settle`]).
    ///
    /// A key waiting for its homeserver's place keeps its place in the pool. The key is
    /// left unread, which moves no cursor and so loses no event, when:
    /// - the cycle stops before its homeserver answers;
    /// - its homeserver is marked down before its request is sent, or while it waits for
    ///   the answer: the pass is woken and dropped;
    /// - it still waits for the answer, [`UNANSWERED_REQUEST_FLOOR`] at least, once every
    ///   other pass of the cycle has ended and no key is left to start ([`CycleTail`]). Its
    ///   homeserver is not marked down, and the key comes first in the next cycle.
    ///
    /// Once the key's events are being handled the pass is never left before it returns: a
    /// stop of the cycle and the pass's time limit are read between two events, and a
    /// homeserver marked down meanwhile does not cut it short. A `PUT` among them whose
    /// content the homeserver no longer serves fails as that one event and goes to the retry
    /// queue.
    ///
    /// An error that says the key's homeserver is failing
    /// ([`EventProcessorError::is_homeserver_failure`]) marks that homeserver down for the
    /// cycle, and the cycle goes on. A failure of Nexus's own Neo4j or Redis marks no
    /// homeserver and sets `stop`, as does a spent budget.
    ///
    /// [`UNANSWERED_REQUEST_FLOOR`]: crate::service::constants::UNANSWERED_REQUEST_FLOOR
    #[tracing::instrument(
        name = "dx.user_events.process",
        skip_all,
        fields(user_id = %key.planned.pk.z32(), homeserver = %key.planned.homeserver)
    )]
    async fn key_pass(&self, key: PoolKey, stop: &StopSignal, tail: &CycleTail) -> KeyReport {
        let _stops_run_on_panic = StopsRunOnPanic(stop);
        let _in_progress = tail.start_pass();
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
        let waiting_since = Instant::now();
        let awaiting_answer = tail.awaiting_answer();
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
            // Before the tail, so an answer that has come is taken
            fetched = fetch => fetched,
            () = tail.only_answers_awaited(waiting_since) => {
                warn!(
                    action = "drop_unanswered_request",
                    waited_secs = waiting_since.elapsed().as_secs(),
                    "No answer to the key's events request, and every other pass of the \
                     cycle has ended; leaving the key unread for the next cycle",
                );
                report.left_unanswered = true;
                return report;
            }
        };
        drop(awaiting_answer);
        report.events = fetched.as_ref().ok().map(Vec::len);
        homeserver.note_fetch(&fetched);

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
