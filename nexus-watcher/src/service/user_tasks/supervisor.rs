use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::types::DynError;
use nexus_common::WatcherConfig;
use pubky::PublicKey;
use pubky_social_specs::PubkyId;
use tokio::sync::watch::{self, Receiver, Sender};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{debug, error, info, warn, Instrument};

use super::counters::TickCounters;
use super::user_task::{StopSignal, TaskBackoff, UserTask};
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::homeserver::HomeserverClient;
use crate::service::indexer::UserStep;
use crate::service::runner::{homeservers_by_priority, UserNotFoundBackoff};
use crate::service::user_hs_resolver;

/// Keeps one long-lived task per planned user, see [`UserTask`].
///
/// It ticks every [`WatcherConfig::external_hs_monitoring_interval_ms`]. On each tick it
/// collects the user tasks that ended, reads the plan from the graph, and starts or stops
/// tasks to match it:
///
/// | The user | Action |
/// |---|---|
/// | In the plan, no task | Start one |
/// | In the plan, task on the same homeserver | Nothing |
/// | In the plan, task on another homeserver (moved) | Ask the task to stop; a new one starts on a later tick, once it has ended |
/// | Has a task, not in the plan | Ask the task to stop |
///
/// A user's task is keyed by user, not by homeserver, so only one task ever writes a user's
/// cursor. No task is aborted, and there is no cap on the tasks.
///
/// Each tick ends with one log line of what the supervisor and its tasks did since the last
/// tick, see [`TickCounters::log_and_reset`].
pub struct UserTaskSupervisor {
    /// See [WatcherConfig::key_based_events_limit]
    limit: u16,
    /// See [WatcherConfig::monitored_homeservers_limit]
    monitored_hs_limit: usize,
    /// The tick, and each user task's pause between two passes
    interval: Duration,
    /// HS PKs that must never be indexed: left out of the plan, and re-checked by each task
    hs_blacklist: HsBlacklist,
    /// The per-user 404 backoff, shared by every task
    not_found_backoff: Arc<UserNotFoundBackoff>,
    /// See [WatcherConfig::initial_backoff_secs]: the first pause of each task's own backoff
    initial_backoff_secs: u64,
    /// See [WatcherConfig::max_backoff_secs]: the longest pause of each task's own backoff
    max_backoff_secs: u64,
    /// What the supervisor and its tasks did since the last tick, shared with every task
    counters: Arc<TickCounters>,
    /// When [`Self::counters`] were last logged and reset
    counted_since: Instant,
    /// Selected homeserver ids found not to be valid public keys: left out of every plan, and
    /// warned about once
    invalid_homeservers: HashSet<String>,
    event_handler: Arc<dyn EventHandler>,
    client: Arc<dyn HomeserverClient>,
    retry_scheduler: Arc<RetryScheduler>,
    shutdown_rx: Receiver<bool>,
}

impl UserTaskSupervisor {
    /// Creates a supervisor configured by `config`, whose tasks share the given client,
    /// handler and scheduler
    pub fn new(
        config: &WatcherConfig,
        client: Arc<dyn HomeserverClient>,
        event_handler: Arc<dyn EventHandler>,
        retry_scheduler: Arc<RetryScheduler>,
        shutdown_rx: Receiver<bool>,
    ) -> Self {
        Self {
            limit: config.key_based_events_limit,
            monitored_hs_limit: config.monitored_homeservers_limit,
            interval: Duration::from_millis(config.external_hs_monitoring_interval_ms),
            hs_blacklist: HsBlacklist::from_config(&config.stack),
            not_found_backoff: Arc::new(UserNotFoundBackoff::default()),
            initial_backoff_secs: config.initial_backoff_secs,
            max_backoff_secs: config.max_backoff_secs,
            counters: Arc::new(TickCounters::default()),
            counted_since: Instant::now(),
            invalid_homeservers: HashSet::new(),
            event_handler,
            client,
            retry_scheduler,
            shutdown_rx,
        }
    }

    /// Ticks until the shutdown signal or `cancel_rx` is set, then asks every user task to
    /// stop and waits for each to end. A panic in a tick is raised again only once every user
    /// task has ended.
    pub async fn run(mut self, cancel_rx: Receiver<bool>) {
        let mut tasks = UserTasks::default();
        let ticks = AssertUnwindSafe(self.tick_until_stopped(&mut tasks, cancel_rx))
            .catch_unwind()
            .await;

        tasks.stop_all_and_wait(&self.counters).await;
        info!("Every user task stopped");
        if let Err(panic) = ticks {
            std::panic::resume_unwind(panic);
        }
    }

    /// Ticks every interval until the shutdown signal or `cancel_rx` is set
    async fn tick_until_stopped(&mut self, tasks: &mut UserTasks, mut cancel_rx: Receiver<bool>) {
        let mut shutdown_rx = self.shutdown_rx.clone();
        let mut interval = tokio::time::interval(self.interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;

                _ = shutdown_rx.changed() => {
                    info!("Shutdown received, stopping the user tasks");
                    break;
                }
                _ = cancel_rx.changed() => {
                    info!("Cancellation received, stopping the user tasks");
                    break;
                }
                _ = interval.tick() => self.tick(tasks).await,
            }
        }
    }

    /// One tick: collect the ended tasks, read the plan, start or stop tasks to match it, and
    /// log the counters
    async fn tick(&mut self, tasks: &mut UserTasks) {
        self.reconcile(tasks).await;
        let now = Instant::now();
        self.counters
            .log_and_reset(tasks.set.len(), now - self.counted_since);
        self.counted_since = now;
    }

    /// Collects the ended tasks, reads the plan, and starts or stops tasks to match it
    async fn reconcile(&mut self, tasks: &mut UserTasks) {
        tasks.collect_ended(&self.counters);

        let plan = match self.read_plan(&tasks.by_user).await {
            Ok(plan) => plan,
            Err(e) => {
                error!(error = %e, "Failed to read the plan; the user tasks are left as they are");
                return;
            }
        };

        for (user_pk, running) in &tasks.by_user {
            if !plan.contains_key(user_pk) && !running.is_stop_requested() {
                running.request_stop();
                debug!(user_id = %user_pk.z32(), "User left the plan; stopping their task");
            }
        }

        for (user_pk, homeserver_id) in plan {
            match tasks.by_user.get(&user_pk) {
                None => self.spawn(tasks, user_pk, homeserver_id),
                Some(running) if running.homeserver_id == homeserver_id => {}
                Some(running) if running.is_stop_requested() => {}
                Some(running) => {
                    running.request_stop();
                    info!(
                        user_id = %user_pk.z32(), from = %running.homeserver_id, to = %homeserver_id,
                        "User moved homeserver; stopping their task, a new one starts once it has ended",
                    );
                }
            }
        }
    }

    /// The plan: every user to read, with the homeserver to read them on.
    ///
    /// The homeservers are the key-based runner's selection ([`homeservers_by_priority`]), cut
    /// at [`Self::monitored_hs_limit`]. A homeserver id that is not a valid public key is then
    /// left out. The plan is the bound users of each. A homeserver whose users cannot be read
    /// keeps, in the plan, the users that have a task on it in `running`.
    async fn read_plan(
        &mut self,
        running: &HashMap<PublicKey, RunningTask>,
    ) -> Result<HashMap<PublicKey, PubkyId>, DynError> {
        let selected = homeservers_by_priority(&self.hs_blacklist)
            .await?
            .into_iter()
            .take(self.monitored_hs_limit);

        let mut plan = HashMap::new();
        for hs_id in selected {
            let Some(homeserver_id) = self.readable_homeserver(&hs_id) else {
                continue;
            };
            let user_ids = match user_hs_resolver::get_user_ids_by_homeserver(&hs_id).await {
                Ok(user_ids) => user_ids,
                Err(e) => {
                    warn!(
                        homeserver = %hs_id, error = %e,
                        "Failed to read the homeserver's users; their tasks are left as they are",
                    );
                    keep_running_on(&mut plan, running, &homeserver_id);
                    continue;
                }
            };
            for (user_pk, _) in user_hs_resolver::valid_user_keys(&user_ids, &hs_id) {
                plan.insert(user_pk, homeserver_id.clone());
            }
        }

        Ok(plan)
    }

    /// The homeserver id as a [`PubkyId`], or `None` when it is not a valid public key: then no
    /// user's stream on it can be read, and that never changes, so it is warned about once.
    fn readable_homeserver(&mut self, hs_id: &str) -> Option<PubkyId> {
        if self.invalid_homeservers.contains(hs_id) {
            return None;
        }

        let readable = PubkyId::try_from(hs_id)
            .map_err(|e| e.to_string())
            .and_then(|homeserver_id| homeserver_id.to_public_key().map(|_| homeserver_id));
        match readable {
            Ok(homeserver_id) => Some(homeserver_id),
            Err(e) => {
                warn!(
                    homeserver = %hs_id, error = %e,
                    "Homeserver id is not a valid public key; leaving it out of every plan",
                );
                self.invalid_homeservers.insert(hs_id.to_string());
                None
            }
        }
    }

    /// Starts a task that reads `user_pk` on `homeserver_id`
    fn spawn(&self, tasks: &mut UserTasks, user_pk: PublicKey, homeserver_id: PubkyId) {
        let (stop_tx, stop_rx) = watch::channel(false);
        let span = tracing::info_span!(
            "user_task",
            user_id = %user_pk.z32(),
            homeserver = %homeserver_id,
        );
        let task = UserTask {
            user_pk: user_pk.clone(),
            step: UserStep {
                homeserver_id: homeserver_id.clone(),
                limit: self.limit,
                event_handler: self.event_handler.clone(),
                client: self.client.clone(),
                retry_scheduler: self.retry_scheduler.clone(),
            },
            hs_blacklist: self.hs_blacklist.clone(),
            not_found_backoff: self.not_found_backoff.clone(),
            backoff: TaskBackoff::new(self.initial_backoff_secs, self.max_backoff_secs),
            interval: self.interval,
            stop: StopSignal::new(stop_rx, self.shutdown_rx.clone()),
            counters: self.counters.clone(),
            cursor: None,
        };

        let handle = tasks.set.spawn(task.read_until_stopped().instrument(span));
        TickCounters::add(&self.counters.started);
        tasks.user_of.insert(handle.id(), user_pk.clone());
        tasks.by_user.insert(
            user_pk,
            RunningTask {
                homeserver_id,
                stop_tx,
            },
        );
    }
}

/// Adds to `plan` each user with a task on `homeserver_id` in `running`, unless the plan
/// already reads them elsewhere
fn keep_running_on(
    plan: &mut HashMap<PublicKey, PubkyId>,
    running: &HashMap<PublicKey, RunningTask>,
    homeserver_id: &PubkyId,
) {
    for (user_pk, task) in running {
        if task.homeserver_id == *homeserver_id {
            plan.entry(user_pk.clone())
                .or_insert_with(|| homeserver_id.clone());
        }
    }
}

/// A user's task as the supervisor sees it
struct RunningTask {
    /// The homeserver the task reads the user on
    homeserver_id: PubkyId,
    stop_tx: Sender<bool>,
}

impl RunningTask {
    /// Asks the task to stop
    fn request_stop(&self) {
        self.stop_tx.send_replace(true);
    }

    /// Whether the task was asked to stop
    fn is_stop_requested(&self) -> bool {
        *self.stop_tx.borrow()
    }
}

/// The supervisor's user tasks
#[derive(Default)]
struct UserTasks {
    set: JoinSet<()>,
    /// The user of each task in [`Self::set`], until it has ended
    by_user: HashMap<PublicKey, RunningTask>,
    /// The user of each task, by task id, to match an ended task to its user
    user_of: HashMap<Id, PublicKey>,
}

impl UserTasks {
    /// Takes the tasks that ended, without waiting, drops their users, and adds each to
    /// `counters` as stopped or panicked. A panicked task's user gets a new task on this tick.
    fn collect_ended(&mut self, counters: &TickCounters) {
        while let Some(ended) = self.set.try_join_next_with_id() {
            self.settle(ended, counters);
        }
    }

    /// Asks every task to stop and waits for each to end
    async fn stop_all_and_wait(&mut self, counters: &TickCounters) {
        for running in self.by_user.values() {
            running.request_stop();
        }
        info!(tasks = self.set.len(), "Waiting for the user tasks to stop");
        while let Some(ended) = self.set.join_next_with_id().await {
            self.settle(ended, counters);
        }
    }

    /// Drops an ended task's user, and adds it to `counters` as stopped or panicked
    fn settle(&mut self, ended: Result<(Id, ()), JoinError>, counters: &TickCounters) {
        let id = match &ended {
            Ok((id, ())) => *id,
            Err(join_error) => join_error.id(),
        };
        let user_pk = self.user_of.remove(&id);
        if let Some(user_pk) = &user_pk {
            self.by_user.remove(user_pk);
        }

        let Err(join_error) = ended else {
            TickCounters::add(&counters.stopped);
            return;
        };
        // Only a panic or a runtime that is shutting down ends a task this way: no task is
        // aborted
        let user_id = user_pk.map(|pk| pk.z32()).unwrap_or_default();
        error!(%user_id, error = ?join_error, "User task did not end by itself");
        if join_error.is_panic() {
            TickCounters::add(&counters.panicked);
        } else {
            TickCounters::add(&counters.stopped);
        }
    }
}

impl Drop for UserTasks {
    /// Runs with tasks still in the set only when the supervisor's future is dropped before it
    /// has waited for them: a panic while waiting, or a runtime that shuts down. The tasks are
    /// asked to stop and detached rather than aborted, but nothing waits for them any more: one
    /// still running when the process exits is dropped at its next `.await`.
    fn drop(&mut self) {
        for running in self.by_user.values() {
            running.request_stop();
        }
        self.set.detach_all();
    }
}
