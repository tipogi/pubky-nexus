use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use nexus_common::models::homeserver::{Homeserver, HsBlacklist};
use nexus_common::types::DynError;
use nexus_common::WatcherConfig;
use pubky::PublicKey;
use pubky_social_specs::PubkyId;
use tokio::sync::watch::{self, Receiver, Sender};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::MissedTickBehavior;
use tracing::{debug, error, info, warn, Instrument};

use super::counters::TickCounters;
use super::user_task::{StopSignal, TaskBackoff, UserTask};
use crate::errors::EventProcessorError;
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::homeserver::HomeserverClient;
use crate::service::indexer::UserStep;
use crate::service::runner::UserNotFoundBackoff;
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
            event_handler,
            client,
            retry_scheduler,
            shutdown_rx,
        }
    }

    /// Ticks until the shutdown signal or `cancel_rx` is set, then asks every user task to
    /// stop and waits for each to end.
    pub async fn run(self, mut cancel_rx: Receiver<bool>) {
        let mut tasks = UserTasks::default();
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
                _ = interval.tick() => self.tick(&mut tasks).await,
            }
        }

        tasks.stop_all_and_wait().await;
        info!("Every user task stopped");
    }

    /// One tick: collect the ended tasks, read the plan, start or stop tasks to match it, and
    /// log the counters
    async fn tick(&self, tasks: &mut UserTasks) {
        self.reconcile(tasks).await;
        self.counters.log_and_reset(tasks.set.len());
    }

    /// Collects the ended tasks, reads the plan, and starts or stops tasks to match it
    async fn reconcile(&self, tasks: &mut UserTasks) {
        let panicked = tasks.collect_ended(&self.counters);
        if panicked > 0 {
            warn!(
                panicked,
                "User tasks panicked; their users get a new task on this tick"
            );
        }

        let plan = match self.read_plan().await {
            Ok(plan) => plan,
            Err(e) => {
                error!(error = %e, "Failed to read the plan; the user tasks are left as they are");
                return;
            }
        };

        for (user_pk, running) in &tasks.by_user {
            if !plan.contains_key(user_pk) && running.request_stop() {
                debug!(user_id = %user_pk.z32(), "User left the plan; stopping their task");
            }
        }

        for (user_pk, homeserver_id) in plan {
            match tasks.by_user.get(&user_pk) {
                None => self.spawn(tasks, user_pk, homeserver_id),
                Some(running) if running.homeserver_id == homeserver_id => {}
                Some(running) => {
                    if running.request_stop() {
                        info!(
                            user_id = %user_pk.z32(), from = %running.homeserver_id, to = %homeserver_id,
                            "User moved homeserver; stopping their task, a new one starts once it has ended",
                        );
                    }
                }
            }
        }
    }

    /// The plan: every user to read, with the homeserver to read them on.
    ///
    /// The homeservers are the key-based runner's selection: those with non-stale bound users,
    /// ranked, without blacklisted ones, cut at [`Self::monitored_hs_limit`]. A homeserver id
    /// that is not a valid public key is then left out. The plan is the bound users of each.
    async fn read_plan(&self) -> Result<HashMap<PublicKey, PubkyId>, DynError> {
        let hs_ids = Homeserver::get_all_active_from_graph().await?;
        let selected = hs_ids
            .into_iter()
            .filter(|hs_id| !self.hs_blacklist.is_blacklisted(hs_id))
            .take(self.monitored_hs_limit);

        let mut plan = HashMap::new();
        for hs_id in selected {
            let Some(homeserver_id) = readable_homeserver(&hs_id) else {
                continue;
            };
            for user_id in user_hs_resolver::get_user_ids_by_homeserver(&hs_id).await? {
                let Ok(user_pk) = user_id.parse::<PublicKey>() else {
                    warn!(%user_id, homeserver = %hs_id, "Invalid user public key, skipping");
                    continue;
                };
                plan.insert(user_pk, homeserver_id.clone());
            }
        }

        Ok(plan)
    }

    /// Starts a task that reads `user_pk` on `homeserver_id`
    fn spawn(&self, tasks: &mut UserTasks, user_pk: PublicKey, homeserver_id: PubkyId) {
        let (stop_tx, stop_rx) = watch::channel(false);
        let span = tracing::info_span!(
            "user_task",
            user_id = %user_pk.z32(),
            homeserver = %homeserver_id,
        );
        let step = UserStep {
            homeserver_id: homeserver_id.clone(),
            limit: self.limit,
            event_handler: self.event_handler.clone(),
            client: self.client.clone(),
            retry_scheduler: self.retry_scheduler.clone(),
        };
        let task = UserTask::new(
            user_pk.clone(),
            step,
            self.hs_blacklist.clone(),
            self.not_found_backoff.clone(),
            TaskBackoff::new(self.initial_backoff_secs, self.max_backoff_secs),
            self.interval,
            StopSignal::new(stop_rx, self.shutdown_rx.clone()),
            self.counters.clone(),
        );

        let handle = tasks.set.spawn(task.live().instrument(span));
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

/// The homeserver id as a [`PubkyId`], or `None` when it is not a valid public key: then no
/// user's stream on it can be read, and that never changes.
fn readable_homeserver(hs_id: &str) -> Option<PubkyId> {
    let homeserver_id = PubkyId::try_from(hs_id)
        .inspect_err(|e| warn!(homeserver = %hs_id, error = %e, "Invalid homeserver id, skipping"))
        .ok()?;
    homeserver_id
        .to_public_key()
        .inspect_err(|e| {
            warn!(homeserver = %hs_id, error = %e, "Homeserver id is not a valid public key, skipping")
        })
        .ok()?;
    Some(homeserver_id)
}

/// A user's task as the supervisor sees it
struct RunningTask {
    /// The homeserver the task reads the user on
    homeserver_id: PubkyId,
    stop_tx: Sender<bool>,
}

impl RunningTask {
    /// Asks the task to stop. Returns whether it was not asked before.
    fn request_stop(&self) -> bool {
        !self.stop_tx.send_replace(true)
    }
}

/// The supervisor's user tasks
#[derive(Default)]
struct UserTasks {
    set: JoinSet<Result<(), EventProcessorError>>,
    /// The user of each task in [`Self::set`], until it has ended
    by_user: HashMap<PublicKey, RunningTask>,
    /// The user of each task, by task id, to match an ended task to its user
    user_of: HashMap<Id, PublicKey>,
}

impl UserTasks {
    /// Takes the tasks that ended, without waiting, drops their users, and adds each to
    /// `counters` as stopped or panicked. Returns how many panicked.
    fn collect_ended(&mut self, counters: &TickCounters) -> usize {
        let mut panicked = 0;
        while let Some(ended) = self.set.try_join_next_with_id() {
            if self.settle(ended) {
                TickCounters::add(&counters.panicked);
                panicked += 1;
            } else {
                TickCounters::add(&counters.stopped);
            }
        }
        panicked
    }

    /// Asks every task to stop and waits for each to end
    async fn stop_all_and_wait(&mut self) {
        for running in self.by_user.values() {
            running.request_stop();
        }
        info!(tasks = self.set.len(), "Waiting for the user tasks to stop");
        while let Some(ended) = self.set.join_next_with_id().await {
            self.settle(ended);
        }
    }

    /// Drops an ended task's user, and logs how it ended. Returns whether it panicked.
    fn settle(&mut self, ended: Result<(Id, Result<(), EventProcessorError>), JoinError>) -> bool {
        let id = match &ended {
            Ok((id, _)) => *id,
            Err(join_error) => join_error.id(),
        };
        let user_pk = self.user_of.remove(&id);
        if let Some(user_pk) = &user_pk {
            self.by_user.remove(user_pk);
        }
        let user_id = user_pk.map(|pk| pk.z32()).unwrap_or_default();

        match ended {
            Ok((_, Ok(()))) => false,
            Ok((_, Err(err))) => {
                warn!(%user_id, ?err, "User task ended with an error");
                false
            }
            // Only a panic or a runtime that is shutting down ends a task this way: no task
            // is aborted
            Err(join_error) => {
                error!(%user_id, error = ?join_error, "User task did not end by itself");
                join_error.is_panic()
            }
        }
    }
}

impl Drop for UserTasks {
    /// Only a supervisor that panicked drops tasks that are still running. They are asked to
    /// stop and left to end by themselves, never aborted.
    fn drop(&mut self) {
        for running in self.by_user.values() {
            running.request_stop();
        }
        self.set.detach_all();
    }
}
