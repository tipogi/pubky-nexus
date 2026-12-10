use std::future::pending;
use std::time::Duration;

use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::models::user::UserHsCursor;
use pubky::{EventCursor, PublicKey};
use tokio::sync::watch::Receiver;
use tracing::{debug, warn};

use crate::errors::EventProcessorError;
use crate::service::indexer::UserStep;

/// Why a user's task skips a pass
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Skip {
    /// The user's homeserver is blacklisted
    Blacklisted,
}

/// Tells a user's task to stop: its own stop signal, which the supervisor sets, or the
/// watcher's shutdown.
pub(super) struct StopSignal {
    stop_rx: Receiver<bool>,
    shutdown_rx: Receiver<bool>,
}

impl StopSignal {
    pub(super) fn new(stop_rx: Receiver<bool>, shutdown_rx: Receiver<bool>) -> Self {
        Self {
            stop_rx,
            shutdown_rx,
        }
    }

    /// Whether the task must stop
    fn is_set(&self) -> bool {
        *self.stop_rx.borrow() || *self.shutdown_rx.borrow()
    }

    /// Resolves once the task must stop
    async fn stopped(&self) {
        let mut stop_rx = self.stop_rx.clone();
        let mut shutdown_rx = self.shutdown_rx.clone();
        // Each resolves to whether its signal was set, not to a borrow of the value
        let stop = async { stop_rx.wait_for(|stop| *stop).await.is_ok() };
        let shutdown = async { shutdown_rx.wait_for(|shutdown| *shutdown).await.is_ok() };
        tokio::select! {
            true = stop => {}
            true = shutdown => {}
            // Both senders are gone and neither was set: no one is left to stop the task
            else => pending::<()>().await,
        }
    }
}

/// A user's long-lived task: reads the user on one homeserver, one pass per interval, until
/// it is asked to stop or the watcher shuts down.
///
/// It reads the user's cursor once, waits a random part of one interval, so that the tasks
/// do not all read at start, then loops [`Self::pre_run`], [`Self::run`], [`Self::post_run`]
/// and a sleep of one interval.
///
/// It is never aborted: a stop is read between two events, and the task ends after the event
/// in progress, with its cursor stored.
pub(super) struct UserTask {
    user_pk: PublicKey,
    /// Today's per-user step, bound to the user's homeserver
    step: UserStep,
    hs_blacklist: HsBlacklist,
    /// The pause between two passes, see
    /// [`WatcherConfig::external_hs_monitoring_interval_ms`](nexus_common::WatcherConfig::external_hs_monitoring_interval_ms)
    interval: Duration,
    stop: StopSignal,
    /// The user's cursor on the homeserver: read once at start, then moved by each pass to the
    /// cursor it stored
    cursor: EventCursor,
}

impl UserTask {
    pub(super) fn new(
        user_pk: PublicKey,
        step: UserStep,
        hs_blacklist: HsBlacklist,
        interval: Duration,
        stop: StopSignal,
    ) -> Self {
        Self {
            user_pk,
            step,
            hs_blacklist,
            interval,
            stop,
            cursor: EventCursor::new(0),
        }
    }

    /// The task's whole life. Ends with `Ok` once it is asked to stop, or with the error that
    /// kept it from reading the user's cursor at start.
    pub(super) async fn live(mut self) -> Result<(), EventProcessorError> {
        let user_id = self.user_pk.z32();
        let stored = UserHsCursor::read(&[user_id.as_str()], self.step.homeserver_id.as_ref())
            .await?
            .into_iter()
            .next()
            .unwrap_or_default();
        self.cursor = EventCursor::new(stored);

        let interval_ms = u64::try_from(self.interval.as_millis()).unwrap_or(u64::MAX);
        let mut wait = Duration::from_millis(rand::random_range(0..=interval_ms));
        while self.sleep_unless_stopped(wait).await {
            match self.pre_run().await {
                Ok(()) => {
                    let result = self.run().await;
                    self.post_run(result).await;
                }
                Err(skip) => debug!(?skip, "Skipping this pass"),
            }
            wait = self.interval;
        }

        debug!("User task stopped");
        Ok(())
    }

    /// Whether this pass reads the user, or why it is skipped
    async fn pre_run(&self) -> Result<(), Skip> {
        if self
            .hs_blacklist
            .is_blacklisted(self.step.homeserver_id.as_ref())
        {
            return Err(Skip::Blacklisted);
        }

        Ok(())
    }

    /// One pass: today's per-user step ([`UserStep::process_user`]), with no run budget. The
    /// cursor it stores is carried to the next pass.
    async fn run(&mut self) -> Result<(), EventProcessorError> {
        let stop = &self.stop;
        let is_stopped = || stop.is_set();
        self.step
            .process_user(&self.user_pk, &mut self.cursor, None, &is_stopped)
            .await
    }

    /// Settles a pass's result. An error is logged, and the user is read again at the next
    /// interval.
    async fn post_run(&mut self, result: Result<(), EventProcessorError>) {
        if let Err(err) = result {
            warn!(
                ?err,
                "User's pass failed; reading the user again at the next interval"
            );
        }
    }

    /// Sleeps for `duration`, unless the task is asked to stop first. Returns whether it slept
    /// the whole `duration`.
    async fn sleep_unless_stopped(&self, duration: Duration) -> bool {
        tokio::select! {
            biased;
            () = self.stop.stopped() => false,
            () = tokio::time::sleep(duration) => true,
        }
    }
}
