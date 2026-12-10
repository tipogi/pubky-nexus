use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use nexus_common::models::homeserver::HsBlacklist;
use pubky::{EventCursor, PublicKey};
use tokio::sync::watch::Receiver;
use tokio::time::Instant;
use tracing::{debug, warn};

use super::counters::TickCounters;
use crate::errors::EventProcessorError;
use crate::service::indexer::UserStep;
use crate::service::runner::UserNotFoundBackoff;

/// Why a user's task skips a pass
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Skip {
    /// The user's homeserver is blacklisted
    Blacklisted,
    /// The user's stream answered 404 and the user is in the 404 backoff
    NotFound,
    /// The task's own backoff has not expired
    BackedOff,
}

/// A task's own backoff after an error that ends a homeserver's run in the key-based runner
/// ([`EventProcessorError::should_not_retry_now`]): the first pause is `initial`, and each
/// failure in a row doubles it, up to `max`. Plain state in the task, shared with no other.
pub(super) struct TaskBackoff {
    initial: Duration,
    max: Duration,
    /// The pause the next failure sets
    next: Duration,
    /// Until when the task skips its passes, if it is backed off
    until: Option<Instant>,
}

impl TaskBackoff {
    /// A backoff that starts at `initial_secs` and doubles up to `max_secs`, see
    /// [`WatcherConfig::initial_backoff_secs`](nexus_common::WatcherConfig::initial_backoff_secs)
    pub(super) fn new(initial_secs: u64, max_secs: u64) -> Self {
        let initial = Duration::from_secs(initial_secs);
        Self {
            initial,
            max: Duration::from_secs(max_secs),
            next: initial,
            until: None,
        }
    }

    /// Whether the task is backed off now
    fn is_active(&self) -> bool {
        self.until.is_some_and(|until| Instant::now() < until)
    }

    /// The pause the next failure sets
    fn next_pause(&self) -> Duration {
        self.next
    }

    /// Backs the task off for the next pause, and doubles the one after
    fn record_failure(&mut self) {
        self.until = Some(Instant::now() + self.next);
        self.next = self.next.saturating_mul(2).min(self.max);
    }

    /// Ends the backoff and starts the next one from the initial pause
    fn clear(&mut self) {
        self.next = self.initial;
        self.until = None;
    }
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
/// It waits a random part of one interval, so that the tasks do not all read at start, then
/// loops [`Self::pre_run`], [`Self::run`], [`Self::post_run`] and a sleep of one interval. The
/// first pass reads the user's cursor, which is then carried from pass to pass.
///
/// It is never aborted: a stop is read between two events, and the task ends after the event
/// in progress, with its cursor stored.
pub(super) struct UserTask {
    pub(super) user_pk: PublicKey,
    /// Today's per-user step, bound to the user's homeserver
    pub(super) step: UserStep,
    pub(super) hs_blacklist: HsBlacklist,
    /// The per-user 404 backoff, shared by every task: it counts skipped passes
    pub(super) not_found_backoff: Arc<UserNotFoundBackoff>,
    /// The task's own backoff
    pub(super) backoff: TaskBackoff,
    /// The pause between two passes, see
    /// [`WatcherConfig::external_hs_monitoring_interval_ms`](nexus_common::WatcherConfig::external_hs_monitoring_interval_ms)
    pub(super) interval: Duration,
    pub(super) stop: StopSignal,
    /// What the task did since the supervisor's last tick, shared with the supervisor
    pub(super) counters: Arc<TickCounters>,
    /// The user's cursor on the homeserver, once a pass has read it: each pass moves it to the
    /// cursor it stored. `None` until a pass reads it, and while reading it fails.
    pub(super) cursor: Option<EventCursor>,
}

impl UserTask {
    /// The task's whole life: one pass per interval until it is asked to stop
    pub(super) async fn read_until_stopped(mut self) {
        let interval_ms = u64::try_from(self.interval.as_millis()).unwrap_or(u64::MAX);
        let mut wait = Duration::from_millis(rand::random_range(0..=interval_ms));
        while self.sleep_unless_stopped(wait).await {
            self.pass().await;
            wait = self.interval;
        }

        debug!("User task stopped");
    }

    /// One pass: [`Self::pre_run`], then [`Self::run`] and [`Self::post_run`] unless it skips
    async fn pass(&mut self) {
        if let Err(skip) = self.pre_run().await {
            self.counters.add_skip(skip);
            debug!(?skip, "Skipping this pass");
            return;
        }

        TickCounters::add(&self.counters.passes);
        let result = self.run().await;
        self.post_run(result).await;
    }

    /// Whether this pass reads the user, or why it is skipped. Checks, in order, and skips on
    /// the first "no": the homeserver blacklist, the shared 404 backoff (which counts this
    /// skipped pass), the task's own backoff.
    async fn pre_run(&self) -> Result<(), Skip> {
        if self
            .hs_blacklist
            .is_blacklisted(self.step.homeserver_id.as_ref())
        {
            return Err(Skip::Blacklisted);
        }

        if self.not_found_backoff.consume_skip(&self.user_pk).await {
            return Err(Skip::NotFound);
        }

        if self.backoff.is_active() {
            return Err(Skip::BackedOff);
        }

        Ok(())
    }

    /// Today's per-user step ([`UserStep::process_user`]), with no run budget, from the
    /// task's cursor, read first if the task holds none yet. The cursor the step leaves is
    /// carried to the next pass.
    async fn run(&mut self) -> Result<(), EventProcessorError> {
        let mut cursor = match self.cursor {
            Some(cursor) => cursor,
            None => self.step.stored_cursor(&self.user_pk.z32()).await?,
        };
        let cursor_before = cursor.id();

        let stop = &self.stop;
        let is_stopped = || stop.is_set();
        let result = self
            .step
            .process_user(&self.user_pk, &mut cursor, None, &is_stopped)
            .await;

        self.cursor = Some(cursor);
        if cursor.id() != cursor_before {
            TickCounters::add(&self.counters.passes_with_events);
        }
        result
    }

    /// Settles a pass's result on this user alone:
    ///
    /// | Result | Action |
    /// |---|---|
    /// | `Ok` | Clear the user's 404 backoff and the task's own backoff |
    /// | 404 for the user's stream | Record a failure in the 404 backoff |
    /// | An error that ends a homeserver's run in the key-based runner ([`EventProcessorError::should_not_retry_now`]) | Back off the task, see [`TaskBackoff`] |
    /// | Any other error | Log it; the user is read again at the next interval |
    ///
    /// A failed read of the user's cursor is settled the same way. A single event that fails
    /// has already gone to the retry queue in [`Self::run`].
    async fn post_run(&mut self, result: Result<(), EventProcessorError>) {
        let Err(err) = result else {
            self.not_found_backoff.record_success(&self.user_pk).await;
            self.backoff.clear();
            return;
        };

        if err.should_not_retry_now() {
            TickCounters::add(&self.counters.errors_should_not_retry_now);
            let pause = self.backoff.next_pause();
            self.backoff.record_failure();
            warn!(
                ?err,
                backoff_secs = pause.as_secs(),
                "User's pass failed; backing off this user's task",
            );
        } else if err.is_not_found() {
            TickCounters::add(&self.counters.errors_not_found);
            self.not_found_backoff.record_failure(&self.user_pk).await;
            warn!(
                ?err,
                "User event fetch returned 404; backing off this user for future passes"
            );
        } else {
            TickCounters::add(&self.counters.errors_other);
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
