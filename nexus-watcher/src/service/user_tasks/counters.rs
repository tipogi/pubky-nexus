use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tracing::info;

use super::user_task::Skip;

/// What the supervisor and its user tasks did since the supervisor's last tick. The tasks and
/// the supervisor add to it; the supervisor reads and resets it once per tick, see
/// [`Self::log_and_reset`].
#[derive(Default)]
pub(super) struct TickCounters {
    /// Tasks the supervisor started
    pub(super) started: AtomicU64,
    /// Tasks that ended by themselves, once asked to stop
    pub(super) stopped: AtomicU64,
    /// Tasks that panicked
    pub(super) panicked: AtomicU64,
    /// Passes that read the user (not skipped)
    pub(super) passes: AtomicU64,
    /// Passes that moved the task's cursor: they handled at least one event and stored its
    /// cursor, or found a later one stored when that write failed
    pub(super) passes_with_events: AtomicU64,
    /// Passes skipped because the user's homeserver is blacklisted
    pub(super) skipped_blacklist: AtomicU64,
    /// Passes skipped because the user is in the 404 backoff
    pub(super) skipped_not_found: AtomicU64,
    /// Passes skipped because the task's own backoff has not expired
    pub(super) skipped_backoff: AtomicU64,
    /// Passes that failed with a 404 for the user's stream
    pub(super) errors_not_found: AtomicU64,
    /// Passes that failed with an error of the `should_not_retry_now` class
    pub(super) errors_should_not_retry_now: AtomicU64,
    /// Passes that failed with any other error
    pub(super) errors_other: AtomicU64,
}

impl TickCounters {
    /// Adds one to `counter`
    pub(super) fn add(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds one to the counter of passes skipped for `skip`
    pub(super) fn add_skip(&self, skip: Skip) {
        Self::add(match skip {
            Skip::Blacklisted => &self.skipped_blacklist,
            Skip::NotFound => &self.skipped_not_found,
            Skip::BackedOff => &self.skipped_backoff,
        });
    }

    /// Logs every counter in one line, with `alive` running tasks and the `elapsed` time the
    /// counters cover, and resets them to zero
    pub(super) fn log_and_reset(&self, alive: usize, elapsed: Duration) {
        let take = |counter: &AtomicU64| counter.swap(0, Ordering::Relaxed);
        info!(
            elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            tasks_alive = alive,
            tasks_started = take(&self.started),
            tasks_stopped = take(&self.stopped),
            tasks_panicked = take(&self.panicked),
            passes = take(&self.passes),
            passes_with_events = take(&self.passes_with_events),
            skipped_blacklist = take(&self.skipped_blacklist),
            skipped_not_found = take(&self.skipped_not_found),
            skipped_backoff = take(&self.skipped_backoff),
            errors_not_found = take(&self.errors_not_found),
            errors_should_not_retry_now = take(&self.errors_should_not_retry_now),
            errors_other = take(&self.errors_other),
            "User tasks tick",
        );
    }
}
