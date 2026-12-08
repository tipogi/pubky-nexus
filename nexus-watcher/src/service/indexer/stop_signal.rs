use std::future::pending;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use tokio::sync::watch::{self, Receiver, Sender};
use tokio::time::Instant;

use super::RunOutcome;
use crate::errors::EventProcessorError;

/// Why and whether a key-based run stops before it has read all its users: shutdown, its
/// budget, the first error that ends it, or a panic in one user's pass.
///
/// Once set, the run starts no other user, a user whose request is in flight is left
/// unread, and a user whose events are being handled finishes the event they are on.
pub(super) struct StopSignal {
    /// Set by the budget, an error or a panic. Shutdown is read from [`Self::shutdown_rx`].
    /// A channel, so the run and every user waiting for a fetch are woken at once.
    stopped: Sender<bool>,
    shutdown_rx: Receiver<bool>,
    /// When the run's budget is spent
    deadline: Instant,
    budget_spent: AtomicBool,
    /// The first error that ended the run
    error: OnceLock<EventProcessorError>,
}

impl StopSignal {
    /// A signal for a run that starts now and may spend `budget`.
    pub(super) fn new(shutdown_rx: Receiver<bool>, budget: Duration) -> Self {
        Self {
            stopped: watch::channel(false).0,
            shutdown_rx,
            deadline: Instant::now() + budget,
            budget_spent: AtomicBool::new(false),
            error: OnceLock::new(),
        }
    }

    /// Whether the run must stop.
    pub(super) fn is_set(&self) -> bool {
        *self.stopped.borrow() || *self.shutdown_rx.borrow()
    }

    /// Stops the run if its budget is spent. Called after a piece of work, never before, so
    /// a run makes progress even when finding its users or a fetch alone spent the budget.
    pub(super) fn check_budget(&self) {
        if Instant::now() >= self.deadline {
            self.budget_spent.store(true, Ordering::SeqCst);
            self.set();
        }
    }

    /// Stops the run for `error`, which it returns once the users it started are done. The
    /// first error is kept.
    pub(super) fn fail(&self, error: EventProcessorError) {
        // A later error of the same run is logged where it happened
        let _ = self.error.set(error);
        self.set();
    }

    /// Stops the run because one of its users panicked. No error is kept: once the users
    /// it started are done, the run unwinds with that panic.
    pub(super) fn stop_for_panic(&self) {
        self.set();
    }

    fn set(&self) {
        self.stopped.send_replace(true);
    }

    /// Resolves once the run must stop. Any number of tasks may wait on it.
    pub(super) async fn stopped(&self) {
        let mut stopped_rx = self.stopped.subscribe();
        let mut shutdown_rx = self.shutdown_rx.clone();
        let shutdown = async move {
            if shutdown_rx.wait_for(|shutdown| *shutdown).await.is_err() {
                // No one is left to signal a shutdown
                pending::<()>().await;
            }
        };

        tokio::select! {
            // The sender is `self.stopped`, so the channel is open while this waits
            _ = stopped_rx.wait_for(|stopped| *stopped) => {}
            () = shutdown => {}
        }
    }

    /// Whether the run stopped at its budget.
    pub(super) fn budget_spent(&self) -> bool {
        self.budget_spent.load(Ordering::SeqCst)
    }

    /// How the run ended: with its first error, at its budget, or neither. A shutdown is
    /// neither, as is a run that read all its users.
    pub(super) fn outcome(&self) -> Result<RunOutcome, EventProcessorError> {
        match self.error.get() {
            Some(error) => Err(error.clone()),
            None if self.budget_spent() => Ok(RunOutcome::BudgetSpent),
            None => Ok(RunOutcome::Completed),
        }
    }
}
