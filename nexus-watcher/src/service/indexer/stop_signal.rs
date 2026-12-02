use std::future::{pending, poll_fn, Future};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::task::Poll;
use std::time::Duration;

use futures::task::AtomicWaker;
use tokio::sync::watch::Receiver;
use tokio::time::Instant;

use super::RunOutcome;
use crate::errors::EventProcessorError;

/// Why and whether a key-based run stops before it has read all its users: shutdown, its
/// budget, the first error that ends it, or a panic in one user's turn.
///
/// Once set, the run starts no other fetch and no other user, and the users it started
/// finish the event they are on.
pub(super) struct StopSignal {
    /// Set by the budget, an error or a panic. Shutdown is read from [`Self::shutdown_rx`].
    stopped: AtomicBool,
    /// Wakes [`Self::stopped`] when the flag is set
    waker: AtomicWaker,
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
            stopped: AtomicBool::new(false),
            waker: AtomicWaker::new(),
            shutdown_rx,
            deadline: Instant::now() + budget,
            budget_spent: AtomicBool::new(false),
            error: OnceLock::new(),
        }
    }

    /// Whether the run must stop.
    pub(super) fn is_set(&self) -> bool {
        self.stopped.load(Ordering::SeqCst) || *self.shutdown_rx.borrow()
    }

    /// Stops the run if its budget is spent. Called after a piece of work, never before, so
    /// a run makes progress even when finding its users or a fetch alone spent the budget.
    /// The one fetch it is called within is the halving of a group that answered `404`,
    /// which may take many requests.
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
        self.stopped.store(true, Ordering::SeqCst);
        self.waker.wake();
    }

    /// Resolves once the run must stop. Polled by one task at a time.
    pub(super) async fn stopped(&self) {
        let mut shutdown_rx = self.shutdown_rx.clone();
        let mut shutdown = pin!(async move {
            if shutdown_rx.wait_for(|shutdown| *shutdown).await.is_err() {
                // No one is left to signal a shutdown
                pending::<()>().await;
            }
        });

        poll_fn(|cx| {
            self.waker.register(cx.waker());
            if self.is_set() {
                return Poll::Ready(());
            }
            shutdown.as_mut().poll(cx)
        })
        .await;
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
