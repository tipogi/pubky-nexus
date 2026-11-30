//! The [`EventHandler`]: the trait an Indexer implements to give a Consumer
//! ([`Watcher`](crate::Watcher)) its Handler.

/// The Handler: the Indexer's code that gives an Event its meaning, e.g. indexing or storing
/// it.
///
/// A Consumer ([`Watcher`](crate::Watcher)) is given one. A failure fails a Feed consumer's
/// Run, so the Indexer starts the next one from the Checkpoint it last stored. On a Stream
/// consumer it ends that User pubkey's Batch only, at the Checkpoint of the last Event
/// handled.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not the Handler of `{E}` needed here",
    note = "`Missing` means the builder was given no Handler: give it one with `.handler(..)` before `.build()`",
    note = "any other type must implement `EventHandler<{E}, {Err}>`"
)]
#[async_trait::async_trait]
pub trait EventHandler<E, Err>: Send + Sync {
    /// Handles `event`. An error is given back as
    /// [`WatcherError::Handler`](crate::WatcherError::Handler): by a
    /// [`FeedConsumer`](crate::FeedConsumer) as its Run's error, by a
    /// [`StreamConsumer`](crate::StreamConsumer) in
    /// [`StreamOutcome::failures`](crate::StreamOutcome::failures).
    ///
    /// `Ok` is how the Handler moves past an Event it chooses to skip, one it can never
    /// handle: the Consumer takes it as handled, the Checkpoint moves past it, and it counts
    /// in `handled_events`. Return an error for an Event a later Run should hand to the
    /// Handler again.
    ///
    /// A panic stops a Stream consumer's Run with
    /// [`StopReason::Panicked`](crate::StopReason::Panicked), and the next Run hands the same
    /// Event to the Handler again. It fails a Feed consumer's Run with
    /// [`WatcherError::Panicked`](crate::WatcherError::Panicked), and the next Run reads the
    /// Batch again. Either holds only when panics unwind: under `panic = "abort"` the process
    /// ends.
    ///
    /// A call may be cancelled between two awaits, when the caller drops the future of the
    /// call's Run (see [`run_on_own_task`](crate::run::run_on_own_task#cancel-safety)): the rest
    /// of `handle` does not run, and the Event is handed to the Handler again by a later Run.
    /// Write it so that an Event left half-handled that way is handled whole the next time.
    /// The shutdown signal never cancels a call.
    async fn handle(&self, event: &E) -> Result<(), Err>;
}
