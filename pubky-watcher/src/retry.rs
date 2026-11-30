//! The Retry hooks: how an Indexer's own [`Run`] hands an Event its Handler failed on back to
//! the Indexer, to be handled again later.
//!
//! Use them when your Run should set a failed Event aside for a Retry and go on with its
//! Batch, instead of failing. Retry is opt-in: implement [`RetryableError`] for your error
//! type and [`RetryQueue`] for your queue, and call [`dispatch_retryable_error`] from an
//! overridden [`Run::handle_error`], which fails fast by default. The crate sorts the failure
//! into a Missing dependency or a Transient failure; the queue, its timing and its limits are
//! the Indexer's.
//!
//! A Consumer ([`Watcher`](crate::Watcher)) has no Retry queue. When its Handler fails on an
//! Event, a Feed consumer's Run fails, and the next one reads the Batch again from the
//! Checkpoint the Indexer last stored. A Stream consumer ends that User pubkey's Batch at the
//! Checkpoint of the last Event handled, so the next Run starts at the Event that failed.

use tracing::{debug, warn};

#[cfg(doc)]
use crate::run::Run;

/// Sorts a Handler's failure for [`dispatch_retryable_error`].
///
/// Opt-in: [`Run`] does not require it. A Run that hands failed Events back for a Retry
/// implements it for its error type and calls `dispatch_retryable_error` from an overridden
/// [`handle_error`](Run::handle_error).
pub trait RetryableError: std::fmt::Display + Send + Sync {
    /// Whether the Run should stop, and the error be returned to the caller, instead of
    /// being handled as one Event's failure.
    /// [`dispatch_retryable_error`] checks it first.
    fn should_not_retry_now(&self) -> bool;

    /// Whether the failure is a Missing dependency: something the Event refers to has not
    /// been handled yet. Such an Event goes to [`RetryQueue::queue_missing_dependency`], any
    /// other to [`RetryQueue::queue_transient_failure`].
    fn is_missing_dependency(&self) -> bool;

    /// Whether the Event is worth a Retry. One that is not is dropped instead of reaching
    /// the [`RetryQueue`].
    fn should_enqueue_for_retry(&self) -> bool;
}

/// The Indexer's queue of Events to Retry. The implementation knows where an Event came
/// from, so it can tie the Retry to that Homeserver.
///
/// Used by [`dispatch_retryable_error`] once a failure is sorted as worth a Retry. The two
/// methods let an implementation schedule a Missing dependency and a Transient failure
/// differently. The queue, its timing and its limits are the Indexer's.
#[async_trait::async_trait]
pub trait RetryQueue<E, Err>: Send + Sync {
    /// Queues an Event whose failure is a Missing dependency
    /// ([`RetryableError::is_missing_dependency`]).
    async fn queue_missing_dependency(&self, event: &E) -> Result<(), Err>;

    /// Queues an Event whose failure is a Transient failure: any other one worth a Retry
    /// ([`RetryableError::should_enqueue_for_retry`]).
    async fn queue_transient_failure(&self, event: &E) -> Result<(), Err>;
}

/// Sorts `error`, a Handler's failure on `event`, with [`RetryableError`], and hands the
/// Event to `queue` when it is worth a Retry.
///
/// - An error that should not be retried now is returned, so the caller stops its Batch.
/// - One not worth a Retry is dropped.
/// - Otherwise the Event is queued on `queue`, as a Missing dependency or as a Transient
///   failure. Without a queue it is dropped.
///
/// Opt-in: call it from an overridden [`Run::handle_error`]. The default
/// `handle_error` fails fast without requiring [`RetryableError`].
pub async fn dispatch_retryable_error<E, Err>(
    event: &E,
    error: Err,
    queue: Option<&dyn RetryQueue<E, Err>>,
) -> Result<(), Err>
where
    E: Sync,
    Err: RetryableError,
{
    if error.should_not_retry_now() {
        warn!(error = %error, "Got should-not-retry-now error, stopping batch");
        return Err(error);
    }

    if !error.should_enqueue_for_retry() {
        debug!(error = %error, "Error not worth retrying, skipping event");
        return Ok(());
    }

    let Some(queue) = queue else {
        return Ok(());
    };

    if error.is_missing_dependency() {
        queue.queue_missing_dependency(event).await
    } else {
        warn!(error = %error, "Transient error, queuing event for retry");
        queue.queue_transient_failure(event).await
    }
}
