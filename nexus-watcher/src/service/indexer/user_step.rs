use std::sync::{Arc, LazyLock};

use tokio::time::Instant;

use crate::errors::EventProcessorError;
use crate::events::retry::RetryScheduler;
use crate::events::{Event, EventHandler};
use crate::homeserver::{HomeserverClient, HsStreamEvent};
use nexus_common::db::kv::RedisResult;
use nexus_common::models::user::UserHsCursor;
use opentelemetry::metrics::Counter;
use opentelemetry::{global, KeyValue};
use pubky::{EventCursor, PublicKey};
use pubky_social_specs::PubkyId;
use tracing::{debug, error, info};

use super::hs_mapping::HsMapping;
use super::{index_event_read_from, settle_event_error};

/// Counter for per-user stream events a homeserver returned at or below the
/// ordering floor — a replay of already-indexed data, or a regression against an
/// earlier event in the same batch. The whole batch is rejected before any handler
/// runs. Labelled by `hs_id` only to avoid per-user metric cardinality.
static OUT_OF_ORDER_CURSOR_EXTERNAL_HS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter(crate::METER_NAME)
        .u64_counter("watcher.external_hs.cursor.out_of_order")
        .with_description("Per-user stream events a homeserver returned out of cursor order")
        .build()
});

/// One user's step of a per-user read, moved out of [`KeyBasedEventProcessor`] so that its
/// run and a user's task ([`UserTask`]) take the same step: one `/events-stream` request from
/// the user's cursor, the check that the user is still bound to [`Self::homeserver_id`], the
/// events handled in order, and the cursor write.
///
/// [`KeyBasedEventProcessor`]: super::KeyBasedEventProcessor
/// [`UserTask`]: crate::service::user_tasks
pub(crate) struct UserStep {
    /// The HS endpoint events are fetched from, and the origin of their retry entries
    pub homeserver_id: PubkyId,

    /// Max events the homeserver will send before closing the stream.
    /// Bounds execution time per user, preventing timeout and starvation.
    pub limit: u16,

    pub event_handler: Arc<dyn EventHandler>,
    pub client: Arc<dyn HomeserverClient>,

    /// Scheduler used to enqueue failed events onto the retry queue
    pub retry_scheduler: Arc<RetryScheduler>,
}

impl UserStep {
    /// Subscribes to the event stream for a single user and processes incoming events.
    ///
    /// Each user gets their own `limit` budget, ensuring fair progress regardless
    /// of how many events other users have produced.
    ///
    /// `cursor` is the user's stored cursor on this homeserver. It is moved to the cursor this
    /// step stores, if any, so a caller that keeps it reads on from there. When that write
    /// fails, it is moved to the cursor stored now, if that can be read: a write below the
    /// stored cursor is refused, and reading on from the old one would fetch the same batch
    /// again on every step.
    ///
    /// `is_stopped` is read between two events: once it holds, the step stops after the event
    /// in progress and stores the cursor reached. So is `deadline`, if any: see
    /// [`KeyBasedEventProcessor::budget`](super::KeyBasedEventProcessor::budget).
    #[tracing::instrument(name = "dx.user_events.process", skip_all, fields(user_id = %user_pk.z32()))]
    pub(crate) async fn process_user(
        &self,
        user_pk: &PublicKey,
        cursor: &mut EventCursor,
        deadline: Option<Instant>,
        is_stopped: &(dyn Fn() -> bool + Sync),
    ) -> Result<(), EventProcessorError> {
        let hs_id: &str = self.homeserver_id.as_ref();
        let stream_events = self
            .client
            .user_events(&self.homeserver_id, user_pk, cursor.id(), self.limit)
            .await?;

        let user_id = user_pk.z32();
        if stream_events.is_empty() {
            return Ok(());
        }

        // The caller found the user on this homeserver earlier (a run when it listed its users,
        // a user's task on the tick that started it), so the mapping may have changed since.
        // Events fetched from a homeserver the user is no longer read on are left alone,
        // cursor included: after a move they may be the wipe of what the user took along.
        let mapping = HsMapping::stored(&user_id, &self.homeserver_id).await?;
        if !HsMapping::reads_here(mapping.as_ref()) {
            info!(
                %user_id, ?mapping, action = "skip_user",
                "User's mapping to this homeserver is stale, points to another homeserver or is gone; leaving the fetched events unread",
            );
            return Ok(());
        }

        let (latest_cursor, result) = self
            .process_user_events(
                hs_id,
                &user_id,
                cursor.id(),
                stream_events,
                deadline,
                is_stopped,
            )
            .await;

        if let Some(cursor_val) = latest_cursor {
            match UserHsCursor::write(&user_id, hs_id, cursor_val).await {
                Ok(()) => *cursor = EventCursor::new(cursor_val),
                Err(write_err) => {
                    error!(
                        %user_id, %cursor_val, ?write_err,
                        "Best-effort cursor persist failed; events may be re-processed on next run",
                    );
                    // When the stored cursor cannot be read either, the old one is kept
                    if let Ok(stored) = self.stored_cursor(&user_id).await {
                        *cursor = stored;
                    }
                }
            }
        }

        result
    }

    /// Processes already-fetched events for a single user stream.
    ///
    /// `persisted_cursor` is the user's currently stored cursor for this
    /// homeserver; it acts as the initial ordering floor so that events at or
    /// below what we have already indexed are rejected. The complete batch is
    /// validated before any handler runs.
    ///
    /// Returns the latest cursor that is safe to persist, plus the processing
    /// result. Cursor advancement is intentionally skipped for `UserIdMismatch`
    /// and handler errors so those events are fetched again on the next run.
    async fn process_user_events(
        &self,
        hs_id: &str,
        user_id: &str,
        persisted_cursor: u64,
        stream_events: Vec<HsStreamEvent>,
        deadline: Option<Instant>,
        is_stopped: &(dyn Fn() -> bool + Sync),
    ) -> (Option<u64>, Result<(), EventProcessorError>) {
        if is_stopped() {
            debug!(%user_id, "Stop detected; exiting event loop");
            return (None, Ok(()));
        }

        let mut cursor_floor = persisted_cursor;
        for stream_event in &stream_events {
            let cursor_id = stream_event.cursor;
            if cursor_id <= cursor_floor {
                OUT_OF_ORDER_CURSOR_EXTERNAL_HS
                    .add(1, &[KeyValue::new("hs_id", hs_id.to_string())]);
                return (
                    None,
                    Err(EventProcessorError::EventCursorOutOfOrder {
                        hs_id: hs_id.into(),
                        user_id: user_id.into(),
                        cursor: cursor_id,
                        cursor_floor,
                    }),
                );
            }
            cursor_floor = cursor_id;
        }

        let mut latest_cursor: Option<u64> = None;

        for stream_event in stream_events {
            if is_stopped() {
                debug!(%user_id, "Stop detected; exiting event loop");
                break;
            }

            let cursor_id = stream_event.cursor;

            // A homeserver must not index another user's URI.
            // Validate the raw resource before [Event::from_stream_event],
            // because a foreign user PK with an unsupported path would
            // return Ok(None) thus skipping but also advancing latest_cursor.
            if let Err(err) = Self::validate_user_id(hs_id, &stream_event, user_id) {
                return (latest_cursor, Err(err));
            }

            match Event::from_stream_event(&stream_event) {
                Ok(Some(event)) => {
                    if let Err(err) = self.index_event(&event).await {
                        return (latest_cursor, Err(err));
                    }
                }
                Ok(None) => { /* resource not handled by Nexus, skip */ }
                Err(e) => {
                    error!(
                        %user_id,
                        %cursor_id,
                        error = %e,
                        "Skipping unparseable stream event"
                    );
                }
            }

            // Advance after successful handling, unsupported resources, or
            // logged parse errors. UserIdMismatch and handler errors return
            // before this point, so their cursor is not persisted.
            latest_cursor = Some(cursor_id);

            // Checked after an event, not before, so every fetched batch makes progress even
            // when the fetch alone spent the budget.
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                debug!(%user_id, "Run budget spent; leaving the rest of the batch to the next run");
                break;
            }
        }

        (latest_cursor, Ok(()))
    }

    fn validate_user_id(
        hs_id: &str,
        stream_event: &HsStreamEvent,
        expected_user_id: &str,
    ) -> Result<(), EventProcessorError> {
        let event_user_id = stream_event.owner().z32();
        if event_user_id != expected_user_id {
            return Err(EventProcessorError::UserIdMismatch {
                hs_id: hs_id.into(),
                expected_user_id: expected_user_id.into(),
                event_user_id,
            });
        }

        Ok(())
    }

    /// The user's cursor stored for this homeserver, or the start of the stream when none is
    pub(crate) async fn stored_cursor(&self, user_id: &str) -> RedisResult<EventCursor> {
        let stored = UserHsCursor::read(&[user_id], self.homeserver_id.as_ref())
            .await?
            .into_iter()
            .next()
            .unwrap_or_default();
        Ok(EventCursor::new(stored))
    }

    /// Indexes an event, and settles its failure as
    /// [`TEventProcessor::handle_event`](super::TEventProcessor::handle_event) does.
    async fn index_event(&self, event: &Event) -> Result<(), EventProcessorError> {
        index_event_read_from(event, &self.homeserver_id, &self.event_handler, |e| {
            settle_event_error(event, e, &self.homeserver_id, Some(&self.retry_scheduler))
        })
        .await
    }
}
