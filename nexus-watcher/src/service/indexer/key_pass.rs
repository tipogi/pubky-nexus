use std::collections::HashMap;
use std::{future::Future, panic::resume_unwind, sync::Arc, sync::LazyLock};

use nexus_common::models::user::UserHsCursor;
use opentelemetry::metrics::Counter;
use opentelemetry::{global, KeyValue};
use pubky::{EventCursor, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
use tracing::{debug, error, info, warn, Instrument};

use super::handle_event_read_from;
use super::homeserver::HsMapping;
use super::stop_signal::StopSignal;
use crate::errors::EventProcessorError;
use crate::events::retry::RetryScheduler;
use crate::events::{Event, EventHandler};
use crate::homeserver::{HomeserverClient, HsStreamEvent};
use crate::service::constants::KEY_PASS_TIME_LIMIT;
use crate::service::runner::UserNotFoundBackoff;
use crate::service::WritePermits;

/// Counter for per-user stream events an External HS returned at or below the
/// ordering floor — a replay of already-indexed data, or a regression against an
/// earlier event in the same batch. The whole batch is rejected before any handler
/// runs. Labelled by `hs_id` only to avoid per-user metric cardinality.
static OUT_OF_ORDER_CURSOR_EXTERNAL_HS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter(crate::METER_NAME)
        .u64_counter("watcher.external_hs.cursor.out_of_order")
        .with_description("Per-user stream events a homeserver returned out of cursor order")
        .build()
});

/// A key in a run's plan: who is read, on which homeserver, and from where.
///
/// The key's pass takes its homeserver from here and reads no other: the events request,
/// the binding check, the cursor floor and the cursor write, the homeserver the handler
/// fetches content from, the origin of a retry entry, and every log field and metric label
/// that names a homeserver.
#[derive(Debug, Clone)]
pub(super) struct PlannedKey {
    pub(super) pk: PublicKey,
    /// The homeserver the key is read on
    pub(super) homeserver: PubkyId,
    /// The key's stored cursor on [`Self::homeserver`] when the run was planned
    pub(super) cursor: EventCursor,
}

/// How a key's pass in a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyOutcome {
    /// Nothing is left of what was fetched for the key: every event was handled and the
    /// cursor reached is stored, or there was none
    Done,
    /// The run stopped before the key's last fetched event. The cursor of the last event
    /// handled, if any, is stored.
    Partial,
    /// The pass spent its time limit ([`KEY_PASS_TIME_LIMIT`]) before the key's last fetched
    /// event. The cursor of the last event handled is stored.
    LimitSpent,
    /// The homeserver does not know the key
    NotFound,
    /// The key's fetch or one of its events failed
    Failed,
}

impl KeyOutcome {
    /// Whether the run is done with the key, so the next one need not start with it. A key
    /// stopped by its time limit counts: it had its time and its cursor moved, so it takes
    /// its usual place in the next plan.
    pub(super) fn is_finished(self) -> bool {
        matches!(self, Self::Done | Self::LimitSpent | Self::NotFound)
    }
}

/// What [`KeyPass::settle`] made of a key's fetch.
#[derive(Debug)]
pub(super) struct PassEnd {
    /// How the pass ended. `None` when the key was not read: its fetch failed with the
    /// error in [`Self::stops_reading`].
    pub(super) outcome: Option<KeyOutcome>,
    /// The error the pass met after which reading must not go on now
    /// ([`EventProcessorError::should_not_retry_now`]): the key's homeserver is failing, or
    /// Nexus's own Neo4j or Redis is. The pass only reports it: what stops is the caller's
    /// to decide.
    pub(super) stops_reading: Option<EventProcessorError>,
}

/// The keys among `user_ids`, each with the cursor stored for it on the homeserver `hs_id`,
/// read from Redis in one call. An id that is not a public key is skipped.
pub(super) async fn keys_with_cursors(
    hs_id: &str,
    user_ids: &[String],
) -> Result<Vec<(PublicKey, EventCursor)>, EventProcessorError> {
    let mut valid_users: Vec<(PublicKey, &str)> = Vec::with_capacity(user_ids.len());
    for user_id in user_ids {
        let Ok(user_pk) = user_id.parse::<PublicKey>() else {
            warn!(%user_id, "Invalid user public key, skipping");
            continue;
        };
        valid_users.push((user_pk, user_id.as_str()));
    }

    let user_id_strs: Vec<&str> = valid_users.iter().map(|(_, id)| *id).collect();
    let cursors = UserHsCursor::read(&user_id_strs, hs_id).await?;

    let keys = valid_users
        .into_iter()
        .zip(cursors)
        .map(|((pk, _), cursor)| (pk, EventCursor::new(cursor)))
        .collect();

    Ok(keys)
}

/// The keys of a run's plan that it left unfinished, as the IDs the next run starts with:
/// the keys it never read, then the keys it cut short, each in their planned order. A key
/// whose pass was stopped by its time limit ([`KeyOutcome::LimitSpent`]) is not among them.
///
/// Were the ones cut short first again, a few keys whose events are slow to handle would
/// be in progress in every run, and the keys behind them would never start.
pub(super) fn unfinished_keys<'a>(
    planned: impl Iterator<Item = &'a PublicKey> + Clone,
    outcome_of: &HashMap<PublicKey, KeyOutcome>,
) -> Vec<String> {
    let never_read = planned.clone().filter(|pk| !outcome_of.contains_key(*pk));
    let cut_short = planned.filter(|pk| {
        outcome_of
            .get(*pk)
            .is_some_and(|outcome| !outcome.is_finished())
    });

    never_read.chain(cut_short).map(|pk| pk.z32()).collect()
}

/// Stops the run when the pass that holds it panics. It is dropped as the panic unwinds
/// the pass, so the other keys read the stop before their next event, without waiting for
/// the run to take the panicked task.
pub(super) struct StopsRunOnPanic<'a>(pub(super) &'a StopSignal);

impl Drop for StopsRunOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.stop_for_panic();
        }
    }
}

/// Gives each of `keys` its pass, in their order, up to `concurrency` of them at once, each
/// on a task of its own. A key starts when one in progress ends. Returns what each started
/// pass returned; a key the run never started has no entry.
///
/// Once `stop` is set, no other key is started. No task is ever aborted: this returns only
/// when each has ended. What a pass in progress does on a stop is the pass's own matter.
///
/// A pass that panics is expected to have set `stop` as it unwound (see
/// [`StopsRunOnPanic`]). Its panic is resumed once the other passes have ended: the run
/// then ends as a panic.
pub(super) async fn run_passes<K, T, F, Fut>(
    keys: impl IntoIterator<Item = K>,
    concurrency: usize,
    stop: &StopSignal,
    pass: F,
) -> Vec<T>
where
    F: Fn(K) -> Fut,
    Fut: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let concurrency = concurrency.max(1);
    let mut passes = JoinSet::new();
    let mut ended_passes = Vec::new();
    let mut panic = None;
    let mut record = |ended: Result<T, JoinError>| match ended {
        Ok(ended) => ended_passes.push(ended),
        // The pass set `stop` as it panicked. The first panic is kept.
        Err(error) if error.is_panic() => {
            panic.get_or_insert(error.into_panic());
        }
        // Only a runtime that is shutting down cancels a task: its key is left without
        // an entry
        Err(_) => {}
    };

    'keys: for key in keys {
        // A place frees when the run takes a key's ended pass
        while passes.len() >= concurrency {
            tokio::select! {
                biased;
                () = stop.stopped() => break 'keys,
                Some(ended) = passes.join_next() => record(ended),
            }
        }
        if stop.is_set() {
            break;
        }

        passes.spawn(pass(key).in_current_span());
    }

    while let Some(ended) = passes.join_next().await {
        record(ended);
    }

    if let Some(panic) = panic {
        resume_unwind(panic);
    }
    ended_passes
}

/// A key's pass, whoever runs it: one `/events-stream` request to the key's homeserver, then,
/// only with events, a write permit, the check that the key is still bound to that
/// homeserver, the events handled in order, the cursor write, and the retry entries of
/// failed events. Under the permit the pass has a time limit of its own
/// ([`KEY_PASS_TIME_LIMIT`]), read between two events.
///
/// It is bound to no homeserver: each call takes the homeserver from its [`PlannedKey`]. A
/// run gives a key its pass in two steps, so that it decides itself what may leave a fetch
/// and what a failing homeserver stops:
///
/// 1. [`Self::fetch`], which holds only the HTTP request and may be dropped;
/// 2. [`Self::settle`], which is never left before it returns.
pub(super) struct KeyPass {
    /// Max events the homeserver will send a key before closing the stream.
    /// Bounds execution time per key, preventing timeout and starvation.
    pub(super) limit: u16,

    /// The watcher's cap on database writers. A key takes one permit for the events it
    /// handles in a pass, and only when it has events.
    pub(super) write_permits: WritePermits,

    pub(super) event_handler: Arc<dyn EventHandler>,
    pub(super) client: Arc<dyn HomeserverClient>,
    pub(super) user_not_found_backoff: Arc<UserNotFoundBackoff>,

    /// Scheduler used to enqueue failed events onto the retry queue
    pub(super) retry_scheduler: Arc<RetryScheduler>,
}

impl KeyPass {
    /// Fetches the key's new events with one `/events-stream` request to its homeserver,
    /// from its cursor on.
    ///
    /// Each key gets its own `limit` budget, ensuring fair progress regardless of how many
    /// events other keys have produced.
    ///
    /// A fetch holds only its HTTP request and moves no cursor, so dropping it loses
    /// nothing.
    pub(super) async fn fetch(
        &self,
        key: &PlannedKey,
    ) -> Result<Vec<HsStreamEvent>, EventProcessorError> {
        self.client
            .user_events(&key.homeserver, &key.pk, key.cursor.id(), self.limit)
            .await
            .map_err(EventProcessorError::from)
    }

    /// Settles what [`Self::fetch`] gave for the key: handles its events in order and stores
    /// the cursor reached, and records a `404` or a read in the [`UserNotFoundBackoff`].
    ///
    /// The error after which reading must not go on now is not acted on here: it is returned
    /// in [`PassEnd::stops_reading`]. Any other error is the key's alone and is logged.
    ///
    /// Once the key's events are being handled this is never left before it returns: a stop
    /// is read from `stop` between two events, as is the pass's time limit
    /// ([`KEY_PASS_TIME_LIMIT`]).
    pub(super) async fn settle(
        &self,
        key: &PlannedKey,
        fetched: Result<Vec<HsStreamEvent>, EventProcessorError>,
        stop: &StopSignal,
    ) -> PassEnd {
        let (outcome, stops_reading) = match fetched {
            Ok(stream_events) => {
                self.index_under_write_permit(key, stream_events, stop)
                    .await
            }
            Err(err) if err.should_not_retry_now() => {
                return PassEnd {
                    outcome: None,
                    stops_reading: Some(err),
                };
            }
            Err(err) if err.is_not_found() => {
                warn!(
                    user_id = %key.pk.z32(), action = "skip_user", ?err,
                    "User event fetch returned 404; backing off this user for future runs",
                );
                (KeyOutcome::NotFound, None)
            }
            Err(err) => {
                error!(
                    user_id = %key.pk.z32(), action = "skip_user", ?err,
                    "Got error while processing user; continuing with next user",
                );
                (KeyOutcome::Failed, None)
            }
        };

        match outcome {
            KeyOutcome::Done | KeyOutcome::Partial | KeyOutcome::LimitSpent => {
                self.user_not_found_backoff.record_success(&key.pk).await
            }
            KeyOutcome::NotFound => self.user_not_found_backoff.record_failure(&key.pk).await,
            KeyOutcome::Failed => {}
        }

        PassEnd {
            outcome: Some(outcome),
            stops_reading,
        }
    }

    /// Indexes the events fetched for a single key, under one write permit. A key with no
    /// new events, as most are, ends here without a permit and without touching a database.
    ///
    /// The permit is held for at most [`KEY_PASS_TIME_LIMIT`] plus the event in progress: past
    /// the limit the batch is stopped between two events, and the permit is given back when
    /// this returns.
    ///
    /// Returns how the batch ended and, when it met one, the error after which reading must
    /// not go on now.
    ///
    /// Warns when the batch took more than [`KEY_PASS_TIME_LIMIT`] under the permit, however it
    /// ended.
    async fn index_under_write_permit(
        &self,
        key: &PlannedKey,
        stream_events: Vec<HsStreamEvent>,
        stop: &StopSignal,
    ) -> (KeyOutcome, Option<EventProcessorError>) {
        if stream_events.is_empty() {
            return (KeyOutcome::Done, None);
        }

        let user_id = key.pk.z32();
        let events_fetched = stream_events.len();
        let _permit = self.write_permits.acquire().await;
        // Started with the permit in hand, so the wait behind other keys is not counted
        let handling_started = Instant::now();

        let (outcome, stops_reading) = match self
            .index_batch_and_store_cursor(key, &user_id, stream_events, handling_started, stop)
            .await
        {
            Ok(outcome) => (outcome, None),
            Err(err) if err.should_not_retry_now() => (KeyOutcome::Failed, Some(err)),
            Err(err) => {
                error!(
                    %user_id, action = "skip_user", ?err,
                    "Got error while processing user; continuing with next user",
                );
                (KeyOutcome::Failed, None)
            }
        };

        let duration = handling_started.elapsed();
        if duration > KEY_PASS_TIME_LIMIT {
            warn!(
                %user_id, homeserver = %key.homeserver, action = "warn_slow_pass",
                handling_secs = duration.as_secs(),
                limit_secs = KEY_PASS_TIME_LIMIT.as_secs(),
                events_fetched,
                ?outcome,
                "Handling the key's events took longer than the time limit of a pass",
            );
        }

        (outcome, stops_reading)
    }

    /// Runs the events fetched for a single key through their checks and handlers, then
    /// stores the cursor reached. `handling_started` is when the key took its write permit:
    /// the clock of the pass's time limit.
    async fn index_batch_and_store_cursor(
        &self,
        key: &PlannedKey,
        user_id: &str,
        stream_events: Vec<HsStreamEvent>,
        handling_started: Instant,
        stop: &StopSignal,
    ) -> Result<KeyOutcome, EventProcessorError> {
        let hs_id: &str = key.homeserver.as_ref();

        // The run may have stopped while the key waited for a permit
        if stop.is_set() {
            debug!(%user_id, "Run stopped; leaving the fetched events to the next run");
            return Ok(KeyOutcome::Partial);
        }

        // The run listed its keys when it started and reaches each one later, so the
        // mapping may have changed since. Events fetched from a homeserver the key is no
        // longer read on are left alone, cursor included: after a move they may be the
        // wipe of what the user took along.
        let mapping = HsMapping::stored(user_id, hs_id).await?;
        if !HsMapping::reads_here(mapping.as_ref()) {
            info!(
                %user_id, ?mapping, action = "skip_user",
                "User's mapping to this homeserver is stale, points to another homeserver or is gone; leaving the fetched events unread",
            );
            return Ok(KeyOutcome::Done);
        }

        let (latest_cursor, result) = self
            .process_key_events(key, user_id, stream_events, handling_started, stop)
            .await;

        if let Some(cursor_val) = latest_cursor {
            if let Err(write_err) = UserHsCursor::write(user_id, hs_id, cursor_val).await {
                error!(
                    %user_id, %cursor_val, ?write_err,
                    "Best-effort cursor persist failed; events may be re-processed on next run",
                );
            }
        }

        result
    }

    /// Processes already-fetched events for a single key's stream.
    ///
    /// The key's cursor, the one stored for its homeserver when the run was planned, acts
    /// as the initial ordering floor so that events at or below what we have already
    /// indexed are rejected. The complete batch is validated before any handler runs.
    ///
    /// Returns the latest cursor that is safe to persist, plus the processing
    /// result: whether the whole batch was handled, `stop` cut it short, or the pass spent
    /// its time limit ([`KEY_PASS_TIME_LIMIT`], counted from `handling_started`). Cursor
    /// advancement is intentionally skipped for `UserIdMismatch` and handler errors so
    /// those events are fetched again on the next run.
    async fn process_key_events(
        &self,
        key: &PlannedKey,
        user_id: &str,
        stream_events: Vec<HsStreamEvent>,
        handling_started: Instant,
        stop: &StopSignal,
    ) -> (Option<u64>, Result<KeyOutcome, EventProcessorError>) {
        let hs_id: &str = key.homeserver.as_ref();

        let mut cursor_floor = key.cursor.id();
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

        for (position, stream_event) in stream_events.into_iter().enumerate() {
            // The pass's time limit is read between two events, never before the first, so
            // every pass handles at least one. It is read before the run's stop: a pass that
            // spent it ends as stopped by it, whatever else stopped.
            if position > 0 && handling_started.elapsed() > KEY_PASS_TIME_LIMIT {
                return (latest_cursor, Ok(KeyOutcome::LimitSpent));
            }

            if stop.is_set() {
                debug!(%user_id, "Run stopped; leaving the rest of the batch to the next run");
                return (latest_cursor, Ok(KeyOutcome::Partial));
            }

            let cursor_id = stream_event.cursor;

            // External homeservers must not index another user's URI.
            // Validate the raw resource before [Event::from_stream_event],
            // because a foreign user PK with an unsupported path would
            // return Ok(None) thus skipping but also advancing latest_cursor.
            if let Err(err) = Self::validate_user_id(hs_id, &stream_event, user_id) {
                return (latest_cursor, Err(err));
            }

            match Event::from_stream_event(&stream_event) {
                Ok(Some(event)) => {
                    // The handler fetches content from, and a retry entry is queued with,
                    // the homeserver that delivered the event: the key's
                    let handled = handle_event_read_from(
                        &event,
                        &key.homeserver,
                        self.event_handler.as_ref(),
                        &self.retry_scheduler,
                    )
                    .await;
                    if let Err(err) = handled {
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
            stop.check_budget();
        }

        (latest_cursor, Ok(KeyOutcome::Done))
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
}
