use std::{
    collections::HashMap,
    panic::resume_unwind,
    sync::{Arc, LazyLock},
    time::Duration,
};

use crate::errors::EventProcessorError;
use crate::events::Event;
use crate::homeserver::{HomeserverClient, HsStreamEvent};
use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::models::user::UserHsCursor;
use opentelemetry::metrics::Counter;
use opentelemetry::{global, KeyValue};
use pubky::{EventCursor, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::watch::Receiver;
use tokio::task::{JoinError, JoinSet};
use tracing::{debug, error, info, warn, Instrument};

use super::homeserver::HsMapping;
use super::stop_signal::StopSignal;
use super::{RunOutcome, TEventProcessor};
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::service::runner::{UserNotFoundBackoff, UserResumePoints};
use crate::service::user_hs_resolver;
use crate::service::{WritePermits, KEY_BASED_SLOW_RUN_MARGIN};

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

/// A user in a run's plan.
#[derive(Debug, Clone)]
struct PlannedUser {
    pk: PublicKey,
    /// The user's stored cursor when the run listed its users
    cursor: EventCursor,
}

/// How a user's pass in a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UserOutcome {
    /// Nothing is left of what was fetched for the user: every event was handled and the
    /// cursor reached is stored, or there was none
    Done,
    /// The run stopped before the user's last fetched event. The cursor of the last event
    /// handled, if any, is stored.
    Partial,
    /// The homeserver does not know the user
    NotFound,
    /// The user's fetch or one of their events failed, with an error that does not stop
    /// the run
    Failed,
}

impl UserOutcome {
    /// Whether the run is done with the user, so the next one need not start with them.
    fn is_finished(self) -> bool {
        matches!(self, Self::Done | Self::NotFound)
    }
}

/// Stops the run when the user pass that holds it panics. It is dropped as the panic unwinds
/// the pass, so the other users read the stop before their next event, without waiting for
/// the run to take the panicked task.
struct StopsRunOnPanic<'a>(&'a StopSignal);

impl Drop for StopsRunOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.stop_for_panic();
        }
    }
}

/// Event processor for a homeserver read per key, through the user-specific `/events-stream`
/// endpoint: a third-party (external) HS, or the primary when it is read per key
pub struct KeyBasedEventProcessor {
    /// The HS endpoint this processor fetches events from
    pub homeserver_id: PubkyId,

    /// Max events the homeserver will send a user before closing the stream.
    /// Bounds execution time per user, preventing timeout and starvation.
    pub limit: u16,

    /// Users the run has in progress at once, each on a task of their own: one
    /// `/events-stream` request, then the user's events handled one after the other, in the
    /// order the homeserver sent them, then their cursor write. It is also the most
    /// requests the run keeps in flight on the homeserver.
    pub user_concurrency: usize,

    /// The watcher's cap on database writers. A user takes one permit for their whole batch,
    /// and only when it has events.
    pub write_permits: WritePermits,

    pub event_handler: Arc<dyn EventHandler>,
    pub client: Arc<dyn HomeserverClient>,
    pub user_not_found_backoff: Arc<UserNotFoundBackoff>,

    /// HS PKs that should not be indexed. Defense-in-depth: the runner already
    /// excludes these from `pre_run`, but the processor refuses to run for a
    /// blacklisted HS too.
    pub hs_blacklist: HsBlacklist,

    /// Scheduler used to enqueue failed events onto the retry queue
    pub retry_scheduler: Arc<RetryScheduler>,

    pub shutdown_rx: Receiver<bool>,

    /// The users this homeserver's runs left unfinished, so a run that stops leaves the next
    /// run the users it did not finish: first the ones it never read, then the ones it
    /// cut short
    pub user_resume_points: Arc<UserResumePoints>,

    /// How long a run may spend on this homeserver, so it cannot hold up the other
    /// homeservers of its loop. Once spent, the run starts no other user, lets the users
    /// whose events it is handling finish the event in progress, keeps the cursors they
    /// reached, and ends with [`RunOutcome::BudgetSpent`].
    pub budget: Duration,
}

#[async_trait::async_trait]
impl TEventProcessor for KeyBasedEventProcessor {
    fn event_handler(&self) -> &Arc<dyn EventHandler> {
        &self.event_handler
    }

    fn instance_name(&self) -> &'static str {
        "KeyBasedEventProcessor"
    }

    fn retry_scheduler(&self) -> Option<&Arc<RetryScheduler>> {
        Some(&self.retry_scheduler)
    }

    fn homeserver_id(&self) -> &PubkyId {
        &self.homeserver_id
    }

    async fn run_internal(self: Arc<Self>) -> Result<RunOutcome, EventProcessorError> {
        let hs_id = self.homeserver_id.to_string();

        // Blacklisted HSs must never be indexed. The runner already excludes
        // them from `pre_run`, so reaching here is unexpected.
        if self.hs_blacklist.is_blacklisted(&hs_id) {
            error!(action = "abort_hs", "Refusing to process blacklisted HS");
            return Err(EventProcessorError::HsBlacklisted { hs_id });
        }

        // A format-valid id need not be a curve point, and then no user's stream on it can
        // be read. That never changes, so the run stops here instead of failing every user.
        self.homeserver_id.to_public_key().map_err(|e| {
            EventProcessorError::SpecValidation(format!("{hs_id} is not a valid public key: {e}"))
        })?;
        let stop = Arc::new(StopSignal::new(self.shutdown_rx.clone(), self.budget));

        let users = self
            .plan()
            .await
            .inspect_err(|e| error!(error = ?e, "Failed to resolve users"))?;

        if users.is_empty() {
            debug!("No users, skipping");
            return Ok(RunOutcome::Completed);
        }

        info!(user_count = users.len(), "Found users");
        let outcome_of: HashMap<PublicKey, UserOutcome> = self
            .run_user_passes(&users, &stop)
            .await
            .into_iter()
            .collect();

        // The users the run never read come before the ones it cut short. Were the ones
        // cut short first again, a few users whose events are slow to handle would be in
        // progress in every run, and the users behind them would never start.
        let never_read = users
            .iter()
            .filter(|user| !outcome_of.contains_key(&user.pk));
        let cut_short = users.iter().filter(|user| {
            outcome_of
                .get(&user.pk)
                .is_some_and(|outcome| !outcome.is_finished())
        });
        let unfinished: Vec<String> = never_read
            .chain(cut_short)
            .map(|user| user.pk.z32())
            .collect();

        if stop.budget_spent() {
            info!(
                action = "stop_hs",
                budget_secs = self.budget.as_secs(),
                users_left = unfinished.len(),
                "Run budget spent; the next run starts with the users left",
            );
        }
        self.user_resume_points
            .record_unfinished(&hs_id, unfinished)
            .await;

        stop.outcome()
    }

    fn slow_run_threshold(&self) -> Option<Duration> {
        Some(self.budget + KEY_BASED_SLOW_RUN_MARGIN)
    }
}

impl KeyBasedEventProcessor {
    /// The plan: the users this run reads, in the order they start, each with their stored
    /// cursor. The users the last run left unfinished come first, and the users a previous
    /// `404` backs off for this run (see [`UserNotFoundBackoff`]) are left out.
    ///
    /// Every graph and Redis read a run makes before it handles a user is made here.
    async fn plan(&self) -> Result<Vec<PlannedUser>, EventProcessorError> {
        let mut users = self.resolve_users_with_cursors().await?;
        self.user_resume_points
            .order(self.homeserver_id.as_ref(), &mut users)
            .await;

        let mut planned = Vec::with_capacity(users.len());
        for (pk, cursor) in users {
            if self.user_not_found_backoff.consume_skip(&pk).await {
                debug!(
                    user_id = %pk.z32(), action = "skip_user",
                    "Skipping user due to prior 404 (NotFound404) backoff",
                );
                continue;
            }
            planned.push(PlannedUser { pk, cursor });
        }

        Ok(planned)
    }

    /// Gives each of `users` their pass, in their order, up to [`Self::user_concurrency`] of
    /// them at once, each on a task of their own. A user starts when one in progress ends.
    /// Returns how each user's pass ended; a user the run never read has no entry.
    ///
    /// Once `stop` is set, no other user is started. No task is ever aborted: the run
    /// returns only when each has ended. A user waiting for the homeserver's answer ends
    /// at once, unread; a user whose events are being handled ends after the event they
    /// are on and their cursor write, so no Neo4j or Redis call is cut short.
    ///
    /// A panic in one user's pass stops the run the same way (see [`StopsRunOnPanic`]), and
    /// is resumed once the other users have ended: the run then ends as a panic.
    async fn run_user_passes(
        self: &Arc<Self>,
        users: &[PlannedUser],
        stop: &Arc<StopSignal>,
    ) -> Vec<(PublicKey, UserOutcome)> {
        let user_concurrency = self.user_concurrency.max(1);
        let mut passes = JoinSet::new();
        let mut outcomes = Vec::with_capacity(users.len());
        let mut panic = None;
        let mut record = |ended: Result<Option<(PublicKey, UserOutcome)>, JoinError>| match ended {
            Ok(outcome) => outcomes.extend(outcome),
            // The pass set `stop` as it panicked. The first panic is kept.
            Err(error) if error.is_panic() => {
                panic.get_or_insert(error.into_panic());
            }
            // Only a runtime that is shutting down cancels a task: its user is left
            // without an outcome
            Err(_) => {}
        };

        'users: for user in users {
            // A place frees when the run takes a user's ended pass
            while passes.len() >= user_concurrency {
                tokio::select! {
                    biased;
                    () = stop.stopped() => break 'users,
                    Some(ended) = passes.join_next() => record(ended),
                }
            }
            if stop.is_set() {
                break;
            }

            let (this, stop, user) = (self.clone(), stop.clone(), user.clone());
            passes.spawn(async move { this.user_pass(user, &stop).await }.in_current_span());
        }

        while let Some(ended) = passes.join_next().await {
            record(ended);
        }

        if let Some(panic) = panic {
            resume_unwind(panic);
        }
        outcomes
    }

    /// Resolves monitored users on this homeserver and reads their cursors from Redis.
    #[tracing::instrument(name = "dx.users.resolve", skip_all)]
    async fn resolve_users_with_cursors(
        &self,
    ) -> Result<Vec<(PublicKey, EventCursor)>, EventProcessorError> {
        let hs_id: &str = self.homeserver_id.as_ref();
        let user_ids = user_hs_resolver::get_user_ids_by_homeserver(hs_id).await?;
        debug!(user_count = user_ids.len(), "Resolved users");

        let mut valid_users: Vec<(PublicKey, &str)> = Vec::with_capacity(user_ids.len());
        for user_id in &user_ids {
            let Ok(user_pk) = user_id.parse::<PublicKey>() else {
                warn!(%user_id, "Invalid user public key, skipping");
                continue;
            };
            valid_users.push((user_pk, user_id.as_str()));
        }

        let user_id_strs: Vec<&str> = valid_users.iter().map(|(_, id)| *id).collect();
        let cursors = UserHsCursor::read(&user_id_strs, hs_id).await?;

        let users = valid_users
            .into_iter()
            .zip(cursors)
            .map(|((pk, _), cursor)| (pk, EventCursor::new(cursor)))
            .collect();

        Ok(users)
    }

    /// One user's pass: fetches their new events with one `/events-stream` request, handles
    /// them in order, and stores the cursor reached. Records a `404` or a read in the
    /// [`UserNotFoundBackoff`], and sets `stop` on the error that stops the homeserver's run
    /// or once the budget is spent. Any other error is the user's alone and is logged.
    ///
    /// Each user gets their own `limit` budget, ensuring fair progress regardless of how
    /// many events other users have produced.
    ///
    /// Returns `None` when the user was not read: the run stopped before the homeserver
    /// answered, or the fetch failed with the error that stops the run. A fetch holds only
    /// its HTTP request and moves no cursor, so leaving it loses nothing. Once the user's
    /// events are being handled the pass is never left before it returns: a stop is read
    /// from `stop` between two events.
    #[tracing::instrument(name = "dx.user_events.process", skip_all, fields(user_id = %user.pk.z32()))]
    async fn user_pass(
        &self,
        user: PlannedUser,
        stop: &StopSignal,
    ) -> Option<(PublicKey, UserOutcome)> {
        let _stops_run_on_panic = StopsRunOnPanic(stop);
        let fetch =
            self.client
                .user_events(&self.homeserver_id, &user.pk, user.cursor.id(), self.limit);
        let fetched = tokio::select! {
            biased;
            () = stop.stopped() => return None,
            fetched = fetch => fetched.map_err(EventProcessorError::from),
        };

        let outcome = match fetched {
            Ok(stream_events) => {
                self.index_under_write_permit(&user, stream_events, stop)
                    .await
            }
            Err(err) if err.should_not_retry_now() => {
                error!(
                    user_id = %user.pk.z32(), action = "abort_hs", ?err,
                    "Got should-not-retry-now error while processing user; aborting homeserver run",
                );
                stop.fail(err);
                return None;
            }
            Err(err) if err.is_not_found() => {
                warn!(
                    user_id = %user.pk.z32(), action = "skip_user", ?err,
                    "User event fetch returned 404; backing off this user for future runs",
                );
                UserOutcome::NotFound
            }
            Err(err) => {
                error!(
                    user_id = %user.pk.z32(), action = "skip_user", ?err,
                    "Got error while processing user; continuing with next user",
                );
                UserOutcome::Failed
            }
        };

        match outcome {
            UserOutcome::Done | UserOutcome::Partial => {
                self.user_not_found_backoff.record_success(&user.pk).await
            }
            UserOutcome::NotFound => self.user_not_found_backoff.record_failure(&user.pk).await,
            UserOutcome::Failed => {}
        }

        // Checked after a user, not before, so a run makes progress even when finding its
        // users spent the budget
        stop.check_budget();

        Some((user.pk, outcome))
    }

    /// Indexes the events fetched for a single user, under one write permit for the whole
    /// batch. A user with no new events, as most are, ends here without a permit and
    /// without touching a database.
    async fn index_under_write_permit(
        &self,
        user: &PlannedUser,
        stream_events: Vec<HsStreamEvent>,
        stop: &StopSignal,
    ) -> UserOutcome {
        if stream_events.is_empty() {
            return UserOutcome::Done;
        }

        let user_id = user.pk.z32();
        let _permit = self.write_permits.acquire().await;

        match self
            .index_batch_and_store_cursor(user, &user_id, stream_events, stop)
            .await
        {
            Ok(outcome) => outcome,
            Err(err) if err.should_not_retry_now() => {
                error!(
                    %user_id, action = "abort_hs", ?err,
                    "Got should-not-retry-now error while processing user; aborting homeserver run",
                );
                stop.fail(err);
                UserOutcome::Failed
            }
            Err(err) => {
                error!(
                    %user_id, action = "skip_user", ?err,
                    "Got error while processing user; continuing with next user",
                );
                UserOutcome::Failed
            }
        }
    }

    /// Runs the events fetched for a single user through their checks and handlers, then
    /// stores the cursor reached.
    async fn index_batch_and_store_cursor(
        &self,
        user: &PlannedUser,
        user_id: &str,
        stream_events: Vec<HsStreamEvent>,
        stop: &StopSignal,
    ) -> Result<UserOutcome, EventProcessorError> {
        let hs_id: &str = self.homeserver_id.as_ref();

        // The run may have stopped while the user waited for a permit
        if stop.is_set() {
            debug!(%user_id, "Run stopped; leaving the fetched events to the next run");
            return Ok(UserOutcome::Partial);
        }

        // The run listed its users when it started and reaches each one later, so the
        // mapping may have changed since. Events fetched from a homeserver the user is no
        // longer read on are left alone, cursor included: after a move they may be the
        // wipe of what the user took along.
        let mapping = HsMapping::stored(user_id, &self.homeserver_id).await?;
        if !HsMapping::reads_here(mapping.as_ref()) {
            info!(
                %user_id, ?mapping, action = "skip_user",
                "User's mapping to this homeserver is stale, points to another homeserver or is gone; leaving the fetched events unread",
            );
            return Ok(UserOutcome::Done);
        }

        let (latest_cursor, result) = self
            .process_user_events(hs_id, user_id, user.cursor.id(), stream_events, stop)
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

    /// Processes already-fetched events for a single user stream.
    ///
    /// `persisted_cursor` is the user's currently stored cursor for this
    /// homeserver; it acts as the initial ordering floor so that events at or
    /// below what we have already indexed are rejected. The complete batch is
    /// validated before any handler runs.
    ///
    /// Returns the latest cursor that is safe to persist, plus the processing
    /// result: whether the whole batch was handled, or `stop` cut it short. Cursor
    /// advancement is intentionally skipped for `UserIdMismatch` and handler errors so
    /// those events are fetched again on the next run.
    async fn process_user_events(
        &self,
        hs_id: &str,
        user_id: &str,
        persisted_cursor: u64,
        stream_events: Vec<HsStreamEvent>,
        stop: &StopSignal,
    ) -> (Option<u64>, Result<UserOutcome, EventProcessorError>) {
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
            if stop.is_set() {
                debug!(%user_id, "Run stopped; leaving the rest of the batch to the next run");
                return (latest_cursor, Ok(UserOutcome::Partial));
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
                    if let Err(err) = self.handle_event(&event).await {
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

        (latest_cursor, Ok(UserOutcome::Done))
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
