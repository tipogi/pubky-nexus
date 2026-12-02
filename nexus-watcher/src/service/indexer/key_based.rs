use std::{
    any::Any,
    collections::HashMap,
    future::Future,
    panic::{resume_unwind, AssertUnwindSafe},
    pin::Pin,
    sync::{Arc, LazyLock},
    task::{Context, Poll},
    time::Duration,
};

use futures::{future, stream, FutureExt, StreamExt};

use crate::errors::EventProcessorError;
use crate::events::Event;
use crate::homeserver::{HomeserverClient, HsStreamEvent, MAX_EVENTS_STREAM_LIMIT};
use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::models::user::UserHsCursor;
use opentelemetry::metrics::Counter;
use opentelemetry::{global, KeyValue};
use pubky::{EventCursor, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::watch::Receiver;
use tokio::task::JoinHandle;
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

/// What the fetch of a group left one of its users.
#[derive(Debug)]
enum Fetched {
    /// The user's new events, in the order the homeserver sent them
    Events(Vec<HsStreamEvent>),
    /// The homeserver does not know the user
    NotFound(EventProcessorError),
    /// The request for the user's group failed, or its response was refused
    GroupFailed,
}

/// How a user's turn in a run ended.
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
    /// The user's fetch or one of their events failed
    Failed,
}

impl UserOutcome {
    /// Whether the run is done with the user, so the next one need not start with them.
    fn is_finished(self) -> bool {
        matches!(self, Self::Done | Self::NotFound)
    }
}

/// How a user's turn ended, or the panic that ended it.
type UserTurn = Result<(PublicKey, UserOutcome), Box<dyn Any + Send>>;

/// The fetch of a group, running on a task of its own, so the homeserver's answer is read
/// when it comes, also while the run is handling other users and does not poll this. A
/// request left unpolled that long fails by its own timeout, though its answer came.
///
/// Dropping it aborts the task. A fetch holds only its HTTP request, and makes no Neo4j or
/// Redis call that an abort could cut short.
struct FetchTask(JoinHandle<Vec<(PlannedUser, Fetched)>>);

impl Future for FetchTask {
    type Output = Vec<(PlannedUser, Fetched)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(|joined| match joined {
            Ok(fetched) => fetched,
            // A panic in the fetch is the run's, as when the fetch ran on the run's task
            Err(error) if error.is_panic() => resume_unwind(error.into_panic()),
            // Only a runtime that is shutting down cancels the task: its users are left
            // without an outcome
            Err(_) => Vec::new(),
        })
    }
}

impl Drop for FetchTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Event processor for a homeserver read per key, through the user-specific `/events-stream`
/// endpoint: a third-party (external) HS, or the primary when it is read per key
pub struct KeyBasedEventProcessor {
    /// The HS endpoint this processor fetches events from
    pub homeserver_id: PubkyId,

    /// Events asked for per user. A request asks for this many for each user it reads, as
    /// one limit over the whole response.
    pub limit: u16,

    /// Users read per `/events-stream` request, see
    /// [`WatcherConfig::key_based_users_per_request`](nexus_common::WatcherConfig::key_based_users_per_request)
    pub users_per_request: u16,

    /// `/events-stream` requests the run keeps in flight
    pub fetch_concurrency: usize,

    /// Users whose events the run handles at once. Each user's events are handled one after
    /// the other, in the order the homeserver sent them.
    pub handle_concurrency: usize,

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
    /// run the users it did not finish: first the ones it never started, then the ones it
    /// cut short
    pub user_resume_points: Arc<UserResumePoints>,

    /// How long a run may spend on this homeserver, so it cannot hold up the other
    /// homeservers of its loop. Once spent, the run starts no other user, lets the users it
    /// started finish the event in progress, keeps the cursors they reached, and ends with
    /// [`RunOutcome::BudgetSpent`].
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
        let groups = plan_groups(&users, self.users_per_request);
        let outcomes = self.fetch_and_handle(groups, &stop).await;

        // The users the run never started come before the ones it cut short. Were the
        // ones cut short first again, a few users whose events are slow to handle would
        // take every handle slot of every run, and the users behind them would never start.
        let outcome_of: HashMap<&PublicKey, UserOutcome> = outcomes
            .iter()
            .map(|(user_pk, outcome)| (user_pk, *outcome))
            .collect();
        let never_started = users
            .iter()
            .filter(|user| !outcome_of.contains_key(&user.pk));
        let cut_short = users.iter().filter(|user| {
            outcome_of
                .get(&user.pk)
                .is_some_and(|outcome| !outcome.is_finished())
        });
        let unfinished: Vec<String> = never_started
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
    /// The plan stage: the users this run reads, in their turn order, each with their stored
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

    /// The fetch and handle stages: up to [`Self::fetch_concurrency`] requests in flight,
    /// each for one of `groups` and each on a [`FetchTask`], and up to
    /// [`Self::handle_concurrency`] users handled at once on the run's own task, each by
    /// one future that takes the user's events in order. Returns how each user it started
    /// ended.
    ///
    /// Once `stop` is set, no other group is fetched and no other user is started. What the
    /// requests in flight answer is not used, and they are aborted when the stages end: a
    /// fetch holds only its HTTP request, and makes no Neo4j or Redis call that an abort
    /// could cut short. The users in flight are never dropped: the stream ends only when
    /// each of them has returned, after the event they were on and their cursor write.
    ///
    /// A panic in one user's turn stops the run the same way. It is caught, so the unwind
    /// does not drop the other users in the middle of a database call, and resumed once
    /// they have returned: the run then ends as a panic.
    async fn fetch_and_handle(
        self: &Arc<Self>,
        groups: Vec<Vec<PlannedUser>>,
        stop: &Arc<StopSignal>,
    ) -> Vec<(PublicKey, UserOutcome)> {
        let fetch = {
            let (this, stop) = (self.clone(), stop.clone());
            move |group| {
                let (this, stop) = (this.clone(), stop.clone());
                let fetch = async move { this.fetch_group_or_stop(group, &stop).await };
                FetchTask(tokio::spawn(fetch.in_current_span()))
            }
        };
        let handle = {
            let (this, stop) = (self.clone(), stop.clone());
            move |(user, fetched)| {
                let (this, stop) = (this.clone(), stop.clone());
                async move {
                    let turn = AssertUnwindSafe(this.finish_user_turn(user, fetched, &stop))
                        .catch_unwind()
                        .await;
                    if turn.is_err() {
                        stop.stop_for_panic();
                    }
                    turn
                }
            }
        };
        let stopped = {
            let stop = stop.clone();
            async move { stop.stopped().await }
        };

        let turns: Vec<UserTurn> = stream::iter(groups)
            .take_while(not_stopped(stop))
            .map(fetch)
            .buffer_unordered(self.fetch_concurrency.max(1))
            .flat_map(stream::iter)
            // Ends the fetch stage while requests are still in flight, where the
            // `take_while` below would wait for the next of them to answer
            .take_until(stopped)
            .take_while(not_stopped(stop))
            .map(handle)
            .buffer_unordered(self.handle_concurrency.max(1))
            .collect()
            .await;

        turns
            .into_iter()
            .map(|turn| turn.unwrap_or_else(|panic| resume_unwind(panic)))
            .collect()
    }

    /// Fetches a group as [`Self::fetch_group`] does. An error that stops the run sets
    /// `stop`, and leaves the group's users without an outcome.
    async fn fetch_group_or_stop(
        &self,
        group: Vec<PlannedUser>,
        stop: &StopSignal,
    ) -> Vec<(PlannedUser, Fetched)> {
        match self.fetch_group(group, stop).await {
            Ok(fetched) => fetched,
            // The run stopped while the request was in flight, so its answer is not used
            Err(_) if stop.is_set() => Vec::new(),
            Err(err) => {
                error!(
                    action = "abort_hs", ?err,
                    "Got should-not-retry-now error while fetching users' events; aborting homeserver run",
                );
                stop.fail(err);
                Vec::new()
            }
        }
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

    /// The `limit` of a request for `users` users: [`Self::limit`] events for each of them,
    /// at most what a homeserver can be asked for.
    fn group_limit(&self, users: usize) -> u16 {
        let events = usize::from(self.limit).saturating_mul(users);
        u16::try_from(events).unwrap_or(MAX_EVENTS_STREAM_LIMIT)
    }

    /// The fetch stage: fetches the new events of a group's users and gives each user what
    /// the fetch left them, in the group's order. Nothing is handled and no cursor moves
    /// here, and no Neo4j or Redis call is made: a stop drops this future, and a dropped
    /// graph query leaves its pooled connection one reply behind.
    ///
    /// A homeserver answers `404` to a whole request when it does not know one of its users.
    /// Such a group is asked again in halves, down to single users, so only the unknown user
    /// ends as [`Fetched::NotFound`] and the others are still read. Any other failure is the
    /// whole group's: one that stops the run is returned, and after any other the group's
    /// users are left for the next run.
    ///
    /// For a group of n users the halving makes up to 2n - 1 requests, so the run's budget
    /// is read after each of them while parts are left to ask. Once `stop` is set, those
    /// parts are not asked, and their users are left without an outcome.
    #[tracing::instrument(name = "dx.user_events.fetch", skip_all, fields(users = group.len()))]
    async fn fetch_group(
        &self,
        group: Vec<PlannedUser>,
        stop: &StopSignal,
    ) -> Result<Vec<(PlannedUser, Fetched)>, EventProcessorError> {
        let mut fetched = Vec::with_capacity(group.len());
        // The parts still to ask, the next one last
        let mut parts = vec![group];

        while let Some(mut part) = parts.pop() {
            match self.fetch_events_by_user(&part).await {
                Ok(batches) => {
                    let batches = batches.into_iter().map(Fetched::Events);
                    fetched.extend(part.into_iter().zip(batches));
                }
                Err(err) if err.should_not_retry_now() => return Err(err),
                Err(err) if !err.is_not_found() => {
                    error!(
                        users = part.len(),
                        action = "skip_users",
                        ?err,
                        "Got error while fetching users' events; continuing with the next users",
                    );
                    fetched.extend(part.into_iter().map(|user| (user, Fetched::GroupFailed)));
                }
                Err(_) if part.len() > 1 => {
                    let second_half = part.split_off(part.len() / 2);
                    parts.push(second_half);
                    parts.push(part);
                }
                Err(err) => fetched.extend(part.pop().map(|user| (user, Fetched::NotFound(err)))),
            }

            // Never read after a group's only request: what that one fetched is handled
            // even when the fetch alone spent the budget
            if !parts.is_empty() {
                stop.check_budget();
                if stop.is_set() {
                    break;
                }
            }
        }

        Ok(fetched)
    }

    /// One `/events-stream` request for `group`, each user read from their stored cursor,
    /// its response split into one batch per user, in the group's order.
    async fn fetch_events_by_user(
        &self,
        group: &[PlannedUser],
    ) -> Result<Vec<Vec<HsStreamEvent>>, EventProcessorError> {
        let users: Vec<(PublicKey, u64)> = group
            .iter()
            .map(|user| (user.pk.clone(), user.cursor.id()))
            .collect();
        let stream_events = self
            .client
            .user_group_events(&self.homeserver_id, &users, self.group_limit(users.len()))
            .await?;

        split_by_owner(self.homeserver_id.as_ref(), group, stream_events)
    }

    /// The handle stage: takes one user from their fetch to the end of their turn. Handles
    /// their events, records a `404` or a read in the [`UserNotFoundBackoff`], and sets
    /// `stop` on the error that stops the homeserver's run or once the budget is spent. Any
    /// other error is the user's alone and is logged.
    ///
    /// Never dropped before it returns: a stop is read from `stop` between two events.
    async fn finish_user_turn(
        &self,
        user: PlannedUser,
        fetched: Fetched,
        stop: &StopSignal,
    ) -> (PublicKey, UserOutcome) {
        let outcome = match fetched {
            Fetched::Events(stream_events) => {
                self.index_under_write_permit(&user, stream_events, stop)
                    .await
            }
            Fetched::NotFound(err) => {
                warn!(
                    user_id = %user.pk.z32(), action = "skip_user", ?err,
                    "User event fetch returned 404; backing off this user for future runs",
                );
                UserOutcome::NotFound
            }
            // Logged once, with its cause, when the group's fetch failed
            Fetched::GroupFailed => UserOutcome::Failed,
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

        (user.pk, outcome)
    }

    /// Indexes the events fetched for a single user, under one write permit for the whole
    /// batch. A user with no new events, as most are, ends here without a permit and
    /// without touching a database.
    #[tracing::instrument(name = "dx.user_events.process", skip_all, fields(user_id = %user.pk.z32()))]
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

/// Cuts a run's users, in their turn order, into the groups each read in one request.
fn plan_groups(users: &[PlannedUser], users_per_request: u16) -> Vec<Vec<PlannedUser>> {
    users
        .chunks(usize::from(users_per_request.max(1)))
        .map(<[PlannedUser]>::to_vec)
        .collect()
}

/// A `take_while` predicate that lets items through until `stop` is set.
fn not_stopped<T>(stop: &Arc<StopSignal>) -> impl FnMut(&T) -> future::Ready<bool> {
    let stop = stop.clone();
    move |_| future::ready(!stop.is_set())
}

/// Splits the response to a group's request into one batch per user, in the group's order.
/// Each batch keeps the order the homeserver sent that user's events in.
///
/// A group of one is not split: the response is that user's batch as it came, and
/// [`KeyBasedEventProcessor::validate_user_id`] checks each event's owner as the batch is
/// handled, so the events before a foreign one are handled and their cursor kept. In a larger
/// group an event whose owner is not in it belongs to no batch, so the whole response is
/// refused with [`EventProcessorError::EventOwnerNotInGroup`].
fn split_by_owner(
    hs_id: &str,
    group: &[PlannedUser],
    stream_events: Vec<HsStreamEvent>,
) -> Result<Vec<Vec<HsStreamEvent>>, EventProcessorError> {
    if group.len() == 1 {
        return Ok(vec![stream_events]);
    }

    let batch_of: HashMap<&PublicKey, usize> = group
        .iter()
        .enumerate()
        .map(|(index, user)| (&user.pk, index))
        .collect();
    let mut batches = vec![Vec::new(); group.len()];
    for stream_event in stream_events {
        let Some(&index) = batch_of.get(stream_event.owner()) else {
            return Err(EventProcessorError::EventOwnerNotInGroup {
                hs_id: hs_id.into(),
                users_asked: group.len(),
                event_user_id: stream_event.owner().z32(),
            });
        };
        batches[index].push(stream_event);
    }

    Ok(batches)
}
