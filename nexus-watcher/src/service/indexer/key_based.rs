use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
    time::Duration,
};

use tokio::time::Instant;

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
use tracing::{debug, error, info, warn};

use super::homeserver::HsMapping;
use super::{RunOutcome, TEventProcessor};
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::service::runner::{UserNotFoundBackoff, UserResumePoints};
use crate::service::user_hs_resolver;
use crate::service::KEY_BASED_SLOW_RUN_MARGIN;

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
    /// The user's place in the run's turn order, which a stop at the budget is recorded by
    turn: usize,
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

/// Event processor for third-party (external) HSs, where the user-specific `/events-stream`
/// endpoint is used
pub struct KeyBasedEventProcessor {
    /// The HS endpoint this processor fetches events from
    pub homeserver_id: PubkyId,

    /// Events asked for per user. A request asks for this many for each of the
    /// [`Self::users_per_request`] users it may read, as one limit over the whole response,
    /// so one busy user cannot take the response from the others.
    pub limit: u16,

    /// Users read per `/events-stream` request, see
    /// [`WatcherConfig::key_based_users_per_request`](nexus_common::WatcherConfig::key_based_users_per_request)
    pub users_per_request: u16,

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

    /// Where this homeserver's runs start, so a run that stops at its budget leaves the next
    /// run the users it did not reach
    pub user_resume_points: Arc<UserResumePoints>,

    /// How long a run may spend on this homeserver, so it cannot hold up the other
    /// homeservers of the external loop. Once spent, the run stops after the event in
    /// progress, keeps the cursors it reached, starts no other user, and ends with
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
        let deadline = Instant::now() + self.budget;

        let mut users = self
            .resolve_users_with_cursors()
            .await
            .inspect_err(|e| error!(error = ?e, "Failed to resolve users"))?;

        if users.is_empty() {
            debug!("No users, skipping");
            return Ok(RunOutcome::Completed);
        }

        info!(user_count = users.len(), "Found users");
        self.user_resume_points.order(&hs_id, &mut users).await;

        for group in plan_groups(&users, self.users_per_request) {
            if *self.shutdown_rx.borrow() {
                debug!("Shutdown detected; stopping user iteration");
                return Ok(RunOutcome::Completed);
            }

            let group = self.without_backed_off(group).await;
            if group.is_empty() {
                continue;
            }

            let fetched = self.fetch_group(group).await.inspect_err(|err| {
                error!(
                    action = "abort_hs", ?err,
                    "Got should-not-retry-now error while fetching users' events; aborting homeserver run",
                );
            })?;

            for (user, fetched) in fetched {
                if *self.shutdown_rx.borrow() {
                    debug!("Shutdown detected; stopping user iteration");
                    return Ok(RunOutcome::Completed);
                }

                self.handle_fetched_user(&user, fetched, deadline).await?;

                // Checked after a user, not before, so a run makes progress even when finding
                // its users spent the budget. A batch the budget cut short also ends here.
                if Instant::now() >= deadline {
                    info!(
                        action = "stop_hs",
                        budget_secs = self.budget.as_secs(),
                        users_left = users.len() - user.turn - 1,
                        "Run budget spent; the next run starts from the next user",
                    );
                    self.user_resume_points
                        .record_stop_after(&hs_id, &users, user.turn)
                        .await;
                    return Ok(RunOutcome::BudgetSpent);
                }
            }
        }

        self.user_resume_points.record_full_pass(&hs_id).await;
        Ok(RunOutcome::Completed)
    }

    fn slow_run_threshold(&self) -> Option<Duration> {
        Some(self.budget + KEY_BASED_SLOW_RUN_MARGIN)
    }
}

impl KeyBasedEventProcessor {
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

    /// Drops from `group` the users a previous `404` backs off for this run (see
    /// [`UserNotFoundBackoff`]), so they are not asked for.
    async fn without_backed_off(&self, group: Vec<PlannedUser>) -> Vec<PlannedUser> {
        let mut due = Vec::with_capacity(group.len());
        for user in group {
            if self.user_not_found_backoff.consume_skip(&user.pk).await {
                debug!(
                    user_id = %user.pk.z32(), action = "skip_user",
                    "Skipping user due to prior 404 (NotFound404) backoff",
                );
                continue;
            }
            due.push(user);
        }
        due
    }

    /// The `limit` of a group's request: [`Self::limit`] events for each user a request may
    /// read, at most what a homeserver can be asked for.
    fn group_limit(&self) -> u16 {
        let asked = u32::from(self.limit) * u32::from(self.users_per_request.max(1));
        u16::try_from(asked.min(u32::from(MAX_EVENTS_STREAM_LIMIT)))
            .unwrap_or(MAX_EVENTS_STREAM_LIMIT)
    }

    /// Fetches the new events of a group's users and gives each user what the fetch left
    /// them, in the group's order. Nothing is handled and no cursor moves here.
    ///
    /// A homeserver answers `404` to a whole request when it does not know one of its users.
    /// Such a group is asked again in halves, down to single users, so only the unknown user
    /// ends as [`Fetched::NotFound`] and the others are still read. Any other failure is the
    /// whole group's: one that stops the run is returned, and after any other the group's
    /// users are left for the next run.
    #[tracing::instrument(name = "dx.user_events.fetch", skip_all, fields(users = group.len()))]
    async fn fetch_group(
        &self,
        group: Vec<PlannedUser>,
    ) -> Result<Vec<(PlannedUser, Fetched)>, EventProcessorError> {
        let mut fetched = Vec::with_capacity(group.len());
        // The parts still to ask, the next one last
        let mut parts = vec![group];

        while let Some(mut part) = parts.pop() {
            let err = match self.fetch_events_by_user(&part).await {
                Ok(batches) => {
                    let batches = batches.into_iter().map(Fetched::Events);
                    fetched.extend(part.into_iter().zip(batches));
                    continue;
                }
                Err(err) => err,
            };

            if err.should_not_retry_now() {
                return Err(err);
            }

            if !err.is_not_found() {
                error!(
                    users = part.len(),
                    action = "skip_users",
                    ?err,
                    "Got error while fetching users' events; continuing with the next users",
                );
                fetched.extend(part.into_iter().map(|user| (user, Fetched::GroupFailed)));
            } else if part.len() > 1 {
                let second_half = part.split_off(part.len() / 2);
                parts.push(second_half);
                parts.push(part);
            } else if let Some(user) = part.pop() {
                fetched.push((user, Fetched::NotFound(err)));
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
            .user_group_events(&self.homeserver_id, &users, self.group_limit())
            .await?;

        split_by_owner(self.homeserver_id.as_ref(), group, stream_events)
    }

    /// Takes one user from their fetch to the end of their turn: handles their events, and
    /// records a `404` or a read in the [`UserNotFoundBackoff`]. Returns only the error that
    /// stops the homeserver's run; any other is the user's alone and is logged.
    async fn handle_fetched_user(
        &self,
        user: &PlannedUser,
        fetched: Fetched,
        deadline: Instant,
    ) -> Result<(), EventProcessorError> {
        let user_id = user.pk.z32();
        let stream_events = match fetched {
            Fetched::Events(stream_events) => stream_events,
            Fetched::NotFound(err) => {
                self.user_not_found_backoff.record_failure(&user.pk).await;
                warn!(
                    %user_id, action = "skip_user", ?err,
                    "User event fetch returned 404; backing off this user for future runs",
                );
                return Ok(());
            }
            // Logged once, with its cause, when the group's fetch failed
            Fetched::GroupFailed => return Ok(()),
        };

        match self.handle_user(user, stream_events, deadline).await {
            Ok(()) => self.user_not_found_backoff.record_success(&user.pk).await,
            Err(err) if err.should_not_retry_now() => {
                error!(
                    %user_id, action = "abort_hs", ?err,
                    "Got should-not-retry-now error while processing user; aborting homeserver run",
                );
                return Err(err);
            }
            Err(err) => error!(
                %user_id, action = "skip_user", ?err,
                "Got error while processing user; continuing with next user",
            ),
        }

        Ok(())
    }

    /// Runs the events fetched for a single user through their checks and handlers, then
    /// stores the cursor reached.
    #[tracing::instrument(name = "dx.user_events.process", skip_all, fields(user_id = %user.pk.z32()))]
    async fn handle_user(
        &self,
        user: &PlannedUser,
        stream_events: Vec<HsStreamEvent>,
        deadline: Instant,
    ) -> Result<(), EventProcessorError> {
        let hs_id: &str = self.homeserver_id.as_ref();
        let user_id = user.pk.z32();
        if stream_events.is_empty() {
            return Ok(());
        }

        // The run listed its users when it started and reaches each one later, so the
        // mapping may have changed since. Events fetched from a homeserver the user is no
        // longer read on are left alone, cursor included: after a move they may be the
        // wipe of what the user took along.
        let mapping = HsMapping::stored(&user_id, &self.homeserver_id).await?;
        if !HsMapping::reads_here(mapping.as_ref()) {
            info!(
                %user_id, ?mapping, action = "skip_user",
                "User's mapping to this homeserver is stale, points to another homeserver or is gone; leaving the fetched events unread",
            );
            return Ok(());
        }

        let (latest_cursor, result) = self
            .process_user_events(hs_id, &user_id, user.cursor.id(), stream_events, deadline)
            .await;

        if let Some(cursor_val) = latest_cursor {
            if let Err(write_err) = UserHsCursor::write(&user_id, hs_id, cursor_val).await {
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
    /// result. Cursor advancement is intentionally skipped for `UserIdMismatch`
    /// and handler errors so those events are fetched again on the next run.
    async fn process_user_events(
        &self,
        hs_id: &str,
        user_id: &str,
        persisted_cursor: u64,
        stream_events: Vec<HsStreamEvent>,
        deadline: Instant,
    ) -> (Option<u64>, Result<(), EventProcessorError>) {
        if *self.shutdown_rx.borrow() {
            debug!(%user_id, "Shutdown detected; exiting event loop");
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
            if *self.shutdown_rx.borrow() {
                debug!(%user_id, "Shutdown detected; exiting event loop");
                break;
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
            if Instant::now() >= deadline {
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
}

/// Cuts a run's users, in their turn order, into the groups each read in one request.
fn plan_groups(
    users: &[(PublicKey, EventCursor)],
    users_per_request: u16,
) -> Vec<Vec<PlannedUser>> {
    let planned: Vec<PlannedUser> = users
        .iter()
        .enumerate()
        .map(|(turn, (pk, cursor))| PlannedUser {
            turn,
            pk: pk.clone(),
            cursor: *cursor,
        })
        .collect();

    planned
        .chunks(usize::from(users_per_request.max(1)))
        .map(<[PlannedUser]>::to_vec)
        .collect()
}

/// Splits the response to a group's request into one batch per user, in the group's order.
/// Each batch keeps the order the homeserver sent that user's events in.
///
/// A group of one is not split: the response is that user's batch as it came, and
/// [`KeyBasedEventProcessor::validate_user_id`] checks each event's owner as the batch is
/// handled, so the events before a foreign one are handled and their cursor kept. In a larger
/// group an event whose owner is not in it belongs to no batch, so the whole response is
/// refused with [`EventProcessorError::UserIdMismatch`].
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
            return Err(EventProcessorError::UserIdMismatch {
                hs_id: hs_id.into(),
                expected_user_id: format!("any of the {} users asked for", group.len()),
                event_user_id: stream_event.owner().z32(),
            });
        };
        batches[index].push(stream_event);
    }

    Ok(batches)
}
