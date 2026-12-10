use std::{sync::Arc, time::Duration};

use tokio::time::Instant;

use crate::errors::EventProcessorError;
use crate::homeserver::HomeserverClient;
use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::models::user::UserHsCursor;
use pubky::{EventCursor, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::watch::Receiver;
use tracing::{debug, error, info, warn};

use super::user_step::UserStep;
use super::{RunOutcome, TEventProcessor};
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::service::runner::{UserNotFoundBackoff, UserResumePoints};
use crate::service::user_hs_resolver;
use crate::service::KEY_BASED_SLOW_RUN_MARGIN;

/// Event processor for one homeserver: reads each bound user's events from the user-specific
/// `/events-stream` endpoint
pub struct KeyBasedEventProcessor {
    /// The HS endpoint this processor fetches events from
    pub homeserver_id: PubkyId,

    /// Max events the homeserver will send before closing the stream.
    /// Bounds execution time per user, preventing timeout and starvation.
    pub limit: u16,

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

        let user_step = self.user_step();
        let is_shutdown = || *self.shutdown_rx.borrow();
        for (index, (user_pk, cursor)) in users.iter().enumerate() {
            if *self.shutdown_rx.borrow() {
                debug!("Shutdown detected; stopping user iteration");
                return Ok(RunOutcome::Completed);
            }
            let user_id = user_pk.z32();

            // Users whose event fetch previously returned 404 are skipped for an
            // increasing number of runs (see `UserNotFoundBackoff`).
            if self.user_not_found_backoff.consume_skip(user_pk).await {
                debug!(
                    %user_id, action = "skip_user",
                    "Skipping user due to prior 404 (NotFound404) backoff",
                );
                continue;
            }

            let mut cursor = *cursor;
            match user_step
                .process_user(user_pk, &mut cursor, Some(deadline), &is_shutdown)
                .await
            {
                Ok(()) => self.user_not_found_backoff.record_success(user_pk).await,
                Err(err) => {
                    if err.should_not_retry_now() {
                        error!(
                            %user_id, action = "abort_hs", ?err,
                            "Got should-not-retry-now error while processing user; aborting homeserver run",
                        );
                        return Err(err);
                    }

                    if err.is_not_found() {
                        self.user_not_found_backoff.record_failure(user_pk).await;
                        warn!(
                            %user_id, action = "skip_user", ?err,
                            "User event fetch returned 404; backing off this user for future runs",
                        );
                    } else {
                        error!(
                            %user_id, action = "skip_user", ?err,
                            "Got error while processing user; continuing with next user",
                        );
                    }
                }
            }

            // Checked after a user, not before, so a run makes progress even when finding its
            // users spent the budget. A batch the budget cut short also ends here.
            if Instant::now() >= deadline {
                info!(
                    action = "stop_hs",
                    budget_secs = self.budget.as_secs(),
                    users_left = users.len() - index - 1,
                    "Run budget spent; the next run starts from the next user",
                );
                self.user_resume_points
                    .record_stop_after(&hs_id, &users, index)
                    .await;
                return Ok(RunOutcome::BudgetSpent);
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

    /// The per-user step of this processor's run, see [`UserStep`]
    fn user_step(&self) -> UserStep {
        UserStep {
            homeserver_id: self.homeserver_id.clone(),
            limit: self.limit,
            event_handler: self.event_handler.clone(),
            client: self.client.clone(),
            retry_scheduler: self.retry_scheduler.clone(),
        }
    }
}
