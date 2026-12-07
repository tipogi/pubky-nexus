use std::{collections::HashMap, sync::Arc, time::Duration};

use crate::errors::EventProcessorError;
use crate::homeserver::HomeserverClient;
use nexus_common::models::homeserver::HsBlacklist;
use nexus_common::models::user::UserHsCursor;
use pubky::{EventCursor, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::watch::Receiver;
use tracing::{debug, error, info, warn};

use super::key_pass::{run_passes, KeyOutcome, KeyPass, PlannedKey, StopsRunOnPanic};
use super::stop_signal::StopSignal;
use super::{RunOutcome, TEventProcessor};
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::service::runner::{UserNotFoundBackoff, UserResumePoints};
use crate::service::user_hs_resolver;
use crate::service::{WritePermits, KEY_BASED_SLOW_RUN_MARGIN};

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
        let pass = Arc::new(self.key_pass());
        let ended_passes = run_passes(
            users.iter().cloned(),
            self.user_concurrency,
            &stop,
            |user| {
                let (pass, stop) = (pass.clone(), stop.clone());
                async move { Self::user_pass(&pass, user, &stop).await }
            },
        )
        .await;
        let outcome_of: HashMap<PublicKey, KeyOutcome> =
            ended_passes.into_iter().flatten().collect();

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
    /// The pass each of this run's users gets, built from what the processor holds. The
    /// pass is bound to no homeserver: each user is planned with this processor's.
    fn key_pass(&self) -> KeyPass {
        KeyPass {
            limit: self.limit,
            write_permits: self.write_permits.clone(),
            event_handler: self.event_handler.clone(),
            client: self.client.clone(),
            user_not_found_backoff: self.user_not_found_backoff.clone(),
            retry_scheduler: self.retry_scheduler.clone(),
        }
    }

    /// The plan: the users this run reads, in the order they start, each with this
    /// processor's homeserver and their stored cursor on it. The users the last run left
    /// unfinished come first, and the users a previous `404` backs off for this run (see
    /// [`UserNotFoundBackoff`]) are left out.
    ///
    /// Every graph and Redis read a run makes before it handles a user is made here.
    async fn plan(&self) -> Result<Vec<PlannedKey>, EventProcessorError> {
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
            planned.push(PlannedKey {
                pk,
                homeserver: self.homeserver_id.clone(),
                cursor,
            });
        }

        Ok(planned)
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

    /// One user's pass in this run: the fetch ([`KeyPass::fetch`]), left if the run stops
    /// before the homeserver answers, then what the fetch gave ([`KeyPass::settle`]). Sets
    /// `stop` on the error that stops the homeserver's run, or once the budget is spent.
    ///
    /// Returns `None` when the user was not read: the run stopped before the homeserver
    /// answered, or the fetch failed with the error that stops the run. Leaving a fetch
    /// loses nothing. Once the user's events are being handled the pass is never left
    /// before it returns.
    #[tracing::instrument(name = "dx.user_events.process", skip_all, fields(user_id = %user.pk.z32()))]
    async fn user_pass(
        pass: &KeyPass,
        user: PlannedKey,
        stop: &StopSignal,
    ) -> Option<(PublicKey, KeyOutcome)> {
        let _stops_run_on_panic = StopsRunOnPanic(stop);
        let fetched = tokio::select! {
            biased;
            () = stop.stopped() => return None,
            fetched = pass.fetch(&user) => fetched,
        };

        let end = pass.settle(&user, fetched, stop).await;
        if let Some(err) = end.stops_reading {
            error!(
                user_id = %user.pk.z32(), action = "abort_hs", ?err,
                "Got should-not-retry-now error while processing user; aborting homeserver run",
            );
            stop.fail(err);
        }
        let outcome = end.outcome?;

        // Checked after a user, not before, so a run makes progress even when finding its
        // users spent the budget
        stop.check_budget();

        Some((user.pk, outcome))
    }
}
