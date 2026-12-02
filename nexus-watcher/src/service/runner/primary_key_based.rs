use super::key_based::log_each_run;
use super::{HomeserverBackoff, KeyBasedEventProcessorRunner, TEventProcessorRunner};
use crate::events::retry::RetryScheduler;
use crate::events::EventHandler;
use crate::homeserver::HomeserverClient;
use crate::service::indexer::TEventProcessor;
use crate::service::stats::{ProcessedStats, ProcessorRunStatus, RunAllProcessorsStats};
use crate::service::WritePermits;
use nexus_common::types::DynError;
use nexus_common::WatcherConfig;
use std::sync::Arc;
use tokio::sync::watch::Receiver;

/// Runner of the primary homeserver's task when the primary is read per key
/// ([`PrimaryIndexing::Key`](nexus_common::PrimaryIndexing::Key)): each tick is one key-based
/// run over the primary alone, under the primary's policy.
///
/// The primary is the homeserver most users are on, so its policy differs from an external
/// homeserver's: a run that spends its budget is not backed off, and the next tick goes on
/// with the users it left; an error backs it off for at most
/// [`WatcherConfig::primary_max_backoff_secs`]; and it is run on every tick, whatever
/// [`WatcherConfig::monitored_homeservers_limit`] is.
pub struct PrimaryKeyBasedRunner {
    /// Builds the primary's processors, with the primary's concurrency pair. It also keeps
    /// what one tick leaves the next: the users a run did not finish and the users a `404`
    /// backs off. Its own targets, poll limit and backoff are the external loop's, and are
    /// not used here.
    pub key_based: KeyBasedEventProcessorRunner,

    /// The primary's backoff after a failed run
    pub backoff: HomeserverBackoff,
}

impl PrimaryKeyBasedRunner {
    /// Creates the primary's key-based runner as `config` asks, sharing the given client,
    /// handler, scheduler and write permits
    pub fn new(
        config: &WatcherConfig,
        client: Arc<dyn HomeserverClient>,
        event_handler: Arc<dyn EventHandler>,
        retry_scheduler: Arc<RetryScheduler>,
        write_permits: WritePermits,
        shutdown_rx: Receiver<bool>,
    ) -> Self {
        let key_based = KeyBasedEventProcessorRunner::with_concurrency(
            config,
            usize::from(config.primary_fetch_concurrency),
            usize::from(config.primary_handle_concurrency),
            client,
            event_handler,
            retry_scheduler,
            write_permits,
            shutdown_rx,
        );

        Self {
            key_based,
            backoff: primary_backoff(config),
        }
    }
}

/// The primary's backoff after a failed run: from `initial_backoff_secs`, doubling up to
/// `primary_max_backoff_secs`, and never longer than that, also when the initial backoff is.
fn primary_backoff(config: &WatcherConfig) -> HomeserverBackoff {
    let max_backoff_secs = config.primary_max_backoff_secs;
    let initial_backoff_secs = config.initial_backoff_secs.min(max_backoff_secs);

    HomeserverBackoff::new(initial_backoff_secs, max_backoff_secs)
}

#[async_trait::async_trait]
impl TEventProcessorRunner for PrimaryKeyBasedRunner {
    fn shutdown_rx(&self) -> Receiver<bool> {
        self.key_based.shutdown_rx.clone()
    }

    async fn build(&self, hs_id: &str) -> Result<Arc<dyn TEventProcessor>, DynError> {
        self.key_based.build(hs_id).await
    }

    /// The primary alone. No poll limit applies to it.
    async fn pre_run(&self) -> Result<Vec<String>, DynError> {
        Ok(vec![self.key_based.primary_homeserver.to_string()])
    }

    async fn backoff_hs_should_skip(&self, hs_id: &str) -> bool {
        self.backoff.should_skip(hs_id)
    }

    async fn backoff_hs_record_result(&self, hs_id: &str, status: &ProcessorRunStatus) {
        record_primary_run_status(&self.backoff, hs_id, status);
    }

    async fn post_run(&self, stats: RunAllProcessorsStats) -> ProcessedStats {
        log_each_run(&stats);

        ProcessedStats(stats)
    }
}

/// Records a run's status in the primary's backoff. A run that spent its budget read what it
/// had time for and failed at nothing, so like an `Ok` run it ends the backoff, and the next
/// tick goes on with the users it left. Every other status backs the primary off further.
fn record_primary_run_status(
    backoff: &HomeserverBackoff,
    hs_id: &str,
    status: &ProcessorRunStatus,
) {
    match status {
        ProcessorRunStatus::Ok | ProcessorRunStatus::BudgetSpent => backoff.record_success(hs_id),
        _ => backoff.record_failure(hs_id),
    }
}

#[cfg(test)]
mod tests {
    use super::{primary_backoff, record_primary_run_status};
    use crate::service::stats::ProcessorRunStatus;
    use nexus_common::WatcherConfig;

    /// A run of the primary that failed, whichever way, backs the primary off: the next
    /// tick skips it. The config is the default one, whose `initial_backoff_secs` (60) is
    /// over `primary_max_backoff_secs` (30) and is cut to it.
    #[test]
    fn a_failed_run_makes_the_primary_skip() {
        for failed in [
            ProcessorRunStatus::Error,
            ProcessorRunStatus::Panic,
            ProcessorRunStatus::FailedToBuild,
        ] {
            let backoff = primary_backoff(&WatcherConfig::default());

            record_primary_run_status(&backoff, "primary", &failed);

            assert!(backoff.should_skip("primary"), "after {failed:?}");
        }
    }

    /// Failed runs in a row double the primary's backoff up to `primary_max_backoff_secs`
    /// and no further, whatever the external homeservers' `max_backoff_secs` is.
    #[test]
    fn failed_runs_in_a_row_back_the_primary_off_up_to_its_own_max() {
        let config = WatcherConfig {
            initial_backoff_secs: 2,
            max_backoff_secs: 3600,
            primary_max_backoff_secs: 5,
            ..WatcherConfig::default()
        };
        let backoff = primary_backoff(&config);

        let mut next_backoffs = Vec::new();
        for _ in 0..4 {
            record_primary_run_status(&backoff, "primary", &ProcessorRunStatus::Error);
            next_backoffs.push(backoff.next_backoff_secs_for("primary"));
        }

        assert_eq!(next_backoffs, [Some(4), Some(5), Some(5), Some(5)]);
    }
}
