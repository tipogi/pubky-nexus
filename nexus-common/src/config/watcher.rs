use super::file::ConfigLoader;
use super::{default_stack, FeaturesConfig, StackConfig};
use async_trait::async_trait;
use pubky_social_specs::legacy_v0::VALIDATION_LIMITS;
use pubky_social_specs::PubkyId;
use serde::{de::Error, Deserialize, Deserializer, Serialize};
use std::fmt::Debug;

// Testnet homeserver key
pub const HOMESERVER_PUBKY: &str = "8pinxxgqs41n4aididenw5apqp1urfmzdztr8jt4abrkdn435ewo";
/// Default for [WatcherConfig::events_limit]
pub const DEFAULT_EVENTS_LIMIT: u16 = 1_000;
/// Default for [WatcherConfig::key_based_events_limit]
pub const DEFAULT_KEY_BASED_EVENTS_LIMIT: u16 = 50;
/// Default for [WatcherConfig::external_user_concurrency]
pub const DEFAULT_EXTERNAL_USER_CONCURRENCY: u16 = 4;
/// Default for [WatcherConfig::write_permits]
pub const DEFAULT_WRITE_PERMITS: u16 = 8;
/// Default for [WatcherConfig::primary_user_concurrency]
pub const DEFAULT_PRIMARY_USER_CONCURRENCY: u16 = 10;
/// Default for [WatcherConfig::primary_max_backoff_secs]
pub const DEFAULT_PRIMARY_MAX_BACKOFF_SECS: u64 = 30;
/// Default for [WatcherConfig::key_pool_concurrency]
pub const DEFAULT_KEY_POOL_CONCURRENCY: u16 = 32;
/// Default for [WatcherConfig::hs_request_concurrency]
pub const DEFAULT_HS_REQUEST_CONCURRENCY: u16 = 10;
/// Default for [WatcherConfig::hs_down_recheck_secs]
pub const DEFAULT_HS_DOWN_RECHECK_SECS: u64 = 600;
/// Default for [WatcherConfig::monitored_homeservers_limit]
pub const DEFAULT_MONITORED_HOMESERVERS_LIMIT: usize = 50;
/// Default for [WatcherConfig::primary_hs_monitoring_interval_ms]
pub const DEFAULT_PRIMARY_HS_MONITORING_INTERVAL_MS: u64 = 5_000;
/// Default for [WatcherConfig::external_hs_monitoring_interval_ms]
pub const DEFAULT_EXTERNAL_HS_MONITORING_INTERVAL_MS: u64 = 5_000;
/// Default for [WatcherConfig::hs_resolver_interval_ms]
pub const DEFAULT_HS_RESOLVER_INTERVAL_MS: u64 = 10_000;
/// Default for [WatcherConfig::hs_resolver_ttl]: 1 hour in milliseconds
pub const DEFAULT_HS_RESOLVER_TTL: u64 = 3_600_000;
/// Default for [WatcherConfig::retry_processor_interval_ms]
pub const DEFAULT_RETRY_PROCESSOR_INTERVAL_MS: u64 = 10_000;
/// Default for [WatcherConfig::initial_backoff_secs]
pub const DEFAULT_INITIAL_BACKOFF_SECS: u64 = 60;
/// Default for [WatcherConfig::max_backoff_secs]
pub const DEFAULT_MAX_BACKOFF_SECS: u64 = 3_600;

/// Extra-safety check: Upper bound for [WatcherConfig::events_limit]
pub const MAX_EVENTS_LIMIT: u16 = 1_000;
/// Extra-safety check: Upper bound for [WatcherConfig::key_based_events_limit]
pub const MAX_KEY_BASED_EVENTS_LIMIT: u16 = 100;
/// Default for [WatcherConfig::max_file_size] — the v0 blob size cap from `pubky-social-specs`
pub const DEFAULT_MAX_FILE_SIZE: u64 = VALIDATION_LIMITS.max_blob_size_bytes as u64;

// Retry configuration defaults
/// Default for [EventRetryConfig::max_retries]
pub const DEFAULT_MAX_RETRIES: u32 = 10;
/// Default for [EventRetryConfig::max_dependency_retries]
pub const DEFAULT_MAX_DEPENDENCY_RETRIES: u32 = 50;
/// Default for [EventRetryConfig::initial_backoff_secs] (transient errors)
pub const DEFAULT_INITIAL_TRANSIENT_BACKOFF_SECS: u64 = 10;
/// Default for [EventRetryConfig::max_backoff_secs] (transient errors)
pub const DEFAULT_MAX_TRANSIENT_BACKOFF_SECS: u64 = 3_600;
/// Default for [EventRetryConfig::initial_missing_dep_backoff_secs]
pub const DEFAULT_INITIAL_MISSING_DEP_BACKOFF_SECS: u64 = 60;
/// Default for [EventRetryConfig::max_missing_dep_backoff_secs]
pub const DEFAULT_MAX_MISSING_DEP_BACKOFF_SECS: u64 = 3_600;

// Default moderation service key (test user key, overridden by config.toml value)
pub const DEFAULT_MODERATION_ID: &str = "uo7jgkykft4885n8cruizwy6khw71mnu5pq3ay9i8pw1ymcn85ko";
// Moderation service key
pub const MODERATED_TAGS: [&str; 6] = [
    "hatespeech",
    "harassement",
    "terrorism",
    "violence",
    "illegal_activities",
    "il_adult_nu_sex_act",
];

/// Event retry limits and backoff
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(default)]
pub struct EventRetryConfig {
    /// Transient error retry limit before dead-letter
    pub max_retries: u32,
    /// Safety net for homeservers that disappear silently (no DEL events, content just gone)
    pub max_dependency_retries: u32,
    /// Base for exponential backoff on transient retries (seconds)
    pub initial_backoff_secs: u64,
    /// Backoff ceiling for transient retries (seconds)
    pub max_backoff_secs: u64,
    /// Base for MissingDependency polling backoff (seconds)
    pub initial_missing_dep_backoff_secs: u64,
    /// Backoff ceiling for MissingDependency (seconds)
    pub max_missing_dep_backoff_secs: u64,
}

impl Default for EventRetryConfig {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            max_dependency_retries: DEFAULT_MAX_DEPENDENCY_RETRIES,
            initial_backoff_secs: DEFAULT_INITIAL_TRANSIENT_BACKOFF_SECS,
            max_backoff_secs: DEFAULT_MAX_TRANSIENT_BACKOFF_SECS,
            initial_missing_dep_backoff_secs: DEFAULT_INITIAL_MISSING_DEP_BACKOFF_SECS,
            max_missing_dep_backoff_secs: DEFAULT_MAX_MISSING_DEP_BACKOFF_SECS,
        }
    }
}

/// How the watcher reads the primary homeserver, see [WatcherConfig::primary_indexing]
#[derive(Debug, Default, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PrimaryIndexing {
    /// Through its batch feed (`/events/`): one request per run for all its users, under one
    /// cursor
    #[default]
    Batch,
    /// Per key (`/events-stream`), as external homeservers are read: one request per user,
    /// each user under their own cursor
    Key,
}

/// Configuration settings for the Nexus Watcher service
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WatcherConfig {
    /// Default, prioritized homeserver
    pub homeserver: PubkyId,

    /// How the primary homeserver is read: `"batch"` (the default) or `"key"`.
    ///
    /// With `"key"` the primary's task runs a key-based run over the primary alone, with
    /// [Self::primary_user_concurrency] users in progress at once. A run that spends its
    /// budget is not a failure: the next tick goes on with the users it left. An
    /// error backs the primary off for at most [Self::primary_max_backoff_secs]. The primary
    /// takes no slot of [Self::monitored_homeservers_limit].
    ///
    /// `"key"` reads only the users bound to the primary (a `HOSTED_BY` edge), so a user of
    /// the primary is read only once Nexus knows their key. The batch feed reads every
    /// event the primary has. A new user nobody follows, tags, mentions or ingests is not
    /// indexed, and neither are the tags of [Self::moderation_id] while that key is not
    /// bound.
    ///
    /// Switching a deployment to `"key"`: no migration seeds the per-user cursors, so a
    /// user's cursor on the primary starts at 0, whatever the batch cursor reached, and
    /// every user of the primary is read again from their first event. The graph ends the
    /// same, but on the way:
    /// - old follows and tags notify again;
    /// - the line of every event is appended to `/v0/events` a second time;
    /// - a user late in the order waits for the pass to reach them before their new events
    ///   are read.
    ///
    /// The batch cursor does not move in this mode, so switching back to `"batch"` replays
    /// from the old batch cursor: every event since the switch is handled again.
    #[serde(default)]
    pub primary_indexing: PrimaryIndexing,

    /// Maximum number of events to fetch per run from the primary homeserver.
    /// Must not exceed [MAX_EVENTS_LIMIT].
    #[serde(deserialize_with = "deserialize_events_limit")]
    pub events_limit: u16,

    /// Maximum events per user per run in a key-based run: an external homeserver's, and
    /// the primary's with [Self::primary_indexing] `"key"`. A run sends one request per
    /// user, so a user with more unread events is read further by the next run.
    /// Must not exceed [MAX_KEY_BASED_EVENTS_LIMIT].
    #[serde(
        default = "default_key_based_events_limit",
        deserialize_with = "deserialize_key_based_events_limit"
    )]
    pub key_based_events_limit: u16,

    /// Users a run of the external loop has in progress at once on its homeserver. Each is
    /// read by one `/events-stream` request, so this is also the most requests the run
    /// keeps in flight there. A user's events are still handled one after the other, in the
    /// order the homeserver sent them, and [Self::write_permits] still caps the writers.
    /// At least 1.
    #[serde(
        default = "default_external_user_concurrency",
        deserialize_with = "deserialize_at_least_one"
    )]
    pub external_user_concurrency: u16,

    /// Writers the watcher's key-based runs and its retry processor have at once, however
    /// many runs are going: a user with new events holds one permit while their batch is
    /// handled, and the retry processor one per event. At least 1. The batch read of the
    /// primary ([Self::primary_indexing] `"batch"`) takes no permit, so it is outside this
    /// cap.
    ///
    /// A permit is a writer, not a database connection: one writer may hold more than one
    /// connection at a time. Size it with the Neo4j pool in mind. That pool has 16
    /// connections, the neo4rs default, which Nexus does not change, and `nexusd run`
    /// starts the API, the watcher and the jobs in one process, on that one pool: writers
    /// that fill it leave API reads waiting. The Redis pool is separate, and holds twice
    /// the CPU cores (the deadpool default).
    #[serde(
        default = "default_write_permits",
        deserialize_with = "deserialize_at_least_one"
    )]
    pub write_permits: u16,

    /// Users a key-based run of the primary has in progress at once, with
    /// [Self::primary_indexing] `"key"`: as [Self::external_user_concurrency], for the
    /// primary. At least 1.
    #[serde(
        default = "default_primary_user_concurrency",
        deserialize_with = "deserialize_at_least_one"
    )]
    pub primary_user_concurrency: u16,

    /// Keys the watcher's pool has in progress at once, over every homeserver: a key is in
    /// progress from the moment its task starts until its events are handled and its cursor
    /// is stored. A key waiting for its homeserver's place ([Self::hs_request_concurrency])
    /// or for a write permit ([Self::write_permits]) keeps its place in the pool. At least 1.
    ///
    /// The pool reads every bound key, on the primary homeserver and on the others alike,
    /// so [Self::primary_indexing], [Self::primary_user_concurrency],
    /// [Self::external_user_concurrency] and [Self::external_hs_monitoring_interval_ms] are
    /// not read while it is what the watcher starts.
    #[serde(
        default = "default_key_pool_concurrency",
        deserialize_with = "deserialize_at_least_one"
    )]
    pub key_pool_concurrency: u16,

    /// `/events-stream` requests the watcher's pool keeps in flight on one homeserver, the
    /// primary included. At least 1.
    #[serde(
        default = "default_hs_request_concurrency",
        deserialize_with = "deserialize_at_least_one"
    )]
    pub hs_request_concurrency: u16,

    /// How long (in seconds) a homeserver the pool marked down stays out before it is
    /// tried again. The pool writes `down_until`, now plus this pause, on the
    /// `:Homeserver` node of a homeserver whose events request failed, and plans none of
    /// its keys until then. The pause does not grow: a homeserver that fails again when
    /// it is tried is marked for the same pause.
    ///
    /// Keep it well above the HTTP request timeout
    /// ([NetConfig::pubky_http_request_timeout_secs](crate::NetConfig), 300 s by default):
    /// a homeserver that hangs is only found down once a request times out.
    #[serde(default = "default_hs_down_recheck_secs")]
    pub hs_down_recheck_secs: u64,

    /// Maximum number of monitored homeservers
    pub monitored_homeservers_limit: usize,

    /// Scheduling interval (ms) at which the primary-HS monitoring task is triggered.
    /// The alias `watcher_sleep` is kept for backward compatibility.
    #[serde(
        alias = "watcher_sleep",
        deserialize_with = "deserialize_nonzero_interval_ms"
    )]
    pub primary_hs_monitoring_interval_ms: u64,

    /// Scheduling interval (ms) at which the key-based (external HS) monitoring task is triggered.
    #[serde(
        default = "default_external_hs_monitoring_interval_ms",
        deserialize_with = "deserialize_nonzero_interval_ms"
    )]
    pub external_hs_monitoring_interval_ms: u64,

    /// Scheduling interval (ms) at which the user HS resolver task is triggered.
    /// The alias `hs_resolver_sleep` is kept for backward compatibility.
    #[serde(
        default = "default_hs_resolver_interval_ms",
        alias = "hs_resolver_sleep",
        deserialize_with = "deserialize_nonzero_interval_ms"
    )]
    pub hs_resolver_interval_ms: u64,

    /// Minimum time (ms) before a user's homeserver mapping is re-resolved.
    /// Users whose `HOSTED_BY.resolved_at` is newer than this TTL are skipped.
    #[serde(default = "default_hs_resolver_ttl")]
    pub hs_resolver_ttl: u64,

    /// Initial backoff duration (in seconds) after the first failure of a homeserver
    #[serde(default = "default_initial_backoff_secs")]
    pub initial_backoff_secs: u64,

    /// Maximum backoff duration (in seconds) for a failing homeserver
    #[serde(default = "default_max_backoff_secs")]
    pub max_backoff_secs: u64,

    /// Maximum backoff duration (in seconds) for the primary homeserver after a failed
    /// key-based run, with [Self::primary_indexing] `"key"`. Its first backoff is
    /// [Self::initial_backoff_secs], or this when it is shorter.
    #[serde(default = "default_primary_max_backoff_secs")]
    pub primary_max_backoff_secs: u64,

    /// Scheduling interval (ms) at which the retry processor task is triggered.
    #[serde(
        default = "default_retry_processor_interval_ms",
        deserialize_with = "deserialize_nonzero_interval_ms"
    )]
    pub retry_processor_interval_ms: u64,

    /// Max file size in bytes (Content-Length check + streaming enforcement).
    /// Rejected files are permanent failures (not retried). Defaults to the v0 blob cap of `pubky-social-specs`.
    #[serde(default = "default_max_file_size")]
    pub max_file_size: u64,

    #[serde(default = "default_stack")]
    pub stack: StackConfig,

    #[serde(default)]
    pub features: FeaturesConfig,

    #[serde(default)]
    pub retry: EventRetryConfig,

    // Moderation
    pub moderation_id: PubkyId,
    pub moderated_tags: Vec<String>,
}

impl Default for WatcherConfig {
    /// The default values are derived from predefined constants
    /// This implementation is not secure as it may panic if the homeserver
    /// identifier fails to parse, but it ensures a valid initial state
    fn default() -> Self {
        let homeserver = PubkyId::try_from(HOMESERVER_PUBKY)
            .expect("Hardcoded homeserver should be a valid pubky id");
        let moderation_id = PubkyId::try_from(DEFAULT_MODERATION_ID)
            .expect("Hardcoded default moderation should be a valid pubky id");
        Self {
            stack: StackConfig::default(),
            features: FeaturesConfig::default(),
            homeserver,
            primary_indexing: PrimaryIndexing::default(),
            events_limit: DEFAULT_EVENTS_LIMIT,
            key_based_events_limit: DEFAULT_KEY_BASED_EVENTS_LIMIT,
            external_user_concurrency: DEFAULT_EXTERNAL_USER_CONCURRENCY,
            write_permits: DEFAULT_WRITE_PERMITS,
            primary_user_concurrency: DEFAULT_PRIMARY_USER_CONCURRENCY,
            key_pool_concurrency: DEFAULT_KEY_POOL_CONCURRENCY,
            hs_request_concurrency: DEFAULT_HS_REQUEST_CONCURRENCY,
            hs_down_recheck_secs: DEFAULT_HS_DOWN_RECHECK_SECS,
            monitored_homeservers_limit: DEFAULT_MONITORED_HOMESERVERS_LIMIT,
            primary_hs_monitoring_interval_ms: DEFAULT_PRIMARY_HS_MONITORING_INTERVAL_MS,
            external_hs_monitoring_interval_ms: DEFAULT_EXTERNAL_HS_MONITORING_INTERVAL_MS,
            hs_resolver_interval_ms: DEFAULT_HS_RESOLVER_INTERVAL_MS,
            hs_resolver_ttl: DEFAULT_HS_RESOLVER_TTL,
            initial_backoff_secs: DEFAULT_INITIAL_BACKOFF_SECS,
            max_backoff_secs: DEFAULT_MAX_BACKOFF_SECS,
            primary_max_backoff_secs: DEFAULT_PRIMARY_MAX_BACKOFF_SECS,
            retry_processor_interval_ms: DEFAULT_RETRY_PROCESSOR_INTERVAL_MS,
            max_file_size: DEFAULT_MAX_FILE_SIZE,
            retry: EventRetryConfig::default(),
            moderation_id,
            moderated_tags: MODERATED_TAGS.iter().map(|s| s.to_string()).collect(),
        }
    }
}

fn default_hs_resolver_interval_ms() -> u64 {
    DEFAULT_HS_RESOLVER_INTERVAL_MS
}

fn default_external_hs_monitoring_interval_ms() -> u64 {
    DEFAULT_EXTERNAL_HS_MONITORING_INTERVAL_MS
}

fn default_key_based_events_limit() -> u16 {
    DEFAULT_KEY_BASED_EVENTS_LIMIT
}

fn default_external_user_concurrency() -> u16 {
    DEFAULT_EXTERNAL_USER_CONCURRENCY
}

fn default_write_permits() -> u16 {
    DEFAULT_WRITE_PERMITS
}

fn default_primary_user_concurrency() -> u16 {
    DEFAULT_PRIMARY_USER_CONCURRENCY
}

fn default_key_pool_concurrency() -> u16 {
    DEFAULT_KEY_POOL_CONCURRENCY
}

fn default_hs_request_concurrency() -> u16 {
    DEFAULT_HS_REQUEST_CONCURRENCY
}

fn default_hs_down_recheck_secs() -> u64 {
    DEFAULT_HS_DOWN_RECHECK_SECS
}

fn deserialize_events_limit<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    check_limit(u16::deserialize(d)?, "events_limit", MAX_EVENTS_LIMIT)
}

fn deserialize_key_based_events_limit<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    check_limit(
        u16::deserialize(d)?,
        "key_based_events_limit",
        MAX_KEY_BASED_EVENTS_LIMIT,
    )
}

/// For a concurrency setting or the write permits: any count but 0.
fn deserialize_at_least_one<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    match u16::deserialize(d)? {
        0 => Err(D::Error::custom("must be at least 1")),
        value => Ok(value),
    }
}

fn deserialize_nonzero_interval_ms<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    match u64::deserialize(d)? {
        0 => Err(D::Error::custom("scheduling interval cannot be 0ms")),
        value => Ok(value),
    }
}

fn check_limit<E: Error>(val: u16, field: &str, max: u16) -> Result<u16, E> {
    match val {
        0 => Err(E::custom(format!("{field} must be at least 1"))),
        v if v > max => Err(E::custom(format!("{field} ({v}) exceeds max ({max})"))),
        v => Ok(v),
    }
}

fn default_hs_resolver_ttl() -> u64 {
    DEFAULT_HS_RESOLVER_TTL
}

#[async_trait]
impl ConfigLoader<WatcherConfig> for WatcherConfig {}

fn default_initial_backoff_secs() -> u64 {
    DEFAULT_INITIAL_BACKOFF_SECS
}

fn default_max_backoff_secs() -> u64 {
    DEFAULT_MAX_BACKOFF_SECS
}

fn default_primary_max_backoff_secs() -> u64 {
    DEFAULT_PRIMARY_MAX_BACKOFF_SECS
}

fn default_retry_processor_interval_ms() -> u64 {
    DEFAULT_RETRY_PROCESSOR_INTERVAL_MS
}

fn default_max_file_size() -> u64 {
    DEFAULT_MAX_FILE_SIZE
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A watcher config written before the primary could be read per key: none of the
    /// `primary_indexing` fields.
    const CONFIG_BEFORE_PRIMARY_INDEXING: &str = r#"
        homeserver = "8um71us3fyw6h8wbcxb5ar3rwusy1a6u49956ikzojg3gcwd1dty"
        events_limit = 50
        monitored_homeservers_limit = 50
        primary_hs_monitoring_interval_ms = 5000
        moderation_id = "uo7jgkykft4885n8cruizwy6khw71mnu5pq3ay9i8pw1ymcn85ko"
        moderated_tags = ["hatespeech"]
    "#;

    /// An old config file still loads, and keeps reading the primary through its batch feed.
    #[test]
    fn a_config_without_the_primary_indexing_fields_loads_with_batch() {
        let config = WatcherConfig::try_from_str(CONFIG_BEFORE_PRIMARY_INDEXING)
            .expect("a config without the new fields should load");

        assert_eq!(config.primary_indexing, PrimaryIndexing::Batch);
        assert_eq!(config.primary_user_concurrency, 10);
        assert_eq!(config.primary_max_backoff_secs, 30);
    }
}
