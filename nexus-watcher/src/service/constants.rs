use std::time::Duration;

/// Name of the watcher config file
pub const WATCHER_CONFIG_FILE_NAME: &str = "watcher-config.toml";
/// Written to [WATCHER_CONFIG_FILE_NAME] by [NexusWatcher::start_from_path](super::NexusWatcher::start_from_path)
/// when the file is missing
pub(crate) const DEFAULT_WATCHER_CONFIG_TOML: &str =
    include_str!("../../default.watcher-config.toml");
/// How long a processor run may take before it is logged as slow
// TODO(#1014): read it, and the run budget, from the config file
pub const SLOW_RUN_THRESHOLD: Duration = Duration::from_secs(3_600);
/// How long a run of the external loop may spend on one homeserver before it stops, keeping
/// the cursors it reached, so one homeserver cannot hold up the others. A homeserver should
/// not need more than this, so a run that spends it backs the homeserver off like a failure,
/// doubling up to `max_backoff_secs`: one whose pass keeps needing more gets one budget per
/// `max_backoff_secs` (1 h by default).
///
/// A key-based run of the primary homeserver has the same budget, without the backoff: its
/// next tick goes on with the users the run left.
pub const KEY_BASED_RUN_BUDGET: Duration = Duration::from_secs(8 * 60);
/// How far past its budget an external homeserver's run may go before it is logged as slow.
/// A run overshoots its budget by the events fetch and the event in progress, and a file event
/// makes two requests (its resource, then its `src` blob). Each request is bounded by
/// `pubky_http_request_timeout_secs`, so this is three times its default (300 s)
pub const KEY_BASED_SLOW_RUN_MARGIN: Duration = Duration::from_secs(3 * 300);
/// How long a key's pass may handle its fetched events, counted from the moment it holds its
/// write permit. Past it the pass starts no further event: it stores the cursor it reached,
/// gives back its permit and is logged as slow, and the next cycle reads the events left.
/// The event in progress is never cut, so a pass holds its permit for the limit plus one
/// event. It is the default `pubky_http_request_timeout_secs` (300 s), the longest one
/// content request of the pass may wait.
pub(crate) const KEY_PASS_TIME_LIMIT: Duration = Duration::from_secs(5 * 60);
/// How long a key of the pool waits for its `/events-stream` answer before it may give the
/// request up at the end of a cycle, once every other pass of the cycle has ended and no key
/// is left to start. The key is left unread and comes first in the next cycle, and no
/// homeserver is marked down for it. An answer of at most `key_based_events_limit` events
/// takes well under a second, so a request this old is hung, not slow.
pub(crate) const UNANSWERED_REQUEST_FLOOR: Duration = Duration::from_secs(10);
