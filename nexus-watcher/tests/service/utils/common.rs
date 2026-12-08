use crate::utils::MockEventHandler;
use chrono::Utc;
use nexus_common::models::user::{set_user_homeserver, Epoch, UserDetails};
use nexus_common::types::DynError;
use nexus_watcher::errors::EventProcessorError;
use nexus_watcher::events::retry::{InMemoryRetryStore, RetryStore};
use pubky_social_specs::PubkyId;
use std::sync::{Arc, Mutex};

pub const TEST_USER_ID: &str = "uo7jgkykft4885n8cruizwy6khw71mnu5pq3ay9i8pw1ymcn85ko";

pub fn new_in_memory_store() -> Arc<dyn RetryStore> {
    Arc::new(InMemoryRetryStore::new())
}

/// Create a mock event handler with an invocation counter.
///
/// The returned handler tracks how many times `handle()` was called via
/// its `handle_count` field. Wrap it in `Arc` before passing to processors.
pub fn create_mock_handler(
    result: Result<(), EventProcessorError>,
    target_substring: Option<&str>,
) -> Arc<MockEventHandler> {
    MockEventHandler {
        result,
        target_uri_substring: target_substring.map(str::to_string),
        handle_count: Arc::new(Mutex::new(0)),
        handled_uris: Arc::new(Mutex::new(Vec::new())),
        handled_homeserver_ids: Arc::new(Mutex::new(Vec::new())),
    }
    .into()
}

/// Puts `user_id` in the graph as a user hosted by `homeserver_id`, so the homeserver's
/// key-based runs read them.
pub async fn put_user_on_homeserver(
    user_id: &PubkyId,
    homeserver_id: &PubkyId,
) -> Result<(), DynError> {
    let user = UserDetails {
        id: user_id.clone(),
        name: "key-based-processor-test-user".into(),
        bio: None,
        status: None,
        links: Vec::new(),
        image: None,
        indexed_at: Utc::now().timestamp_millis(),
        deleted: false,
        epoch: Epoch::V0,
    };

    user.put_to_graph().await?;
    set_user_homeserver(user_id, homeserver_id).await?;

    Ok(())
}
