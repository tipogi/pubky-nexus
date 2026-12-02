//! The `/events-stream` request the client builds: which homeserver and users it asks, each
//! from which cursor, and that a rate-limited request is retried. The count is capped by the
//! client itself (`read_user_events`), so it is covered by a unit test instead, and the
//! `/pub/` path filter cannot be observed, because the homeserver accepts writes only under
//! `/pub/`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::profile;
use crate::event_processor::utils::watcher::{
    retrieve_and_handle_event_line, unrank_user, WatcherTest,
};
use crate::service::utils::create_mock_handler;
use chrono::Utc;
use nexus_common::models::homeserver::{Homeserver, HsBlacklist};
use nexus_common::models::user::{set_user_homeserver, Epoch, UserDetails, UserHsCursor};
use nexus_common::types::DynError;
use nexus_common::DEFAULT_KEY_BASED_USERS_PER_REQUEST;
use nexus_watcher::service::indexer::{KeyBasedEventProcessor, TEventProcessor};
use nexus_watcher::service::runner::{UserNotFoundBackoff, UserResumePoints};
use nexus_watcher::service::KEY_BASED_RUN_BUDGET;
use pubky::{Keypair, PublicKey};
use pubky_social_specs::legacy_v0::{PubkyAppPost, PubkyAppPostKind};
use pubky_social_specs::PubkyId;
use pubky_testnet::pubky_homeserver::{
    ConfigToml, GlobPattern, HttpMethod, LimitKeyType, MockDataDir, PathLimit,
};

/// A user's events come from the homeserver they are asked of, not the one their PKARR
/// record names, and a later request from the last cursor returns only the events after it.
#[tokio_shared_rt::test(shared)]
async fn test_user_events_come_from_the_homeserver_after_the_cursor() -> Result<(), DynError> {
    let mut test = WatcherTest::setup(None).await?;
    let user_kp = Keypair::random();
    let user_id = test.create_user(&user_kp, &profile("first")).await?;
    test.create_profile(&user_kp, &profile("second")).await?;
    // The user's PKARR record now names another homeserver, so only a request to the one
    // asked finds these events.
    let other_hs = test.testnet.create_random_homeserver().await?.public_key();
    test.register_user_in_hs(&user_kp, &other_hs).await?;
    let client = &test.event_processor_runner.client;
    let user_pk = user_kp.public_key();

    let first = client
        .user_events(&test.homeserver_id, &user_pk, 0, 1)
        .await?;

    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].owner().z32(), user_id);

    let cursor = first[0].cursor;
    let rest = client
        .user_events(&test.homeserver_id, &user_pk, cursor, 100)
        .await?;

    // The key now names the other homeserver, so the usual cleanup helper would delete the
    // profile there, where it never was. Undo `create_user` through the DEL handler instead.
    unrank_user(&user_id).await?;
    retrieve_and_handle_event_line(
        &format!("DEL pubky://{user_id}/pub/pubky.app/profile.json"),
        &test.homeserver_id,
        test.event_processor_runner.event_handler.clone(),
    )
    .await?;

    assert_eq!(rest.len(), 1, "{rest:?}");
    assert!(rest[0].cursor > cursor, "{rest:?}");
    assert_eq!(rest[0].owner().z32(), user_id);

    Ok(())
}

/// Signs a user up on `hs`, binds them to it in the graph so its key-based runs read them,
/// and writes two posts there. Returns the user's ID and the URIs of the two posts, in the
/// order they were written.
async fn user_with_two_posts_on(
    test: &mut WatcherTest,
    hs: &PubkyId,
) -> Result<(String, [String; 2]), DynError> {
    let user_kp = Keypair::random();
    let user_id = user_kp.public_key().z32();
    test.register_user_in_hs(&user_kp, &hs.to_public_key()?)
        .await?;
    let user = UserDetails {
        id: PubkyId::try_from(user_id.as_str())?,
        name: "Watcher:GroupRead:User".into(),
        bio: None,
        status: None,
        links: Vec::new(),
        image: None,
        indexed_at: Utc::now().timestamp_millis(),
        deleted: false,
        epoch: Epoch::V0,
    };
    user.put_to_graph().await?;
    set_user_homeserver(&user_id, hs).await?;

    let post = PubkyAppPost {
        content: "Watcher:GroupRead:Post".to_string(),
        kind: PubkyAppPostKind::Short,
        parent: None,
        embed: None,
        attachments: None,
        lock: None,
    };
    let mut post_uris = Vec::new();
    for _ in 0..2 {
        let (post_id, _) = test.create_post(&user_kp, &post).await?;
        post_uris.push(format!("pubky://{user_id}/pub/pubky.app/posts/{post_id}"));
    }

    Ok((user_id, [post_uris[0].clone(), post_uris[1].clone()]))
}

/// Several users of one homeserver, each with events of their own and a cursor of their
/// own, are read in one group through the real client: each gets exactly their events after
/// their cursor, in order, and each cursor advances to its user's last event.
#[tokio_shared_rt::test(shared)]
async fn test_users_read_in_one_group_get_their_own_events_and_cursors() -> Result<(), DynError> {
    let mut test = WatcherTest::setup(None).await?;
    let hs = PubkyId::from(test.testnet.create_random_homeserver().await?.public_key());
    Homeserver::new(hs.clone()).put_to_graph().await?;
    let (unread_id, unread_posts) = user_with_two_posts_on(&mut test, &hs).await?;
    let (half_read_id, half_read_posts) = user_with_two_posts_on(&mut test, &hs).await?;
    let (read_id, _) = user_with_two_posts_on(&mut test, &hs).await?;
    let client = test.event_processor_runner.client.clone();

    // Each user's own two events, as the homeserver numbers them
    let mut event_cursors = Vec::new();
    for user_id in [&unread_id, &half_read_id, &read_id] {
        let events = client.user_events(&hs, &user_id.parse()?, 0, 100).await?;
        assert_eq!(events.len(), 2, "{events:?}");
        event_cursors.push([events[0].cursor, events[1].cursor]);
    }
    // The first user was never read, the second up to their first post, the third in full
    UserHsCursor::write(&half_read_id, &hs, event_cursors[1][0]).await?;
    UserHsCursor::write(&read_id, &hs, event_cursors[2][1]).await?;

    let handler = create_mock_handler(Ok(()), None);
    Arc::new(KeyBasedEventProcessor {
        homeserver_id: hs.clone(),
        limit: 100,
        users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
        event_handler: handler.clone(),
        client,
        user_not_found_backoff: Arc::new(UserNotFoundBackoff::default()),
        hs_blacklist: HsBlacklist::default(),
        retry_scheduler: test.event_processor_runner.retry_scheduler.clone(),
        shutdown_rx: test.event_processor_runner.shutdown_rx.clone(),
        user_resume_points: Arc::new(UserResumePoints::default()),
        budget: KEY_BASED_RUN_BUDGET,
    })
    .run()
    .await
    .map_err(|e| format!("{e:?}"))?;

    let handled_uris = handler.get_handled_uris();
    let handled_of = |user_id: &str| -> Vec<&String> {
        handled_uris
            .iter()
            .filter(|uri| uri.contains(user_id))
            .collect()
    };
    assert_eq!(handled_of(&unread_id), [&unread_posts[0], &unread_posts[1]]);
    assert_eq!(handled_of(&half_read_id), [&half_read_posts[1]]);
    assert!(handled_of(&read_id).is_empty(), "{handled_uris:?}");
    assert_eq!(handled_uris.len(), 3, "{handled_uris:?}");

    let cursors = UserHsCursor::read(&[&unread_id, &half_read_id, &read_id], &hs).await?;
    assert_eq!(
        cursors,
        [
            event_cursors[0][1],
            event_cursors[1][1],
            event_cursors[2][1]
        ],
        "each cursor must be at its own user's last event"
    );

    Ok(())
}

/// A homeserver in `test`'s network that answers one `/events-stream` request a second per
/// client address, and 429 to the rest.
async fn homeserver_allowing_one_stream_request_a_second(
    test: &mut WatcherTest,
) -> Result<PublicKey, DynError> {
    // No database URL: `MockDataDir` takes the stack's test database from
    // `TEST_PUBKY_CONNECTION_STRING`, as the testnet does for its own homeservers.
    let mut config = ConfigToml::default_test_config();
    config.drive.rate_limits.push(PathLimit {
        path: GlobPattern::new("/events-stream"),
        method: HttpMethod::from(http::Method::GET),
        quota: "1r/s".parse()?,
        key: LimitKeyType::Ip,
        burst: None,
        whitelist: vec![],
    });
    let mock_dir = MockDataDir::new(config, Some(Keypair::random()))?;
    let homeserver = test
        .testnet
        .create_homeserver_app_with_mock(mock_dir)
        .await?;
    Ok(homeserver.public_key())
}

/// A rate-limited `/events-stream` request is retried through the real client: a homeserver
/// that allows one such request a second still answers the second request in a row, once
/// the client has waited out the 429.
#[tokio_shared_rt::test(shared)]
async fn test_rate_limited_user_events_are_retried_against_a_homeserver() -> Result<(), DynError> {
    let mut test = WatcherTest::setup(None).await?;
    let hs = homeserver_allowing_one_stream_request_a_second(&mut test).await?;
    let user_kp = Keypair::random();
    test.register_user_in_hs(&user_kp, &hs).await?;
    let client = &test.event_processor_runner.client;
    let hs_id = PubkyId::from(hs);
    let user_pk = user_kp.public_key();

    client.user_events(&hs_id, &user_pk, 0, 10).await?;
    let asked_again = Instant::now();
    let events = client.user_events(&hs_id, &user_pk, 0, 10).await?;

    assert!(events.is_empty(), "{events:?}");
    assert!(
        asked_again.elapsed() >= Duration::from_secs(1),
        "the second request should have waited out a 429, took {:?}",
        asked_again.elapsed()
    );

    Ok(())
}
