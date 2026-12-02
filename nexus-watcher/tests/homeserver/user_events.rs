//! The `/events-stream` request the client builds: which homeserver and users it asks, each
//! from which cursor, and that a rate-limited request is retried. The count is capped by the
//! client itself (`read_user_events`), so it is covered by a unit test instead, and the
//! `/pub/` path filter cannot be observed, because the homeserver accepts writes only under
//! `/pub/`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::profile;
use crate::event_processor::posts::utils::{find_post_counts, short_post};
use crate::event_processor::tags::utils::find_post_tag;
use crate::event_processor::users::utils::find_user_counts;
use crate::event_processor::utils::watcher::{
    retrieve_and_handle_event_line, unrank_user, HomeserverHashIdPath, WatcherTest,
};
use crate::service::utils::{create_mock_handler, new_in_memory_store, put_user_on_homeserver};
use chrono::Utc;
use nexus_common::config::EventRetryConfig;
use nexus_common::db::{exec_single_row, queries};
use nexus_common::models::homeserver::{Homeserver, HsBlacklist};
use nexus_common::models::user::UserHsCursor;
use nexus_common::types::DynError;
use nexus_common::DEFAULT_KEY_BASED_USERS_PER_REQUEST;
use nexus_watcher::events::retry::{InitialBackoff, RetryProcessor, RetryScheduler};
use nexus_watcher::events::EventHandler;
use nexus_watcher::service::indexer::{KeyBasedEventProcessor, TEventProcessor};
use nexus_watcher::service::runner::{UserNotFoundBackoff, UserResumePoints};
use nexus_watcher::service::{WritePermits, KEY_BASED_RUN_BUDGET};
use pubky::{Keypair, PublicKey};
use pubky_social_specs::legacy_v0::{post_uri_builder, PubkyAppTag};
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

/// Signs a user up on `hs` and binds them to it in the graph, so its key-based runs read
/// them. Returns the user's keypair and ID.
async fn user_on(test: &WatcherTest, hs: &PubkyId) -> Result<(Keypair, String), DynError> {
    let user_kp = Keypair::random();
    let user_id = PubkyId::from(user_kp.public_key());
    test.register_user_in_hs(&user_kp, &hs.to_public_key()?)
        .await?;
    put_user_on_homeserver(&user_id, hs).await?;

    Ok((user_kp, user_id.to_string()))
}

/// Deletes from the graph the users [`user_on`] or [`put_user_on_homeserver`] put there,
/// with every relationship they have.
async fn delete_users<'a>(user_ids: impl IntoIterator<Item = &'a String>) -> Result<(), DynError> {
    for user_id in user_ids {
        exec_single_row(queries::del::delete_user(user_id)).await?;
    }

    Ok(())
}

/// A key-based processor over `hs` that reads it through `test`'s client, its users in one
/// group, and hands their events to `event_handler`, `handle_concurrency` users at once.
fn group_processor(
    test: &WatcherTest,
    hs: &PubkyId,
    event_handler: Arc<dyn EventHandler>,
    handle_concurrency: usize,
) -> KeyBasedEventProcessor {
    let shared = &test.event_processor_runner;
    KeyBasedEventProcessor {
        homeserver_id: hs.clone(),
        limit: 100,
        users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
        fetch_concurrency: 1,
        handle_concurrency,
        write_permits: WritePermits::new(handle_concurrency),
        event_handler,
        client: shared.client.clone(),
        user_not_found_backoff: Arc::new(UserNotFoundBackoff::default()),
        hs_blacklist: HsBlacklist::default(),
        retry_scheduler: shared.retry_scheduler.clone(),
        shutdown_rx: shared.shutdown_rx.clone(),
        user_resume_points: Arc::new(UserResumePoints::default()),
        budget: KEY_BASED_RUN_BUDGET,
    }
}

/// Signs a user up on `hs` as [`user_on`] does and writes two posts there. Returns the
/// user's ID and the URIs of the two posts, in the order they were written.
async fn user_with_two_posts_on(
    test: &mut WatcherTest,
    hs: &PubkyId,
) -> Result<(String, [String; 2]), DynError> {
    let (user_kp, user_id) = user_on(test, hs).await?;
    let post = short_post("Watcher:GroupRead:Post");
    let mut post_uris = Vec::new();
    for _ in 0..2 {
        let (post_id, _) = test.create_post(&user_kp, &post).await?;
        post_uris.push(format!("pubky://{user_id}/pub/pubky.app/posts/{post_id}"));
    }

    Ok((user_id, [post_uris[0].clone(), post_uris[1].clone()]))
}

/// The URIs among `handled_uris` that are `user_id`'s, in the order they were handled.
fn handled_by<'a>(handled_uris: &'a [String], user_id: &str) -> Vec<&'a String> {
    handled_uris
        .iter()
        .filter(|uri| uri.contains(user_id))
        .collect()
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
    Arc::new(group_processor(&test, &hs, handler.clone(), 1))
        .run()
        .await
        .map_err(|e| format!("{e:?}"))?;

    let handled_uris = handler.get_handled_uris();
    let cursors = UserHsCursor::read(&[&unread_id, &half_read_id, &read_id], &hs).await?;
    delete_users([&unread_id, &half_read_id, &read_id]).await?;

    assert_eq!(
        handled_by(&handled_uris, &unread_id),
        [&unread_posts[0], &unread_posts[1]]
    );
    assert_eq!(
        handled_by(&handled_uris, &half_read_id),
        [&half_read_posts[1]]
    );
    assert!(
        handled_by(&handled_uris, &read_id).is_empty(),
        "{handled_uris:?}"
    );
    assert_eq!(handled_uris.len(), 3, "{handled_uris:?}");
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

/// A group with one user the homeserver does not host is still read, through the real
/// client: the homeserver answers 404 to the request for the whole group, the run asks for
/// its halves, and so the other users' events are handled and their cursors advance. Only
/// the user the homeserver does not host is backed off.
#[tokio_shared_rt::test(shared)]
async fn test_users_grouped_with_one_the_homeserver_does_not_host_are_still_read(
) -> Result<(), DynError> {
    let mut test = WatcherTest::setup(None).await?;
    let hs = PubkyId::from(test.testnet.create_random_homeserver().await?.public_key());
    Homeserver::new(hs.clone()).put_to_graph().await?;
    let (first_id, first_posts) = user_with_two_posts_on(&mut test, &hs).await?;
    let (second_id, second_posts) = user_with_two_posts_on(&mut test, &hs).await?;
    // Bound to the homeserver in the graph, and never signed up there
    let unknown = PubkyId::from(Keypair::random().public_key());
    put_user_on_homeserver(&unknown, &hs).await?;
    let user_ids = [&first_id, &second_id, &unknown.to_string()];

    // The last event of each hosted user, as the homeserver numbers it
    let mut last_event_cursors = Vec::new();
    for user_id in [&first_id, &second_id] {
        let client = &test.event_processor_runner.client;
        let events = client.user_events(&hs, &user_id.parse()?, 0, 100).await?;
        assert_eq!(events.len(), 2, "{events:?}");
        last_event_cursors.push(events[1].cursor);
    }

    let handler = create_mock_handler(Ok(()), None);
    let backoff = Arc::new(UserNotFoundBackoff::default());
    Arc::new(KeyBasedEventProcessor {
        user_not_found_backoff: backoff.clone(),
        ..group_processor(&test, &hs, handler.clone(), 1)
    })
    .run()
    .await
    .map_err(|e| format!("{e:?}"))?;

    let handled_uris = handler.get_handled_uris();
    let cursors = UserHsCursor::read(&[&first_id, &second_id], &hs).await?;
    let mut backed_off = Vec::new();
    for user_id in user_ids {
        backed_off.push(backoff.consume_skip(&user_id.parse()?).await);
    }
    delete_users(user_ids).await?;

    assert_eq!(
        handled_by(&handled_uris, &first_id),
        [&first_posts[0], &first_posts[1]]
    );
    assert_eq!(
        handled_by(&handled_uris, &second_id),
        [&second_posts[0], &second_posts[1]]
    );
    assert_eq!(handled_uris.len(), 4, "{handled_uris:?}");
    assert_eq!(
        cursors, last_event_cursors,
        "each hosted user's cursor must be at their last event"
    );
    assert_eq!(
        backed_off,
        [false, false, true],
        "only the user the homeserver does not host may be backed off"
    );

    Ok(())
}

/// What the tags and follows of [`counts_after_users_tag_and_follow`] left in the index.
#[derive(Debug, PartialEq)]
struct TagAndFollowCounts {
    /// Taggers of the label on the post
    taggers: usize,
    /// Tags the post counts
    post_tags: u32,
    /// Followers the post's author counts
    followers: u32,
}

/// Six users of one external homeserver each tag the same post with the same label and
/// follow its author, then one key-based run reads them through the real client and handler,
/// `handle_concurrency` users at once. An event the run left in its retry queue, as it does
/// one whose graph write deadlocked with another user's, is retried before the counts are
/// read. Returns the counts this left on the post and its author.
///
/// The tags, the follows, the six users, the post and its author are deleted again.
async fn counts_after_users_tag_and_follow(
    test: &mut WatcherTest,
    handle_concurrency: usize,
) -> Result<TagAndFollowCounts, DynError> {
    const LABEL: &str = "concurrent";

    let author_kp = Keypair::random();
    let author_id = test.create_user(&author_kp, &profile("author")).await?;
    let post = short_post("Watcher:ConcurrentUsers:Post");
    let (post_id, post_path) = test.create_post(&author_kp, &post).await?;

    let hs = PubkyId::from(test.testnet.create_random_homeserver().await?.public_key());
    Homeserver::new(hs.clone()).put_to_graph().await?;
    // Each user with the paths of their tag and of their follow
    let mut users = Vec::new();
    for _ in 0..6 {
        let (user_kp, user_id) = user_on(test, &hs).await?;
        let tag = PubkyAppTag {
            uri: post_uri_builder(author_id.clone(), post_id.clone()),
            label: LABEL.to_string(),
            created_at: Utc::now().timestamp_millis(),
        };
        let tag_path = tag.hs_path();
        test.put(&user_kp, &tag_path, tag).await?;
        let follow_path = test.create_follow(&user_kp, &author_id).await?;
        users.push((user_kp, user_id, [tag_path, follow_path]));
    }

    // A queue of the run's own, due at once, so the retry below finds what the run queued
    let retry_store = new_in_memory_store();
    let due_at_once = InitialBackoff {
        missing_dep_ms: 0,
        transient_ms: 0,
    };
    let event_handler = test.event_processor_runner.event_handler.clone();
    Arc::new(KeyBasedEventProcessor {
        retry_scheduler: Arc::new(RetryScheduler::new(retry_store.clone(), due_at_once)),
        ..group_processor(test, &hs, event_handler.clone(), handle_concurrency)
    })
    .run()
    .await
    .map_err(|e| format!("{e:?}"))?;
    Arc::new(RetryProcessor {
        event_handler: event_handler.clone(),
        shutdown_rx: test.event_processor_runner.shutdown_rx.clone(),
        config: EventRetryConfig::default(),
        store: retry_store,
        write_permits: WritePermits::new(1),
    })
    .run()
    .await
    .map_err(|e| format!("{e:?}"))?;

    let taggers = find_post_tag(&author_id, &post_id, LABEL)
        .await?
        .map_or(0, |tag| tag.taggers_count);
    let counts = TagAndFollowCounts {
        taggers,
        post_tags: find_post_counts(&author_id, &post_id).await.tags,
        followers: find_user_counts(&author_id).await.followers,
    };

    // The six users delete their tag and their follow, and a run that handles them in turn
    // reads the deletes
    for (user_kp, _, paths) in &users {
        for path in paths {
            test.del(user_kp, path).await?;
        }
    }
    Arc::new(group_processor(test, &hs, event_handler, 1))
        .run()
        .await
        .map_err(|e| format!("{e:?}"))?;
    delete_users(users.iter().map(|(_, user_id, _)| user_id)).await?;
    test.cleanup_post(&author_kp, &post_path).await?;
    test.cleanup_user(&author_kp).await?;

    Ok(counts)
}

/// Users of one homeserver who tag the same post and follow the same user, handled four at
/// once, leave the tag and follow counts that handling them one at a time leaves.
#[tokio_shared_rt::test(shared)]
async fn test_users_handled_at_once_leave_the_counts_of_users_handled_in_turn(
) -> Result<(), DynError> {
    let mut test = WatcherTest::setup(None).await?;

    let in_turn = counts_after_users_tag_and_follow(&mut test, 1).await?;
    let at_once = counts_after_users_tag_and_follow(&mut test, 4).await?;

    assert_eq!(at_once, in_turn);
    assert_eq!(
        in_turn,
        TagAndFollowCounts {
            taggers: 6,
            post_tags: 6,
            followers: 6
        }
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
