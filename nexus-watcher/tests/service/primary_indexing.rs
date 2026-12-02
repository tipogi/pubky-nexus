//! The primary homeserver read per key (`primary_indexing = "key"`): what its users write
//! reaches the index through the primary's task alone, on a real homeserver. Then a timing
//! comparison, run by hand, of that read with the batch read.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::{stream, StreamExt, TryStreamExt};
use nexus_common::db::{exec_single_row, queries};
use nexus_common::models::post::PostDetails;
use nexus_common::models::user::UserHsCursor;
use nexus_common::types::DynError;
use nexus_common::utils::test_utils::default_ingestor_tests;
use nexus_common::{PrimaryIndexing, WatcherConfig};
use nexus_watcher::service::stats::{ProcessedStats, ProcessorRunStatus};
use nexus_watcher::service::user_hs_resolver::get_user_ids_by_homeserver;
use nexus_watcher::service::{primary_runner, TEventProcessorRunner, WritePermits};
use pubky::{Keypair, ResourcePath};
use pubky_social_specs::legacy_v0::{post_uri_builder, PubkyAppTag, PubkyAppUser};
use pubky_social_specs::PubkyId;

use crate::event_processor::follows::utils::find_follow_relationship;
use crate::event_processor::posts::utils::{short_post, test_user};
use crate::event_processor::tags::utils::find_post_tag;
use crate::event_processor::utils::watcher::{HomeserverHashIdPath, HomeserverPath, WatcherTest};

/// The task that reads a primary homeserver, as the watcher builds it.
type PrimaryTask = Arc<dyn TEventProcessorRunner>;

/// A test homeserver to be the primary. The test only writes to it: nothing is indexed but
/// by the ticks of a [`primary_task`].
async fn primary_homeserver() -> Result<WatcherTest, DynError> {
    Ok(WatcherTest::setup(None)
        .await?
        .remove_event_processing()
        .await)
}

/// The primary's task as the watcher builds it from `config`, with `test`'s homeserver as
/// the primary, sharing `test`'s client, handler and retry scheduler.
fn primary_task(test: &WatcherTest, config: WatcherConfig) -> PrimaryTask {
    let config = WatcherConfig {
        homeserver: test.homeserver_id.clone(),
        ..config
    };
    let shared = &test.event_processor_runner;
    primary_runner(
        &config,
        shared.client.clone(),
        shared.event_handler.clone(),
        shared.retry_scheduler.clone(),
        WritePermits::from_config(&config),
        shared.shutdown_rx.clone(),
    )
}

/// The primary's task with `primary_indexing = "key"` and every other setting at its default.
fn key_task(test: &WatcherTest) -> PrimaryTask {
    let config = WatcherConfig {
        primary_indexing: PrimaryIndexing::Key,
        ..WatcherConfig::default()
    };
    primary_task(test, config)
}

/// One tick of the primary's task, which must read the primary without failing.
async fn tick(task: &PrimaryTask) -> Result<(), DynError> {
    let ProcessedStats(stats) = task.run().await?;
    let statuses: Vec<_> = stats.stats.iter().map(|run| run.status.clone()).collect();
    assert_eq!(statuses, [ProcessorRunStatus::Ok]);

    Ok(())
}

/// Signs a user up on the primary and has Nexus discover their key, as it must before it
/// reads a user per key. Returns the user's keypair and ID.
async fn discovered_user(test: &WatcherTest) -> Result<(Keypair, String), DynError> {
    let user_kp = Keypair::random();
    let user_id = user_kp.public_key().z32();
    test.register_user(&user_kp).await?;
    default_ingestor_tests()
        .maybe_ingest_user(&PubkyId::try_from(user_id.as_str())?)
        .await?;

    Ok((user_kp, user_id))
}

/// A [`discovered_user`] who has written their profile.
async fn user_with_profile(test: &mut WatcherTest) -> Result<(Keypair, String), DynError> {
    let (user_kp, user_id) = discovered_user(test).await?;
    let profile = test_user("Watcher:PrimaryIndexing:User", "");
    test.put(&user_kp, &PubkyAppUser::hs_path(), profile)
        .await?;

    Ok((user_kp, user_id))
}

/// Deletes on the primary what `user_kp` wrote at `paths`, in that order, then their
/// profile, and has a tick of `task` read the deletes, so the test leaves the index without
/// what it put there.
async fn cleanup(
    test: &mut WatcherTest,
    task: &PrimaryTask,
    user_kp: &Keypair,
    paths: &[&ResourcePath],
) -> Result<(), DynError> {
    for path in paths {
        test.del(user_kp, path).await?;
    }
    test.cleanup_user(user_kp).await?;
    tick(task).await?;

    // A user bound to a homeserver is left as a tombstone by their profile's delete
    exec_single_row(queries::del::delete_user(&user_kp.public_key().z32())).await?;

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_primary_read_per_key_indexes_a_post() -> Result<(), DynError> {
    let mut test = primary_homeserver().await?;
    let task = key_task(&test);
    let (author_kp, author_id) = user_with_profile(&mut test).await?;
    let post = short_post("Watcher:PrimaryIndexing:Post");
    let (post_id, post_path) = test.create_post(&author_kp, &post).await?;

    tick(&task).await?;

    let indexed = PostDetails::get_by_id(&author_id, &post_id).await?;
    let author_cursor = UserHsCursor::read(&[&author_id], &test.homeserver_id).await?;
    cleanup(&mut test, &task, &author_kp, &[&post_path]).await?;

    let indexed = indexed.expect("the post must be indexed");
    assert_eq!(indexed.content, post.content);
    assert_ne!(
        author_cursor,
        [0],
        "a read per key moves the author's own cursor on the primary"
    );

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_primary_read_per_key_indexes_a_tag() -> Result<(), DynError> {
    const LABEL: &str = "perkey";

    let mut test = primary_homeserver().await?;
    let task = key_task(&test);
    let (author_kp, author_id) = user_with_profile(&mut test).await?;
    let (tagger_kp, tagger_id) = user_with_profile(&mut test).await?;
    let post = short_post("Watcher:PrimaryIndexing:TaggedPost");
    let (post_id, post_path) = test.create_post(&author_kp, &post).await?;
    // The post is indexed before its tag is written: a run handles its users at once, and a
    // tag handled before its post waits in the retry queue
    tick(&task).await?;
    let tag = PubkyAppTag {
        uri: post_uri_builder(author_id.clone(), post_id.clone()),
        label: LABEL.to_string(),
        created_at: Utc::now().timestamp_millis(),
    };
    let tag_path = tag.hs_path();
    test.put(&tagger_kp, &tag_path, tag).await?;

    tick(&task).await?;

    let indexed = find_post_tag(&author_id, &post_id, LABEL).await?;
    // The tag leaves the index before the post it is on
    cleanup(&mut test, &task, &tagger_kp, &[&tag_path]).await?;
    cleanup(&mut test, &task, &author_kp, &[&post_path]).await?;

    let indexed = indexed.expect("the tag must be indexed");
    assert_eq!(indexed.taggers, [tagger_id]);

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_primary_read_per_key_indexes_a_follow() -> Result<(), DynError> {
    let mut test = primary_homeserver().await?;
    let task = key_task(&test);
    let (follower_kp, follower_id) = user_with_profile(&mut test).await?;
    let (followee_kp, followee_id) = user_with_profile(&mut test).await?;
    let follow_path = test.create_follow(&follower_kp, &followee_id).await?;

    tick(&task).await?;

    let follows = find_follow_relationship(&follower_id, &followee_id).await?;
    // The follow leaves the index before the user it points at
    cleanup(&mut test, &task, &follower_kp, &[&follow_path]).await?;
    cleanup(&mut test, &task, &followee_kp, &[]).await?;

    assert!(follows);

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn test_primary_read_per_key_indexes_a_delete() -> Result<(), DynError> {
    let mut test = primary_homeserver().await?;
    let task = key_task(&test);
    let (author_kp, author_id) = user_with_profile(&mut test).await?;
    let post = short_post("Watcher:PrimaryIndexing:DeletedPost");
    let (post_id, post_path) = test.create_post(&author_kp, &post).await?;
    tick(&task).await?;
    assert!(PostDetails::get_by_id(&author_id, &post_id)
        .await?
        .is_some());

    test.del(&author_kp, &post_path).await?;
    tick(&task).await?;

    let indexed = PostDetails::get_by_id(&author_id, &post_id).await?;
    cleanup(&mut test, &task, &author_kp, &[]).await?;

    assert!(indexed.is_none(), "the deleted post must leave the index");

    Ok(())
}

/// Users [`timing_of_a_batch_pass_and_key_passes_over_the_primary`] seeds on the primary,
/// unless the environment variable [`TIMING_USERS_VAR`] gives another number.
const TIMING_USERS: usize = 200;
const TIMING_USERS_VAR: &str = "PRIMARY_INDEXING_TIMING_USERS";
/// Of the seeded users, those who write a post before each timed pass
const TIMING_ACTIVE_USERS: usize = 5;

/// One timed pass over the primary.
struct TimedPass {
    read: &'static str,
    users_per_request: Option<u16>,
    fetch_concurrency: Option<u16>,
    /// Event requests the pass sends the homeserver: one for the batch feed, one per group
    /// of users for a read per key
    event_requests: usize,
    wall_time: Duration,
}

/// Prints how long one pass over the same primary takes when it is read through its batch
/// feed and when it is read per key, at 1 and 50 users per request and 1 and 4 requests in
/// flight. Most of the primary's users are quiet, as on a real homeserver: a few write one
/// post before each pass, and the pass must index those posts.
///
/// It gives numbers and asserts none of them. Run it by hand:
/// `cargo nextest run -p nexus-watcher timing_of_a_batch_pass --run-ignored only --no-capture`
#[tokio_shared_rt::test(shared)]
#[ignore = "a timing comparison, run by hand: it prints a table and asserts no timing"]
async fn timing_of_a_batch_pass_and_key_passes_over_the_primary() -> Result<(), DynError> {
    let user_count = match std::env::var(TIMING_USERS_VAR) {
        Ok(value) => value.parse()?,
        Err(_) => TIMING_USERS,
    };
    let mut test = primary_homeserver().await?;

    let users: Vec<(Keypair, String)> = stream::iter(0..user_count)
        .map(|_| discovered_user(&test))
        .buffer_unordered(8)
        .try_collect()
        .await?;
    let bound = get_user_ids_by_homeserver(&test.homeserver_id).await?;
    assert_eq!(bound.len(), user_count, "every seeded user must be read");
    let active = &users[..TIMING_ACTIVE_USERS.min(user_count)];
    for (user_kp, _) in active {
        let profile = test_user("Watcher:PrimaryIndexing:ActiveUser", "");
        test.put(user_kp, &PubkyAppUser::hs_path(), profile).await?;
    }

    let batch_task = primary_task(&test, WatcherConfig::default());
    let passes =
        [(1, 1), (1, 4), (50, 1), (50, 4)].map(|(users_per_request, fetch_concurrency)| {
            let config = WatcherConfig {
                primary_indexing: PrimaryIndexing::Key,
                key_based_users_per_request: users_per_request,
                primary_fetch_concurrency: fetch_concurrency,
                ..WatcherConfig::default()
            };
            let pass = TimedPass {
                read: "key",
                users_per_request: Some(users_per_request),
                fetch_concurrency: Some(fetch_concurrency),
                event_requests: user_count.div_ceil(usize::from(users_per_request)),
                wall_time: Duration::ZERO,
            };
            (pass, primary_task(&test, config))
        });
    let batch_pass = TimedPass {
        read: "batch",
        users_per_request: None,
        fetch_concurrency: None,
        event_requests: 1,
        wall_time: Duration::ZERO,
    };
    let passes = std::iter::once((batch_pass, batch_task.clone())).chain(passes);

    // The batch feed has one cursor and a read per key one per user, so after a pass of one
    // the other reads what that pass read. Both are brought to the end of what was written
    // before each timed pass, so every timed pass reads only the posts written for it.
    let catch_up = [batch_task, key_task(&test)];
    for task in &catch_up {
        tick(task).await?;
    }

    let mut timed = Vec::new();
    for (mut pass, task) in passes {
        let mut posts = Vec::new();
        for (user_kp, user_id) in active {
            let post = short_post("Watcher:PrimaryIndexing:TimedPost");
            let (post_id, _) = test.create_post(user_kp, &post).await?;
            posts.push((user_id, post_id));
        }

        let started = Instant::now();
        tick(&task).await?;
        pass.wall_time = started.elapsed();

        for (author_id, post_id) in posts {
            let indexed = PostDetails::get_by_id(author_id, &post_id).await?;
            assert!(indexed.is_some(), "the pass must index every new post");
        }
        timed.push(pass);
        for task in &catch_up {
            tick(task).await?;
        }
    }

    let or_dash = |value: Option<u16>| value.map_or("-".to_string(), |value| value.to_string());
    println!(
        "\nOne pass over a primary of {user_count} users, {} of them with one new post:\n",
        active.len()
    );
    println!("| read  | users_per_request | fetch_concurrency | event requests | wall time |");
    println!("|-------|-------------------|-------------------|----------------|-----------|");
    for pass in timed {
        println!(
            "| {:<5} | {:>17} | {:>17} | {:>14} | {:>6} ms |",
            pass.read,
            or_dash(pass.users_per_request),
            or_dash(pass.fetch_concurrency),
            pass.event_requests,
            pass.wall_time.as_millis()
        );
    }

    Ok(())
}
