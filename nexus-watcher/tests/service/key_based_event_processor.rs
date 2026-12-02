use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::Utc;
use nexus_common::config::EventRetryConfig;
use nexus_common::db::{
    exec_single_row, graph::Query, PubkyClientError, PubkyClientResult, RedisOps,
};
use nexus_common::models::homeserver::{Homeserver, HsBlacklist};
use nexus_common::models::user::{
    set_user_homeserver, set_user_homeserver_stale, user_hs_cursor_key, PkdnsHomeserverResolver,
    PkdnsRecord, UserDetails, UserHsCursor,
};
use nexus_common::types::DynError;
use nexus_common::utils::test_utils::{graph_pull_failure, random_pubky_id};
use nexus_common::{PrimaryIndexing, WatcherConfig, DEFAULT_KEY_BASED_USERS_PER_REQUEST};
use nexus_watcher::errors::EventProcessorError;
use nexus_watcher::events::retry::{
    IndexKey, InitialBackoff, RetryEvent, RetryProcessor, RetryScheduler,
};
use nexus_watcher::events::EventHandler;
use nexus_watcher::events::{Event, EventType};
use nexus_watcher::homeserver::{HomeserverClient, HsError, HsErrorKind, HsOp, HsStreamEvent};
use nexus_watcher::service::indexer::{KeyBasedEventProcessor, RunError, TEventProcessor};
use nexus_watcher::service::runner::{UserNotFoundBackoff, UserResumePoints};
use nexus_watcher::service::stats::ProcessorRunStatus;
use nexus_watcher::service::{
    KeyBasedEventProcessorRunner, PrimaryKeyBasedRunner, TEventProcessorRunner, WritePermits,
    KEY_BASED_RUN_BUDGET,
};
use pubky::{Keypair, PubkyResource, PublicKey};
use pubky_social_specs::PubkyId;
use tokio::sync::{watch, Notify};

use crate::service::utils::{
    create_mock_handler, new_in_memory_store, put_user_on_homeserver, setup, MockHomeserverClient,
};

#[tokio_shared_rt::test(shared)]
async fn key_based_processor_skips_unrecognized_events() -> Result<(), DynError> {
    setup().await?;

    // Create a homeserver with one hosted user to resolve during the run.
    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_id = create_user_on_homeserver(&homeserver).await?;

    // Return one unrecognized event followed by one valid pubky.app event for the same user.
    let source = Arc::new(MockHomeserverClient::default().with_events(vec![vec![
        stream_event(1, &user_id, "/pub/other.app/profile.json")?,
        stream_event(2, &user_id, "/pub/pubky.app/profile.json")?,
    ]]));

    let handler = create_mock_handler(Ok(()), None);
    let hs_id = homeserver.id.to_string();
    let processor = processor(homeserver, handler.clone(), source.clone());

    processor.run().await?;

    // The unrecognized event is skipped, while the valid event is handled.
    assert_eq!(handler.get_handle_count(), 1);
    // As read from this homeserver, whose key the handler stores with the line.
    assert_eq!(handler.get_handled_homeserver_ids(), vec![hs_id]);

    // The processor fetched events only for the hosted user.
    assert_eq!(source.calls().await, vec![user_id]);

    Ok(())
}

/// The per-user read keeps tombstoned users: the profile write that clears a
/// tombstone can only be seen by reading them, so dropping them here would
/// make tombstoning a one-way door.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_reads_tombstoned_users() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_id = create_user_on_homeserver(&homeserver).await?;
    UserDetails::tombstone(&PubkyId::try_from(user_id.as_str())?)
        .put_to_graph()
        .await?;

    let source = Arc::new(MockHomeserverClient::default());
    let processor = processor(
        homeserver,
        create_mock_handler(Ok(()), None),
        source.clone(),
    );

    processor.run().await?;

    assert_eq!(source.calls().await, vec![user_id]);

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn key_based_processor_rejects_unrecognized_event_for_mismatched_user() -> Result<(), DynError>
{
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let mismatched_user_id = random_pubky_id().to_string();
    let cursor_key = user_hs_cursor_key(&user_id);
    UserHsCursor::put_index_sorted_set(&cursor_key, &[(10.0, hs_id.as_str())], None, None).await?;

    let source = Arc::new(MockHomeserverClient::default().with_events(vec![vec![
        stream_event(100, &mismatched_user_id, "/pub/other.app/profile.json")?,
        stream_event(101, &user_id, "/pub/pubky.app/profile.json")?,
    ]]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source);

    processor.run().await?;

    assert_eq!(handler.get_handle_count(), 0);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, Some(10));

    Ok(())
}

#[tokio_shared_rt::test(shared)]
async fn key_based_processor_stops_mismatched_user_stream_but_continues_other_users(
) -> Result<(), DynError> {
    setup().await?;

    // Create a homeserver with two hosted users to resolve during the run.
    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;

    // This ID is not hosted on the homeserver; it simulates a malicious or broken event source.
    let user_c_id = random_pubky_id().to_string();

    // For the first hosted user, return an event whose URI belongs to a different user.
    // The following valid event for the same hosted user must not be processed after that mismatch.
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (
            user_a_id.clone(),
            vec![
                stream_event(1, &user_c_id, "/pub/pubky.app/profile.json")?,
                stream_event(2, &user_a_id, "/pub/pubky.app/profile.json")?,
            ],
        ),
        // For the second hosted user, return a valid event to prove processing continues.
        (
            user_b_id.clone(),
            vec![stream_event(3, &user_b_id, "/pub/pubky.app/profile.json")?],
        ),
    ]));

    // Wire the processor to the user-keyed mock source and handler.
    let handler = create_mock_handler(Ok(()), None);
    let hs_id = homeserver.id.to_string();
    let processor = processor(homeserver, handler.clone(), source.clone());

    // Run one processing pass. User-level mismatches should be logged and skipped, not fail the run.
    let result = processor.run().await;

    assert!(result.is_ok());

    // Both hosted users were fetched from the same homeserver despite the first user's mismatch.
    let calls = source.calls().await;
    assert_eq!(calls.len(), 2);
    assert!(calls.contains(&user_a_id));
    assert!(calls.contains(&user_b_id));

    // Only the other user's event was handled; the valid event after the mismatch was skipped.
    let handled_uris = handler.get_handled_uris();
    assert_eq!(handled_uris.len(), 1);
    assert!(handled_uris.iter().all(|uri| !uri.contains(&user_a_id)));
    assert!(handled_uris.iter().any(|uri| uri.contains(&user_b_id)));

    // The mismatched user's cursor must not be persisted: the bad event is the first in the
    // batch, so `latest_cursor` is never set and no write to the USER_HS_CURSOR set should occur.
    let cursor_a =
        UserHsCursor::check_sorted_set_member(None, &user_hs_cursor_key(&user_a_id), &[&hs_id])
            .await?;
    assert!(
        cursor_a.is_none(),
        "user_a cursor must not be advanced past the mismatched event, got {cursor_a:?}",
    );

    Ok(())
}

/// Verifies an empty hosted-user set exits successfully without fetching events.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_returns_ok_without_users() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let source = Arc::new(MockHomeserverClient::default());
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    processor.run().await?;

    assert!(source.calls().await.is_empty());
    assert_eq!(handler.get_handle_count(), 0);

    Ok(())
}

/// Verifies invalid resolved user IDs are skipped while valid users still run.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_skips_invalid_resolved_user_id() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let valid_user_id = create_user_on_homeserver(&homeserver).await?;
    let invalid_user_id = "not-a-pubky-user";
    create_invalid_user_on_homeserver(&homeserver, invalid_user_id).await?;

    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![(
        valid_user_id.clone(),
        vec![stream_event(
            1,
            &valid_user_id,
            "/pub/pubky.app/profile.json",
        )?],
    )]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    processor.run().await?;

    assert_eq!(source.calls().await, vec![valid_user_id]);
    assert_eq!(handler.get_handle_count(), 1);

    Ok(())
}

/// Verifies Redis cursor read failures abort before fetching user events.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_propagates_cursor_read_errors() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let cursor_key = user_hs_cursor_key(&user_id);
    // A JSON document where the cursor sorted set should be
    UserHsCursor
        .put_index_json(&cursor_key, Some("Sorted".into()), None)
        .await?;

    let source = Arc::new(MockHomeserverClient::default());
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler, source.clone());

    let err = processor.run().await.unwrap_err();

    assert_internal_index_operation_failed(err);
    assert!(source.calls().await.is_empty());

    Ok(())
}

/// Verifies stored per-user cursors and configured limits are passed to the source.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_passes_stored_cursor_and_limit_to_source() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let cursor_key = user_hs_cursor_key(&user_id);
    UserHsCursor::put_index_sorted_set(&cursor_key, &[(42.0, hs_id.as_str())], None, None).await?;

    let source = Arc::new(MockHomeserverClient::default());
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor_with_limit(homeserver, handler, source.clone(), 17);

    processor.run().await?;

    assert_eq!(source.call_details().await, vec![(hs_id, user_id, 42, 17)]);

    Ok(())
}

/// Verifies a request for a group asks for the configured limit for each of its users, as
/// one limit over the response, and for no more than a homeserver can be asked for.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_asks_a_group_for_its_limit_times_its_users() -> Result<(), DynError> {
    setup().await?;

    // The largest limit an `/events-stream` request can carry
    const MOST_A_REQUEST_ASKS: u16 = u16::MAX;

    for (limit, group_limit) in [(17, 3 * 17), (MOST_A_REQUEST_ASKS, MOST_A_REQUEST_ASKS)] {
        let (_hs_keypair, homeserver) = create_homeserver().await?;
        let hs_id = homeserver.id.to_string();
        let mut user_ids = Vec::new();
        for _ in 0..3 {
            user_ids.push(create_user_on_homeserver(&homeserver).await?);
        }
        user_ids.sort();
        let source = Arc::new(MockHomeserverClient::default());
        let processor = Arc::new(KeyBasedEventProcessor {
            users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
            ..processor_with_options(
                homeserver,
                create_mock_handler(Ok(()), None),
                source.clone(),
                limit,
                watch::channel(false).1,
                Arc::new(UserNotFoundBackoff::default()),
                HsBlacklist::default(),
            )
        });

        processor.run().await?;

        let asked: Vec<_> = user_ids
            .into_iter()
            .map(|user_id| (hs_id.clone(), user_id, 0, group_limit))
            .collect();
        assert_eq!(source.call_details().await, asked);
    }

    Ok(())
}

/// Pins what a run does today when one user of a group has more unread events than the
/// group's request asks for, all older than the other user's: the homeserver cuts the
/// response at the limit, lowest cursor first, so it holds the busy user's events only. The
/// other user's cursor does not move in that run, and their event is read by a later run,
/// once the busy user's backlog is gone. This is what happens today, not a goal.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_reads_a_user_only_after_the_backlog_that_fills_their_groups_response(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let busy_user_id = create_user_on_homeserver(&homeserver).await?;
    let other_user_id = create_user_on_homeserver(&homeserver).await?;
    // Two events for each of the group's two users: a request asks for four. The busy user
    // has six unread, and the other user's one event is newer than all of them.
    let limit = 2;
    let backlog = (1..=6)
        .map(|cursor| post_event(cursor, &busy_user_id, &format!("{cursor:013}")))
        .collect::<Result<Vec<_>, _>>()?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (busy_user_id.clone(), backlog),
        (
            other_user_id.clone(),
            vec![post_event(7, &other_user_id, "0000000000007")?],
        ),
    ]));
    let handler = create_mock_handler(Ok(()), None);
    let read_the_group = || {
        Arc::new(KeyBasedEventProcessor {
            users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
            ..processor_with_options(
                Homeserver::new(homeserver.id.clone()),
                handler.clone(),
                source.clone(),
                limit,
                watch::channel(false).1,
                Arc::new(UserNotFoundBackoff::default()),
                HsBlacklist::default(),
            )
        })
        .run()
    };

    read_the_group().await?;

    assert_eq!(user_cursor(&busy_user_id, &hs_id).await?, Some(4));
    assert_eq!(user_cursor(&other_user_id, &hs_id).await?, None);
    assert_eq!(handler.get_handle_count(), 4);

    read_the_group().await?;

    assert_eq!(user_cursor(&busy_user_id, &hs_id).await?, Some(6));
    assert_eq!(user_cursor(&other_user_id, &hs_id).await?, Some(7));
    assert_eq!(handler.get_handle_count(), 7);

    Ok(())
}

/// Verifies successful event processing persists the latest stream cursor.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_persists_latest_cursor_after_success() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_events(vec![vec![
        stream_event(1, &user_id, "/pub/pubky.app/profile.json")?,
        stream_event(4, &user_id, "/pub/pubky.app/profile.json")?,
    ]]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source);

    processor.run().await?;

    assert_eq!(handler.get_handle_count(), 2);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, Some(4));

    Ok(())
}

/// Verifies an out-of-order stream cursor rejects the whole batch before handling.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_rejects_out_of_order_batch() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_events(vec![vec![
        stream_event(4, &user_id, "/pub/pubky.app/profile.json")?,
        stream_event(1, &user_id, "/pub/pubky.app/profile.json")?,
    ]]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source);

    let err = processor
        .run()
        .await
        .expect_err("out-of-order cursor must abort the homeserver run");

    assert_internal_event_cursor_out_of_order(err);

    assert_eq!(handler.get_handle_count(), 0);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, None);

    Ok(())
}

/// Verifies an out-of-order cursor backs off the whole external homeserver, so
/// the next runner pass skips it instead of fetching the malformed stream again.
#[tokio_shared_rt::test(shared)]
async fn key_based_runner_backs_off_homeserver_after_out_of_order_cursor() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![(
        user_id.clone(),
        vec![
            stream_event(4, &user_id, "/pub/pubky.app/profile.json")?,
            stream_event(1, &user_id, "/pub/pubky.app/profile.json")?,
        ],
    )]));
    let runner = runner(source.clone());

    runner.run().await?;
    assert!(runner.backoff.should_skip(&hs_id));

    runner.run().await?;
    let target_fetches = source
        .calls()
        .await
        .into_iter()
        .filter(|called_user| called_user == &user_id)
        .count();
    assert_eq!(
        target_fetches, 1,
        "backed-off homeserver must not be fetched again"
    );

    Ok(())
}

/// Verifies a homeserver cannot rewind a stored per-user cursor.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_does_not_rewind_stored_cursor() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let cursor_key = user_hs_cursor_key(&user_id);
    UserHsCursor::put_index_sorted_set(&cursor_key, &[(42.0, hs_id.as_str())], None, None).await?;

    // A malformed or malicious homeserver could return an old event after being
    // asked for cursor 42. The persisted cursor must remain at 42.
    let source = Arc::new(
        MockHomeserverClient::default().with_events(vec![vec![stream_event(
            9,
            &user_id,
            "/pub/pubky.app/profile.json",
        )?]]),
    );
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source);

    let err = processor
        .run()
        .await
        .expect_err("rewound cursor must abort the homeserver run");
    assert_internal_event_cursor_out_of_order(err);

    // The stale event must be rejected before the handler runs (not merely
    // ignored at cursor-write time), and the persisted cursor stays at 42.
    assert_eq!(handler.get_handle_count(), 0);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, Some(42));

    Ok(())
}

/// Verifies an event whose cursor equals the stored one is rejected. Fetches are
/// cursor-exclusive, so re-returning the boundary cursor is a replay, not progress.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_rejects_cursor_equal_to_stored() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let cursor_key = user_hs_cursor_key(&user_id);
    UserHsCursor::put_index_sorted_set(&cursor_key, &[(42.0, hs_id.as_str())], None, None).await?;

    // Asked to continue from 42, the homeserver re-returns the event at 42.
    let source = Arc::new(
        MockHomeserverClient::default().with_events(vec![vec![stream_event(
            42,
            &user_id,
            "/pub/pubky.app/profile.json",
        )?]]),
    );
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source);

    let err = processor
        .run()
        .await
        .expect_err("replayed boundary cursor must abort the homeserver run");
    assert_internal_event_cursor_out_of_order(err);

    // The boundary event must be rejected before the handler runs, and the
    // persisted cursor stays at 42.
    assert_eq!(handler.get_handle_count(), 0);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, Some(42));

    Ok(())
}

/// Verifies cursor persistence stops at the last safe event before a mismatch.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_persists_last_safe_cursor_before_mismatch() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let mismatched_user_id = random_pubky_id().to_string();
    let source = Arc::new(MockHomeserverClient::default().with_events(vec![vec![
        stream_event(5, &user_id, "/pub/pubky.app/profile.json")?,
        stream_event(6, &mismatched_user_id, "/pub/pubky.app/profile.json")?,
    ]]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source);

    processor.run().await?;

    assert_eq!(handler.get_handle_count(), 1);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, Some(5));

    Ok(())
}

/// Handler that counts the events it handled.
struct CountingHandler {
    handled: AtomicUsize,
}

#[async_trait::async_trait]
impl EventHandler for CountingHandler {
    async fn handle(
        &self,
        _event: &Event,
        _homeserver_id: &PubkyId,
    ) -> Result<(), EventProcessorError> {
        self.handled.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Verifies a run stops once its budget is spent, so one homeserver cannot hold up the
/// external loop: it still makes progress, stops after the event in progress, keeps the
/// cursor of the last event it handled, and starts no other user.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_stops_at_its_budget() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let batch = |user_id: &str| -> Result<Vec<HsStreamEvent>, DynError> {
        (1..=10)
            .map(|cursor| stream_event(cursor, user_id, "/pub/pubky.app/profile.json"))
            .collect()
    };
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (user_a_id.clone(), batch(&user_a_id)?),
        (user_b_id.clone(), batch(&user_b_id)?),
    ]));
    let handler = Arc::new(CountingHandler {
        handled: AtomicUsize::new(0),
    });
    let processor = Arc::new(processor_with_budget(
        homeserver,
        handler.clone(),
        source.clone(),
        Duration::ZERO,
    ));

    let err = processor.run().await.unwrap_err();

    assert!(matches!(err, RunError::BudgetSpent), "got {err:?}");

    let calls = source.calls().await;
    assert_eq!(
        calls,
        [user_a_id.clone().min(user_b_id.clone())],
        "the run starts from the first user in key order, and no other may start once the budget is spent"
    );
    assert_eq!(handler.handled.load(Ordering::SeqCst), 1);
    assert_eq!(
        user_cursor(&calls[0], &hs_id).await?,
        Some(1),
        "the cursor of the last handled event must be kept"
    );

    Ok(())
}

/// Verifies a run whose budget cuts its last user's batch short reports the spent budget
/// too, so a single-user homeserver whose batches never fit is backed off like any other.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_reports_a_budget_spent_on_its_last_user() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let events = (1..=10)
        .map(|cursor| stream_event(cursor, &user_id, "/pub/pubky.app/profile.json"))
        .collect::<Result<Vec<_>, _>>()?;
    let source =
        Arc::new(MockHomeserverClient::default().with_user_events(vec![(user_id.clone(), events)]));
    let processor = Arc::new(processor_with_budget(
        homeserver,
        create_mock_handler(Ok(()), None),
        source,
        Duration::ZERO,
    ));

    let err = processor.run().await.unwrap_err();

    assert!(matches!(err, RunError::BudgetSpent), "got {err:?}");
    assert_eq!(user_cursor(&user_id, &hs_id).await?, Some(1));

    Ok(())
}

/// Verifies runs that stop at their budget take turns over the users: each run starts from
/// the user the last one stopped at, so a homeserver whose full pass never fits the budget
/// still has every user reached.
#[tokio_shared_rt::test(shared)]
async fn key_based_runs_resume_where_the_last_run_stopped() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (
            user_a_id.clone(),
            vec![stream_event(1, &user_a_id, "/pub/pubky.app/profile.json")?],
        ),
        (
            user_b_id.clone(),
            vec![stream_event(1, &user_b_id, "/pub/pubky.app/profile.json")?],
        ),
    ]));
    let user_resume_points = Arc::new(UserResumePoints::default());

    for _ in 0..2 {
        let processor = Arc::new(KeyBasedEventProcessor {
            user_resume_points: user_resume_points.clone(),
            ..processor_with_budget(
                Homeserver::new(homeserver.id.clone()),
                create_mock_handler(Ok(()), None),
                source.clone(),
                Duration::ZERO,
            )
        });
        let err = processor.run().await.unwrap_err();
        assert!(matches!(err, RunError::BudgetSpent), "got {err:?}");
    }

    let mut calls = source.calls().await;
    calls.sort();
    let mut expected = vec![user_a_id, user_b_id];
    expected.sort();
    assert_eq!(
        calls, expected,
        "each run must fetch the user the last one left"
    );

    Ok(())
}

/// Verifies a run that spends its budget backs its homeserver off, so a homeserver whose
/// full pass never fits the budget does not take the budget out of every external tick.
#[tokio_shared_rt::test(shared)]
async fn key_based_runner_backs_off_homeserver_after_spent_budget() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(
        MockHomeserverClient::default()
            .with_user_events(vec![(user_a_id, vec![]), (user_b_id, vec![])]),
    );
    let mut runner = runner(source);
    runner.budget = Duration::ZERO;

    let stats = runner.run().await?.0;

    let run = stats
        .stats
        .iter()
        .find(|run| run.hs_id == hs_id)
        .expect("the homeserver was run");
    assert_eq!(run.status, ProcessorRunStatus::BudgetSpent);
    assert!(runner.backoff.should_skip(&hs_id));

    Ok(())
}

/// Verifies the primary read per key is not backed off by a run that spends its budget, and
/// that its next tick starts with the users that run left.
#[tokio_shared_rt::test(shared)]
async fn primary_key_based_runner_goes_on_with_the_users_left_after_a_spent_budget(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, primary) = create_homeserver().await?;
    let hs_id = primary.id.to_string();
    let mut user_ids = Vec::new();
    for _ in 0..3 {
        user_ids.push(create_user_on_homeserver(&primary).await?);
    }
    user_ids.sort();
    let source = Arc::new(MockHomeserverClient::default());
    let config = WatcherConfig {
        homeserver: primary.id,
        primary_indexing: PrimaryIndexing::Key,
        // One user per request and one user at a time, so the requests name the users in
        // the order the runs took them
        key_based_users_per_request: 1,
        primary_fetch_concurrency: 1,
        primary_handle_concurrency: 1,
        ..WatcherConfig::default()
    };
    let mut runner = PrimaryKeyBasedRunner::new(
        &config,
        source.clone(),
        create_mock_handler(Ok(()), None),
        Arc::new(RetryScheduler::new(
            new_in_memory_store(),
            InitialBackoff {
                missing_dep_ms: 60_000,
                transient_ms: 10_000,
            },
        )),
        WritePermits::from_config(&config),
        watch::channel(false).1,
    );

    // The budget is spent once the first user is read
    runner.key_based.budget = Duration::ZERO;
    let spent_tick = runner.run().await?.0;

    assert_eq!(spent_tick.stats[0].status, ProcessorRunStatus::BudgetSpent);
    assert_eq!(source.calls().await, user_ids[..1]);
    assert!(
        !runner.backoff.should_skip(&hs_id),
        "a spent budget must not back the primary off"
    );

    runner.key_based.budget = KEY_BASED_RUN_BUDGET;
    let next_tick = runner.run().await?.0;

    assert_eq!(next_tick.stats[0].status, ProcessorRunStatus::Ok);
    assert_eq!(
        source.calls().await[1..],
        [&user_ids[1], &user_ids[2], &user_ids[0]].map(String::clone),
        "the next tick must start with the users the spent run left"
    );

    Ok(())
}

/// Verifies homeserver transport failures abort before fetching subsequent users.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_aborts_on_homeserver_transport_failure() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    create_user_on_homeserver(&homeserver).await?;
    create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(
        MockHomeserverClient::default()
            .with_results(vec![Err(homeserver_event_stream_transport_error())]),
    );
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    let err = processor.run().await.unwrap_err();

    assert_internal_homeserver_transport_failed(err);
    assert_eq!(source.calls().await.len(), 1);
    assert_eq!(handler.get_handle_count(), 0);

    Ok(())
}

/// Verifies a 5xx from the homeserver's event stream aborts the run before
/// fetching the next user, so the runner backs the homeserver off as a whole.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_aborts_on_event_stream_5xx() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    create_user_on_homeserver(&homeserver).await?;
    create_user_on_homeserver(&homeserver).await?;
    let source =
        Arc::new(MockHomeserverClient::default().with_results(vec![Err(event_stream_5xx())]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    let err = processor.run().await.unwrap_err();

    assert_internal_event_stream_server_error(err);
    assert_eq!(source.calls().await.len(), 1);
    assert_eq!(handler.get_handle_count(), 0);

    Ok(())
}

/// Verifies a 5xx met while handling an event (a file fetch, which a user can
/// point at any homeserver) stays per-event: it must not abort the run, or one
/// file on a host that always answers 500 would stall the whole homeserver.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_continues_after_5xx_from_event_handler() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (
            user_a_id.clone(),
            vec![stream_event(1, &user_a_id, "/pub/pubky.app/profile.json")?],
        ),
        (
            user_b_id.clone(),
            vec![stream_event(1, &user_b_id, "/pub/pubky.app/profile.json")?],
        ),
    ]));
    let handler = create_mock_handler(Err(server_error_5xx()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    processor.run().await?;

    let calls = source.calls().await;
    assert_eq!(calls.len(), 2);
    assert!(calls.contains(&user_a_id));
    assert!(calls.contains(&user_b_id));
    assert_eq!(handler.get_handle_count(), 2);

    Ok(())
}

/// Verifies a Neo4j deadlock met while handling an event stays per-event: the event is queued
/// with the transient backoff and the run goes on to the user's next event.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_queues_a_deadlocked_event_and_continues() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_events(vec![vec![
        stream_event(1, &user_id, "/pub/pubky.app/posts/0034FJVRPG4V0")?,
        stream_event(2, &user_id, "/pub/pubky.app/profile.json")?,
    ]]));
    let deadlock = graph_pull_failure("Neo.TransientError.Transaction.DeadlockDetected");
    let handler = create_mock_handler(Err(deadlock.into()), Some("/posts/"));
    let store = new_in_memory_store();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let processor = Arc::new(KeyBasedEventProcessor {
        retry_scheduler: Arc::new(RetryScheduler::new(
            store.clone(),
            InitialBackoff {
                missing_dep_ms: 60_000,
                transient_ms: 10_000,
            },
        )),
        ..processor_with_options(
            homeserver,
            handler.clone(),
            source,
            100,
            shutdown_rx,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    });

    let started_at = Utc::now().timestamp_millis();
    processor.run().await?;

    let handled = handler.get_handled_uris();
    let [deadlocked, next] = handled.as_slice() else {
        panic!("expected both events to reach the handler, got {handled:?}");
    };
    let queued = store
        .get(&IndexKey::for_uri(deadlocked))
        .await?
        .expect("the deadlocked event is queued for retry");
    let retry_in = queued.next_retry_at - started_at;
    assert!(
        (10_000..60_000).contains(&retry_in),
        "expected the transient backoff, got {retry_in} ms"
    );
    assert!(store.get(&IndexKey::for_uri(next)).await?.is_none());

    Ok(())
}

/// Verifies an event-stream 5xx backs off the whole external homeserver, so the
/// next runner pass skips it instead of asking again once per hosted user.
#[tokio_shared_rt::test(shared)]
async fn key_based_runner_backs_off_homeserver_after_event_stream_5xx() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(
        MockHomeserverClient::default()
            .with_user_results(vec![(user_id.clone(), Err(event_stream_5xx()))]),
    );
    let runner = runner(source.clone());

    runner.run().await?;
    assert!(runner.backoff.should_skip(&hs_id));

    runner.run().await?;
    let target_fetches = source
        .calls()
        .await
        .into_iter()
        .filter(|called_user| called_user == &user_id)
        .count();
    assert_eq!(
        target_fetches, 1,
        "backed-off homeserver must not be fetched again"
    );

    Ok(())
}

/// Verifies a client error that merely reads like a connection problem stays per-user:
/// only /events-stream transport failures abort the homeserver run.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_continues_after_retryable_client_error() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (
            user_a_id.clone(),
            vec![stream_event(1, &user_a_id, "/pub/pubky.app/profile.json")?],
        ),
        (
            user_b_id.clone(),
            vec![stream_event(1, &user_b_id, "/pub/pubky.app/profile.json")?],
        ),
    ]));
    let handler = create_mock_handler(Err(retryable_client_error()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    processor.run().await?;

    let calls = source.calls().await;
    assert_eq!(calls.len(), 2);
    assert!(calls.contains(&user_a_id));
    assert!(calls.contains(&user_b_id));
    assert_eq!(handler.get_handle_count(), 2);

    Ok(())
}

/// Verifies a run that reads one user per request goes on after a request the homeserver
/// rejects: the user that request asked for is skipped, and the next user's request is made
/// and its event handled.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_continues_after_rejected_stream_request() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_results(vec![
        (
            user_a_id.clone(),
            Err(HsErrorKind::Rejected(400, "bad request".into())),
        ),
        (
            user_b_id.clone(),
            Ok(vec![stream_event(
                9,
                &user_b_id,
                "/pub/pubky.app/profile.json",
            )?]),
        ),
    ]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    processor.run().await?;

    let calls = source.calls().await;
    assert_eq!(calls.len(), 2);
    assert!(calls.contains(&user_a_id));
    assert!(calls.contains(&user_b_id));
    assert_eq!(handler.get_handle_count(), 1);

    Ok(())
}

/// Pins what a rejected request does to a group today: the rejection is the whole group's,
/// so the run handles no event of the group's other user and moves no cursor, and still
/// ends well. The next run asks for the same group again, and reads the other user once the
/// homeserver answers.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_leaves_a_group_unread_after_a_rejected_stream_request(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let rejected_user_id = create_user_on_homeserver(&homeserver).await?;
    let other_user_id = create_user_on_homeserver(&homeserver).await?;
    // The request that asks for the first user is rejected once
    let source = Arc::new(MockHomeserverClient::default().with_user_results(vec![
        (
            rejected_user_id.clone(),
            Err(HsErrorKind::Rejected(400, "bad request".into())),
        ),
        (
            other_user_id.clone(),
            Ok(vec![post_event(9, &other_user_id, "0000000000009")?]),
        ),
    ]));
    let handler = create_mock_handler(Ok(()), None);
    let read_the_group = || {
        processor_reading_groups(
            Homeserver::new(homeserver.id.clone()),
            handler.clone(),
            source.clone(),
            Arc::new(UserNotFoundBackoff::default()),
        )
        .run()
    };

    read_the_group().await?;

    assert_eq!(source.calls().await.len(), 2, "one request for both users");
    assert_eq!(handler.get_handle_count(), 0);
    assert_eq!(user_cursor(&other_user_id, &hs_id).await?, None);

    read_the_group().await?;

    assert_eq!(source.calls().await.len(), 4, "the group is asked again");
    assert_eq!(
        handled_posts_of(&handler.get_handled_uris(), &other_user_id),
        ["0000000000009"]
    );
    assert_eq!(user_cursor(&other_user_id, &hs_id).await?, Some(9));

    Ok(())
}

/// Verifies a successful fetch resets the accumulated 404 backoff, so a later 404
/// starts the skip budget over at one run rather than continuing to grow.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_resets_404_backoff_after_success() -> Result<(), DynError> {
    setup().await?;

    let (hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = PubkyId::try_from(hs_keypair.public_key().to_z32().as_str())?;
    let user_id = create_user_on_homeserver(&homeserver).await?;

    // Fetch results in fetch order. Skipped runs do not consume an entry, so this
    // sequence only lists runs where a fetch actually happens.
    let source = Arc::new(MockHomeserverClient::default().with_results(vec![
        Err(user_not_found_error()), // run 1
        Err(user_not_found_error()), // run 3
        Ok(vec![stream_event(
            7,
            &user_id,
            "/pub/pubky.app/profile.json",
        )?]), // run 6
        Err(user_not_found_error()), // run 7
        Err(user_not_found_error()), // run 9
    ]));
    let handler = create_mock_handler(Ok(()), None);
    // Shared across runs so backoff state persists, like the runner-owned backoff.
    let backoff = Arc::new(UserNotFoundBackoff::default());
    let build = || {
        processor_with_backoff(
            Homeserver::new(hs_id.clone()),
            handler.clone(),
            source.clone(),
            backoff.clone(),
        )
    };

    // Run 1: 404 -> budget 1.
    build().run().await?;
    assert_eq!(source.calls().await.len(), 1);

    // Run 2: skipped (budget 1 -> 0).
    build().run().await?;
    assert_eq!(source.calls().await.len(), 1);

    // Run 3: 404 -> budget grows to 2.
    build().run().await?;
    assert_eq!(source.calls().await.len(), 2);

    // Runs 4 and 5: skipped twice (budget 2 -> 0).
    build().run().await?;
    build().run().await?;
    assert_eq!(source.calls().await.len(), 2);

    // Run 6: fetch succeeds, clearing the backoff (and the consecutive-404 count).
    build().run().await?;
    assert_eq!(source.calls().await.len(), 3);
    assert_eq!(handler.get_handle_count(), 1);

    // Run 7: a fresh 404. Because success reset the count, the budget is 1, not 3.
    build().run().await?;
    assert_eq!(source.calls().await.len(), 4);

    // Run 8: skipped exactly once (budget 1 -> 0), proving the count restarted.
    build().run().await?;
    assert_eq!(source.calls().await.len(), 4);

    // Run 9: re-fetched after a single skip.
    build().run().await?;
    assert_eq!(source.calls().await.len(), 5);

    Ok(())
}

/// Verifies a 429 that outlasted the client's retries aborts the homeserver run instead
/// of moving to later users.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_aborts_homeserver_after_exhausted_429_retries() -> Result<(), DynError>
{
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    create_user_on_homeserver(&homeserver).await?;
    create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(
        MockHomeserverClient::default().with_results(vec![Err(too_many_requests_error())]),
    );
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor(homeserver, handler.clone(), source.clone());

    let err = processor.run().await.unwrap_err();

    assert_internal_hs_rate_limit_exhausted(err);
    assert_eq!(source.calls().await.len(), 1);
    assert_eq!(handler.get_handle_count(), 0);

    Ok(())
}

/// Verifies not-retry-now handler failures abort without advancing the cursor.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_aborts_and_keeps_cursor_on_not_retry_now_handler_error(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(
        MockHomeserverClient::default().with_events(vec![vec![stream_event(
            9,
            &user_id,
            "/pub/pubky.app/profile.json",
        )?]]),
    );
    let handler = create_mock_handler(
        Err(EventProcessorError::IndexOperationFailed(
            true,
            "redis unavailable".into(),
        )),
        None,
    );
    let processor = processor(homeserver, handler.clone(), source);

    let err = processor.run().await.unwrap_err();

    assert_internal_not_retry_now_index_operation_failed(err);
    assert_eq!(handler.get_handle_count(), 1);
    assert_eq!(user_cursor(&user_id, &hs_id).await?, None);

    Ok(())
}

/// Verifies an already-signaled shutdown exits before fetching any user events.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_does_not_fetch_when_shutdown_is_already_set() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default());
    let handler = create_mock_handler(Ok(()), None);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    shutdown_tx
        .send(true)
        .expect("shutdown receiver should exist");
    let processor =
        processor_with_shutdown(homeserver, handler.clone(), source.clone(), shutdown_rx);

    processor.run().await?;

    assert!(source.calls().await.is_empty());
    assert_eq!(handler.get_handle_count(), 0);

    Ok(())
}

/// Verifies shutdown during one user stops that stream and prevents later users.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_stops_current_and_next_users_after_shutdown() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(vec![
        (
            user_a_id.clone(),
            vec![
                stream_event(1, &user_a_id, "/pub/pubky.app/profile.json")?,
                stream_event(2, &user_a_id, "/pub/pubky.app/profile.json")?,
            ],
        ),
        (
            user_b_id.clone(),
            vec![
                stream_event(1, &user_b_id, "/pub/pubky.app/profile.json")?,
                stream_event(2, &user_b_id, "/pub/pubky.app/profile.json")?,
            ],
        ),
    ]));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handler = Arc::new(ShutdownOnFirstHandle::new(shutdown_tx));
    let processor =
        processor_with_shutdown(homeserver, handler.clone(), source.clone(), shutdown_rx);

    processor.run().await?;

    let calls = source.calls().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(handler.handle_count(), 1);
    assert_eq!(user_cursor(&calls[0], &hs_id).await?, Some(1));

    Ok(())
}

/// Verifies the processor refuses to run for a blacklisted HS, aborting before
/// resolving or fetching any user events.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_aborts_blacklisted_homeserver() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    // A user exists on the HS, but it must never be fetched.
    create_user_on_homeserver(&homeserver).await?;

    let source = Arc::new(MockHomeserverClient::default());
    let handler = create_mock_handler(Ok(()), None);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let blacklist = HsBlacklist::new([homeserver.id.clone()]);
    let processor = Arc::new(processor_with_options(
        homeserver,
        handler.clone(),
        source.clone(),
        100,
        shutdown_rx,
        Arc::new(UserNotFoundBackoff::default()),
        blacklist,
    ));

    let err = processor.run().await.unwrap_err();

    assert_internal_homeserver_blacklisted(err);
    assert!(source.calls().await.is_empty());
    assert_eq!(handler.get_handle_count(), 0);

    Ok(())
}

/// What happens to a user's mapping while a read is fetching their events.
enum MappingChange {
    /// Their record names another homeserver or none, so the resolver marks the mapping stale.
    MarkedStale,
    /// They are bound to another homeserver.
    BoundElsewhere,
}

/// A homeserver whose answer to the first fetch of a user's events arrives after the
/// user's mapping has changed: a read lists its users when it starts and reaches each one
/// later, so the mapping it listed is not the one that holds when the events arrive.
struct MappingChangesDuringFetch {
    inner: MockHomeserverClient,
    change: MappingChange,
}

#[async_trait::async_trait]
impl PkdnsHomeserverResolver for MappingChangesDuringFetch {
    async fn resolve_record(&self, user_pk: &PublicKey) -> PubkyClientResult<PkdnsRecord> {
        self.inner.resolve_record(user_pk).await
    }
}

#[async_trait::async_trait]
impl HomeserverClient for MappingChangesDuringFetch {
    async fn poll_events(
        &self,
        hs: &PubkyId,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<String>, HsError> {
        self.inner.poll_events(hs, cursor, limit).await
    }

    async fn user_events(
        &self,
        hs: &PubkyId,
        user: &PublicKey,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        let user_id = user.z32();
        match self.change {
            MappingChange::MarkedStale => set_user_homeserver_stale(&user_id, true, None).await,
            MappingChange::BoundElsewhere => {
                set_user_homeserver(&user_id, &random_pubky_id()).await
            }
        }
        .expect("the mapping changes");
        self.inner.user_events(hs, user, cursor, limit).await
    }

    async fn user_group_events(
        &self,
        hs: &PubkyId,
        users: &[(PublicKey, u64)],
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        let mut events = Vec::new();
        for (user, cursor) in users {
            events.extend(self.user_events(hs, user, *cursor, limit).await?);
        }
        Ok(events)
    }

    async fn get_resource(
        &self,
        hs: &PubkyId,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_resource(hs, resource).await
    }

    async fn get_blob(
        &self,
        hs: Option<&PubkyId>,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_blob(hs, resource).await
    }
}

/// Runs one read of a homeserver during which its user's mapping changes while their
/// events are fetched. Returns how many events were handled and the user's cursor after.
async fn read_while_the_mapping_changes(
    change: MappingChange,
) -> Result<(usize, Option<isize>), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_id = create_user_on_homeserver(&homeserver).await?;
    let cursor_key = user_hs_cursor_key(&user_id);
    UserHsCursor::put_index_sorted_set(&cursor_key, &[(10.0, hs_id.as_str())], None, None).await?;

    let inner = MockHomeserverClient::default().with_events(vec![vec![
        stream_event(11, &user_id, "/pub/pubky.app/posts/0000000000001")?,
        stream_event(12, &user_id, "/pub/pubky.app/profile.json")?,
    ]]);
    let handler = create_mock_handler(Ok(()), None);
    let processor = Arc::new(KeyBasedEventProcessor {
        client: Arc::new(MappingChangesDuringFetch { inner, change }),
        ..processor_with_options(
            homeserver,
            handler.clone(),
            Arc::new(MockHomeserverClient::default()),
            100,
            watch::channel(false).1,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    });

    processor.run().await?;

    Ok((
        handler.get_handle_count(),
        user_cursor(&user_id, &hs_id).await?,
    ))
}

/// A user whose mapping went stale while their events were fetched is indexed nowhere
/// until a record names the stored homeserver again, so the fetched events are left
/// unread: none is handled and the cursor stays, for the read after the mapping recovers.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_leaves_events_of_a_user_marked_stale_during_the_fetch(
) -> Result<(), DynError> {
    let (handled, cursor) = read_while_the_mapping_changes(MappingChange::MarkedStale).await?;

    assert_eq!((handled, cursor), (0, Some(10)));

    Ok(())
}

/// A user bound to another homeserver while their events were fetched is read there:
/// what this homeserver still holds for them, a wipe after a move included, is not
/// theirs to index any more.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_leaves_events_of_a_user_bound_elsewhere_during_the_fetch(
) -> Result<(), DynError> {
    let (handled, cursor) = read_while_the_mapping_changes(MappingChange::BoundElsewhere).await?;

    assert_eq!((handled, cursor), (0, Some(10)));

    Ok(())
}

/// A post event of `user_id`, at `cursor` on the homeserver's stream.
fn post_event(cursor: u64, user_id: &str, post_id: &str) -> Result<HsStreamEvent, DynError> {
    stream_event(cursor, user_id, &format!("/pub/pubky.app/posts/{post_id}"))
}

/// The post IDs among `handled_uris` that are `user_id`'s, in the order they were handled.
fn handled_posts_of(handled_uris: &[String], user_id: &str) -> Vec<String> {
    let prefix = format!("pubky://{user_id}/pub/pubky.app/posts/");
    handled_uris
        .iter()
        .filter_map(|uri| uri.strip_prefix(&prefix))
        .map(str::to_string)
        .collect()
}

/// Verifies a response that mixes the events of a group's users is split by owner: every
/// user's events are handled in the order the homeserver sent them, and every cursor ends
/// on its own user's last event.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_splits_a_group_response_by_owner_in_each_users_order(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(MockHomeserverClient::default().with_group_events(vec![vec![
        post_event(1, &user_a_id, "0000000000001")?,
        post_event(2, &user_b_id, "0000000000002")?,
        post_event(3, &user_b_id, "0000000000003")?,
        post_event(4, &user_a_id, "0000000000004")?,
        post_event(5, &user_b_id, "0000000000005")?,
    ]]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor_reading_groups(
        homeserver,
        handler.clone(),
        source,
        Arc::new(UserNotFoundBackoff::default()),
    );

    processor.run().await?;

    let handled_uris = handler.get_handled_uris();
    assert_eq!(
        handled_posts_of(&handled_uris, &user_a_id),
        ["0000000000001", "0000000000004"]
    );
    assert_eq!(
        handled_posts_of(&handled_uris, &user_b_id),
        ["0000000000002", "0000000000003", "0000000000005"]
    );
    assert_eq!(user_cursor(&user_a_id, &hs_id).await?, Some(4));
    assert_eq!(user_cursor(&user_b_id, &hs_id).await?, Some(5));

    Ok(())
}

/// Verifies a group the homeserver answers 404 for, because it does not know one of its
/// users, still has its other users read, and only the unknown user is backed off.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_reads_the_other_users_of_a_group_with_an_unknown_user(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let unknown_user_id = create_user_on_homeserver(&homeserver).await?;
    let user_c_id = create_user_on_homeserver(&homeserver).await?;
    let source = Arc::new(
        MockHomeserverClient::default()
            .with_unknown_users(vec![unknown_user_id.clone()])
            .with_user_events(vec![
                (
                    user_a_id.clone(),
                    vec![post_event(1, &user_a_id, "0000000000001")?],
                ),
                (
                    user_c_id.clone(),
                    vec![post_event(2, &user_c_id, "0000000000002")?],
                ),
            ]),
    );
    let handler = create_mock_handler(Ok(()), None);
    let backoff = Arc::new(UserNotFoundBackoff::default());
    let processor = processor_reading_groups(homeserver, handler.clone(), source, backoff.clone());

    processor.run().await?;

    let handled_uris = handler.get_handled_uris();
    assert_eq!(
        handled_posts_of(&handled_uris, &user_a_id),
        ["0000000000001"]
    );
    assert_eq!(
        handled_posts_of(&handled_uris, &user_c_id),
        ["0000000000002"]
    );
    assert_eq!(user_cursor(&user_a_id, &hs_id).await?, Some(1));
    assert_eq!(user_cursor(&user_c_id, &hs_id).await?, Some(2));
    assert!(
        backoff
            .consume_skip(&unknown_user_id.parse::<PublicKey>()?)
            .await,
        "the unknown user must be backed off"
    );
    for known_user_id in [&user_a_id, &user_c_id] {
        assert!(
            !backoff
                .consume_skip(&known_user_id.parse::<PublicKey>()?)
                .await,
            "a user the homeserver knows must not be backed off"
        );
    }

    Ok(())
}

/// Verifies an event whose owner is not in the group fails the whole group: it can be
/// given to none of the group's users, so no event of the response is handled and no
/// cursor moves, and the run goes on.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_fails_a_group_holding_an_event_of_a_foreign_owner(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let user_a_id = create_user_on_homeserver(&homeserver).await?;
    let user_b_id = create_user_on_homeserver(&homeserver).await?;
    let foreign_user_id = random_pubky_id().to_string();
    for user_id in [&user_a_id, &user_b_id] {
        let cursor_key = user_hs_cursor_key(user_id);
        UserHsCursor::put_index_sorted_set(&cursor_key, &[(10.0, hs_id.as_str())], None, None)
            .await?;
    }
    let source = Arc::new(MockHomeserverClient::default().with_group_events(vec![vec![
        post_event(11, &user_a_id, "0000000000001")?,
        post_event(12, &user_b_id, "0000000000002")?,
        post_event(13, &foreign_user_id, "0000000000003")?,
    ]]));
    let handler = create_mock_handler(Ok(()), None);
    let processor = processor_reading_groups(
        homeserver,
        handler.clone(),
        source,
        Arc::new(UserNotFoundBackoff::default()),
    );

    processor.run().await?;

    assert_eq!(handler.get_handle_count(), 0);
    assert_eq!(user_cursor(&user_a_id, &hs_id).await?, Some(10));
    assert_eq!(user_cursor(&user_b_id, &hs_id).await?, Some(10));

    Ok(())
}

/// Handler that takes a moment over each event, so the users handled at once overlap, and
/// records the events in the order it finished them, how many it held at once, and how many
/// of one owner.
#[derive(Default)]
struct OverlappingHandler {
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    /// Events in the handler now, by their owner
    in_flight_of: Mutex<HashMap<String, usize>>,
    max_in_flight_of_one_owner: AtomicUsize,
    handled_uris: Mutex<Vec<String>>,
}

impl OverlappingHandler {
    fn handled_uris(&self) -> Vec<String> {
        self.handled_uris.lock().unwrap().clone()
    }

    fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }

    /// The most events of one owner the handler held at once.
    fn max_in_flight_of_one_owner(&self) -> usize {
        self.max_in_flight_of_one_owner.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl EventHandler for OverlappingHandler {
    async fn handle(
        &self,
        event: &Event,
        _homeserver_id: &PubkyId,
    ) -> Result<(), EventProcessorError> {
        let owner = event.target.user_id().to_string();
        let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(in_flight, Ordering::SeqCst);
        {
            let mut in_flight_of = self.in_flight_of.lock().unwrap();
            let of_owner = in_flight_of.entry(owner.clone()).or_default();
            *of_owner += 1;
            self.max_in_flight_of_one_owner
                .fetch_max(*of_owner, Ordering::SeqCst);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.handled_uris.lock().unwrap().push(event.uri.clone());
        if let Some(of_owner) = self.in_flight_of.lock().unwrap().get_mut(&owner) {
            *of_owner -= 1;
        }
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

/// `count` users on `homeserver`, in key order, each with a batch of `events` post events at
/// cursors `1..=events`, whose post IDs ascend with the cursor.
async fn users_with_posts(
    homeserver: &Homeserver,
    count: usize,
    events: u64,
) -> Result<Vec<(String, Vec<HsStreamEvent>)>, DynError> {
    let mut users = Vec::with_capacity(count);
    for _ in 0..count {
        let user_id = create_user_on_homeserver(homeserver).await?;
        let batch = (1..=events)
            .map(|cursor| post_event(cursor, &user_id, &format!("{cursor:013}")))
            .collect::<Result<Vec<_>, _>>()?;
        users.push((user_id, batch));
    }
    users.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(users)
}

/// Verifies users handled eight at once still have each their events handled one after the
/// other, in cursor order, and each their cursor on their last event.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_handles_each_users_events_in_order_with_users_at_once(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let users = users_with_posts(&homeserver, 12, 4).await?;
    let source = Arc::new(MockHomeserverClient::default().with_user_events(users.clone()));
    let handler = Arc::new(OverlappingHandler::default());
    let processor = Arc::new(KeyBasedEventProcessor {
        users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
        handle_concurrency: 8,
        write_permits: WritePermits::new(8),
        ..processor_with_options(
            homeserver,
            handler.clone(),
            source,
            100,
            watch::channel(false).1,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    });

    processor.run().await?;

    let handled_uris = handler.handled_uris();
    for (user_id, _) in &users {
        assert_eq!(
            handled_posts_of(&handled_uris, user_id),
            [
                "0000000000001",
                "0000000000002",
                "0000000000003",
                "0000000000004"
            ],
        );
        assert_eq!(user_cursor(user_id, &hs_id).await?, Some(4));
    }
    assert!(
        handler.max_in_flight() > 1,
        "the users must have been handled at once, or their order shows nothing"
    );
    assert_eq!(
        handler.max_in_flight_of_one_owner(),
        1,
        "no user may have two events in the handler at once"
    );

    Ok(())
}

/// What stops a run while two of its users are each handling their first event.
#[derive(Clone, Copy, PartialEq)]
enum StopBy {
    Shutdown,
    Budget,
    FatalError,
    Panic,
}

/// Handler that holds the first event it is given until a second user's event is in too,
/// then stops the run from within that second event, so the stop finds two users mid-event.
struct StopsWithTwoUsersMidEvent {
    stop_by: StopBy,
    shutdown_tx: watch::Sender<bool>,
    calls: AtomicUsize,
    first_may_finish: Notify,
    handled_uris: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl EventHandler for StopsWithTwoUsersMidEvent {
    async fn handle(
        &self,
        event: &Event,
        _homeserver_id: &PubkyId,
    ) -> Result<(), EventProcessorError> {
        self.handled_uris.lock().unwrap().push(event.uri.clone());
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => self.first_may_finish.notified().await,
            1 => {
                self.first_may_finish.notify_one();
                match self.stop_by {
                    StopBy::Shutdown => self.shutdown_tx.send_replace(true),
                    // A budget of zero is spent once this event returns
                    StopBy::Budget => false,
                    StopBy::FatalError => {
                        return Err(EventProcessorError::IndexOperationFailed(
                            true,
                            "redis unavailable".into(),
                        ))
                    }
                    StopBy::Panic => panic!("the handler panics on this event"),
                };
            }
            _ => {}
        }
        Ok(())
    }
}

/// Runs a homeserver of four users, three events each, two users at a time, and stops the
/// run by `stop_by` while the first two are each handling their first event.
///
/// Asserts what every stop has in common: the other two users are never started, and each
/// started user ends on the event it was handling. Returns the run's result, and the cursors
/// of the two started users: first the one whose event was held, then the one whose event
/// stopped the run.
async fn stop_with_two_users_mid_event(
    stop_by: StopBy,
) -> Result<(Result<(), RunError>, [Option<isize>; 2]), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let users = users_with_posts(&homeserver, 4, 3).await?;
    let user_ids: Vec<&String> = users.iter().map(|(user_id, _)| user_id).collect();
    let source = Arc::new(MockHomeserverClient::default().with_user_events(users.clone()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handler = Arc::new(StopsWithTwoUsersMidEvent {
        stop_by,
        shutdown_tx,
        calls: AtomicUsize::new(0),
        first_may_finish: Notify::new(),
        handled_uris: Mutex::new(Vec::new()),
    });
    let processor = Arc::new(KeyBasedEventProcessor {
        handle_concurrency: 2,
        write_permits: WritePermits::new(2),
        budget: match stop_by {
            StopBy::Budget => Duration::ZERO,
            _ => KEY_BASED_RUN_BUDGET,
        },
        ..processor_with_options(
            homeserver,
            handler.clone(),
            source.clone(),
            100,
            shutdown_rx,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    });

    // The held event is released from within a second user's event: were two users never
    // mid-event together, the run would never end
    let result = tokio::time::timeout(Duration::from_secs(30), processor.run())
        .await
        .expect("the run must end: its first two users are handled at once");

    assert_eq!(
        source.calls().await,
        [user_ids[0].clone(), user_ids[1].clone()],
        "no user may be started after the stop"
    );
    let handled_uris = handler.handled_uris.lock().unwrap().clone();
    assert_eq!(
        handled_uris.len(),
        2,
        "each started user must end on the event it was handling: {handled_uris:?}"
    );
    let mut started_cursors = [None; 2];
    for (cursor, handled_uri) in started_cursors.iter_mut().zip(&handled_uris) {
        let user_id = user_ids[..2]
            .iter()
            .find(|user_id| handled_uri.contains(user_id.as_str()))
            .expect("only the two started users have events handled");
        assert_eq!(handled_posts_of(&handled_uris, user_id), ["0000000000001"]);
        *cursor = user_cursor(user_id, &hs_id).await?;
    }
    for user_id in &user_ids[2..] {
        assert_eq!(user_cursor(user_id, &hs_id).await?, None);
    }

    Ok((result, started_cursors))
}

/// Verifies a shutdown mid-run starts no other user, lets the two users in flight finish
/// their event, and stores each one's cursor on that event.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_drains_its_users_in_flight_on_shutdown() -> Result<(), DynError> {
    let (result, started_cursors) = stop_with_two_users_mid_event(StopBy::Shutdown).await?;

    assert!(result.is_ok(), "got {result:?}");
    assert_eq!(started_cursors, [Some(1), Some(1)]);

    Ok(())
}

/// Verifies a budget spent mid-run starts no other user, lets the two users in flight
/// finish their event, stores each one's cursor on that event, and is reported.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_drains_its_users_in_flight_at_its_budget() -> Result<(), DynError> {
    let (result, started_cursors) = stop_with_two_users_mid_event(StopBy::Budget).await?;

    assert!(
        matches!(result, Err(RunError::BudgetSpent)),
        "got {result:?}"
    );
    assert_eq!(started_cursors, [Some(1), Some(1)]);

    Ok(())
}

/// Verifies an error that ends the run starts no other user and lets the other user in
/// flight finish its event: that user's cursor is stored, the cursor of the user whose event
/// failed is not, and the run returns the error.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_drains_its_users_in_flight_on_a_fatal_error() -> Result<(), DynError> {
    let (result, started_cursors) = stop_with_two_users_mid_event(StopBy::FatalError).await?;

    assert_internal_not_retry_now_index_operation_failed(result.unwrap_err());
    assert_eq!(started_cursors, [Some(1), None]);

    Ok(())
}

/// Verifies a panic in one user's handler does not drop the other user in flight: that user
/// finishes its event and its cursor is stored, and only then does the run end as a panic.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_drains_its_users_in_flight_on_a_handler_panic() -> Result<(), DynError>
{
    let (result, started_cursors) = stop_with_two_users_mid_event(StopBy::Panic).await?;

    assert!(matches!(result, Err(RunError::Panicked)), "got {result:?}");
    assert_eq!(started_cursors, [Some(1), None]);

    Ok(())
}

/// Verifies the users a run left unfinished come first in the next run, in the order it
/// left them: the user it never started, then the user it stopped in, and only then the
/// user it finished, although that one is first by key.
#[tokio_shared_rt::test(shared)]
async fn key_based_run_starts_with_the_users_the_last_run_left_unfinished() -> Result<(), DynError>
{
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let mut users = users_with_posts(&homeserver, 3, 2).await?;
    // The first user by key has nothing new, so the run finishes them
    users[0].1.clear();
    let user_ids: Vec<String> = users.iter().map(|(user_id, _)| user_id.clone()).collect();
    let user_resume_points = Arc::new(UserResumePoints::default());
    let run = |handler: Arc<dyn EventHandler>, source, shutdown_rx| {
        Arc::new(KeyBasedEventProcessor {
            user_resume_points: user_resume_points.clone(),
            ..processor_with_options(
                Homeserver::new(homeserver.id.clone()),
                handler,
                source,
                100,
                shutdown_rx,
                Arc::new(UserNotFoundBackoff::default()),
                HsBlacklist::default(),
            )
        })
        .run()
    };

    // Shut down during the second user's first event: the third is never started
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let stopped_source = Arc::new(MockHomeserverClient::default().with_user_events(users));
    run(
        Arc::new(ShutdownOnFirstHandle::new(shutdown_tx)),
        stopped_source.clone(),
        shutdown_rx,
    )
    .await?;
    assert_eq!(stopped_source.calls().await, user_ids[..2]);

    let next_source = Arc::new(MockHomeserverClient::default());
    run(
        create_mock_handler(Ok(()), None),
        next_source.clone(),
        watch::channel(false).1,
    )
    .await?;

    assert_eq!(
        next_source.calls().await,
        [&user_ids[2], &user_ids[1], &user_ids[0]].map(String::clone)
    );

    Ok(())
}

/// Verifies a user whose events spend the budget of every run does not keep the others from
/// being handled: the run after the one that cut them short starts with the user that run
/// never started.
#[tokio_shared_rt::test(shared)]
async fn key_based_run_handles_another_user_after_one_spent_the_last_runs_budget(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let first_run = users_with_posts(&homeserver, 2, 3).await?;
    let waiting_user_id = first_run[1].0.clone();
    // The first run handles one event of its first user, who has the others left
    let mut second_run = first_run.clone();
    second_run[0].1.remove(0);
    let user_resume_points = Arc::new(UserResumePoints::default());

    // One user at a time, and a budget spent by the first event: each run cuts the user it
    // starts with short, and starts no other
    for user_events in [first_run, second_run] {
        let source = Arc::new(MockHomeserverClient::default().with_user_events(user_events));
        let processor = Arc::new(KeyBasedEventProcessor {
            user_resume_points: user_resume_points.clone(),
            ..processor_with_budget(
                Homeserver::new(homeserver.id.clone()),
                create_mock_handler(Ok(()), None),
                source,
                Duration::ZERO,
            )
        });
        let err = processor.run().await.unwrap_err();
        assert!(matches!(err, RunError::BudgetSpent), "got {err:?}");
    }

    assert_eq!(
        user_cursor(&waiting_user_id, &hs_id).await?,
        Some(1),
        "the second run must handle the user the first one never started"
    );

    Ok(())
}

/// Verifies the halving of a group that answers 404 stops at the run's budget: with the
/// budget spent by the first request, no part of the group is asked again, and the run
/// ends as a spent budget.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_stops_halving_a_404_group_at_its_budget() -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let mut user_ids = Vec::new();
    for _ in 0..4 {
        user_ids.push(create_user_on_homeserver(&homeserver).await?);
    }
    // The homeserver knows none of them, so every part of the group answers 404
    let source = Arc::new(MockHomeserverClient::default().with_unknown_users(user_ids.clone()));
    let processor = Arc::new(KeyBasedEventProcessor {
        users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
        ..processor_with_budget(
            homeserver,
            create_mock_handler(Ok(()), None),
            source.clone(),
            Duration::ZERO,
        )
    });

    let err = processor.run().await.unwrap_err();

    assert!(matches!(err, RunError::BudgetSpent), "got {err:?}");
    assert_eq!(
        source.calls().await.len(),
        user_ids.len(),
        "only the request for the whole group may be made once the budget is spent"
    );

    Ok(())
}

/// Verifies two key-based runs and a retry run going at once never have more events in a
/// handler than the write permits they share, and use all of them.
#[tokio_shared_rt::test(shared)]
async fn key_based_and_retry_processors_share_the_write_permits() -> Result<(), DynError> {
    setup().await?;

    const WRITE_PERMITS: usize = 3;
    let write_permits = WritePermits::new(WRITE_PERMITS);
    let handler = Arc::new(OverlappingHandler::default());

    let mut key_based = Vec::new();
    for _ in 0..2 {
        let (_hs_keypair, homeserver) = create_homeserver().await?;
        let users = users_with_posts(&homeserver, 6, 3).await?;
        let source = Arc::new(MockHomeserverClient::default().with_user_events(users));
        key_based.push(Arc::new(KeyBasedEventProcessor {
            users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
            handle_concurrency: 8,
            write_permits: write_permits.clone(),
            ..processor_with_options(
                homeserver,
                handler.clone(),
                source,
                100,
                watch::channel(false).1,
                Arc::new(UserNotFoundBackoff::default()),
                HsBlacklist::default(),
            )
        }));
    }

    let retry_store = new_in_memory_store();
    for nonce in 0..6 {
        let user_id = random_pubky_id();
        retry_store
            .put(&RetryEvent {
                retry_count: 0,
                event_type: EventType::Del,
                event_uri: format!("pubky://{user_id}/pub/pubky.app/posts/0000000000001"),
                next_retry_at: Utc::now().timestamp_millis() - 1_000,
                origin_homeserver_id: random_pubky_id().to_string(),
                nonce,
            })
            .await?;
    }
    let retry = Arc::new(RetryProcessor {
        event_handler: handler.clone(),
        shutdown_rx: watch::channel(false).1,
        config: EventRetryConfig::default(),
        store: retry_store,
        write_permits,
    });

    let (first, second, retried) = tokio::join!(
        key_based[0].clone().run(),
        key_based[1].clone().run(),
        retry.run()
    );
    first?;
    second?;
    retried?;

    assert_eq!(handler.handled_uris().len(), 2 * 6 * 3 + 6);
    assert_eq!(handler.max_in_flight(), WRITE_PERMITS);

    Ok(())
}

/// A client that gives up on a request as an HTTP client with a total timeout does: the
/// answer comes at once, but if the request is next polled after `patience`, it fails as a
/// transport failure.
struct GivesUpWhenPolledLate {
    inner: MockHomeserverClient,
    patience: Duration,
}

#[async_trait::async_trait]
impl PkdnsHomeserverResolver for GivesUpWhenPolledLate {
    async fn resolve_record(&self, user_pk: &PublicKey) -> PubkyClientResult<PkdnsRecord> {
        self.inner.resolve_record(user_pk).await
    }
}

#[async_trait::async_trait]
impl HomeserverClient for GivesUpWhenPolledLate {
    async fn poll_events(
        &self,
        hs: &PubkyId,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<String>, HsError> {
        self.inner.poll_events(hs, cursor, limit).await
    }

    async fn user_events(
        &self,
        hs: &PubkyId,
        user: &PublicKey,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        self.user_group_events(hs, &[(user.clone(), cursor)], limit)
            .await
    }

    async fn user_group_events(
        &self,
        hs: &PubkyId,
        users: &[(PublicKey, u64)],
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        let asked_at = Instant::now();
        tokio::time::sleep(Duration::from_millis(10)).await;
        if asked_at.elapsed() >= self.patience {
            let timed_out = HsErrorKind::transport("timed out before the answer was read");
            return Err(HsError::new(hs, HsOp::UserEvents, timed_out));
        }
        self.inner.user_group_events(hs, users, limit).await
    }

    async fn get_resource(
        &self,
        hs: &PubkyId,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_resource(hs, resource).await
    }

    async fn get_blob(
        &self,
        hs: Option<&PubkyId>,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_blob(hs, resource).await
    }
}

/// Handler that takes `work` over each event.
struct SlowHandler {
    work: Duration,
}

#[async_trait::async_trait]
impl EventHandler for SlowHandler {
    async fn handle(
        &self,
        _event: &Event,
        _homeserver_id: &PubkyId,
    ) -> Result<(), EventProcessorError> {
        tokio::time::sleep(self.work).await;
        Ok(())
    }
}

/// Verifies a request in flight is answered while the run handles another group's user for
/// longer than the client waits: with two requests in flight and one user handled at a
/// time, the second request's answer is read in time and its user is handled too.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_reads_a_request_in_flight_while_it_handles_another_group(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let users = users_with_posts(&homeserver, 2, 1).await?;
    let user_ids: Vec<String> = users.iter().map(|(user_id, _)| user_id.clone()).collect();
    let patience = Duration::from_millis(500);
    let client = Arc::new(GivesUpWhenPolledLate {
        inner: MockHomeserverClient::default().with_user_events(users),
        patience,
    });
    let processor = Arc::new(KeyBasedEventProcessor {
        client,
        fetch_concurrency: 2,
        ..processor_with_options(
            homeserver,
            Arc::new(SlowHandler { work: 2 * patience }),
            Arc::new(MockHomeserverClient::default()),
            100,
            watch::channel(false).1,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    });

    processor.run().await?;

    for user_id in &user_ids {
        assert_eq!(user_cursor(user_id, &hs_id).await?, Some(1));
    }

    Ok(())
}

/// A homeserver that never answers a request asking for `silent_user`.
struct NeverAnswersFor {
    inner: MockHomeserverClient,
    silent_user: String,
    /// Whether the request that is never answered has been made
    asked: AtomicBool,
}

#[async_trait::async_trait]
impl PkdnsHomeserverResolver for NeverAnswersFor {
    async fn resolve_record(&self, user_pk: &PublicKey) -> PubkyClientResult<PkdnsRecord> {
        self.inner.resolve_record(user_pk).await
    }
}

#[async_trait::async_trait]
impl HomeserverClient for NeverAnswersFor {
    async fn poll_events(
        &self,
        hs: &PubkyId,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<String>, HsError> {
        self.inner.poll_events(hs, cursor, limit).await
    }

    async fn user_events(
        &self,
        hs: &PubkyId,
        user: &PublicKey,
        cursor: u64,
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        self.user_group_events(hs, &[(user.clone(), cursor)], limit)
            .await
    }

    async fn user_group_events(
        &self,
        hs: &PubkyId,
        users: &[(PublicKey, u64)],
        limit: u16,
    ) -> Result<Vec<HsStreamEvent>, HsError> {
        if users.iter().any(|(user, _)| user.z32() == self.silent_user) {
            self.asked.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        self.inner.user_group_events(hs, users, limit).await
    }

    async fn get_resource(
        &self,
        hs: &PubkyId,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_resource(hs, resource).await
    }

    async fn get_blob(
        &self,
        hs: Option<&PubkyId>,
        resource: &PubkyResource,
    ) -> Result<Vec<u8>, HsError> {
        self.inner.get_blob(hs, resource).await
    }
}

/// Verifies a run stopped while a request is in flight ends without waiting for its answer:
/// the homeserver never answers the request, and the run still returns once it is stopped.
#[tokio_shared_rt::test(shared)]
async fn key_based_processor_stopped_with_a_fetch_in_flight_does_not_wait_for_its_answer(
) -> Result<(), DynError> {
    setup().await?;

    let (_hs_keypair, homeserver) = create_homeserver().await?;
    let hs_id = homeserver.id.to_string();
    let users = users_with_posts(&homeserver, 2, 1).await?;
    let (answered_user, silent_user) = (users[0].0.clone(), users[1].0.clone());
    let client = Arc::new(NeverAnswersFor {
        inner: MockHomeserverClient::default().with_user_events(users),
        silent_user,
        asked: AtomicBool::new(false),
    });
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let processor = Arc::new(KeyBasedEventProcessor {
        client: client.clone(),
        fetch_concurrency: 2,
        ..processor_with_options(
            homeserver,
            create_mock_handler(Ok(()), None),
            Arc::new(MockHomeserverClient::default()),
            100,
            shutdown_rx,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    });

    let run = tokio::spawn(processor.run());
    // The answered user is done, so the run is left waiting on the request never answered
    let mut waiting_on_the_fetch = false;
    for _ in 0..500 {
        waiting_on_the_fetch = client.asked.load(Ordering::SeqCst)
            && user_cursor(&answered_user, &hs_id).await? == Some(1);
        if waiting_on_the_fetch {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        waiting_on_the_fetch,
        "the run never got to wait on the fetch"
    );

    shutdown_tx.send(true)?;
    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("a stop must not wait for a request in flight")??;

    Ok(())
}

async fn create_homeserver() -> Result<(Keypair, Homeserver), DynError> {
    let keypair = Keypair::random();
    let homeserver_id = PubkyId::try_from(keypair.public_key().to_z32().as_str())?;
    let homeserver = Homeserver::new(homeserver_id);
    homeserver.put_to_graph().await?;
    Ok((keypair, homeserver))
}

async fn create_user_on_homeserver(homeserver: &Homeserver) -> Result<String, DynError> {
    let user_id = random_pubky_id();
    put_user_on_homeserver(&user_id, &homeserver.id).await?;

    Ok(user_id.to_string())
}

async fn create_invalid_user_on_homeserver(
    homeserver: &Homeserver,
    user_id: &str,
) -> Result<(), DynError> {
    exec_single_row(
        Query::new(
            "create_invalid_key_based_user",
            "MERGE (u:User {id: $id}) SET u.name = $name",
        )
        .param("id", user_id.to_string())
        .param("name", "invalid-key-based-processor-test-user".to_string()),
    )
    .await?;
    set_user_homeserver(user_id, &homeserver.id).await?;

    Ok(())
}

async fn user_cursor(user_id: &str, hs_id: &str) -> Result<Option<isize>, DynError> {
    Ok(UserHsCursor::check_sorted_set_member(None, &user_hs_cursor_key(user_id), &[hs_id]).await?)
}

fn stream_event(cursor: u64, user_id: &str, path: &str) -> Result<HsStreamEvent, DynError> {
    let user_pk: PublicKey = user_id.parse()?;

    Ok(HsStreamEvent::new(
        EventType::Del,
        &PubkyResource::new(user_pk, path)?,
        cursor,
    ))
}

/// The event stream answered 429, after the client's own retries
fn too_many_requests_error() -> HsErrorKind {
    HsErrorKind::RateLimited("rate limited".into())
}

fn user_not_found_error() -> HsErrorKind {
    HsErrorKind::NotFound("user not found".into())
}

fn homeserver_event_stream_transport_error() -> HsErrorKind {
    HsErrorKind::transport("connection refused")
}

fn event_stream_5xx() -> HsErrorKind {
    HsErrorKind::ServerError(530, "Event stream request failed with status 530".into())
}

/// A 5xx on a request other than the event stream, e.g. a file fetch
fn server_error_5xx() -> EventProcessorError {
    PubkyClientError::ServerError5xx {
        message: "File request failed with status 500".into(),
    }
    .into()
}

/// Non-transport error type, that happens to have a transport-error-like error message
fn retryable_client_error() -> EventProcessorError {
    PubkyClientError::RequestFailed {
        message: "connection refused".into(),
    }
    .into()
}

/// A runner over every active homeserver but a random primary one, fetching from `source`.
fn runner(source: Arc<MockHomeserverClient>) -> KeyBasedEventProcessorRunner {
    let mut runner = KeyBasedEventProcessorRunner::new(
        &WatcherConfig::default(),
        source,
        create_mock_handler(Ok(()), None),
        Arc::new(RetryScheduler::new(
            new_in_memory_store(),
            InitialBackoff {
                missing_dep_ms: 60_000,
                transient_ms: 10_000,
            },
        )),
        WritePermits::from_config(&WatcherConfig::default()),
        watch::channel(false).1,
    );
    runner.monitored_hs_limit = usize::MAX;
    runner.primary_homeserver = random_pubky_id();
    runner
}

fn processor(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
) -> Arc<KeyBasedEventProcessor> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    Arc::new(processor_with_options(
        homeserver,
        handler,
        source,
        100,
        shutdown_rx,
        Arc::new(UserNotFoundBackoff::default()),
        HsBlacklist::default(),
    ))
}

/// Builds a processor sharing the given 404 backoff, so its state survives across
/// the per-run processors a test rebuilds (mirroring the long-lived runner backoff).
fn processor_with_backoff(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
    user_not_found_backoff: Arc<UserNotFoundBackoff>,
) -> Arc<KeyBasedEventProcessor> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    Arc::new(processor_with_options(
        homeserver,
        handler,
        source,
        100,
        shutdown_rx,
        user_not_found_backoff,
        HsBlacklist::default(),
    ))
}

/// A processor that reads its users in groups, as the watcher does by default, where the
/// other processors of these tests ask for one user per request.
fn processor_reading_groups(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
    user_not_found_backoff: Arc<UserNotFoundBackoff>,
) -> Arc<KeyBasedEventProcessor> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    Arc::new(KeyBasedEventProcessor {
        users_per_request: DEFAULT_KEY_BASED_USERS_PER_REQUEST,
        ..processor_with_options(
            homeserver,
            handler,
            source,
            100,
            shutdown_rx,
            user_not_found_backoff,
            HsBlacklist::default(),
        )
    })
}

fn processor_with_limit(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
    limit: u16,
) -> Arc<KeyBasedEventProcessor> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    Arc::new(processor_with_options(
        homeserver,
        handler,
        source,
        limit,
        shutdown_rx,
        Arc::new(UserNotFoundBackoff::default()),
        HsBlacklist::default(),
    ))
}

fn processor_with_shutdown(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
    shutdown_rx: watch::Receiver<bool>,
) -> Arc<KeyBasedEventProcessor> {
    Arc::new(processor_with_options(
        homeserver,
        handler,
        source,
        100,
        shutdown_rx,
        Arc::new(UserNotFoundBackoff::default()),
        HsBlacklist::default(),
    ))
}

fn processor_with_budget(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
    budget: Duration,
) -> KeyBasedEventProcessor {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    KeyBasedEventProcessor {
        budget,
        ..processor_with_options(
            homeserver,
            handler,
            source,
            100,
            shutdown_rx,
            Arc::new(UserNotFoundBackoff::default()),
            HsBlacklist::default(),
        )
    }
}

fn processor_with_options(
    homeserver: Homeserver,
    handler: Arc<dyn EventHandler>,
    source: Arc<MockHomeserverClient>,
    limit: u16,
    shutdown_rx: watch::Receiver<bool>,
    user_not_found_backoff: Arc<UserNotFoundBackoff>,
    hs_blacklist: HsBlacklist,
) -> KeyBasedEventProcessor {
    KeyBasedEventProcessor {
        homeserver_id: homeserver.id,
        limit,
        // One user per request, and one user at a time: these tests script and count the
        // answers user by user
        users_per_request: 1,
        fetch_concurrency: 1,
        handle_concurrency: 1,
        write_permits: WritePermits::new(1),
        event_handler: handler,
        client: source,
        user_not_found_backoff,
        hs_blacklist,
        retry_scheduler: Arc::new(RetryScheduler::new(
            new_in_memory_store(),
            InitialBackoff {
                missing_dep_ms: 60_000,
                transient_ms: 10_000,
            },
        )),
        shutdown_rx,
        user_resume_points: Arc::new(UserResumePoints::default()),
        budget: KEY_BASED_RUN_BUDGET,
    }
}

fn assert_internal_index_operation_failed(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::IndexOperationFailed(_, _)) => {}
        other => panic!("expected internal index operation failure, got {other:?}"),
    }
}

fn assert_internal_not_retry_now_index_operation_failed(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::IndexOperationFailed(true, _)) => {}
        other => panic!("expected internal not-retry-now index operation failure, got {other:?}"),
    }
}

fn assert_internal_homeserver_transport_failed(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::HsEventsStreamTransportFailed(_)) => {}
        other => panic!("expected internal homeserver transport failure, got {other:?}"),
    }
}

fn assert_internal_event_stream_server_error(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::HsEventsStreamServerError(_)) => {}
        other => panic!("expected internal event-stream server error, got {other:?}"),
    }
}

fn assert_internal_homeserver_blacklisted(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::HsBlacklisted { .. }) => {}
        other => panic!("expected internal HsBlacklisted error, got {other:?}"),
    }
}

fn assert_internal_hs_rate_limit_exhausted(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::HsEventsStreamRateLimitExhausted) => {}
        other => {
            panic!("expected internal HsEventsStreamRateLimitExhausted error, got {other:?}")
        }
    }
}

fn assert_internal_event_cursor_out_of_order(err: RunError) {
    match err {
        RunError::Internal(EventProcessorError::EventCursorOutOfOrder { .. }) => {}
        other => panic!("expected internal EventCursorOutOfOrder error, got {other:?}"),
    }
}

/// Test handler that signals shutdown after handling its first event.
///
/// This lets shutdown-path tests verify that the processor persists the first
/// safe cursor, stops the current user stream, and does not fetch later users.
struct ShutdownOnFirstHandle {
    shutdown_tx: watch::Sender<bool>,
    handle_count: AtomicUsize,
}

impl ShutdownOnFirstHandle {
    fn new(shutdown_tx: watch::Sender<bool>) -> Self {
        Self {
            shutdown_tx,
            handle_count: AtomicUsize::new(0),
        }
    }

    fn handle_count(&self) -> usize {
        self.handle_count.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl EventHandler for ShutdownOnFirstHandle {
    async fn handle(
        &self,
        _event: &Event,
        _homeserver_id: &PubkyId,
    ) -> Result<(), EventProcessorError> {
        if self.handle_count.fetch_add(1, Ordering::SeqCst) == 0 {
            let _ = self.shutdown_tx.send(true);
        }

        Ok(())
    }
}
