//! An Indexer's own [`Run`] over Event streams, under a [`Cycle`]: three Cycles over one
//! Homeserver, each giving it one Turn, in which the Run reads one Batch of the Event stream
//! of each of three User pubkeys.
//!
//! The Run applies the Protocol checks of an Event stream: [`check_stream_limit`] and
//! [`check_stream_cursors`] on the whole Batch before it handles any Event, then
//! [`check_event_user_pubkey`] on each Event before it hands it to the Handler. A Stream
//! consumer stops the Run on a Protocol violation; this Run reacts in its own way:
//!
//! - **More Events than asked for, or a Cursor that does not move forward:** it handles none
//!   of the user's Batch, leaves their Cursor where it was, and goes on to the next user.
//!   Today's [`WatcherClient`] cuts an Event stream at the limit, so with it
//!   `check_stream_limit` finds no violation.
//! - **An Event of another User pubkey:** it handles the user's Events before it, moves
//!   their Cursor past them, and goes on to the next user.
//!
//! On each violation the user's Cursor stays before it, so every later Turn stops at the
//! same place for as long as the Homeserver sends it. What becomes of such a user is the
//! Indexer's choice.
//!
//! A failed Read is sorted by its [`HsErrorKind`], as a Stream consumer sorts it: a Read the
//! Homeserver refused ends that user's Batch, their Cursor kept, and the Run goes on with the
//! next user; a Homeserver that cannot be read fails the Run. The Run looks at the Cycle's
//! shutdown signal before each user's Read, and keeps its Cursors in memory. From the
//! workspace root:
//!
//! ```bash
//! cargo run -p pubky-watcher --example stream_run_under_cycle
//! ```
//!
//! The crate logs with `tracing`. This example prints instead of installing a subscriber.

use std::sync::Arc;

use async_trait::async_trait;
use pubky::{EventCursor, PublicKey};
use pubky_watcher::{
    check_event_user_pubkey, check_stream_cursors, check_stream_limit, Cycle, HsErrorKind, Run,
    RunOutcome, StreamEvent, StreamReader, WatcherClient, DEFAULT_STREAM_PATH,
};
use tokio::sync::{watch, Mutex};

/// This example's error: any error, boxed. An Indexer would use its own type.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

const STAGING_HOMESERVER: &str = "ufibwbmed6jeq9k4p583go95wofakh9fwpp4k734trq79pd9u1uy";
const CYCLES: usize = 3;
const EVENTS_PER_USER: u16 = 8;
const USER_PUBKEYS: [&str; 3] = [
    "wws1gjzowkp3aeacjku1mu9dewzor9mr6secjfreeskgz8as48gy",
    "5a1diz4pghi47ywdfyfzpit5f3bdomzt4pugpbmq4rngdd4iub4y",
    "68rkfi1d78baobycj6w4b7dga43o8qtnuhubban5at6qywrieb5y",
];

/// One Run over the Homeserver: for each user, reads the Batch after their Cursor, checks it,
/// prints each Event, and moves their Cursor past each Event handled.
struct PrintRun {
    hs_pubkey: PublicKey,
    hs_pubkey_z32: String,
    reader: Arc<dyn StreamReader>,
    /// Each User pubkey with the Cursor to read it from: this example's Cursor store.
    cursors: Arc<Mutex<Vec<(PublicKey, EventCursor)>>>,
    /// The Cycle's shutdown signal, looked at before each user's Read.
    shutdown_rx: watch::Receiver<bool>,
}

#[async_trait]
impl Run<StreamEvent, BoxError> for PrintRun {
    fn instance_name(&self) -> &'static str {
        "stream_run_under_cycle"
    }

    fn hs_pubkey(&self) -> &str {
        &self.hs_pubkey_z32
    }

    async fn handle(&self, event: &StreamEvent) -> Result<(), BoxError> {
        println!(
            "{} {} cursor={}",
            event.event_type,
            event.uri(),
            event.cursor
        );
        Ok(())
    }

    async fn run_internal(self: Arc<Self>) -> Result<RunOutcome, BoxError> {
        // Copied out, so that the Cursor store is not locked while the Event streams are read.
        let users = self.cursors.lock().await.clone();
        for (user_pubkey, mut cursor) in users {
            // The users read so far keep the Cursors stored for them.
            if *self.shutdown_rx.borrow() {
                println!("Shutdown: the run stops");
                break;
            }

            let read = self
                .reader
                .read_stream(
                    &self.hs_pubkey,
                    &user_pubkey,
                    cursor.id(),
                    EVENTS_PER_USER,
                    DEFAULT_STREAM_PATH,
                )
                .await;
            let events = match read {
                Ok(events) => events,
                Err(error) if is_one_users_failure(&error.kind) => {
                    println!("{}: read failed: {error}", user_pubkey.z32());
                    continue;
                }
                Err(error) => return Err(error.into()),
            };

            // Checked on the whole Batch before any Event is handled, so that a Batch with a
            // Protocol violation reaches no Handler and leaves the user's Cursor where it was.
            let violation = check_stream_limit(&user_pubkey, EVENTS_PER_USER, &events)
                .err()
                .or_else(|| check_stream_cursors(&user_pubkey, cursor, &events).err());
            if let Some(violation) = violation {
                println!("{}: batch skipped: {violation}", user_pubkey.z32());
                continue;
            }

            for event in &events {
                // Checked per Event, so that the Events before one of another User pubkey
                // are handled and their Cursor kept.
                if let Err(violation) = check_event_user_pubkey(&user_pubkey, event) {
                    println!("{}: batch ended early: {violation}", user_pubkey.z32());
                    break;
                }
                self.handle_event(event).await?;
                cursor = EventCursor::new(event.cursor);
            }
            // Looked up by User pubkey: another task may have changed the store meanwhile.
            let mut cursors = self.cursors.lock().await;
            let stored = cursors
                .iter_mut()
                .find(|(stored, _)| *stored == user_pubkey);
            if let Some((_, stored_cursor)) = stored {
                *stored_cursor = cursor;
                println!("{}: cursor {}", user_pubkey.z32(), cursor.id());
            }
        }
        Ok(RunOutcome::Completed)
    }
}

/// Whether a failed Read of a user's Event stream is that user's failure, as a Stream
/// consumer sorts it: a Read the Homeserver refused ends that user's Batch, and a Homeserver
/// that cannot be read stops the Run. The `match` has no catch-all arm, so a kind added later
/// does not compile until it is sorted here.
fn is_one_users_failure(kind: &HsErrorKind) -> bool {
    match kind {
        HsErrorKind::NotFound(_)
        | HsErrorKind::Rejected(..)
        | HsErrorKind::TooLarge { .. }
        | HsErrorKind::Malformed(_)
        | HsErrorKind::Sdk(_) => true,
        // The Client has already retried a rate-limited Read before it returns that kind.
        HsErrorKind::Timeout
        | HsErrorKind::Transport(_)
        | HsErrorKind::ServerError(..)
        | HsErrorKind::RateLimited(_) => false,
    }
}

/// A Cycle over the staging Homeserver only: one Turn, one [`PrintRun`].
struct StagingCycle {
    reader: Arc<dyn StreamReader>,
    /// Each User pubkey with the Cursor to read it from: this example's Cursor store.
    cursors: Arc<Mutex<Vec<(PublicKey, EventCursor)>>>,
    shutdown_rx: watch::Receiver<bool>,
}

#[async_trait]
impl Cycle<StreamEvent, BoxError> for StagingCycle {
    type Error = BoxError;

    fn shutdown_rx(&self) -> watch::Receiver<bool> {
        self.shutdown_rx.clone()
    }

    async fn build_run(
        &self,
        hs_pubkey: &str,
    ) -> Result<Arc<dyn Run<StreamEvent, BoxError>>, BoxError> {
        Ok(Arc::new(PrintRun {
            hs_pubkey: PublicKey::try_from_z32(hs_pubkey)?,
            hs_pubkey_z32: hs_pubkey.to_string(),
            reader: self.reader.clone(),
            cursors: self.cursors.clone(),
            shutdown_rx: self.shutdown_rx.clone(),
        }))
    }

    async fn homeservers(&self) -> Result<Vec<String>, BoxError> {
        Ok(vec![STAGING_HOMESERVER.to_string()])
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    // Each user, read from the start of their Event stream.
    let users = USER_PUBKEYS
        .into_iter()
        .map(|z32| PublicKey::try_from_z32(z32).map(|pubkey| (pubkey, EventCursor::new(0))))
        .collect::<Result<Vec<_>, _>>()?;

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let cycle = StagingCycle {
        reader: Arc::new(WatcherClient::mainnet()?),
        cursors: Arc::new(Mutex::new(users)),
        shutdown_rx,
    };

    for n in 1..=CYCLES {
        println!("Cycle {n}/{CYCLES}");
        let stats = cycle.run().await?.0;
        if stats.count_ok() != 1 {
            return Err("the Run failed".into());
        }
    }
    Ok(())
}
