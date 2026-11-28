//! An Indexer's own [`Run`] over Event streams, under a [`Cycle`]: three Cycles over one
//! Homeserver, each giving it one Turn, in which the Run reads one Batch of the Event stream
//! of each of three User pubkeys.
//!
//! The Run applies the Protocol checks of an Event stream before it handles any Event:
//! [`check_stream_limit`], [`check_stream_cursors`] and [`check_event_user_pubkey`]. A Stream
//! consumer stops the Run on a Protocol violation; this Run reacts in its own way:
//!
//! - **A Cursor that does not move forward, or more Events than asked for:** it handles none
//!   of the user's Batch, leaves their Cursor where it was, and goes on to the next user.
//!   [`WatcherClient`] returns at most the Events asked for, so `check_stream_limit` finds
//!   a violation only through a [`StreamReader`] of your own.
//! - **An Event of another User pubkey:** it handles the user's Events before it, moves
//!   their Cursor past them, and goes on to the next user.
//!
//! On each violation the user's Cursor stays before it, so every later Turn stops at the
//! same place for as long as the Homeserver sends it. What becomes of such a user is the
//! Indexer's choice.
//!
//! It keeps its Cursors in memory and fails fast on any other error. From the workspace
//! root:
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
    check_event_user_pubkey, check_stream_cursors, check_stream_limit, Cycle, Run, RunOutcome,
    StreamEvent, StreamReader, WatcherClient, DEFAULT_STREAM_PATH,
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
        for (index, (user_pubkey, mut cursor)) in users.into_iter().enumerate() {
            let events = self
                .reader
                .read_stream(
                    &self.hs_pubkey,
                    &user_pubkey,
                    cursor.id(),
                    EVENTS_PER_USER,
                    DEFAULT_STREAM_PATH,
                )
                .await?;

            // Checked on the whole Batch before the loop, so that a Batch with a Protocol
            // violation reaches no Handler and leaves the user's Cursor where it was.
            if let Err(violation) = check_stream_limit(&user_pubkey, EVENTS_PER_USER, &events) {
                println!("{}: batch skipped: {violation}", user_pubkey.z32());
                continue;
            }
            if let Err(violation) = check_stream_cursors(&user_pubkey, cursor, &events) {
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
            self.cursors.lock().await[index].1 = cursor;
            println!("{}: cursor {}", user_pubkey.z32(), cursor.id());
        }
        Ok(RunOutcome::Completed)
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
