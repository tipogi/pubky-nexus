//! A Stream consumer: three Runs over the Event streams of three User pubkeys on one
//! Homeserver, built once with [`Watcher::stream`].
//!
//! Each Run is given the users, each with the Cursor to read it from, and returns one
//! Checkpoint per User pubkey, in the same shape and order: they are the next Run's users,
//! as they are when the Run did not stop, and rotated past the user it names when it did
//! (`start_after`). An Indexer would store them.
//!
//! A Run returns `Ok` with every Checkpoint whatever went wrong with a user, with the
//! Homeserver or in the Handler. Its outcome lists the users whose Batch ended early
//! (`failures`) and names the user the Run stopped at, and why, if it stopped before reading
//! every user (`stopped`). The example runs again while a Checkpoint moves, as the README's
//! "Catching up" says, for at most three Runs.
//! From the workspace root:
//!
//! ```bash
//! cargo run -p pubky-watcher --example stream_consumer
//! ```

use std::time::Duration;

use async_trait::async_trait;
use pubky::{EventCursor, PublicKey};
use pubky_watcher::{EventHandler, StopReason, StreamEvent, Watcher, WatcherClient};
use tokio::sync::watch;

/// This example's error: any error, boxed. An Indexer would use its own type.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

const STAGING_HOMESERVER: &str = "ufibwbmed6jeq9k4p583go95wofakh9fwpp4k734trq79pd9u1uy";
const RUNS: usize = 3;
const EVENTS_PER_USER: u16 = 8;
const RUN_BUDGET: Duration = Duration::from_secs(60);
const USER_PUBKEYS: [&str; 3] = [
    "wws1gjzowkp3aeacjku1mu9dewzor9mr6secjfreeskgz8as48gy",
    "5a1diz4pghi47ywdfyfzpit5f3bdomzt4pugpbmq4rngdd4iub4y",
    "68rkfi1d78baobycj6w4b7dga43o8qtnuhubban5at6qywrieb5y",
];

struct PrintingHandler;

#[async_trait]
impl EventHandler<StreamEvent, BoxError> for PrintingHandler {
    async fn handle(&self, event: &StreamEvent) -> Result<(), BoxError> {
        println!(
            "{} {} cursor={}",
            event.event_type,
            event.uri(),
            event.cursor
        );
        Ok(())
    }
}

/// Rotates `users`, the Checkpoints of a Run that stopped at `user_pubkey`, so that this user
/// goes last: the next Run reads first the users this one did not reach.
fn start_after(users: &mut [(PublicKey, EventCursor)], user_pubkey: &PublicKey) {
    if let Some(i) = users.iter().position(|(user, _)| user == user_pubkey) {
        users.rotate_left(i + 1);
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let client = WatcherClient::mainnet()?;
    let hs_pubkey = PublicKey::try_from_z32(STAGING_HOMESERVER)?;
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let consumer = Watcher::stream(client, hs_pubkey)
        .handler(PrintingHandler)
        .events_limit(EVENTS_PER_USER)
        .path("/pub/")
        .budget(RUN_BUDGET)
        .build(shutdown_rx)?;

    // The users of the first Run, each read from the start of their Event stream.
    let mut users = USER_PUBKEYS
        .into_iter()
        .map(|z32| PublicKey::try_from_z32(z32).map(|pubkey| (pubkey, EventCursor::new(0))))
        .collect::<Result<Vec<_>, _>>()?;

    for n in 1..=RUNS {
        println!("Run {n}/{RUNS}");
        // `?` loses the Checkpoints only of a Run that failed: it could not be made, or
        // something other than the Handler panicked.
        let outcome = consumer.run(users.clone()).await?;

        // A user whose Batch ended early stays at the last Event handled; the others were
        // still read.
        for (user_pubkey, error) in &outcome.failures {
            println!("{}: batch ended early: {error}", user_pubkey.z32());
        }

        // An Indexer would store the Checkpoints of every Run, a stopped one's too.
        let moved = outcome.checkpoints != users;
        users = outcome.checkpoints;
        let Some((user_pubkey, reason)) = outcome.stopped else {
            if moved {
                continue; // there may be more Events: run again
            }
            println!("every user has caught up");
            break;
        };

        // A stopped Run did not read every user: whatever the reason, the next Run starts
        // from the user after the one named.
        println!(
            "the Run stopped at {} before reading every user: {reason:?}",
            user_pubkey.z32()
        );
        start_after(&mut users, &user_pubkey);
        match reason {
            StopReason::BudgetSpent if moved => {} // users are left: run again
            StopReason::Homeserver(_) | StopReason::Protocol(_) => {
                println!("an Indexer would back the Homeserver off before its next Run");
                break;
            }
            // Its own shutdown, a Handler panic, a spent Budget with nothing moved, or a
            // reason added later: nothing to back off.
            _ => break,
        }
    }

    for (user_pubkey, checkpoint) in &users {
        println!("{}: checkpoint {}", user_pubkey.z32(), checkpoint.id());
    }
    Ok(())
}
