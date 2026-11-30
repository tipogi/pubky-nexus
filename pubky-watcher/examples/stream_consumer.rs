//! A Stream consumer: up to three Runs over the Event streams of three User pubkeys on one
//! Homeserver, built once with [`Watcher::stream`].
//!
//! Each Run is given the users, each with the Cursor to read it from, and returns one
//! Checkpoint per user; an Indexer would store them. The next Run is given `next_users()`.
//! A Run returns `Ok` even when a user or the Homeserver failed: `failures` and `stopped` say
//! what went wrong. The example runs again while a Checkpoint moves (the README's "Catching
//! up"). From the workspace root:
//!
//! ```bash
//! cargo run -p pubky-watcher --example stream_consumer
//! ```

use std::time::Duration;

use async_trait::async_trait;
use pubky::{EventCursor, PublicKey};
use pubky_watcher::{EventHandler, StopReason, StreamEvent, Watcher, WatcherClient};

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

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let client = WatcherClient::mainnet()?;
    let hs_pubkey = PublicKey::try_from_z32(STAGING_HOMESERVER)?;

    let consumer = Watcher::stream(client, hs_pubkey)
        .handler(PrintingHandler)
        .events_limit(EVENTS_PER_USER)
        .budget(RUN_BUDGET)
        .build()?;

    // The users of the first Run, each read from the start of their Event stream.
    let mut users = USER_PUBKEYS
        .into_iter()
        .map(|z32| PublicKey::try_from_z32(z32).map(|pubkey| (pubkey, EventCursor::new(0))))
        .collect::<Result<Vec<_>, _>>()?;

    for n in 1..=RUNS {
        println!("Run {n}/{RUNS}");
        // `?` loses the Checkpoints only of a Run that failed: see `StreamConsumer::run`.
        let outcome = consumer.run(users.clone()).await?;

        for (user_pubkey, error) in &outcome.failures {
            println!("{}: batch ended early: {error}", user_pubkey.z32());
        }

        // An Indexer would store `outcome.checkpoints` here, a stopped Run's too.
        let moved = outcome.checkpoints != users;
        users = outcome.next_users();

        match outcome.stopped {
            None if moved => {} // there may be more Events: run again
            None => {
                println!("every user has caught up");
                break;
            }
            // `next_users` starts the next Run from the users this one did not reach.
            Some((user_pubkey, StopReason::BudgetSpent)) => {
                println!("Budget spent at {}: run again", user_pubkey.z32());
            }
            // On `Homeserver` or `Protocol`, an Indexer would back the Homeserver off.
            Some((user_pubkey, reason)) => {
                println!("the Run stopped at {}: {reason:?}", user_pubkey.z32());
                break;
            }
        }
    }

    for (user_pubkey, checkpoint) in &users {
        println!("{}: checkpoint {}", user_pubkey.z32(), checkpoint.id());
    }
    Ok(())
}
