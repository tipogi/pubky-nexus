# pubky-watcher

`pubky-watcher` consumes [Pubky](https://pubky.org) Homeservers' Events for an Indexer. It
brings the Client that reads them, the Consumers that hand each Event to the Indexer's
Handler, and the Cycle that goes round every Homeserver the Indexer follows. The Indexer
brings the meaning: what an Event does, where Cursors are kept, and which Homeservers to
follow.

An Indexer is a service that reads Events from Homeservers to build its own queryable view of
their data: a search engine, a moderation tool, an archive, an app-specific index.

A Homeserver reports each write or delete of a Resource as an Event,
`PUT pubky://<user>/<path>` or `DEL pubky://<user>/<path>`. An Event names its Resource and
never carries its data: for a `PUT`, the Indexer reads the Resource itself, and it may be gone
by then.

Status: `0.1.0`, not published. The boundary and the names are still under discussion.

## Quick start: a Feed consumer

```rust,ignore
use pubky::EventCursor;
use pubky_watcher::{EventHandler, FeedEvent, Watcher, WatcherClient};

struct Print;

/// The Handler's own error type: a failed Run gives it back as `WatcherError::Handler`.
#[derive(Debug, thiserror::Error)]
#[error("could not print the event")]
struct PrintError;

#[async_trait::async_trait]
impl EventHandler<FeedEvent, PrintError> for Print {
    async fn handle(&self, event: &FeedEvent) -> Result<(), PrintError> {
        println!("{} {}", event.event_type, event.uri());
        Ok(())
    }
}

let consumer = Watcher::feed(WatcherClient::mainnet()?, hs_pubkey)
    .handler(Print)
    .build()?;

let outcome = consumer.run(EventCursor::new(stored_cursor)).await?;
// Store `outcome.checkpoint`, and start the next Run from it.
```

`Watcher::feed` builds a Feed consumer, which reads a Homeserver's Events feed (`/events/`):
the Events of every user it hosts, under one Cursor. `Watcher::stream(client, hs_pubkey)`
builds a Stream consumer instead: it reads the Event streams (`/events-stream`) of chosen User
pubkeys, with one Cursor per User pubkey and an optional path prefix (`/pub/` by default). It
is built once, and each Run is given its users, as pairs of User pubkey and Cursor:

```rust,ignore
let consumer = Watcher::stream(WatcherClient::mainnet()?, hs_pubkey)
    .handler(Print) // an `EventHandler<StreamEvent, PrintError>` here
    .budget(Duration::from_secs(8 * 60)) // optional: no Budget unless set
    .shutdown(shutdown_rx) // optional: a `watch::Receiver<bool>`; no shutdown unless set
    .build()?;

// `users` is a `Vec<(PublicKey, EventCursor)>`, from your Cursor store.
let outcome = consumer.run(users).await?;
// Store `outcome.checkpoints`: one pair per user given, in the order given.
// `outcome.failures` lists the users whose Batch ended early, and `outcome.stopped` names
// the user the Run stopped at, and why, if it stopped before reading every user. Give the
// next Run `outcome.next_users()`: the same Checkpoints, rotated past the user a stopped Run
// names (see "Catching up").
```

A user listed twice fails the Run before any Read, with `WatcherError::DuplicateUser`. A Run
with no users is a normal one: it returns `Ok`, with nothing read and nothing handled.

Each call of a Consumer makes one Run. What a Run guarantees:

- **It returns a Checkpoint.** Every Event before it was handled, so it is the Cursor to
  store. A Stream consumer returns one per User pubkey.
- **Shutdown loses nothing.** A Consumer given a shutdown signal (`.shutdown(shutdown_rx)`,
  a `tokio::sync::watch::Receiver<bool>`; none unless set) stops its Run once the signal turns
  `true`. A Run stopped that way returns `Ok` and a Checkpoint that may still be stored: a Feed consumer's with `completed = false`, a Stream
  consumer's with `stopped` set to the user it stopped at and `StopReason::Shutdown`. A
  Stream consumer also sees the signal while a Read is in flight: it drops the Read and does
  not wait for it. A Handler call is never cut short.
- **An idle Homeserver is cheap.** It answers no Events, and the Checkpoint is the Cursor the
  Run started from.
- **A hostile or broken Homeserver cannot move you backwards.** The Batch of an Events feed
  must carry a numeric Cursor that advances when it has Events. The Batch of an Event stream
  must hold no more Events than asked for, only those of the User pubkey asked for, with
  Cursors that advance. A Batch that breaks this is a Protocol violation: none of its Events
  reaches your Handler, and the Run reads nothing more from that Homeserver. An Events feed
  that answers with a failed status, or with a Batch over the size cap, is not a Protocol
  violation: the Read fails with an `HsError`, and the Run with `WatcherError::Homeserver`.
- **Misconfiguration fails at build time:** an events limit of zero, or a path that does not
  start with `/`. `build` fails with a `ConfigError`.

A Feed consumer's Run fails as a whole, and the next Run reads its Batch again. It fails with
a `WatcherError<E>`, where `E` is your Handler's error: `Homeserver` (an `HsError`), `Protocol`
(a `ProtocolViolation`: which rule the Homeserver broke, with the Cursors involved),
`Handler(E)` or `Panicked`.

### A Stream consumer's Run

A Stream consumer reads its users one after the other, so its Run reports what happened to
each of them:

- **It returns every Checkpoint.** Whatever went wrong with a user, with the Homeserver or
  in your Handler, the Run returns `Ok` with a `StreamOutcome<E>`, whose `checkpoints` hold
  one pair of User pubkey and Cursor for every user given, in the order given. A plain `?` on
  a Run keeps them; only a Run that fails, as the last point says, loses them. A Checkpoint
  moves after each Event your Handler handled, and never past one it did not handle, save
  the stream events the SDK cannot read (see "A Consumer never skips an Event").
- **A failure that belongs to one user ends that user's Batch only.** The next user is still
  read. `failures` lists each such user with the error, a `WatcherError<E>`: `Handler(E)`,
  your Handler's own error, or `Homeserver`, the `HsError` of the Read the Homeserver refused.
- **A failure that belongs to the Homeserver stops the Run.** The users after it are not
  read. `stopped` is the Run's Stop reason, a `(PublicKey, StopReason)` pair as in
  `failures`: the User pubkey it stopped at, and why. The `StopReason` is `Homeserver` (an
  `HsError`), `Protocol` (a `ProtocolViolation`, which names the same User pubkey),
  `Panicked` (your Handler panicked on one of that user's Events), `BudgetSpent` (the Run's
  Budget ran out after that user) or `Shutdown`, your own signal. `stopped` is `None` when
  every user was read. The failure that stops a Run is not also listed in `failures`. A spent
  Budget is not a failure: the user it stops the Run at is also in `failures` when their
  Batch ended early.
- **A Budget bounds the Run.** Each request may take up to the Client's request timeout
  (300 s by default), and a rate-limited Read of an Event stream is sent up to three more
  times, so without a Budget a slow Homeserver can hold one Run for that long or longer per
  user. Set one with `.budget(Duration)` on the builder; a Run has none unless it is set.
  The Budget starts with the Run and is looked at after each user, so every Run reads at
  least one user and no Batch is cut short: one user's Batch may take the Run past its
  Budget. When it has run out and users are left, the Run stops at the user just read with
  `StopReason::BudgetSpent`; the Run does not reorder the users, so start the next one after
  that user (see "Catching up"). A Budget that runs out after the last user does not stop
  the Run.
- **A Run fails only when it could not be made, or panicked outside your Handler.** It fails
  with a `WatcherError<E>` only as `DuplicateUser` (a User pubkey given twice, before any
  Read) or `Panicked` (a panic outside your Handler, in your `StreamReader` or in the crate).
  That panic can come after earlier users' Events were handled, and loses every Checkpoint of
  the Run: start the next one from the Cursors you last stored, and your Handler gets those
  Events again.

Which failure belongs to whom:

| Situation | Belongs to | What the Run does | Where that user's Checkpoint is |
|---|---|---|---|
| The Homeserver refuses the user's Read (`HsError::homeserver_unavailable()` is `false`): `HsErrorKind` `NotFound`, `Rejected` (every status, `408` included), `TooLarge`, `Malformed`, `Sdk` | the user | Ends that user's Batch, reads the next user | The Cursor they were given |
| Your Handler fails on one of the user's Events | the user | Ends that user's Batch, reads the next user | The last Event handled |
| Your Handler panics on one of the user's Events (caught only when panics unwind: under `panic = "abort"` the process ends) | the Indexer | Stops; the panic is logged at `error` with the Event's Cursor and its message, cut to 256 bytes | The last Event handled |
| The Homeserver is unavailable (`HsError::homeserver_unavailable()` is `true`): `HsErrorKind` `Timeout`, `Transport`, `ServerError`, `RateLimited` (the Client has already retried a rate-limited Read) | the Homeserver | Stops | The Cursor they were given |
| A Protocol violation, of any kind | the Homeserver | Stops; none of that answer's Events is handled | The Cursor they were given |
| The Run's Budget runs out after the user, and users are left | the Indexer | Stops | After their Batch; if it ended early, as the row of the failure that ended it says (that user is also in `failures`) |
| The shutdown signal | the Indexer | Stops; a Read in flight is dropped | The last Event handled; the Cursor they were given if their Read was dropped |

A user the Run stopped before keeps the Cursor they were given. `handled_events` counts every
Event your Handler handled, those of a user whose Batch ended early included.

## Catching up

A Run reads one Batch: it asks an Events feed for no more Events than the events limit (100
by default), and Event streams for that many per user. An Indexer that is behind makes one Run
after the other, and the rule is the same for both Consumers: **run again while the Checkpoint
moves.**

When nothing failed and nothing stopped the Run, a Checkpoint moves exactly when its Batch had
Events. A Checkpoint that moved may have more Events after it. One that stayed means the
Homeserver had none: you have caught up. A Stream consumer's Checkpoint that stayed can also
sit behind stream events the SDK cannot read: a Batch made only of them holds no Event, so
that user looks caught up on every Run (see "A Consumer never skips an Event").

- **A Feed consumer has one Checkpoint.** Run again while `outcome.checkpoint` is not the
  Cursor the Run was given. A Run stopped by its shutdown signal returns the Cursor it was
  given, so the same test ends the loop. A Run that failed returned no Checkpoint: the Cursor
  it was given is still the one to run from.
- **A Stream consumer has one Checkpoint per user.** Run again while any user's Checkpoint
  moved and the Run did not stop: `outcome.checkpoints` differ from the users given, and
  `outcome.stopped` is `None`. A Run that spent its Budget has users left: run again from
  `outcome.next_users()`, while a Checkpoint moves. Store the Checkpoints of every Run, a
  stopped one's too.

```rust,ignore
// A Feed consumer. `cursor` is an `EventCursor`, from your Cursor store.
loop {
    let outcome = consumer.run(cursor).await?;
    if outcome.checkpoint == cursor {
        break; // caught up, or shutting down
    }
    cursor = outcome.checkpoint; // store it
}
```

```rust,ignore
// A Stream consumer. `users` is a `Vec<(PublicKey, EventCursor)>`, from your Cursor store.
loop {
    let outcome = consumer.run(users.clone()).await?;
    let moved = outcome.checkpoints != users;
    // Store `outcome.checkpoints`, whatever `stopped` says. The next Run reads the same
    // Checkpoints, rotated past the user a stopped Run names.
    users = outcome.next_users();
    let Some((_, reason)) = outcome.stopped else {
        if moved {
            continue; // there may be more: run again
        }
        break; // caught up
    };
    match reason {
        StopReason::BudgetSpent if moved => {} // users are left: run again
        StopReason::Homeserver(_) | StopReason::Protocol(_) => {
            // See "When the Homeserver stopped the Run"; `back_off` is yours.
            back_off(reason);
            break;
        }
        // Your shutdown, your Handler's panic, a spent Budget where nothing moved (the users
        // it did not reach go first next time), or a reason added later: nothing to back off.
        _ => break,
    }
}
```

The `stream_consumer` example runs this loop (see [`examples/`](examples/README.md)).

Compare Cursors; `handled_events` is not the test. On a Feed consumer it can be zero while the
Checkpoint moved (a Batch whose lines are no Event), and more than zero while the Checkpoint
stayed (a Run shut down inside its Batch).

A user's Checkpoint also stays when the Homeserver refused their Read, or your Handler failed
on the first Event of their Batch. Such a user does not keep the loop running, but has not
caught up: they are in `failures` again on each Run, until the cause is gone.

### When the Homeserver stopped the Run

**Do not run again at once.** The Homeserver stopped the Run when:

- a Stream consumer's `stopped` names a user with `StopReason::Homeserver` (it could not be
  read) or `StopReason::Protocol` (a Protocol violation);
- a Feed consumer's Run failed with `WatcherError::Homeserver` or `WatcherError::Protocol`.

Back the Homeserver off: wait before its next Run, for as long as you choose. The crate does
not do it: a Consumer keeps nothing from one Run to the next, so a loop that runs again at once
sends Read after Read to a Homeserver that is down. An `HsError` carries the kind of failure
(`kind`) to choose the wait by. The Client retries a rate-limited Read of an Event stream a few
times inside that Read, so a Run that stopped as rate limited has already used those retries.

**Start the next Run from the user after the one named.** A Stream consumer's `stopped`
names the User pubkey the Run stopped at. `outcome.next_users()` returns the Checkpoints
rotated so that this user goes last: give them to the next Run.

Without it, a user whose Read fails with a `5xx` on every Run stops every Run at the same
place, and the users after them are never read. With it, the next Run reads them first.
Rotating skips no user: it only changes who goes first. Users A, B and C, where B's Read
answers `503`:

```text
run([A@10, B@20, C@30]) -> Ok(StreamOutcome {
    checkpoints: [A@15, B@20, C@30],
    stopped: Some((B, Homeserver(..))),        // next_users(): [C@30, A@15, B@20]
    ..
})
```

A `5xx` still stops the Run rather than moving on to the next user: it usually means the
Homeserver itself is struggling, and each further user would send it one more Read.

`StopReason::Shutdown` and `StopReason::BudgetSpent` are your own limits and
`StopReason::Panicked` your Handler's: there is nothing to back off. Run from
`next_users()` after a `BudgetSpent` too, so that the next Run reads the users this one did not
reach first.
A Consumer does not run under a `Cycle`: a `Cycle` runs your own `Run`, one per Homeserver.
An Indexer that follows many Homeservers that way learns how each Turn went from the
`record_turn` hook, and skips the Homeservers in its backoff with the `should_skip` hook (see
[Advanced](#advanced-your-own-run-and-cycle)).

## A Consumer never skips an Event

**A Consumer never moves a Checkpoint past an Event your Handler did not handle**, save what
it cannot read as an Event (see "What each Consumer passes over" below). When the Handler
returns an error for an Event, the next Run hands it the same Event again:

- **A Stream consumer keeps that user at the failing Event.** Their Checkpoint stays before
  it, and each Run reads them from there and lists them in `failures`, until the Handler
  returns `Ok` for the Event. The other users are read as before.
- **A Feed consumer's Run fails and returns no Checkpoint.** The next Run, from the same
  Cursor, reads that Batch again. An Events feed has one Cursor, so every user the Homeserver
  hosts waits behind the failing Event, and the Handler gets the Events before it in the Batch
  a second time: it must come to the same result.

What each Consumer passes over, without handing it to your Handler:

- **A Feed consumer: a line of an Events feed that is no Event.** An empty line, which it
  drops, or one that is not `PUT <uri>` or `DEL <uri>`, which it logs.
- **A Stream consumer: a stream event the SDK cannot read.** One with no valid path or
  Cursor line, of a type other than `PUT` or `DEL`, or a `PUT` without a valid content hash.
  The SDK drops it before the Consumer sees it, and logs it at `error` ("Failed to parse SSE
  event, skipping"). The Checkpoint moves past it with the next Event of that user's Batch.
  A Batch made only of such events holds no Event: the user's Checkpoint stays where it was,
  they are in neither `failures` nor `stopped`, and they look caught up on every Run.

**Moving past an Event is the Handler's decision.** A Consumer cannot tell an Event that can
never be handled from a store of yours that is down for a minute; your Handler can. It returns
`Ok` for the Event it chooses to skip, and the Consumer takes it as handled: the Checkpoint
moves past it, and it counts in `handled_events`. It returns an error for the Event it wants
again on the next Run.

```rust,ignore
// `Index`, `IndexError` and `is_permanent` are yours.
#[async_trait::async_trait]
impl EventHandler<StreamEvent, IndexError> for Index {
    async fn handle(&self, event: &StreamEvent) -> Result<(), IndexError> {
        match self.index(event).await {
            // This Event can never be indexed: move past it.
            Err(error) if error.is_permanent() => Ok(()),
            // `Ok`, or an error that keeps the user at this Event until it is handled.
            result => result,
        }
    }
}
```

**A Consumer has no Retry queue.** It does not set a failed Event aside and go on to the next
one. An Indexer that wants failed Events set aside and retried writes its own `Run` with the
Retry hooks, `RetryableError`, `RetryQueue` and `dispatch_retryable_error`: see
[Advanced: your own `Run` and `Cycle`](#advanced-your-own-run-and-cycle).

## The Client

`WatcherClient` is the crate's read-only access to the Pubky network. Build it with
`WatcherClient::mainnet()` or `WatcherClient::testnet(host)`, or set the request timeout and
the blob cap yourself:

```rust
let client = WatcherClient::builder()
    .testnet("localhost") // leave out for the public network
    .request_timeout(Duration::from_secs(30))
    .max_file_size(10 * (1 << 20))
    .build()?;
```

The request timeout (300 s by default) bounds every request, those of an Events feed or Event
stream included: there is no separate timeout for event Reads. A Read is one request, except
a rate-limited Read of an Event stream, which is sent up to three more times, after waits of
1, 2 and 3 s. Finding the Homeserver on the Pubky network, before a request, is not bounded by
it. A Stream consumer's Budget bounds a whole Run.

All three fail with a `ClientError`, whose `source()` is the SDK's error. A Client can also
wrap an SDK you already set up, with `from_pubky` or `from_shared`. `sdk()` returns the SDK
underneath, for what the Client does not read.

The Client makes four Reads and never writes. Each Read is a trait of its own, so that your
tests fake only the one they exercise:

| Trait | What it reads |
|---|---|
| `FeedReader` | a Homeserver's Events feed, `/events/` |
| `StreamReader` | a User pubkey's Event stream, `/events-stream` (a `429` is retried inside the Client) |
| `ResourceReader` | the Resource a `PUT` Event names, or a blob, under a size cap |
| `PkdnsLookup` | the Homeserver record a User pubkey publishes; `published_homeserver` reads the Homeserver pubkey it names |

The PKDNS lookup returns the Homeserver record as it was signed, so that you can keep it,
check its timestamp, and refuse an older answer that is replayed or lagging. A failed PKDNS
lookup is a `PkdnsLookupError`, whose `source()` is pkarr's error.

A failed Read of a Homeserver is an `HsError`: which Read (`ReadFeed`, `ReadStream`,
`ReadResource`, `ReadBlob`) and a kind (not found, rate limited, server error, rejected,
timeout, transport, too large, SDK, malformed), so that you can choose your own Retry policy.

## Advanced: your own `Run` and `Cycle`

The Consumers are built on lower-level traits, which an Indexer with its own Cursor store,
Retry queue or backoff implements directly:

- `FromEventLine` parses an Event line into your Event type.
- `Run<E, Err>` is one pass over one Homeserver: Events are read from a Cursor and each is
  handed to the Handler. Each Run is waited for on its own task, logged as slow after a
  threshold, and reported as failed if it panics; its task is aborted if the future waiting
  for it is dropped. Its `handle_error` fails fast by default.
- `Cycle<E, Err>` is one round over the Homeservers you follow: one Turn each, one after the
  other, reported in `CycleStats` (Runs that completed, failed, panicked or reached their
  Budget, and Homeservers skipped). Its hooks decide which Homeservers it goes round
  (`homeservers`), which it skips, e.g. those in your backoff (`should_skip`), and how many
  Runs it makes (`run_limit`).
- Retry is opt-in: implement `RetryableError` for your error type and `RetryQueue` for your
  queue, and call `dispatch_retryable_error` from `handle_error`. The crate sorts a Handler's
  failure into a Missing dependency or a Transient failure; the queue and its limits are
  yours.

The rules a Consumer applies to a Homeserver's answer are public, as Protocol checks:
`FeedBatch::closing_cursor` for an Events feed's Batch, and `check_stream_limit`,
`check_stream_cursors` and `check_stream_user_pubkey` for an Event stream's. Each returns the
`ProtocolViolation` it finds and does nothing else: it handles, logs, skips and stops nothing.
A Consumer's reaction to a violation is fixed: a Feed consumer fails the Run, and a Stream
consumer stops it. For another reaction, write your own `Run`: it calls the same checks and
reacts in its own way, for instance by handling the Events before an Event of another User
pubkey and going on to the next user.

## Examples

See [`examples/`](examples/README.md): one per Consumer, and two for your own `Run` under a
`Cycle`, over an Events feed and over Event streams.

## Versioning

Until the crate is published, its API changes in breaking ways without a version bump. The
first published release starts the semver promise. Breaking changes so far, against the API
as it was first extracted:

- Every public name follows one glossary, written for the crate on its own. The event types
  are `FeedEvent`, `StreamEvent` and `EventType`. The Client's Reads are
  `FeedReader::read_feed`, `StreamReader::read_stream`, `ResourceReader::read_resource` and
  `read_blob`, and `PkdnsLookup::lookup_homeserver_record`. The hooks are `FromEventLine` and
  `RetryQueue`. The lower-level traits are `Run` and `Cycle`, with `Turn`, `TurnStatus`,
  `CycleStats` and `CycleReport`. The entry points are `Watcher::feed` and `Watcher::stream`,
  which build a `FeedConsumer` and a `StreamConsumer` whose outcomes carry a `checkpoint`.
  A parameter or field that holds a Homeserver pubkey is `hs_pubkey`, and one that holds a
  User pubkey is `user_pubkey`; only the `hs` field of `HsError`, and the parameter of
  `HsError::new` that fills it, keep their name. No old name is kept as an alias. Behaviour is
  unchanged. Text changes only where it prints a renamed name: a failed Read prints its `HsOp`
  variant, each Consumer labels its Run's span with its type name, and a `Debug` print shows
  the new type and field names.
- `WatcherError` is generic over the Handler's error: `WatcherError<E>` with `Homeserver`,
  `Protocol`, `Handler(E)` and `Panicked`, instead of a boxed error. A Handler returns its own
  error type, and the Consumers are `FeedConsumer<E>` and `StreamConsumer<E>`.
- `build()` fails with the new `ConfigError`, and a Homeserver that breaks the rules of its
  Events feed or Event stream is reported with the new `ProtocolViolation`.
- A Stream consumer is given its users on each Run, not when it is built.
  `Watcher::stream(client, hs_pubkey)` takes no users, and `StreamConsumer::run(users)` takes
  them as pairs of User pubkey and Cursor, the shape and order of the `checkpoints` it
  returns. A user listed twice fails the Run with the new `WatcherError::DuplicateUser`, and a
  Run with no users returns `Ok`. `ConfigError::NoUsers` and `ConfigError::DuplicateUser` are
  removed.
- A Stream consumer's Run reports its failures per user and always returns every Checkpoint.
  `StreamConsumer::run` returns `Ok` where it failed with `WatcherError::Homeserver`,
  `Protocol` or `Handler`: a refused Read or a Handler error ends that user's Batch and the
  next user is read, and a Homeserver that cannot be read or a Protocol violation stops the
  Run. It fails only with `DuplicateUser` or `Panicked`. `StreamOutcome` is
  `StreamOutcome<E>`, generic over the Handler's error: it gains `failures` and `stopped`,
  loses `completed`, and no longer implements `Clone`, `PartialEq` and `Eq`. The new
  `StopReason` says why a Run stopped.
- `StreamOutcome::stopped` is `Option<(PublicKey, StopReason)>` instead of
  `Option<StopReason>`: it also names the User pubkey the Run stopped at, as `failures` does.
- `StreamOutcome` is `#[non_exhaustive]`: code outside the crate reads its fields, and can no
  longer build it with a struct literal or take it apart without `..`.
- A Stream consumer logs a user's failed Batch, and a Homeserver failure or Protocol violation
  that stops its Run, at `warn`, no longer at `error` as "Event processor failed": that line
  is logged only for a Run that returns `Err`, and a Stream consumer's Run now returns `Ok`
  for them. A Feed consumer's failed Run is still logged at `error`.
- A Handler panic no longer fails a Stream consumer's Run. `StreamConsumer::run` returns `Ok`
  with every Checkpoint where it failed with `WatcherError::Panicked`, and `stopped` names the
  user with the new `StopReason::Panicked`; that user stays at the last Event handled, and the
  users after them are not read. A panic outside the Handler still fails the Run with
  `WatcherError::Panicked`, and a Feed consumer's Run still fails on any panic.
- A Stream consumer's Run can have a Budget, set with `StreamConsumerBuilder::budget`, and
  stops with the new `StopReason::BudgetSpent` when it is spent with users left. A Run has no
  Budget unless one is set, and behaves as before. The shutdown signal now also stops a Run
  while a Read is in flight: the Read is dropped, and the user named with
  `StopReason::Shutdown` keeps the Cursor they were given. The new variant breaks no
  `match`, as `StopReason` is `#[non_exhaustive]`.
- Dropping the future of a Run aborts the Run's task, which used to go on reading and
  handing Events to the Handler. This holds for `FeedConsumer::run`, `StreamConsumer::run`,
  `Run::run`, `run_on_own_task` and `Cycle::run`. The Run's Checkpoints are lost, and a
  Handler call may now be cancelled between two awaits. Dropping `Cycle::run` aborts the task
  of the Turn's Run in progress and calls neither `record_turn` for that Turn nor
  `after_cycle`. The task ends the next time it has to wait, as `run_on_own_task`'s "Cancel
  safety" says: until then a task being polled goes on, and a Handler that never waits can be
  handed the rest of its Batch. A Run that ends on its own is not affected.
- `BuildError` is removed: `Cycle` has an associated `type Error`, returned by `build_run`,
  `homeservers` and `run`.
- `FeedConsumerBuilder::build` and `StreamConsumerBuilder::build` take no argument. The
  shutdown signal is set with the new, optional `shutdown(shutdown_rx)` on either builder; a
  Consumer built without one never stops a Run for shutdown, as one given a signal whose
  sender is gone already did.
- `HsErrorKind::from_sdk` and `HsErrorKind::from_reqwest` are no longer public, and
  `HsErrorKind::from_status` takes the status as a `u16` instead of `reqwest::StatusCode`, so
  no public signature names a `reqwest` type.
- `WatcherClient::mainnet()` and `testnet()` fail with `ClientError` instead of
  `pubky::Error`, and `PkdnsLookup::lookup_homeserver_record` with the crate's
  `PkdnsLookupError` instead of pkarr's. Neither names an SDK type: the SDK's error is
  reachable only as their `source()`. `PkdnsLookupError`'s message still keeps the SDK's
  wording and includes the source's text ("Failed to resolve the DHT record: …"), so logs that
  print it read as before.

## Dependencies

The Client takes a Homeserver pubkey and a User pubkey as a `pubky::PublicKey`. The crate
depends on the Pubky SDK, `reqwest`, `tokio`, `futures` and `tracing`, and brings no database,
no metrics and no configuration with it.
