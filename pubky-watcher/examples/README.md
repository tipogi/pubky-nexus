# pubky-watcher examples

Each example builds a `WatcherClient` for mainnet and reads the public staging Homeserver:

```text
ufibwbmed6jeq9k4p583go95wofakh9fwpp4k734trq79pd9u1uy
```

## `feed_consumer`

The quick path: a Feed consumer, built with `Watcher::feed` and given an `EventHandler`. It
makes five Runs over the Homeserver's Events feed (`/events/`), starting each from the
Checkpoint the one before returned, and reads each `PUT`'s Resource through `ResourceReader`.

```bash
cargo run -p pubky-watcher --example feed_consumer
```

## `stream_consumer`

Per User pubkey: a Stream consumer, built once with `Watcher::stream` and given a Budget. It
makes up to three Runs over the Event streams (`/events-stream`) of three User pubkeys on the
Homeserver, and runs again while a Checkpoint moves. Each Run returns one Checkpoint per User
pubkey, and they are the next Run's users: as they are, or rotated by `start_after` past the
user a stopped Run names. It prints each user whose Batch ended early, and the user a Run
stopped at, and why.

```bash
cargo run -p pubky-watcher --example stream_consumer
```

## `run_under_cycle`

The low-level path: an Indexer's own `Run`, built and run by a `Cycle` once per Turn. The Run
checks each Batch with the Protocol check `FeedBatch::closing_cursor` before it handles any
Event, and fails on a Protocol violation.

```bash
cargo run -p pubky-watcher --example run_under_cycle
```

## `stream_run_under_cycle`

The low-level path over Event streams: an Indexer's own `Run` under a `Cycle`, which reads
one Batch of the Event stream of each of three User pubkeys per Turn. The Run checks each
Batch with `check_stream_limit` and `check_stream_cursors` before it handles any Event, and
each Event with `check_stream_user_pubkey` before it handles it. Where the Stream consumer
would stop the Run, it goes on to the next user: it skips a Batch with a Protocol violation,
and ends one at an Event of another User pubkey, with the Events before it handled. Today's
`WatcherClient` cuts an Event stream at the limit, so with it `check_stream_limit` finds no
violation. The user's Cursor stays before the violation, so every later Turn stops at the
same place. A Read the Homeserver refused also ends only that user's Batch, as in the Stream
consumer, and the Run looks at the shutdown signal before each user's Read.

```bash
cargo run -p pubky-watcher --example stream_run_under_cycle
```
