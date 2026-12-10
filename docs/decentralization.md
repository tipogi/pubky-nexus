# Nexus and HS Decentralization — Configuration Reference

These are technical notes describing configuration fields related to Decentralization.

---

## 1. Background

Originally the watcher pointed at one primary HS and bulk-ingested all of
its events. With decentralization, Nexus still bulk-indexes the primary HS but
*also* indexes users hosted on other ("third-party") HSs on a per-user
basis, using each HS's user-events endpoint. A separate task resolves each user's
currently-published HS from PKDNS/DHT and records it as a
`(:User)-[:HOSTED_BY]->(:Homeserver)` edge, so the indexer knows which users to
pull from which HS.

These run as parallel tasks started in `NexusWatcher::start`, each driving one
runner; the sections below group each config field under the runner it drives:

- [Experiment: indexing from one pool of keys](#experiment-indexing-from-one-pool-of-keys)
- [Section 2: Bulk indexing of primary HS](#2-indexing-the-primary-hs-bulk)
- [Section 3: Key-based indexing of externally-hosted users](#3-indexing-externally-hosted-users-key-based)
- [Section 4: User → HS resolution](#4-user--hs-resolution)
- [Section 5: Event retry & backoff](#5-event-retry--backoff--watcherretry)
- [Section 6: Quick reference](#6-quick-reference)

---

## Experiment: indexing from one pool of keys

> **Experiment.** On this branch the watcher starts one indexing task, the `KeyPool`,
> in place of the two tasks of sections 2 and 3. Their code and config fields are
> left in place, unused: `primary_indexing`, `primary_user_concurrency`,
> `external_user_concurrency` and `external_hs_monitoring_interval_ms` are not read.

The watcher indexes **keys**, not homeservers. Each tick of the indexing task
(`primary_hs_monitoring_interval_ms`) is one **cycle**:

1. **Plan.** One graph read returns every user with a `HOSTED_BY` binding that is
   not stale, with the HS it is hosted on. Blacklisted HSs
   (`external_hs_pk_blacklist`) are left out, as are the HSs marked down
   (`hs_down_recheck_secs`), and so are the HSs past the first
   `monitored_homeservers_limit` in hosted-trust order. The primary HS is always
   selected and takes no slot of that limit. Each key's cursor on its HS is read
   from Redis. The keys the previous cycle left unfinished come first: those it
   never read, then those it cut short.
2. **Pool.** Each key is read on a task of its own, `key_pool_concurrency` keys in
   progress at once. A key starts when another one ends.
3. **A key's pass.** One `/events-stream` request to the key's HS, from the key's
   cursor, for at most `key_based_events_limit` events. With no events the pass
   ends there. With events it takes a write permit (`write_permits`), handles them
   in order and writes the cursor.
4. **End.** The cycle waits for every task and aborts none. It then writes the
   state of each HS that changed to the graph (`hs_down_recheck_secs`).

A key on the primary and a key on a third-party HS are read by the same code. Order
between two keys' events is not kept, on the primary either: a reply, tag or follow
handled before its target goes to the retry queue as a missing dependency. A key is
read only once Nexus knows it (key discovery, or `PUT /v0/ingest/{user_id}`), so a
new user of the primary nobody references is not indexed, and the moderator's tags
are read only if `moderation_id` is bound. The watcher warns at start when it is
not.

A cycle has one time budget of 8 minutes. Once it is spent no key starts, the keys
handling events finish the event they are on and write their cursor, and the next
cycle starts with the keys left. A spent budget is not a failure.

**A failing HS takes only its own keys out of the cycle.** An events request that
fails in transport, answers 5xx or exhausts its rate-limit retries, or an answer
whose events come out of cursor order, marks that key's HS down for the cycle:

- its keys that have not sent their request are skipped;
- its keys waiting for its answer are woken and dropped, which moves no cursor;
- its keys already handling fetched events finish. A `PUT` among them whose content
  the HS no longer serves fails as that one event and goes to the retry queue.

Keys of the other HSs go on. The keys skipped or dropped count as unfinished in the
cycle's log line. They are in no plan while the HS stays marked
(`hs_down_recheck_secs`), and once they are planned again they take their usual
place in the order, not the first. A `404` for one user backs that user off alone,
and a failed content fetch, an error of one event or a spent budget mark no HS. A
failure of Nexus's own Neo4j or Redis marks no HS either: it ends the cycle.

**A request with no answer does not hold the cycle.** A cycle waits for every key
before the next one starts. Once every other pass has ended and no key is left to
start, a key still waiting for its events answer after 10 s gives its request up:
it moves no cursor, it comes first in the next cycle, and its HS is not marked down,
since one hung request says little about an HS whose other keys answered. Without
it, the cycle would wait for the HTTP client's timeout
(`pubky_http_request_timeout_secs`, 300 s by default), and the timeout would mark
the HS down.

Each cycle logs one line, `Cycle ended`, with `keys_planned`, `keys_read`,
`keys_with_events`, `keys_skipped_down`, `keys_left_unanswered`, `keys_unfinished`,
`homeservers_marked_down`, `homeservers_came_back` and `duration_ms`. One more line
names a HS when it is marked down, and one when its mark is removed.

**A key's pass has a time limit of its own:** 5 minutes of handling its events,
counted from the moment the pass holds its write permit. The events request and the
waits before the permit are not in it. The limit is read between two events, never
before the first:

- past it the pass starts no further event, writes the cursor of the last event it
  handled and gives back its write permit and its place in the pool;
- the event in progress is never cut, so a key holds its permit for the limit plus
  one event;
- the events left are read in the next cycle, where the key takes its usual place
  in the order, not the first. It does not count as unfinished in the cycle's log
  line.

Nothing pauses such a key, and the cycle keeps its budget.

A warning with `action = "warn_slow_pass"` names a key whose events took more than
the limit to handle. Its fields are `user_id`, `homeserver`, `handling_secs`,
`limit_secs`, `events_fetched` and `outcome`: `LimitSpent` when the limit stopped
the pass, `Done` when its last event ended past the limit, `Failed` when the pass
ended on an error. A pass past its limit that a stop of the cycle also reached is
logged as `LimitSpent`, so `Partial` is rare in this line. It is logged once, when
the handling ends.

### `hs_down_recheck_secs`

> How long a HS the pool marked down stays out before its keys are planned again.

At the end of a cycle, each HS marked down in it gets `down_until`, now plus this
pause, on its `:Homeserver` node: a timestamp in milliseconds, absent while the HS
is up. While `down_until` is in the future the plan holds none of the HS's keys, so
a cycle spends no request and no cursor read on them, also after a restart of the
watcher. A node without the property is read as up, so existing nodes need nothing.

Once `down_until` has passed, the HS's keys are planned again:

- if the HS answers, the property is removed at the end of that cycle and its keys
  go on from their stored cursors;
- if it fails, it gets a new `down_until` for the same pause.

The pause does not grow and nothing probes a down HS: `hs_request_concurrency`
bounds how many requests a HS that is still down receives before it is marked
again. A cycle in which no HS changed state writes nothing to the graph.

One query lists the HSs marked down:

```cypher
MATCH (hs:Homeserver) WHERE hs.down_until > timestamp()
RETURN hs.id, hs.down_until
```

`down_until` is not indexed data: if it is lost, the HS is tried once and marked
again. It is a different fact from the `stale` flag of a `HOSTED_BY` binding, which
says the user's published record no longer names that HS; a HS that is offline
leaves that flag untouched.

*Tuning:* keep it well above `pubky_http_request_timeout_secs` (`300` by default):
a HS that hangs is only found down once a request times out. Larger → fewer
requests to a dead HS, slower to notice one coming back.

### `key_pool_concurrency`

> Keys the pool has in progress at once, over every HS.

At least `1`, validated at deserialize time. A key is in progress from the moment
its task starts until its events are handled and its cursor is stored. A key waiting
for its HS's place (`hs_request_concurrency`) or for a write permit keeps its place
in the pool.

### `hs_request_concurrency`

> `/events-stream` requests the pool keeps in flight on one HS, the primary
> included.

At least `1`, validated at deserialize time. A key holds its HS's place for its
request alone, not while its events are handled.

---

## 2. Indexing the primary HS (bulk)

The baseline, pre-decentralization path: the primary HS is indexed in *bulk* — all
of its events are pulled from the HS `/events` endpoint. Driven by `HsEventProcessorRunner`.

The primary HS is trusted, which implies a different event validation model.

### `homeserver`

> The single primary, prioritized HS. Its events are bulk-ingested.

It is explicitly *excluded* from the third-party (`KeyBasedEventProcessorRunner`)
list so it is never double-indexed (`hs_by_priority`). Changing this re-points
the entire primary-HS pipeline; the HS is persisted to the graph on startup
(`Homeserver::persist_if_unknown`).

### `primary_indexing`

> How the primary HS is read: `"batch"` (the default) or `"key"`.

`"batch"` is the bulk path this section describes. With `"key"` the primary-HS task
(`PrimaryKeyBasedRunner`) reads the primary as [section 3](#3-indexing-externally-hosted-users-key-based)
reads a third-party HS: one `/events-stream` request per user, each user under
their own cursor, `primary_user_concurrency` users at once. The primary keeps a
policy of its own:

- A run that spends its budget is **not** backed off: the next tick goes on with
  the users it left.
- A failed run backs the primary off for at most `primary_max_backoff_secs`,
  starting at `initial_backoff_secs` or at that maximum when it is shorter.
- It takes no slot of `monitored_homeservers_limit`, and the third-party loop
  keeps excluding it.

A read per key lists the users bound to the primary (`HOSTED_BY`), so a user is
read once Nexus knows their key (key discovery, or `PUT /v0/ingest/{user_id}`).
The batch feed reads every event the primary has; with `"key"`, a new user nobody
follows, tags, mentions or ingests is not indexed, and the moderator's tags are
read only if `moderation_id` is bound. The watcher warns at start when it is not.

*Switching to `"key"`:* no migration seeds the per-user cursors, so a user's cursor
on the primary starts at `0`, whatever the batch cursor reached, and every user of
the primary is read again from their first event. Handlers converge under that
replay, so the graph ends the same, but on the way:

- Old follows and tags notify again: a historic delete then put of the same
  follow or tag is handled as new.
- The line of every event is appended to the events list a second time, so
  `/v0/events` readers get the primary's history twice.
- A user late in the order waits for the pass to reach them before their new
  events are read.

The watcher logs a warning at start while the mode is `"key"`.

*Switching back to `"batch"`:* the batch cursor does not move while the mode is
`"key"`, so the batch read replays from the old batch cursor: every event since
the switch is handled again.

### `primary_user_concurrency`

> With `primary_indexing = "key"`: the users a run of the primary has in progress
> at once.

The primary's counterpart of `external_user_concurrency`, with the same rules: at
least `1`, each user's events handled in order, writers capped by `write_permits`.
Unused with `"batch"`.

### `primary_max_backoff_secs`

> With `primary_indexing = "key"`: the longest the primary HS is backed off after
> a failed run.

Short by default (`30`), because most users are on the primary: a third-party HS
may wait up to `max_backoff_secs`, the primary may not. Unused with `"batch"`,
where a failed run is tried again on the next tick.

### `events_limit`

> Maximum number of events fetched **per run** from the primary HS.

Validated at deserialize time (`deserialize_events_limit`): `0` is rejected, and
values above the max are rejected rather than clamped.

*Tuning:* higher → more throughput per tick but larger batches and longer
per-run latency. Lower → smoother but slower to drain a backlog.

### `primary_hs_monitoring_interval_ms`

> Scheduling interval[^1] for triggering runs of the **primary-HS** indexing runner
> (`HsEventProcessorRunner`).

*Tuning:* lower → fresher data, more load on HSs and DBs. Higher → less load,
more lag between an event being published and indexed.

---

## 3. Indexing externally-hosted users (key-based)

The core of decentralization. Driven by `KeyBasedEventProcessorRunner`, which
indexes users hosted on **third-party** HSs — any HS other than the primary
(also called "external" or "secondary"). For every monitored HS *except* the
primary, it pulls each hosted user's events per user from the HS `/events-stream`
endpoint (hence "key-based" — keyed on each user's pubky). Configured in
`KeyBasedEventProcessorRunner::new`.

### `monitored_homeservers_limit`

> Bounds the number of **third-party** HSs monitored.

`0` disables third-party-HS indexing; `1` monitors one third-party HS.

*Tuning:* each additional monitored HS adds HS requests (and, upstream, PKDNS
resolutions) per tick. Raise deliberately as the network of indexed HSs grows.

*Monitoring:* the runner exports two gauges on every external-HS run
(`external_hs_monitoring_interval_ms`):

| Metric | Type | Meaning |
| --- | --- | --- |
| `watcher.external_hs.monitored_limit` | gauge | The cap in force. |
| `watcher.external_hs.indexed` | gauge | External HSs the last run selected for indexing: the active HSs, minus the primary HS, blacklisted ones and ones in backoff, truncated to the limit. |

`indexed / monitored_limit` is the saturation ratio: it reaches `1` when the
eligible external HSs fill the cap, which is when the limit binds coverage. It
does not separate a set that exactly fills the cap from one truncated by it, so
treat `1` as "at capacity, raise the limit deliberately" rather than proof that
homeservers were dropped. Gauges keep their last value while the process is
alive, so a `monitored_homeservers_limit` of `0` exports a zero denominator.

### `external_hs_monitoring_interval_ms`

> Scheduling interval[^1] for this `KeyBasedEventProcessorRunner` (the external-HS
> monitoring task). Independent of `primary_hs_monitoring_interval_ms` so the two
> cadences can be tuned separately.

*Tuning:* lower → fresher data from external HSs, more load on them and the DBs.
Higher → less load, more lag. External-HS runs typically touch many users across
many HSs, so this is often set larger than `primary_hs_monitoring_interval_ms`.

### `key_based_events_limit`

> Maximum events **per user, per run** in a key-based run: when pulling from
> third-party HSs, and from the primary with `primary_indexing = "key"`. A run
> sends one request per user, so a user with more unread events is read further
> by the next run.

Validated at deserialize time (`deserialize_key_based_events_limit`).

*Why the ceiling is lower than `events_limit`:* this limit is *per user*, not
*per HS*. A run may touch many users across many HSs, so the per-user batch is
kept small to bound total work and per-HS request size.

### `external_user_concurrency`

> Users a run of the external loop has in progress at once on its homeserver.
> Each user is read by one `/events-stream` request, their events are handled,
> and their cursor is stored; then the next user starts.

At least `1`, validated at deserialize time. It is also the most requests the run
keeps in flight on the HS. Each user's events are handled one after the other, in
the order the HS sent them, whatever the value. A user with no new events touches
neither database. A user the HS answers `404` for is backed off alone.

*Tuning:* higher → a faster pass over a HS, more requests on it at once, and more
users written at once, up to `write_permits`. A user waiting for a write permit
still counts among the users in progress. When a run stops (shutdown, its budget,
an error that ends it), it starts no other user, drops the requests in flight and
lets the users handling events finish the one they are on. The users it left come
first in its next run: those it never read, then those it cut short.

### `write_permits`

> Writers the watcher's key-based runs and its retry processor have at once,
> however many runs are going. A user with new events holds one permit while their
> batch is handled, and the retry processor one per event.

At least `1`, validated at deserialize time. The batch read of the primary
(`primary_indexing = "batch"`) takes no permit, so it is outside this cap.

*Tuning:* a permit is a writer, not a database connection: one writer may hold
more than one connection at a time. Size it with the Neo4j pool in mind. That
pool has 16 connections, the neo4rs default, which Nexus does not change, and
`nexusd run` starts the API, the watcher and the jobs in one process, on that one
pool: writers that fill it leave API reads waiting. The Redis pool is separate,
and holds twice the CPU cores (the deadpool default).

### `initial_backoff_secs` / `max_backoff_secs` — offline-HS backoff

> Per-HS exponential backoff for third-party HSs found to be **offline/unreachable**
> (`HomeserverBackoff`). After a failure the HS is skipped for `initial_backoff_secs`;
> the skip interval doubles on each consecutive failure, capped at `max_backoff_secs`.
> A skipped HS does not count towards `monitored_homeservers_limit`, so the next
> eligible HS in priority order takes its slot.
> A run that spends its 8-minute budget counts as a failure too, so a homeserver whose
> pass keeps needing more than one budget is indexed about once per `max_backoff_secs`;
> a larger cap slows it further.

*Constraint:* `initial_backoff_secs` must not exceed `max_backoff_secs`
(`HomeserverBackoff::new`).

*Tuning:* larger initial/cap → fewer wasted requests to dead HSs, but slower to
notice one coming back. Smaller → faster recovery, more retry traffic.

> ⚠️ **Do not confuse these with `[watcher.retry].initial_backoff_secs` /
> `max_backoff_secs`.** Same names, different mechanism — see
> [Section 5](#5-event-retry--backoff--watcherretry).

### `external_hs_pk_blacklist` — HS public-key blacklist

> Configured in `[stack.net]`. List of third-party HS PKs from which new events
> are not being indexed, for as long as they are on this list. Consulted when
> indexing third-party HSs, and also checked when ingesting new users (e.g. via
> the Nexus REST API).

Each entry is parsed as a `PubkyId` at deserialize time, so an invalid pubky in
the list fails config load rather than being silently ignored
(`test_external_hs_pk_blacklist_rejects_invalid_pk`).

*Effect on existing data:* existing events from users pointing to a listed HS are
not affected. New users pointing to a listed HS will not be ingested.
Already-ingested users who now point to a blacklisted HS keep their old data;
only new events from the blacklisted HS are not indexed.

*Effect on dependencies:* events depending on a not-yet-ingested user hosted by a
blacklisted HS (a follow, a tag, a reply or repost referencing their posts) are
dropped rather than queued for retry, since the dependency cannot be ingested
while blacklisted. Removing the HS from the list later does not recover these
dropped events. Posts that merely mention such a user are still indexed; only the
mention relationship is not materialized.

---

## 4. User → HS resolution

Driven by `UserHsResolverRunner`. For each user it resolves the currently
published HS from PKDNS/DHT and persists/refreshes the
`(:User)-[:HOSTED_BY]->(:Homeserver)` edge with a `resolved_at` timestamp.
This is what tells the externally-hosted-user indexer
([Section 3](#3-indexing-externally-hosted-users-key-based)) which users
belong to which HS.

The edge also keeps the PKDNS record the mapping was last applied from:
`record`, the user's signed PKARR packet as hex, and `record_ts`, the packet's
timestamp in microseconds. The packet carries the key, the signature, the
timestamp and the encoded DNS records, so anyone can verify that the key holder
published it (`StoredRecord::verify` in nexus-common does). The record need
not back its edge: a mapping marked stale by a record keeps that record, which
names another homeserver than the edge points to, or none. A lookup that finds
no record leaves the stored one; the ingestor binds a newly seen user from the
record it resolved, so the edge carries it from the start. A packet whose
timestamp does not fit `record_ts`, a signed 64-bit integer, counts as no
record. pkarr reads a DHT item's `seq` as a `u64`, so an item signed with a
negative `seq` arrives with such a timestamp; its signature does not verify as a
pkarr packet, so it could not be kept as proof either.

### `hs_resolver_interval_ms`

> Scheduling interval[^1] for triggering runs of the resolver task.

**Independent** of `primary_hs_monitoring_interval_ms` and
`external_hs_monitoring_interval_ms` — resolution and indexing tick on separate clocks.

*Tuning:* lower → mappings react faster to users migrating HSs, more PKDNS/DHT
traffic. Higher → less traffic, slower to notice a user's HS change.

### `hs_resolver_ttl`

> Minimum age before a user's HS mapping is considered stale and eligible for
> re-resolution.

A user whose `HOSTED_BY.resolved_at` is newer than this TTL is **skipped** on a
resolver run, preventing redundant PKDNS lookups.

*Tuning:* lower → mappings stay fresher at the cost of far more PKDNS lookups.
Higher → cheaper, but Nexus may keep pulling a user's events from an HS they have
already left for up to ~`hs_resolver_ttl`.

### Record order

A bound user whose record names another homeserver, or none, keeps the mapping,
which is marked `stale`: the user is indexed nowhere until a record names the
stored homeserver again. The mapping is never switched.

A record older than the one the mapping was applied from, by its timestamp
against the edge's `record_ts`, is ignored: it is a replay or a lagging node's
answer and changes nothing, whatever it names. The same record seen again is
applied again. No record at all says nothing: the mapping, its flag and its
record stand and only `resolved_at` moves.

### Monitoring stale mappings

When a user's record names another homeserver or none, the resolver marks the
`HOSTED_BY` edge `stale` and the watcher **stops indexing that user** until a
record names the stored homeserver again. A resolution outage (DHT/relay
unreachable, PKARR records not resolvable) marks nothing: a lookup that finds no
record leaves the mapping as it is, and shows up as `unresolved` resolutions on
active mappings for as long as it lasts. The resolver exports these metrics to
catch both:

| Metric | Type | Meaning |
| --- | --- | --- |
| `nexus.task.hs-resolver.resolutions` | counter, labels `outcome`, `mapping` | One per user the resolver handled. `outcome`: `resolved` (PKDNS returned a HS), `unresolved` (PKDNS returned none; on pubky 0.9.3 DHT and relay failures also surface this way), `error` (the lookup failed: a transport error on pubky 0.10+, or an answer signed by another key, refused on any version; or the graph read/update failed). `mapping`: the stored mapping's state before the resolution, `unbound` / `active` / `stale`, or `unknown` when a graph read or write failed (a Neo4j problem, also visible via `neo4j.query.errors`; deliberately outside the `mapping="active"` onset ratio). |
| `nexus.task.hs-resolver.marked_stale` | counter, label `reason` | Users whose mapping flipped from active to stale. `unresolved`: a record the key holder signed names no homeserver. `hs_changed`: it names a different HS. Already-stale users are not counted again. |
| `nexus.task.hs-resolver.ignored_older_record` | counter | PKDNS records older than the one the mapping was applied from: replays or lagging answers, never applied. A steady trickle is normal on a DHT; a burst points at a node or relay serving old packets. |
| `nexus.task.hs-resolver.mapped_users` | gauge | Users with a `HOSTED_BY` mapping, deleted ones included. Recorded on the first run after startup, then refreshed after every run that processed users. |
| `nexus.task.hs-resolver.stale_users` | gauge | Subset of `mapped_users` whose mapping is currently stale. |
| `nexus.task.hs-resolver.heartbeat_timestamp` | gauge, unit `s` | Unix time of the resolver's most recent progress: a user handled or a run finished. |

Prometheus alerting rules for these metrics live in
[`docker/otel/alerts.yaml`](../docker/otel/alerts.yaml), loaded by the local
observability stack (metric names as translated by the Prometheus exporter;
under SigNoz drop the `_total` / `_seconds` suffixes):

- `NexusHsResolverUnresolvedRatio` — most previously-active mappings the
  resolver touched recently could not be resolved. Scoped to `mapping="active"`
  because unbound users with no published record are re-resolved on every tick
  and would otherwise dominate the ratio. Active mappings stay active through
  an outage and count as `unresolved` on every visit, so the alert holds for as
  long as the outage lasts and clears as PKDNS recovers.
- `NexusHsResolverStaleRatio` — a meaningful share of mapped users is not being
  indexed because their records name another homeserver or none; an outage
  does not move it. Clears only as stale users are re-resolved, up to
  `hs_resolver_ttl` after their records name the stored homeserver again.
- `NexusHsResolverSilent` — no resolver progress. Gauges keep exporting their
  last value while the process is alive, so only the heartbeat reveals a task
  that hangs or stops ticking; the `absent` half covers a dead process. The
  threshold assumes the default `hs_resolver_interval_ms`; scale it if you
  raise the interval.

The two ratio alerts carry an absolute floor, so they need no retuning as the
user base grows and stay quiet on tiny deployments.

A burst of `marked_stale`, with either reason, is users changing their records,
never an outage, and is worth a lower-severity notification.

---

## 5. Event retry & backoff — `[watcher.retry]`

Cross-cutting: applies to **all** indexing, driven by `RetryProcessor`. Backoff
parameters and retry limits are selected per error via
`EventRetryConfig::get_backoff_params` / `get_max_retries_for_err`: *transient*
errors and *missing-dependency* errors use separate values.

### `max_retries` / `max_dependency_retries` — retry limits

> Maximum retry attempts before an event is dead-lettered. `max_retries` applies to
> **transient** errors; `max_dependency_retries` applies to `MissingDependency`.

`max_dependency_retries` is higher than `max_retries` because it is a safety net
for HSs that disappear silently (content gone, no DEL event) — the missing
dependency may still arrive, so it is worth polling for longer.

### `initial_backoff_secs` / `max_backoff_secs` — transient-error backoff

> Exponential backoff for re-trying an **individual event** that hit a **transient**
> processing error: `initial_backoff_secs` is the base delay, doubling on each
> attempt, capped at `max_backoff_secs`.

### `initial_missing_dep_backoff_secs` / `max_missing_dep_backoff_secs` — missing-dependency backoff

> Exponential backoff for polling a `MissingDependency`: `initial_missing_dep_backoff_secs`
> is the base delay, doubling on each attempt, capped at `max_missing_dep_backoff_secs`.

Kept separate from the transient-error backoff above because a missing dependency
is waited-on rather than retried-against — it starts slower (`60` s vs `10` s) to
avoid hammering an HS for content that may not exist yet.

> ⚠️ **Two distinct "backoff" systems — do not conflate them:**
>
> - **`[watcher].initial_backoff_secs` / `max_backoff_secs`**
>   ([Section 3](#3-indexing-externally-hosted-users-key-based)) — skips
>   an **entire HS** found to be **offline/unreachable**, or whose run spent its 8-minute
>   budget: a homeserver whose pass keeps needing more than one budget is indexed about
>   once per `max_backoff_secs`, and a larger cap slows it further.
> - **`[watcher.retry].initial_backoff_secs` / `max_backoff_secs`** — retries an
>   **individual event** that hit a **transient processing error**.
>
> They share field names but operate at different granularities (HS vs. event)
> and on different triggers (unreachable vs. transient failure).

---

## 6. Quick reference

| Field | TOML path | Type | Default |
|---|---|---|---|
| `homeserver` | `[watcher]` | `PubkyId` | Synonym HS |
| `key_pool_concurrency` | `[watcher]` | `u16` | `32` |
| `hs_request_concurrency` | `[watcher]` | `u16` | `10` |
| `hs_down_recheck_secs` | `[watcher]` | `u64` s | `600` |
| `primary_indexing` | `[watcher]` | `"batch"` \| `"key"` | `"batch"` |
| `primary_user_concurrency` | `[watcher]` | `u16` | `10` |
| `primary_max_backoff_secs` | `[watcher]` | `u64` s | `30` |
| `events_limit` | `[watcher]` | `u16` | `50` (max `1000`; code default `1000`) |
| `primary_hs_monitoring_interval_ms` | `[watcher]` | `u64` ms | `5000` |
| `external_hs_monitoring_interval_ms` | `[watcher]` | `u64` ms | `5000` |
| `monitored_homeservers_limit` | `[watcher]` | `usize` | `50` |
| `key_based_events_limit` | `[watcher]` | `u16` | `50` (max `100`) |
| `external_user_concurrency` | `[watcher]` | `u16` | `4` |
| `write_permits` | `[watcher]` | `u16` | `8` |
| `initial_backoff_secs` | `[watcher]` | `u64` s | `60` |
| `max_backoff_secs` | `[watcher]` | `u64` s | `3600` |
| `hs_resolver_interval_ms` | `[watcher]` | `u64` ms | `10000` |
| `hs_resolver_ttl` | `[watcher]` | `u64` ms | `3_600_000` |
| `max_retries` | `[watcher.retry]` | `u32` | `10` |
| `max_dependency_retries` | `[watcher.retry]` | `u32` | `50` |
| `initial_backoff_secs` | `[watcher.retry]` | `u64` s | `10` |
| `max_backoff_secs` | `[watcher.retry]` | `u64` s | `3600` |
| `initial_missing_dep_backoff_secs` | `[watcher.retry]` | `u64` s | `60` |
| `max_missing_dep_backoff_secs` | `[watcher.retry]` | `u64` s | `3600` |
| `external_hs_pk_blacklist` | `[stack.net]` | `Vec<PubkyId>` | `[]` |


[^1]: This is the *interval* at which runs are *triggered*, not a sleep duration
that starts only after a run finishes. If a run takes longer than the interval,
the next run starts right after it returns.
