# Turso / libSQL: concurrency & embedded replicas (MQLITE-4)

This guide documents the v0.4.4 release target on `main` (including four-tier
write admission, `503 unavailable` / `ErrUnavailable` classification, 1-RTT
fast paths, write-group coalescing, bounded remote Peek-Lock batching, and
per-member expired-lease isolation in the managed Go `Receiver`). Use the
[v0.4.4 Turso guide](https://github.com/mqlitehq/mqlite/blob/v0.4.4/docs/turso.md)
for the v0.4.4 snapshot once tagged, the
[v0.4.3 Turso guide](https://github.com/mqlitehq/mqlite/blob/v0.4.3/docs/turso.md)
for an installed v0.4.3 broker, or the
[v0.4.2 Turso guide](https://github.com/mqlitehq/mqlite/blob/v0.4.2/docs/turso.md)
for v0.4.2; see [CHANGELOG.md](../CHANGELOG.md) for version-specific changes.

MQLite runs the same engine on a local SQLite file or a remote
[Turso](https://turso.tech)/libSQL database — set `MQLITE_DB=libsql://<db>.turso.io`
(+ `MQLITE_DB_AUTH_TOKEN`). The remote path is **CGO-free**: it speaks Hrana over
HTTP via `libsql-client-go`, so the single static binary still has no native deps.
This note records how concurrency is handled and why embedded replicas are *not*
used.

## Backend parity contract

Storage selection is a deployment detail, not a second API mode. Given the same
committed state, broker time and request, local SQLite and remote Turso/libSQL
MUST produce the same successful result, validation outcome, message/resource
state transition and logical sentinel error. The HTTP status/code mapping and Go
SDK `errors.Is` behavior therefore do not change when an operator changes the
broker's database DSN. In particular, scheduling, delivery counts, settlement,
ordering, deduplication, topic fan-out, deletion and TTL use one engine contract.

This is parity of deterministic queue behavior, not a claim that a local file and
a network service have identical failure or performance envelopes. The documented
differences are operational or failure-boundary concerns:

- latency, throughput and temporary availability caused by the remote round trip;
- remote transport/storage failures, including `ErrOutcomeUnknown` when a write
  may have committed but its acknowledgement was lost;
- retry and cancellation mechanics during a storage fault — notably, a remote
  transactional-outbox callback may run more than once and must keep its effects
  transaction-bound;
- deployment and maintenance controls: the local file lock, SQLite synchronous
  mode, file-size accounting and compaction have no identical remote operation;
  Turso still requires one logical MQLite owner but cannot use that local OS lock;
  and
- explicitly operational observation fields such as backend identity and
  connection-pool data.

Those differences MUST NOT silently change a successful operation's queue
semantics or turn a documented logical error into a backend-specific one. The
hermetic suite locks the shared engine and error mappings on every PR; the
credentials-gated nightly suite compares representative lifecycle, concurrency,
settlement, access-key and TTL contracts with a real Turso database.

## Concurrency model

MQLite has a **single logical owner** in both modes: each database has exactly one
active MQLite broker or embedded `Engine`. Replace that owner stop-then-start after
confirming the old process has exited. Do not use rolling overlap against the same
database. What differs between storage modes is the connection pool:

| | local file / `:memory:` | `libsql://` (HTTP Hrana) | `ws://` / `wss://` |
|---|---|---|---|
| write ownership | 1 connection = local writer (file lock, MQLITE-6) | one broker owns a 4-connection pool; Turso serializes commits | same remote ownership |
| writer pool | MaxOpen=1, MaxIdle=1 | MaxOpen=4, MaxIdle=0 | MaxOpen=4, MaxIdle=2 |
| observation | file: 1 read-only connection; `:memory:`: writer connection | provider-backed pool | provider-backed pool |
| lifecycle | ConnMaxLifetime=0 | one logical Hrana connection per `database/sql` lease | IdleTime=3s, Lifetime=55s |
| physical reuse | SQLite connection stays open | `http.DefaultTransport` still reuses TCP/TLS connections | the WebSocket itself is pooled |

A small remote pool is safe within that one MQLite process because the Turso
primary serializes writes across its connections; this does not make two brokers
or embedded `Engine` instances safe. In v0.4.4+ (not present in v0.4.3),
mutations inside one remote `Engine` are admitted through a four-tier bounded
single-writer FIFO (`renew > urgent > normal > background`, default waiter cap
`1024`) so concurrent callers do not collide with each other on `SQLITE_BUSY`
across HTTP round trips while ordinary read snapshots (`Peek`, `Stats`,
`Observe`, `ListSubscriptionsWithOptions`, and read-only empty-queue/maintenance
probes) stay off the write queue on the remaining pool connections. Over
`libsql://` (HTTP Hrana) in v0.4.4+:

- **Idle maintenance and empty `Receive` polls** (including managed `Receiver`
  polls with `AttemptID`) run an indexed read-only storage probe first and
  acquire no write permit when nothing is due or claimable.
- **Single-operation 1-RTT write fast paths** execute fenced single-statement
  `INSERT ... SELECT ... RETURNING` for direct-queue and topic `SendOne` /
  `Schedule` (covering single- and multi-subscription fan-out up to `32` active
  subscriptions with non-time-dependent filters, per-subscription TTL ceilings,
  and ordering modes), 1-RTT read-only roster fences for 0-match filtered topic
  publishes (zero write permits), per-address singleflight read-pool route
  warm-up for cold bursts, 1-RTT transactional Hrana batches for single-target
  `dedup_window_ms > 0` sends and `Complete`, and 1-RTT fenced
  `UPDATE ... RETURNING` for single-message `PeekLock` claims; any cached
  metadata or roster drift returns zero rows and falls back cleanly to `inTx`.
- **Bounded remote Peek-Lock batch `Receive`** (with or without
  `receive_attempt_id`, both send-first and parked notification wakeups):
  keep the client RPC, storage read probe, storage write batch, and wake branch
  distinct:
  - One client `Receive` request for `max_messages == 1` (or `strict_fifo`)
    waking from a local notification attempts the 1-RTT storage write directly
    without an extra read probe; if another consumer won the message, it probes
    the read pool and re-parks without opening a write transaction.
  - One client `Receive` request for `max_messages >= 2` (whether send-first or
    waking from a notification) runs one read-only storage probe to count
    claimable active messages and check any live `receive_attempt_id`, followed
    by one transactional Hrana write batch claiming up to `min(max_messages,
    active_count, 16)` messages (within the worst-case response-size budget) in
    a single storage write round trip — at most two storage round trips total
    after wakeup.
  - Requests with `max_messages > 16` (`max_messages` allows up to 256) return
    at most 16 messages per remote Peek-Lock round trip instead of falling back
    to an `O(max * RTT)` interactive transaction that stalls the remote writer
    and can expire early leases before returning; callers loop for remaining
    messages. Existing Peek-Lock `receive_attempt_id` retries also use a single
    remote write round trip after the read probe (concurrent retries sharing the
    same `(queue, receive_attempt_id)` coalesce behind one leader write and
    verify/replay the live batch in parallel on the read pool): while every saved
    lease is still validly owned at return time, that round trip replays the
    exact original tokens and deadlines (or the live renewed deadline if a `Renew`
    already extended past the original deadline) without claiming new work; once
    any saved lease expires (including across the storage round trip itself),
    settles, or loses ownership, it atomically clears the stale attempt row
    (leaving any other still-live leases untouched) and claims a fresh bounded
    batch (up to 16) under the same `receive_attempt_id`. Remote `ReceiveDeferred`
    (`Pick`) likewise locks up to 16 unique positive sequence numbers in one
    transactional Hrana pipeline round trip instead of per-message sequential
    transactions. Before returning any Peek-Lock response (engine or HTTP `200`),
    the broker verifies every returned `locked_until_ms` is strictly greater than
    the current broker clock / `X-Mqlite-Server-Time-Ms`: if only a subset of a
    committed batch expired, it preserves and returns the still-live members and
    runs a best-effort atomic CAS revert (`WHERE state='locked' AND lock_token=?`)
    on freshly minted unreturned expired tokens; if all freshly committed leases
    expired before return, it runs that same CAS revert and returns
    `ErrOutcomeUnknown` (`503 outcome_unknown`) on remote stores or `500 internal`
    on local stores — never `ErrUnavailable` (`503 unavailable`), which remains
    strictly reserved for provably uncommitted writes. Only a lowered response-size budget
    too small for two worst-case messages, a `ReceiveAndDelete` call, or a
    legacy/fallback replay uses the interactive transactional path (and any
    fallback that clears a stale Peek-Lock attempt re-enters the bounded 1-RTT
    claim path rather than running an `O(max * RTT)` interactive loop).
- **Pending write-group coalescing** merges compatible queued `RenewBatch` calls
  and queued fenced `SendOne` / `Schedule` calls — including direct queues,
  single/multi-subscription topic fan-out, and dedup-enabled sends — as
  independent `execute` or transactional `batch` operations plus inline `close`
  in one `/v2/pipeline` POST, with zero delay when the writer is idle and
  per-caller error, dedup-conflict, and cancellation isolation. Within the
  bounded pipeline window, remote send latency and write round trips stay
  sub-linear with concurrency rather than scaling as `O(N * RTT)`.
- **Backpressure and confirmed pre-COMMIT contention** (v0.4.4+)
  surface as `ErrUnavailable` (HTTP `503 unavailable` with `Retry-After: 1`),
  distinct from `ErrOutcomeUnknown` (HTTP `503 outcome_unknown` when a write may
  have committed).
- **Auto-renew pressure and final-attempt expiry under sustained high RTT:**
  when measured RTT approaches or exceeds half of the remaining lock duration,
  managed `Receiver` auto-renew schedules the next renewal immediately
  (`delay == 0`) to preserve lease ownership. That self-throttles each
  individual message to at most `1/RTT` and returns to ~1/3-lease pacing as soon
  as RTT recovers, but throttling is **per-message**: `N` concurrent in-flight
  messages on a short lease can still generate up to `N/RTT` renewal requests
  against the single remote writer (partially mitigated by `RenewBatch`
  coalescing, with no global client-side renewal rate cap). If a delivery's
  lease expires in transit or before handler dispatch / initial confirmation
  completes, the managed `Receiver` drops that expired member rather than
  running the handler with an expired lock; on a queue with `MaxDeliveryCount=1`
  (or on a message's final delivery attempt), that expired attempt can therefore
  move to the DLQ without executing the handler. On remote Turso/libSQL
  deployments, keep `LockDuration` comfortably above peak expected RTT (for
  example `10–30 s` rather than the `1 s` minimum).

On `libsql://`, a lease is one ordinary
operation or one complete transaction. Returning the lease discards its logical
Hrana connection before it can enter an idle slot or be handed directly to a
waiting caller; this does **not** tear down the shared HTTP transport or its
TCP/TLS keep-alive connections. Each broker process shares its expensive all-queue
observation query for about 10 seconds on both local and remote backends; separate
brokers do not share that cache. Per-queue `Stats` and each observation's
lightweight storage probe still use the backend shown above.

## Connection resilience (the remote hardening)

An HTTP Hrana response can succeed with a null baton, which means the server has
closed that logical stream. The pinned `libsql-client-go` records the closed state
but does not implement `driver.Validator`. Without the MQLite adapter,
`database/sql` can therefore put a known-closed connection in an idle slot or hand
it directly to a waiting caller; the next operation then fails locally with a
wrapped `driver.ErrBadConn` (`"stream is closed: driver: bad connection"`) before
making an HTTP request. An explicit `*sql.Conn` also cannot exchange its pinned
driver connection underneath the caller.

MQLite prevents that stale handoff for `libsql://`: its compatibility adapter
marks every logical connection invalid when the `database/sql` lease ends. A
transaction remains one uninterrupted lease through commit or rollback. This is
a connection-validity rule, not broader retry, caching or singleflight; physical
HTTP/TLS reuse remains owned by Go's shared transport. Normal failure handling is
still bounded as follows:

- **Bounded retry on transient errors only** — `maxConnAttempts = 6`.
- **Reads retry on any transport drop.** `retryable = remote && (isConnErr || isBusyErr)`
  gates `query`/`queryRowScan`: a read is idempotent, so replaying it on a fresh pooled
  connection is always safe. `isConnErr` spans the whole transport-failure family —
  `driver.ErrBadConn`, a closed Hrana stream, and their siblings `EOF` / `broken pipe` /
  `i/o timeout` (behind a proxy like Fly a dropped connection reads as `EOF`, not `RST`).
- **Writes retry only when the statement provably never applied.** A pre-dispatch
  `driver.ErrBadConn` or a definite typed `SQLITE_BUSY` rejection permits a bounded
  retry. The error must identify one provider failure, with no ambiguous HTTP status
  or caller cancellation. An error body mentioning Busy alone cannot establish
  rejection. See [remote HTTP failure and write replay boundaries](#remote-http-failure-and-write-replay-boundaries).
  The retry is bounded by `maxConnAttempts`; exhaustion is returned to the caller.
  The `busy_timeout(5000)` DSN pragma belongs to local modernc SQLite connections
  and does not apply to Turso/libSQL.
- **A lost write acknowledgement is _outcome-unknown_, not retried** (MQLITE-59). Any
  other transport drop on a write/commit — the primary may have durably committed before
  the ack was lost — surfaces as `ErrOutcomeUnknown` (HTTP `503 outcome_unknown`) instead
  of being blindly replayed into a double-insert. The caller reconciles by
  `message_id`/dedup before retrying; transparent recovery would need durable per-op
  idempotency, which is deferred. **`errors.Is(err, mqlite.ErrOutcomeUnknown)` works in
  both embedded and client mode.**
- **Never retry a logical storage error.** A constraint violation or `no such table`
  is final inside the engine. At the HTTP client boundary, lifecycle deletion is
  more conservative: every HTTP 5xx is `ErrOutcomeUnknown`, because a gateway can
  synthesize that response after the broker committed and its acknowledgement was
  lost. Local stores never retry at all (a single conn is the single writer).

> **Transport caveat.** The outcome-unknown guarantee holds for the documented remote
> transport `libsql://` (Hrana-over-HTTP). The `ws://`/`wss://` transports can wrap a
> response-read failure as `ErrBadConn`, under which a lost commit ack *would* be
> replayed — prefer `libsql://` for at-least-once remote writes.

The null-baton, idle-pool, direct-waiter, authentication and transaction-lease
contracts are tested hermetically by
`TestHranaClosedStreamIsDiscardedBeforeFreshReuse` and
`TestHranaTransactionKeepsOneLease`. The classifier is pinned by
`TestIsConnErr` / `TestRetryableWrite` / `TestRetryableAndAttempts` in
`engine/storage_test.go`, and broker→SDK propagation by `TestFailOutcomeUnknown`
(server) + `TestRemoteOutcomeUnknownPropagates` (root), so the retry contract can't
silently drift without credentials.

Ordinary and AttemptID `Receive` transactions issue their fenced
`UPDATE messages ... RETURNING` before reading queue or receive-attempt metadata.
This avoids upgrading a deferred read snapshot after another pooled connection has
committed a write. The first update also verifies the queue lifecycle, absolute
subscription expiry and claim-relevant cached configuration. If it returns no row,
the same write transaction reads current metadata to distinguish an empty queue,
deletion/expiry, stale configuration and an AttemptID replay. Batch continuation
then uses the smaller indexed claim statement.

This write-first shape addresses claim transactions in one broker or embedded
`Engine`. Remote retries remain bounded, other operations may still surface
`SQLITE_BUSY`, and the change does not make overlapping brokers against one database
safe.

## Remote transaction cancellation

For HTTP Hrana transactions, COMMIT uses the original transaction context,
including its cancellation and deadline (MQLITE-163). Supply a deadline when a
bounded commit wait is required; a background context adds no request timeout.
Cancellation detected before COMMIT execution starts sends no COMMIT, attempts
rollback, and returns the original caller error. Once execution starts, an
interruption without confirmation remains `ErrOutcomeUnknown`, even when the
provider may not have applied it. The engine must not replay that transaction as
though cancellation proved it had no effect. A confirmed commit remains successful
even if cancellation arrives at the same time as its acknowledgement.

ROLLBACK uses an independent five-second request context, so canceling the caller
does not skip cleanup. This cleanup is synchronous: an operation can include that
interval, and `Engine.Close` waits for its admitted operation to finish. A callback
error or known pre-COMMIT caller cancellation remains the primary error if cleanup
also fails or times out; neither that primary error nor a cleanup timeout confirms
that the provider rolled back. Detached stream-close requests still follow their
separate best-effort budget below. Local SQLite cancellation protection and the
WebSocket driver are unchanged.

At shutdown, `Engine.Close` first refuses new database operations and wakes parked
receivers. It gives already-admitted operations up to five seconds to acknowledge
before canceling background maintenance. This avoids interrupting a healthy
in-flight COMMIT solely because shutdown began. If that opportunity expires, an
interrupted unacknowledged commit still remains `ErrOutcomeUnknown`; shutdown
does not confirm rollback or make replay safe. The five seconds is separate from
the ROLLBACK cleanup budget and is not a total shutdown deadline: Close still joins
admitted foreground work and background cleanup.
This drains engine-admitted SQL operations, not application message handlers;
stop and join application consumers separately.

The terminal-request contracts are covered by
`TestHranaCommitHonorsTransactionContext`,
`TestHranaCancellationBeforeDriverCommitRemainsNotStarted`,
`TestHranaRollbackHasIndependentCleanupDeadline`, and
`TestHranaLostCommitReplyRemainsOutcomeUnknown` in `engine/storage_test.go`.

## Bounded HTTP stream cleanup

MQLite carries the pinned driver's HTTP v2 compatibility code internally, with a
narrow stream-cleanup patch (MQLITE-164). Its source revision, license and local
changes are recorded in `internal/libsqlcompat/NOTICE` and `UPSTREAM.json`. The
original pure-Go parser, HTTP client and TCP/TLS transport reuse are retained;
normal SQL and transport reuse are retained. The separate acknowledgement
checks below reject damaged replies without adding requests or replaying
ambiguous writes.

Stream cleanup is asynchronous and best effort. Each opened database handle has a fixed cap of
16 active cleanup requests, each with a five-second deadline created before the
cleanup goroutine starts. There is no cleanup queue. A saturated cap skips that
cleanup request rather than holding a SQL lease while waiting
for a cleanup slot. Completed cleanup workers report observed saturation with
one fixed warning at most per handle; logging is also best effort and never
runs on the foreground return path. Normal operations do
not wait for an extra cleanup round trip.

The deadline bounds the client's request, not the provider's resource lifetime.
Unconfirmed streams may remain allocated until the provider reclaims them under
its own expiration policy; no fixed provider timeout is assumed. Neither the
client deadline nor `Engine.Close` confirms remote resource release or transaction
rollback. An acknowledged commit stays successful, and a lost commit
acknowledgement remains outcome-unknown. This does not add synchronous cleanup
draining to `Close` or change the WebSocket and local SQLite paths.

## Embedded replicas — evaluated, not adopted

Turso embedded replicas keep a **local libSQL file that syncs from the remote
primary**: reads hit the local copy, writes go to the primary and sync back. They
are a big win for read-heavy, geo-distributed *read* workloads. They are the wrong
fit for MQLite, for two independent reasons:

1. **Async sync breaks queue consistency.** A queue's reads (`claim`, `peek`) run
   against the *same* rows it just wrote and need read-after-write consistency: a
   claim must see its own state change atomically. A replica that lags the primary
   by even a sync interval could re-hand-out an already-claimed message or hide a
   just-enqueued one — exactly the correctness the Peek-Lock model exists to
   prevent. The broker is the single logical owner, so it gains nothing from a read
   replica of its own writes.
2. **They require CGO.** Embedded replicas live in the native `go-libsql` binding,
   not the pure-Go `libsql-client-go` Hrana client MQLite uses. Adopting them would
   reintroduce CGO and cross-compilation pain — abandoning the CGO-free,
   single-static-binary goal that defines this project.

**For HA / geo-distribution:** co-locate the broker next to its Turso primary
(low-latency Hrana), or run independent broker + DB pairs per region. Revisit this
decision only when a maintained pure-Go driver satisfies synchronous
read-your-writes semantics, the Go 1.21 floor and every supported release target.

## Validation status

```
hermetic (always, in CI)     engine/storage_test.go    conn-error retry classifier,
                                                       sub-linear concurrency scaling,
                                                       local-vs-HTTP-Hrana semantic parity
live  (creds-gated, nightly) engine/turso_test.go      full lifecycle & multi-sub fan-out vs real Turso
```

Run the live suite only against a dedicated, disposable test database. `TestMain`
drops every MQLite-managed table before the selected tests begin, including when
`-run` selects one test, so the reset requires an explicit confirmation:

```sh
MQLITE_TEST_DB=libsql://<db>.turso.io MQLITE_TEST_DB_AUTH_TOKEN=<jwt> \
  MQLITE_TEST_DB_RESET_CONFIRM=1 \
  go test ./engine -run TestTurso -v
```

Without `MQLITE_TEST_DB` the live tests skip; the hermetic classifier test always
runs.

## Remote HTTP failure and write replay boundaries

A transient HTTP response or a body mentioning `SQLITE_BUSY` does not prove
that a preceding write failed. The provider or an intermediary can lose the
success acknowledgement after the database committed. An issued standalone
write or COMMIT with such an ambiguous response returns `ErrOutcomeUnknown` and
is not transparently replayed. Reconcile the effect before retrying.

Reads and transactions that have not attempted COMMIT retain bounded retries
for recognized transient errors. A proven pre-execution `driver.ErrBadConn` or
typed SQLite busy rejection remains distinct from arbitrary provider text.
`RenewBatch` uses the same issued-write rules for its `UPDATE RETURNING`,
including response scanning and interrupted acknowledgements. Before SQL is
issued, cancellation while waiting for pool capacity stays the original caller
context error. Request budgets, the remote pool and local single-writer behavior
are unchanged. These boundaries do not add Rust-preview backend support.

The engine manages BEGIN, COMMIT and ROLLBACK in a transaction callback. Do not
issue transaction-control SQL or take over those boundaries through
`EngineTx.SQL()`; doing so bypasses its rollback and retry guarantees.

Non-200 HTTP response statuses are preserved internally even when a provider
error-body fallback omits the numeric status. A transient status received after
a write was issued does not prove rejection; the operation returns
`ErrOutcomeUnknown` without replay.

## Malformed remote SQL acknowledgements

The HTTP Hrana compatibility layer checks pipeline result counts and types,
statement result fields, row widths and value representations, and the actual
conditions of batch steps before accepting success. It preserves valid
conditional skips, explicit SQL errors, SQL NULL and matching close replies.

Missing or malformed success data cannot confirm a write. After an issued
standalone write or COMMIT it is `ErrOutcomeUnknown`, without transparent replay;
reconcile its actual effect before retrying. Ordinary reads retain distinct
protocol errors and bounded retries for interrupted network reads. These checks
add no requests, do not change the pinned driver or cleanup budgets, and do not
extend backend support beyond the verified scope.
