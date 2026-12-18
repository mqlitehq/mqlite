# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

mqlite is a small, **pure-Go (no CGO)** message queue with Azure Service Bus–style
semantics (Peek-Lock, retries, DLQ, scheduling, dedup, GroupID ordering, topics)
over a single SQLite file or a remote Turso/libSQL database. The same engine runs
either **embedded in-process** (like goqite) or as a **network broker**.

## Purpose & design priorities

mqlite aims to be **the smallest reliable queue you can drop into a system** — and
to stay friendly to both humans and AI agents. Priorities, in order:

1. **Lightweight & embeddable.** One pure-Go binary over one SQLite file (or a
   remote Turso DB). No broker cluster, no sidecar, no CGO. Embed it in-process or
   run it as a broker; move storage from `:memory:` to replicated Turso without
   touching app code.
2. **Reliable under concurrency.** At-least-once with fencing tokens, single-broker
   crash recovery, idempotent send/receive/settle, and O(log n) claims on a deep
   backlog — built to take high enqueue/dequeue throughput without losing durably
   committed work. Delivery can repeat, so handlers must be idempotent.
3. **Simple, unambiguous interface.** Every operation is one HTTP POST with a JSON
   body — curl-able and easy for an LLM/agent to drive — with exactly one
   settlement verb per outcome and no aliased calls.
4. **Service Bus flavor, not a clone.** Peek-Lock, `GroupID` sessions, DLQ,
   scheduling and dedup feel familiar if you know Azure Service Bus, but the API is
   its own idiomatic-Go shape.

Target: everyday queueing (background jobs, transactional outbox, topic fan-out,
rate-limited pipelines), not Kafka-scale streaming. When a design choice is unclear,
prefer the option that keeps it **lightweight, simple, and correct under
concurrency** over the one that adds machinery.

## Language

**English is the project language.** All code, comments, identifiers, commit
messages, PR titles/descriptions, docs, and GitHub release notes are written in
English. (A conversation with the maintainer may happen in their language, but
nothing that lands in the repository or on GitHub does.)

## Commands

```bash
make build          # → bin/mqlite + bin/mqlite-bench
make test           # go test ./...   (hermetic unit + invariant tests)
make e2e            # ./test/run.sh — boots an ephemeral broker, runs curl+python+SDK blackbox suites
make crash          # crash-injection layer: re-execs + hard-kills a worker mid-transaction, checks
                    #   recovery. Race-instrumented, build-tag `crash_injection`; separate Linux CI job.
make bench          # Docker stress matrix → test/bench/out/
make clean          # delete ALL generated data (*.db, bin/, bench out, smoke dirs)

go test -race -count=1 ./...                 # what CI runs (race detector)
go test ./engine -run TestClaimDeepBacklogBounded -v  # a single test (package + -run regex)
go test ./engine -run 'TestClaim/<subtest>' -v        # a single table-driven subtest

# live remote round-trip (otherwise skipped); also runs in the Turso nightly workflow:
MQLITE_TEST_DB=libsql://<dedicated-test-db>.turso.io MQLITE_TEST_DB_AUTH_TOKEN=<jwt> \
  MQLITE_TEST_DB_RESET_CONFIRM=1 \
  go test ./engine -run TestTurso -v
```

The live Turso suite is destructive: `TestMain` drops every MQLite-managed table
before the selected tests run. Use only a dedicated disposable test database and
keep the explicit reset confirmation in every manual or automated invocation.

Before committing, match CI locally: `go build ./...` · `go vet ./...` ·
`gofmt -l .` (must be empty) · `go mod tidy` (no diff) · `go test -race ./...` ·
`golangci-lint run`. CI additionally enforces **per-package coverage floors** (see
`coverage` job in `.github/workflows/ci.yml`: engine 72%, server 62%, wire 90%,
cmd/mqlite 52%, root 55%, total 65%) — a drop below any floor fails the build.

For crash-harness or recovery changes, also run `make crash`: the default
`go test -race ./...` command skips the tagged suite. It checks outbox atomicity,
producer-acknowledged commits, and orphaned locks returning to active or reaching the DLQ at
the delivery limit. This is process-death recovery; it does not test power-loss durability.

Go floor is **1.21** (`go.mod`); CI matrixes 1.21 + stable across linux/macos/windows.
The Go 1.21 macOS leg uses the supported `macos-latest` runner with external linking:
Go 1.21's internal Darwin linker does not emit the `LC_UUID` required by current
macOS releases. This is a source-floor compatibility gate; supported Go release
builds continue to use their default linker.

## Change verification and release acceptance

- For every code-change candidate, rerun the affected functional and regression
  tests plus the complete existing suite and local checks above. Targeted green
  tests alone do not qualify a fix. Execute the applicable e2e, crash, live-remote,
  compatibility and cross-platform layers; report gated skips and missing evidence
  explicitly. Keep native and standalone SDK behavior aligned with the broker.
- Before merge, require the exact candidate's complete CI. After each merge,
  verify the actual main source, its complete same-run/attempt CI, and real broker
  integration with both clients for affected contracts. Earlier PR or main greens
  do not establish the new main's status.
- Runtime changes need relevant performance comparisons and sustained-load
  coverage, locally with SQLite/fault injection and in Actions against dedicated
  remote test databases. Fix source, baseline, workload, lease, duration, budgets
  and acceptance criteria before measuring. Check exact message/effect accounting,
  latency, errors and resource trends; exercise cancellation, shutdown and restart
  boundaries where relevant. Functional nightly success is not a performance soak.
- Preserve the first failure and its source before investigating or rerunning.
  Do not enlarge deadlines, change leases or weaken accounting to erase a failure.
  Classify infrastructure/read errors separately; skipped, interrupted or
  incomplete workloads are not passes. CI status polling generates no workload.
- Finish selected fixes and version/document updates before freezing the release
  source, artifact digests, harness and configuration. Follow
  [production acceptance](test/production/README.md): at least 24 hours of valid
  workload, or the maintainer's stricter agreed window. Describe periodic remote
  windows as samples, not continuous load. Candidate or acceptance-configuration
  changes require renewed qualification; do not splice old sources or windows.
- Close acceptance only after supervisor PASS/exit 0, final drain, identity/effect
  accounting, integrity/foreign-key checks, recovery drills and resource/cleanup
  review. Documentation-only changes need an explicit impact assessment, not a
  claim that prior runtime evidence was rerun. Release notes describe the net
  changes since the last tag, verified support, compatibility and upgrade limits.
  Prepare the release proposal only after all gates close; creating any tag or
  Release still requires explicit maintainer authorization below.

## Releasing, versioning & dependencies

- **Tagging is gated.** Never create a git tag or GitHub Release without the
  maintainer's explicit go-ahead. Default version bumps are **patch** (semver)
  unless told otherwise.
- **Pre-tag checklist:** bump `internal/version/version.go` (the single version
  source both binaries report; both release workflows refuse a mismatched tag),
  update `CHANGELOG.md`, sync the docs' pinned version examples
  (README/deployment/api-reference), and — if mqlite-web changed — refresh the
  embedded console dist under `server/web/`. A `vX.Y.Z-rc.N` tag runs the full
  pipeline with only its full image tag (no minor or `:latest` alias) — a
  rehearsal before the real tag. Delete the rc release + tag before promoting
  (GORELEASER_CURRENT_TAG pins the build to the pushed tag either way, but a
  dangling rc release invites confusion).
- **Demo/canary `BuildVersion` boundary:** `internal/version.BuildVersion` is
  strictly for unreleased local, demo, or canary builds (`-ldflags "-X github.com/mqlitehq/mqlite/internal/version.BuildVersion=..."`).
  Official release builds (`.goreleaser.yaml`, `Dockerfile`, `ci.yml`,
  `release.yml`, `release-image.yml`) must never set `BuildVersion` so shipped
  artifacts always report the release-guarded `const Version` verbatim
  (enforced by `test/release_guard_test.py`).
- **Release CI gate:** `.github/scripts/release_guard.py` is shared by the binary
  and image workflows. The real tag must resolve locally and remotely to the
  same commit and match that commit's version constant. The latest eligible
  `push` or `workflow_dispatch` CI run for that exact commit must have completed
  successfully with all 13 expected jobs successful in the same run attempt;
  skipped, missing, failed, or pending jobs block publishing. A PR merge-ref run
  does not qualify. Rerun **all jobs** after a failure, or dispatch `ci.yml` on the
  intended source ref, and wait for completion before requesting tag approval.
  Manual image releases require an existing version tag and check out its
  verified SHA, even when dispatched from a different branch. Workflow/CI changes
  require reviewing the full contract goldens in `test/release_guard_test.py`.
- **Every archive binary is scanned:** the existing `govulncheck` CI job also
  runs `goreleaser build --snapshot --clean`, which uses the release configuration
  and its post-build binary scan for both commands on all six OS/architecture
  pairs. The same hooks scan the actual files during release before packaging;
  a source scan on Linux alone does not cover Windows/macOS dependencies.
  Release builds remove DWARF data with `-w` but retain symbols: `-s` would make
  binary analysis fall back to conservative module-level matches.
- **Container verification:** Docker builds compile the static pure-Go binary
  (`CGO_ENABLED=0`) in `golang:1.27-alpine3.24`, scan `/out/mqlite` with
  `govulncheck -mode=binary`, and assemble a minimal `FROM scratch` runtime
  image containing only the binary, TLS CA bundle, IANA tzdata, licenses/notices,
  and writable `/data` and `/tmp` directories. CI and image releases build one
  OCI archive containing `linux/amd64` and `linux/arm64`. `.github/scripts/image_candidate.py`
  enforces a strict minimal `scratch` OCI layer allowlist, then runs the
  checksum-pinned Trivy scanner (`--scanners vuln --pkg-types os --severity HIGH,CRITICAL`)
  against each platform archive with a fresh vulnerability database — verifying
  the exact `ImageID`, `DiffIDs`, and platform metadata, rejecting any detected
  OS userland or OS package inventory, and failing on any HIGH/CRITICAL finding
  without exclusions. Both images run the authenticated message and
  persistent-volume restart smoke (`test/release_image_smoke.py`), with QEMU for
  arm64. Config digests and complete RootFS identities tie the scanned and running
  images to the original archive. Only after both pass does Skopeo publish that
  archive with `--all --preserve-digests`; no rebuild or intermediate image tag is
  published. Each published tag's index digest is read back and checked.
  For an RC, the OCI version is the full `X.Y.Z-rc.N`; binaries report the source
  constant's base `X.Y.Z`. The smoke accepts the full expected image version and
  checks both forms.
- **One ticket → one PR**; CI must be green before merge (the `gh pr checks` exit
  code is the gate); reference the Backlog id (`MQLITE-N`) in the commit/PR.
- **The `go 1.21` floor is deliberate** — it is the embedding-compatibility floor,
  so `modernc.org/sqlite` and `golang.org/x/sys` are frozen at the last versions
  that build on 1.21 (newer ones require go ≥ 1.23). Enforced by
  `TestGoModFloorStaysAt121` (in `sdk_test.go`) + Dependabot ignore rules and
  explained in `docs/dependencies.md`; `govulncheck`
  stays green at the pins. Release **binaries are built with the latest patched Go**
  (Docker `golang:1.27-alpine3.24`, CI `stable`) so the shipped artifact carries current stdlib
  security fixes — the low floor governs who can *import* the SDK, not what compiles
  the release.
- Longer design notes that don't fit in code live in `docs/`: `dependencies.md`,
  `turso.md`, `retention.md`, `benchmark.md`.

## Architecture

One engine, two front-ends. Dependencies point inward; `engine/` knows nothing
about HTTP.

```
cmd/mqlite/         CLI: serve | send | receive | peek | metrics | redrive | ...
   │                (stdlib `flag` only — deliberately NO cobra/pflag; dependency-light)
   ▼
. (package mqlite)  Native Go SDK — the public API surface
   ├─ Embedded      in-process engine   (OpenEmbedded)  + Tx + Serve
   ├─ Client        remote HTTP client  (Open)
   ├─ Receiver      hands-off consume loop (nil→Complete, err→Abandon, auto-renew)
   └─ Message       settlement methods hang off *Message so lock tokens never leak
   │   Embedded and Client both implement the private `settler` / `receiveSource`
   │   interfaces (mqlite.go), so *Message and Receiver work identically on both.
   ▼
server/             Connect-style JSON-over-HTTP broker + Bearer auth + /metrics
   ▼ (shares ↓)
wire/               THE JSON contract (request/response structs + route paths).
   │                Single source of truth imported by BOTH server and client — keep
   ▼                them from drifting by changing types here, never in one side only.
engine/             Queue core: Store + Service Bus semantics. Transport-agnostic.
```

RPC routes are `/mqlite.v1.<Service>/<Method>` (defined once in `wire/wire.go`).
Every operation is one HTTP POST with a JSON body — curl-able by construction.

### The single-writer model (most important invariant)

- **Local file / `:memory:`** → `db.sql` uses `SetMaxOpenConns(1)`. That one
  connection *is* the single writer: `database/sql` serializes every mutation,
  so there is zero file-lock contention and claims are atomic. A local WAL file
  also has exactly one `mode=ro` plus `query_only` connection for `Stats`,
  observation probes and global observation refreshes; it cannot write or
  checkpoint and never weakens writer serialization. Global queue gauges have
  an approximately 10-second shared
  snapshot, while per-queue `Stats` stays fresh. `:memory:` stays on the sole
  connection because another SQLite connection would be another database.
  (`engine/db.go`)
- **Embedded local file** additionally takes an OS advisory lock on a `<db>.lock`
  sidecar (`engine/lock_unix.go` / `lock_windows.go`). A second process — or second
  `OpenEmbedded` on the same file — fails fast with `ErrDBLocked`. Sharing a file DB
  across processes is unsupported; run the broker instead (one broker = one writer).
- **Remote Turso/libSQL** → small pool (`MaxOpenConns(4)`) because the Turso primary
  serializes writes server-side. The documented `libsql://` HTTP transport gives
  each logical driver connection one `database/sql` lease (a whole transaction is
  one lease), then rejects it before idle reuse or direct waiter handoff; Go's
  shared HTTP transport still reuses physical TCP/TLS connections. `ws://` and
  `wss://` retain bounded pooling. Only the remote path **retries** transient
  errors (closed Hrana stream → `driver.ErrBadConn`; `database is locked` /
  SQLITE_BUSY) with backoff via `db.exec/query/inTx` — see
  `attempts()`/`retryable()`. The validator prevents a known-closed stream from
  being reused; it is not a retry. Local SQLite remains unchanged and never
  retries. All transparent write retries are limited to failures known to occur
  before the statement ran.

### Claim path — do not "simplify" the SQL

`engine/claim.go` is the hot path and the trickiest code in the repo.

- Only `state='active'` rows are claimable; the partial index
  `idx_msg_active(queue,id) WHERE state='active'` keeps claim O(log n) even under a
  deep backlog. Expired locks are reclaimed by the **reaper** (background loop), not
  on the claim path, so the hot path never scans locked rows.
- Ordering modes share one claim statement except `strict_fifo`:
  `standard`/`group_fifo` use `claimSQL` (per-group head-of-line); `strict_fifo` uses
  `claimStrictSQL` (global head-of-line). `group_fifo` only differs from `standard`
  by requiring a `GroupID` at send time.
- The head-of-line check is written as **one `EXISTS` per in-flight state**
  (deferred/scheduled/locked), each a single `state=` equality, so SQLite seeks a
  partial index. **Do NOT collapse them into one `NOT EXISTS ... state IN (...)`** —
  that plans as a backward rowid scan, O(n) per candidate / O(n²) to drain a blocked
  backlog (this was a real incident, MQLITE-22; the comments explain it). The matching
  indexes live in `engine/schema.go`.

### Idempotency & at-least-once

mqlite is honestly **at-least-once** — handlers must be idempotent. Three mechanisms:

- **Startup recovery** (`engine.Open`): every open preserves unexpired leases on
  active resources by default because a new process cannot prove that no remote
  or out-of-process handler still owns the persisted token. It reclaims only
  `locked_until <= now`; resource lifecycle and message TTL remain authoritative.
  A single-process embedded owner may explicitly opt into immediate orphan
  recovery with `ReclaimUnexpiredLeases` / `WithReclaimUnexpiredLeases` once it
  knows every prior handler is gone. Reclaimed rows return to `active` below the
  delivery limit or enter the DLQ at the limit; their old token is invalidated
  and the delivery count already bumped at claim is preserved.
- **`settlement_receipts`** table makes Complete/Abandon/Reject/Defer idempotent:
  a settle that affects 0 rows but finds a live receipt **for that exact request**
  returns success (lost-response replay) instead of a spurious `ErrLockLost`. The
  receipt is keyed by `queue + seq_number + lock_token + operation + args` — the
  message, the verb, and the arguments that change the effect — because a replay is
  the same request and nothing else. Key it any looser and it vouches for a call that
  never happened. See `settleOp` in `engine/settle.go`. New settlement effects are **fenced on
  `lock_token` and an unexpired lease (`locked_until > now`)**. This applies before
  the reaper runs too; only a live exact-request receipt can replay a prior effect
  after its original lease expires. Renew and RenewBatch never revive expired leases.
- **`receive_attempts`** table makes Receive idempotent when the client passes an
  `AttemptID`. A Peek-Lock retry replays the same batch only while every cached token
  still owns a live lease; otherwise the stale response is invalidated and the same
  transaction safely performs a new claim. Tokenless ReceiveAndDelete responses remain
  replayable after their rows are removed (`engine/recv_attempt.go`).

### Other engine subsystems

- **Background loops** (`engine/background.go`): subscription-expiry transition
  (1s, indexed and bounded), lifecycle cleanup (globally bounded to 4,096 rows /
  about 8 MiB / 32 deleting backing queues locally, one remotely, plus set-based
  empty-subscription batches), reaper (1s, expired
  locks→active or DLQ), scheduler (1s, scheduled→active), TTL (10s, →DLQ/discard),
  dedup and aux janitors (60s), plus local free-page reclaim (60s, threshold 256
  pages, at most 256 pages per pass). All write through the single conn.
  Tests use `WithoutBackground()` + `RunMaintenanceOnce(ctx)` for deterministic time.
- **Long-poll notifier** (`engine/notify.go`): close-and-rotate channel per queue.
  Waiter takes the channel **before** re-checking the queue to avoid a lost wakeup.
  Single-process only — exactly mqlite's target.
- **Transactional outbox** (`engine/tx.go`, `Embedded.Tx`): embedded-only. Business
  writes + enqueue commit in one `*sql.Tx` ("business success ⇔ message enqueued").
- **Topics/subscriptions** (`engine/topic.go`, `engine/filter.go`): a topic fans a Send
  out to each subscription's backing queue (addressed by the bare subscription name).
  A subscription filter is one `expr-lang` boolean predicate over the message
  (`Filter{Expr}`), compiled+type-checked at Subscribe (cached per subscription) and
  run fail-closed at publish — see `docs/concepts.md` (§ Subscription filters).
  Receive/Redrive/Stats target the subscription by name. Subscription deletion uses
  the backing queue's durable `active` → `deleting` lifecycle; fan-out sees active
  mappings only, and final cleanup explicitly removes the mapping with the backing
  queue in one transaction. The global
  active-plus-deleting capacity defaults to 10,000. The compatibility list remains
  complete and active-only; new inventory/reconciliation uses opaque-cursor keyset
  pagination ordered by `(topic,name)`. A subscription may store one absolute
  fixed deadline. `now >= expires_at` immediately fences routing and every data
  operation; expiry preauthorizes force cleanup, and no retry, filter update or
  message activity may extend the deadline. Do not add a redundant stored TTL or
  a public Generation to implement this.
- **Message parent checks are transactional.** Every supported `messages` insert
  must resolve or check an active queue inside the same transaction. Parent
  deletion/rename and child queue-key updates have indexed schema guards, but
  there is deliberately no per-insert trigger: it caused a material Send/Batch
  regression. `EngineTx.SQL` is for caller-owned tables and must not modify
  mqlite's internal schema.

### Conventions specific to this repo

- **All times are epoch milliseconds** (INTEGER, UTC) end to end. The clock is
  injectable (`Options.Now` / `WithClock`) for tests.
- **Resource names are the public address.** Do not expose an internal incarnation,
  generation or storage token through engine, wire, SDK, CLI, MCP or console types.
  Name-only deletion cannot fence an ABA delete/recreate race, so callers must own
  and serialize deletion with same-name recreation. An accepted transaction first
  fences the resource and performs bounded cleanup. It commits `deleted` when that
  cleanup finishes in the transaction; otherwise it persists `deleting`, rejects
  queue operations without effect, and returns name-conflict on creation until
  later cleanup removes the row. Keep this limitation explicit in API and operational
  documentation rather than spreading identity metadata through otherwise unrelated
  send and receive paths.
- **One SQL statement per `exec`** — remote Hrana (libSQL) requires it; schema is a
  `[]string` of single statements (`engine/schema.go`). Tables are `STRICT`.
- **Schema versioning**: there is a **single canonical schema** (`schemaStmts`); we do
  not keep version history or migrations. `schemaVersion` is just an opaque guard
  token. `initSchema` is CREATE-IF-NOT-EXISTS only: it does not rewrite existing
  table layouts, but can add a proven-compatible table under the same token.
  Additions require the complete schema golden, actual prior-version upgrade /
  downgrade checks, and backup/restore coverage. `Open` **refuses** a DB whose recorded token differs
  (`ErrSchemaVersionMismatch`). Change the token whenever the schema changes
  incompatibly; pre-1.0 there is no migration, a stale DB is recreated.
- **DB DSN is read only from the environment**, never compiled in. Auth tokens are
  injected at `resolveDSN` time. `MQLITE_DB` (embedded/serve) vs
  `MQLITE_ENDPOINT`+`MQLITE_TOKEN` (client mode, wins if set); `MQLITE_ADDR` = broker
  listen address (`serve`; precedence `--addr` > `MQLITE_ADDR` > `:6754`); `MQLITE_TOKENS` =
  broker's configured administrator Bearer tokens; additional scoped-permission
  keys are stored in the same DB and managed at runtime. These permissions apply
  to the whole broker, not individual queues. `MQLITE_CORS` = `Access-Control-Allow-Origin` the
  broker sends (unset → `*` while auth is on since RPCs still need a token, but off while
  auth is off; `off` disables — lets a
  browser console on another origin reach the broker); `MQLITE_SYNC` = durability knob
  (NORMAL/FULL/OFF).
- **Dedup-conflict batch semantics**: in a multi-message `Send`, a conflicting slot
  (same `message_id`, different body) comes back as seq `0` (skipped) while the rest
  commit; a single-message Send/Schedule surfaces it as `ErrDedupConflict` (HTTP 409).
- **Sentinel errors** live in `engine/types.go`; the server maps them to HTTP/Connect
  codes in `server.fail` / `settleOK`. Re-exported from `package mqlite` (mqlite.go)
  so `errors.Is` works in either mode.
- Comments reference tickets as `MQLITE-N` (design rationale) and `#N` (GitHub issues).

## Testing layers

| Layer | Where | Notes |
|---|---|---|
| Unit + invariant (TCK-style) | `*_test.go`, `engine/*_test.go` | Hermetic, temp dirs; CI runs with `-race`. `engine/main_test.go` is the harness. |
| Blackbox e2e | `test/run.sh` + `test/api_curl.sh`, `api_tests.py`, `sdkcheck/` | Boots a real broker; catches HTTP API drift the in-process tests can't. |
| Live Turso | `engine/turso_test.go` (gated by `MQLITE_TEST_DB`) | Skipped unless env set; runs in `turso-nightly.yml`. |
| Crash injection | `test/crash/` (`make crash`) | Re-execs + hard-kills a worker; asserts outbox atomicity, acknowledged commits, and recovery to active or DLQ. Build-tag `crash_injection`, race-instrumented in its own Linux CI job; excluded from the default package matrix. |
| Stress/bench | `test/bench/` (`make bench`) | Docker matrix. |
| Production candidate | `test/production/` | Fixed clean source/images, isolated disk-full and restore drills, and at least 24 hours of supervised mixed workload. Short runs are SMOKE only. Verifier negative controls run in the existing e2e CI job; see `test/production/README.md` for budgets, evidence and passing criteria. |

`make clean` removes every generated artifact (DBs, binaries, bench output, smoke
dirs); the regenerate targets recreate them. Source is never touched by clean.

### Test file organization (keep it tidy)

Test files are grouped **by theme, not one file per micro-feature** — a new test
joins the existing file for its subject (separated by a `// ─── section ───`
banner) instead of spawning `feature_x_test.go`. The current shape, and the rules
that keep it from sprawling again:

- **One thematic file per concern.** `engine/storage_test.go` holds the storage
  layer (durability pragma · schema-version guard · single-writer lock · remote
  retry classification); `engine/turso_test.go` holds every live-remote test;
  `engine/functional_test.go` / `engine/engine_test.go` hold queue semantics. At the
  root, `sdk_test.go` is the blackbox SDK suite (harness · remote/HTTP · embedded
  example · build guards). Add to these; don't fork a new file for each test.
- **Split a file out ONLY for a real structural reason**, not by topic:
  - a different package — white-box `package mqlite` (`receiver_internal_test.go`)
    can't live with blackbox `package mqlite_test`;
  - a build constraint — `engine/race_{enabled,disabled}_test.go` (`//go:build race`);
  - the `TestMain` harness — `engine/main_test.go`.
- **One-off / external tooling is not a package test.** Stress harnesses, curl/python
  blackbox drivers, and SDK smoke checks live under `test/` (`test/bench/`,
  `test/sdkcheck/`, `test/*.sh`/`*.py`), never as a `*_test.go` in a source package.
- When a test moves, **update its cross-references** — `docs/conformance.md` cites
  tests by `path:TestName`, and `docs/{dependencies,turso}.md` name files too.
