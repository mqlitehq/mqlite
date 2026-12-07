package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
)

// EngineTx is a transaction handle for same-DB transactional enqueue (§4.5).
// Business-table writes and queue enqueues commit together: "business success
// ⇔ message enqueued" — a natural outbox with no distributed-commit dilemma.
// Only valid in embedded mode against a local file / single libSQL connection.
type EngineTx struct {
	e    *Engine
	tx   *txn
	ctx  context.Context
	woke map[string]bool
}

// SQL returns the underlying *sql.Tx so callers can run their business writes
// in the same transaction as the enqueue. It is for caller-owned tables;
// directly modifying mqlite's internal tables is unsupported and can bypass
// engine invariants.
// Engine owns BEGIN, COMMIT and ROLLBACK: do not take over those boundaries
// through SQL(). Early caller commits bypass rollback and safe-retry guarantees.
//
// These are YOUR statements: mqlite cannot see where one ends and the next begins, so it cannot
// stop issuing them on your behalf the way it does for its own (see txn in db.go). Two things
// follow, and both matter on a local store, where this transaction holds the process's ONE writer:
//
//   - Run them with Context(), never with the context you passed to Tx. Cancelling a statement
//     mid-flight is what wedges the database.
//   - Check the original caller context between your statements and return promptly on cancellation.
//     SQL() bypasses mqlite's per-statement guards: statements using Context() can still execute
//     after the caller cancels. If cancellation is observed before commit, Tx rolls back all writes
//     after the callback returns, even if it returned nil. The callback holds the single writer
//     until it returns; do slow work before opening the transaction.
func (t *EngineTx) SQL() *sql.Tx { return t.tx.SQL() }

// Context is the context your own statements inside this transaction should use:
//
//	tx.SQL().ExecContext(tx.Context(), `INSERT INTO orders_tbl(id) VALUES (1)`)
//
// Use it instead of the context you passed to Tx. On a LOCAL store it is deliberately not
// cancellable: interrupting a statement mid-transaction leaks the SQLite connection, which leaves
// the database locked (SQLITE_BUSY, permanently) — or, for `:memory:`, destroys it outright. The
// wait to enter the transaction still honours your context, and an already-cancelled caller never
// enters at all. A running statement is allowed to finish. Mqlite-owned statements (including
// SendOne) check the caller before each statement; raw SQL() calls do not. Check the original caller
// context between your own statements (see SQL).
//
// There is no upper bound on how long "finish" takes — it is YOUR statement. On a remote store this
// IS your context, unchanged, and real statement cancellation still applies.
func (t *EngineTx) Context() context.Context { return t.ctx }

// SendOne enqueues a message inside the open transaction.
func (t *EngineTx) SendOne(queue string, m OutMessage) (int64, error) {
	if m.TTLMs < 0 {
		return 0, fmt.Errorf("%w: ttl_ms must be non-negative", ErrInvalidArgument)
	}
	if int64(len(m.Body)) > t.e.maxMsgBytes {
		return 0, fmt.Errorf("%w: %d > %d bytes", ErrMessageTooLarge, len(m.Body), t.e.maxMsgBytes)
	}
	// A callback may keep its transaction open for arbitrary business work. Each
	// SendOne therefore gets a fresh publish timestamp, shared by all fan-out copies.
	publishNow := t.e.now()
	targets, err := t.e.resolveTargetsTx(t.ctx, t.tx, queue, publishNow)
	if err != nil {
		return 0, err
	}
	var last int64
	for _, tg := range targets {
		if !t.e.filterAccepts(tg, m, publishNow, publishNow) { // immediate send: visible_at == enqueued_at
			continue
		}
		if tg.queue.expiresAtMs > 0 {
			fenceNow := t.e.now()
			if err := queueLiveAt(tg.queue, fenceNow); err != nil {
				if tg.fanout {
					continue
				}
				return 0, err
			}
		}
		q := tg.queue
		if q.ordering == OrderGroupFIFO && m.GroupID == "" {
			return 0, ErrGroupRequired
		}
		seq, deduped, err := t.e.insertOne(t.ctx, t.tx, q, m, 0, StateActive, publishNow)
		if err != nil {
			return 0, err
		}
		last = seq
		if !deduped {
			t.woke[tg.name] = true
		}
	}
	return last, nil
}

// Tx runs fn inside one transaction. A callback error or cancellation observed before commit rolls
// back the transaction. Otherwise Tx commits and notifies long-poll waiters for any written queue.
// Cancellation cannot interrupt a local callback: see SQL and Context for how callers should run
// their own statements and stop issuing them promptly.
//
// fn MAY RUN MORE THAN ONCE on a remote store. inTx replays the whole closure when a transaction
// fails on a retryable connection/busy error — the database work of the failed attempt rolled
// back, so the DATA is correct either way, but anything fn did OUTSIDE the transaction happened
// twice. That is the contract, and it is not hypothetical: an HTTP call, a charge, a counter in
// memory does not roll back with a SQL transaction (round-4 §5.2). Keep fn to transaction-bound
// work.
//
// Local file and :memory: stores never retry, so there fn runs zero or one time — zero when the
// caller was already cancelled before the transaction began.
//
// fn MUST NOT call Close (directly or transitively). The transaction is a live operation that Close
// waits to finish before it tears the engine down, and fn cannot finish until it returns — so a
// Close from inside fn deadlocks, the same way locking a sync.Mutex you already hold does. Close the
// engine from outside its transactions.
func (e *Engine) Tx(ctx context.Context, fn func(*EngineTx) error) error {
	var woke map[string]bool
	err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		et := &EngineTx{e: e, tx: tx, ctx: ctx, woke: map[string]bool{}}
		if err := fn(et); err != nil {
			// An arbitrary application callback error is a rollback, not evidence of
			// storage failure. Retain database errors observed by MQLite's guarded SQL.
			// SQL() bypasses those guards; its caller-owned statements are not instrumented.
			if errors.Is(err, sql.ErrNoRows) || tx.statementError == nil || !errors.Is(err, tx.statementError) {
				if a, ok := ctx.Value(operationContextKey{}).(*storageAttempt); ok {
					a.callbackRejected.Store(true)
				}
			}
			return err
		}
		woke = et.woke
		return nil
	})
	if err != nil {
		return err
	}
	for q := range woke {
		e.note.notify(q)
	}
	return nil
}

const resolveDirectTargetSQL = `
	SELECT name,default_ttl_ms,dedup_window_ms,ordering_mode,expires_at
	  FROM queues WHERE name=? AND lifecycle_state='active'
	   AND (expires_at=0 OR expires_at>?)`

const resolveTopicTargetsSQL = `
	SELECT q.name,q.default_ttl_ms,q.dedup_window_ms,q.ordering_mode,s.filter_json,q.expires_at
	  FROM subscriptions s JOIN queues q ON q.name=s.subscription
	 WHERE s.topic=? AND q.lifecycle_state='active'
	   AND (q.expires_at=0 OR q.expires_at>?)
	 ORDER BY s.subscription`

// resolveTargetsRemoteSQL resolves either a direct active queue (is_sub=0) or
// all active subscriptions for a topic (is_sub=1) in one round trip over HTTP
// Hrana, avoiding a guaranteed direct-queue miss on every topic publish. Sorting
// happens in Go so both UNION branches stay pure indexed seeks with no SQLite
// temporary B-tree.
const resolveTargetsRemoteSQL = `
	SELECT 0 AS is_sub, name, default_ttl_ms, dedup_window_ms, ordering_mode, NULL AS filter_json, expires_at
	  FROM queues
	 WHERE name=? AND lifecycle_state='active'
	   AND (expires_at=0 OR expires_at>?)
	UNION ALL
	SELECT 1 AS is_sub, q.name, q.default_ttl_ms, q.dedup_window_ms, q.ordering_mode, s.filter_json, q.expires_at
	  FROM subscriptions s JOIN queues q ON q.name=s.subscription
	 WHERE s.topic=? AND q.lifecycle_state='active'
	   AND (q.expires_at=0 OR q.expires_at>?)`

func (e *Engine) resolveTargetsTx(ctx context.Context, tx *txn, name string, now int64) ([]target, error) {
	// Public creation keeps queue and topic names in one disjoint namespace, so a
	// queue hit resolves the route completely. This read and every resulting insert
	// share one transaction: deletion either follows this send, or this attempt sees
	// no live target and writes nothing.
	if e.db.isRemoteHTTP() {
		return e.resolveTargetsRemoteTx(ctx, tx, name, now)
	}
	var direct queueRow
	var ordering string
	err := tx.QueryRowContext(ctx, resolveDirectTargetSQL, name, now).Scan(
		&direct.name, &direct.defaultTTLMs, &direct.dedupWindowMs, &ordering, &direct.expiresAtMs,
	)
	if err == nil {
		direct.ordering = OrderingMode(ordering)
		direct.lifecycleState = "active"
		return []target{{name: direct.name, queue: direct}}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, resolveTopicTargetsSQL, name, now)
	if err != nil {
		return nil, err
	}
	var subs []target
	for rows.Next() {
		var q queueRow
		var fj sql.NullString
		if err := rows.Scan(&q.name, &q.defaultTTLMs, &q.dedupWindowMs, &ordering, &fj, &q.expiresAtMs); err != nil {
			_ = rows.Close()
			return nil, err
		}
		q.ordering = OrderingMode(ordering)
		q.lifecycleState = "active"
		subs = append(subs, e.targetFor(q, fj))
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if len(subs) == 0 {
		return nil, ErrQueueNotFound
	}
	return subs, nil
}

func (e *Engine) resolveTargetsRemoteTx(ctx context.Context, tx *txn, name string, now int64) ([]target, error) {
	rows, err := tx.QueryContext(ctx, resolveTargetsRemoteSQL, name, now, name, now)
	if err != nil {
		return nil, err
	}
	var subs []target
	for rows.Next() {
		var isSub int
		var q queueRow
		var ordering string
		var fj sql.NullString
		if err := rows.Scan(&isSub, &q.name, &q.defaultTTLMs, &q.dedupWindowMs, &ordering, &fj, &q.expiresAtMs); err != nil {
			_ = rows.Close()
			return nil, err
		}
		q.ordering = OrderingMode(ordering)
		q.lifecycleState = "active"
		if isSub == 0 {
			_ = rows.Close()
			return []target{{name: q.name, queue: q}}, nil
		}
		subs = append(subs, e.targetFor(q, fj))
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if len(subs) == 0 {
		return nil, ErrQueueNotFound
	}
	sort.Slice(subs, func(i, j int) bool { return subs[i].name < subs[j].name })
	return subs, nil
}
