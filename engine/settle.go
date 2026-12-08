package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// settlementTTLMs bounds how long a settle receipt survives — long enough to
// cover any sane client retry window, short enough that the table stays tiny
// (the janitor sweeps expired rows).
const settlementTTLMs = 30 * 60 * 1000 // 30 min

// Embedded in each mutation so logical deletion cannot race a preflight read.
const liveMessageQueueSQL = `EXISTS (SELECT 1 FROM queues lq WHERE lq.name=messages.queue
	AND lq.lifecycle_state='active' AND (lq.expires_at=0 OR lq.expires_at>?))`

func affected(res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLockLost // wrong/expired token, or already settled
	}
	return nil
}

// settleOp runs a terminal settle (Complete/Abandon/Reject/Defer) idempotently
// under one transaction: it performs the fenced write (do), and
//   - rows affected > 0 → records a receipt for the exact request, returns nil;
//   - rows affected = 0 but a live receipt matches queue, seq, token, verb, and effect-bearing args →
//     returns nil (idempotent replay of a settle whose response was lost);
//   - rows affected = 0 and no matching receipt → ErrLockLost (genuine fencing failure).
//
// This is the difference between "I already Completed this, the completion just
// got lost" (success) and "my lock expired, even if nobody has reclaimed it" (lost).
// settleArgs canonically encodes the arguments that CHANGE WHAT A SETTLE DOES, so they can join
// the receipt's identity. Length-prefixed (so ("a","bc") and ("ab","c") differ) and hashed, which
// keeps the key bounded no matter how long a dead-letter description runs. No effect-bearing
// arguments — Complete, Defer — encode as the empty string.
func settleArgs(parts ...string) string {
	if len(parts) == 0 {
		return ""
	}
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:", len(p))
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (e *Engine) settleOp(ctx context.Context, queue string, seq int64, token, op, args string, do func(ctx context.Context, tx *txn, now int64) (int64, error)) error {
	if token == "" {
		return ErrLockLost
	}
	return e.inTx(e.leaseWriteContext(ctx), func(ctx context.Context, tx *txn) error {
		// `ctx` here is the one inTx hands us — protected on a local store. Passing it to `do` is
		// what keeps the fenced settle WRITE from being interrupted: an interrupted local write
		// leaks the connection and wedges (or erases) the database. The do-closures used to capture
		// the CALLER's context and were interruptible after all (codex).
		// Read after writer/transaction admission, including every remote retry.
		// Lease expiry fences a new effect even before the reaper clears its token.
		now := e.now()
		n, err := do(ctx, tx, now)
		if err != nil {
			return err
		}
		if n == 0 {
			// A receipt vouches for THE REQUEST THAT WROTE IT — not for the token, not merely for
			// the verb.
			//
			// Receipts exist so a settle whose response was lost can be replayed: the SAME request,
			// resent, reports the same success. They are not a licence for a DIFFERENT request to
			// claim that success. Three things have to match, and each was a false success in turn:
			//
			//   - the message (queue, seq_number). Keyed on the token alone, Complete(seqB, tokenA)
			//     succeeded for a message the caller had never touched (round-5 §2).
			//   - the verb (operation). An Abandon(T) — which returns the message to `active` —
			//     left a receipt a later Complete(T) read as "already completed": the caller is told
			//     the message is gone while it sits in the queue waiting for somebody else
			//     (round-4 §3).
			//   - the ARGUMENTS that change the effect (args). Abandon's delay and Reject's
			//     reason/description do. Abandon(T, 60s) after Abandon(T, 5s) reported success while
			//     silently keeping the 5s delay — the caller's backoff was quietly discarded
			//     (round-6 §3).
			//
			// The rule, stated once: a replay is the same request. Anything else, on a message you
			// no longer hold, is ErrLockLost — which is the truth.
			var one int
			now = e.now()
			err := tx.QueryRowContext(ctx,
				`SELECT 1 FROM settlement_receipts
				   WHERE queue=? AND seq_number=? AND lock_token=? AND operation=? AND args=? AND expires_at>?
				     AND EXISTS (SELECT 1 FROM queues q WHERE q.name=settlement_receipts.queue
				                 AND q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?))`,
				queue, seq, token, op, args, now, now).Scan(&one)
			if err == nil {
				return nil // idempotent replay of the exact request that already succeeded
			}
			if errors.Is(err, sql.ErrNoRows) {
				return ErrLockLost
			}
			return err
		}
		tx.record(queue, op, n)
		if op == "dead_lettered" {
			tx.record(queue, "rejected", n)
		}
		now = e.now() // the receipt's retention starts when it is recorded
		_, err = tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO settlement_receipts(lock_token,queue,seq_number,operation,args,created_at,expires_at)
			 VALUES (?,?,?,?,?,?,?)`, token, queue, seq, op, args, now, boundedDeadlineMs(now, settlementTTLMs, 0))
		return err
	})
}

// CompletedCounts is a legacy projection of the canonical committed event counters.
func (e *Engine) CompletedCounts() map[string]uint64 {
	out := map[string]uint64{}
	e.observation.mu.Lock()
	defer e.observation.mu.Unlock()
	for k, n := range e.observation.events {
		if k.event == "completed" {
			out[k.queue] = n
		}
	}
	return out
}

// shouldNotifyOrderedSettlement reports whether completing, rejecting, or
// canceling a message on queue may unblock a head-of-line successor parked in
// Receive. Ordered queues (GroupFIFO / StrictFIFO) and messages carrying a
// GroupID always notify; ungrouped standard queues skip the wake so idle
// remote long-pollers do not issue redundant empty probes.
func (e *Engine) shouldNotifyOrderedSettlement(queue string, hadGroup bool) bool {
	if hadGroup {
		return true
	}
	e.qmu.RLock()
	q, ok := e.qcache[queue]
	e.qmu.RUnlock()
	if !ok {
		// Fail-safe on cold cache or concurrent invalidation: notifying an
		// unsubscribed queue is an in-memory no-op.
		return true
	}
	return q.ordering != OrderStandard
}

// Complete removes a successfully-processed message while its lock lease is live.
func (e *Engine) Complete(ctx context.Context, queue string, seq int64, token string) error {
	if token == "" {
		return ErrLockLost
	}
	if e.db.isRemoteHTTP() {
		if _, handled, err := e.tryFastSettleRemote(ctx, &settleFastPlan{
			kind:  settleOpComplete,
			queue: queue,
			seq:   seq,
			token: token,
			op:    "completed",
		}); handled {
			return err
		}
	}
	var removed int64
	var hadGroup bool
	err := e.settleOp(ctx, queue, seq, token, "completed", "", func(ctx context.Context, tx *txn, now int64) (int64, error) {
		// Reset per attempt: remote inTx may replay the closure.
		removed = 0
		hadGroup = false
		var grp int
		err := tx.QueryRowContext(ctx,
			`DELETE FROM messages WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND `+liveMessageQueueSQL+`
			 RETURNING CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`,
			seq, queue, token, now, now).Scan(&grp)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		removed = 1
		hadGroup = grp != 0
		return removed, nil
	})
	if err != nil {
		return err
	}
	if e.shouldNotifyOrderedSettlement(queue, hadGroup) {
		e.note.notify(queue)
	}
	return nil
}

// Abandon releases the lock and redelivers, or dead-letters if delivery_count
// has reached the queue's max (§8.5). delayMs applies exponential-backoff style
// re-visibility when requeued: with delayMs>0 the message parks in 'scheduled'
// (not 'active' with a future visible_at) until the backoff lapses — the
// head-of-line probe covers 'scheduled', so on an ordered queue the backing-off
// head keeps blocking its group and successors cannot overtake it (MQLITE-66);
// the scheduler re-activates it at visible_at. delayMs=0 redelivers immediately.
func (e *Engine) Abandon(ctx context.Context, queue string, seq int64, token string, delayMs int64) error {
	if delayMs < 0 {
		return fmt.Errorf("%w: abandon delay cannot be negative", ErrInvalidArgument)
	}
	// The delay is part of the request's identity: replaying Abandon with a DIFFERENT delay is a
	// different request, not a lost-response retry, and must not inherit the first one's success.
	argsHash := settleArgs(strconv.FormatInt(delayMs, 10))
	if token != "" && e.db.isRemoteHTTP() {
		if _, handled, err := e.tryFastSettleRemote(ctx, &settleFastPlan{
			kind:     settleOpAbandon,
			queue:    queue,
			seq:      seq,
			token:    token,
			delayMs:  delayMs,
			op:       "abandoned",
			argsHash: argsHash,
		}); handled {
			return err
		}
	}
	err := e.settleOp(ctx, queue, seq, token, "abandoned", argsHash, func(ctx context.Context, tx *txn, now int64) (int64, error) {
		if now > math.MaxInt64-delayMs {
			// Reject an overflowing new effect without altering its live token.
			// An already-settled token must instead reach settleOp's receipt
			// lookup: the same delay may have fitted when it originally committed
			// before the clock advanced (MQLITE-154). Ordinary delays add no query.
			var owns bool
			err := tx.QueryRowContext(ctx, `SELECT EXISTS (
				SELECT 1 FROM messages
				 WHERE id=? AND queue=? AND lock_token=? AND state='locked'
				   AND locked_until>? AND `+liveMessageQueueSQL+`)`,
				seq, queue, token, now, now).Scan(&owns)
			if err != nil {
				return 0, err
			}
			if owns {
				return 0, fmt.Errorf("%w: abandon delay exceeds the timestamp range", ErrInvalidArgument)
			}
			return 0, nil
		}
		var state string
		err := tx.QueryRowContext(ctx, `
			UPDATE messages SET
			    state = CASE WHEN delivery_count >= (SELECT max_delivery_count FROM queues WHERE name=messages.queue)
			                 THEN 'dead_lettered'
			                 WHEN ? > 0 THEN 'scheduled'
			                 ELSE 'active' END,
			    locked_until = 0,
			    lock_token   = NULL,
			    visible_at = CASE WHEN delivery_count >= (SELECT max_delivery_count FROM queues WHERE name=messages.queue)
			                      THEN visible_at ELSE ? END,
			    dead_letter_reason = CASE WHEN delivery_count >= (SELECT max_delivery_count FROM queues WHERE name=messages.queue)
			                              THEN 'MaxDeliveryCountExceeded' ELSE dead_letter_reason END
			 WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND `+liveMessageQueueSQL+` RETURNING state`,
			delayMs, now+delayMs, seq, queue, token, now, now).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if state == "dead_lettered" {
			tx.record(queue, "dead_lettered", 1)
		}
		return 1, nil
	})
	if err != nil {
		return err
	}
	e.note.notify(queue)
	return nil
}

// Reject moves a locked message to the dead-letter state with a reason.
func (e *Engine) Reject(ctx context.Context, queue string, seq int64, token, reason, desc string) error {
	if reason == "" {
		reason = ReasonAppRequested
	}
	// reason/description are part of the request's identity — they are what the operator reads out
	// of the DLQ, and a replay that changed them would report success while keeping the old text.
	// Encoded AFTER the default is applied, so Reject(…, "") and Reject(…, ReasonAppRequested) are
	// correctly the same request.
	argsHash := settleArgs(reason, desc)
	if token != "" && e.db.isRemoteHTTP() {
		if _, handled, err := e.tryFastSettleRemote(ctx, &settleFastPlan{
			kind:     settleOpReject,
			queue:    queue,
			seq:      seq,
			token:    token,
			reason:   reason,
			desc:     desc,
			op:       "dead_lettered",
			argsHash: argsHash,
		}); handled {
			return err
		}
	}
	var hadGroup bool
	err := e.settleOp(ctx, queue, seq, token, "dead_lettered", argsHash, func(ctx context.Context, tx *txn, now int64) (int64, error) {
		hadGroup = false
		var grp int
		err := tx.QueryRowContext(ctx, `
			UPDATE messages SET state='dead_lettered', locked_until=0, lock_token=NULL,
			    dead_letter_reason=?, dead_letter_description=?
			 WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND `+liveMessageQueueSQL+`
			 RETURNING CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`,
			reason, nz(desc), seq, queue, token, now, now).Scan(&grp)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		hadGroup = grp != 0
		return 1, nil
	})
	if err != nil {
		return err
	}
	if e.shouldNotifyOrderedSettlement(queue, hadGroup) {
		e.note.notify(queue)
	}
	return nil
}

// Defer sets a message aside; it is later retrieved by seq via ReceiveDeferred.
func (e *Engine) Defer(ctx context.Context, queue string, seq int64, token string) error {
	if token != "" && e.db.isRemoteHTTP() {
		if _, handled, err := e.tryFastSettleRemote(ctx, &settleFastPlan{
			kind:  settleOpDefer,
			queue: queue,
			seq:   seq,
			token: token,
			op:    "deferred",
		}); handled {
			return err
		}
	}
	return e.settleOp(ctx, queue, seq, token, "deferred", "", func(ctx context.Context, tx *txn, now int64) (int64, error) {
		res, err := tx.ExecContext(ctx,
			`UPDATE messages SET state='deferred', locked_until=0, lock_token=NULL
			   WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND `+liveMessageQueueSQL,
			seq, queue, token, now, now)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	})
}

// Renew extends a live lock lease by the queue's lock duration (§11.3).
func (e *Engine) Renew(ctx context.Context, queue string, seq int64, token string) error {
	q, err := e.loadQueue(ctx, queue)
	if err != nil {
		return err
	}
	if token != "" && e.db.isRemoteHTTP() {
		items := []SettleItem{{SeqNumber: seq, LockToken: token}}
		result, permit, handled, err := e.coalesceRenewals(ctx, queue, q, items)
		defer permit.finish()
		if handled {
			if err != nil {
				return err
			}
			if len(result) > 0 && result[0].Ok {
				return nil
			}
			return ErrLockLost
		}
		if permit != nil {
			deadlines, err := e.renewBatchStatement(e.renewWriteContext(ctx), queue, q, items, func(qctx context.Context, query string, args func() []any, scan func(*sql.Rows) error) error {
				return e.db.queryFreshWriteWithPermit(qctx, permit, query, args, scan)
			})
			if err != nil {
				return err
			}
			if res := renewalResults(items, deadlines); len(res) > 0 && res[0].Ok {
				return nil
			}
			return ErrLockLost
		}
	}
	// execFresh, not exec: a remote retry backs off, so a deadline computed once — before the
	// loop — could commit a lease that has already expired by the time the write that actually
	// lands runs (MQLITE-97). It is measured against the clock of each attempt.
	res, err := e.db.execFresh(e.renewWriteContext(ctx),
		// MAX(): a renewal only ever extends a lease. A racing renewal writing an older deadline
		// would otherwise shorten a lock that had already been pushed further out.
		`UPDATE messages SET locked_until=MAX(locked_until, ?)
		   WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND `+liveMessageQueueSQL,
		func() []any {
			now := e.now()
			return []any{queueLockUntil(q, now), seq, queue, token, now, now}
		})
	if err != nil {
		return err
	}
	return affected(res)
}

// settleChunk bounds how many (seq, token) pairs go into one set-based statement.
//
// The pinned SQLite build caps a statement at 32,766 bind parameters, and a pair costs two — so
// an unchunked set-based settle would HARD-FAIL somewhere above ~16k items, on batches the
// previous item-by-item loop handled fine and that sit well inside the HTTP body limit. Chunking
// keeps the round-trip count O(N/512) instead of O(N) — for any realistic batch (Receive caps at
// 256) that is a single statement — while a pathologically large batch degrades gracefully
// instead of rolling back the whole transaction.
const settleChunk = 512

// chunkPairs walks items in settleChunk-sized groups, handing each group to fn along with the
// pre-built `(?,?),(?,?)...` row-value placeholder list it needs.
func chunkPairs(items []SettleItem, fn func(group []SettleItem, placeholders string) error) error {
	for start := 0; start < len(items); start += settleChunk {
		end := start + settleChunk
		if end > len(items) {
			end = len(items)
		}
		group := items[start:end]
		if err := fn(group, strings.Repeat(",(?,?)", len(group))[1:]); err != nil {
			return err
		}
	}
	return nil
}

// pairArgs builds [queue, seq1, token1, seq2, token2, ...] for a row-value `IN (VALUES ...)`.
func pairArgs(queue string, group []SettleItem) []any {
	args := make([]any, 0, 1+2*len(group))
	args = append(args, queue)
	for _, it := range group {
		args = append(args, it.SeqNumber, it.LockToken)
	}
	return args
}

// fencible drops items that cannot match a row: an empty lock token never fences anything.
func fencible(items []SettleItem) []SettleItem {
	out := make([]SettleItem, 0, len(items))
	for _, it := range items {
		if it.LockToken != "" {
			out = append(out, it)
		}
	}
	return out
}

// settleKey identifies a settle item by the PAIR that fences it. Keying results by sequence
// number ALONE is a real bug, not a shortcut: a caller may pass the same seq twice — once with
// the live token, once with a stale one — and a seq-keyed result lets the stale item inherit the
// other's success, reporting a lease renewed (or a message settled) that never was. The token is
// opaque, so it is length-prefixed rather than concatenated: two different pairs must never
// collide into one key.
func settleKey(seq int64, token string) string {
	return strconv.FormatInt(seq, 10) + ":" + strconv.Itoa(len(token)) + ":" + token
}

// RenewBatch extends the lock lease of many messages in ONE STATEMENT — deliberately not a
// transaction — returning a per-item result so the caller can see exactly which leases still held
// when that statement finished. One statement means one clock reading: Ok cannot mean "live" for
// some items and "stale" for others in the same call.
//
// Renewing a batch message-by-message does not scale: over a network each Renew is a separate
// round trip, so N messages × the link latency can easily exceed the lease itself and the locks
// expire *while they are being renewed* — a 64-message batch on a 50ms link needs 3.2s of
// renewals against a 2s lease and loses most of them (review round-3). One request, one
// transaction, one lease deadline for the whole batch.
//
// It is also SET-BASED rather than a loop of single-row updates, and that matters just as much:
// against a remote Turso/libSQL store every statement is its own Hrana round trip, so an
// N-statement renewal is N remote round trips — the same O(N) latency, reintroduced one layer
// down. Since the new deadline is computed once, a slow enough pass would commit leases that had
// already expired while it ran.
//
// Like Renew, an item whose lock was already lost simply comes back Ok=false; that is the
// contract, not an error for the batch. Fencing is on LockToken, exactly as in CompleteBatch.
// MaxRenewBatch is the most messages one RenewBatch call may renew.
//
// It is exactly one statement's worth, and that is a CONTRACT, not a tuning knob. RenewBatch
// promises that every Ok it returns means a live lease at the moment it returns. Across several
// statements that promise is unkeepable: the first chunk commits, later chunks run (each a
// network round trip on a remote store), and with a short lock duration the first chunk's lease
// can expire — and be reaped — before the call has even finished, while its result still says Ok.
// Renewing in one statement is what makes the answer honest.
//
// It is also not a limit anyone meets by accident: Receive hands out at most 256 messages, so a
// consumer holding a batch of leases never has more than that. A caller holding more should renew
// in several calls, each of which then reports honestly about its own.
const MaxRenewBatch = settleChunk

// RenewBatch extends the lock lease of many messages in ONE statement, returning a per-item
// result so the caller can see exactly which leases still hold.
//
// Renewing a batch message-by-message does not scale: over a network each Renew is a separate
// round trip, so N messages × the link latency can easily exceed the lease itself and the locks
// expire *while they are being renewed* — a 64-message batch on a 50ms link needs 3.2s of
// renewals against a 2s lease and loses most of them (review round-3). One request, one statement,
// one lease deadline for the whole batch.
//
// Deliberately NOT in a transaction. Renewal has no cross-item invariant to protect — each lease
// stands or falls on its own token — so a transaction buys nothing and costs two real things: the
// deadline would have to survive the COMMIT as well as the write, and `Tx.Commit` takes no
// context (the pinned libSQL driver sends it on context.Background()), so a stalled commit is
// UNCANCELLABLE — and `mqlite receive` waits for its renewal goroutine before closing the client,
// which would hang the command despite cancelling it.
//
// Like Renew, an item whose lock was already lost simply comes back Ok=false; that is the
// contract, not an error for the batch. Fencing is on LockToken, exactly as in CompleteBatch.
func (e *Engine) RenewBatch(ctx context.Context, queue string, items []SettleItem) ([]SettleResult, error) {
	if len(items) > MaxRenewBatch {
		return nil, fmt.Errorf("%w: renew at most %d messages per call (got %d) — a lease renewed by an earlier statement could expire before a later one finished, so a multi-statement renewal cannot honestly report which leases still hold",
			ErrInvalidArgument, MaxRenewBatch, len(items))
	}
	rows := fencible(items)
	if len(rows) == 0 {
		return renewalResults(items, nil), nil
	}
	q, err := e.loadQueue(ctx, queue)
	if err != nil {
		return nil, err
	}

	result, permit, handled, err := e.coalesceRenewals(ctx, queue, q, items)
	defer permit.finish()
	if handled {
		return result, err
	}
	deadlines, err := e.renewBatchStatement(e.renewWriteContext(ctx), queue, q, rows, func(qctx context.Context, query string, args func() []any, scan func(*sql.Rows) error) error {
		return e.db.queryFreshWriteWithPermit(qctx, permit, query, args, scan)
	})
	if err != nil {
		return nil, err
	}
	return renewalResults(items, deadlines), nil
}

type renewalQuery func(context.Context, string, func() []any, func(*sql.Rows) error) error

func renewalSQL(count int) string {
	pairs := strings.Repeat(",(?,?)", count)[1:]
	return `UPDATE messages SET locked_until=MAX(locked_until, ?)
		   WHERE state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` AND queue=? AND (id, lock_token) IN (VALUES ` + pairs + `)
		 RETURNING id, lock_token, locked_until`
}

func (e *Engine) renewBatchStatement(ctx context.Context, queue string, q queueRow, rows []SettleItem, query renewalQuery) (map[string]int64, error) {
	// ONE statement: the write and the report of what it touched are the same UPDATE ... RETURNING.
	// A separate follow-up SELECT would put another round trip between the deadline and its commit,
	// eating into the very lease it is trying to extend.
	deadlines := make(map[string]int64, len(rows)) // the committed locked_until, per (seq, token)
	args := pairArgs(queue, rows)
	err := query(ctx,
		// MAX(locked_until, ?): a renewal may only ever EXTEND a lease, never pull it back. Two
		// renewals can race (a retry, a concurrent renewer), and the loser writing its older
		// deadline would shorten a lock the winner had already pushed out.
		//
		// RETURNING the committed deadline — not just the row — so the caller can check it against
		// the clock AFTER the statement finished. Whether a lease is live is a fact about the
		// moment we answer, not the moment we asked.
		renewalSQL(len(rows)),
		// The deadline is built per ATTEMPT, once a connection is already held — see queryFresh.
		// Computed any earlier, a backoff (or a wait for a free connection) could leave it in the
		// past by the time the successful attempt commits: the row would report Ok while the reaper
		// reclaimed it at once.
		func() []any {
			now := e.now()
			return append([]any{queueLockUntil(q, now), now, now}, args...)
		},
		func(sel *sql.Rows) error {
			// An item whose lock was lost, or whose token is wrong, matches no row: it is simply
			// absent from the RETURNING set and its Ok stays false. That is Renew's contract, not
			// an error.
			//
			// And a row we DID write is only reported Ok if the deadline it now carries is still in
			// the future — read here, once the statement has completed. On a slow remote store the
			// write itself can take longer than a short lease, in which case the deadline we just
			// committed is already spent and the reaper may take the message at any moment. Saying
			// Ok there would be a lie, and the caller would settle a message it no longer holds.
			// Collect first, judge afterwards. Sampling the clock BEFORE draining the rows would
			// be judging the lease against a moment that has already passed: SQLite does not even
			// finalize the statement's implicit transaction until RETURNING reaches EOF, so the
			// lease can expire while we are still reading the rows that announce it (codex).
			type row struct {
				key   string
				until int64
			}
			var got []row
			for sel.Next() {
				var id, until int64
				var tok string
				if err := sel.Scan(&id, &tok, &until); err != nil {
					return err
				}
				got = append(got, row{settleKey(id, tok), until})
			}
			if err := sel.Err(); err != nil {
				return err
			}
			now := e.now() // AFTER EOF: the statement is done, so this is when the answer is true
			for _, r := range got {
				if r.until > now {
					deadlines[r.key] = r.until
				}
			}
			return nil
		})
	if err != nil {
		return nil, err
	}
	return deadlines, nil
}

func renewalResults(items []SettleItem, deadlines map[string]int64) []SettleResult {
	out := make([]SettleResult, len(items))
	for i, it := range items {
		out[i].SeqNumber = it.SeqNumber
		if it.LockToken != "" {
			if until, ok := deadlines[settleKey(it.SeqNumber, it.LockToken)]; ok {
				out[i].Ok, out[i].LockedUntilMs = true, until
			}
		}
	}
	return out
}

// SettleItem identifies one message to settle in a batch (fenced on LockToken).
type SettleItem struct {
	SeqNumber int64
	LockToken string
}

// SettleResult is the per-item outcome of a batch settle.
type SettleResult struct {
	SeqNumber int64
	Ok        bool // true = succeeded (or a live receipt replays this exact settlement request)
	// LockedUntilMs is the deadline a RenewBatch actually committed (0 for other operations). The
	// caller needs it: without the new deadline it cannot know when to renew again, and would
	// either hammer the broker or let the lease it just extended lapse.
	LockedUntilMs int64
}

// CompleteBatch completes many messages in ONE TRANSACTION and one round-trip — the broker-side fix
// for the drain N+1 (Receive returns a batch, but settling it one-by-one is one HTTP call per
// message). Each item is fenced on its own lock_token and recorded idempotently, exactly like
// Complete; a per-item failure (expired/wrong token) returns Ok=false rather than failing the
// whole batch.
//
// Like RenewBatch it is SET-BASED — a fixed number of statements, not one (or two) per message.
// Against a remote Turso/libSQL store every statement is its own round trip, so the old
// item-by-item loop made a 256-message settle ~512 remote round trips, on the very RPC whose
// latency lets the batch's own locks expire while it runs (review round-3).
//
// Unlike RenewBatch it may span several statements (it chunks), because completion is TERMINAL:
// a message deleted by an earlier chunk cannot un-delete itself while a later chunk runs. Renewal
// makes a claim about the future — "this lease is live" — which is why it must fit in one
// statement; completion only reports what already happened.
func (e *Engine) CompleteBatch(ctx context.Context, queue string, items []SettleItem) ([]SettleResult, error) {
	out := make([]SettleResult, len(items))
	for i, it := range items {
		out[i] = SettleResult{SeqNumber: it.SeqNumber}
	}
	rows := fencible(items)
	if len(rows) == 0 {
		return out, nil
	}
	if e.db.isRemoteHTTP() && len(rows) <= settleChunk {
		if fastOut, handled, err := e.tryFastSettleRemote(ctx, &settleFastPlan{
			kind:  settleOpCompleteBatch,
			queue: queue,
			op:    "completed",
			items: items,
			rows:  rows,
		}); handled {
			return fastOut, err
		}
	}

	settled := make(map[string]bool, len(rows))  // (seq, token) pairs this call actually deleted
	replayed := make(map[string]bool, len(rows)) // (seq, token) pairs with a live receipt from an earlier settle
	var removed int64
	var anyGroup bool

	err := e.inTx(e.leaseWriteContext(ctx), func(ctx context.Context, tx *txn) error {
		// The remote inTx may replay this closure — never inherit a previous attempt's results.
		removed = 0
		anyGroup = false
		for k := range settled {
			delete(settled, k)
		}
		for k := range replayed {
			delete(replayed, k)
		}

		// 1. DELETE FIRST — and let RETURNING say which rows it actually took.
		//
		//    Two reasons, and the order of the statements is the whole design here.
		//
		//    The write must come first because on a remote libSQL store BeginTx issues a DEFERRED
		//    BEGIN: the transaction's snapshot is fixed by its FIRST statement. Opening with a
		//    SELECT would pin a READ snapshot, and then — several network round trips later — the
		//    DELETE could not upgrade it if anyone had committed in between, failing the whole
		//    settle with SQLITE_BUSY_SNAPSHOT under nothing worse than ordinary enqueue traffic
		//    (codex). Starting with the write takes the write lock up front.
		//
		//    And RETURNING makes the separate "which of these still exist?" SELECT unnecessary: the
		//    rows it hands back ARE the ones this call settled. Fewer round trips, and no window
		//    between looking and deleting.
		err := chunkPairs(rows, func(group []SettleItem, pairs string) error {
			// Each chunk has its own write time: later chunks cannot use leases
			// that expired while an earlier statement was running.
			now := e.now()
			sel, err := tx.QueryContext(ctx,
				`DELETE FROM messages WHERE state='locked' AND locked_until>? AND `+liveMessageQueueSQL+` AND queue=? AND (id, lock_token) IN (VALUES `+pairs+`)
					 RETURNING id, lock_token, CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`, append([]any{now, now}, pairArgs(queue, group)...)...)
			if err != nil {
				return err
			}
			for sel.Next() {
				var id int64
				var tok string
				var grp int
				if err := sel.Scan(&id, &tok, &grp); err != nil {
					sel.Close()
					return err
				}
				settled[settleKey(id, tok)] = true
				removed++
				if grp != 0 {
					anyGroup = true
				}
			}
			if err := sel.Err(); err != nil {
				sel.Close()
				return err
			}
			sel.Close()
			return nil
		})
		if err != nil {
			return err
		}

		// 2. Which items ALREADY had a live receipt — one written by an EARLIER call, not by this
		//    one? A receipt means a previous settle succeeded but its response was lost, so a
		//    re-Complete is an idempotent success rather than ErrLockLost.
		//
		//    A receipt vouches for ONE REQUEST: this queue, this seq, this token, this verb.
		//      - operation='completed': only a completion may vouch for a completion. A token
		//        abandoned, rejected or deferred earlier must come back ok=false, not a false
		//        success for a message still sitting in the queue (round-4 §3).
		//      - (queue, seq_number, lock_token): and it must be THIS message. Matching the token
		//        alone let CompleteBatch(seqB, tokenA) find tokenA's receipt and report ok for a
		//        message it never touched — even in another queue (round-5 §3).
		//      - args='': Complete takes no arguments that change its effect, so its receipts
		//        carry the empty key. Writing it explicitly (rather than leaving args out of the
		//        query) is what keeps a batch completion from matching an Abandon's receipt when a
		//        future verb starts sharing this path.
		//
		//    It must also run BEFORE step 3 writes receipts of its own, or a batch carrying
		//    (wrongSeq, T) beside the valid (liveSeq, T) would see the receipt THIS batch just
		//    wrote and vouch for the wrong pair too.
		for start := 0; start < len(rows); start += settleChunk {
			end := start + settleChunk
			if end > len(rows) {
				end = len(rows)
			}
			group := rows[start:end]
			now := e.now()
			args := make([]any, 0, 5+2*len(group))
			args = append(args, now, "completed", "", queue, now)
			for _, it := range group {
				args = append(args, it.SeqNumber, it.LockToken)
			}
			rec, err := tx.QueryContext(ctx,
				`SELECT seq_number, lock_token FROM settlement_receipts
				   WHERE expires_at>? AND operation=? AND args=? AND queue=?
				     AND EXISTS (SELECT 1 FROM queues q WHERE q.name=settlement_receipts.queue
				                 AND q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?))
				     AND (seq_number, lock_token) IN (VALUES `+
					strings.Repeat(",(?,?)", len(group))[1:]+`)`, args...)
			if err != nil {
				return err
			}
			for rec.Next() {
				var seq int64
				var tok string
				if err := rec.Scan(&seq, &tok); err != nil {
					rec.Close()
					return err
				}
				replayed[settleKey(seq, tok)] = true
			}
			if err := rec.Err(); err != nil {
				rec.Close()
				return err
			}
			rec.Close()
		}

		tx.record(queue, "completed", removed)
		// 3. One receipt per Complete request this call settled — a replay must match the queue,
		//    seq, token, completed verb, and empty args to succeed instead of ErrLockLost.
		return chunkPairs(rows, func(group []SettleItem, _ string) error {
			now := e.now()
			recArgs := make([]any, 0, 7*len(group))
			var vals strings.Builder
			for _, it := range group {
				if !settled[settleKey(it.SeqNumber, it.LockToken)] {
					continue
				}
				if vals.Len() > 0 {
					vals.WriteByte(',')
				}
				vals.WriteString("(?,?,?,?,?,?,?)")
				recArgs = append(recArgs,
					it.LockToken, queue, it.SeqNumber, "completed", "", now, boundedDeadlineMs(now, settlementTTLMs, 0))
			}
			if vals.Len() == 0 {
				return nil
			}
			_, err := tx.ExecContext(ctx,
				`INSERT OR REPLACE INTO settlement_receipts(lock_token,queue,seq_number,operation,args,created_at,expires_at)
				 VALUES `+vals.String(), recArgs...)
			return err
		})
	})
	if err != nil {
		return nil, err
	}

	for i, it := range items {
		if it.LockToken == "" {
			continue // Ok stays false
		}
		// Settled now, or already completed by the exact same request (lost-response replay).
		k := settleKey(it.SeqNumber, it.LockToken)
		out[i].Ok = settled[k] || replayed[k]
	}
	if (removed > 0 || len(replayed) > 0) && e.shouldNotifyOrderedSettlement(queue, anyGroup) {
		e.note.notify(queue)
	}
	return out, nil
}
