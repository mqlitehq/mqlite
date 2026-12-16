package engine

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
	"github.com/mqlitehq/mqlite/internal/receivegate"
)

func randToken() string {
	b := make([]byte, 16)
	// Lock tokens fence settlement and are part of the idempotency receipts' key — everything
	// downstream assumes they are unique. If the system CSPRNG fails there is no
	// safe fallback (an all-zero token would let any caller settle any claim), so
	// crash loudly instead of degrading silently (MQLITE-63 / review F12).
	if _, err := rand.Read(b); err != nil {
		panic("mqlite: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b)
}

// claimSQLFor picks the claim statement for a queue's ordering mode. strict_fifo
// uses the global head-of-line variant; standard and group_fifo share the
// per-group FIFO statement (their claim eligibility is identical — group_fifo
// only differs by requiring a GroupID at send time).
func claimSQLFor(ordering OrderingMode, remote bool) string {
	if remote {
		if ordering == OrderStrictFIFO {
			return remoteClaimStrictSQL
		}
		return remoteClaimSQL
	}
	if ordering == OrderStrictFIFO {
		return claimStrictSQL
	}
	return claimSQL
}

// firstClaimSQLFor picks the write-first claim used at the start of a Receive
// transaction. Besides message eligibility, it fences the cached queue fields
// that determine claim ordering, lease length and lifetime. An AttemptID adds a
// live-record guard so a replay cannot lock another message before it is
// recognized by the zero-row classification path.
func firstClaimSQLFor(ordering OrderingMode, withAttempt, remote bool) string {
	if remote {
		if ordering == OrderStrictFIFO {
			if withAttempt {
				return remoteFirstClaimStrictAttemptSQL
			}
			return remoteFirstClaimStrictSQL
		}
		if withAttempt {
			return remoteFirstClaimAttemptSQL
		}
		return remoteFirstClaimSQL
	}
	if ordering == OrderStrictFIFO {
		if withAttempt {
			return firstClaimStrictAttemptSQL
		}
		return firstClaimStrictSQL
	}
	if withAttempt {
		return firstClaimAttemptSQL
	}
	return firstClaimSQL
}

const claimUpdatePrefix = `
UPDATE messages
   SET state='locked', locked_until=?, lock_token=?, delivery_count=delivery_count+1
 WHERE id = (`

const claimUnfencedCandidate = `
   SELECT m.id FROM messages m
    WHERE m.queue=?`

const claimFencedCandidate = `
   SELECT m.id FROM queues q
   JOIN messages m ON m.queue=q.name
    WHERE q.name=? AND q.lifecycle_state='active'
      AND (q.expires_at=0 OR q.expires_at>?)
      AND q.lock_duration_ms=? AND q.ordering_mode=? AND q.expires_at=?`

const claimAttemptGuard = `
      AND NOT EXISTS (
          SELECT 1 FROM receive_attempts ra
           WHERE ra.queue=q.name AND ra.attempt_id=? AND ra.expires_at>?)`

const claimMessageEligibility = `
      AND m.state='active'
      AND m.visible_at<=? AND (m.expires_at=0 OR m.expires_at>?)`

const claimGroupHeadEligibility = `
      AND ( m.group_id IS NULL
         OR NOT (  -- MQLITE-22: one EXISTS per in-flight state, each a single
                   -- state= equality so SQLite seeks the covering index
                   -- idx_msg_group_inflight(queue,group_id,state,locked_until) by
                   -- its (queue,group_id,state) prefix instead of a backward rowid
                   -- scan. (group_id IS NULL short-circuits first, so these run
                   -- only for grouped messages.) Do NOT merge back into one
                   -- NOT EXISTS with state IN(...) / an OR of states: that plans as
                   -- a rowid scan, O(n) per candidate, O(n^2) to drain a deep
                   -- blocked backlog — the r1 incident, on the ordered path.
              EXISTS ( SELECT 1 FROM messages b
                        WHERE b.queue=m.queue AND b.group_id=m.group_id
                          AND b.state='deferred' AND b.id < m.id )
           OR EXISTS ( SELECT 1 FROM messages b
                        WHERE b.queue=m.queue AND b.group_id=m.group_id
                          AND b.state='scheduled' AND b.id < m.id )
           OR EXISTS ( SELECT 1 FROM messages b
                        WHERE b.queue=m.queue AND b.group_id=m.group_id
                          AND b.state='locked' AND b.id < m.id ) ) )`

const claimStrictHeadEligibility = `
      AND NOT (  -- MQLITE-22: one EXISTS per in-flight state (single state=
                 -- equality each) so each seeks an index instead of a backward
                 -- rowid scan: deferred -> idx_msg_deferred(queue,id),
                 -- scheduled -> idx_msg_sched_head(queue,id), locked ->
                 -- idx_msg_locked_head(queue,id). Same reasoning as claimSQL; do
                 -- NOT collapse back.
              EXISTS ( SELECT 1 FROM messages b
                        WHERE b.queue=m.queue
                          AND b.state='deferred' AND b.id < m.id )
           OR EXISTS ( SELECT 1 FROM messages b
                        WHERE b.queue=m.queue
                          AND b.state='scheduled' AND b.id < m.id )
           OR EXISTS ( SELECT 1 FROM messages b
                        WHERE b.queue=m.queue
                          AND b.state='locked' AND b.id < m.id ) )`

// Remote TEXT result serialization can stop at an embedded NUL (MQLITE-197) even though the
// stored value is complete. Project caller-owned text as BLOB so the existing
// Hrana base64 decoder and sql.NullString.Scan preserve every byte and SQL NULL.
// This changes only returned values; storage, predicates and indexes stay intact.
const claimResultColumns = `id, body, delivery_count, group_id, message_id, correlation_id,
          reply_to, subject, content_type, properties, enqueued_at, locked_until`
const remoteClaimResultColumns = `id, body, delivery_count,
          CAST(group_id AS BLOB) AS group_id, CAST(message_id AS BLOB) AS message_id,
          CAST(correlation_id AS BLOB) AS correlation_id, CAST(reply_to AS BLOB) AS reply_to,
          CAST(subject AS BLOB) AS subject, CAST(content_type AS BLOB) AS content_type,
          properties, enqueued_at, locked_until`

func messageClaimResultColumns(remote bool) string {
	if remote {
		return remoteClaimResultColumns
	}
	return claimResultColumns
}

const claimCandidateEnd = `
    ORDER BY m.id ASC LIMIT 1)
RETURNING `
const claimCandidateSuffix = claimCandidateEnd + claimResultColumns
const remoteClaimCandidateSuffix = claimCandidateEnd + remoteClaimResultColumns

// claimSQL atomically locks the eligible head message (design §5.2 + §11.1).
// Only state='active' is claimable — this keeps the hot path on the partial
// idx_msg_active(queue,id) index (O(log n) even with a deep backlog). Expired
// locks are returned to 'active' by the reaper (§8.8), so visibility-timeout
// redelivery happens within the reaper interval rather than on the claim path.
// group_id IS NULL  -> the message is its own group (never group-blocked);
// otherwise the group head is released only when no earlier same-group message
// is still locked/deferred/scheduled (in-order, FIFO-per-group).
// The locked probe deliberately ignores locked_until (MQLITE-56): an expired
// lock keeps blocking its group until the reaper resettles the head, so a
// consumer timeout stalls the group for ≤ the reaper interval instead of
// letting successors overtake the head (out-of-order delivery) — SQS FIFO
// behaves the same way. A slow-but-alive consumer should Renew instead.
const claimSQL = claimUpdatePrefix + claimUnfencedCandidate + claimMessageEligibility +
	claimGroupHeadEligibility + claimCandidateSuffix

// claimStrictSQL is the strict_fifo variant: identical to claimSQL except the
// per-group head condition is replaced by a *global* head-of-line block — a
// message is claimable only when no earlier id in the queue is still in flight
// (locked/deferred/scheduled), regardless of group. The whole queue therefore
// delivers strictly one-at-a-time in id order. Parameter layout is identical to
// claimSQL (lockUntil, token, queue, now, now) so claimOneTx just swaps the
// SQL string per the queue's ordering mode. Like claimSQL, the locked probe
// ignores locked_until (MQLITE-56) so an expired lock never lets successors
// overtake the head.
const claimStrictSQL = claimUpdatePrefix + claimUnfencedCandidate + claimMessageEligibility +
	claimStrictHeadEligibility + claimCandidateSuffix

// These variants begin a Receive transaction with a write. libSQL and SQLite
// begin database/sql transactions as deferred transactions; reading queue
// metadata first can therefore create a read snapshot that later fails to
// upgrade when another writer commits. The UPDATE both acquires write intent and
// proves that the cached claim configuration still names a live queue. A zero
// row result is classified afterwards inside the now-write transaction.
const firstClaimSQL = claimUpdatePrefix + claimFencedCandidate + claimMessageEligibility +
	claimGroupHeadEligibility + claimCandidateSuffix

const firstClaimStrictSQL = claimUpdatePrefix + claimFencedCandidate + claimMessageEligibility +
	claimStrictHeadEligibility + claimCandidateSuffix

const firstClaimAttemptSQL = claimUpdatePrefix + claimFencedCandidate + claimAttemptGuard +
	claimMessageEligibility + claimGroupHeadEligibility + claimCandidateSuffix

const firstClaimStrictAttemptSQL = claimUpdatePrefix + claimFencedCandidate + claimAttemptGuard +
	claimMessageEligibility + claimStrictHeadEligibility + claimCandidateSuffix

const remoteClaimSQL = claimUpdatePrefix + claimUnfencedCandidate + claimMessageEligibility +
	claimGroupHeadEligibility + remoteClaimCandidateSuffix
const remoteClaimStrictSQL = claimUpdatePrefix + claimUnfencedCandidate + claimMessageEligibility +
	claimStrictHeadEligibility + remoteClaimCandidateSuffix
const remoteFirstClaimSQL = claimUpdatePrefix + claimFencedCandidate + claimMessageEligibility +
	claimGroupHeadEligibility + remoteClaimCandidateSuffix
const remoteFirstClaimStrictSQL = claimUpdatePrefix + claimFencedCandidate + claimMessageEligibility +
	claimStrictHeadEligibility + remoteClaimCandidateSuffix
const remoteFirstClaimAttemptSQL = claimUpdatePrefix + claimFencedCandidate + claimAttemptGuard +
	claimMessageEligibility + claimGroupHeadEligibility + remoteClaimCandidateSuffix
const remoteFirstClaimStrictAttemptSQL = claimUpdatePrefix + claimFencedCandidate + claimAttemptGuard +
	claimMessageEligibility + claimStrictHeadEligibility + remoteClaimCandidateSuffix

// claimPrevTokenGuard gates follow-up claims inside a 1-RTT multi-message
// remote claim batch so that if the fenced first claim matched zero rows (empty
// queue, config drift, expired queue, or existing live attempt), every
// subsequent claim statement short-circuits with zero side effects.
const claimPrevTokenGuard = `
      AND EXISTS (SELECT 1 FROM messages prev
                   WHERE prev.queue=? AND prev.lock_token=? AND prev.state='locked')`

const remoteChainedClaimSQL = claimUpdatePrefix + claimUnfencedCandidate + claimPrevTokenGuard +
	claimMessageEligibility + claimGroupHeadEligibility + remoteClaimCandidateSuffix

// Receive claims up to opts.MaxMessages messages (Peek-Lock by default), with
// long-poll up to opts.WaitMs (clamped to 20s, §11.3).
func (e *Engine) Receive(ctx context.Context, queue string, opts ReceiveOptions) ([]*Message, error) {
	if opts.Mode != PeekLock && opts.Mode != ReceiveAndDelete {
		return nil, fmt.Errorf("%w: unknown receive mode %d", ErrInvalidArgument, opts.Mode)
	}
	max := opts.MaxMessages
	if max <= 0 {
		max = 1
	}
	if max > 256 {
		max = 256
	}
	wait := opts.WaitMs
	if wait < 0 {
		wait = 0
	}
	if wait > 20000 {
		wait = 20000
	}
	deadline := boundedDeadlineMs(e.now(), wait, 0)
	gate := receivegate.FromContext(ctx)
	var drain <-chan struct{}
	if gate != nil {
		drain = gate.Done()
	}
	confirmedEmpty := false
	wokeFromNotify := false

	for {
		// TryEnterClaim and Gate.Stop share one mutex. A true result is the
		// linearization point at which this metadata-read + claim round becomes
		// admitted and may finish; false means broker drain won and no database
		// operation may start. Never cancel ctx here: a remote commit whose
		// acknowledgement races shutdown must return its real result/error, not be
		// disguised as an empty long poll.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if gate != nil && !gate.TryEnterClaim() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			select {
			case <-e.closed:
				return nil, ErrClosed
			default:
			}
			if confirmedEmpty {
				return nil, nil
			}
			return nil, receivegate.ErrDraining
		}
		q, err := e.loadQueue(ctx, queue)
		if err != nil {
			return nil, err
		}
		// Register before the transactional recheck. Release on every exit so
		// timeouts and high-cardinality queue churn cannot retain notifier keys.
		var ch <-chan struct{}
		release := func() {}
		if wait > 0 {
			ch, release = e.note.subscribe(queue)
		}
		msgs, err := e.claimRoundWithHint(ctx, q, max, opts.Mode, opts.AttemptID, wokeFromNotify)
		wokeFromNotify = false
		if err != nil || len(msgs) > 0 || wait == 0 {
			release()
			return msgs, err
		}
		now := e.now()
		remaining := deadline - now
		// A subscription's fixed lifetime is also the latest instant a
		// long-poll may remain parked. Expiry is a pre-authorized forced
		// deletion, so do not wait for the background transition to wake us.
		if q.expiresAtMs > 0 && q.expiresAtMs-now < remaining {
			remaining = q.expiresAtMs - now
		}
		if remaining <= 0 {
			release()
			if q.expiresAtMs > 0 && q.expiresAtMs <= now {
				return nil, ErrQueueNotFound
			}
			return nil, nil
		}
		confirmedEmpty = true
		timer := time.NewTimer(time.Duration(remaining) * time.Millisecond)
		if gate != nil {
			gate.MarkParked()
		}
		select {
		case <-ch:
			timer.Stop()
			wokeFromNotify = true
		case <-timer.C:
		case <-drain:
			timer.Stop()
			release()
			// Preserve an already-observable caller cancellation or engine close.
			// Only the broker-owned gate itself is the successful empty result.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			select {
			case <-e.closed:
				return nil, ErrClosed
			default:
			}
			return nil, nil
		case <-ctx.Done():
			timer.Stop()
			release()
			return nil, ctx.Err()
		case <-e.closed:
			// Close() wakes every long-poll waiter. Without this arm the waiter slept out its
			// full window — up to 20s — AFTER Close returned, against an engine that was already
			// torn down (round-8). The claim rounds themselves are covered by the admission gate;
			// this covers the one place a Receive parks outside it.
			timer.Stop()
			release()
			return nil, ErrClosed
		}
		release()
	}
}

// remoteProbeQueueActive checks queue liveness, up to remoteReceiveProbeLimit
// claimable active messages, and (when attemptID != "") whether a live
// receive_attempts record already exists (plus its compact JSON payload when
// <= maxFastAttemptBlobBytes), using the remote read pool so empty Receive
// polls — including managed Receiver polls with AttemptID — stay off the
// single-writer admission queue.
func (e *Engine) remoteProbeQueueActive(ctx context.Context, queue, attemptID string) (activeCount int, attemptBlob string, hasAttempt bool, err error) {
	var state string
	var expiresAt int64
	var found bool
	var probeNow int64
	if attemptID == "" {
		const probeSQL = `
			SELECT q.lifecycle_state, q.expires_at,
			       (SELECT COUNT(*) FROM (
			          SELECT 1 FROM messages m
			           WHERE m.queue=q.name AND m.state='active'
			             AND m.visible_at<=? AND (m.expires_at=0 OR m.expires_at>?)
			           LIMIT ?))
			  FROM queues q
			 WHERE q.name=?`
		sr, handled, perr := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
			probeNow = e.now()
			return libsqlcompat.PipelineStmt{
				SQL:      probeSQL,
				Args:     []any{probeNow, probeNow, remoteReceiveProbeLimit, queue},
				WantRows: true,
			}
		})
		if handled {
			if perr != nil {
				return 0, "", false, perr
			}
			if len(sr.Rows) > 0 && len(sr.Rows[0]) == 3 {
				s, sOK := pipelineRowQueueName(sr.Rows[0][0])
				exp, eOK := sr.Rows[0][1].(int64)
				cnt, cOK := sr.Rows[0][2].(int64)
				if !sOK || !eOK || !cOK {
					return 0, "", false, fmt.Errorf("mqlite: invalid remote probe row")
				}
				found, state, expiresAt, activeCount = true, s, exp, int(cnt)
			}
		} else {
			err = e.db.queryFresh(ctx, probeSQL,
				func() []any {
					found = false
					activeCount = 0
					probeNow = e.now()
					return []any{probeNow, probeNow, remoteReceiveProbeLimit, queue}
				},
				func(rows *sql.Rows) error {
					if rows.Next() {
						found = true
						return rows.Scan(&state, &expiresAt, &activeCount)
					}
					return rows.Err()
				})
		}
	} else {
		const probeAttemptSQL = `
			SELECT q.lifecycle_state, q.expires_at,
			       (SELECT COUNT(*) FROM (
			          SELECT 1 FROM messages m
			           WHERE m.queue=q.name AND m.state='active'
			             AND m.visible_at<=? AND (m.expires_at=0 OR m.expires_at>?)
			           LIMIT ?)),
			       (SELECT CASE WHEN LENGTH(ra.response) <= ? THEN ra.response ELSE '' END
			          FROM receive_attempts ra
			         WHERE ra.queue=q.name AND ra.attempt_id=? AND ra.expires_at>?
			         LIMIT 1)
			  FROM queues q
			 WHERE q.name=?`
		sr, handled, perr := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
			probeNow = e.now()
			return libsqlcompat.PipelineStmt{
				SQL:      probeAttemptSQL,
				Args:     []any{probeNow, probeNow, remoteReceiveProbeLimit, maxFastAttemptBlobBytes, attemptID, probeNow, queue},
				WantRows: true,
			}
		})
		if handled {
			if perr != nil {
				return 0, "", false, perr
			}
			if len(sr.Rows) > 0 && len(sr.Rows[0]) == 4 {
				s, sOK := pipelineRowQueueName(sr.Rows[0][0])
				exp, eOK := sr.Rows[0][1].(int64)
				cnt, cOK := sr.Rows[0][2].(int64)
				blob, blobValid, bOK := pipelineRowNullableString(sr.Rows[0][3])
				if !sOK || !eOK || !cOK || !bOK {
					return 0, "", false, fmt.Errorf("mqlite: invalid remote attempt probe row")
				}
				found, state, expiresAt, activeCount, attemptBlob, hasAttempt = true, s, exp, int(cnt), blob, blobValid
			}
		} else {
			var blob sql.NullString
			err = e.db.queryFresh(ctx, probeAttemptSQL,
				func() []any {
					found = false
					activeCount = 0
					attemptBlob = ""
					hasAttempt = false
					blob = sql.NullString{}
					probeNow = e.now()
					return []any{probeNow, probeNow, remoteReceiveProbeLimit, maxFastAttemptBlobBytes, attemptID, probeNow, queue}
				},
				func(rows *sql.Rows) error {
					if rows.Next() {
						found = true
						if serr := rows.Scan(&state, &expiresAt, &activeCount, &blob); serr != nil {
							return serr
						}
						attemptBlob = blob.String
						hasAttempt = blob.Valid
						return nil
					}
					return rows.Err()
				})
		}
	}
	if err != nil {
		return 0, "", false, err
	}
	if !found || state != "active" || (expiresAt > 0 && expiresAt <= probeNow) {
		e.invalidateLifecycle(queue)
		return 0, "", false, ErrQueueNotFound
	}
	return activeCount, attemptBlob, hasAttempt, nil
}

func (e *Engine) fastReceiveClaimCount(q queueRow, max, activeCount int) (int, bool) {
	wantK := max
	if q.ordering == OrderStrictFIFO {
		wantK = 1
	}
	if activeCount > 0 && activeCount < wantK {
		wantK = activeCount
	}
	if wantK <= 0 {
		return 0, false
	}
	if wantK == 1 {
		return 1, true
	}
	// Remote PeekLock Receive uses a bounded 1-RTT Hrana batch up to the
	// worst-case response byte budget (<= maxFastBatchClaim, 16 by default).
	// Requests above that cap return up to the bounded batch in one write RTT
	// instead of falling back to an O(max * RTT) interactive transaction that
	// stalls the remote writer and can expire early leases before returning.
	// Only a lowered maxResponseBytes unable to hold even two worst-case
	// messages falls back to per-row byte accounting in claimRound/claimUpTo.
	budgetCap := e.maxFastBatchByBudget()
	if budgetCap < 2 {
		return 0, false
	}
	if wantK > budgetCap {
		wantK = budgetCap
	}
	return wantK, true
}

func (e *Engine) claimRoundWithHint(ctx context.Context, q queueRow, max int, mode ReceiveMode, attemptID string, wokeFromNotify bool) ([]*Message, error) {
	if !e.db.isRemoteHTTP() {
		return e.claimRound(ctx, q, max, mode, attemptID)
	}
	if attemptID != "" {
		if wokeFromNotify && mode == PeekLock && (max == 1 || q.ordering == OrderStrictFIFO) && utf8.ValidString(attemptID) {
			msgs, handled, err := e.tryFastReceiveRemote(ctx, q, 1, attemptID)
			if err != nil {
				return nil, err
			}
			if handled && len(msgs) > 0 {
				return msgs, nil
			}
		}
		activeCount, attemptBlob, hasAttempt, err := e.remoteProbeQueueActive(ctx, q.name, attemptID)
		if err != nil {
			return nil, err
		}
		if !hasAttempt && activeCount == 0 {
			return nil, nil
		}
		flightKey := attemptFlightKey{queue: q.name, attemptID: attemptID, mode: mode}
		if !hasAttempt && mode == PeekLock && utf8.ValidString(attemptID) {
			if wantK, ok := e.fastReceiveClaimCount(q, max, activeCount); ok {
				flight, leader, ferr := e.acquireAttemptFlight(ctx, flightKey)
				if ferr != nil {
					return nil, ferr
				}
				if leader {
					var (
						msgs       []*Message
						handled    bool
						replayBlob string
					)
					func() {
						defer func() { e.releaseAttemptFlight(flightKey, flight, replayBlob) }()
						msgs, handled, err = e.tryFastReceiveRemote(ctx, q, wantK, attemptID)
						if err == nil && handled && len(msgs) > 0 {
							replayBlob, _ = encodeCompactPeekLockAttempt(msgs)
						}
					}()
					if err != nil {
						return nil, err
					}
					if handled && len(msgs) > 0 {
						return msgs, nil
					}
				} else if flight.replayBlob != "" {
					msgs, rOut, rerr := e.tryFastReplayAttemptRemoteRead(ctx, q, attemptID, flight.replayBlob)
					if rerr != nil {
						return nil, rerr
					}
					if rOut == attemptRemoteDone {
						return msgs, nil
					}
				}
				// Re-probe before opening a write tx so a lost consumer race
				// re-parks cleanly without acquiring the remote writer, or
				// picks up a concurrent caller's stored attempt for replay.
				activeCount, attemptBlob, hasAttempt, err = e.remoteProbeQueueActive(ctx, q.name, attemptID)
				if err != nil {
					return nil, err
				}
				if !hasAttempt && activeCount == 0 {
					return nil, nil
				}
			}
		}
		if hasAttempt && mode == PeekLock && utf8.ValidString(attemptID) {
			// Up to two passes: coalesce concurrent retries for the same
			// (queue, attemptID) so one leader executes the 1-RTT live-replay /
			// CAS-delete + bounded-reclaim write batch while concurrent siblings
			// verify and replay the resulting live batch in parallel on the read pool.
			prevBlob := ""
			for pass := 0; pass < 2 && hasAttempt && attemptBlob != "" && attemptBlob != prevBlob; pass++ {
				prevBlob = attemptBlob
				flight, leader, ferr := e.acquireAttemptFlight(ctx, flightKey)
				if ferr != nil {
					return nil, ferr
				}
				if !leader {
					if flight.replayBlob != "" {
						msgs, rOut, rerr := e.tryFastReplayAttemptRemoteRead(ctx, q, attemptID, flight.replayBlob)
						if rerr != nil {
							return nil, rerr
						}
						if rOut == attemptRemoteDone {
							return msgs, nil
						}
					}
				} else {
					var (
						msgs         []*Message
						writeOutcome attemptRemoteOutcome
						replayBlob   string
						werr         error
					)
					func() {
						defer func() { e.releaseAttemptFlight(flightKey, flight, replayBlob) }()
						reclaimActive := activeCount
						msgs, writeOutcome, replayBlob, werr = e.tryFastReceiveAttemptRemote(ctx, q, max, reclaimActive, attemptID, attemptBlob)
						if werr == nil && writeOutcome == attemptRemoteReplayExpired {
							// Replay was still live at usedNow but crossed its deadline
							// during the remote RTT. Re-run once immediately at e.now()
							// to CAS-delete the now-expired row and reclaim fresh leases.
							if max > reclaimActive {
								reclaimActive = max
							}
							msgs, writeOutcome, replayBlob, werr = e.tryFastReceiveAttemptRemote(ctx, q, max, reclaimActive, attemptID, attemptBlob)
						}
						if werr != nil || writeOutcome != attemptRemoteDone {
							replayBlob = ""
						}
					}()
					if werr != nil {
						return nil, werr
					}
					if writeOutcome == attemptRemoteDone {
						return msgs, nil
					}
					if writeOutcome == attemptRemoteReplayExpired {
						return nil, fmt.Errorf("%w: delivery lease expired before response return", ErrUnavailable)
					}
				}
				activeCount, attemptBlob, hasAttempt, err = e.remoteProbeQueueActive(ctx, q.name, attemptID)
				if err != nil {
					return nil, err
				}
				if !hasAttempt && activeCount == 0 {
					return nil, nil
				}
				if !hasAttempt {
					if wantK, ok := e.fastReceiveClaimCount(q, max, activeCount); ok {
						msgs, handled, err := e.tryFastReceiveRemote(ctx, q, wantK, attemptID)
						if err != nil {
							return nil, err
						}
						if handled && len(msgs) > 0 {
							return msgs, nil
						}
					}
					break
				}
			}
		}
		msgs, staleCleared, refreshed, err := e.claimRoundRemote(ctx, q, max, mode, attemptID)
		if err != nil {
			return nil, err
		}
		if staleCleared {
			// A fallback path (e.g., legacy >32-lease stale attempt or metadata
			// drift) cleared the invalid attempt row without running an O(max*RTT)
			// interactive claim loop. Re-enter the bounded 1-RTT remote claim path.
			activeCount, attemptBlob, hasAttempt, err = e.remoteProbeQueueActive(ctx, refreshed.name, attemptID)
			if err != nil {
				return nil, err
			}
			if !hasAttempt && activeCount == 0 {
				return nil, nil
			}
			if !hasAttempt {
				if wantK, ok := e.fastReceiveClaimCount(refreshed, max, activeCount); ok {
					msgs, handled, err := e.tryFastReceiveRemote(ctx, refreshed, wantK, attemptID)
					if err != nil {
						return nil, err
					}
					if handled && len(msgs) > 0 {
						return msgs, nil
					}
				}
			} else if attemptBlob != "" {
				msgs, rOut, err := e.tryFastReplayAttemptRemoteRead(ctx, refreshed, attemptID, attemptBlob)
				if err != nil {
					return nil, err
				}
				if rOut == attemptRemoteDone {
					return msgs, nil
				}
				reclaimActive := activeCount
				if rOut == attemptRemoteReplayExpired && reclaimActive < max {
					reclaimActive = max
				}
				msgs, wOut, _, err := e.tryFastReceiveAttemptRemote(ctx, refreshed, max, reclaimActive, attemptID, attemptBlob)
				if err != nil {
					return nil, err
				}
				if wOut == attemptRemoteDone {
					return msgs, nil
				}
			}
			return e.claimRound(ctx, refreshed, max, mode, attemptID)
		}
		return msgs, nil
	}
	if wokeFromNotify && (max == 1 || q.ordering == OrderStrictFIFO) && mode == PeekLock {
		msgs, handled, err := e.tryFastReceiveRemote(ctx, q, 1, "")
		if err != nil {
			return nil, err
		}
		if handled && len(msgs) > 0 {
			return msgs, nil
		}
		// Another consumer may have won the notified message, or queue metadata
		// drifted. Probe on the read pool before opening a write transaction.
		activeCount, _, _, err := e.remoteProbeQueueActive(ctx, q.name, "")
		if err != nil || activeCount == 0 {
			return nil, err
		}
		return e.claimUpTo(ctx, q, max, mode)
	}
	activeCount, _, _, err := e.remoteProbeQueueActive(ctx, q.name, "")
	if err != nil {
		return nil, err
	}
	if activeCount == 0 {
		return nil, nil
	}
	if mode == PeekLock {
		if wantK, ok := e.fastReceiveClaimCount(q, max, activeCount); ok {
			msgs, handled, err := e.tryFastReceiveRemote(ctx, q, wantK, "")
			if err != nil {
				return nil, err
			}
			if handled && len(msgs) > 0 {
				return msgs, nil
			}
			activeCount, _, _, err = e.remoteProbeQueueActive(ctx, q.name, "")
			if err != nil || activeCount == 0 {
				return nil, err
			}
		}
	}
	return e.claimUpTo(ctx, q, max, mode)
}

// claimUpTo claims up to max messages in a SINGLE transaction — one commit for the whole
// batch instead of one per message. It reuses the same tx-scoped claim loop as the
// idempotent-receive path (claimUpToTx/claimOneTx). The single-writer connection is held
// for the batch, but writes serialize through it regardless, so this costs nothing and
// saves N-1 commits/fsyncs — the dominant cost when many consumers drain one queue
// concurrently (MQLITE-50). On a mid-batch error the whole batch rolls back (no orphaned
// locks); Receive discards a partial batch on error anyway.
func (e *Engine) claimUpTo(ctx context.Context, q queueRow, max int, mode ReceiveMode) ([]*Message, error) {
	var out []*Message
	err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		var err error
		out, err = e.claimUpToTx(ctx, tx, q, max, mode)
		return err
	})
	if err != nil {
		return nil, err
	}
	if mode == PeekLock && len(out) > 0 {
		return e.finalizeCommittedFreshPeekLock(q.name, "", "", StateActive, out, false, 0)
	}
	return out, nil
}

// ReceiveDeferred locks previously-deferred messages by seq_number (§8.7).
func (e *Engine) ReceiveDeferred(ctx context.Context, queue string, seqs ...int64) ([]*Message, error) {
	q, err := e.loadQueue(ctx, queue)
	if err != nil {
		return nil, err
	}
	if e.db.isRemoteHTTP() && len(seqs) > 0 {
		if msgs, handled, rerr := e.tryFastReceiveDeferredRemote(ctx, q, seqs); handled {
			return msgs, rerr
		}
	}
	var out []*Message
	var bytes int64
	for _, seq := range seqs {
		token := randToken()
		var (
			m                                                          Message
			groupID, messageID, correlationID, replyTo, subject, ctype sql.NullString
			props                                                      sql.NullString
		)
		// Each item keeps its existing independent commit. Read the clock only after
		// acquiring the writer, and again if a remote transaction must retry (MQLITE-108).
		err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
			q, err := e.checkQueueLiveTx(ctx, tx, queue)
			if err != nil {
				return err
			}
			now := e.now()
			if err := queueLiveAt(q, now); err != nil {
				return err
			}
			err = tx.QueryRowContext(ctx, `
			UPDATE messages
			   SET state='locked', locked_until=?, lock_token=?, delivery_count=delivery_count+1
			 WHERE id=? AND queue=? AND state='deferred'
			   AND (expires_at=0 OR expires_at>?)
			RETURNING `+messageClaimResultColumns(e.db.remote),
				queueLockUntil(q, now), token, seq, queue, now).Scan(
				&m.SeqNumber, &m.Body, &m.DeliveryCount, &groupID, &messageID,
				&correlationID, &replyTo, &subject, &ctype, &props, &m.EnqueuedAtMs, &m.LockedUntilMs)
			if err == nil {
				tx.record(queue, "delivered", 1)
				if m.DeliveryCount > 1 {
					tx.record(queue, "redelivered", 1)
				}
			}
			return err
		})
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if len(out) > 0 {
				live, _ := e.finalizeCommittedFreshPeekLock(queue, "", "", StateDeferred, out, false, 0)
				return live, err
			}
			return nil, err
		}
		m.LockToken = token
		m.GroupID = groupID.String
		m.MessageID = messageID.String
		m.CorrelationID = correlationID.String
		m.ReplyTo = replyTo.String
		m.Subject = subject.String
		m.ContentType = ctype.String
		m.Properties = parseProps(props)
		out = append(out, &m)
		size, err := responseMessageBytes(&m)
		if err != nil {
			live, _ := e.finalizeCommittedFreshPeekLock(queue, "", "", StateDeferred, out, false, 0)
			return live, err
		}
		bytes += size
		if bytes >= maxResponseBytes {
			break
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return e.finalizeCommittedFreshPeekLock(queue, "", "", StateDeferred, out, false, 0)
}

// queueLockUntil caps every subscription lease at its absolute lifetime. A
// caller may finish work before then, but no lock or renewal can claim that the
// subscription remains usable after its pre-authorized deletion instant.
func queueLockUntil(q queueRow, now int64) int64 {
	return boundedDeadlineMs(now, q.lockDurationMs, q.expiresAtMs)
}

// boundedDeadlineMs adds a relative millisecond duration without wrapping and
// then applies an optional absolute lifetime. Callers validate their durations;
// handling both signs here keeps the arithmetic safe for persisted values too.
func boundedDeadlineMs(now, durationMs, expiresAtMs int64) int64 {
	var deadline int64
	switch {
	case durationMs > 0 && now > math.MaxInt64-durationMs:
		deadline = math.MaxInt64
	case durationMs < 0 && now < math.MinInt64-durationMs:
		deadline = math.MinInt64
	default:
		deadline = now + durationMs
	}
	if expiresAtMs > 0 && expiresAtMs < deadline {
		return expiresAtMs
	}
	return deadline
}
