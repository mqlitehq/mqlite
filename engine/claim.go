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

type remoteActiveProbe struct {
	activeCount  int
	maxRawBytes  int64
	sumRawBytes  int64
	maxRespBytes int64
	sumRespBytes int64
	attemptBlob  string
	hasAttempt   bool
}

// remoteProbeQueueActive checks queue liveness, up to remoteReceiveProbeLimit
// claimable active messages together with conservative raw and response byte
// aggregates, and (when attemptID != "") whether a live receive_attempts record
// already exists (plus its compact JSON payload when <= maxFastAttemptBlobBytes),
// using the remote read pool so empty Receive polls — including managed Receiver
// polls with AttemptID — stay off the single-writer admission queue.
func (e *Engine) remoteProbeQueueActive(ctx context.Context, queue, attemptID string) (remoteActiveProbe, error) {
	var (
		state     string
		expiresAt int64
		found     bool
		probeNow  int64
		probe     remoteActiveProbe
		err       error
	)
	const probeCandCTE = `
		WITH cand AS (
			SELECT LENGTH(m.body) + COALESCE(LENGTH(CAST(m.properties AS BLOB)), 0)
			         + COALESCE(LENGTH(CAST(m.group_id AS BLOB)), 0)
			         + COALESCE(LENGTH(CAST(m.message_id AS BLOB)), 0)
			         + COALESCE(LENGTH(CAST(m.correlation_id AS BLOB)), 0)
			         + COALESCE(LENGTH(CAST(m.reply_to AS BLOB)), 0)
			         + COALESCE(LENGTH(CAST(m.subject AS BLOB)), 0)
			         + COALESCE(LENGTH(CAST(m.content_type AS BLOB)), 0) + 1024 AS raw_sz,
			       ((LENGTH(m.body) + 2) / 3) * 4 + COALESCE(LENGTH(CAST(m.properties AS BLOB)), 0)
			         + 6 * (COALESCE(LENGTH(CAST(m.group_id AS BLOB)), 0)
			              + COALESCE(LENGTH(CAST(m.message_id AS BLOB)), 0)
			              + COALESCE(LENGTH(CAST(m.correlation_id AS BLOB)), 0)
			              + COALESCE(LENGTH(CAST(m.reply_to AS BLOB)), 0)
			              + COALESCE(LENGTH(CAST(m.subject AS BLOB)), 0)
			              + COALESCE(LENGTH(CAST(m.content_type AS BLOB)), 0)) + 1024 AS resp_sz
			  FROM messages m
			 WHERE m.queue=? AND m.state='active'
			   AND m.visible_at<=? AND (m.expires_at=0 OR m.expires_at>?)
			 ORDER BY m.id ASC
			 LIMIT ?
		),
		agg AS (
			SELECT COUNT(*) AS cnt,
			       COALESCE(MAX(raw_sz), 0) AS max_raw,
			       COALESCE(SUM(raw_sz), 0) AS sum_raw,
			       COALESCE(MAX(resp_sz), 0) AS max_resp,
			       COALESCE(SUM(resp_sz), 0) AS sum_resp
			  FROM cand
		)`
	if attemptID == "" {
		const probeSQL = probeCandCTE + `
			SELECT q.lifecycle_state, q.expires_at,
			       agg.cnt, agg.max_raw, agg.sum_raw, agg.max_resp, agg.sum_resp
			  FROM queues q, agg
			 WHERE q.name=?`
		sr, handled, perr := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
			probeNow = e.now()
			return libsqlcompat.PipelineStmt{
				SQL:      probeSQL,
				Args:     []any{queue, probeNow, probeNow, remoteReceiveProbeLimit, queue},
				WantRows: true,
			}
		})
		if handled {
			if perr != nil {
				return remoteActiveProbe{}, perr
			}
			if len(sr.Rows) > 0 && len(sr.Rows[0]) == 7 {
				s, sOK := pipelineRowQueueName(sr.Rows[0][0])
				exp, eOK := sr.Rows[0][1].(int64)
				cnt, cOK := sr.Rows[0][2].(int64)
				maxRaw, mrOK := sr.Rows[0][3].(int64)
				sumRaw, srOK := sr.Rows[0][4].(int64)
				maxResp, mxOK := sr.Rows[0][5].(int64)
				sumResp, sxOK := sr.Rows[0][6].(int64)
				if !sOK || !eOK || !cOK || !mrOK || !srOK || !mxOK || !sxOK {
					return remoteActiveProbe{}, fmt.Errorf("mqlite: invalid remote probe row")
				}
				found, state, expiresAt = true, s, exp
				probe = remoteActiveProbe{
					activeCount:  int(cnt),
					maxRawBytes:  maxRaw,
					sumRawBytes:  sumRaw,
					maxRespBytes: maxResp,
					sumRespBytes: sumResp,
				}
			}
		} else {
			err = e.db.queryFresh(ctx, probeSQL,
				func() []any {
					found = false
					probe = remoteActiveProbe{}
					probeNow = e.now()
					return []any{queue, probeNow, probeNow, remoteReceiveProbeLimit, queue}
				},
				func(rows *sql.Rows) error {
					if rows.Next() {
						found = true
						return rows.Scan(&state, &expiresAt, &probe.activeCount, &probe.maxRawBytes, &probe.sumRawBytes, &probe.maxRespBytes, &probe.sumRespBytes)
					}
					return rows.Err()
				})
		}
	} else {
		const probeAttemptSQL = probeCandCTE + `
			SELECT q.lifecycle_state, q.expires_at,
			       agg.cnt, agg.max_raw, agg.sum_raw, agg.max_resp, agg.sum_resp,
			       (SELECT CASE WHEN LENGTH(ra.response) <= ? THEN ra.response ELSE '' END
			          FROM receive_attempts ra
			         WHERE ra.queue=q.name AND ra.attempt_id=? AND ra.expires_at>?
			         LIMIT 1)
			  FROM queues q, agg
			 WHERE q.name=?`
		sr, handled, perr := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
			probeNow = e.now()
			return libsqlcompat.PipelineStmt{
				SQL:      probeAttemptSQL,
				Args:     []any{queue, probeNow, probeNow, remoteReceiveProbeLimit, maxFastAttemptBlobBytes, attemptID, probeNow, queue},
				WantRows: true,
			}
		})
		if handled {
			if perr != nil {
				return remoteActiveProbe{}, perr
			}
			if len(sr.Rows) > 0 && len(sr.Rows[0]) == 8 {
				s, sOK := pipelineRowQueueName(sr.Rows[0][0])
				exp, eOK := sr.Rows[0][1].(int64)
				cnt, cOK := sr.Rows[0][2].(int64)
				maxRaw, mrOK := sr.Rows[0][3].(int64)
				sumRaw, srOK := sr.Rows[0][4].(int64)
				maxResp, mxOK := sr.Rows[0][5].(int64)
				sumResp, sxOK := sr.Rows[0][6].(int64)
				blob, blobValid, bOK := pipelineRowNullableString(sr.Rows[0][7])
				if !sOK || !eOK || !cOK || !mrOK || !srOK || !mxOK || !sxOK || !bOK {
					return remoteActiveProbe{}, fmt.Errorf("mqlite: invalid remote attempt probe row")
				}
				found, state, expiresAt = true, s, exp
				probe = remoteActiveProbe{
					activeCount:  int(cnt),
					maxRawBytes:  maxRaw,
					sumRawBytes:  sumRaw,
					maxRespBytes: maxResp,
					sumRespBytes: sumResp,
					attemptBlob:  blob,
					hasAttempt:   blobValid,
				}
			}
		} else {
			var blob sql.NullString
			err = e.db.queryFresh(ctx, probeAttemptSQL,
				func() []any {
					found = false
					probe = remoteActiveProbe{}
					blob = sql.NullString{}
					probeNow = e.now()
					return []any{queue, probeNow, probeNow, remoteReceiveProbeLimit, maxFastAttemptBlobBytes, attemptID, probeNow, queue}
				},
				func(rows *sql.Rows) error {
					if rows.Next() {
						found = true
						if serr := rows.Scan(&state, &expiresAt, &probe.activeCount, &probe.maxRawBytes, &probe.sumRawBytes, &probe.maxRespBytes, &probe.sumRespBytes, &blob); serr != nil {
							return serr
						}
						probe.attemptBlob = blob.String
						probe.hasAttempt = blob.Valid
						return nil
					}
					return rows.Err()
				})
		}
	}
	if err != nil {
		return remoteActiveProbe{}, err
	}
	if !found || state != "active" || (expiresAt > 0 && expiresAt <= probeNow) {
		e.invalidateLifecycle(queue)
		return remoteActiveProbe{}, ErrQueueNotFound
	}
	return probe, nil
}

func (e *Engine) fastReceiveClaimCount(q queueRow, max int, probe remoteActiveProbe) (wantK int, estRawBytes int64, ok bool) {
	wantK = max
	if q.ordering == OrderStrictFIFO {
		wantK = 1
	}
	if probe.activeCount > 0 && probe.activeCount < wantK {
		wantK = probe.activeCount
	}
	if wantK <= 0 {
		return 0, 0, false
	}
	if wantK == 1 {
		est := probe.maxRawBytes
		if est <= 0 {
			est = e.maxMsgBytes + 64<<10
		}
		return 1, est, true
	}
	// Remote PeekLock Receive uses a bounded 1-RTT Hrana batch up to the
	// worst-case response byte budget (<= maxFastBatchClaim, 16 by default) and
	// within remoteHranaSafeRawBytes so default sqld's 10 MiB response cap is
	// not exceeded on large payloads. Requests above that cap return a safe
	// prefix in one write RTT instead of failing or stalling on an O(max * RTT)
	// interactive transaction.
	budgetCap := e.maxFastBatchByBudget()
	if budgetCap < 2 {
		return 0, 0, false
	}
	if wantK > budgetCap {
		wantK = budgetCap
	}
	if probe.activeCount > 0 && wantK <= probe.activeCount && probe.sumRespBytes > 0 && probe.sumRespBytes <= maxResponseBytes {
		// Probed candidates fit inside maxResponseBytes.
	} else if probe.maxRespBytes > 0 {
		respCap := int(maxResponseBytes / probe.maxRespBytes)
		if respCap < 1 {
			respCap = 1
		}
		if wantK > respCap {
			wantK = respCap
		}
	}
	if probe.activeCount > 0 && wantK <= probe.activeCount && probe.sumRawBytes > 0 && probe.sumRawBytes <= remoteHranaSafeRawBytes {
		// Probed candidates fit inside remoteHranaSafeRawBytes.
	} else {
		perRaw := probe.maxRawBytes
		if perRaw <= 0 {
			perRaw = e.maxMsgBytes + 4096
		}
		hranaCap := int(remoteHranaSafeRawBytes / perRaw)
		if hranaCap < 1 {
			hranaCap = 1
		}
		if wantK > hranaCap {
			wantK = hranaCap
		}
	}
	if probe.activeCount > 0 && wantK >= probe.activeCount && probe.sumRawBytes > 0 {
		estRawBytes = probe.sumRawBytes
	} else if probe.maxRawBytes > 0 {
		estRawBytes = int64(wantK) * probe.maxRawBytes
	} else {
		estRawBytes = int64(wantK) * (e.maxMsgBytes + 4096)
	}
	return wantK, estRawBytes, true
}

func (e *Engine) claimRoundWithHint(ctx context.Context, q queueRow, max int, mode ReceiveMode, attemptID string, wokeFromNotify bool) ([]*Message, error) {
	if !e.db.isRemoteHTTP() {
		return e.claimRound(ctx, q, max, mode, attemptID)
	}
	if attemptID != "" {
		if wokeFromNotify && mode == PeekLock && (max == 1 || q.ordering == OrderStrictFIFO) && utf8.ValidString(attemptID) {
			msgs, handled, err := e.tryFastReceiveRemote(ctx, q, 1, 0, attemptID)
			if err != nil {
				return nil, err
			}
			if handled && len(msgs) > 0 {
				return msgs, nil
			}
		}
		probe, err := e.remoteProbeQueueActive(ctx, q.name, attemptID)
		if err != nil {
			return nil, err
		}
		if !probe.hasAttempt && probe.activeCount == 0 {
			return nil, nil
		}
		flightKey := attemptFlightKey{queue: q.name, attemptID: attemptID, mode: mode}
		if !probe.hasAttempt && mode == PeekLock && utf8.ValidString(attemptID) {
			if wantK, estRaw, ok := e.fastReceiveClaimCount(q, max, probe); ok {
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
						msgs, handled, err = e.tryFastReceiveRemote(ctx, q, wantK, estRaw, attemptID)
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
				probe, err = e.remoteProbeQueueActive(ctx, q.name, attemptID)
				if err != nil {
					return nil, err
				}
				if !probe.hasAttempt && probe.activeCount == 0 {
					return nil, nil
				}
			}
		}
		if probe.hasAttempt && mode == PeekLock && utf8.ValidString(attemptID) {
			// Up to two passes: coalesce concurrent retries for the same
			// (queue, attemptID) so one leader executes the 1-RTT live-replay /
			// CAS-delete + bounded-reclaim write batch while concurrent siblings
			// verify and replay the resulting live batch in parallel on the read pool.
			prevBlob := ""
			for pass := 0; pass < 2 && probe.hasAttempt && probe.attemptBlob != "" && probe.attemptBlob != prevBlob; pass++ {
				prevBlob = probe.attemptBlob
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
						reclaimProbe := probe
						msgs, writeOutcome, replayBlob, werr = e.tryFastReceiveAttemptRemote(ctx, q, max, reclaimProbe, attemptID, probe.attemptBlob)
						if werr == nil && writeOutcome == attemptRemoteReplayExpired {
							// Replay was still live at usedNow but crossed its deadline
							// during the remote RTT. Re-run once immediately at e.now()
							// to CAS-delete the now-expired row and reclaim fresh leases.
							if max > reclaimProbe.activeCount {
								reclaimProbe.activeCount = max
							}
							msgs, writeOutcome, replayBlob, werr = e.tryFastReceiveAttemptRemote(ctx, q, max, reclaimProbe, attemptID, probe.attemptBlob)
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
				probe, err = e.remoteProbeQueueActive(ctx, q.name, attemptID)
				if err != nil {
					return nil, err
				}
				if !probe.hasAttempt && probe.activeCount == 0 {
					return nil, nil
				}
				if !probe.hasAttempt {
					if wantK, estRaw, ok := e.fastReceiveClaimCount(q, max, probe); ok {
						msgs, handled, err := e.tryFastReceiveRemote(ctx, q, wantK, estRaw, attemptID)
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
			probe, err = e.remoteProbeQueueActive(ctx, refreshed.name, attemptID)
			if err != nil {
				return nil, err
			}
			if !probe.hasAttempt && probe.activeCount == 0 {
				return nil, nil
			}
			if !probe.hasAttempt {
				if wantK, estRaw, ok := e.fastReceiveClaimCount(refreshed, max, probe); ok {
					msgs, handled, err := e.tryFastReceiveRemote(ctx, refreshed, wantK, estRaw, attemptID)
					if err != nil {
						return nil, err
					}
					if handled && len(msgs) > 0 {
						return msgs, nil
					}
				}
			} else if probe.attemptBlob != "" {
				msgs, rOut, err := e.tryFastReplayAttemptRemoteRead(ctx, refreshed, attemptID, probe.attemptBlob)
				if err != nil {
					return nil, err
				}
				if rOut == attemptRemoteDone {
					return msgs, nil
				}
				reclaimProbe := probe
				if rOut == attemptRemoteReplayExpired && reclaimProbe.activeCount < max {
					reclaimProbe.activeCount = max
				}
				msgs, wOut, _, err := e.tryFastReceiveAttemptRemote(ctx, refreshed, max, reclaimProbe, attemptID, probe.attemptBlob)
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
		msgs, handled, err := e.tryFastReceiveRemote(ctx, q, 1, 0, "")
		if err != nil {
			return nil, err
		}
		if handled && len(msgs) > 0 {
			return msgs, nil
		}
		// Another consumer may have won the notified message, or queue metadata
		// drifted. Probe on the read pool before opening a write transaction.
		probe, err := e.remoteProbeQueueActive(ctx, q.name, "")
		if err != nil || probe.activeCount == 0 {
			return nil, err
		}
		return e.claimUpTo(ctx, q, max, mode)
	}
	probe, err := e.remoteProbeQueueActive(ctx, q.name, "")
	if err != nil {
		return nil, err
	}
	if probe.activeCount == 0 {
		return nil, nil
	}
	if mode == PeekLock {
		if wantK, estRaw, ok := e.fastReceiveClaimCount(q, max, probe); ok {
			msgs, handled, err := e.tryFastReceiveRemote(ctx, q, wantK, estRaw, "")
			if err != nil {
				return nil, err
			}
			if handled && len(msgs) > 0 {
				return msgs, nil
			}
			probe, err = e.remoteProbeQueueActive(ctx, q.name, "")
			if err != nil || probe.activeCount == 0 {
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
	var (
		out               []*Message
		bytes             int64
		minUntil          int64
		minLockDurationMs = q.lockDurationMs
		lastItemMs        int64
		remoteHTTP        = e.db.isRemoteHTTP()
	)
	for _, seq := range seqs {
		itemCtx := ctx
		if remoteHTTP && len(out) > 0 {
			if ctxErr := checkCtx(ctx); ctxErr != nil {
				live, _ := e.finalizeCommittedFreshPeekLock(queue, "", "", StateDeferred, out, false, 0)
				return live, ctxErr
			}
			// Bound subsequent remote per-item fallback claims to the earliest
			// committed lease's half-life so slow responses or permit/pool waits
			// never expire earlier committed locks into DLQ before returning.
			stopAt := minUntil - minLockDurationMs/2
			if e.now()+lastItemMs >= stopAt {
				break
			}
			itemCtx = withRemoteRetryBudget(ctx, e.now, stopAt)
		}
		token := randToken()
		var (
			m                                                          Message
			groupID, messageID, correlationID, replyTo, subject, ctype sql.NullString
			props                                                      sql.NullString
			itemLockDurMs                                              = q.lockDurationMs
			itemStartMs                                                int64
		)
		if remoteHTTP {
			itemStartMs = e.now()
		}
		// Each item keeps its existing independent commit. Read the clock only after
		// acquiring the writer, and again if a remote transaction must retry (MQLITE-108).
		err := e.inTx(itemCtx, func(ctx context.Context, tx *txn) error {
			q, err := e.checkQueueLiveTx(ctx, tx, queue)
			if err != nil {
				return err
			}
			itemLockDurMs = q.lockDurationMs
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
		if remoteHTTP {
			if dur := e.now() - itemStartMs; dur > 0 {
				lastItemMs = dur
			}
		}
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if len(out) > 0 {
				// A provably uncommitted ErrUnavailable on a later item must
				// not discard earlier committed locks or misreport no-commit.
				if errors.Is(err, ErrUnavailable) {
					break
				}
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
		if len(out) == 0 || m.LockedUntilMs < minUntil {
			minUntil = m.LockedUntilMs
		}
		if itemLockDurMs > 0 && (len(out) == 0 || itemLockDurMs < minLockDurationMs) {
			minLockDurationMs = itemLockDurMs
		}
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
