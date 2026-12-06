package engine

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

const maxFastTopicSubs = 32

// Single-statement fenced INSERTs for remote HTTP Hrana SendOne when
// deduplication is off. Each statement validates queue/subscription liveness,
// configuration, and (for topics) the exact active subscription roster and
// filter set atomically in SQLite, committing in one remote HTTP round trip
// instead of BEGIN + SELECT + INSERT + COMMIT. A zero-row result means cached
// routing or configuration drifted (deleted, expired, dedup enabled, filter
// changed, or subscription added/removed) and falls back cleanly to inTx.
const fencedDirectInsertSQL = `
	INSERT INTO messages
	  (queue,state,visible_at,locked_until,lock_token,delivery_count,enqueued_at,expires_at,
	   message_id,correlation_id,reply_to,group_id,content_type,subject,properties,body)
	SELECT ?,?,?,0,NULL,0,?,?,?,?,?,?,?,?,?,?
	  FROM queues q
	 WHERE q.name=? AND q.lifecycle_state='active'
	   AND q.dedup_window_ms=0 AND q.ordering_mode=? AND q.default_ttl_ms=?
	   AND q.expires_at=? AND (q.expires_at=0 OR q.expires_at>?)
	RETURNING id`

func buildFencedTopicInsertSQL(subCount int) string {
	var b strings.Builder
	b.WriteString(`
	INSERT INTO messages
	  (queue,state,visible_at,locked_until,lock_token,delivery_count,enqueued_at,expires_at,
	   message_id,correlation_id,reply_to,group_id,content_type,subject,properties,body)
	SELECT ?,?,?,0,NULL,0,?,?,?,?,?,?,?,?,?,?
	  FROM subscriptions s
	  JOIN queues q ON q.name=s.subscription
	 WHERE s.topic=? AND s.subscription=?
	   AND IFNULL(s.filter_json,'')=?
	   AND q.lifecycle_state='active'
	   AND q.dedup_window_ms=0 AND q.ordering_mode=? AND q.default_ttl_ms=?
	   AND q.expires_at=? AND (q.expires_at=0 OR q.expires_at>?)
	   AND (SELECT CASE WHEN COUNT(*)=? AND SUM(CASE WHEN `)
	for i := 0; i < subCount; i++ {
		if i > 0 {
			b.WriteString(` OR `)
		}
		b.WriteString(`(s2.subscription=? AND IFNULL(s2.filter_json,'')=?)`)
	}
	b.WriteString(` THEN 1 ELSE 0 END)=? THEN 1 ELSE 0 END
	          FROM subscriptions s2
	          JOIN queues q2 ON q2.name=s2.subscription
	         WHERE s2.topic=? AND q2.lifecycle_state='active'
	           AND (q2.expires_at=0 OR q2.expires_at>?)) = 1
	RETURNING id`)
	return b.String()
}

type fastTopicSubFence struct {
	name       string
	filterJSON string
}

type sendOneFastPlan struct {
	routeName   string
	targetQueue string
	queue       queueRow
	fanout      bool
	topic       string
	filterJSON  string
	roster      []fastTopicSubFence
	msg         OutMessage
	props       sql.NullString
	body        []byte
	atMs        int64
	forced      State
}

func (p *sendOneFastPlan) query() string {
	if p.fanout {
		return buildFencedTopicInsertSQL(len(p.roster))
	}
	return fencedDirectInsertSQL
}

func (p *sendOneFastPlan) buildArgs(now int64) ([]any, bool) {
	visibleAt, expiresAt, err := messageTimes(p.queue, p.msg, p.atMs, p.forced, now)
	if err != nil {
		return nil, false
	}
	if p.queue.expiresAtMs > 0 && p.queue.expiresAtMs <= now {
		return nil, false
	}
	args := make([]any, 0, 24+2*len(p.roster))
	args = append(args,
		p.targetQueue, string(p.forced), visibleAt, now, expiresAt,
		nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
		nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
	)
	if p.fanout {
		args = append(args,
			p.topic, p.targetQueue, p.filterJSON,
			string(p.queue.ordering), p.queue.defaultTTLMs, p.queue.expiresAtMs, now,
			len(p.roster),
		)
		for _, sub := range p.roster {
			args = append(args, sub.name, sub.filterJSON)
		}
		args = append(args, len(p.roster), p.topic, now)
	} else {
		args = append(args,
			p.targetQueue,
			string(p.queue.ordering), p.queue.defaultTTLMs, p.queue.expiresAtMs, now,
		)
	}
	return args, true
}

func (p *sendOneFastPlan) buildNoopFenceArgs() []any {
	args := make([]any, 0, 24+2*len(p.roster))
	args = append(args,
		p.targetQueue, string(p.forced), int64(0), int64(0), int64(0),
		nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
		nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
	)
	if p.fanout {
		args = append(args,
			p.topic, p.targetQueue, p.filterJSON,
			string(p.queue.ordering), p.queue.defaultTTLMs, p.queue.expiresAtMs, int64(0),
			-1,
		)
		for _, sub := range p.roster {
			args = append(args, sub.name, sub.filterJSON)
		}
		args = append(args, -1, p.topic, int64(0))
	} else {
		args = append(args, "", "", int64(-1), int64(-1), int64(0))
	}
	return args
}

func (e *Engine) planSendOneFastRemote(name string, m OutMessage, atMs int64, forced State) (*sendOneFastPlan, bool) {
	if !e.db.isRemoteHTTP() {
		return nil, false
	}
	props, err := propsJSON(m.Properties)
	if err != nil {
		return nil, false
	}
	body := m.Body
	if body == nil {
		body = []byte{}
	}

	now := e.now()
	e.qmu.RLock()
	q, hasDirect := e.qcache[name]
	cachedTargets, hasRoute := e.tcache[name]
	e.qmu.RUnlock()

	if !hasDirect && hasRoute && len(cachedTargets) == 1 && !cachedTargets[0].fanout {
		q = cachedTargets[0].queue
		hasDirect = true
	}

	if hasDirect {
		if q.lifecycleState != "active" || q.dedupWindowMs > 0 || (q.expiresAtMs > 0 && q.expiresAtMs <= now) {
			return nil, false
		}
		if q.ordering == OrderGroupFIFO && m.GroupID == "" {
			// Fall back to the authoritative path so ErrQueueNotFound still takes
			// precedence over ErrGroupRequired if the cached queue was deleted.
			return nil, false
		}
		if _, _, err := messageTimes(q, m, atMs, forced, now); err != nil {
			return nil, false
		}
		return &sendOneFastPlan{
			routeName:   name,
			targetQueue: q.name,
			queue:       q,
			msg:         m,
			props:       props,
			body:        body,
			atMs:        atMs,
			forced:      forced,
		}, true
	}

	if !hasRoute || len(cachedTargets) == 0 || len(cachedTargets) > maxFastTopicSubs || !cachedTargets[0].fanout {
		return nil, false
	}
	subs := cachedTargets
	// If any cached subscription uses time-dependent filter predicates or is
	// already past its absolute lifetime, fall back to the transactional path
	// so filter evaluation and roster refresh stay exact at commit time.
	roster := make([]fastTopicSubFence, len(subs))
	for i := range subs {
		t := &subs[i]
		if t.queue.expiresAtMs > 0 && t.queue.expiresAtMs <= now {
			return nil, false
		}
		if t.entry != nil && t.entry.usesTime {
			return nil, false
		}
		roster[i] = fastTopicSubFence{name: t.name, filterJSON: t.filterJSON}
	}
	visibleAt := now
	if atMs > 0 {
		visibleAt = atMs
	}
	var matched *target
	for i := range subs {
		t := &subs[i]
		if !e.filterAccepts(*t, m, now, visibleAt) {
			continue
		}
		if matched != nil {
			// Multi-subscription fan-out needs multi-row atomicity across targets.
			return nil, false
		}
		matched = t
	}
	if matched == nil || matched.queue.dedupWindowMs > 0 {
		return nil, false
	}
	if matched.queue.ordering == OrderGroupFIFO && m.GroupID == "" {
		return nil, false
	}
	if _, _, err := messageTimes(matched.queue, m, atMs, forced, now); err != nil {
		return nil, false
	}
	return &sendOneFastPlan{
		routeName:   name,
		targetQueue: matched.name,
		queue:       matched.queue,
		fanout:      true,
		topic:       name,
		filterJSON:  matched.filterJSON,
		roster:      roster,
		msg:         m,
		props:       props,
		body:        body,
		atMs:        atMs,
		forced:      forced,
	}, true
}

func (e *Engine) trySendOneFastRemote(ctx context.Context, name string, m OutMessage, atMs int64, forced State) (int64, bool, error) {
	plan, ok := e.planSendOneFastRemote(name, m, atMs, forced)
	if !ok {
		return 0, false, nil
	}
	seq, outcome, err := e.coalesceFastSend(ctx, plan)
	switch outcome {
	case sendCoalesceDone:
		return seq, true, err
	case sendCoalesceFallbackToTx:
		return 0, false, nil
	}
	epoch := e.observationEpoch()
	var skipped bool
	seq = 0
	err = e.db.queryFreshWrite(ctx, plan.query(), func() []any {
		seq = 0
		skipped = false
		args, valid := plan.buildArgs(e.now())
		if !valid {
			// Build harmless non-matching fence args so we don't insert a stale
			// TTL/expired message; 0 rows triggers the authoritative fallback.
			skipped = true
			return plan.buildNoopFenceArgs()
		}
		return args
	}, func(rows *sql.Rows) error {
		if rows.Next() {
			if err := rows.Scan(&seq); err != nil {
				return err
			}
			if seq <= 0 || rows.Next() {
				return fmt.Errorf("mqlite: invalid fast send insert result")
			}
		}
		return rows.Err()
	})
	if err != nil {
		return 0, true, err
	}
	if skipped || seq == 0 {
		// Cached metadata/roster drifted (deleted, expired, dedup changed,
		// filter changed, or subscription added/removed). Drop stale cache and
		// fall back cleanly to the transactional path.
		e.invalidateTopology(name)
		return 0, false, nil
	}
	e.recordMessage(plan.targetQueue, "enqueued", 1, epoch)
	if forced == StateScheduled {
		e.recordMessage(plan.targetQueue, "scheduled", 1, epoch)
	}
	if forced == StateActive {
		e.note.notify(plan.targetQueue)
	}
	return seq, true, nil
}
