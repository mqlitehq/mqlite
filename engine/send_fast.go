package engine

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

const maxFastTopicSubs = 32

type routeWarmCall struct {
	done chan struct{}
}

// Single-statement fenced INSERTs and 1-RTT transactional dedup batches for
// remote HTTP Hrana SendOne / Schedule. Every fast path validates queue or
// topic-roster liveness, configuration, and (for topics) the exact active set
// of (subscription, filter_json) pairs atomically in SQLite before mutating
// state. A zero-row result means cached routing or configuration drifted and
// falls back cleanly to inTx with zero partial writes.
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

const fencedDirectDedupInsertSQL = `
	INSERT INTO messages
	  (queue,state,visible_at,locked_until,lock_token,delivery_count,enqueued_at,expires_at,
	   message_id,correlation_id,reply_to,group_id,content_type,subject,properties,body)
	SELECT ?,?,?,0,NULL,0,?,?,?,?,?,?,?,?,?,?
	  FROM queues q
	 WHERE q.name=? AND q.lifecycle_state='active'
	   AND q.dedup_window_ms=? AND q.ordering_mode=? AND q.default_ttl_ms=?
	   AND q.expires_at=? AND (q.expires_at=0 OR q.expires_at>?)
	   AND NOT EXISTS (
	       SELECT 1 FROM dedup d
	        WHERE d.queue=q.name AND d.message_id=? AND d.seen_at>?
	   )
	RETURNING id`

const fencedDedupUpsertSQL = `
	INSERT INTO dedup (queue,message_id,request_hash,seq_number,seen_at)
	SELECT ?,?,?,last_insert_rowid(),?
	 WHERE changes() > 0
	   AND EXISTS (SELECT 1 FROM messages m WHERE m.id=last_insert_rowid() AND m.queue=?)
	ON CONFLICT(queue,message_id) DO UPDATE SET
	    request_hash=excluded.request_hash,
	    seq_number=excluded.seq_number,
	    seen_at=excluded.seen_at`

const fencedDirectDedupLookupSQL = `
	SELECT d.seq_number, d.request_hash
	  FROM dedup d
	  JOIN queues q ON q.name=d.queue
	 WHERE d.queue=? AND d.message_id=? AND d.seen_at>?
	   AND q.lifecycle_state='active'
	   AND q.dedup_window_ms=? AND q.ordering_mode=? AND q.default_ttl_ms=?
	   AND q.expires_at=? AND (q.expires_at=0 OR q.expires_at>?)
	 LIMIT 1`

type fastTopicSubFence struct {
	name        string
	filterJSON  string
	expiresAtMs int64
	// matched != nil when this roster entry is one of the matched targets; its
	// config is fenced inside the roster check so any drift aborts all rows.
	matched *queueRow
}

type fastTopicMatched struct {
	name       string
	queue      queueRow
	filterJSON string
}

func writeTopicRosterFenceExpr(b *strings.Builder, roster []fastTopicSubFence) {
	b.WriteString(`SELECT CASE WHEN COUNT(*)=? AND SUM(CASE WHEN `)
	for i := range roster {
		if i > 0 {
			b.WriteString(` OR `)
		}
		if roster[i].matched != nil {
			b.WriteString(`(s2.subscription=? AND IFNULL(s2.filter_json,'')=? AND q2.dedup_window_ms=? AND q2.ordering_mode=? AND q2.default_ttl_ms=? AND q2.expires_at=?)`)
		} else {
			b.WriteString(`(s2.subscription=? AND IFNULL(s2.filter_json,'')=?)`)
		}
	}
	b.WriteString(` THEN 1 ELSE 0 END)=? THEN 1 ELSE 0 END
	          FROM subscriptions s2
	          JOIN queues q2 ON q2.name=s2.subscription
	         WHERE s2.topic=? AND q2.lifecycle_state='active'
	           AND (q2.expires_at=0 OR q2.expires_at>?)`)
}

func appendTopicRosterFenceArgs(args []any, topic string, roster []fastTopicSubFence, now int64, forceNoop bool) []any {
	wantCount := len(roster)
	if forceNoop {
		wantCount = -1
	}
	args = append(args, wantCount)
	for i := range roster {
		sub := &roster[i]
		if sub.matched != nil {
			args = append(args,
				sub.name, sub.filterJSON,
				sub.matched.dedupWindowMs, string(sub.matched.ordering),
				sub.matched.defaultTTLMs, sub.matched.expiresAtMs,
			)
		} else {
			args = append(args, sub.name, sub.filterJSON)
		}
	}
	args = append(args, wantCount, topic, now)
	return args
}

func buildFencedTopicInsertSQL(roster []fastTopicSubFence, matched []fastTopicMatched) string {
	var b strings.Builder
	b.WriteString(`
	INSERT INTO messages
	  (queue,state,visible_at,locked_until,lock_token,delivery_count,enqueued_at,expires_at,
	   message_id,correlation_id,reply_to,group_id,content_type,subject,properties,body)
	SELECT s.subscription,?,?,0,NULL,0,?,`)
	if len(matched) == 1 {
		b.WriteString(`?,`)
	} else {
		b.WriteString(`CASE s.subscription`)
		for range matched {
			b.WriteString(` WHEN ? THEN ?`)
		}
		b.WriteString(` END,`)
	}
	b.WriteString(`
	       ?,?,?,?,?,?,?,?
	  FROM subscriptions s
	 WHERE s.topic=? AND `)
	if len(matched) == 1 {
		b.WriteString(`s.subscription=?`)
	} else {
		b.WriteString(`s.subscription IN (`)
		for i := range matched {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
		}
		b.WriteByte(')')
	}
	b.WriteString(` AND (`)
	writeTopicRosterFenceExpr(&b, roster)
	b.WriteString(`) = 1
	 ORDER BY s.subscription ASC
	RETURNING id, CAST(queue AS BLOB)`)
	return b.String()
}

func buildFencedZeroMatchTopicSQL(roster []fastTopicSubFence) string {
	var b strings.Builder
	writeTopicRosterFenceExpr(&b, roster)
	return b.String()
}

func buildFencedTopicDedupInsertSQL(roster []fastTopicSubFence) string {
	var b strings.Builder
	b.WriteString(`
	INSERT INTO messages
	  (queue,state,visible_at,locked_until,lock_token,delivery_count,enqueued_at,expires_at,
	   message_id,correlation_id,reply_to,group_id,content_type,subject,properties,body)
	SELECT s.subscription,?,?,0,NULL,0,?,?,?,?,?,?,?,?,?,?
	  FROM subscriptions s
	 WHERE s.topic=? AND s.subscription=?
	   AND (`)
	writeTopicRosterFenceExpr(&b, roster)
	b.WriteString(`) = 1
	   AND NOT EXISTS (
	       SELECT 1 FROM dedup d
	        WHERE d.queue=s.subscription AND d.message_id=? AND d.seen_at>?
	   )
	RETURNING id`)
	return b.String()
}

func buildFencedTopicDedupLookupSQL(roster []fastTopicSubFence) string {
	var b strings.Builder
	b.WriteString(`
	SELECT d.seq_number, d.request_hash
	  FROM dedup d
	 WHERE d.queue=? AND d.message_id=? AND d.seen_at>?
	   AND (`)
	writeTopicRosterFenceExpr(&b, roster)
	b.WriteString(`) = 1
	 LIMIT 1`)
	return b.String()
}

type sendOneFastPlan struct {
	routeName   string
	targetQueue string
	queue       queueRow
	fanout      bool
	zeroMatch   bool
	dedup       bool
	dedupKey    string
	dedupHash   string
	topic       string
	matched     []fastTopicMatched
	roster      []fastTopicSubFence
	msg         OutMessage
	props       sql.NullString
	body        []byte
	atMs        int64
	forced      State
}

func (p *sendOneFastPlan) query() string {
	if p.fanout {
		return buildFencedTopicInsertSQL(p.roster, p.matched)
	}
	return fencedDirectInsertSQL
}

func (p *sendOneFastPlan) rosterLiveAt(now int64) bool {
	for i := range p.roster {
		if exp := p.roster[i].expiresAtMs; exp > 0 && exp <= now {
			return false
		}
	}
	return true
}

func (p *sendOneFastPlan) buildArgs(now int64) ([]any, bool) {
	if p.fanout {
		if !p.rosterLiveAt(now) {
			return nil, false
		}
		var visibleAt int64
		expires := make([]int64, len(p.matched))
		for i := range p.matched {
			v, exp, err := messageTimes(p.matched[i].queue, p.msg, p.atMs, p.forced, now)
			if err != nil {
				return nil, false
			}
			visibleAt = v
			expires[i] = exp
		}
		args := make([]any, 0, 20+3*len(p.matched)+6*len(p.roster))
		args = append(args, string(p.forced), visibleAt, now)
		if len(p.matched) == 1 {
			args = append(args, expires[0])
		} else {
			for i := range p.matched {
				args = append(args, p.matched[i].name, expires[i])
			}
		}
		args = append(args,
			nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
			nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
			p.topic,
		)
		for i := range p.matched {
			args = append(args, p.matched[i].name)
		}
		args = appendTopicRosterFenceArgs(args, p.topic, p.roster, now, false)
		return args, true
	}
	visibleAt, expiresAt, err := messageTimes(p.queue, p.msg, p.atMs, p.forced, now)
	if err != nil {
		return nil, false
	}
	if p.queue.expiresAtMs > 0 && p.queue.expiresAtMs <= now {
		return nil, false
	}
	args := make([]any, 0, 18)
	args = append(args,
		p.targetQueue, string(p.forced), visibleAt, now, expiresAt,
		nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
		nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
		p.targetQueue,
		string(p.queue.ordering), p.queue.defaultTTLMs, p.queue.expiresAtMs, now,
	)
	return args, true
}

func (p *sendOneFastPlan) buildNoopFenceArgs() []any {
	if p.fanout {
		args := make([]any, 0, 20+3*len(p.matched)+6*len(p.roster))
		args = append(args, string(p.forced), int64(0), int64(0))
		if len(p.matched) == 1 {
			args = append(args, int64(0))
		} else {
			for i := range p.matched {
				args = append(args, p.matched[i].name, int64(0))
			}
		}
		args = append(args,
			nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
			nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
			p.topic,
		)
		for i := range p.matched {
			args = append(args, p.matched[i].name)
		}
		args = appendTopicRosterFenceArgs(args, p.topic, p.roster, 0, true)
		return args
	}
	return []any{
		p.targetQueue, string(p.forced), int64(0), int64(0), int64(0),
		nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
		nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
		"", "", int64(-1), int64(-1), int64(0),
	}
}

func (p *sendOneFastPlan) dedupSQLs() (insertSQL, lookupSQL string) {
	if p.fanout {
		return buildFencedTopicDedupInsertSQL(p.roster), buildFencedTopicDedupLookupSQL(p.roster)
	}
	return fencedDirectDedupInsertSQL, fencedDirectDedupLookupSQL
}

func (p *sendOneFastPlan) buildDedupSteps(now int64, forceNoop bool) ([]libsqlcompat.PipelineStmt, bool) {
	var visibleAt, expiresAt int64
	if !forceNoop {
		if p.fanout && !p.rosterLiveAt(now) {
			return nil, false
		}
		if p.queue.expiresAtMs > 0 && p.queue.expiresAtMs <= now {
			return nil, false
		}
		var err error
		visibleAt, expiresAt, err = messageTimes(p.queue, p.msg, p.atMs, p.forced, now)
		if err != nil {
			return nil, false
		}
	}
	windowStart := now - p.queue.dedupWindowMs
	insertSQL, lookupSQL := p.dedupSQLs()

	var insertArgs []any
	var lookupArgs []any
	if p.fanout {
		insertArgs = make([]any, 0, 20+6*len(p.roster))
		insertArgs = append(insertArgs,
			string(p.forced), visibleAt, now, expiresAt,
			nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
			nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
			p.topic, p.targetQueue,
		)
		insertArgs = appendTopicRosterFenceArgs(insertArgs, p.topic, p.roster, now, forceNoop)
		insertArgs = append(insertArgs, p.dedupKey, windowStart)

		lookupArgs = make([]any, 0, 8+6*len(p.roster))
		lookupArgs = append(lookupArgs, p.targetQueue, p.dedupKey, windowStart)
		lookupArgs = appendTopicRosterFenceArgs(lookupArgs, p.topic, p.roster, now, forceNoop)
	} else {
		qName := p.targetQueue
		dedupWin := p.queue.dedupWindowMs
		ordering := string(p.queue.ordering)
		defTTL := p.queue.defaultTTLMs
		expAt := p.queue.expiresAtMs
		if forceNoop {
			qName = ""
			dedupWin = -1
			ordering = ""
			defTTL = -1
			expAt = -1
		}
		insertArgs = []any{
			p.targetQueue, string(p.forced), visibleAt, now, expiresAt,
			nz(p.msg.MessageID), nz(p.msg.CorrelationID), nz(p.msg.ReplyTo), nz(p.msg.GroupID),
			nz(p.msg.ContentType), nz(p.msg.Subject), p.props, p.body,
			qName, dedupWin, ordering, defTTL, expAt, now,
			p.dedupKey, windowStart,
		}
		lookupArgs = []any{
			qName, p.dedupKey, windowStart,
			dedupWin, ordering, defTTL, expAt, now,
		}
	}
	upsertArgs := []any{p.targetQueue, p.dedupKey, p.dedupHash, now, p.targetQueue}
	return []libsqlcompat.PipelineStmt{
		{SQL: "BEGIN", WantRows: false},
		{SQL: insertSQL, Args: insertArgs, WantRows: true},
		{SQL: fencedDedupUpsertSQL, Args: upsertArgs, WantRows: false},
		{SQL: lookupSQL, Args: lookupArgs, WantRows: true},
		{SQL: "COMMIT", WantRows: false},
	}, true
}

func (p *sendOneFastPlan) buildPipelineStmt(now int64) (libsqlcompat.PipelineStmt, bool) {
	if p.dedup {
		steps, ok := p.buildDedupSteps(now, false)
		if !ok {
			return libsqlcompat.PipelineStmt{}, false
		}
		return libsqlcompat.PipelineStmt{Batch: steps}, true
	}
	args, ok := p.buildArgs(now)
	if !ok {
		return libsqlcompat.PipelineStmt{}, false
	}
	return libsqlcompat.PipelineStmt{
		SQL:      p.query(),
		Args:     args,
		WantRows: true,
	}, true
}

// resolveTargetsRemoteRead populates the remote routing cache using the read
// pool (zero write admission). It never returns ErrQueueNotFound: empty or
// failing reads leave authoritative error handling to inTx.
func (e *Engine) resolveTargetsRemoteRead(ctx context.Context, name string) ([]target, error) {
	var direct *target
	var subs []target
	err := e.db.queryFresh(ctx, resolveTargetsRemoteSQL,
		func() []any {
			direct = nil
			subs = subs[:0]
			now := e.now()
			return []any{name, now, name, now}
		},
		func(rows *sql.Rows) error {
			for rows.Next() {
				var isSub int
				var q queueRow
				var ordering string
				var fj sql.NullString
				if err := rows.Scan(&isSub, &q.name, &q.defaultTTLMs, &q.dedupWindowMs, &ordering, &fj, &q.expiresAtMs); err != nil {
					return err
				}
				q.ordering = OrderingMode(ordering)
				q.lifecycleState = "active"
				if isSub == 0 {
					t := target{name: q.name, queue: q}
					direct = &t
					continue
				}
				subs = append(subs, e.targetFor(q, fj))
			}
			return rows.Err()
		})
	if err != nil {
		return nil, err
	}
	if direct != nil {
		return []target{*direct}, nil
	}
	if len(subs) == 0 {
		return nil, nil
	}
	sort.Slice(subs, func(i, j int) bool { return subs[i].name < subs[j].name })
	return subs, nil
}

// warmRemoteRoute deduplicates cold route lookups per address so a burst of
// concurrent sends after startup or Subscribe shares one read-pool RTT instead
// of serializing every caller through inTx.
func (e *Engine) warmRemoteRoute(ctx context.Context, name string) {
	if ctx.Err() != nil {
		return
	}
	e.warmMu.Lock()
	if e.warming == nil {
		e.warming = map[string]*routeWarmCall{}
	}
	if call, ok := e.warming[name]; ok {
		e.warmMu.Unlock()
		select {
		case <-call.done:
		case <-ctx.Done():
		case <-e.closed:
		}
		return
	}
	call := &routeWarmCall{done: make(chan struct{})}
	e.warming[name] = call
	e.warmMu.Unlock()

	defer func() {
		e.warmMu.Lock()
		delete(e.warming, name)
		e.warmMu.Unlock()
		close(call.done)
	}()

	e.qmu.RLock()
	routeEpoch := e.qepoch
	e.qmu.RUnlock()
	targets, err := e.resolveTargetsRemoteRead(ctx, name)
	if err == nil && len(targets) > 0 {
		e.rememberRemoteTargets(name, targets, routeEpoch)
	}
}

func (e *Engine) lookupCachedRoute(name string) (queueRow, bool, []target, bool) {
	e.qmu.RLock()
	q, hasDirect := e.qcache[name]
	cachedTargets, hasRoute := e.tcache[name]
	e.qmu.RUnlock()
	if !hasDirect && hasRoute && len(cachedTargets) == 1 && !cachedTargets[0].fanout {
		q = cachedTargets[0].queue
		hasDirect = true
	}
	return q, hasDirect, cachedTargets, hasRoute
}

func (e *Engine) planSendOneFastRemote(ctx context.Context, name string, m OutMessage, atMs int64, forced State) (*sendOneFastPlan, bool) {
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

	q, hasDirect, cachedTargets, hasRoute := e.lookupCachedRoute(name)
	if !hasDirect && !hasRoute {
		e.warmRemoteRoute(ctx, name)
		q, hasDirect, cachedTargets, hasRoute = e.lookupCachedRoute(name)
	}

	now := e.now()
	if hasDirect {
		if q.lifecycleState != "active" || (q.expiresAtMs > 0 && q.expiresAtMs <= now) {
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
		plan := &sendOneFastPlan{
			routeName:   name,
			targetQueue: q.name,
			queue:       q,
			msg:         m,
			props:       props,
			body:        body,
			atMs:        atMs,
			forced:      forced,
		}
		if q.dedupWindowMs > 0 {
			if !utf8.ValidString(m.MessageID) {
				return nil, false
			}
			hash := sha256hex(body)
			key := m.MessageID
			if key == "" {
				key = hash
			}
			plan.dedup = true
			plan.dedupKey = key
			plan.dedupHash = hash
		}
		return plan, true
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
		roster[i] = fastTopicSubFence{
			name:        t.name,
			filterJSON:  t.filterJSON,
			expiresAtMs: t.queue.expiresAtMs,
		}
	}
	visibleAt := now
	if atMs > 0 {
		visibleAt = atMs
	}
	matched := make([]fastTopicMatched, 0, len(subs))
	for i := range subs {
		t := &subs[i]
		if !e.filterAccepts(*t, m, now, visibleAt) {
			continue
		}
		qCopy := t.queue
		roster[i].matched = &qCopy
		matched = append(matched, fastTopicMatched{
			name:       t.name,
			queue:      qCopy,
			filterJSON: t.filterJSON,
		})
	}
	if len(matched) == 0 {
		return &sendOneFastPlan{
			routeName: name,
			fanout:    true,
			zeroMatch: true,
			topic:     name,
			roster:    roster,
			msg:       m,
			props:     props,
			body:      body,
			atMs:      atMs,
			forced:    forced,
		}, true
	}

	anyDedup := false
	for i := range matched {
		mq := matched[i].queue
		if mq.ordering == OrderGroupFIFO && m.GroupID == "" {
			return nil, false
		}
		if _, _, err := messageTimes(mq, m, atMs, forced, now); err != nil {
			return nil, false
		}
		if mq.dedupWindowMs > 0 {
			anyDedup = true
		}
	}
	if anyDedup {
		if len(matched) > 1 || !utf8.ValidString(m.MessageID) {
			return nil, false
		}
		hash := sha256hex(body)
		key := m.MessageID
		if key == "" {
			key = hash
		}
		return &sendOneFastPlan{
			routeName:   name,
			targetQueue: matched[0].name,
			queue:       matched[0].queue,
			fanout:      true,
			dedup:       true,
			dedupKey:    key,
			dedupHash:   hash,
			topic:       name,
			matched:     matched,
			roster:      roster,
			msg:         m,
			props:       props,
			body:        body,
			atMs:        atMs,
			forced:      forced,
		}, true
	}

	return &sendOneFastPlan{
		routeName:   name,
		targetQueue: matched[len(matched)-1].name,
		queue:       matched[len(matched)-1].queue,
		fanout:      true,
		topic:       name,
		matched:     matched,
		roster:      roster,
		msg:         m,
		props:       props,
		body:        body,
		atMs:        atMs,
		forced:      forced,
	}, true
}

func (e *Engine) tryZeroMatchTopicFastRemote(ctx context.Context, plan *sendOneFastPlan) (bool, error) {
	query := buildFencedZeroMatchTopicSQL(plan.roster)
	var fenceOK int
	var skipped bool
	err := e.db.queryFresh(ctx, query, func() []any {
		fenceOK = 0
		skipped = false
		now := e.now()
		if !plan.rosterLiveAt(now) {
			skipped = true
			return appendTopicRosterFenceArgs(nil, plan.topic, plan.roster, now, true)
		}
		return appendTopicRosterFenceArgs(nil, plan.topic, plan.roster, now, false)
	}, func(rows *sql.Rows) error {
		if rows.Next() {
			if err := rows.Scan(&fenceOK); err != nil {
				return err
			}
		}
		return rows.Err()
	})
	if err != nil {
		return true, err
	}
	if skipped || fenceOK != 1 {
		e.invalidateTopology(plan.routeName)
		return false, nil
	}
	return true, nil
}

func (e *Engine) tryDedupSendFastRemote(ctx context.Context, plan *sendOneFastPlan, permit *preAcquiredRemoteWrite) (int64, bool, bool, error) {
	insertSQL, lookupSQL := plan.dedupSQLs()
	batchSQL := "BEGIN;\n" + insertSQL + ";\n" + fencedDedupUpsertSQL + ";\n" + lookupSQL + ";\nCOMMIT"
	epoch := e.observationEpoch()
	var (
		skipped     bool
		insertedSeq int64
		existSeq    int64
		existHash   sql.NullString
		hasExist    bool
	)
	err := e.db.queryFreshWriteWithPermit(ctx, permit, batchSQL, func() []any {
		skipped = false
		insertedSeq = 0
		existSeq = 0
		existHash = sql.NullString{}
		hasExist = false
		steps, valid := plan.buildDedupSteps(e.now(), false)
		if !valid {
			skipped = true
			steps, _ = plan.buildDedupSteps(0, true)
		}
		args := make([]any, 0, len(steps[1].Args)+len(steps[2].Args)+len(steps[3].Args))
		args = append(args, steps[1].Args...)
		args = append(args, steps[2].Args...)
		args = append(args, steps[3].Args...)
		return args
	}, func(rows *sql.Rows) error {
		// Step 0: BEGIN
		for rows.Next() {
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Step 1: INSERT ... RETURNING id
		if !rows.NextResultSet() {
			if err := rows.Err(); err != nil {
				return err
			}
			return fmt.Errorf("mqlite: missing dedup send insert result set")
		}
		if rows.Next() {
			if err := rows.Scan(&insertedSeq); err != nil {
				return err
			}
			if insertedSeq <= 0 || rows.Next() {
				return fmt.Errorf("mqlite: invalid dedup send insert result")
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Step 2: INSERT INTO dedup ...
		if !rows.NextResultSet() {
			if err := rows.Err(); err != nil {
				return err
			}
			return fmt.Errorf("mqlite: missing dedup upsert result set")
		}
		for rows.Next() {
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Step 3: SELECT seq_number, request_hash FROM dedup ...
		if !rows.NextResultSet() {
			if err := rows.Err(); err != nil {
				return err
			}
			return fmt.Errorf("mqlite: missing dedup lookup result set")
		}
		if rows.Next() {
			if err := rows.Scan(&existSeq, &existHash); err != nil {
				return err
			}
			hasExist = true
			if rows.Next() {
				return fmt.Errorf("mqlite: unexpected extra dedup lookup row")
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		// Step 4: COMMIT
		if !rows.NextResultSet() {
			if err := rows.Err(); err != nil {
				return err
			}
			return fmt.Errorf("mqlite: missing dedup send commit result set")
		}
		for rows.Next() {
		}
		return rows.Err()
	})
	if err != nil {
		return 0, false, true, err
	}
	if skipped {
		e.invalidateTopology(plan.routeName)
		return 0, false, false, nil
	}
	if insertedSeq > 0 {
		e.recordMessage(plan.targetQueue, "enqueued", 1, epoch)
		if plan.forced == StateScheduled {
			e.recordMessage(plan.targetQueue, "scheduled", 1, epoch)
		}
		if plan.forced == StateActive {
			e.note.notify(plan.targetQueue)
		}
		return insertedSeq, false, true, nil
	}
	if hasExist && existSeq > 0 {
		if existHash.Valid && existHash.String != plan.dedupHash {
			e.recordMessage(plan.targetQueue, "dedup_conflict", 1, epoch)
			return 0, true, true, nil
		}
		e.recordMessage(plan.targetQueue, "deduplicated", 1, epoch)
		return existSeq, false, true, nil
	}
	e.invalidateTopology(plan.routeName)
	return 0, false, false, nil
}

func (e *Engine) trySendOneFastRemote(ctx context.Context, name string, m OutMessage, atMs int64, forced State) (int64, bool, bool, error) {
	plan, ok := e.planSendOneFastRemote(ctx, name, m, atMs, forced)
	if !ok {
		return 0, false, false, nil
	}
	if plan.zeroMatch {
		handled, err := e.tryZeroMatchTopicFastRemote(ctx, plan)
		return 0, false, handled, err
	}
	seq, conflict, outcome, permit, err := e.coalesceFastSend(ctx, plan)
	defer permit.finish()
	switch outcome {
	case sendCoalesceDone:
		return seq, conflict, true, err
	case sendCoalesceFallbackToTx:
		return 0, false, false, nil
	}
	if plan.dedup {
		return e.tryDedupSendFastRemote(ctx, plan, permit)
	}
	epoch := e.observationEpoch()
	var skipped bool
	seq = 0
	var gotQueues []string
	var lastSeq int64
	err = e.db.queryFreshWriteWithPermit(ctx, permit, plan.query(), func() []any {
		seq = 0
		lastSeq = 0
		gotQueues = gotQueues[:0]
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
		if plan.fanout {
			wantLast := plan.matched[len(plan.matched)-1].name
			for rows.Next() {
				var id int64
				var qRaw []byte
				if err := rows.Scan(&id, &qRaw); err != nil {
					return err
				}
				if id <= 0 {
					return fmt.Errorf("mqlite: invalid fast topic insert id=%d", id)
				}
				qName := string(qRaw)
				gotQueues = append(gotQueues, qName)
				if qName == wantLast {
					lastSeq = id
				}
			}
			return rows.Err()
		}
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
		return 0, false, true, err
	}
	if plan.fanout {
		if skipped || len(gotQueues) == 0 {
			e.invalidateTopology(name)
			return 0, false, false, nil
		}
		if len(gotQueues) != len(plan.matched) || lastSeq <= 0 {
			return 0, false, true, unknownRemoteWrite(fmt.Errorf("mqlite: fast topic insert returned %d rows, want %d", len(gotQueues), len(plan.matched)))
		}
		for i := range plan.matched {
			qName := plan.matched[i].name
			e.recordMessage(qName, "enqueued", 1, epoch)
			if forced == StateScheduled {
				e.recordMessage(qName, "scheduled", 1, epoch)
			}
			if forced == StateActive {
				e.note.notify(qName)
			}
		}
		return lastSeq, false, true, nil
	}
	if skipped || seq == 0 {
		// Cached metadata/roster drifted (deleted, expired, dedup changed,
		// filter changed, or subscription added/removed). Drop stale cache and
		// fall back cleanly to the transactional path.
		e.invalidateTopology(name)
		return 0, false, false, nil
	}
	e.recordMessage(plan.targetQueue, "enqueued", 1, epoch)
	if forced == StateScheduled {
		e.recordMessage(plan.targetQueue, "scheduled", 1, epoch)
	}
	if forced == StateActive {
		e.note.notify(plan.targetQueue)
	}
	return seq, false, true, nil
}
