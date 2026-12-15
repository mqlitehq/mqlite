package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

const (
	maxFastBatchClaim       = 16
	remoteReceiveProbeLimit = maxFastBatchClaim
	maxFastAttemptLeases    = 32
	maxFastAttemptBlobBytes = 65536

	maxPendingReceiveGroups = 2
	maxReceivePipelineItems = 32
	maxReceivePipelineStmts = 64
	maxReceivePipelineBytes = 512 << 10
)

type receiveCoalesceOutcome uint8

const (
	receiveCoalesceSkipped      receiveCoalesceOutcome = iota // did not join a group; run direct 1-RTT path
	receiveCoalesceDone                                       // claimed >= 1 messages or definite/unknown error
	receiveCoalesceFallbackToTx                               // 0 claimed rows or expired/stale queue; fall back to inTx
)

type receiveFastPlan struct {
	queue     queueRow
	count     int
	attemptID string
}

type receiveMemberResult struct {
	outcome    receiveCoalesceOutcome
	msgs       []*Message
	err        error
	invalidate bool
}

// receiveGroup collects compatible remote 1-RTT PeekLock Receive calls
// (single-message, multi-message up to 16, and AttemptID claims) already
// waiting behind an active remoteWriter, and dispatches them as independent
// operations inside one Hrana HTTP /v2/pipeline POST.
//
// Hrana executes pipeline requests sequentially on the same SQLite stream:
// each auto-commit claim or transactional batch commits before the next
// operation runs, so concurrent callers on the same queue never double-claim a
// message and GroupFIFO / StrictFIFO head-of-line invariants remain exact.
type receiveGroup struct {
	e         *Engine
	ctx       context.Context
	cancel    context.CancelFunc
	attempt   *storageAttempt
	waiter    *remoteWriteWaiter
	members   []*receiveMember
	stmts     int
	bytes     int
	sealed    bool
	completed bool
	panicking bool
	panic     any
}

type receiveMember struct {
	ctx        context.Context
	plan       *receiveFastPlan
	epoch      uint64
	tokens     []string
	done       chan struct{}
	active     bool
	dispatched bool
	result     receiveMemberResult
	attempt    *storageAttempt
}

func (e *Engine) maxFastBatchByBudget() int {
	if e.maxMsgBytes <= 0 {
		return 0
	}
	// Conservative worst-case wire estimate per message: base64 expands a binary
	// Body by ceil(4/3) without JSON escaping, plus 64 KiB for fixed fields,
	// metadata, and JSON escaping. At the default 1 MiB body cap and 32 MiB
	// response budget, this cleanly permits the full maxFastBatchClaim (16).
	b64Body := e.maxMsgBytes + (e.maxMsgBytes+2)/3
	if b64Body < e.maxMsgBytes || b64Body > math.MaxInt64-(64<<10) {
		return 0
	}
	perMsg := b64Body + 64<<10
	if maxResponseBytes < perMsg {
		return 0
	}
	n := int(maxResponseBytes / perMsg)
	if n > maxFastBatchClaim {
		n = maxFastBatchClaim
	}
	return n
}

func receiveMergeSize(plan *receiveFastPlan) (int, int, bool) {
	if plan == nil || plan.count <= 0 || plan.count > maxFastBatchClaim {
		return 0, 0, false
	}
	if !utf8.ValidString(plan.queue.name) || !utf8.ValidString(plan.attemptID) {
		return 0, 0, false
	}
	stmts := plan.count
	if plan.attemptID != "" {
		stmts++
	}
	n := 512 + stmts*(512+6*len(plan.queue.name)) + 6*len(plan.attemptID)
	if n > maxReceivePipelineBytes {
		return 0, 0, false
	}
	return n, stmts, true
}

func (p *receiveFastPlan) buildPipelineStmt(now int64) (libsqlcompat.PipelineStmt, []string, bool) {
	if p.queue.expiresAtMs > 0 && p.queue.expiresAtMs <= now {
		return libsqlcompat.PipelineStmt{}, nil, false
	}
	lockUntil := queueLockUntil(p.queue, now)
	tokens := make([]string, p.count)
	for i := range tokens {
		tokens[i] = randToken()
	}

	firstArgs := make([]any, 0, 11)
	firstArgs = append(firstArgs,
		lockUntil, tokens[0],
		p.queue.name, now, p.queue.lockDurationMs, string(p.queue.ordering), p.queue.expiresAtMs,
	)
	if p.attemptID != "" {
		firstArgs = append(firstArgs, p.attemptID, now)
	}
	firstArgs = append(firstArgs, now, now)
	firstSQL := firstClaimSQLFor(p.queue.ordering, p.attemptID != "", true)

	// Single-message PeekLock without AttemptID is a single auto-commit UPDATE.
	if p.count == 1 && p.attemptID == "" {
		return libsqlcompat.PipelineStmt{
			SQL:      firstSQL,
			Args:     firstArgs,
			WantRows: true,
		}, tokens, true
	}

	extra := 2 // BEGIN + COMMIT
	if p.attemptID != "" {
		extra++ // INSERT INTO receive_attempts
	}
	steps := make([]libsqlcompat.PipelineStmt, 0, p.count+extra)
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: "BEGIN", WantRows: false})
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: firstSQL, Args: firstArgs, WantRows: true})
	for i := 1; i < p.count; i++ {
		steps = append(steps, libsqlcompat.PipelineStmt{
			SQL: remoteChainedClaimSQL,
			Args: []any{
				lockUntil, tokens[i],
				p.queue.name,
				p.queue.name, tokens[i-1],
				now, now,
			},
			WantRows: true,
		})
	}
	if p.attemptID != "" {
		ttl := p.queue.lockDurationMs
		if ttl < recvAttemptTTLFloorMs {
			ttl = recvAttemptTTLFloorMs
		}
		attemptExpires := boundedDeadlineMs(now, ttl, p.queue.expiresAtMs)
		if p.count == 1 {
			attemptSQL := `INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
				SELECT ?, ?,
				       '{"version":1,"mode":0,"leases":[{"seq_number":' || id || ',"lock_token":"' || lock_token || '","locked_until_ms":' || locked_until || '}]}',
				       ?, ?
				  FROM messages
				 WHERE queue=? AND lock_token=? AND state='locked'`
			steps = append(steps, libsqlcompat.PipelineStmt{
				SQL:      attemptSQL,
				Args:     []any{p.queue.name, p.attemptID, now, attemptExpires, p.queue.name, tokens[0]},
				WantRows: false,
			})
		} else {
			inPlaceholders := strings.TrimSuffix(strings.Repeat("?,", p.count), ",")
			// Avoid bare HAVING without GROUP BY: libSQL/Turso's Rust sqlite3-parser
			// rejects HAVING without GROUP BY. GROUP_CONCAT returns NULL on 0 rows,
			// so filtering WHERE leases IS NOT NULL skips empty claims identically.
			attemptSQL := `INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
				SELECT ?, ?,
				       '{"version":1,"mode":0,"leases":[' || leases || ']}',
				       ?, ?
				  FROM (
				    SELECT GROUP_CONCAT('{"seq_number":' || id || ',"lock_token":"' || lock_token || '","locked_until_ms":' || locked_until || '}', ',') AS leases
				      FROM (
				        SELECT id, lock_token, locked_until
				          FROM messages
				         WHERE queue=? AND state='locked' AND lock_token IN (` + inPlaceholders + `)
				         ORDER BY id ASC
				      )
				  )
				 WHERE leases IS NOT NULL`
			attemptArgs := make([]any, 0, 5+p.count)
			attemptArgs = append(attemptArgs, p.queue.name, p.attemptID, now, attemptExpires, p.queue.name)
			for _, tok := range tokens {
				attemptArgs = append(attemptArgs, tok)
			}
			steps = append(steps, libsqlcompat.PipelineStmt{
				SQL:      attemptSQL,
				Args:     attemptArgs,
				WantRows: false,
			})
		}
	}
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: "COMMIT", WantRows: false})
	return libsqlcompat.PipelineStmt{Batch: steps}, tokens, true
}

func decodeClaimedPipelineRow(row []any, token string) (*Message, error) {
	if len(row) != 12 {
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined claim row width %d", len(row)))
	}
	seq, ok := row[0].(int64)
	if !ok || seq <= 0 {
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined claim seq %T", row[0]))
	}
	var body []byte
	switch b := row[1].(type) {
	case nil:
		body = []byte{}
	case []byte:
		body = append([]byte(nil), b...)
	case string:
		body = []byte(b)
	default:
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined claim body %T", row[1]))
	}
	dc, ok := row[2].(int64)
	if !ok || dc <= 0 {
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined claim delivery_count %T", row[2]))
	}
	groupID, _, gOK := pipelineRowNullableString(row[3])
	msgID, _, mOK := pipelineRowNullableString(row[4])
	corrID, _, cOK := pipelineRowNullableString(row[5])
	replyTo, _, rOK := pipelineRowNullableString(row[6])
	subject, _, sOK := pipelineRowNullableString(row[7])
	ctype, _, ctOK := pipelineRowNullableString(row[8])
	propsStr, propsValid, pOK := pipelineRowNullableString(row[9])
	enqAt, eOK := row[10].(int64)
	lockUntil, lOK := row[11].(int64)
	if !gOK || !mOK || !cOK || !rOK || !sOK || !ctOK || !pOK || !eOK || !lOK {
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined claim metadata types"))
	}
	return &Message{
		SeqNumber:     seq,
		Body:          body,
		DeliveryCount: int(dc),
		LockToken:     token,
		GroupID:       groupID,
		MessageID:     msgID,
		CorrelationID: corrID,
		ReplyTo:       replyTo,
		Subject:       subject,
		ContentType:   ctype,
		Properties:    parseProps(sql.NullString{String: propsStr, Valid: propsValid}),
		EnqueuedAtMs:  enqAt,
		LockedUntilMs: lockUntil,
	}, nil
}

func (e *Engine) applyFastReceiveResult(plan *receiveFastPlan, tokens []string, sr libsqlcompat.PipelineStepResult, epoch uint64) ([]*Message, bool, error) {
	var msgs []*Message
	if plan.count == 1 && plan.attemptID == "" {
		if len(sr.Rows) == 0 {
			return nil, false, nil
		}
		if len(sr.Rows) != 1 {
			return nil, true, unknownRemoteWrite(fmt.Errorf("mqlite: pipelined single claim returned %d rows", len(sr.Rows)))
		}
		m, err := decodeClaimedPipelineRow(sr.Rows[0], tokens[0])
		if err != nil {
			return nil, true, err
		}
		msgs = []*Message{m}
	} else {
		wantSteps := plan.count + 2
		if plan.attemptID != "" {
			wantSteps++
		}
		if len(sr.BatchRows) != wantSteps {
			return nil, true, unknownRemoteWrite(fmt.Errorf("mqlite: pipelined receive batch returned %d steps, want %d", len(sr.BatchRows), wantSteps))
		}
		msgs = make([]*Message, 0, plan.count)
		for i := 0; i < plan.count; i++ {
			stepRows := sr.BatchRows[1+i]
			if len(stepRows) == 0 {
				break
			}
			if len(stepRows) != 1 {
				return nil, true, unknownRemoteWrite(fmt.Errorf("mqlite: pipelined batch claim step %d returned %d rows", i, len(stepRows)))
			}
			m, err := decodeClaimedPipelineRow(stepRows[0], tokens[i])
			if err != nil {
				return nil, true, err
			}
			msgs = append(msgs, m)
		}
		if len(msgs) == 0 {
			return nil, false, nil
		}
	}

	e.recordMessage(plan.queue.name, "delivered", int64(len(msgs)), epoch)
	var redelivered int64
	for _, m := range msgs {
		if m.DeliveryCount > 1 {
			redelivered++
		}
	}
	if redelivered > 0 {
		e.recordMessage(plan.queue.name, "redelivered", redelivered, epoch)
	}
	if hasExpiredPeekLockLease(msgs, e.now()) {
		return nil, true, fmt.Errorf("%w: delivery lease expired before response return", ErrUnavailable)
	}
	return msgs, true, nil
}

func (e *Engine) coalesceFastReceive(ctx context.Context, plan *receiveFastPlan) ([]*Message, receiveCoalesceOutcome, *preAcquiredRemoteWrite, error) {
	d := e.db
	if !d.isRemoteHTTP() {
		return nil, receiveCoalesceSkipped, nil, nil
	}
	size, stmtCount, eligible := receiveMergeSize(plan)
	if !eligible {
		return nil, receiveCoalesceFallbackToTx, nil, nil
	}
	d.closeMu.Lock()
	if d.closing {
		d.closeMu.Unlock()
		return nil, receiveCoalesceSkipped, nil, nil
	}
	if err := ctx.Err(); err != nil {
		d.closeMu.Unlock()
		return nil, receiveCoalesceSkipped, nil, err
	}
	w := &d.writer
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		d.closeMu.Unlock()
		return nil, receiveCoalesceSkipped, nil, nil
	}
	if !w.held && w.waiters == 0 {
		// Atomically claim the idle normal permit before unlocking w.mu so
		// simultaneous Receive bursts immediately observe w.held=true and join
		// a receiveGroup instead of racing into separate serialized claims.
		w.held = true
		w.renewBurst = 0
		w.urgentBurst = 0
		w.normalBurst = 1
		permit := &preAcquiredRemoteWrite{
			releaseFn: w.releaseFunc(),
			inFlight:  &d.inFlight,
		}
		d.inFlight.Add(1)
		w.mu.Unlock()
		d.closeMu.Unlock()
		return nil, receiveCoalesceSkipped, permit, nil
	}
	var g *receiveGroup
	if tail := w.normal.Back(); tail != nil {
		candidate := tail.Value.(*remoteWriteWaiter).receive
		if candidate != nil && !candidate.sealed && candidate.ctx.Err() == nil &&
			len(candidate.members) < maxReceivePipelineItems &&
			candidate.stmts+stmtCount <= maxReceivePipelineStmts &&
			candidate.bytes+size <= maxReceivePipelineBytes {
			g = candidate
		}
	}
	created := false
	if g == nil {
		if w.receiveGroups >= maxPendingReceiveGroups || w.waiters >= w.waiterLimitLocked() {
			w.mu.Unlock()
			d.closeMu.Unlock()
			return nil, receiveCoalesceSkipped, nil, nil
		}
		groupCtx, attempt := startStorage(context.Background(), "write")
		groupCtx, cancel := context.WithCancel(groupCtx)
		g = &receiveGroup{e: e, ctx: groupCtx, cancel: cancel, attempt: attempt}
		g.waiter = &remoteWriteWaiter{ready: make(chan struct{}), receive: g}
		w.pushWaiterLocked(&w.normal, g.waiter)
		w.receiveGroups++
		d.inFlight.Add(1)
		created = true
	}
	_, attempt := startStorage(ctx, "write")
	m := &receiveMember{
		ctx:     ctx,
		plan:    plan,
		epoch:   e.observationEpoch(),
		done:    make(chan struct{}),
		active:  true,
		attempt: attempt,
	}
	g.members = append(g.members, m)
	g.stmts += stmtCount
	g.bytes += size
	w.mu.Unlock()
	d.closeMu.Unlock()
	if created {
		go g.run()
	}
	msgs, outcome, err := g.wait(m)
	return msgs, outcome, nil, err
}

func (g *receiveGroup) leaveLocked(m *receiveMember) bool {
	m.active = false
	live := false
	if !g.completed {
		for _, member := range g.members {
			if member.active && member.ctx.Err() == nil {
				live = true
				break
			}
		}
	}
	if !live {
		g.sealed = true
	}
	return !live
}

func (g *receiveGroup) wait(m *receiveMember) (msgs []*Message, outcome receiveCoalesceOutcome, resultErr error) {
	resultErr = fmt.Errorf("%w: receive caller exited before completion", ErrOutcomeUnknown)
	defer func() {
		w := &g.e.db.writer
		w.mu.Lock()
		cancel := g.leaveLocked(m)
		w.mu.Unlock()
		if cancel {
			g.cancel()
		}
		m.attempt.retries.Store(g.attempt.retries.Load())
		g.e.db.finishStorage(m.attempt, resultErr)
	}()
	select {
	case <-m.done:
	case <-m.ctx.Done():
	}
	w := &g.e.db.writer
	w.mu.Lock()
	complete := g.completed
	dispatched := m.dispatched
	res := m.result
	panicking, panicVal := g.panicking, g.panic
	cancel := false
	if !complete {
		cancel = g.leaveLocked(m)
	}
	w.mu.Unlock()
	if cancel {
		g.cancel()
	}
	if complete && panicking {
		panic(panicVal)
	}
	if !complete {
		if !dispatched {
			return nil, receiveCoalesceDone, m.ctx.Err()
		}
		return nil, receiveCoalesceDone, fmt.Errorf("%w: remote receive interrupted before acknowledgement", ErrOutcomeUnknown)
	}
	if !dispatched && m.ctx.Err() != nil {
		return nil, receiveCoalesceDone, m.ctx.Err()
	}
	if res.invalidate {
		g.e.invalidateLifecycle(m.plan.queue.name)
	}
	if res.outcome == receiveCoalesceSkipped {
		return nil, receiveCoalesceSkipped, nil
	}
	if res.outcome == receiveCoalesceFallbackToTx {
		return nil, receiveCoalesceFallbackToTx, nil
	}
	return res.msgs, receiveCoalesceDone, res.err
}

func (g *receiveGroup) run() {
	results := make(map[*receiveMember]receiveMemberResult)
	returned := false
	var panicVal any
	defer func() {
		g.finish(results, !returned, panicVal)
	}()
	func() {
		defer func() {
			if !returned {
				panicVal = recover()
			}
		}()
		g.execute(results)
		returned = true
	}()
}

func (g *receiveGroup) execute(results map[*receiveMember]receiveMemberResult) {
	d := g.e.db
	w := &d.writer
	p := g.waiter
	g.waiter = nil
	release, err := w.await(g.ctx, p)
	if err != nil {
		g.setUnsetResults(results, receiveMemberResult{outcome: receiveCoalesceDone, err: err})
		return
	}
	defer release()

	conn, err := d.sql.Conn(g.ctx)
	if err != nil {
		if d.retryable(err) {
			g.setUnsetResults(results, receiveMemberResult{outcome: receiveCoalesceSkipped})
			return
		}
		g.setUnsetResults(results, receiveMemberResult{outcome: receiveCoalesceDone, err: err})
		return
	}
	defer conn.Close()

	now := g.e.now()
	w.mu.Lock()
	var batchMembers []*receiveMember
	var stmts []libsqlcompat.PipelineStmt
	for _, m := range g.members {
		if !m.active || m.ctx.Err() != nil {
			continue
		}
		stmt, tokens, valid := m.plan.buildPipelineStmt(now)
		if !valid {
			results[m] = receiveMemberResult{outcome: receiveCoalesceFallbackToTx, invalidate: true}
			continue
		}
		m.tokens = tokens
		m.dispatched = true
		batchMembers = append(batchMembers, m)
		stmts = append(stmts, stmt)
	}
	if len(stmts) == 0 {
		w.mu.Unlock()
		g.cancel()
		return
	}
	w.mu.Unlock()

	var stepResults []libsqlcompat.PipelineStepResult
	rawErr := conn.Raw(func(driverConn any) error {
		exec, ok := driverConn.(libsqlcompat.PipelineExecutor)
		if !ok {
			return errSendPipelineUnsupported
		}
		var execErr error
		stepResults, execErr = exec.ExecuteIndependentPipeline(g.ctx, stmts)
		return execErr
	})

	if errors.Is(rawErr, errSendPipelineUnsupported) {
		w.mu.Lock()
		for _, m := range batchMembers {
			m.dispatched = false
		}
		w.mu.Unlock()
		for _, m := range batchMembers {
			results[m] = receiveMemberResult{outcome: receiveCoalesceFallbackToTx}
		}
		return
	}
	if rawErr != nil {
		errOut := rawErr
		if remoteWriteMayHaveCommitted(rawErr) {
			errOut = unknownRemoteWrite(rawErr)
		}
		for _, m := range batchMembers {
			results[m] = receiveMemberResult{outcome: receiveCoalesceDone, err: errOut}
		}
		return
	}
	if len(stepResults) != len(batchMembers) {
		errOut := unknownRemoteWrite(fmt.Errorf("mqlite: receive pipeline returned %d results for %d statements", len(stepResults), len(batchMembers)))
		for _, m := range batchMembers {
			results[m] = receiveMemberResult{outcome: receiveCoalesceDone, err: errOut}
		}
		return
	}

	for i, m := range batchMembers {
		sr := stepResults[i]
		if sr.Err != nil {
			if d.retryableWrite(sr.Err) {
				results[m] = receiveMemberResult{outcome: receiveCoalesceSkipped}
			} else if remoteWriteMayHaveCommitted(sr.Err) {
				results[m] = receiveMemberResult{outcome: receiveCoalesceDone, err: unknownRemoteWrite(sr.Err)}
			} else {
				results[m] = receiveMemberResult{outcome: receiveCoalesceDone, err: sr.Err}
			}
			continue
		}
		msgs, handled, applyErr := g.e.applyFastReceiveResult(m.plan, m.tokens, sr, m.epoch)
		if !handled {
			results[m] = receiveMemberResult{outcome: receiveCoalesceFallbackToTx}
			continue
		}
		results[m] = receiveMemberResult{outcome: receiveCoalesceDone, msgs: msgs, err: applyErr}
	}
}

func (g *receiveGroup) setUnsetResults(results map[*receiveMember]receiveMemberResult, res receiveMemberResult) {
	w := &g.e.db.writer
	w.mu.Lock()
	for _, m := range g.members {
		if _, ok := results[m]; !ok {
			results[m] = res
		}
	}
	w.mu.Unlock()
}

func (g *receiveGroup) finish(results map[*receiveMember]receiveMemberResult, panicking bool, panicVal any) {
	d := g.e.db
	w := &d.writer
	w.mu.Lock()
	if p := g.waiter; p != nil {
		w.removeWaiterLocked(p)
		if p.granted {
			w.releaseLocked()
		}
		g.waiter = nil
	}
	g.sealed = true
	g.completed = true
	g.panicking = panicking
	g.panic = panicVal
	w.receiveGroups--
	listeners := false
	for _, m := range g.members {
		if res, ok := results[m]; ok {
			m.result = res
		} else if !m.dispatched && m.ctx.Err() != nil {
			m.result = receiveMemberResult{outcome: receiveCoalesceDone, err: m.ctx.Err()}
		} else {
			m.result = receiveMemberResult{
				outcome: receiveCoalesceDone,
				err:     fmt.Errorf("%w: receive group exited before completion", ErrOutcomeUnknown),
			}
		}
		listeners = listeners || m.active
		close(m.done)
	}
	w.mu.Unlock()
	g.cancel()
	d.finishStorage(g.attempt, nil)
	d.inFlight.Done()
	if panicking && !listeners {
		panic(panicVal)
	}
}

func (e *Engine) tryFastReceiveRemote(ctx context.Context, q queueRow, count int, attemptID string) ([]*Message, bool, error) {
	plan := &receiveFastPlan{queue: q, count: count, attemptID: attemptID}
	msgs, outcome, permit, err := e.coalesceFastReceive(ctx, plan)
	defer permit.finish()
	switch outcome {
	case receiveCoalesceDone:
		return msgs, true, err
	case receiveCoalesceFallbackToTx:
		return nil, false, nil
	}
	if err != nil {
		return nil, false, nil
	}
	epoch := e.observationEpoch()
	var tokens []string
	sr, handled, err := e.db.pipelineWriteWithPermit(ctx, permit, func() (libsqlcompat.PipelineStmt, bool) {
		stmt, t, ok := plan.buildPipelineStmt(e.now())
		if !ok {
			e.invalidateLifecycle(q.name)
			return libsqlcompat.PipelineStmt{}, false
		}
		tokens = t
		return stmt, true
	})
	if !handled {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	return e.applyFastReceiveResult(plan, tokens, sr, epoch)
}

func parseFastAttemptLeases(attemptBlob string) (storedReceiveAttempt, map[int64]storedReceiveLease, bool) {
	stored, err := decodeStoredReceiveAttempt(attemptBlob)
	if err != nil || stored.Mode != PeekLock || len(stored.Leases) == 0 || len(stored.Leases) > maxFastAttemptLeases {
		return storedReceiveAttempt{}, nil, false
	}
	expected := make(map[int64]storedReceiveLease, len(stored.Leases))
	for _, lease := range stored.Leases {
		if lease.SeqNumber <= 0 || lease.LockToken == "" || lease.LockedUntilMs <= 0 || !utf8.ValidString(lease.LockToken) {
			return storedReceiveAttempt{}, nil, false
		}
		if _, dup := expected[lease.SeqNumber]; dup {
			return storedReceiveAttempt{}, nil, false
		}
		expected[lease.SeqNumber] = lease
	}
	return stored, expected, true
}

func decodeReplayPipelineRow(row []any) (*Message, error) {
	if len(row) != 13 {
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined replay row width %d", len(row)))
	}
	token, tokenValid, tOK := pipelineRowNullableString(row[12])
	if !tOK || !tokenValid || token == "" {
		return nil, unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined replay lock_token"))
	}
	return decodeClaimedPipelineRow(row[:12], token)
}

func buildAttemptPipelineStmt(q queueRow, count int, attemptID, attemptBlob string, leases []storedReceiveLease, now int64) (libsqlcompat.PipelineStmt, []string, bool) {
	if q.expiresAtMs > 0 && q.expiresAtMs <= now {
		return libsqlcompat.PipelineStmt{}, nil, false
	}
	lockUntil := queueLockUntil(q, now)
	tokens := make([]string, count)
	for i := range tokens {
		tokens[i] = randToken()
	}

	leaseCount := len(leases)
	leaseConds := make([]string, leaseCount)
	inPlaceholders := make([]string, leaseCount)
	for i := range leases {
		leaseConds[i] = `(id=? AND lock_token=?)`
		inPlaceholders[i] = `?`
	}

	// Step 1: CAS-delete receive_attempts only if the exact stored response is
	// still present, cached queue config still matches a live queue, and at
	// least one stored lease is no longer validly owned at `now`.
	casDeleteSQL := `DELETE FROM receive_attempts
		WHERE queue=? AND attempt_id=? AND response=?
		  AND EXISTS (SELECT 1 FROM queues q
		               WHERE q.name=? AND q.lifecycle_state='active'
		                 AND (q.expires_at=0 OR q.expires_at>?)
		                 AND q.lock_duration_ms=? AND q.ordering_mode=? AND q.expires_at=?)
		  AND (SELECT COUNT(*) FROM messages
		        WHERE queue=? AND state='locked' AND locked_until>?
		          AND (` + strings.Join(leaseConds, " OR ") + `)) < ?`
	casDeleteArgs := make([]any, 0, 11+2*leaseCount)
	casDeleteArgs = append(casDeleteArgs,
		q.name, attemptID, attemptBlob,
		q.name, now, q.lockDurationMs, string(q.ordering), q.expiresAtMs,
		q.name, now,
	)
	for _, lease := range leases {
		casDeleteArgs = append(casDeleteArgs, lease.SeqNumber, lease.LockToken)
	}
	casDeleteArgs = append(casDeleteArgs, leaseCount)

	// Step 2: If the exact attempt row is still live (i.e. Step 1 did not delete
	// it because every stored lease is still owned at `now`), reconstruct the
	// exact original replay response in the same transaction.
	replaySQL := `SELECT ` + remoteClaimResultColumns + `, lock_token FROM messages
		WHERE queue=? AND state='locked' AND locked_until>?
		  AND EXISTS (SELECT 1 FROM queues q
		               WHERE q.name=? AND q.lifecycle_state='active'
		                 AND (q.expires_at=0 OR q.expires_at>?))
		  AND EXISTS (SELECT 1 FROM receive_attempts ra
		               WHERE ra.queue=? AND ra.attempt_id=? AND ra.response=? AND ra.expires_at>?)
		  AND id IN (` + strings.Join(inPlaceholders, ",") + `)`
	replayArgs := make([]any, 0, 8+leaseCount)
	replayArgs = append(replayArgs,
		q.name, now,
		q.name, now,
		q.name, attemptID, attemptBlob, now,
	)
	for _, lease := range leases {
		replayArgs = append(replayArgs, lease.SeqNumber)
	}

	firstSQL := firstClaimSQLFor(q.ordering, true, true)
	firstArgs := []any{
		lockUntil, tokens[0],
		q.name, now, q.lockDurationMs, string(q.ordering), q.expiresAtMs,
		attemptID, now,
		now, now,
	}

	ttl := q.lockDurationMs
	if ttl < recvAttemptTTLFloorMs {
		ttl = recvAttemptTTLFloorMs
	}
	attemptExpires := boundedDeadlineMs(now, ttl, q.expiresAtMs)
	var attemptStmt libsqlcompat.PipelineStmt
	if count == 1 {
		attemptSQL := `INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
			SELECT ?, ?,
			       '{"version":1,"mode":0,"leases":[{"seq_number":' || id || ',"lock_token":"' || lock_token || '","locked_until_ms":' || locked_until || '}]}',
			       ?, ?
			  FROM messages
			 WHERE queue=? AND lock_token=? AND state='locked'`
		attemptStmt = libsqlcompat.PipelineStmt{
			SQL:      attemptSQL,
			Args:     []any{q.name, attemptID, now, attemptExpires, q.name, tokens[0]},
			WantRows: false,
		}
	} else {
		tokPlaceholders := strings.TrimSuffix(strings.Repeat("?,", count), ",")
		attemptSQL := `INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
			SELECT ?, ?,
			       '{"version":1,"mode":0,"leases":[' || leases || ']}',
			       ?, ?
			  FROM (
			    SELECT GROUP_CONCAT('{"seq_number":' || id || ',"lock_token":"' || lock_token || '","locked_until_ms":' || locked_until || '}', ',') AS leases
			      FROM (
			        SELECT id, lock_token, locked_until
			          FROM messages
			         WHERE queue=? AND state='locked' AND lock_token IN (` + tokPlaceholders + `)
			         ORDER BY id ASC
			      )
			  )
			 WHERE leases IS NOT NULL`
		attemptArgs := make([]any, 0, 5+count)
		attemptArgs = append(attemptArgs, q.name, attemptID, now, attemptExpires, q.name)
		for _, tok := range tokens {
			attemptArgs = append(attemptArgs, tok)
		}
		attemptStmt = libsqlcompat.PipelineStmt{
			SQL:      attemptSQL,
			Args:     attemptArgs,
			WantRows: false,
		}
	}

	steps := make([]libsqlcompat.PipelineStmt, 0, count+5)
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: "BEGIN", WantRows: false})
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: casDeleteSQL, Args: casDeleteArgs, WantRows: false})
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: replaySQL, Args: replayArgs, WantRows: true})
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: firstSQL, Args: firstArgs, WantRows: true})
	for i := 1; i < count; i++ {
		steps = append(steps, libsqlcompat.PipelineStmt{
			SQL: remoteChainedClaimSQL,
			Args: []any{
				lockUntil, tokens[i],
				q.name,
				q.name, tokens[i-1],
				now, now,
			},
			WantRows: true,
		})
	}
	steps = append(steps, attemptStmt)
	steps = append(steps, libsqlcompat.PipelineStmt{SQL: "COMMIT", WantRows: false})
	return libsqlcompat.PipelineStmt{Batch: steps}, tokens, true
}

type attemptFlightKey struct {
	queue     string
	attemptID string
	mode      ReceiveMode
}

type attemptFlight struct {
	done       chan struct{}
	replayBlob string
}

type attemptRemoteOutcome uint8

const (
	attemptRemoteNotHandled attemptRemoteOutcome = iota
	attemptRemoteDone
	attemptRemoteReplayExpired
)

func (e *Engine) acquireAttemptFlight(ctx context.Context, key attemptFlightKey) (flight *attemptFlight, leader bool, err error) {
	for {
		e.attemptFlightMu.Lock()
		existing, ok := e.attemptFlights[key]
		if !ok {
			f := &attemptFlight{done: make(chan struct{})}
			e.attemptFlights[key] = f
			e.attemptFlightMu.Unlock()
			return f, true, nil
		}
		e.attemptFlightMu.Unlock()
		select {
		case <-existing.done:
			return existing, false, nil
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
}

func (e *Engine) releaseAttemptFlight(key attemptFlightKey, f *attemptFlight, replayBlob string) {
	f.replayBlob = replayBlob
	e.attemptFlightMu.Lock()
	if e.attemptFlights[key] == f {
		delete(e.attemptFlights, key)
	}
	e.attemptFlightMu.Unlock()
	close(f.done)
}

func hasExpiredPeekLockLease(msgs []*Message, now int64) bool {
	for _, m := range msgs {
		if m != nil && m.LockedUntilMs <= now {
			return true
		}
	}
	return false
}

func minStoredLeaseDeadline(leases []storedReceiveLease) int64 {
	var minDeadline int64
	for i, l := range leases {
		if i == 0 || l.LockedUntilMs < minDeadline {
			minDeadline = l.LockedUntilMs
		}
	}
	return minDeadline
}

func encodeCompactPeekLockAttempt(msgs []*Message) (string, bool) {
	if len(msgs) == 0 || len(msgs) > maxFastAttemptLeases {
		return "", false
	}
	leases := make([]storedReceiveLease, len(msgs))
	for i, m := range msgs {
		if m == nil || m.SeqNumber <= 0 || m.LockToken == "" || m.LockedUntilMs <= 0 {
			return "", false
		}
		leases[i] = storedReceiveLease{
			SeqNumber:     m.SeqNumber,
			LockToken:     m.LockToken,
			LockedUntilMs: m.LockedUntilMs,
		}
	}
	sort.Slice(leases, func(i, j int) bool { return leases[i].SeqNumber < leases[j].SeqNumber })
	raw, err := json.Marshal(storedReceiveAttempt{
		Version: receiveAttemptFormatVersion,
		Mode:    PeekLock,
		Leases:  leases,
	})
	if err != nil || len(raw) > maxFastAttemptBlobBytes {
		return "", false
	}
	return string(raw), true
}

func finalizeReplayBatch(stored storedReceiveAttempt, actual map[int64]*Message, returnNow int64) ([]*Message, bool) {
	if len(actual) != len(stored.Leases) {
		return nil, false
	}
	out := make([]*Message, len(stored.Leases))
	for i, lease := range stored.Leases {
		msg, exists := actual[lease.SeqNumber]
		if !exists || msg.LockToken != lease.LockToken || msg.LockedUntilMs <= returnNow {
			return nil, false
		}
		// Preserve the deadline observed in the original response while it is still
		// strictly in the future at return time. If the holder already renewed past
		// the original deadline, expose the live renewed deadline so the broker never
		// delivers an already-expired timestamp for an owned lease.
		if lease.LockedUntilMs > returnNow {
			msg.LockedUntilMs = lease.LockedUntilMs
		}
		out[i] = msg
	}
	return out, true
}

// tryFastReplayAttemptRemoteRead verifies and replays an existing live PeekLock
// receive_attempts record on the remote read pool without contending on the
// single-writer admission lock. It re-checks actual lease expiry at return time
// so an attempt crossing its deadline during the remote RTT is never returned.
func (e *Engine) tryFastReplayAttemptRemoteRead(ctx context.Context, q queueRow, attemptID, attemptBlob string) ([]*Message, attemptRemoteOutcome, error) {
	if !e.db.isRemoteHTTP() || !utf8.ValidString(q.name) || !utf8.ValidString(attemptID) || !utf8.ValidString(attemptBlob) {
		return nil, attemptRemoteNotHandled, nil
	}
	stored, expectedBySeq, ok := parseFastAttemptLeases(attemptBlob)
	if !ok {
		return nil, attemptRemoteNotHandled, nil
	}
	if minStoredLeaseDeadline(stored.Leases) <= e.now() {
		return nil, attemptRemoteNotHandled, nil
	}
	leaseCount := len(stored.Leases)
	inPlaceholders := make([]string, leaseCount)
	for i := range stored.Leases {
		inPlaceholders[i] = "?"
	}
	replaySQL := `SELECT ` + remoteClaimResultColumns + `, lock_token FROM messages
		WHERE queue=? AND state='locked' AND locked_until>?
		  AND EXISTS (SELECT 1 FROM queues q
		               WHERE q.name=? AND q.lifecycle_state='active'
		                 AND (q.expires_at=0 OR q.expires_at>?))
		  AND EXISTS (SELECT 1 FROM receive_attempts ra
		               WHERE ra.queue=? AND ra.attempt_id=? AND ra.response=? AND ra.expires_at>?)
		  AND id IN (` + strings.Join(inPlaceholders, ",") + `)`
	var readNow int64
	sr, handled, err := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
		readNow = e.now()
		args := make([]any, 0, 8+leaseCount)
		args = append(args,
			q.name, readNow,
			q.name, readNow,
			q.name, attemptID, attemptBlob, readNow,
		)
		for _, lease := range stored.Leases {
			args = append(args, lease.SeqNumber)
		}
		return libsqlcompat.PipelineStmt{
			SQL:      replaySQL,
			Args:     args,
			WantRows: true,
		}
	})
	if !handled {
		return nil, attemptRemoteNotHandled, nil
	}
	if err != nil {
		return nil, attemptRemoteDone, err
	}
	if len(sr.Rows) != leaseCount {
		return nil, attemptRemoteNotHandled, nil
	}
	actual := make(map[int64]*Message, len(sr.Rows))
	for _, row := range sr.Rows {
		msg, derr := decodeReplayPipelineRow(row)
		if derr != nil {
			return nil, attemptRemoteDone, derr
		}
		lease, exists := expectedBySeq[msg.SeqNumber]
		if !exists || msg.LockToken != lease.LockToken {
			return nil, attemptRemoteNotHandled, nil
		}
		actual[msg.SeqNumber] = msg
	}
	returnNow := e.now()
	if out, stillLive := finalizeReplayBatch(stored, actual, returnNow); stillLive {
		return out, attemptRemoteDone, nil
	}
	// Every row was still validly owned at readNow, but at least one lease crossed
	// its deadline before the read RTT returned. Signal expiry so the caller runs
	// the bounded stale-attempt reclaim immediately instead of delivering dead locks.
	return nil, attemptRemoteReplayExpired, nil
}

// tryFastReceiveAttemptRemote atomically handles an existing PeekLock
// receive_attempts record in 1 remote write RTT:
//   - If every saved lease is still validly owned at tx `now` AND still live at
//     return time, replays the exact original batch without claiming new work.
//   - If any saved lease expired, was settled, or lost ownership, CAS-deletes
//     the stale attempt row and claims up to wantK (<= 16) fresh messages under
//     the same AttemptID in the same SQLite transaction.
func (e *Engine) tryFastReceiveAttemptRemote(ctx context.Context, q queueRow, max, activeCount int, attemptID, attemptBlob string) ([]*Message, attemptRemoteOutcome, string, error) {
	if !e.db.isRemoteHTTP() || !utf8.ValidString(q.name) || !utf8.ValidString(attemptID) || !utf8.ValidString(attemptBlob) {
		return nil, attemptRemoteNotHandled, "", nil
	}
	stored, expectedBySeq, ok := parseFastAttemptLeases(attemptBlob)
	if !ok {
		return nil, attemptRemoteNotHandled, "", nil
	}
	wantK := 1
	if activeCount > 0 {
		var canFast bool
		wantK, canFast = e.fastReceiveClaimCount(q, max, activeCount)
		if !canFast {
			return nil, attemptRemoteNotHandled, "", nil
		}
	}

	epoch := e.observationEpoch()
	var (
		tokens  []string
		usedNow int64
	)
	sr, handled, err := e.db.pipelineWriteWithPermit(ctx, nil, func() (libsqlcompat.PipelineStmt, bool) {
		usedNow = e.now()
		stmt, t, valid := buildAttemptPipelineStmt(q, wantK, attemptID, attemptBlob, stored.Leases, usedNow)
		if !valid {
			e.invalidateLifecycle(q.name)
			return libsqlcompat.PipelineStmt{}, false
		}
		tokens = t
		return stmt, true
	})
	if !handled {
		return nil, attemptRemoteNotHandled, "", nil
	}
	if err != nil {
		return nil, attemptRemoteDone, "", err
	}

	wantSteps := wantK + 5
	if len(sr.BatchRows) != wantSteps {
		return nil, attemptRemoteDone, "", unknownRemoteWrite(fmt.Errorf("mqlite: pipelined attempt batch returned %d steps, want %d", len(sr.BatchRows), wantSteps))
	}

	claimed := make([]*Message, 0, wantK)
	for i := 0; i < wantK; i++ {
		stepRows := sr.BatchRows[3+i]
		if len(stepRows) == 0 {
			break
		}
		if len(stepRows) != 1 {
			return nil, attemptRemoteDone, "", unknownRemoteWrite(fmt.Errorf("mqlite: pipelined attempt claim step %d returned %d rows", i, len(stepRows)))
		}
		m, derr := decodeClaimedPipelineRow(stepRows[0], tokens[i])
		if derr != nil {
			return nil, attemptRemoteDone, "", derr
		}
		claimed = append(claimed, m)
	}

	replayRows := sr.BatchRows[2]
	if len(replayRows) == len(stored.Leases) {
		if len(claimed) > 0 {
			return nil, attemptRemoteDone, "", unknownRemoteWrite(fmt.Errorf("mqlite: pipelined attempt both replayed and claimed rows"))
		}
		actual := make(map[int64]*Message, len(replayRows))
		allMatch := true
		for _, row := range replayRows {
			msg, derr := decodeReplayPipelineRow(row)
			if derr != nil {
				return nil, attemptRemoteDone, "", derr
			}
			lease, exists := expectedBySeq[msg.SeqNumber]
			if !exists || msg.LockToken != lease.LockToken || msg.LockedUntilMs <= usedNow {
				allMatch = false
				break
			}
			actual[msg.SeqNumber] = msg
		}
		if allMatch && len(actual) == len(stored.Leases) {
			if out, stillLive := finalizeReplayBatch(stored, actual, e.now()); stillLive {
				return out, attemptRemoteDone, attemptBlob, nil
			}
			return nil, attemptRemoteReplayExpired, "", nil
		}
	}

	if len(claimed) == 0 {
		return nil, attemptRemoteNotHandled, "", nil
	}
	e.recordMessage(q.name, "delivered", int64(len(claimed)), epoch)
	var redelivered int64
	for _, m := range claimed {
		if m.DeliveryCount > 1 {
			redelivered++
		}
	}
	if redelivered > 0 {
		e.recordMessage(q.name, "redelivered", redelivered, epoch)
	}
	if hasExpiredPeekLockLease(claimed, e.now()) {
		return nil, attemptRemoteDone, "", fmt.Errorf("%w: delivery lease expired before response return", ErrUnavailable)
	}
	replayBlob, _ := encodeCompactPeekLockAttempt(claimed)
	return claimed, attemptRemoteDone, replayBlob, nil
}

// loadQueueRemote loads one queue metadata row on remote HTTP/Hrana via an
// inline-closed pipeline read so cold lookups never emit a detached close POST.
func (e *Engine) loadQueueRemote(ctx context.Context, name string) (queueRow, bool, error) {
	if !e.db.isRemoteHTTP() || !utf8.ValidString(name) {
		return queueRow{}, false, nil
	}
	sr, supported, err := e.db.remotePipelineRead(ctx, func() libsqlcompat.PipelineStmt {
		return libsqlcompat.PipelineStmt{
			SQL:      `SELECT ` + queueSelectColumns + ` FROM queues WHERE name=?`,
			Args:     []any{name},
			WantRows: true,
		}
	})
	if !supported {
		return queueRow{}, false, nil
	}
	if err != nil {
		return queueRow{}, true, err
	}
	if len(sr.Rows) == 0 {
		return queueRow{}, true, ErrQueueNotFound
	}
	if len(sr.Rows) != 1 || len(sr.Rows[0]) != 13 {
		return queueRow{}, false, nil
	}
	row := sr.Rows[0]
	qName, ok0 := pipelineRowQueueName(row[0])
	kind, ok1 := pipelineRowQueueName(row[1])
	lockDur, ok2 := row[2].(int64)
	maxDeliv, ok3 := row[3].(int64)
	defaultTTL, ok4 := row[4].(int64)
	dle, ok5 := row[5].(int64)
	dedupWin, ok6 := row[6].(int64)
	ordering, ok7 := pipelineRowQueueName(row[7])
	dlqAge, ok8 := row[8].(int64)
	dlqCnt, ok9 := row[9].(int64)
	dlqBytes, ok10 := row[10].(int64)
	lifecycle, ok11 := pipelineRowQueueName(row[11])
	expiresAt, ok12 := row[12].(int64)
	if !ok0 || !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 || !ok7 || !ok8 || !ok9 || !ok10 || !ok11 || !ok12 {
		return queueRow{}, false, nil
	}
	return queueRow{
		name:             qName,
		kind:             kind,
		lockDurationMs:   lockDur,
		maxDeliveryCount: int(maxDeliv),
		defaultTTLMs:     defaultTTL,
		deadLetterOnExp:  dle != 0,
		dedupWindowMs:    dedupWin,
		ordering:         OrderingMode(ordering),
		dlqMaxAgeMs:      dlqAge,
		dlqMaxCount:      dlqCnt,
		dlqMaxBytes:      dlqBytes,
		lifecycleState:   lifecycle,
		expiresAtMs:      expiresAt,
	}, true, nil
}
