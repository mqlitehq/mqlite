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
	"time"
	"unicode/utf8"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

const (
	maxFastBatchClaim           = 16
	remoteReceiveProbeLimit     = maxFastBatchClaim
	maxFastAttemptLeases        = 32
	maxFastAttemptBlobBytes     = 65536
	remoteHranaSafeRawBytes     = 8 << 20
	maxRemoteDeferredProbeBatch = 128

	maxPendingReceiveGroups          = 2
	maxReceivePipelineItems          = 32
	maxReceivePipelineStmts          = 64
	maxReceivePipelineBytes          = 512 << 10
	maxReceivePipelineRespBytes      = 4 << 20
	maxReceivePipelineMemberRawBytes = (1 << 20) + (64 << 10)
)

type receiveCoalesceOutcome uint8

const (
	receiveCoalesceSkipped      receiveCoalesceOutcome = iota // did not join a group; run direct 1-RTT path
	receiveCoalesceDone                                       // claimed >= 1 messages or definite/unknown error
	receiveCoalesceFallbackToTx                               // 0 claimed rows or expired/stale queue; fall back to inTx
)

type receiveFastPlan struct {
	queue       queueRow
	count       int
	attemptID   string
	estRawBytes int64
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
	respBytes int64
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

func (e *Engine) worstCaseResponseMsgBytes() int64 {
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
	return b64Body + 64<<10
}

func (e *Engine) maxFastBatchByBudget() int {
	perMsg := e.worstCaseResponseMsgBytes()
	if perMsg <= 0 || maxResponseBytes < perMsg {
		return 0
	}
	n := int(maxResponseBytes / perMsg)
	if n > maxFastBatchClaim {
		n = maxFastBatchClaim
	}
	return n
}

func receiveMergeSize(plan *receiveFastPlan, defaultMemberRaw int64) (reqBytes int, stmts int, respBytes int64, validPlan bool, mergeable bool) {
	if plan == nil || plan.count <= 0 || plan.count > maxFastBatchClaim {
		return 0, 0, 0, false, false
	}
	if !utf8.ValidString(plan.queue.name) || !utf8.ValidString(plan.attemptID) {
		return 0, 0, 0, false, false
	}
	stmts = plan.count
	if plan.attemptID != "" {
		stmts++
	}
	reqBytes = 512 + stmts*(512+6*len(plan.queue.name)) + 6*len(plan.attemptID)
	respBytes = plan.estRawBytes
	if respBytes <= 0 {
		respBytes = defaultMemberRaw
	}
	if reqBytes > maxReceivePipelineBytes || respBytes > maxReceivePipelineMemberRawBytes || respBytes > maxReceivePipelineRespBytes {
		return reqBytes, stmts, respBytes, true, false
	}
	return reqBytes, stmts, respBytes, true, true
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

	attemptBlob := ""
	if plan.attemptID != "" {
		attemptBlob, _ = encodeCompactPeekLockAttempt(msgs)
	}
	live, ferr := e.finalizeCommittedFreshPeekLock(plan.queue.name, plan.attemptID, attemptBlob, StateActive, msgs, true, epoch)
	if ferr != nil {
		return nil, true, ferr
	}
	return live, true, nil
}

func (e *Engine) coalesceFastReceive(ctx context.Context, plan *receiveFastPlan) ([]*Message, receiveCoalesceOutcome, *preAcquiredRemoteWrite, error) {
	d := e.db
	if !d.isRemoteHTTP() {
		return nil, receiveCoalesceSkipped, nil, nil
	}
	size, stmtCount, respBytes, validPlan, mergeable := receiveMergeSize(plan, e.maxMsgBytes+(64<<10))
	if !validPlan {
		return nil, receiveCoalesceFallbackToTx, nil, nil
	}
	if !mergeable {
		return nil, receiveCoalesceSkipped, nil, nil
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
			candidate.bytes+size <= maxReceivePipelineBytes &&
			candidate.respBytes+respBytes <= maxReceivePipelineRespBytes {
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
	g.respBytes += respBytes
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
			if d.retryableWrite(sr.Err) || libsqlcompat.IsResponseTooLargeRejection(sr.Err) {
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

func (e *Engine) tryFastReceiveRemote(ctx context.Context, q queueRow, count int, estRawBytes int64, attemptID string) ([]*Message, bool, error) {
	plan := &receiveFastPlan{queue: q, count: count, attemptID: attemptID, estRawBytes: estRawBytes}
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
	curK := count
	for {
		curPlan := &receiveFastPlan{queue: q, count: curK, attemptID: attemptID, estRawBytes: estRawBytes}
		var tokens []string
		p := permit
		permit = nil
		sr, handled, err := e.db.pipelineWriteWithPermit(ctx, p, func() (libsqlcompat.PipelineStmt, bool) {
			stmt, t, ok := curPlan.buildPipelineStmt(e.now())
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
			if curK > 1 && libsqlcompat.IsResponseTooLargeRejection(err) {
				curK /= 2
				if curK < 1 {
					curK = 1
				}
				continue
			}
			return nil, true, err
		}
		return e.applyFastReceiveResult(curPlan, tokens, sr, epoch)
	}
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
		if libsqlcompat.IsResponseTooLargeRejection(err) {
			return nil, attemptRemoteNotHandled, nil
		}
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
func (e *Engine) tryFastReceiveAttemptRemote(ctx context.Context, q queueRow, max int, probe remoteActiveProbe, attemptID, attemptBlob string) ([]*Message, attemptRemoteOutcome, string, error) {
	if !e.db.isRemoteHTTP() || !utf8.ValidString(q.name) || !utf8.ValidString(attemptID) || !utf8.ValidString(attemptBlob) {
		return nil, attemptRemoteNotHandled, "", nil
	}
	stored, expectedBySeq, ok := parseFastAttemptLeases(attemptBlob)
	if !ok {
		return nil, attemptRemoteNotHandled, "", nil
	}
	wantK := 1
	if probe.activeCount > 0 {
		var canFast bool
		wantK, _, canFast = e.fastReceiveClaimCount(q, max, probe)
		if !canFast {
			return nil, attemptRemoteNotHandled, "", nil
		}
	}

	epoch := e.observationEpoch()
	curK := wantK
	var (
		tokens  []string
		usedNow int64
		sr      libsqlcompat.PipelineStepResult
	)
	for {
		var (
			handled bool
			err     error
		)
		sr, handled, err = e.db.pipelineWriteWithPermit(ctx, nil, func() (libsqlcompat.PipelineStmt, bool) {
			usedNow = e.now()
			stmt, t, valid := buildAttemptPipelineStmt(q, curK, attemptID, attemptBlob, stored.Leases, usedNow)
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
			if libsqlcompat.IsResponseTooLargeRejection(err) {
				if curK > 1 {
					curK /= 2
					if curK < 1 {
						curK = 1
					}
					continue
				}
				return nil, attemptRemoteNotHandled, "", nil
			}
			return nil, attemptRemoteDone, "", err
		}
		wantK = curK
		break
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
	claimedBlob, _ := encodeCompactPeekLockAttempt(claimed)
	live, ferr := e.finalizeCommittedFreshPeekLock(q.name, attemptID, claimedBlob, StateActive, claimed, true, epoch)
	if ferr != nil {
		return nil, attemptRemoteDone, "", ferr
	}
	replayBlob, _ := encodeCompactPeekLockAttempt(live)
	return live, attemptRemoteDone, replayBlob, nil
}

func splitLiveAndExpiredPeekLock(msgs []*Message, now int64) (live, expired []*Message) {
	if !hasExpiredPeekLockLease(msgs, now) {
		return msgs, nil
	}
	for _, m := range msgs {
		if m != nil && m.LockedUntilMs > now {
			live = append(live, m)
		} else if m != nil {
			expired = append(expired, m)
		}
	}
	return live, expired
}

// committedLeaseExpiredErr classifies a committed Peek-Lock claim whose leases
// all expired before leaving the engine. Unlike ErrUnavailable (which promises
// no write committed), a claim mutation has already committed on storage; on a
// remote store this maps to ErrOutcomeUnknown (503 outcome_unknown) and on a
// local store to an internal error (500 internal) so local stores uphold the
// remote-only ErrOutcomeUnknown contract while never falsely claiming no-commit.
func (e *Engine) committedLeaseExpiredErr() error {
	if e.db.remote {
		return fmt.Errorf("%w: committed delivery lease expired before response return", ErrOutcomeUnknown)
	}
	return errors.New("mqlite: committed delivery lease expired before response return")
}

func (e *Engine) detachedCleanupContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	stop := make(chan struct{})
	go func() {
		select {
		case <-e.closed:
			cancel()
		case <-stop:
		}
	}()
	return ctx, func() {
		close(stop)
		cancel()
	}
}

// RevertUnreturnedExpiredClaims attempts an atomic CAS revert for freshly minted
// Peek-Lock claims that expired before leaving the HTTP server response writer.
// Only callers that know the tokens were freshly created by the current request
// (never replayed from a prior AttemptID response) may invoke this helper.
func (e *Engine) RevertUnreturnedExpiredClaims(queue string, originState State, expired []*Message) int {
	reverted, _ := e.revertUnreturnedExpiredClaims(queue, "", "", originState, expired, false, nil)
	return reverted
}

// revertUnreturnedExpiredClaims performs a best-effort atomic CAS revert for
// freshly minted lock tokens that NEVER left the engine before expiring.
// Matching WHERE state='locked' AND lock_token=? proves neither a sweeper nor
// another consumer has acted on the row, so restoring originState and
// decrementing delivery_count leaves zero wasted delivery count or premature DLQ.
// Callers still never return ErrUnavailable because a DB commit did occur and
// a concurrent sweep may already have transitioned the row before this CAS ran.
func (e *Engine) revertUnreturnedExpiredClaims(queue, attemptID, attemptBlob string, originState State, expired []*Message, deleteAttempt bool, liveRemaining []*Message) (int, bool) {
	if len(expired) == 0 || (originState != StateActive && originState != StateDeferred) {
		return 0, false
	}
	rctx, cancel := e.detachedCleanupContext(2 * time.Second)
	defer cancel()
	rctx = e.renewWriteContext(rctx)

	var (
		newAttemptBlob string
		updateAttempt  bool
	)
	if !deleteAttempt && attemptID != "" && attemptBlob != "" && len(liveRemaining) > 0 {
		newAttemptBlob, updateAttempt = encodeCompactPeekLockAttempt(liveRemaining)
	}

	reverted := 0
	if e.db.isRemoteHTTP() && utf8.ValidString(queue) && utf8.ValidString(attemptID) && utf8.ValidString(attemptBlob) {
		extra := 2 // BEGIN + COMMIT
		if attemptID != "" && attemptBlob != "" && (deleteAttempt || updateAttempt) {
			extra++
		}
		steps := make([]libsqlcompat.PipelineStmt, 0, len(expired)+extra)
		steps = append(steps, libsqlcompat.PipelineStmt{SQL: "BEGIN", WantRows: false})
		for _, m := range expired {
			if m == nil || m.SeqNumber <= 0 || m.LockToken == "" {
				continue
			}
			steps = append(steps, libsqlcompat.PipelineStmt{
				SQL: `UPDATE messages
				         SET state=?, locked_until=0, lock_token=NULL, delivery_count=delivery_count-1
				       WHERE id=? AND queue=? AND state='locked' AND lock_token=? AND delivery_count>0
				       RETURNING id`,
				Args:     []any{string(originState), m.SeqNumber, queue, m.LockToken},
				WantRows: true,
			})
		}
		if attemptID != "" && attemptBlob != "" {
			if deleteAttempt {
				steps = append(steps, libsqlcompat.PipelineStmt{
					SQL:      `DELETE FROM receive_attempts WHERE queue=? AND attempt_id=? AND response=?`,
					Args:     []any{queue, attemptID, attemptBlob},
					WantRows: false,
				})
			} else if updateAttempt {
				steps = append(steps, libsqlcompat.PipelineStmt{
					SQL:      `UPDATE receive_attempts SET response=? WHERE queue=? AND attempt_id=? AND response=?`,
					Args:     []any{newAttemptBlob, queue, attemptID, attemptBlob},
					WantRows: false,
				})
			}
		}
		steps = append(steps, libsqlcompat.PipelineStmt{SQL: "COMMIT", WantRows: false})
		sr, handled, err := e.db.pipelineWriteWithPermit(rctx, nil, func() (libsqlcompat.PipelineStmt, bool) {
			return libsqlcompat.PipelineStmt{Batch: steps}, true
		})
		if handled && err == nil && len(sr.BatchRows) == len(steps) {
			for i := 1; i < len(steps)-1; i++ {
				if steps[i].WantRows && len(sr.BatchRows[i]) == 1 {
					reverted++
				}
			}
			if originState == StateActive && reverted > 0 {
				e.note.notify(queue)
			}
			return reverted, true
		}
		if handled {
			return 0, false
		}
	}

	txErr := e.inTx(rctx, func(ctx context.Context, tx *txn) error {
		reverted = 0
		for _, m := range expired {
			if m == nil || m.SeqNumber <= 0 || m.LockToken == "" {
				continue
			}
			res, err := tx.ExecContext(ctx, `
				UPDATE messages
				   SET state=?, locked_until=0, lock_token=NULL, delivery_count=delivery_count-1
				 WHERE id=? AND queue=? AND state='locked' AND lock_token=? AND delivery_count>0`,
				string(originState), m.SeqNumber, queue, m.LockToken)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				reverted++
			}
		}
		if attemptID != "" && attemptBlob != "" {
			if deleteAttempt {
				if _, err := tx.ExecContext(ctx,
					`DELETE FROM receive_attempts WHERE queue=? AND attempt_id=? AND response=?`,
					queue, attemptID, attemptBlob); err != nil {
					return err
				}
			} else if updateAttempt {
				if _, err := tx.ExecContext(ctx,
					`UPDATE receive_attempts SET response=? WHERE queue=? AND attempt_id=? AND response=?`,
					newAttemptBlob, queue, attemptID, attemptBlob); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if originState == StateActive && reverted > 0 {
		e.note.notify(queue)
	}
	return reverted, txErr == nil
}

// finalizeCommittedFreshPeekLock ensures a freshly committed Peek-Lock claim
// never returns already-expired leases (including leases that cross their
// deadline while an earlier expired subset is being CAS-reverted), never
// discards still-live committed members when only a subset expired, never
// returns ErrUnavailable after a commit, and attempts atomic CAS revert on
// unreturned expired tokens.
func (e *Engine) finalizeCommittedFreshPeekLock(queue, attemptID, attemptBlob string, originState State, msgs []*Message, recordStats bool, epoch uint64) ([]*Message, error) {
	live := msgs
	totalReverted := 0
	currentBlob := attemptBlob
	if attemptID != "" && currentBlob == "" {
		currentBlob, _ = encodeCompactPeekLockAttempt(msgs)
	}

	verifiedClean := false
	for pass := 0; pass < 6 && len(live) > 0; pass++ {
		var expired []*Message
		live, expired = splitLiveAndExpiredPeekLock(live, e.now())
		if len(expired) == 0 {
			verifiedClean = true
			break
		}
		deleteAttempt := len(live) == 0
		nextBlob := ""
		if !deleteAttempt && attemptID != "" && currentBlob != "" {
			nextBlob, _ = encodeCompactPeekLockAttempt(live)
		}
		reverted, committed := e.revertUnreturnedExpiredClaims(queue, attemptID, currentBlob, originState, expired, deleteAttempt, live)
		totalReverted += reverted
		if deleteAttempt {
			currentBlob = ""
			verifiedClean = true
			break
		}
		if nextBlob != "" && committed {
			currentBlob = nextBlob
		}
	}
	if !verifiedClean && len(live) > 0 {
		// Re-check once after the bounded cleanup passes; if anything still
		// expired, revert all remaining leases rather than returning a stale one.
		var lateExpired []*Message
		live, lateExpired = splitLiveAndExpiredPeekLock(live, e.now())
		if len(lateExpired) > 0 {
			allRemaining := append(lateExpired, live...)
			reverted, _ := e.revertUnreturnedExpiredClaims(queue, attemptID, currentBlob, originState, allRemaining, true, nil)
			totalReverted += reverted
			live = nil
		}
	}

	if recordStats {
		effectiveDelivered := int64(len(msgs) - totalReverted)
		if effectiveDelivered > 0 {
			e.recordMessage(queue, "delivered", effectiveDelivered, epoch)
			if len(live) > 0 {
				var redelivered int64
				for _, m := range live {
					if m.DeliveryCount > 1 {
						redelivered++
					}
				}
				if redelivered > 0 {
					e.recordMessage(queue, "redelivered", redelivered, epoch)
				}
			}
		}
	}
	if len(live) > 0 {
		return live, nil
	}
	return nil, e.committedLeaseExpiredErr()
}

type deferredSizeEst struct {
	rawBytes  int64
	respBytes int64
}

// remoteProbeDeferredSizes reads exact immutable message payload/property/
// metadata byte lengths for a bounded slice of sequence numbers on the remote
// read pool so tryFastReceiveDeferredRemote can size Hrana write chunks below
// both remoteHranaSafeRawBytes and maxResponseBytes without over-claiming.
func (e *Engine) remoteProbeDeferredSizes(ctx context.Context, queue string, seqs []int64) (map[int64]deferredSizeEst, bool, error) {
	if len(seqs) == 0 {
		return nil, true, nil
	}
	inPlaceholders := strings.TrimSuffix(strings.Repeat("?,", len(seqs)), ",")
	query := `SELECT id,
	                 LENGTH(body) + COALESCE(LENGTH(CAST(properties AS BLOB)), 0)
	                   + COALESCE(LENGTH(CAST(group_id AS BLOB)), 0)
	                   + COALESCE(LENGTH(CAST(message_id AS BLOB)), 0)
	                   + COALESCE(LENGTH(CAST(correlation_id AS BLOB)), 0)
	                   + COALESCE(LENGTH(CAST(reply_to AS BLOB)), 0)
	                   + COALESCE(LENGTH(CAST(subject AS BLOB)), 0)
	                   + COALESCE(LENGTH(CAST(content_type AS BLOB)), 0) + 1024,
	                 ((LENGTH(body) + 2) / 3) * 4 + COALESCE(LENGTH(CAST(properties AS BLOB)), 0)
	                   + 6 * (COALESCE(LENGTH(CAST(group_id AS BLOB)), 0)
	                        + COALESCE(LENGTH(CAST(message_id AS BLOB)), 0)
	                        + COALESCE(LENGTH(CAST(correlation_id AS BLOB)), 0)
	                        + COALESCE(LENGTH(CAST(reply_to AS BLOB)), 0)
	                        + COALESCE(LENGTH(CAST(subject AS BLOB)), 0)
	                        + COALESCE(LENGTH(CAST(content_type AS BLOB)), 0)) + 1024
	            FROM messages
	           WHERE queue=? AND id IN (` + inPlaceholders + `)`
	args := make([]any, 0, 1+len(seqs))
	args = append(args, queue)
	for _, seq := range seqs {
		args = append(args, seq)
	}
	sr, handled, err := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
		return libsqlcompat.PipelineStmt{
			SQL:      query,
			Args:     args,
			WantRows: true,
		}
	})
	if !handled {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	sizes := make(map[int64]deferredSizeEst, len(sr.Rows))
	for _, row := range sr.Rows {
		if len(row) != 3 {
			return nil, false, nil
		}
		id, ok0 := row[0].(int64)
		rawSz, ok1 := row[1].(int64)
		respSz, ok2 := row[2].(int64)
		if !ok0 || !ok1 || !ok2 {
			return nil, false, nil
		}
		sizes[id] = deferredSizeEst{rawBytes: rawSz, respBytes: respSz}
	}
	return sizes, true, nil
}

// tryFastReceiveDeferredRemote locks deferred messages by seq in bounded 1-RTT
// Hrana pipeline transactions sized against both remoteHranaSafeRawBytes and
// maxResponseBytes, adapting chunk sizes on provider RESPONSE_TOO_LARGE
// rejections and preserving committed prefixes on provably uncommitted later
// chunk failures.
func (e *Engine) tryFastReceiveDeferredRemote(ctx context.Context, q queueRow, seqs []int64) ([]*Message, bool, error) {
	if !e.db.isRemoteHTTP() || !utf8.ValidString(q.name) {
		return nil, false, nil
	}
	seen := make(map[int64]struct{}, len(seqs))
	unique := make([]int64, 0, len(seqs))
	for _, seq := range seqs {
		if seq <= 0 {
			continue
		}
		if _, dup := seen[seq]; dup {
			continue
		}
		seen[seq] = struct{}{}
		unique = append(unique, seq)
	}
	if len(unique) == 0 {
		if err := queueLiveAt(q, e.now()); err != nil {
			e.invalidateLifecycle(q.name)
			return nil, true, err
		}
		return nil, true, nil
	}

	epoch := e.observationEpoch()
	var (
		out             []*Message
		bytes           int64
		probedSizes     map[int64]deferredSizeEst
		probedEnd       int
		probeEnabled    = len(unique) > 1
		effectiveMaxRaw = int64(remoteHranaSafeRawBytes)
	)
	worstRaw := e.maxMsgBytes + 64<<10
	if worstRaw <= 0 {
		worstRaw = 64 << 10
	}
	worstResp := e.worstCaseResponseMsgBytes()
	if worstResp <= 0 {
		worstResp = maxResponseBytes
	}

	for pos := 0; pos < len(unique); {
		chunkCtx := ctx
		var minUntil int64
		if len(out) > 0 {
			// Stop before starting a subsequent chunk if response budget is met
			// or earlier committed leases have less than half their lease left;
			// ReceiveDeferred callers retry unreturned sequence numbers.
			if bytes >= maxResponseBytes {
				break
			}
			minUntil = out[0].LockedUntilMs
			for _, m := range out[1:] {
				if m.LockedUntilMs < minUntil {
					minUntil = m.LockedUntilMs
				}
			}
			stopRetryAt := minUntil - q.lockDurationMs/2
			if e.now() >= stopRetryAt {
				break
			}
			// Bound internal SQLITE_BUSY retries on subsequent chunks so retry
			// backoff/latency cannot exhaust earlier committed leases into DLQ.
			chunkCtx = withRemoteRetryBudget(ctx, e.now, stopRetryAt)
		}
		if probeEnabled && pos >= probedEnd {
			probeEnd := pos + maxRemoteDeferredProbeBatch
			if probeEnd > len(unique) {
				probeEnd = len(unique)
			}
			sizes, ok, perr := e.remoteProbeDeferredSizes(chunkCtx, q.name, unique[pos:probeEnd])
			if perr != nil {
				if errors.Is(perr, ErrClosed) || errors.Is(perr, context.Canceled) || errors.Is(perr, context.DeadlineExceeded) {
					if len(out) > 0 {
						live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
						return live, true, perr
					}
					return nil, true, perr
				}
				// If a subsequent probe exhausted the remaining lease budget or
				// transient contention while holding committed leases, return the
				// already-committed live prefix cleanly rather than issuing
				// additional unprobed writes.
				if len(out) > 0 && errors.Is(perr, ErrUnavailable) {
					break
				}
				// Non-fatal probe error: fall back to conservative per-item estimates.
				probedSizes = nil
				probeEnabled = false
			} else if !ok {
				probedSizes = nil
				probeEnabled = false
			} else {
				probedSizes = sizes
				probedEnd = probeEnd
			}
			// Re-check earliest committed lease after probe RTT before issuing a write.
			if len(out) > 0 && minUntil-e.now() <= q.lockDurationMs/2 {
				break
			}
		}

		remainingResp := maxResponseBytes - bytes
		var (
			chunkRaw  int64
			chunkResp int64
			chunkLen  int
		)
		// Never cross past probedEnd into unprobed indices (otherwise large
		// payloads beyond the 128-seq probe window would be underestimated).
		limit := len(unique)
		if probeEnabled && probedSizes != nil && probedEnd > pos && probedEnd < limit {
			limit = probedEnd
		}
		for i := pos; i < limit && chunkLen < maxFastBatchClaim; i++ {
			itemRaw, itemResp := worstRaw, worstResp
			if probedSizes != nil {
				if est, found := probedSizes[unique[i]]; found {
					itemRaw, itemResp = est.rawBytes, est.respBytes
				} else {
					itemRaw, itemResp = 1024, 1024
				}
			}
			if chunkLen > 0 && chunkRaw+itemRaw > effectiveMaxRaw {
				break
			}
			chunkLen++
			chunkRaw += itemRaw
			chunkResp += itemResp
			if chunkResp >= remainingResp {
				break
			}
		}
		if chunkLen == 0 {
			chunkLen = 1
		}
		end := pos + chunkLen
		chunk := unique[pos:end]
		restarted := false
		stopClean := false
		driftRetries := 0
		for {
			var (
				tokens  []string
				usedNow int64
			)
			sr, handled, err := e.db.pipelineWriteWithPermit(chunkCtx, nil, func() (libsqlcompat.PipelineStmt, bool) {
				usedNow = e.now()
				if err := queueLiveAt(q, usedNow); err != nil {
					e.invalidateLifecycle(q.name)
					return libsqlcompat.PipelineStmt{}, false
				}
				lockUntil := queueLockUntil(q, usedNow)
				tokens = make([]string, len(chunk))
				steps := make([]libsqlcompat.PipelineStmt, 0, len(chunk)+3)
				steps = append(steps, libsqlcompat.PipelineStmt{SQL: "BEGIN", WantRows: false})
				steps = append(steps, libsqlcompat.PipelineStmt{
					SQL:      `SELECT ` + queueSelectColumns + ` FROM queues WHERE name=?`,
					Args:     []any{q.name},
					WantRows: true,
				})
				updateSQL := `UPDATE messages
				   SET state='locked', locked_until=?, lock_token=?, delivery_count=delivery_count+1
				 WHERE id=? AND queue=? AND state='deferred'
				   AND (expires_at=0 OR expires_at>?)
				   AND EXISTS (
				     SELECT 1 FROM queues
				      WHERE name=? AND lifecycle_state='active'
				        AND lock_duration_ms=? AND expires_at=?
				        AND (expires_at=0 OR expires_at>?)
				   )
				 RETURNING ` + messageClaimResultColumns(true)
				for i, seq := range chunk {
					tok := randToken()
					tokens[i] = tok
					steps = append(steps, libsqlcompat.PipelineStmt{
						SQL: updateSQL,
						Args: []any{
							lockUntil, tok, seq, q.name, usedNow,
							q.name, q.lockDurationMs, q.expiresAtMs, usedNow,
						},
						WantRows: true,
					})
				}
				steps = append(steps, libsqlcompat.PipelineStmt{SQL: "COMMIT", WantRows: false})
				return libsqlcompat.PipelineStmt{Batch: steps}, true
			})
			if !handled {
				if len(out) == 0 {
					return nil, false, nil
				}
				stopClean = true
				break
			}
			if err != nil {
				if libsqlcompat.IsResponseTooLargeRejection(err) {
					if halfRaw := chunkRaw / 2; halfRaw > 0 && halfRaw < effectiveMaxRaw {
						effectiveMaxRaw = halfRaw
					}
					if len(chunk) > 1 {
						nextLen := len(chunk) / 2
						if nextLen < 1 {
							nextLen = 1
						}
						end = pos + nextLen
						chunk = unique[pos:end]
						chunkRaw /= 2
						continue
					}
					if len(out) > 0 {
						stopClean = true
						break
					}
					return nil, true, err
				}
				// A provably uncommitted ErrUnavailable on a subsequent chunk
				// must return the already-committed prefix cleanly rather than
				// reporting "no mutation committed" or stranding locks.
				if len(out) > 0 && errors.Is(err, ErrUnavailable) {
					stopClean = true
					break
				}
				// Pre-COMMIT definite SQL failure (e.g. trigger error) on chunk 0:
				// fall back cleanly to the per-item inTx loop so committed-prefix
				// semantics remain identical across local and remote backends.
				if len(out) == 0 && !errors.Is(err, ErrOutcomeUnknown) && !errors.Is(err, ErrUnavailable) &&
					!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					return nil, false, nil
				}
				if len(out) > 0 {
					live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
					return live, true, err
				}
				return nil, true, err
			}
			wantSteps := len(chunk) + 3
			if len(sr.BatchRows) != wantSteps {
				err := unknownRemoteWrite(fmt.Errorf("mqlite: pipelined receive-deferred returned %d steps, want %d", len(sr.BatchRows), wantSteps))
				if len(out) > 0 {
					live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
					return live, true, err
				}
				return nil, true, err
			}
			qRows := sr.BatchRows[1]
			if len(qRows) == 0 {
				e.invalidateLifecycle(q.name)
				if len(out) > 0 {
					live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
					return live, true, ErrQueueNotFound
				}
				return nil, true, ErrQueueNotFound
			}
			current, ok := decodeQueuePipelineRow(qRows[0])
			if !ok {
				if len(out) == 0 {
					return nil, false, nil
				}
				stopClean = true
				break
			}
			if lerr := queueLiveAt(current, usedNow); lerr != nil {
				e.invalidateLifecycle(q.name)
				if len(out) > 0 {
					live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
					return live, true, lerr
				}
				return nil, true, lerr
			}
			if current.lockDurationMs != q.lockDurationMs || current.expiresAtMs != q.expiresAtMs {
				q = current
				e.qmu.Lock()
				e.qcache[q.name] = current
				e.qmu.Unlock()
				if driftRetries == 0 {
					driftRetries++
					restarted = true
					continue
				}
				if len(out) == 0 {
					return nil, false, nil
				}
				stopClean = true
				break
			}
			restarted = false
			for i := range chunk {
				stepRows := sr.BatchRows[2+i]
				if len(stepRows) == 0 {
					continue
				}
				if len(stepRows) != 1 {
					err := unknownRemoteWrite(fmt.Errorf("mqlite: pipelined receive-deferred step %d returned %d rows", i, len(stepRows)))
					if len(out) > 0 {
						live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
						return live, true, err
					}
					return nil, true, err
				}
				m, derr := decodeClaimedPipelineRow(stepRows[0], tokens[i])
				if derr != nil {
					if len(out) > 0 {
						live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
						return live, true, derr
					}
					return nil, true, derr
				}
				out = append(out, m)
				size, serr := responseMessageBytes(m)
				if serr != nil {
					live, _ := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
					return live, true, serr
				}
				bytes += size
			}
			break
		}
		if restarted || stopClean {
			break
		}
		pos = end
	}

	if len(out) == 0 {
		return nil, true, nil
	}
	live, ferr := e.finalizeCommittedFreshPeekLock(q.name, "", "", StateDeferred, out, true, epoch)
	return live, true, ferr
}

func decodeQueuePipelineRow(row []any) (queueRow, bool) {
	if len(row) != 13 {
		return queueRow{}, false
	}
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
		return queueRow{}, false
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
	}, true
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
	if len(sr.Rows) != 1 {
		return queueRow{}, false, nil
	}
	qr, ok := decodeQueuePipelineRow(sr.Rows[0])
	if !ok {
		return queueRow{}, false, nil
	}
	return qr, true, nil
}
