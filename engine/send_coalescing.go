package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

const (
	maxPendingSendGroups = 2
	maxSendPipelineItems = 64
	maxSendPipelineBytes = 1 << 20
)

var errSendPipelineUnsupported = errors.New("mqlite: remote pipeline execution unavailable")

type sendCoalesceOutcome uint8

const (
	sendCoalesceSkipped      sendCoalesceOutcome = iota // did not join a group; run direct 1-RTT fast path
	sendCoalesceDone                                    // committed (seq > 0), dedup conflict, or definite error / ErrOutcomeUnknown
	sendCoalesceFallbackToTx                            // fence miss or stale plan; fall back directly to inTx
)

type sendMemberResult struct {
	outcome    sendCoalesceOutcome
	seq        int64
	conflict   bool
	err        error
	invalidate bool
}

// sendGroup collects compatible remote 1-RTT fenced SendOne callers (direct,
// single/multi-subscription topic fan-out, and dedup-enabled sends) that are
// already waiting behind an active remoteWriter, and dispatches them as
// independent operations inside one Hrana HTTP /v2/pipeline POST.
//
// Invariants mirror renewalGroup:
//   - Zero delay when remoteWriter is idle (caller keeps synchronous 1-RTT path).
//   - Bounded groups (<=2), items (<=64), and payload bytes (<=1 MiB).
//   - Pre-dispatch cancellation prunes the caller before SQL is issued and
//     returns exact ctx.Err(); post-dispatch cancellation returns ErrOutcomeUnknown.
//   - Independent operations: one caller's SQL error, dedup conflict, or zero-row
//     fence miss never rolls back sibling callers in the same pipeline.
//   - Independent Close owner tracked via db.inFlight outlives canceled callers.
type sendGroup struct {
	e         *Engine
	ctx       context.Context
	cancel    context.CancelFunc
	attempt   *storageAttempt
	waiter    *remoteWriteWaiter
	members   []*sendMember
	bytes     int
	sealed    bool
	completed bool
	panicking bool
	panic     any
}

type sendMember struct {
	ctx        context.Context
	plan       *sendOneFastPlan
	epoch      uint64
	done       chan struct{}
	active     bool
	dispatched bool
	result     sendMemberResult
	attempt    *storageAttempt
}

func sendMergeSize(plan *sendOneFastPlan) (int, bool) {
	if plan == nil {
		return 0, false
	}
	// Base64 expands body blobs by ~4/3x; 2x body + 2x metadata stays conservative
	// without allocating JSON twice.
	n := 512 + 2*len(plan.body) + 2*len(plan.props.String) +
		2*(len(plan.routeName)+len(plan.targetQueue)+len(plan.msg.MessageID)+
			len(plan.msg.CorrelationID)+len(plan.msg.ReplyTo)+len(plan.msg.GroupID)+
			len(plan.msg.ContentType)+len(plan.msg.Subject)+len(plan.dedupKey)+len(plan.dedupHash)) +
		192*len(plan.roster) + 128*len(plan.matched)
	for i := range plan.roster {
		n += 2 * (len(plan.roster[i].name) + len(plan.roster[i].filterJSON))
	}
	if plan.dedup {
		// Transactional batch duplicates roster fence in insert + lookup steps.
		n += 1024 + 192*len(plan.roster)
	}
	if n > maxSendPipelineBytes {
		return 0, false
	}
	return n, true
}

func (e *Engine) coalesceFastSend(ctx context.Context, plan *sendOneFastPlan) (int64, bool, sendCoalesceOutcome, *preAcquiredRemoteWrite, error) {
	d := e.db
	if !d.isRemoteHTTP() {
		return 0, false, sendCoalesceSkipped, nil, nil
	}
	size, eligible := sendMergeSize(plan)
	if !eligible {
		return 0, false, sendCoalesceSkipped, nil, nil
	}
	// Match Close admission lock order: closeMu -> writer.mu.
	d.closeMu.Lock()
	if d.closing {
		d.closeMu.Unlock()
		return 0, false, sendCoalesceSkipped, nil, nil // direct path records ErrClosed cleanly
	}
	if err := ctx.Err(); err != nil {
		d.closeMu.Unlock()
		return 0, false, sendCoalesceSkipped, nil, err // direct path records cancellation cleanly
	}
	w := &d.writer
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		d.closeMu.Unlock()
		return 0, false, sendCoalesceSkipped, nil, nil
	}
	if !w.held && w.waiters == 0 {
		// Atomically claim the idle writer permit before unlocking w.mu so
		// simultaneous burst callers immediately observe w.held=true and join
		// a sendGroup instead of racing into separate serialized writes.
		w.held = true
		w.urgentBurst = 0
		w.renewBurst = 0
		w.normalBurst = 1
		permit := &preAcquiredRemoteWrite{
			releaseFn: w.releaseFunc(),
			inFlight:  &d.inFlight,
		}
		d.inFlight.Add(1)
		w.mu.Unlock()
		d.closeMu.Unlock()
		return 0, false, sendCoalesceSkipped, permit, nil // idle writer runs immediately with zero delay
	}
	var g *sendGroup
	if tail := w.normal.Back(); tail != nil {
		candidate := tail.Value.(*remoteWriteWaiter).send
		if candidate != nil && !candidate.sealed && candidate.ctx.Err() == nil &&
			len(candidate.members) < maxSendPipelineItems &&
			candidate.bytes+size <= maxSendPipelineBytes {
			g = candidate
		}
	}
	created := false
	if g == nil {
		if w.sendGroups >= maxPendingSendGroups || w.waiters >= w.waiterLimitLocked() {
			w.mu.Unlock()
			d.closeMu.Unlock()
			return 0, false, sendCoalesceSkipped, nil, nil // direct path handles FIFO fallback or ErrUnavailable
		}
		groupCtx, attempt := startStorage(context.Background(), "write")
		groupCtx, cancel := context.WithCancel(groupCtx)
		g = &sendGroup{e: e, ctx: groupCtx, cancel: cancel, attempt: attempt}
		g.waiter = &remoteWriteWaiter{ready: make(chan struct{}), send: g}
		w.pushWaiterLocked(&w.normal, g.waiter)
		w.sendGroups++
		d.inFlight.Add(1)
		created = true
	}
	_, attempt := startStorage(ctx, "write")
	m := &sendMember{
		ctx:     ctx,
		plan:    plan,
		epoch:   e.observationEpoch(),
		done:    make(chan struct{}),
		active:  true,
		attempt: attempt,
	}
	g.members = append(g.members, m)
	g.bytes += size
	w.mu.Unlock()
	d.closeMu.Unlock()
	if created {
		go g.run()
	}
	seq, conflict, outcome, err := g.wait(m)
	return seq, conflict, outcome, nil, err
}

func (g *sendGroup) leaveLocked(m *sendMember) bool {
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

func (g *sendGroup) wait(m *sendMember) (seq int64, conflict bool, outcome sendCoalesceOutcome, resultErr error) {
	resultErr = fmt.Errorf("%w: send caller exited before completion", ErrOutcomeUnknown)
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
			// leaveLocked ran before prepareDispatch marked dispatched: guaranteed
			// no SQL was ever issued for this caller.
			return 0, false, sendCoalesceDone, m.ctx.Err()
		}
		return 0, false, sendCoalesceDone, fmt.Errorf("%w: remote send interrupted before acknowledgement", ErrOutcomeUnknown)
	}
	if !dispatched && m.ctx.Err() != nil {
		return 0, false, sendCoalesceDone, m.ctx.Err()
	}
	if res.invalidate {
		g.e.invalidateTopology(m.plan.routeName)
	}
	if res.outcome == sendCoalesceSkipped {
		return 0, false, sendCoalesceSkipped, nil
	}
	if res.outcome == sendCoalesceFallbackToTx {
		return 0, false, sendCoalesceFallbackToTx, nil
	}
	return res.seq, res.conflict, sendCoalesceDone, res.err
}

func (g *sendGroup) run() {
	results := make(map[*sendMember]sendMemberResult)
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

func pipelineRowQueueName(v any) (string, bool) {
	switch q := v.(type) {
	case []byte:
		return string(q), true
	case string:
		return q, true
	default:
		return "", false
	}
}

func pipelineRowNullableString(v any) (string, bool, bool) {
	if v == nil {
		return "", false, true
	}
	switch s := v.(type) {
	case string:
		return s, true, true
	case []byte:
		return string(s), true, true
	default:
		return "", false, false
	}
}

func (g *sendGroup) execute(results map[*sendMember]sendMemberResult) {
	d := g.e.db
	w := &d.writer
	p := g.waiter
	g.waiter = nil
	release, err := w.await(g.ctx, p)
	if err != nil {
		g.setUnsetResults(results, sendMemberResult{outcome: sendCoalesceDone, err: err})
		return
	}
	defer release()

	conn, err := d.sql.Conn(g.ctx)
	if err != nil {
		if d.retryable(err) {
			g.setUnsetResults(results, sendMemberResult{outcome: sendCoalesceSkipped})
			return
		}
		g.setUnsetResults(results, sendMemberResult{outcome: sendCoalesceDone, err: err})
		return
	}
	defer conn.Close()

	// Snapshot clock before locking writer.mu so a slow/preempted clock cannot
	// block admission mutexes, then recheck every member's cancellation under
	// writer.mu right before flipping dispatched=true.
	now := g.e.now()
	w.mu.Lock()
	var batchMembers []*sendMember
	var stmts []libsqlcompat.PipelineStmt
	for _, m := range g.members {
		if !m.active || m.ctx.Err() != nil {
			continue
		}
		stmt, valid := m.plan.buildPipelineStmt(now)
		if !valid {
			results[m] = sendMemberResult{outcome: sendCoalesceFallbackToTx, invalidate: true}
			continue
		}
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
			results[m] = sendMemberResult{outcome: sendCoalesceSkipped}
		}
		return
	}
	if rawErr != nil {
		errOut := rawErr
		if remoteWriteMayHaveCommitted(rawErr) {
			errOut = unknownRemoteWrite(rawErr)
		}
		for _, m := range batchMembers {
			results[m] = sendMemberResult{outcome: sendCoalesceDone, err: errOut}
		}
		return
	}
	if len(stepResults) != len(batchMembers) {
		errOut := unknownRemoteWrite(fmt.Errorf("mqlite: pipeline returned %d results for %d statements", len(stepResults), len(batchMembers)))
		for _, m := range batchMembers {
			results[m] = sendMemberResult{outcome: sendCoalesceDone, err: errOut}
		}
		return
	}

	var notifyQueues []string
	notifySeen := make(map[string]struct{})
	addNotify := func(q string) {
		if _, ok := notifySeen[q]; !ok {
			notifySeen[q] = struct{}{}
			notifyQueues = append(notifyQueues, q)
		}
	}
	for i, m := range batchMembers {
		sr := stepResults[i]
		if sr.Err != nil {
			if d.retryableWrite(sr.Err) {
				// Definite non-commit on this independent operation; let the
				// direct single-op path run its jittered retry loop.
				results[m] = sendMemberResult{outcome: sendCoalesceSkipped}
			} else if remoteWriteMayHaveCommitted(sr.Err) {
				results[m] = sendMemberResult{outcome: sendCoalesceDone, err: unknownRemoteWrite(sr.Err)}
			} else {
				results[m] = sendMemberResult{outcome: sendCoalesceDone, err: sr.Err}
			}
			continue
		}
		if m.plan.dedup {
			results[m] = g.applyPipelinedDedupResult(m, sr, addNotify)
			continue
		}
		if m.plan.fanout {
			results[m] = g.applyPipelinedTopicResult(m, sr, addNotify)
			continue
		}
		if len(sr.Rows) == 0 {
			// Fenced INSERT matched 0 rows (deleted/expired/drifted).
			results[m] = sendMemberResult{outcome: sendCoalesceFallbackToTx, invalidate: true}
			continue
		}
		if len(sr.Rows) != 1 || len(sr.Rows[0]) != 1 {
			results[m] = sendMemberResult{
				outcome: sendCoalesceDone,
				err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined fast send row shape")),
			}
			continue
		}
		seq, ok := sr.Rows[0][0].(int64)
		if !ok || seq <= 0 {
			results[m] = sendMemberResult{
				outcome: sendCoalesceDone,
				err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined fast send seq %T", sr.Rows[0][0])),
			}
			continue
		}
		g.e.recordMessage(m.plan.targetQueue, "enqueued", 1, m.epoch)
		if m.plan.forced == StateScheduled {
			g.e.recordMessage(m.plan.targetQueue, "scheduled", 1, m.epoch)
		}
		if m.plan.forced == StateActive {
			addNotify(m.plan.targetQueue)
		}
		results[m] = sendMemberResult{outcome: sendCoalesceDone, seq: seq}
	}
	for _, q := range notifyQueues {
		g.e.note.notify(q)
	}
}

func (g *sendGroup) applyPipelinedTopicResult(m *sendMember, sr libsqlcompat.PipelineStepResult, addNotify func(string)) sendMemberResult {
	if len(sr.Rows) == 0 {
		return sendMemberResult{outcome: sendCoalesceFallbackToTx, invalidate: true}
	}
	if len(sr.Rows) != len(m.plan.matched) {
		return sendMemberResult{
			outcome: sendCoalesceDone,
			err:     unknownRemoteWrite(fmt.Errorf("mqlite: pipelined topic send returned %d rows, want %d", len(sr.Rows), len(m.plan.matched))),
		}
	}
	wantLast := m.plan.matched[len(m.plan.matched)-1].name
	var lastSeq int64
	for _, row := range sr.Rows {
		if len(row) != 2 {
			return sendMemberResult{
				outcome: sendCoalesceDone,
				err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined topic row width %d", len(row))),
			}
		}
		seq, ok := row[0].(int64)
		qName, qOK := pipelineRowQueueName(row[1])
		if !ok || seq <= 0 || !qOK || qName == "" {
			return sendMemberResult{
				outcome: sendCoalesceDone,
				err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined topic row values")),
			}
		}
		if qName == wantLast {
			lastSeq = seq
		}
	}
	if lastSeq <= 0 {
		return sendMemberResult{
			outcome: sendCoalesceDone,
			err:     unknownRemoteWrite(fmt.Errorf("mqlite: pipelined topic send missing last target seq")),
		}
	}
	for i := range m.plan.matched {
		qName := m.plan.matched[i].name
		g.e.recordMessage(qName, "enqueued", 1, m.epoch)
		if m.plan.forced == StateScheduled {
			g.e.recordMessage(qName, "scheduled", 1, m.epoch)
		}
		if m.plan.forced == StateActive {
			addNotify(qName)
		}
	}
	return sendMemberResult{outcome: sendCoalesceDone, seq: lastSeq}
}

func (g *sendGroup) applyPipelinedDedupResult(m *sendMember, sr libsqlcompat.PipelineStepResult, addNotify func(string)) sendMemberResult {
	if len(sr.BatchRows) != 5 {
		return sendMemberResult{
			outcome: sendCoalesceDone,
			err:     unknownRemoteWrite(fmt.Errorf("mqlite: pipelined dedup batch returned %d steps, want 5", len(sr.BatchRows))),
		}
	}
	insertRows := sr.BatchRows[1]
	if len(insertRows) > 0 {
		if len(insertRows) != 1 || len(insertRows[0]) != 1 {
			return sendMemberResult{
				outcome: sendCoalesceDone,
				err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined dedup insert row shape")),
			}
		}
		seq, ok := insertRows[0][0].(int64)
		if !ok || seq <= 0 {
			return sendMemberResult{
				outcome: sendCoalesceDone,
				err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined dedup insert seq %T", insertRows[0][0])),
			}
		}
		g.e.recordMessage(m.plan.targetQueue, "enqueued", 1, m.epoch)
		if m.plan.forced == StateScheduled {
			g.e.recordMessage(m.plan.targetQueue, "scheduled", 1, m.epoch)
		}
		if m.plan.forced == StateActive {
			addNotify(m.plan.targetQueue)
		}
		return sendMemberResult{outcome: sendCoalesceDone, seq: seq}
	}
	lookupRows := sr.BatchRows[3]
	if len(lookupRows) == 0 {
		return sendMemberResult{outcome: sendCoalesceFallbackToTx, invalidate: true}
	}
	if len(lookupRows) != 1 || len(lookupRows[0]) != 2 {
		return sendMemberResult{
			outcome: sendCoalesceDone,
			err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined dedup lookup row shape")),
		}
	}
	existSeq, ok := lookupRows[0][0].(int64)
	existHash, hashValid, hashOK := pipelineRowNullableString(lookupRows[0][1])
	if !ok || existSeq <= 0 || !hashOK {
		return sendMemberResult{
			outcome: sendCoalesceDone,
			err:     unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined dedup lookup values")),
		}
	}
	if hashValid && existHash != m.plan.dedupHash {
		g.e.recordMessage(m.plan.targetQueue, "dedup_conflict", 1, m.epoch)
		return sendMemberResult{outcome: sendCoalesceDone, conflict: true}
	}
	g.e.recordMessage(m.plan.targetQueue, "deduplicated", 1, m.epoch)
	return sendMemberResult{outcome: sendCoalesceDone, seq: existSeq}
}

func (g *sendGroup) setUnsetResults(results map[*sendMember]sendMemberResult, res sendMemberResult) {
	w := &g.e.db.writer
	w.mu.Lock()
	for _, m := range g.members {
		if _, ok := results[m]; !ok {
			results[m] = res
		}
	}
	w.mu.Unlock()
}

func (g *sendGroup) finish(results map[*sendMember]sendMemberResult, panicking bool, panicVal any) {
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
	w.sendGroups--
	listeners := false
	for _, m := range g.members {
		if res, ok := results[m]; ok {
			m.result = res
		} else if !m.dispatched && m.ctx.Err() != nil {
			m.result = sendMemberResult{outcome: sendCoalesceDone, err: m.ctx.Err()}
		} else {
			m.result = sendMemberResult{
				outcome: sendCoalesceDone,
				err:     fmt.Errorf("%w: send group exited before completion", ErrOutcomeUnknown),
			}
		}
		listeners = listeners || m.active
		close(m.done)
	}
	w.mu.Unlock()
	g.cancel()
	d.inFlight.Done()
	if panicking && !listeners {
		panic(panicVal)
	}
}
