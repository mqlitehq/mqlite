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
	sendCoalesceDone                                    // committed (seq > 0) or definite error / ErrOutcomeUnknown
	sendCoalesceFallbackToTx                            // fence miss or stale plan; fall back directly to inTx
)

type sendMemberResult struct {
	outcome    sendCoalesceOutcome
	seq        int64
	err        error
	invalidate bool
}

// sendGroup collects compatible remote 1-RTT fenced SendOne callers that are
// already waiting behind an active remoteWriter, and dispatches them as
// independent auto-commit statements inside one Hrana HTTP /v2/pipeline POST.
//
// Invariants mirror renewalGroup:
//   - Zero delay when remoteWriter is idle (caller keeps synchronous 1-RTT path).
//   - Bounded groups (<=2), items (<=64), and payload bytes (<=1 MiB).
//   - Pre-dispatch cancellation prunes the caller before SQL is issued and
//     returns exact ctx.Err(); post-dispatch cancellation returns ErrOutcomeUnknown.
//   - Independent auto-commit statements: one caller's SQL error or zero-row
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
			len(plan.msg.ContentType)+len(plan.msg.Subject)+len(plan.filterJSON)) +
		64*len(plan.roster)
	if n > maxSendPipelineBytes {
		return 0, false
	}
	return n, true
}

func (e *Engine) coalesceFastSend(ctx context.Context, plan *sendOneFastPlan) (int64, sendCoalesceOutcome, error) {
	d := e.db
	if !d.isRemoteHTTP() {
		return 0, sendCoalesceSkipped, nil
	}
	size, eligible := sendMergeSize(plan)
	if !eligible {
		return 0, sendCoalesceSkipped, nil
	}
	// Match Close admission lock order: closeMu -> writer.mu.
	d.closeMu.Lock()
	if d.closing {
		d.closeMu.Unlock()
		return 0, sendCoalesceSkipped, nil // direct path records ErrClosed cleanly
	}
	if err := ctx.Err(); err != nil {
		d.closeMu.Unlock()
		return 0, sendCoalesceSkipped, nil // direct path records cancellation cleanly
	}
	w := &d.writer
	w.mu.Lock()
	if w.closed || (!w.held && w.waiters == 0) {
		w.mu.Unlock()
		d.closeMu.Unlock()
		return 0, sendCoalesceSkipped, nil // idle writer runs immediately with zero delay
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
			return 0, sendCoalesceSkipped, nil // direct path handles FIFO fallback or ErrUnavailable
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
	return g.wait(m)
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

func (g *sendGroup) wait(m *sendMember) (seq int64, outcome sendCoalesceOutcome, resultErr error) {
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
			return 0, sendCoalesceDone, m.ctx.Err()
		}
		return 0, sendCoalesceDone, fmt.Errorf("%w: remote send interrupted before acknowledgement", ErrOutcomeUnknown)
	}
	if !dispatched && m.ctx.Err() != nil {
		return 0, sendCoalesceDone, m.ctx.Err()
	}
	if res.invalidate {
		g.e.invalidateTopology(m.plan.routeName)
	}
	if res.outcome == sendCoalesceSkipped {
		return 0, sendCoalesceSkipped, nil
	}
	if res.outcome == sendCoalesceFallbackToTx {
		return 0, sendCoalesceFallbackToTx, nil
	}
	return res.seq, sendCoalesceDone, res.err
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
		args, valid := m.plan.buildArgs(now)
		if !valid {
			results[m] = sendMemberResult{outcome: sendCoalesceFallbackToTx, invalidate: true}
			continue
		}
		m.dispatched = true
		batchMembers = append(batchMembers, m)
		stmts = append(stmts, libsqlcompat.PipelineStmt{
			SQL:      m.plan.query(),
			Args:     args,
			WantRows: true,
		})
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
	for i, m := range batchMembers {
		sr := stepResults[i]
		if sr.Err != nil {
			if d.retryableWrite(sr.Err) {
				// Definite non-commit on this single auto-commit statement; let
				// the direct single-op path run its jittered retry loop.
				results[m] = sendMemberResult{outcome: sendCoalesceSkipped}
			} else if remoteWriteMayHaveCommitted(sr.Err) {
				results[m] = sendMemberResult{outcome: sendCoalesceDone, err: unknownRemoteWrite(sr.Err)}
			} else {
				results[m] = sendMemberResult{outcome: sendCoalesceDone, err: sr.Err}
			}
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
			if _, ok := notifySeen[m.plan.targetQueue]; !ok {
				notifySeen[m.plan.targetQueue] = struct{}{}
				notifyQueues = append(notifyQueues, m.plan.targetQueue)
			}
		}
		results[m] = sendMemberResult{outcome: sendCoalesceDone, seq: seq}
	}
	for _, q := range notifyQueues {
		g.e.note.notify(q)
	}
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
