package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

const (
	maxPendingSettleGroups = 2
	maxSettlePipelineItems = 64
	maxSettlePipelineBytes = 1 << 20
)

type settleOpKind uint8

const (
	settleOpComplete settleOpKind = iota
	settleOpAbandon
	settleOpReject
	settleOpDefer
	settleOpCompleteBatch
)

type settleCoalesceOutcome uint8

const (
	settleCoalesceSkipped      settleCoalesceOutcome = iota // did not join a group; run direct 1-RTT path
	settleCoalesceDone                                      // committed, replayed, ErrLockLost, or definite/unknown error
	settleCoalesceFallbackToTx                              // overflow/edge case; fall back cleanly to inTx
)

type settleFastPlan struct {
	kind     settleOpKind
	queue    string
	seq      int64
	token    string
	delayMs  int64
	reason   string
	desc     string
	op       string
	argsHash string
	items    []SettleItem // CompleteBatch full caller order
	rows     []SettleItem // CompleteBatch non-empty-token subset
}

type settleMemberResult struct {
	outcome     settleCoalesceOutcome
	batchOut    []SettleResult
	notifyQueue string
	err         error
}

// settleGroup collects compatible remote 1-RTT terminal settlement calls
// (Complete, CompleteBatch, Abandon, Reject, Defer) already waiting behind an
// active remoteWriter on the urgent tier, and dispatches them as independent
// transactional batches inside one Hrana HTTP /v2/pipeline POST.
//
// Invariants mirror sendGroup:
//   - Zero delay when remoteWriter is idle (atomic permit claim eliminates burst TOCTOU).
//   - Bounded groups (<=2), operations (<=64), and payload bytes (<=1 MiB).
//   - Pre-dispatch cancellation prunes the caller before SQL is issued and
//     returns exact ctx.Err(); post-dispatch cancellation returns ErrOutcomeUnknown.
//   - Independent transactional batches: one caller's ErrLockLost, SQLITE_BUSY,
//     or error never rolls back sibling settlements in the same pipeline.
//   - Independent Close owner tracked via db.inFlight outlives canceled callers.
type settleGroup struct {
	e         *Engine
	ctx       context.Context
	cancel    context.CancelFunc
	attempt   *storageAttempt
	waiter    *remoteWriteWaiter
	members   []*settleMember
	bytes     int
	sealed    bool
	completed bool
	panicking bool
	panic     any
}

type settleMember struct {
	ctx        context.Context
	plan       *settleFastPlan
	epoch      uint64
	done       chan struct{}
	active     bool
	dispatched bool
	result     settleMemberResult
	attempt    *storageAttempt
}

const (
	fastCompleteDeleteSQL = `DELETE FROM messages WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` RETURNING id, CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`
	fastAbandonUpdateSQL  = `UPDATE messages SET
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
	 WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` RETURNING CAST(state AS BLOB)`
	fastRejectUpdateSQL = `UPDATE messages SET state='dead_lettered', locked_until=0, lock_token=NULL,
		dead_letter_reason=?, dead_letter_description=?
	 WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` RETURNING id, CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`
	fastDeferUpdateSQL = `UPDATE messages SET state='deferred', locked_until=0, lock_token=NULL
	 WHERE id=? AND queue=? AND lock_token=? AND state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` RETURNING id`
	fastSettleReceiptInsertSQL = `INSERT OR REPLACE INTO settlement_receipts(lock_token,queue,seq_number,operation,args,created_at,expires_at)
	 SELECT ?,?,?,?,?,?,? WHERE changes() > 0`
	fastSettleReceiptLookupSQL = `SELECT 1 FROM settlement_receipts
	 WHERE queue=? AND seq_number=? AND lock_token=? AND operation=? AND args=? AND expires_at>?
	   AND EXISTS (SELECT 1 FROM queues q WHERE q.name=settlement_receipts.queue
	               AND q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?))`
)

func settleMergeSize(plan *settleFastPlan) (int, bool) {
	if plan == nil {
		return 0, false
	}
	if !utf8.ValidString(plan.queue) || !utf8.ValidString(plan.token) {
		return 0, false
	}
	n := 1024 + 6*len(plan.queue) + 6*len(plan.token) + 6*len(plan.reason) + 6*len(plan.desc) + 2*len(plan.argsHash)
	if plan.kind == settleOpCompleteBatch {
		if len(plan.rows) == 0 || len(plan.rows) > settleChunk {
			return 0, false
		}
		for _, it := range plan.rows {
			if !utf8.ValidString(it.LockToken) {
				return 0, false
			}
			// CompleteBatch carries (id, lock_token) pairs across 3 statements.
			n += 192 + 18*len(it.LockToken)
			if n > maxSettlePipelineBytes {
				return 0, false
			}
		}
	}
	if n > maxSettlePipelineBytes {
		return 0, false
	}
	return n, true
}

func (p *settleFastPlan) buildPipelineStmt(now int64) (libsqlcompat.PipelineStmt, bool) {
	receiptExp := boundedDeadlineMs(now, settlementTTLMs, 0)
	switch p.kind {
	case settleOpComplete:
		return libsqlcompat.PipelineStmt{
			Batch: []libsqlcompat.PipelineStmt{
				{SQL: "BEGIN", WantRows: false},
				{
					SQL:      fastCompleteDeleteSQL,
					Args:     []any{p.seq, p.queue, p.token, now, now},
					WantRows: true,
				},
				{
					SQL:      fastSettleReceiptInsertSQL,
					Args:     []any{p.token, p.queue, p.seq, "completed", "", now, receiptExp},
					WantRows: false,
				},
				{
					SQL:      fastSettleReceiptLookupSQL,
					Args:     []any{p.queue, p.seq, p.token, "completed", "", now, now},
					WantRows: true,
				},
				{SQL: "COMMIT", WantRows: false},
			},
		}, true
	case settleOpAbandon:
		if now > math.MaxInt64-p.delayMs {
			// Preserve MQLITE-154 overflow check on the transactional path.
			return libsqlcompat.PipelineStmt{}, false
		}
		return libsqlcompat.PipelineStmt{
			Batch: []libsqlcompat.PipelineStmt{
				{SQL: "BEGIN", WantRows: false},
				{
					SQL:      fastAbandonUpdateSQL,
					Args:     []any{p.delayMs, now + p.delayMs, p.seq, p.queue, p.token, now, now},
					WantRows: true,
				},
				{
					SQL:      fastSettleReceiptInsertSQL,
					Args:     []any{p.token, p.queue, p.seq, p.op, p.argsHash, now, receiptExp},
					WantRows: false,
				},
				{
					SQL:      fastSettleReceiptLookupSQL,
					Args:     []any{p.queue, p.seq, p.token, p.op, p.argsHash, now, now},
					WantRows: true,
				},
				{SQL: "COMMIT", WantRows: false},
			},
		}, true
	case settleOpReject:
		return libsqlcompat.PipelineStmt{
			Batch: []libsqlcompat.PipelineStmt{
				{SQL: "BEGIN", WantRows: false},
				{
					SQL:      fastRejectUpdateSQL,
					Args:     []any{p.reason, nz(p.desc), p.seq, p.queue, p.token, now, now},
					WantRows: true,
				},
				{
					SQL:      fastSettleReceiptInsertSQL,
					Args:     []any{p.token, p.queue, p.seq, p.op, p.argsHash, now, receiptExp},
					WantRows: false,
				},
				{
					SQL:      fastSettleReceiptLookupSQL,
					Args:     []any{p.queue, p.seq, p.token, p.op, p.argsHash, now, now},
					WantRows: true,
				},
				{SQL: "COMMIT", WantRows: false},
			},
		}, true
	case settleOpDefer:
		return libsqlcompat.PipelineStmt{
			Batch: []libsqlcompat.PipelineStmt{
				{SQL: "BEGIN", WantRows: false},
				{
					SQL:      fastDeferUpdateSQL,
					Args:     []any{p.seq, p.queue, p.token, now, now},
					WantRows: true,
				},
				{
					SQL:      fastSettleReceiptInsertSQL,
					Args:     []any{p.token, p.queue, p.seq, p.op, p.argsHash, now, receiptExp},
					WantRows: false,
				},
				{
					SQL:      fastSettleReceiptLookupSQL,
					Args:     []any{p.queue, p.seq, p.token, p.op, p.argsHash, now, now},
					WantRows: true,
				},
				{SQL: "COMMIT", WantRows: false},
			},
		}, true
	case settleOpCompleteBatch:
		pairs := strings.Repeat(",(?,?)", len(p.rows))[1:]
		pArgs := pairArgs(p.queue, p.rows)
		// Step 1 writes receipts directly from the live-locked matching rows BEFORE
		// Step 2 deletes the exact same set with the exact same `now` inside one
		// transaction: write-first acquires the write lock immediately (avoiding
		// deferred-snapshot upgrades), and both steps match the identical row set.
		insertSQL := `INSERT OR REPLACE INTO settlement_receipts(lock_token,queue,seq_number,operation,args,created_at,expires_at)
			SELECT lock_token, queue, id, 'completed', '', ?, ?
			  FROM messages
			 WHERE state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` AND queue=? AND (id, lock_token) IN (VALUES ` + pairs + `)`
		insertArgs := make([]any, 0, 4+len(pArgs))
		insertArgs = append(insertArgs, now, receiptExp, now, now)
		insertArgs = append(insertArgs, pArgs...)

		deleteSQL := `DELETE FROM messages
			 WHERE state='locked' AND locked_until>? AND ` + liveMessageQueueSQL + ` AND queue=? AND (id, lock_token) IN (VALUES ` + pairs + `)
			 RETURNING id, CAST(lock_token AS BLOB), CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`
		deleteArgs := make([]any, 0, 2+len(pArgs))
		deleteArgs = append(deleteArgs, now, now)
		deleteArgs = append(deleteArgs, pArgs...)

		lookupSQL := `SELECT seq_number, CAST(lock_token AS BLOB) FROM settlement_receipts
			 WHERE expires_at>? AND operation='completed' AND args='' AND queue=?
			   AND EXISTS (SELECT 1 FROM queues q WHERE q.name=settlement_receipts.queue
			               AND q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?))
			   AND (seq_number, lock_token) IN (VALUES ` + pairs + `)`
		lookupArgs := make([]any, 0, 3+2*len(p.rows))
		lookupArgs = append(lookupArgs, now, p.queue, now)
		for _, it := range p.rows {
			lookupArgs = append(lookupArgs, it.SeqNumber, it.LockToken)
		}

		return libsqlcompat.PipelineStmt{
			Batch: []libsqlcompat.PipelineStmt{
				{SQL: "BEGIN", WantRows: false},
				{SQL: insertSQL, Args: insertArgs, WantRows: false},
				{SQL: deleteSQL, Args: deleteArgs, WantRows: true},
				{SQL: lookupSQL, Args: lookupArgs, WantRows: true},
				{SQL: "COMMIT", WantRows: false},
			},
		}, true
	default:
		return libsqlcompat.PipelineStmt{}, false
	}
}

func (e *Engine) applyFastSettleResult(plan *settleFastPlan, sr libsqlcompat.PipelineStepResult, epoch uint64) ([]SettleResult, string, error) {
	if len(sr.BatchRows) != 5 {
		return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: settle batch returned %d steps, want 5", len(sr.BatchRows)))
	}
	if plan.kind == settleOpCompleteBatch {
		delRows := sr.BatchRows[2]
		settled := make(map[string]bool, len(delRows))
		anyGroup := false
		for _, row := range delRows {
			if len(row) != 3 {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid complete batch delete row width %d", len(row)))
			}
			id, ok := row[0].(int64)
			tok, tokOK := pipelineRowQueueName(row[1])
			grp, grpOK := row[2].(int64)
			if !ok || id <= 0 || !tokOK || tok == "" || !grpOK {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid complete batch delete row values"))
			}
			settled[settleKey(id, tok)] = true
			if grp != 0 {
				anyGroup = true
			}
		}
		recRows := sr.BatchRows[3]
		receiptOK := make(map[string]bool, len(recRows))
		for _, row := range recRows {
			if len(row) != 2 {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid complete batch receipt row width %d", len(row)))
			}
			seq, ok := row[0].(int64)
			tok, tokOK := pipelineRowQueueName(row[1])
			if !ok || seq <= 0 || !tokOK || tok == "" {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid complete batch receipt row values"))
			}
			receiptOK[settleKey(seq, tok)] = true
		}
		if len(settled) > 0 {
			e.recordMessage(plan.queue, "completed", int64(len(settled)), epoch)
		}
		out := make([]SettleResult, len(plan.items))
		for i, it := range plan.items {
			out[i].SeqNumber = it.SeqNumber
			if it.LockToken != "" {
				k := settleKey(it.SeqNumber, it.LockToken)
				out[i].Ok = settled[k] || receiptOK[k]
			}
		}
		notifyQ := ""
		if (len(settled) > 0 || len(receiptOK) > 0) && e.shouldNotifyOrderedSettlement(plan.queue, anyGroup) {
			notifyQ = plan.queue
		}
		return out, notifyQ, nil
	}

	mutRows := sr.BatchRows[1]
	if len(mutRows) > 0 {
		switch plan.kind {
		case settleOpComplete:
			if len(mutRows) != 1 || len(mutRows[0]) != 2 {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid complete mutation row shape"))
			}
			gotID, ok := mutRows[0][0].(int64)
			grp, grpOK := mutRows[0][1].(int64)
			if !ok || gotID != plan.seq || !grpOK {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: unexpected complete delete id %v", mutRows[0][0]))
			}
			e.recordMessage(plan.queue, "completed", 1, epoch)
			notifyQ := ""
			if e.shouldNotifyOrderedSettlement(plan.queue, grp != 0) {
				notifyQ = plan.queue
			}
			return nil, notifyQ, nil
		case settleOpAbandon:
			if len(mutRows) != 1 || len(mutRows[0]) != 1 {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid settle mutation row shape"))
			}
			state, ok := pipelineRowQueueName(mutRows[0][0])
			if !ok || state == "" {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid abandon state %T", mutRows[0][0]))
			}
			e.recordMessage(plan.queue, "abandoned", 1, epoch)
			if state == "dead_lettered" {
				e.recordMessage(plan.queue, "dead_lettered", 1, epoch)
			}
			return nil, plan.queue, nil
		case settleOpReject:
			if len(mutRows) != 1 || len(mutRows[0]) != 2 {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid reject mutation row shape"))
			}
			gotID, ok := mutRows[0][0].(int64)
			grp, grpOK := mutRows[0][1].(int64)
			if !ok || gotID != plan.seq || !grpOK {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: unexpected reject id %v", mutRows[0][0]))
			}
			e.recordMessage(plan.queue, "dead_lettered", 1, epoch)
			e.recordMessage(plan.queue, "rejected", 1, epoch)
			notifyQ := ""
			if e.shouldNotifyOrderedSettlement(plan.queue, grp != 0) {
				notifyQ = plan.queue
			}
			return nil, notifyQ, nil
		case settleOpDefer:
			if len(mutRows) != 1 || len(mutRows[0]) != 1 {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: invalid settle mutation row shape"))
			}
			gotID, ok := mutRows[0][0].(int64)
			if !ok || gotID != plan.seq {
				return nil, "", unknownRemoteWrite(fmt.Errorf("mqlite: unexpected defer id %v", mutRows[0][0]))
			}
			e.recordMessage(plan.queue, "deferred", 1, epoch)
			return nil, "", nil
		}
	}

	// Mutation affected 0 rows (so WHERE changes() > 0 wrote no receipt).
	// Step 3 checks for an existing live receipt matching this exact request.
	lookupRows := sr.BatchRows[3]
	if len(lookupRows) > 0 {
		switch plan.kind {
		case settleOpAbandon:
			return nil, plan.queue, nil
		case settleOpComplete, settleOpReject:
			if e.shouldNotifyOrderedSettlement(plan.queue, false) {
				return nil, plan.queue, nil
			}
		}
		return nil, "", nil
	}
	return nil, "", ErrLockLost
}

func (e *Engine) coalesceFastSettle(ctx context.Context, plan *settleFastPlan) ([]SettleResult, settleCoalesceOutcome, *preAcquiredRemoteWrite, error) {
	d := e.db
	if !d.isRemoteHTTP() {
		return nil, settleCoalesceSkipped, nil, nil
	}
	size, eligible := settleMergeSize(plan)
	if !eligible {
		return nil, settleCoalesceFallbackToTx, nil, nil
	}
	d.closeMu.Lock()
	if d.closing {
		d.closeMu.Unlock()
		return nil, settleCoalesceSkipped, nil, nil
	}
	if err := ctx.Err(); err != nil {
		d.closeMu.Unlock()
		return nil, settleCoalesceSkipped, nil, err
	}
	w := &d.writer
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		d.closeMu.Unlock()
		return nil, settleCoalesceSkipped, nil, nil
	}
	if !w.held && w.waiters == 0 {
		// Atomically claim the idle urgent permit before unlocking w.mu so
		// simultaneous settlement bursts immediately observe w.held=true and
		// join a settleGroup instead of racing into separate serialized writes.
		w.held = true
		w.renewBurst = 0
		w.urgentBurst = 1
		w.normalBurst = 0
		permit := &preAcquiredRemoteWrite{
			releaseFn: w.releaseFunc(),
			inFlight:  &d.inFlight,
		}
		d.inFlight.Add(1)
		w.mu.Unlock()
		d.closeMu.Unlock()
		return nil, settleCoalesceSkipped, permit, nil
	}
	var g *settleGroup
	if tail := w.urgent.Back(); tail != nil {
		candidate := tail.Value.(*remoteWriteWaiter).settle
		if candidate != nil && !candidate.sealed && candidate.ctx.Err() == nil &&
			len(candidate.members) < maxSettlePipelineItems &&
			candidate.bytes+size <= maxSettlePipelineBytes {
			g = candidate
		}
	}
	created := false
	if g == nil {
		if w.settleGroups >= maxPendingSettleGroups || w.waiters >= w.waiterLimitLocked() {
			w.mu.Unlock()
			d.closeMu.Unlock()
			return nil, settleCoalesceSkipped, nil, nil
		}
		groupCtx, attempt := startStorage(leaseWriteContext(context.Background()), "write")
		groupCtx, cancel := context.WithCancel(groupCtx)
		g = &settleGroup{e: e, ctx: groupCtx, cancel: cancel, attempt: attempt}
		g.waiter = &remoteWriteWaiter{ready: make(chan struct{}), settle: g}
		w.pushWaiterLocked(&w.urgent, g.waiter)
		w.settleGroups++
		d.inFlight.Add(1)
		created = true
	}
	_, attempt := startStorage(ctx, "write")
	m := &settleMember{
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
	batchOut, outcome, err := g.wait(m)
	return batchOut, outcome, nil, err
}

func (g *settleGroup) leaveLocked(m *settleMember) bool {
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

func (g *settleGroup) wait(m *settleMember) (batchOut []SettleResult, outcome settleCoalesceOutcome, resultErr error) {
	resultErr = fmt.Errorf("%w: settle caller exited before completion", ErrOutcomeUnknown)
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
			return nil, settleCoalesceDone, m.ctx.Err()
		}
		return nil, settleCoalesceDone, fmt.Errorf("%w: remote settle interrupted before acknowledgement", ErrOutcomeUnknown)
	}
	if !dispatched && m.ctx.Err() != nil {
		return nil, settleCoalesceDone, m.ctx.Err()
	}
	if res.outcome == settleCoalesceSkipped {
		return nil, settleCoalesceSkipped, nil
	}
	if res.outcome == settleCoalesceFallbackToTx {
		return nil, settleCoalesceFallbackToTx, nil
	}
	return res.batchOut, settleCoalesceDone, res.err
}

func (g *settleGroup) run() {
	results := make(map[*settleMember]settleMemberResult)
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

func (g *settleGroup) execute(results map[*settleMember]settleMemberResult) {
	d := g.e.db
	w := &d.writer
	p := g.waiter
	g.waiter = nil
	release, err := w.await(g.ctx, p)
	if err != nil {
		g.setUnsetResults(results, settleMemberResult{outcome: settleCoalesceDone, err: err})
		return
	}
	defer release()

	conn, err := d.sql.Conn(g.ctx)
	if err != nil {
		if d.retryable(err) {
			g.setUnsetResults(results, settleMemberResult{outcome: settleCoalesceSkipped})
			return
		}
		g.setUnsetResults(results, settleMemberResult{outcome: settleCoalesceDone, err: err})
		return
	}
	defer conn.Close()

	now := g.e.now()
	w.mu.Lock()
	var batchMembers []*settleMember
	var stmts []libsqlcompat.PipelineStmt
	for _, m := range g.members {
		if !m.active || m.ctx.Err() != nil {
			continue
		}
		stmt, valid := m.plan.buildPipelineStmt(now)
		if !valid {
			results[m] = settleMemberResult{outcome: settleCoalesceFallbackToTx}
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
			results[m] = settleMemberResult{outcome: settleCoalesceFallbackToTx}
		}
		return
	}
	if rawErr != nil {
		errOut := rawErr
		if remoteWriteMayHaveCommitted(rawErr) {
			errOut = unknownRemoteWrite(rawErr)
		}
		for _, m := range batchMembers {
			results[m] = settleMemberResult{outcome: settleCoalesceDone, err: errOut}
		}
		return
	}
	if len(stepResults) != len(batchMembers) {
		errOut := unknownRemoteWrite(fmt.Errorf("mqlite: settle pipeline returned %d results for %d statements", len(stepResults), len(batchMembers)))
		for _, m := range batchMembers {
			results[m] = settleMemberResult{outcome: settleCoalesceDone, err: errOut}
		}
		return
	}

	var notifyQueues []string
	notifySeen := make(map[string]struct{})
	for i, m := range batchMembers {
		sr := stepResults[i]
		if sr.Err != nil {
			if d.retryableWrite(sr.Err) {
				results[m] = settleMemberResult{outcome: settleCoalesceSkipped}
			} else if remoteWriteMayHaveCommitted(sr.Err) {
				results[m] = settleMemberResult{outcome: settleCoalesceDone, err: unknownRemoteWrite(sr.Err)}
			} else {
				results[m] = settleMemberResult{outcome: settleCoalesceDone, err: sr.Err}
			}
			continue
		}
		batchOut, notifyQ, applyErr := g.e.applyFastSettleResult(m.plan, sr, m.epoch)
		if notifyQ != "" {
			if _, ok := notifySeen[notifyQ]; !ok {
				notifySeen[notifyQ] = struct{}{}
				notifyQueues = append(notifyQueues, notifyQ)
			}
		}
		results[m] = settleMemberResult{outcome: settleCoalesceDone, batchOut: batchOut, notifyQueue: notifyQ, err: applyErr}
	}
	for _, q := range notifyQueues {
		g.e.note.notify(q)
	}
}

func (g *settleGroup) setUnsetResults(results map[*settleMember]settleMemberResult, res settleMemberResult) {
	w := &g.e.db.writer
	w.mu.Lock()
	for _, m := range g.members {
		if _, ok := results[m]; !ok {
			results[m] = res
		}
	}
	w.mu.Unlock()
}

func (g *settleGroup) finish(results map[*settleMember]settleMemberResult, panicking bool, panicVal any) {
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
	w.settleGroups--
	listeners := false
	for _, m := range g.members {
		if res, ok := results[m]; ok {
			m.result = res
		} else if !m.dispatched && m.ctx.Err() != nil {
			m.result = settleMemberResult{outcome: settleCoalesceDone, err: m.ctx.Err()}
		} else {
			m.result = settleMemberResult{
				outcome: settleCoalesceDone,
				err:     fmt.Errorf("%w: settle group exited before completion", ErrOutcomeUnknown),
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

func (e *Engine) tryFastSettleRemote(ctx context.Context, plan *settleFastPlan) ([]SettleResult, bool, error) {
	batchOut, outcome, permit, err := e.coalesceFastSettle(ctx, plan)
	defer permit.finish()
	switch outcome {
	case settleCoalesceDone:
		return batchOut, true, err
	case settleCoalesceFallbackToTx:
		return nil, false, nil
	}
	if err != nil {
		// Pre-canceled context on coalesceFastSettle: let the direct path
		// observe cancellation cleanly through standard storage accounting.
		return nil, false, nil
	}
	epoch := e.observationEpoch()
	sr, handled, err := e.db.pipelineWriteWithPermit(e.leaseWriteContext(ctx), permit, func() (libsqlcompat.PipelineStmt, bool) {
		return plan.buildPipelineStmt(e.now())
	})
	if !handled {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	out, notifyQ, applyErr := e.applyFastSettleResult(plan, sr, epoch)
	if notifyQ != "" {
		e.note.notify(notifyQ)
	}
	return out, true, applyErr
}
