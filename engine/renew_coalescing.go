package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

const (
	maxPendingRenewalGroups  = 2
	maxRenewalPipelineQueues = 32
	maxRenewalMergeBytes     = 512 << 10
)

type renewalBucketKey struct {
	queue          string
	lockDurationMs int64
	expiresAtMs    int64
}

type renewalBucket struct {
	key    renewalBucketKey
	queue  string
	config queueRow
	rows   []SettleItem
}

type renewalBucketReply struct {
	deadlines   map[string]int64
	err         error
	retryDirect bool
}

// A group collects compatible calls already waiting for the same writer
// (MQLITE-190). Compatible calls on the same queue merge into one set-based
// UPDATE ... RETURNING; concurrent calls across distinct queues pipeline as
// independent auto-commit statements in one Hrana /v2/pipeline POST.
// At most two groups retain execution ownership at once. There is no
// collection timer, permanent coordinator, or parallel SQL writer.
// writer.mu protects membership and completion; items and published results are
// immutable. The group's independent Close owner outlives canceled callers.
type renewalGroup struct {
	e               *Engine
	ctx             context.Context
	cancel          context.CancelFunc
	attempt         *storageAttempt
	waiter          *remoteWriteWaiter
	members         []*renewalMember
	bucketPositions map[renewalBucketKey]int
	bytes           int
	sealed          bool
	completed       bool
	reply           renewalReply
}

type renewalMember struct {
	ctx       context.Context
	queue     string
	config    queueRow
	bucketKey renewalBucketKey
	items     []SettleItem
	done      chan struct{}
	active    bool
	attempt   *storageAttempt
}

type renewalReply struct {
	byBucket  map[renewalBucketKey]renewalBucketReply
	err       error
	panicking bool
	panic     any
}

// This is a merge eligibility bound, not a new rejection of a valid RPC. The
// conservative escaped size avoids allocating a second JSON representation.
func renewalMergeSize(queue string, items []SettleItem) (int, bool) {
	if len(queue) > (maxRenewalMergeBytes-32)/6 {
		return 0, false
	}
	n := 32 + 6*len(queue)
	for _, it := range items {
		if n > maxRenewalMergeBytes-64 || len(it.LockToken) > (maxRenewalMergeBytes-n-64)/6 {
			return 0, false
		}
		n += 64 + 6*len(it.LockToken)
	}
	return n, true
}

func (e *Engine) coalesceRenewals(ctx context.Context, queue string, q queueRow, items []SettleItem) ([]SettleResult, *preAcquiredRemoteWrite, bool, error) {
	d := e.db
	if !d.remote || !isHTTPHranaDSN(d.dsn) {
		return nil, nil, false, nil
	}
	size, eligible := renewalMergeSize(queue, items)
	if !eligible {
		return nil, nil, false, nil
	}
	bKey := renewalBucketKey{
		queue:          queue,
		lockDurationMs: q.lockDurationMs,
		expiresAtMs:    q.expiresAtMs,
	}
	// The same order as Close admission: no WaitGroup Add or new member can
	// race a closing store. Never wait for SQL or invoke caller code here.
	d.closeMu.Lock()
	if d.closing {
		d.closeMu.Unlock()
		return nil, nil, false, nil // preserve the direct path's error observation
	}
	if err := ctx.Err(); err != nil {
		d.closeMu.Unlock()
		return nil, nil, false, err // the direct path records this caller's error
	}
	w := &d.writer
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		d.closeMu.Unlock()
		return nil, nil, false, nil
	}
	if !w.held && w.waiters == 0 {
		// Atomically claim the idle renew permit before unlocking w.mu so
		// simultaneous renewal bursts immediately observe w.held=true and
		// join a renewalGroup instead of racing into separate writes.
		w.held = true
		w.renewBurst = 1
		w.urgentBurst = 0
		w.normalBurst = 0
		permit := &preAcquiredRemoteWrite{
			releaseFn: w.releaseFunc(),
			inFlight:  &d.inFlight,
		}
		d.inFlight.Add(1)
		w.mu.Unlock()
		d.closeMu.Unlock()
		return nil, permit, false, nil // idle writer runs immediately with zero delay
	}
	var g *renewalGroup
	if tail := w.renew.Back(); tail != nil {
		candidate := tail.Value.(*remoteWriteWaiter).renewal
		if candidate != nil && !candidate.sealed && candidate.ctx.Err() == nil &&
			candidate.bytes+size <= maxRenewalMergeBytes {
			if pos, exists := candidate.bucketPositions[bKey]; exists {
				if pos+len(items) <= MaxRenewBatch {
					g = candidate
				}
			} else if len(candidate.bucketPositions) < maxRenewalPipelineQueues {
				g = candidate
			}
		}
	}
	created := false
	if g == nil {
		if w.renewGroups >= maxPendingRenewalGroups || w.waiters >= w.waiterLimitLocked() {
			w.mu.Unlock()
			d.closeMu.Unlock()
			return nil, nil, false, nil // direct path handles FIFO fallback or queue-full rejection
		}
		groupCtx, attempt := startStorage(renewWriteContext(context.Background()), "write")
		groupCtx, cancel := context.WithCancel(groupCtx)
		g = &renewalGroup{
			e:               e,
			ctx:             groupCtx,
			cancel:          cancel,
			attempt:         attempt,
			bucketPositions: make(map[renewalBucketKey]int, 4),
		}
		g.waiter = &remoteWriteWaiter{ready: make(chan struct{}), renewal: g}
		w.pushWaiterLocked(&w.renew, g.waiter)
		w.renewGroups++
		d.inFlight.Add(1)
		created = true
	}
	_, attempt := startStorage(ctx, "write")
	m := &renewalMember{
		ctx:       ctx,
		queue:     queue,
		config:    q,
		bucketKey: bKey,
		items:     append([]SettleItem(nil), items...),
		done:      make(chan struct{}),
		active:    true,
		attempt:   attempt,
	}
	g.members = append(g.members, m)
	g.bucketPositions[bKey] += len(items)
	g.bytes += size
	w.mu.Unlock()
	d.closeMu.Unlock()
	if created {
		go g.run()
	}
	out, handled, err := g.wait(m)
	return out, nil, handled, err
}

func (g *renewalGroup) leave(m *renewalMember) {
	w := &g.e.db.writer
	w.mu.Lock()
	cancel := g.leaveLocked(m)
	w.mu.Unlock()
	if cancel {
		g.cancel()
	}
}

func (g *renewalGroup) leaveLocked(m *renewalMember) bool {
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
		// Permanently close joins before canceling: a fresh caller must not
		// inherit an abandoned group still awaiting FIFO removal.
		g.sealed = true
	}
	return !live
}

func (g *renewalGroup) wait(m *renewalMember) (out []SettleResult, handled bool, resultErr error) {
	handled = true
	resultErr = fmt.Errorf("%w: renewal caller exited before completion", ErrOutcomeUnknown)
	defer func() {
		g.leave(m)
		m.attempt.retries.Store(g.attempt.retries.Load())
		if handled || resultErr != nil {
			g.e.db.finishStorage(m.attempt, resultErr)
		}
	}()
	select {
	case <-m.done:
	case <-m.ctx.Done():
	}
	w := &g.e.db.writer
	w.mu.Lock()
	complete, reply := g.completed, g.reply
	// Serialize departure against panic publication. A panic already handed
	// to this caller is propagated even when cancellation is also ready.
	cancel := false
	if !complete {
		cancel = g.leaveLocked(m)
	}
	w.mu.Unlock()
	if cancel {
		g.cancel()
	}
	if complete && reply.panicking {
		panic(reply.panic)
	}
	if err := m.ctx.Err(); err != nil {
		return nil, true, err
	}
	if reply.err != nil {
		return nil, true, reply.err
	}
	brep, ok := reply.byBucket[m.bucketKey]
	if !ok || brep.retryDirect {
		resultErr = nil
		handled = false
		return nil, false, nil
	}
	if brep.err != nil {
		return nil, true, brep.err
	}
	out = renewalResults(m.items, brep.deadlines)
	now := g.e.now() // each caller answers about a lease still live at its return
	for i := range out {
		if out[i].Ok && out[i].LockedUntilMs <= now {
			out[i].Ok, out[i].LockedUntilMs = false, 0
		}
	}
	return out, true, nil
}

// Re-evaluate cancellation after acquiring a connection, on EVERY attempt.
// Sealed membership may shrink, but cannot accept callers from a later FIFO.
func (g *renewalGroup) liveBuckets() []renewalBucket {
	w := &g.e.db.writer
	w.mu.Lock()
	order := make([]renewalBucketKey, 0, len(g.bucketPositions))
	byKey := make(map[renewalBucketKey]*renewalBucket, len(g.bucketPositions))
	seen := make(map[renewalBucketKey]map[SettleItem]bool, len(g.bucketPositions))
	for _, m := range g.members {
		if !m.active || m.ctx.Err() != nil {
			continue
		}
		b, ok := byKey[m.bucketKey]
		if !ok {
			b = &renewalBucket{key: m.bucketKey, queue: m.queue, config: m.config}
			byKey[m.bucketKey] = b
			seen[m.bucketKey] = make(map[SettleItem]bool)
			order = append(order, m.bucketKey)
		}
		bSeen := seen[m.bucketKey]
		for _, it := range m.items {
			if it.LockToken != "" && !bSeen[it] {
				bSeen[it] = true
				b.rows = append(b.rows, it)
			}
		}
	}
	w.mu.Unlock()
	out := make([]renewalBucket, 0, len(order))
	for _, k := range order {
		if b := byKey[k]; len(b.rows) > 0 {
			out = append(out, *b)
		}
	}
	if len(out) == 0 {
		g.cancel()
	}
	return out
}

func (g *renewalGroup) execute() (map[renewalBucketKey]renewalBucketReply, error) {
	d := g.e.db
	var byBucket map[renewalBucketKey]renewalBucketReply
	err := d.retryRemoteReturning(g.ctx, func() (bool, bool, error) {
		var release func()
		var err error
		if g.waiter != nil {
			p := g.waiter
			g.waiter = nil
			release, err = d.writer.await(g.ctx, p)
		} else {
			// Safe retries rejoin the renew FIFO at its tail and count another
			// grant against the unchanged fairness limit.
			release, err = d.writer.acquire(g.ctx)
		}
		if err != nil {
			return false, false, err
		}
		defer release()
		conn, err := d.sql.Conn(g.ctx)
		if err != nil {
			return false, false, err
		}
		defer conn.Close()

		buckets := g.liveBuckets()
		if err := g.ctx.Err(); err != nil {
			return false, false, err
		}
		if len(buckets) == 0 {
			return false, false, nil
		}

		// Single queue: preserve the original single-statement execute path.
		if len(buckets) == 1 {
			b := buckets[0]
			var issued, queried bool
			deadlines, qErr := g.e.renewBatchStatement(g.ctx, b.queue, b.config, b.rows,
				func(ctx context.Context, _ string, args func() []any, scan func(*sql.Rows) error) error {
					fresh := args()
					recheck := g.liveBuckets()
					if err := ctx.Err(); err != nil {
						return err
					}
					if len(recheck) == 0 {
						return context.Canceled
					}
					// If only one bucket remains, refresh its row slice.
					rows := b.rows
					for _, rb := range recheck {
						if rb.key == b.key {
							rows = rb.rows
							break
						}
					}
					query := renewalSQL(len(rows))
					fresh = append(fresh[:3:3], pairArgs(b.queue, rows)...)
					var queryErr error
					issued, queried, queryErr = remoteReturningOnConn(ctx, conn, query, func() []any { return fresh }, scan)
					return queryErr
				})
			if qErr == nil {
				byBucket = map[renewalBucketKey]renewalBucketReply{
					b.key: {deadlines: deadlines},
				}
			}
			return issued, queried, qErr
		}

		// Multi-queue: pipeline one set-based UPDATE ... RETURNING per distinct
		// queue inside a single Hrana /v2/pipeline HTTP round trip.
		now := g.e.now()
		buckets = g.liveBuckets()
		if err := g.ctx.Err(); err != nil {
			return false, false, err
		}
		if len(buckets) == 0 {
			return false, false, nil
		}
		stmts := make([]libsqlcompat.PipelineStmt, len(buckets))
		for i, b := range buckets {
			args := append([]any{queueLockUntil(b.config, now), now, now}, pairArgs(b.queue, b.rows)...)
			stmts[i] = libsqlcompat.PipelineStmt{
				SQL:      renewalSQL(len(b.rows)),
				Args:     args,
				WantRows: true,
			}
		}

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
			byBucket = make(map[renewalBucketKey]renewalBucketReply, len(buckets))
			for _, b := range buckets {
				byBucket[b.key] = renewalBucketReply{retryDirect: true}
			}
			return false, false, nil
		}
		if rawErr != nil {
			return true, false, rawErr
		}
		if len(stepResults) != len(buckets) {
			return true, true, fmt.Errorf("mqlite: renewal pipeline returned %d results for %d queues", len(stepResults), len(buckets))
		}

		afterNow := g.e.now() // AFTER EOF: judge each renewed lease against current clock
		resMap := make(map[renewalBucketKey]renewalBucketReply, len(buckets))
		allRetryableBusy := true
		var firstBusyErr error
		for i, b := range buckets {
			sr := stepResults[i]
			if sr.Err != nil {
				if d.retryableWrite(sr.Err) {
					if firstBusyErr == nil {
						firstBusyErr = sr.Err
					}
					resMap[b.key] = renewalBucketReply{retryDirect: true}
				} else {
					allRetryableBusy = false
					errOut := sr.Err
					if remoteWriteMayHaveCommitted(sr.Err) {
						errOut = unknownRemoteWrite(sr.Err)
					}
					resMap[b.key] = renewalBucketReply{err: errOut}
				}
				continue
			}
			allRetryableBusy = false
			deadlines := make(map[string]int64, len(sr.Rows))
			var shapeErr error
			for _, row := range sr.Rows {
				if len(row) != 3 {
					shapeErr = unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined renewal row width %d", len(row)))
					break
				}
				id, idOK := row[0].(int64)
				tok, tokOK := pipelineRowQueueName(row[1])
				until, untilOK := row[2].(int64)
				if !idOK || id <= 0 || !tokOK || tok == "" || !untilOK {
					shapeErr = unknownRemoteWrite(fmt.Errorf("mqlite: invalid pipelined renewal row values"))
					break
				}
				if until > afterNow {
					deadlines[settleKey(id, tok)] = until
				}
			}
			if shapeErr != nil {
				resMap[b.key] = renewalBucketReply{err: shapeErr}
			} else {
				resMap[b.key] = renewalBucketReply{deadlines: deadlines}
			}
		}
		if allRetryableBusy && firstBusyErr != nil {
			return true, false, firstBusyErr
		}
		byBucket = resMap
		return true, true, nil
	})
	return byBucket, err
}

func (g *renewalGroup) run() {
	reply := renewalReply{err: fmt.Errorf("%w: renewal worker exited before completion", ErrOutcomeUnknown)}
	returned := false
	defer func() { g.finish(reply) }()
	// Relay, rather than swallow, a driver/clock panic to waiting callers. The
	// nested defer distinguishes Goexit (which never resumes here) from panic,
	// including panic(nil). All paths still finish the real SQL/Close owner.
	func() {
		defer func() {
			if !returned {
				reply.panic = recover()
			}
		}()
		reply.byBucket, reply.err = g.execute()
		returned = true
	}()
	if !returned {
		reply.panicking = true
	}
}

func (g *renewalGroup) finish(reply renewalReply) {
	d := g.e.db
	w := &d.writer
	w.mu.Lock()
	// beforeRemoteAttempt can reject an already-canceled group before the
	// first closure consumes its ticket. A pending or racing grant must not
	// survive this owner and strand the single writer.
	if p := g.waiter; p != nil {
		w.removeWaiterLocked(p)
		if p.granted {
			w.releaseLocked()
		}
		g.waiter = nil
	}
	g.sealed, g.completed, g.reply = true, true, reply
	w.renewGroups--
	listeners := false
	for _, m := range g.members {
		listeners = listeners || m.active
		close(m.done)
	}
	w.mu.Unlock()
	g.cancel()
	d.inFlight.Done()
	if reply.panicking && !listeners {
		panic(reply.panic) // no caller remains to propagate the original panic
	}
}
