package engine

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
)

// remoteWriter serializes this owner's remote write attempts before they occupy
// SQL connections. The provider pool remains available to ordinary reads.
// Four FIFO priority tiers keep lease renewals and settlements ahead of
// ordinary foreground writes, and foreground writes ahead of periodic
// background maintenance, each with bounded bursts so no tier can starve.
// Active SQL cannot be preempted.
type remoteWriter struct {
	mu            sync.Mutex
	closed        bool
	held          bool
	urgentBurst   int
	renewBurst    int
	normalBurst   int
	maxWaiters    int // 0 -> defaultMaxRemoteWriteWaiters
	waiters       int // invariant: renew.Len() + urgent.Len() + normal.Len() + background.Len()
	normal        list.List
	urgent        list.List
	renew         list.List
	background    list.List
	renewGroups   int // bounded short-lived owners of pending coalesced renewals
	sendGroups    int // bounded short-lived owners of pending pipelined fast sends
	settleGroups  int // bounded short-lived owners of pending pipelined urgent settlements
	receiveGroups int // bounded short-lived owners of pending pipelined receives
}

const (
	maxLeaseWriteBurst           = 4
	maxNormalWriteBurst          = 8
	defaultMaxRemoteWriteWaiters = 1024
)

type remoteWriteWaiter struct {
	ready   chan struct{}
	queue   *list.List
	element *list.Element
	granted bool
	renewal *renewalGroup // nil for ordinary caller-owned attempts
	send    *sendGroup    // nil for non-pipelined writes
	settle  *settleGroup  // nil for non-pipelined settlements
	receive *receiveGroup // nil for non-pipelined receives
}

type leaseWritePriorityKey struct{}
type renewWritePriorityKey struct{}

func leaseWriteContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, leaseWritePriorityKey{}, true)
}

func (e *Engine) leaseWriteContext(ctx context.Context) context.Context {
	if !e.db.remote {
		return ctx
	}
	return leaseWriteContext(ctx)
}

func renewWriteContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, renewWritePriorityKey{}, true)
}

func (e *Engine) renewWriteContext(ctx context.Context) context.Context {
	if !e.db.remote {
		return ctx
	}
	return renewWriteContext(ctx)
}

func (w *remoteWriter) waiterLimitLocked() int {
	if w.maxWaiters > 0 {
		return w.maxWaiters
	}
	return defaultMaxRemoteWriteWaiters
}

func (w *remoteWriter) pushWaiterLocked(q *list.List, p *remoteWriteWaiter) {
	p.queue = q
	p.element = q.PushBack(p)
	w.waiters++
}

func (w *remoteWriter) removeWaiterLocked(p *remoteWriteWaiter) {
	if p.element != nil {
		p.queue.Remove(p.element)
		p.element = nil
		w.waiters--
	}
}

func (w *remoteWriter) acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil, ErrClosed
	}
	renewal, _ := ctx.Value(renewWritePriorityKey{}).(bool)
	urgent, _ := ctx.Value(leaseWritePriorityKey{}).(bool)
	maintenance := ctx.Value(maintenanceContextKey{}) != nil
	if !w.held && w.waiters == 0 {
		w.held = true
		// A new contention period starts without inherited priority debt.
		w.urgentBurst = 0
		w.renewBurst = 0
		w.normalBurst = 0
		switch {
		case renewal:
			// Count this grant too if lower-priority work arrives while it runs.
			w.renewBurst = 1
		case urgent:
			w.urgentBurst = 1
		case !maintenance:
			w.normalBurst = 1
		}
		w.mu.Unlock()
		return w.releaseFunc(), nil
	}
	if limit := w.waiterLimitLocked(); w.waiters >= limit {
		w.mu.Unlock()
		return nil, fmt.Errorf("%w: remote write admission queue full (%d waiters)", ErrUnavailable, limit)
	}
	q := &w.normal
	switch {
	case renewal:
		q = &w.renew
	case urgent:
		q = &w.urgent
	case maintenance:
		q = &w.background
	}
	p := &remoteWriteWaiter{ready: make(chan struct{})}
	w.pushWaiterLocked(q, p)
	w.mu.Unlock()
	return w.await(ctx, p)
}

func (w *remoteWriter) await(ctx context.Context, p *remoteWriteWaiter) (func(), error) {
	select {
	case <-p.ready:
	case <-ctx.Done():
	}
	w.mu.Lock()
	// Cancellation can race a grant. If the grant won, return that permit
	// before reporting cancellation; no SQL connection has been acquired yet.
	if err := ctx.Err(); err != nil {
		w.removeWaiterLocked(p)
		if p.granted {
			w.releaseLocked()
		}
		w.mu.Unlock()
		return nil, err
	}
	if w.closed {
		if p.granted {
			w.releaseLocked()
		}
		w.mu.Unlock()
		return nil, ErrClosed
	}
	granted := p.granted
	w.mu.Unlock()
	if !granted {
		// ready is closed only by a grant or Close.
		return nil, ErrClosed
	}
	return w.releaseFunc(), nil
}

func (w *remoteWriter) releaseFunc() func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.releaseLocked()
		})
	}
}

func (w *remoteWriter) releaseLocked() {
	w.held = false
	if w.closed {
		return
	}
	lowerThanRenew := w.urgent.Len() + w.normal.Len() + w.background.Len()
	lowerThanUrgent := w.normal.Len() + w.background.Len()
	var q *list.List
	switch {
	case w.renew.Len() > 0 && (lowerThanRenew == 0 || w.renewBurst < maxLeaseWriteBurst):
		q = &w.renew
		if w.renewBurst < maxLeaseWriteBurst {
			w.renewBurst++
		}
	case w.urgent.Len() > 0 && (lowerThanUrgent == 0 || w.urgentBurst < maxLeaseWriteBurst):
		q = &w.urgent
		w.renewBurst = 0
		if w.urgentBurst < maxLeaseWriteBurst {
			w.urgentBurst++
		}
	case w.normal.Len() > 0 && (w.background.Len() == 0 || w.normalBurst < maxNormalWriteBurst):
		q = &w.normal
		w.renewBurst = 0
		w.urgentBurst = 0
		if w.normalBurst < maxNormalWriteBurst {
			w.normalBurst++
		}
	case w.background.Len() > 0:
		q = &w.background
		w.renewBurst = 0
		w.urgentBurst = 0
		w.normalBurst = 0
	default:
		w.renewBurst = 0
		w.urgentBurst = 0
		w.normalBurst = 0
		return
	}
	p := q.Front().Value.(*remoteWriteWaiter)
	w.removeWaiterLocked(p)
	p.granted = true
	if p.renewal != nil {
		p.renewal.sealed = true // membership cannot grow after this grant
	}
	if p.send != nil {
		p.send.sealed = true // membership cannot grow after this grant
	}
	w.held = true
	close(p.ready)
}

func (w *remoteWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	for _, q := range []*list.List{&w.normal, &w.urgent, &w.renew, &w.background} {
		for q.Len() > 0 {
			p := q.Front().Value.(*remoteWriteWaiter)
			w.removeWaiterLocked(p)
			close(p.ready)
		}
	}
}

// remoteExecAttempt holds admission until the issued statement and its SQL
// lease have finished. A false issued result is a definite pre-SQL failure.
func (d *db) remoteExecAttempt(ctx context.Context, query string, buildArgs func() []any) (result sql.Result, err error, issued bool) {
	release, err := d.writer.acquire(ctx)
	if err != nil {
		return nil, err, false
	}
	defer release()
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return nil, err, false
	}
	defer conn.Close()
	args := buildArgs()
	if err := checkCtx(ctx); err != nil {
		return nil, err, false
	}
	result, err = conn.ExecContext(ctx, query, args...)
	return result, err, true
}

// remoteReturningAttempt distinguishes pool/admission, Query, and row-reading
// failures so the existing no-replay contract for an issued RETURNING write is
// retained. Time-sensitive arguments are built only after both waits finish.
func (d *db) remoteReturningAttempt(ctx context.Context, query string, buildArgs func() []any, scan func(*sql.Rows) error) (issued, queried bool, err error) {
	release, err := d.writer.acquire(ctx)
	if err != nil {
		return false, false, err
	}
	defer release()
	conn, err := d.sql.Conn(ctx)
	if err != nil {
		return false, false, err
	}
	defer conn.Close()
	return remoteReturningOnConn(ctx, conn, query, buildArgs, scan)
}

// remoteReturningOnConn is shared by ordinary and coalesced renewals. Its
// caller retains the write permit and SQL lease through rows close and EOF.
func remoteReturningOnConn(ctx context.Context, conn *sql.Conn, query string, buildArgs func() []any, scan func(*sql.Rows) error) (issued, queried bool, err error) {
	args := buildArgs()
	if err := checkCtx(ctx); err != nil {
		return false, false, err
	}
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return true, false, err
	}
	defer rows.Close()
	err = scan(rows)
	if err == nil {
		err = rows.Err()
	}
	closeErr := rows.Close()
	if err == nil {
		err = closeErr
	}
	return true, true, err
}

// preAcquiredRemoteWrite holds an already-claimed remoteWriter permit and
// db.inFlight registration acquired atomically when an idle writer enters the
// fast send path, eliminating the TOCTOU window where simultaneous burst
// callers could all observe an idle writer and bypass sendGroup coalescing.
type preAcquiredRemoteWrite struct {
	releaseOnce sync.Once
	doneOnce    sync.Once
	releaseFn   func()
	inFlight    *sync.WaitGroup
}

func (p *preAcquiredRemoteWrite) releasePermit() {
	if p == nil {
		return
	}
	p.releaseOnce.Do(func() {
		if p.releaseFn != nil {
			p.releaseFn()
		}
	})
}

func (p *preAcquiredRemoteWrite) finish() {
	if p == nil {
		return
	}
	p.releasePermit()
	p.doneOnce.Do(func() {
		if p.inFlight != nil {
			p.inFlight.Done()
		}
	})
}

func (d *db) remoteReturningWrite(ctx context.Context, query string, buildArgs func() []any, scan func(*sql.Rows) error) error {
	if !d.enter() {
		return ErrClosed
	}
	defer d.inFlight.Done()
	return d.retryRemoteReturning(ctx, func() (bool, bool, error) {
		return d.remoteReturningAttempt(ctx, query, buildArgs, scan)
	})
}

func (d *db) remoteReturningWriteWithPermit(ctx context.Context, permit *preAcquiredRemoteWrite, query string, buildArgs func() []any, scan func(*sql.Rows) error) error {
	if permit == nil {
		return d.remoteReturningWrite(ctx, query, buildArgs, scan)
	}
	defer permit.finish()
	firstAttempt := true
	return d.retryRemoteReturning(ctx, func() (bool, bool, error) {
		if firstAttempt {
			firstAttempt = false
			defer permit.releasePermit()
			conn, err := d.sql.Conn(ctx)
			if err != nil {
				return false, false, err
			}
			defer conn.Close()
			return remoteReturningOnConn(ctx, conn, query, buildArgs, scan)
		}
		return d.remoteReturningAttempt(ctx, query, buildArgs, scan)
	})
}

// remoteRetryBudget optionally bounds remote retry loops and pre-execution
// waits (backoff sleep, writer permit queue, SQL conn pool, and read-only
// probes) when subsequent chunks of a multi-chunk ReceiveDeferred already hold
// live leases from an earlier committed chunk. It is NEVER used to cancel an
// in-flight write ExecuteIndependentPipeline so an already-sent write is never
// turned into ErrOutcomeUnknown.
type remoteRetryBudget struct {
	now      func() int64
	stopAtMs int64
}

type remoteRetryBudgetKey struct{}

var errRetryBudgetExhausted = fmt.Errorf("%w: remote retry lease budget exhausted before attempt", ErrUnavailable)

func (b *remoteRetryBudget) remainingMs() int64 {
	if b == nil {
		return 0
	}
	return b.stopAtMs - b.now()
}

func (b *remoteRetryBudget) exhausted(estimatedNextMs int64) bool {
	if b == nil {
		return false
	}
	return b.now()+estimatedNextMs >= b.stopAtMs
}

// checkExhausted prioritizes the caller's exact context error over the internal
// retry lease budget so cancellation is never masked as ErrUnavailable.
func (b *remoteRetryBudget) checkExhausted(parent context.Context, estimatedNextMs int64) error {
	if err := checkCtx(parent); err != nil {
		return err
	}
	if b.exhausted(estimatedNextMs) {
		return errRetryBudgetExhausted
	}
	return nil
}

// waitCtx derives a deadline-bounded context for pre-execution waits and
// side-effect-free read-only probes. Never pass this to an in-flight write.
func (b *remoteRetryBudget) waitCtx(parent context.Context) (context.Context, context.CancelFunc, error) {
	if b == nil {
		return parent, func() {}, nil
	}
	if err := checkCtx(parent); err != nil {
		return parent, func() {}, err
	}
	rem := b.remainingMs()
	if rem <= 0 {
		return parent, func() {}, errRetryBudgetExhausted
	}
	wctx, cancel := context.WithTimeout(parent, time.Duration(rem)*time.Millisecond)
	return wctx, cancel, nil
}

// classifyWaitErr distinguishes caller cancellation from retry-budget timeout
// when a wait or read-only probe returns an error under waitCtx(parent).
func (b *remoteRetryBudget) classifyWaitErr(parent context.Context, err error) error {
	if err == nil {
		return nil
	}
	if parentErr := checkCtx(parent); parentErr != nil {
		return parentErr
	}
	if b != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errRetryBudgetExhausted) || b.exhausted(0)) {
		return errRetryBudgetExhausted
	}
	return err
}

func remoteRetryBudgetErr(lastRetryErr error) error {
	if lastRetryErr != nil {
		if wrapped := wrapExhaustedBusy(lastRetryErr); errors.Is(wrapped, ErrUnavailable) {
			return wrapped
		}
		return fmt.Errorf("%w: %w", errRetryBudgetExhausted, lastRetryErr)
	}
	return errRetryBudgetExhausted
}

func withRemoteRetryBudget(ctx context.Context, now func() int64, stopAtMs int64) context.Context {
	return context.WithValue(ctx, remoteRetryBudgetKey{}, &remoteRetryBudget{
		now:      now,
		stopAtMs: stopAtMs,
	})
}

func remoteRetryBudgetFromContext(ctx context.Context) *remoteRetryBudget {
	b, _ := ctx.Value(remoteRetryBudgetKey{}).(*remoteRetryBudget)
	return b
}

// remotePipelineWriteWithPermit executes one independent Hrana statement or
// transactional batch in a single HTTP round trip using ExecuteIndependentPipeline.
// buildStmt runs after acquiring the writer permit and SQL lease on every attempt
// so timestamps stay fresh across retries. Returning handled=false with err=nil
// signals a safe pre-SQL fallback to the caller's transactional path.
func (d *db) remotePipelineWriteWithPermit(ctx context.Context, permit *preAcquiredRemoteWrite, buildStmt func() (libsqlcompat.PipelineStmt, bool)) (libsqlcompat.PipelineStepResult, bool, error) {
	if permit == nil {
		if !d.enter() {
			return libsqlcompat.PipelineStepResult{}, true, ErrClosed
		}
		defer d.inFlight.Done()
	} else {
		defer permit.finish()
	}

	var out libsqlcompat.PipelineStepResult
	handled := true
	firstAttempt := true
	budget := remoteRetryBudgetFromContext(ctx)
	err := d.retryRemoteReturning(ctx, func() (bool, bool, error) {
		var release func()
		if permit != nil && firstAttempt {
			firstAttempt = false
			release = permit.releasePermit
		} else {
			firstAttempt = false
			wctx, cancel, berr := budget.waitCtx(ctx)
			if berr != nil {
				return false, false, berr
			}
			var err error
			release, err = d.writer.acquire(wctx)
			cancel()
			if err != nil {
				return false, false, budget.classifyWaitErr(ctx, err)
			}
		}
		defer release()

		if berr := budget.checkExhausted(ctx, 0); berr != nil {
			return false, false, berr
		}

		cctx, cancelConn, berr := budget.waitCtx(ctx)
		if berr != nil {
			return false, false, berr
		}
		conn, err := d.sql.Conn(cctx)
		cancelConn()
		if err != nil {
			return false, false, budget.classifyWaitErr(ctx, err)
		}
		defer conn.Close()

		stmt, ok := buildStmt()
		if !ok {
			handled = false
			return false, false, nil
		}
		if berr := budget.checkExhausted(ctx, 0); berr != nil {
			return false, false, berr
		}

		// Always execute the in-flight HTTP write under the caller's original
		// ctx (never waitCtx) so a budget deadline cannot cancel a write that
		// may already have committed on the remote database.
		var stepResults []libsqlcompat.PipelineStepResult
		rawErr := conn.Raw(func(driverConn any) error {
			exec, ok := driverConn.(libsqlcompat.PipelineExecutor)
			if !ok {
				return errSendPipelineUnsupported
			}
			var execErr error
			stepResults, execErr = exec.ExecuteIndependentPipeline(ctx, []libsqlcompat.PipelineStmt{stmt})
			return execErr
		})
		if errors.Is(rawErr, errSendPipelineUnsupported) {
			handled = false
			return false, false, nil
		}
		if rawErr != nil {
			return true, false, rawErr
		}
		if len(stepResults) != 1 {
			return true, true, fmt.Errorf("mqlite: pipeline returned %d results for 1 statement", len(stepResults))
		}
		if stepResults[0].Err != nil {
			return true, false, stepResults[0].Err
		}
		out = stepResults[0]
		return true, true, nil
	})
	if !handled {
		return libsqlcompat.PipelineStepResult{}, false, nil
	}
	return out, true, err
}

// remotePipelineRead runs one read-only statement via ExecuteIndependentPipeline
// on the remote read pool (zero writer admission) with an inline stream close,
// avoiding a second detached close POST per read probe. Obeys the same unified
// remoteRetryBudget (if attached to ctx) across backoff, pool wait, and retries.
func (d *db) remotePipelineRead(ctx context.Context, buildStmt func() libsqlcompat.PipelineStmt) (libsqlcompat.PipelineStepResult, bool, error) {
	if !d.isRemoteHTTP() {
		return libsqlcompat.PipelineStepResult{}, false, nil
	}
	if !d.enter() {
		return libsqlcompat.PipelineStepResult{}, true, ErrClosed
	}
	defer d.inFlight.Done()

	budget := remoteRetryBudgetFromContext(ctx)
	var (
		err           error
		lastRetryErr  error
		lastAttemptMs int64
	)
	for i := 0; i < d.attempts(); i++ {
		if i > 0 {
			if berr := budget.checkExhausted(ctx, lastAttemptMs); berr != nil {
				if errors.Is(berr, errRetryBudgetExhausted) {
					return libsqlcompat.PipelineStepResult{}, true, remoteRetryBudgetErr(lastRetryErr)
				}
				return libsqlcompat.PipelineStepResult{}, true, berr
			}
		}
		if err = d.beforeRemoteAttempt(ctx, i); err != nil {
			if errors.Is(err, errRetryBudgetExhausted) {
				return libsqlcompat.PipelineStepResult{}, true, remoteRetryBudgetErr(lastRetryErr)
			}
			return libsqlcompat.PipelineStepResult{}, true, err
		}
		if i > 0 {
			if berr := budget.checkExhausted(ctx, lastAttemptMs); berr != nil {
				if errors.Is(berr, errRetryBudgetExhausted) {
					return libsqlcompat.PipelineStepResult{}, true, remoteRetryBudgetErr(lastRetryErr)
				}
				return libsqlcompat.PipelineStepResult{}, true, berr
			}
		}
		var startMs int64
		if budget != nil {
			startMs = budget.now()
		}
		rctx, cancelRead, berr := budget.waitCtx(ctx)
		if berr != nil {
			if errors.Is(berr, errRetryBudgetExhausted) {
				return libsqlcompat.PipelineStepResult{}, true, remoteRetryBudgetErr(lastRetryErr)
			}
			return libsqlcompat.PipelineStepResult{}, true, berr
		}
		conn, cerr := d.sql.Conn(rctx)
		if cerr != nil {
			cancelRead()
			cerr = budget.classifyWaitErr(ctx, cerr)
			if errors.Is(cerr, errRetryBudgetExhausted) {
				return libsqlcompat.PipelineStepResult{}, true, remoteRetryBudgetErr(lastRetryErr)
			}
			if ctxErr := checkCtx(ctx); ctxErr != nil {
				return libsqlcompat.PipelineStepResult{}, true, ctxErr
			}
			if d.retryable(cerr) {
				err = cerr
				lastRetryErr = cerr
				continue
			}
			return libsqlcompat.PipelineStepResult{}, true, cerr
		}
		stmt := buildStmt()
		if ctxErr := checkCtx(ctx); ctxErr != nil {
			cancelRead()
			_ = conn.Close()
			return libsqlcompat.PipelineStepResult{}, true, ctxErr
		}
		var stepResults []libsqlcompat.PipelineStepResult
		rawErr := conn.Raw(func(driverConn any) error {
			exec, ok := driverConn.(libsqlcompat.PipelineExecutor)
			if !ok {
				return errSendPipelineUnsupported
			}
			var execErr error
			stepResults, execErr = exec.ExecuteIndependentPipeline(rctx, []libsqlcompat.PipelineStmt{stmt})
			return execErr
		})
		cancelRead()
		_ = conn.Close()
		if budget != nil {
			if dur := budget.now() - startMs; dur > 0 {
				lastAttemptMs = dur
			}
		}
		if errors.Is(rawErr, errSendPipelineUnsupported) {
			return libsqlcompat.PipelineStepResult{}, false, nil
		}
		if rawErr != nil {
			rawErr = budget.classifyWaitErr(ctx, rawErr)
			if errors.Is(rawErr, errRetryBudgetExhausted) {
				return libsqlcompat.PipelineStepResult{}, true, remoteRetryBudgetErr(lastRetryErr)
			}
			if ctxErr := checkCtx(ctx); ctxErr != nil {
				return libsqlcompat.PipelineStepResult{}, true, ctxErr
			}
			if d.retryable(rawErr) {
				err = rawErr
				lastRetryErr = rawErr
				continue
			}
			return libsqlcompat.PipelineStepResult{}, true, rawErr
		}
		if len(stepResults) != 1 {
			return libsqlcompat.PipelineStepResult{}, true, fmt.Errorf("mqlite: read pipeline returned %d results for 1 statement", len(stepResults))
		}
		if stepResults[0].Err != nil {
			if d.retryable(stepResults[0].Err) {
				if ctxErr := checkCtx(ctx); ctxErr != nil {
					return libsqlcompat.PipelineStepResult{}, true, ctxErr
				}
				err = stepResults[0].Err
				lastRetryErr = stepResults[0].Err
				continue
			}
			return libsqlcompat.PipelineStepResult{}, true, stepResults[0].Err
		}
		return stepResults[0], true, nil
	}
	return libsqlcompat.PipelineStepResult{}, true, wrapExhaustedBusy(err)
}

// The caller has already registered the operation's Close owner. Every retry
// ends its real SQL lease and permit before backing off and joining the FIFO
// again. Coalescing does not authorize any additional write replay.
func (d *db) retryRemoteReturning(ctx context.Context, attempt func() (issued, queried bool, err error)) error {
	budget := remoteRetryBudgetFromContext(ctx)
	var (
		err           error
		lastRetryErr  error
		lastAttemptMs int64
	)
	for i := 0; i < d.attempts(); i++ {
		if i > 0 {
			if berr := budget.checkExhausted(ctx, lastAttemptMs); berr != nil {
				if errors.Is(berr, errRetryBudgetExhausted) {
					return remoteRetryBudgetErr(lastRetryErr)
				}
				return berr
			}
		}
		if err = d.beforeRemoteAttempt(ctx, i); err != nil {
			if errors.Is(err, errRetryBudgetExhausted) {
				return remoteRetryBudgetErr(lastRetryErr)
			}
			return err
		}
		if i > 0 {
			if berr := budget.checkExhausted(ctx, lastAttemptMs); berr != nil {
				if errors.Is(berr, errRetryBudgetExhausted) {
					return remoteRetryBudgetErr(lastRetryErr)
				}
				return berr
			}
		}
		var startMs int64
		if budget != nil {
			startMs = budget.now()
		}
		var issued, queried bool
		issued, queried, err = attempt()
		if budget != nil {
			if dur := budget.now() - startMs; dur > 0 {
				lastAttemptMs = dur
			}
		}
		if !issued {
			if errors.Is(err, errRetryBudgetExhausted) {
				return remoteRetryBudgetErr(lastRetryErr)
			}
			if ctxErr := checkCtx(ctx); ctxErr != nil {
				return ctxErr
			}
			if d.retryable(err) {
				lastRetryErr = err
				continue
			}
			return err
		}
		if !queried {
			if d.retryableWrite(err) {
				if ctxErr := checkCtx(ctx); ctxErr != nil {
					return ctxErr
				}
				lastRetryErr = err
				if i+1 < d.attempts() {
					continue
				}
				return wrapExhaustedBusy(err)
			}
			if remoteWriteMayHaveCommitted(err) {
				return unknownRemoteWrite(err)
			}
			return err
		}
		if err != nil {
			return unknownRemoteWrite(err)
		}
		return nil
	}
	return wrapExhaustedBusy(err)
}

// The permit covers exactly one transaction attempt, through driver Commit or
// Rollback and SQL-lease return. The outer retry loop backs off without it.
func (e *Engine) remoteTransactionAttempt(ctx context.Context, fn func(context.Context, *txn) error, readOnly bool) (ferr, cerr error, commitNotStarted bool, beginErr error) {
	budget := remoteRetryBudgetFromContext(ctx)
	if !readOnly {
		wctx, cancelW, berr := budget.waitCtx(ctx)
		if berr != nil {
			return nil, nil, false, berr
		}
		release, err := e.db.writer.acquire(wctx)
		cancelW()
		if err != nil {
			return nil, nil, false, budget.classifyWaitErr(ctx, err)
		}
		defer release()
	}
	if berr := budget.checkExhausted(ctx, 0); berr != nil {
		return nil, nil, false, berr
	}
	observationEpoch := e.observationEpoch()
	cctx, cancelC, berr := budget.waitCtx(ctx)
	if berr != nil {
		return nil, nil, false, berr
	}
	conn, err := e.db.sql.Conn(cctx)
	cancelC()
	if err != nil {
		return nil, nil, false, budget.classifyWaitErr(ctx, err)
	}
	// Cancellation can make database/sql's background rollback mark Tx done
	// before the driver finishes. Rollback then returns ErrTxDone immediately;
	// Conn.Close is the barrier that waits for the transaction's SQL lease.
	defer conn.Close()
	if berr := budget.checkExhausted(ctx, 0); berr != nil {
		return nil, nil, false, berr
	}
	// BeginTx, fn, and Commit always use the caller's original ctx (never waitCtx)
	// so an internal lease budget can never cancel an in-flight transaction or commit.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, false, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := checkCtx(ctx); err != nil {
		return nil, nil, false, err
	}
	attempt := &txn{tx: tx, caller: ctx, exec: e.db.stmtCtx(ctx), observationEpoch: observationEpoch}
	if ferr = fn(e.db.stmtCtx(ctx), attempt); ferr != nil {
		return ferr, nil, false, nil
	}
	if readOnly {
		// Read-only snapshots publish no topology or event mutations, so they
		// never block on the write commit sequencer.
		if err := checkCtx(attempt.caller); err != nil {
			return nil, err, true, nil
		}
		if err := attempt.tx.Commit(); err != nil {
			var notStarted *remoteCommitNotStartedError
			if errors.As(err, &notStarted) {
				return nil, notStarted.cause, true, nil
			}
			return nil, err, false, nil
		}
		return nil, nil, false, nil
	}
	cerr, commitNotStarted = e.commitAttempt(attempt)
	return nil, cerr, commitNotStarted, nil
}
