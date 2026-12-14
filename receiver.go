package mqlite

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/mqlitehq/mqlite/engine"
)

// newAttemptID returns a random idempotency key for one receive round (§17.1).
func newAttemptID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

const (
	receiveBackoffBase = 500 * time.Millisecond
	receiveBackoffMax  = 3 * time.Second
	// A server or intermediary may advertise a much longer Retry-After than a
	// long-lived consumer can safely honor without another liveness probe. Keep
	// server pacing distinct from the generated reconnect cap, but bound one
	// managed Receive wait so a stale or hostile hint cannot park the Receiver.
	receiveRetryAfterMax = 60 * time.Second
	renewRetryBase       = 50 * time.Millisecond
	renewRetryMax        = 500 * time.Millisecond
	settleRetryBase      = 50 * time.Millisecond
	settleRetryMax       = 500 * time.Millisecond
	settleTimeout        = 30 * time.Second
	settleAttemptTimeout = settleTimeout / 2
	renewFallbackLease   = 20 * time.Second
	replayLeaseSafety    = 10 * time.Millisecond
	renewMinimumDelay    = 50 * time.Millisecond
	renewRTTMargin       = 10 * time.Millisecond
	degradedClockError   = "mqlite: broker time headers unavailable; lease scheduling is using degraded clock mode"
	// Without broker time or a relative lease duration, a successful renewal
	// whose absolute deadline is unusable locally cannot reveal its true
	// remaining lifetime. Probe at a conservative bounded cadence, but give the
	// request a separate cross-zone-safe watchdog instead of making cadence the
	// network timeout. New brokers provide server time so this is only a legacy
	// fallback.
	renewUntrustedDelay           = 250 * time.Millisecond
	renewDefaultAttemptTimeout    = time.Second
	renewMaxInitialAttemptTimeout = 5 * time.Second
)

// deadlineRenewer is an optional managed-Receiver extension. A source that can
// return the deadline actually committed by Renew lets the next heartbeat use
// fresh lease state without racing a write to Message.LockedUntil. Sources that
// only implement the legacy settler continue to work with a conservative local
// lease estimate.
type renewalLease struct {
	deadline         time.Time
	requestStarted   time.Time
	responseRTT      time.Duration
	coarseClock      bool
	clockUnavailable bool
}

type deadlineRenewer interface {
	renewDeadline(context.Context, string, int64, string) (renewalLease, error)
}

// initialBatchRenewer is internal so existing custom receive sources retain the
// single-message renewal contract. A broker batch is still one fenced write.
type initialBatchRenewer interface {
	renewInitialBatch(context.Context, string, []*Message) ([]initialRenewalResult, error)
}

type initialRenewalResult struct {
	lease      renewalLease
	err        error
	attemptErr error
}

type initialRenewalPlan struct {
	attemptDeadline time.Time
	result          *initialRenewalResult
	previous        <-chan struct{}
	done            chan struct{}
	once            sync.Once
}

func (p *initialRenewalPlan) release() {
	if p != nil && p.done != nil {
		p.once.Do(func() { close(p.done) })
	}
}

func (p *initialRenewalPlan) wait(ctx context.Context) bool {
	if p == nil || p.previous == nil {
		return ctx.Err() == nil
	}
	select {
	case <-p.previous:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

func exponentialBackoff(base, max time.Duration, step int) time.Duration {
	d := base
	for i := 0; i < step && d < max; i++ {
		if d > max/2 {
			return max
		}
		d *= 2
	}
	if d > max {
		return max
	}
	return d
}

// jitterDuration spreads retries across an 80-120% window. crypto/rand avoids
// giving every process the same sequence after a simultaneous broker restart.
func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	var b [1]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	percent := int64(80) + int64(b[0])*40/255
	return time.Duration(int64(d) * percent / 100)
}

// equalJitterDuration spreads a managed Receive retry across the upper half of
// its exponential window. Unlike the older symmetric jitter used by renew and
// settlement, it can never extend the generated delay beyond the configured
// cap. A broker Retry-After hint is applied separately with its own cap.
func equalJitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	half := d / 2
	span := d - half
	var b [1]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	return half + time.Duration(int64(span)*int64(b[0])/255)
}

func waitContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return false
		default:
			return true
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// waitRenewal stops an idle heartbeat at an RPC boundary without canceling
// an already issued request. The request keeps its original ownership watchdog.
func waitRenewal(ctx context.Context, stop <-chan struct{}, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	default:
	}
	if delay <= 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

type receiverConfig struct {
	autoRenew   bool
	concurrency int
	prefetch    int
	onError     func(error)
}

// ReceiverOption configures a Receiver.
type ReceiverOption func(*receiverConfig)

// WithAutoRenew keeps locks alive with a background heartbeat for long handlers.
// Transient renewal failures are retried while the known lease remains usable. If
// client and broker clocks disagree, a successful broker acknowledgement gates
// dispatch and renewals use a conservative local cadence. Scheduling reserves
// observed network headroom; an exact lease shorter than the minimum safe cadence
// fails closed instead of hot-looping. If the lock is lost or renewal cannot be
// confirmed by its request watchdog, the per-message handler context is canceled
// and that delivery is not settled.
func WithAutoRenew() ReceiverOption { return func(c *receiverConfig) { c.autoRenew = true } }

// WithConcurrency sets the maximum number of handlers executing in parallel.
// Renewal shutdown and settlement may overlap later handlers; the Receiver bounds
// the total claimed deliveries to concurrency plus the effective prefetch.
func WithConcurrency(n int) ReceiverOption { return func(c *receiverConfig) { c.concurrency = n } }

// WithPrefetch caps how many messages are claimed per receive. It is clamped to
// the concurrency: the Receiver never claims more than it has idle handler slots
// for, so a claimed message starts immediately instead of burning its lock behind
// a busy handler (MQLITE-76). Settlement may overlap the next claim; combined
// handler-plus-settlement work is bounded to concurrency plus effective prefetch
// (at most twice the concurrency). Values above concurrency have no extra effect.
func WithPrefetch(n int) ReceiverOption { return func(c *receiverConfig) { c.prefetch = n } }

// WithErrorHandler registers a callback for errors the receive loop would otherwise swallow:
// a transient receive error being retried, a one-time degraded-clock diagnostic, or a
// per-message settle/renew failure (e.g. a lost lock). It is advisory — for logging or
// metrics — is called serially (the Receiver guards
// it, so a plain slice-append or counter is safe), and must not block. A permanent error
// (bad token, denied permission, missing queue) is passed here first and then also
// returned from Run (MQLITE-77).
func WithErrorHandler(fn func(error)) ReceiverOption {
	return func(c *receiverConfig) { c.onError = fn }
}

// Receiver is a stateful receive loop. handler returning nil auto-Completes;
// returning error auto-Abandons (§17.1). Handlers must honor their context:
// cancellation can mean Run is stopping or auto-renew could no longer retain
// that delivery's lock.
type Receiver struct {
	src   receiveSource
	queue string
	cfg   receiverConfig
	// receiveJitter and receiveWait are private timing seams for deterministic
	// retry tests. Renew and settlement deliberately keep their own policies.
	receiveJitter func(time.Duration) time.Duration
	receiveWait   func(context.Context, time.Duration) bool
	settlement    settlementTiming
	errMu         sync.Mutex // serializes onError across the loop, worker, and renew goroutines
	// deadlineRenewUnsupported is learned once from an older broker. Protect only
	// this capability bit; never hold the mutex across a network request.
	renewCapabilityMu        sync.Mutex
	deadlineRenewUnsupported bool
	clockWarningOnce         sync.Once
}

// settlementTiming keeps the confirmation policy private and lets tests advance
// request and retry budgets without sleeping through remote round trips.
type settlementTiming struct {
	totalTimeout   time.Duration
	attemptTimeout time.Duration
	withTimeout    func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	wait           func(context.Context, time.Duration) bool
}

func newReceiver(src receiveSource, queue string, opts []ReceiverOption) *Receiver {
	cfg := receiverConfig{concurrency: 1}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.concurrency < 1 {
		cfg.concurrency = 1
	}
	return &Receiver{
		src:           src,
		queue:         queue,
		cfg:           cfg,
		receiveJitter: equalJitterDuration,
		receiveWait:   waitContext,
		settlement:    settlementTiming{totalTimeout: settleTimeout, attemptTimeout: settleAttemptTimeout, withTimeout: context.WithTimeout, wait: waitContext},
	}
}

// receiveRetryDelay returns the wait before replaying the current Receive
// attempt. The first transient failure adds no client-generated delay so a
// response lost after a committed claim is replayed promptly. Later generated
// delays use equal-jitter exponential backoff capped at three seconds.
// A valid Retry-After from HTTP 429/503 can raise that generated delay, up to
// receiveRetryAfterMax. The boolean reports whether the server hint raised the
// delay, so even a first failure is observable before the Receiver waits.
func (r *Receiver) receiveRetryDelay(failures int, err error) (time.Duration, bool) {
	var delay time.Duration
	if failures > 1 {
		nominal := exponentialBackoff(receiveBackoffBase, receiveBackoffMax, failures-2)
		delay = r.receiveJitter(nominal)
		if delay < 0 {
			delay = 0
		}
		if delay > receiveBackoffMax {
			delay = receiveBackoffMax
		}
	}
	if hint, ok := managedReceiveRetryAfter(err); ok {
		if hint > receiveRetryAfterMax {
			hint = receiveRetryAfterMax
		}
		if hint > delay {
			return hint, true
		}
	}
	return delay, false
}

func (r *Receiver) notify(err error) {
	if r.cfg.onError == nil || err == nil {
		return
	}
	r.errMu.Lock()
	defer r.errMu.Unlock()
	r.cfg.onError(err)
}

func (r *Receiver) notifyDegradedClock(ctx context.Context, unavailable bool) bool {
	if unavailable {
		r.clockWarningOnce.Do(func() { r.notify(errors.New(degradedClockError)) })
	}
	return ctx.Err() == nil
}

// isPermanent reports whether an error will not be fixed by retrying and means the consumer
// is misconfigured — a bad token, denied permission, or a missing queue: the loop
// stops and Run returns it, instead of spinning forever. Transient errors (network, 5xx, timeouts) and an expected
// ErrLockLost are not permanent.
func isPermanent(err error) bool {
	return errors.Is(err, ErrUnauthenticated) ||
		errors.Is(err, ErrPermissionDenied) ||
		errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrQueueNotFound) ||
		// The broker does not serve this operation at all — an older broker, or a proxy that
		// routes only part of the API. Retrying cannot make the route appear, so a receiver that
		// treated this as transient would spin forever instead of reporting the incompatibility
		// (MQLITE-97; this sentinel used to arrive as ErrNotFound, which WAS classified here).
		errors.Is(err, ErrUnsupported) ||
		// The embedded engine has been closed (another goroutine called Embedded.Close). No amount
		// of retrying brings it back, so Run must return instead of hammering the error handler
		// every 500ms forever (round-8).
		errors.Is(err, ErrClosed)
}

// reservePaired blocks until both a handler slot and a total-inflight slot are
// available, then greedily takes up to max complete pairs without blocking.
// Acquiring the pair before Receive keeps claims within immediately runnable
// handler capacity while the separate total limit bounds settlement overlap.
func reservePaired(ctx context.Context, handlers, total chan struct{}, max int) int {
	select {
	case handlers <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	select {
	case total <- struct{}{}:
	case <-ctx.Done():
		<-handlers
		return 0
	}
	n := 1
	for n < max {
		select {
		case handlers <- struct{}{}:
		case <-ctx.Done():
			return n
		default:
			return n
		}
		select {
		case total <- struct{}{}:
			n++
		case <-ctx.Done():
			<-handlers
			return n
		default:
			// A partial pair cannot authorize a claim. Roll the handler token
			// back when the tighter total-inflight budget is already full.
			<-handlers
			return n
		}
	}
	return n
}

func releasePaired(handlers, total chan struct{}, n int) {
	for i := 0; i < n; i++ {
		<-handlers
		<-total
	}
}

// Run pulls and processes messages until ctx is canceled or a permanent error occurs.
// It returns ctx.Err() on cancellation, or the first permanent receive/settle/renew error.
// Cancellation stops receiving and cancels running handlers and their handling
// heartbeats. A returned handler's settlement and optional heartbeat share a
// fresh 30-second confirmation budget, with at most fifteen seconds per settle
// attempt, and Run joins both before releasing that worker. These cooperative
// contexts do not impose a hard return deadline on a handler or custom transport
// that ignores cancellation.
func (r *Receiver) Run(ctx context.Context, handler func(context.Context, *Message) error) error {
	batch := r.cfg.prefetch
	if batch <= 0 || batch > r.cfg.concurrency {
		batch = r.cfg.concurrency
	}
	handlerSlots := make(chan struct{}, r.cfg.concurrency)
	// Let handlers overlap one additional claim wave with renew shutdown and
	// settlement. The default prefetch equals concurrency, giving a 2C bound;
	// smaller prefetch values deliberately tighten that bound.
	totalSlots := make(chan struct{}, r.cfg.concurrency+batch)
	// fatalRec carries the first permanent error PLUS the shutdown ordering at the moment it was
	// captured. The ordering must be recorded here, at capture, not read later in done(): by the
	// time done() runs, the caller may have cancelled AFTER a genuine engine-close failure was
	// recorded, and a late ctx check would misfile that failure as "just cancellation" (codex).
	type fatalRec struct {
		err         error
		afterCancel bool // the caller had ALREADY cancelled when this error was captured
	}
	fatal := make(chan fatalRec, 1)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup

	// fail records the first permanent error and stops the loop + all workers. afterCancel is
	// SAMPLED BY THE CALLER at the moment the error was first observed — not here. Between
	// observation and this call sit the transient retry and r.notify (whose user callback may
	// itself cancel the context), so sampling here would let a later cancellation rewrite the
	// ordering of an earlier ErrClosed (codex).
	fail := func(err error, afterCancel bool) {
		select {
		case fatal <- fatalRec{err: err, afterCancel: afterCancel}:
		default:
		}
		cancel()
	}
	// cancelled samples the CALLER's context — the ordering fact workers record with a fatal.
	cancelled := func() bool { return ctx.Err() != nil }
	// done drains in-flight workers and returns the fatal error if one was recorded, else
	// the context error (normal cancellation).
	done := func() error {
		wg.Wait()
		select {
		case rec := <-fatal:
			// Graceful-shutdown ordering (round-8, codex): when the CALLER cancelled Run first and
			// the engine was closed afterwards, an in-flight worker's cleanup settle hits the closed
			// engine and records ErrClosed — an artifact of the receiver's own shutdown, not
			// information, so Run reports the caller's own context.Canceled. But an ErrClosed
			// captured while the context was LIVE (the engine was closed under a running receiver)
			// keeps precedence even if the caller cancels later, which is why the ordering is part
			// of the record, not a late ctx check.
			if rec.afterCancel && errors.Is(rec.err, ErrClosed) {
				return ctx.Err()
			}
			return rec.err
		default:
			return ctx.Err()
		}
	}

	for {
		if rctx.Err() != nil {
			return done()
		}
		// Reserve handler and total-inflight capacity BEFORE claiming, and claim no
		// more than reserved: every claimed message immediately gets a handler (and
		// auto-renew), while settlement overlap stays bounded (MQLITE-76).
		n := reservePaired(rctx, handlerSlots, totalSlots, batch)
		if n == 0 {
			return done()
		}
		// Cancellation can race a total-slot release, leaving both select cases
		// ready inside reservePaired. Do not issue a post-shutdown Receive merely
		// because capacity won that select; roll the complete reservations back.
		if rctx.Err() != nil {
			releasePaired(handlerSlots, totalSlots, n)
			return done()
		}
		// Keep both the reservation and attempt id across every transient retry. If the broker
		// already claimed and recorded this batch (only the responses were lost), each retry
		// replays that exact batch instead of claiming more messages. Holding the reservation
		// also keeps the request's MaxMessages stable across the replay window.
		attemptID := newAttemptID()
		var msgs []*Message
		var err error
		var errAfterCancel bool
		hadTransientFailure := false
		transientFailures := 0
		for {
			msgs, err = r.src.receiveOne(rctx, r.queue, n, 20000, engine.PeekLock, attemptID) // 20s long-poll
			// Sample the shutdown ordering the moment the error is observed — before a retry or
			// notify callback can span a caller cancellation (codex).
			errAfterCancel = err != nil && cancelled()
			if err == nil || !retryableManagedReceiveError(err) || rctx.Err() != nil {
				break
			}
			hadTransientFailure = true
			transientFailures++
			delay, serverPaced := r.receiveRetryDelay(transientFailures, err)
			if transientFailures > 1 || serverPaced {
				r.notify(err)
			}
			if !r.receiveWait(rctx, delay) {
				err = rctx.Err()
				errAfterCancel = cancelled()
				break
			}
		}
		if err != nil {
			// Release ALL reserved slots and drop any returned messages (their locks expire
			// and redeliver — at-least-once safe): never leak capacity, even if a source ever
			// returned messages together with an error.
			releasePaired(handlerSlots, totalSlots, n)
			if rctx.Err() != nil && !isPermanent(err) {
				return done()
			}
			if !retryableManagedReceiveError(err) {
				r.notify(err)
				fail(err, errAfterCancel)
				return done()
			}
			// Retryable failures are retained inside the same-attempt loop above. This
			// fallback is reachable only if a source couples an error with cancellation.
			return done()
		}
		// A request can race cancellation and still return a decoded successful
		// response. Once shutdown or a fatal worker error has canceled rctx, do
		// not dispatch newly returned messages with an already-canceled context.
		if rctx.Err() != nil {
			releasePaired(handlerSlots, totalSlots, n)
			return done()
		}
		if len(msgs) > n {
			releasePaired(handlerSlots, totalSlots, n)
			err := fmt.Errorf("mqlite: broker returned %d messages for a receive capped at %d", len(msgs), n)
			afterCancel := cancelled()
			r.notify(err)
			fail(err, afterCancel)
			return done()
		}
		// A Peek-Lock response without a message or lease deadline is invalid on
		// every receive, including the first successful response. Messages whose
		// broker-time upper bound has already elapsed are provably expired on the
		// broker and must never be dispatched (whether auto-renew is on or off)
		// or allowed to poison still-valid siblings in the same batch. When no
		// broker clock header was observed, localLockedUntilUpper is zero so
		// clock-skewed deliveries keep their broker-fenced confirmation path.
		live := msgs[:0]
		invalid := 0
		expired := 0
		now := time.Now()
		for _, m := range msgs {
			if m == nil || m.LockedUntil.IsZero() {
				invalid++
				continue
			}
			if messageLeaseDefinitelyExpired(m, now) {
				expired++
				continue
			}
			live = append(live, m)
		}
		msgs = live
		if invalid > 0 {
			r.notify(fmt.Errorf("%w: discarded %d invalid peek-lock message(s) without a lease deadline", ErrLockLost, invalid))
		}
		for i := 0; i < expired; i++ {
			r.notify(fmt.Errorf("%w: delivery lease already expired before dispatch", ErrLockLost))
		}
		for _, m := range msgs {
			if m.localLeaseClockUnavailable {
				r.notifyDegradedClock(rctx, true)
				break
			}
		}
		// The observer runs synchronously and may cancel Run in response to a
		// filtered delivery or degraded-clock diagnostic. Re-check after the final
		// callback so no message is dispatched with an already-canceled context.
		if rctx.Err() != nil {
			releasePaired(handlerSlots, totalSlots, n)
			return done()
		}
		// Release the slots we reserved but did not fill, then confirm short
		// initial leases together before user work can consume those leases.
		releasePaired(handlerSlots, totalSlots, n-len(msgs))
		initial, initialErr := r.prepareInitialRenewals(rctx, msgs, hadTransientFailure)
		if initialErr != nil {
			releasePaired(handlerSlots, totalSlots, len(msgs))
			afterCancel := cancelled()
			fail(initialErr, afterCancel)
			r.notify(initialErr)
			return done()
		}
		if rctx.Err() != nil {
			releasePaired(handlerSlots, totalSlots, len(msgs))
			return done()
		}
		for _, m := range msgs {
			wg.Add(1)
			go func(m *Message, forceInitialRenewal bool) {
				defer wg.Done()
				defer func() { <-totalSlots }()
				var releaseHandlerOnce sync.Once
				releaseHandler := func() {
					releaseHandlerOnce.Do(func() { <-handlerSlots })
				}
				// A panic or future early return must not strand handler capacity.
				// On the normal path process calls this immediately after handler.
				defer releaseHandler()
				r.process(rctx, m, handler, releaseHandler, cancelled, fail, forceInitialRenewal, initial[m])
			}(m, hadTransientFailure)
		}
	}
}

// initialRenewalStates preserves the single-message dispatch fence and watchdog
// rules for both batched and legacy initial confirmation.
func initialRenewalStates(m *Message, force bool) (state, attempt renewalState) {
	deadline := m.LockedUntil
	if !m.localLockedUntil.IsZero() {
		deadline = m.localLockedUntil
	}
	state = newRenewalState(deadline, m.localLeaseResponseRTT, m.localLeaseCoarseClock, m.localLeaseClockUnavailable)
	attempt = state
	if force {
		if m.localLockedUntil.IsZero() {
			attempt.deadline = time.Time{}
			attempt.deadlineUntrusted = true
		}
		state.deadline = time.Time{}
		state.deadlineUntrusted = true
	}
	return state, attempt
}

func messageLeaseDefinitelyExpired(m *Message, now time.Time) bool {
	return m != nil && !m.localLockedUntilUpper.IsZero() && !m.localLockedUntilUpper.After(now)
}

// prepareInitialRenewals prevents a slow remote writer from consuming an early
// batch member's lease behind N separately scheduled initial RPCs (MQLITE-183).
// Each member keeps its own absolute watchdog so one already-expired or
// short-deadline sibling cannot cancel or poison still-valid batch members:
// already-past-watchdog items fail closed immediately without joining the RPC,
// the batch RPC itself uses the latest remaining member watchdog, and each
// member's result is fenced against its own original watchdog upon completion.
func (r *Receiver) prepareInitialRenewals(ctx context.Context, messages []*Message, force bool) (map[*Message]*initialRenewalPlan, error) {
	if !r.cfg.autoRenew && !force {
		return nil, nil
	}
	now := time.Now()
	var livePending []*Message
	plans := make(map[*Message]*initialRenewalPlan)
	sequences := make(map[int64]bool)
	for _, m := range messages {
		state, attempt := initialRenewalStates(m, force)
		if !force && !needsInitialRenewalGate(state) {
			continue
		}
		if plans[m] != nil || m.SequenceNumber > 0 && sequences[m.SequenceNumber] {
			return nil, fmt.Errorf("%w: duplicate message in initial confirmation batch", ErrInvalidArgument)
		}
		sequences[m.SequenceNumber] = true
		attemptCtx, cancel := initialRenewalAttemptContext(ctx, attempt)
		deadline, _ := attemptCtx.Deadline()
		cancel()
		plan := &initialRenewalPlan{attemptDeadline: deadline}
		plans[m] = plan
		if !deadline.After(now) {
			plan.result = &initialRenewalResult{attemptErr: context.DeadlineExceeded}
			continue
		}
		livePending = append(livePending, m)
	}
	if len(livePending) < 2 {
		if len(livePending) == 1 {
			delete(plans, livePending[0])
		}
		if len(plans) == 0 {
			return nil, nil
		}
		return plans, nil
	}
	sort.SliceStable(livePending, func(i, j int) bool {
		return plans[livePending[i]].attemptDeadline.Before(plans[livePending[j]].attemptDeadline)
	})
	var previous <-chan struct{}
	var latest time.Time
	for _, m := range livePending {
		plan := plans[m]
		plan.previous, plan.done = previous, make(chan struct{})
		previous = plan.done
		if latest.IsZero() || plan.attemptDeadline.After(latest) {
			latest = plan.attemptDeadline
		}
	}
	source, supported := r.src.(initialBatchRenewer)
	r.renewCapabilityMu.Lock()
	unsupported := r.deadlineRenewUnsupported
	r.renewCapabilityMu.Unlock()
	if !supported || unsupported || len(livePending) > MaxRenewBatch {
		return plans, nil
	}
	attemptCtx, cancel := context.WithDeadline(ctx, latest)
	defer cancel()
	type outcome struct {
		results []initialRenewalResult
		err     error
	}
	returned := make(chan outcome, 1)
	go func() {
		finished := false
		defer func() {
			if !finished {
				returned <- outcome{err: fmt.Errorf("%w: initial batch renewal terminated without a result", ErrLockLost)}
			}
		}()
		results, err := source.renewInitialBatch(attemptCtx, r.queue, livePending)
		finished = true
		returned <- outcome{results: results, err: err}
	}()
	// A cooperative transport observes attemptCtx. Always join it, including a
	// custom transport's Goexit; never leave an initial RPC behind on Run cancel.
	result := <-returned
	completedAt := time.Now()
	// Match the original initial fence: a caller cancellation that already won
	// cannot be overwritten by a late routing or authorization response.
	if ctx.Err() != nil {
		return nil, nil
	}
	attemptErr := attemptCtx.Err()
	if errors.Is(result.err, ErrUnsupported) {
		r.renewCapabilityMu.Lock()
		r.deadlineRenewUnsupported = true
		r.renewCapabilityMu.Unlock()
		// Plans retain their original absolute watchdog even when a capability
		// response arrives late. Fallback must fail that expired window, not turn a
		// late 404 into a fatal Run error or obtain a new untrusted timeout.
		return plans, nil
	}
	if result.err != nil && !retryableManagedError(result.err) && isPermanent(result.err) {
		return nil, result.err
	}
	if result.err == nil && len(result.results) != len(livePending) {
		result.err = fmt.Errorf("%w: initial batch renewal returned an invalid result count", ErrLockLost)
	}
	if result.err == nil {
		for _, item := range result.results {
			if item.err != nil && !retryableManagedError(item.err) && isPermanent(item.err) {
				return nil, item.err
			}
		}
	}
	for i, m := range livePending {
		itemAttemptErr := attemptErr
		if itemAttemptErr == nil && !plans[m].attemptDeadline.After(completedAt) {
			itemAttemptErr = context.DeadlineExceeded
		}
		item := initialRenewalResult{err: result.err, attemptErr: itemAttemptErr}
		if result.err == nil {
			item = result.results[i]
			item.attemptErr = itemAttemptErr
		}
		plans[m].result = &item
	}
	return plans, nil
}

func (r *Receiver) process(ctx context.Context, m *Message, handler func(context.Context, *Message) error, releaseHandler func(), cancelled func() bool, fail func(error, bool), forceInitialRenewal bool, initial ...*initialRenewalPlan) {
	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()
	var plan *initialRenewalPlan
	if len(initial) != 0 {
		plan = initial[0]
	}
	// Release the next confirmation on every exit, including transport Goexit.
	defer plan.release()

	var cancelRenew context.CancelFunc
	var renewWG sync.WaitGroup
	var renewDone, stopHandlingRenew chan struct{}
	var renewal renewalOutcome
	var state renewalState
	initialConfirmed := false
	if r.cfg.autoRenew || forceInitialRenewal {
		renewCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		var attemptState renewalState
		state, attemptState = initialRenewalStates(m, forceInitialRenewal)
		if forceInitialRenewal || needsInitialRenewalGate(state) || plan != nil && plan.result != nil {
			if renewCtx.Err() != nil {
				cancel()
				return
			}
			var confirmed bool
			state, confirmed = r.confirmInitialRenewal(renewCtx, m, state, attemptState, cancelHandler, cancelled, fail, plan)
			if !confirmed {
				cancel()
				return
			}
			initialConfirmed = true
			// A custom transport can return a successful response after its request
			// context was canceled. The lease may be confirmed, but Run has already
			// stopped, so do not turn that late acknowledgement into a new dispatch.
			if renewCtx.Err() != nil {
				cancel()
				return
			}
		}
		// Only confirmation is ordered; the previous handler can run while the
		// following legacy confirmation is pending.
		plan.release()
		if !initialConfirmed && messageLeaseDefinitelyExpired(m, time.Now()) {
			cancel()
			r.loseRenewal(cancelHandler, fmt.Errorf("%w: delivery lease already expired before dispatch", ErrLockLost))
			return
		}
		if r.cfg.autoRenew {
			cancelRenew = cancel
			renewWG.Add(1)
			renewDone, stopHandlingRenew = make(chan struct{}), make(chan struct{})
			go func() {
				returned := false
				defer func() {
					if !returned {
						renewal = renewalOutcome{skipSettlement: true, aborted: true}
						cancelHandler()
					}
					renewWG.Done()
					close(renewDone)
				}()
				renewal = r.renewLoop(renewCtx, m, &state, cancelHandler, cancelled, fail, false, stopHandlingRenew)
				returned = true
			}()
		} else {
			// A replay without continuous auto-renew needs only the synchronous
			// broker fence above. Do not retain its request context for the handler.
			cancel()
		}
	}
	var stopRenewOnce sync.Once
	stopRenew := func() {
		stopRenewOnce.Do(func() {
			if cancelRenew != nil {
				cancelRenew()
				renewWG.Wait()
			}
		})
	}
	// runtime.Goexit and panics do not return from handler to the statements
	// below, but they do run defers. Keep the total-inflight token held until a
	// renewal has been canceled and joined on every exit path.
	defer stopRenew()

	if !initialConfirmed && messageLeaseDefinitelyExpired(m, time.Now()) {
		r.loseRenewal(cancelHandler, fmt.Errorf("%w: delivery lease already expired before dispatch", ErrLockLost))
		return
	}

	herr := handler(handlerCtx, m)
	// Handler concurrency is independent from renewal shutdown and settlement.
	// Releasing here lets the next claimed message start while this delivery's
	// terminal work continues under the separate total-inflight bound.
	releaseHandler()
	// Start the existing confirmation budget at handler return. Finish a healthy
	// in-flight renewal before handing its confirmed lease to settlement; aborting
	// and reissuing it would waste broker write capacity and discard its fresh ACK.
	sctx, cancelSettle := r.settlement.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancelSettle()
	if stopHandlingRenew != nil {
		close(stopHandlingRenew)
		select {
		case <-renewDone:
		case <-ctx.Done():
		case <-sctx.Done():
		}
	}
	// Run cancellation, budget expiry and abnormal exits still cancel and join.
	stopRenew()
	if renewal.skipSettlement {
		if renewal.aborted {
			r.notify(fmt.Errorf("%w: handling heartbeat terminated without a result", ErrLockLost))
		}
		return
	}

	// Confirm settlement within the shared budget, including during shutdown.
	// Exact request replays are safe: the broker's settlement receipt distinguishes
	// Complete from Abandon and includes Abandon's delay in the request identity.
	stopSettlingRenew := func() {}
	if r.cfg.autoRenew {
		renewCtx, cancel := context.WithCancel(sctx)
		var settlingWG sync.WaitGroup
		settlingWG.Add(1)
		go func() {
			defer settlingWG.Done()
			r.renewLoop(renewCtx, m, &state, cancelHandler, cancelled, fail, true, nil)
		}()
		var once sync.Once
		stopSettlingRenew = func() { once.Do(func() { cancel(); settlingWG.Wait() }) }
	}
	// Settlement owns this second heartbeat's lifetime, including when Run was
	// canceled. Never let it outlive the existing confirmation budget or worker.
	defer stopSettlingRenew()
	var err error
	if herr != nil {
		err = r.retrySettlement(sctx, func(callCtx context.Context) error { return m.Abandon(callCtx) })
	} else {
		err = r.retrySettlement(sctx, func(callCtx context.Context) error { return m.Complete(callCtx) })
	}
	stopSettlingRenew()
	r.settleErr(err, cancelled, fail)
}

func retryableManagedError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		if httpErr == nil {
			return false
		}
		status := httpErr.StatusCode
		// HTTP 499 is an actual broker/intermediary response, not proof that the
		// caller canceled its controlling context. Managed operations are fenced or
		// idempotent, and every retry loop separately stops when that context is done.
		return status == 408 || status == 429 || status == 499 || status >= 500
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, ErrLockLost) ||
		errors.Is(err, ErrInvalidArgument) ||
		isPermanent(err) {
		return false
	}
	// Transport failures do not carry an HTTP response and are safe to replay for
	// fenced Renew and exact settlement requests. This includes DeadlineExceeded
	// from a custom http.Client.Timeout while the operation's own context is still
	// live; each retry loop separately checks that controlling context.
	return true
}

// retryableManagedReceiveError narrows nonstandard HTTP status handling for the
// Receive loop without changing the established renewal and settlement policy.
// Only actual 5xx responses are server failures; 600 and above are terminal.
func retryableManagedReceiveError(err error) bool {
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr != nil && httpErr.StatusCode >= 500 {
		return httpErr.StatusCode/100 == 5
	}
	return retryableManagedError(err)
}

// managedReceiveRetryAfter returns a private server pacing hint only for the
// statuses whose HTTP semantics permit it here. Renew and settlement retry
// paths intentionally do not consult this metadata.
func managedReceiveRetryAfter(err error) (time.Duration, bool) {
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr == nil || !httpErr.retryAfterOK {
		return 0, false
	}
	if httpErr.StatusCode != 429 && httpErr.StatusCode != 503 {
		return 0, false
	}
	return httpErr.retryAfter, true
}

// settlementConfirmationError marks an exhausted confirmation budget without
// losing the last transport/HTTP cause. Its single-cause shape is also compatible
// with the remote-only SDK's Go 1.13 errors.Is/errors.As contract.
type settlementConfirmationError struct{ cause error }

func (e *settlementConfirmationError) Error() string {
	return fmt.Sprintf("mqlite: settlement outcome unknown after confirmation budget expired: %v", e.cause)
}
func (e *settlementConfirmationError) Unwrap() error        { return e.cause }
func (e *settlementConfirmationError) Is(target error) bool { return target == ErrOutcomeUnknown }

func (r *Receiver) retrySettlement(ctx context.Context, settle func(context.Context) error) error {
	var lastErr error
	for retry := 0; ; retry++ {
		if ctx.Err() != nil {
			if lastErr == nil {
				return ctx.Err() // no request was attempted
			}
			return &settlementConfirmationError{cause: lastErr}
		}
		callCtx, cancel := r.settlement.withTimeout(ctx, r.settlement.attemptTimeout)
		lastErr = settle(callCtx)
		cancel()
		// A confirmed acknowledgement wins even if its deadline raced the return.
		// Definitive errors retain their identity, including at the budget boundary.
		if lastErr == nil || !retryableManagedError(lastErr) {
			return lastErr
		}
		if ctx.Err() != nil {
			return &settlementConfirmationError{cause: lastErr}
		}
		delay := jitterDuration(exponentialBackoff(settleRetryBase, settleRetryMax, retry))
		if !r.settlement.wait(ctx, delay) {
			return &settlementConfirmationError{cause: lastErr}
		}
	}
}

// settleErr surfaces a final settle failure. ErrLockLost and exhausted transient
// failures are advisory; a permanent error also stops Run.
func (r *Receiver) settleErr(err error, cancelled func() bool, fail func(error, bool)) {
	if err == nil {
		return
	}
	// Ordering is sampled at OBSERVATION, before notify: the user's error handler may cancel the
	// context, and that later cancellation must not rewrite whether this error preceded it (codex).
	afterCancel := cancelled()
	r.notify(err)
	// Preserve the HTTP-status-first classification after retries are exhausted.
	// An intermediary's 503 body may claim permission_denied/not_found; that
	// untrusted sentinel must not turn a transient status into a fatal Run error.
	if isPermanent(err) && !retryableManagedError(err) {
		fail(err, afterCancel)
	}
}

type renewalOutcome struct {
	skipSettlement bool
	aborted        bool
}

type renewalState struct {
	deadline          time.Time
	leaseEstimate     time.Duration
	deadlineUntrusted bool
	responseRTT       time.Duration
	coarseClock       bool
	clockUnavailable  bool
	leaseTooShort     bool
}

func newRenewalState(deadline time.Time, responseRTT time.Duration, coarseClock, clockUnavailable bool) renewalState {
	now := time.Now()
	leaseEstimate := deadline.Sub(now)
	exactTooShort := !deadline.IsZero() && !coarseClock && !clockUnavailable && leaseEstimate <= renewMinimumDelay+replayLeaseSafety
	// Without a broker-time observation, the wire deadline is in another
	// machine's wall-clock domain. It may look far in the future when the broker
	// clock is ahead even though the real lease is short, so it must never drive a
	// local wait or request watchdog.
	deadlineUntrusted := clockUnavailable || deadline.IsZero() || !deadline.After(now.Add(replayLeaseSafety))
	if responseRTT < 0 {
		responseRTT = 0
	}
	if coarseClock && leaseEstimate <= time.Second+2*responseRTT+replayLeaseSafety+renewRTTMargin {
		// Date is only precise to one second. A short lower bound is useful as a
		// dispatch fence, but not as an RPC watchdog: it can expire inside an
		// otherwise ordinary cross-zone round trip. Use the bounded legacy cadence
		// until an exact broker-time response is available.
		deadlineUntrusted = true
	}
	if deadline.IsZero() {
		leaseEstimate = renewFallbackLease
		deadline = now.Add(leaseEstimate)
	} else if leaseEstimate <= 0 {
		// A client clock ahead of the broker still gets one authoritative renewal
		// attempt. If only the legacy route is available, this is the conservative
		// estimate used to schedule the next heartbeat after that attempt succeeds.
		leaseEstimate = renewFallbackLease
	} else {
		// Re-anchor the wire timestamp onto time.Now's monotonic component so a
		// later wall-clock correction cannot move an already accepted schedule.
		deadline = now.Add(leaseEstimate)
	}
	return renewalState{
		deadline: deadline, leaseEstimate: leaseEstimate, deadlineUntrusted: deadlineUntrusted,
		responseRTT: responseRTT, coarseClock: coarseClock, clockUnavailable: clockUnavailable,
		leaseTooShort: exactTooShort,
	}
}

// acceptRenewal records an authoritative successful broker renewal. The
// absolute deadline is usable for local scheduling only when it is ahead of the
// local safety window. Otherwise, clock offset and lease duration are
// indistinguishable, so retain ownership but enter the conservative local mode.
func (s renewalState) acceptRenewal(lease renewalLease, now time.Time) renewalState {
	// A positive, exact short horizon is genuine evidence that the legacy queue
	// lock duration cannot support our minimum cadence. Preserve that evidence if
	// an older broker can acknowledge Renew but cannot return its new deadline.
	// An already expired/untrusted horizon is different: a legacy Renew may have
	// installed a normal fresh lease, so keep the compatibility fallback there.
	preserveLegacyShort := s.leaseTooShort && !s.deadlineUntrusted
	if lease.responseRTT < 0 {
		lease.responseRTT = 0
	}
	s.responseRTT = lease.responseRTT
	s.coarseClock = lease.coarseClock
	s.clockUnavailable = lease.clockUnavailable
	if lease.clockUnavailable {
		// A successful Renew proves ownership at this instant, but without either
		// server-time header its absolute deadline still cannot be compared with the
		// local clock. Keep using the bounded degraded cadence.
		s.deadline = time.Time{}
		s.deadlineUntrusted = true
		s.leaseTooShort = preserveLegacyShort
		return s
	}
	if lease.deadline.IsZero() {
		if !s.deadlineUntrusted {
			// A legacy acknowledgement carries no new lease duration. Preserve
			// the estimate, but spend this request's latency inside its watchdog.
			started := lease.requestStarted
			if started.IsZero() {
				started = now // Custom sources may not report a request timestamp.
			}
			s.deadline = started.Add(s.leaseEstimate)
		}
		s.leaseTooShort = preserveLegacyShort
		return s
	}
	s.leaseTooShort = false
	remaining := lease.deadline.Sub(now)
	if lease.coarseClock && remaining <= time.Second+2*lease.responseRTT+replayLeaseSafety+renewRTTMargin {
		s.deadline = time.Time{}
		s.deadlineUntrusted = true
		return s
	}
	if !lease.coarseClock && !lease.clockUnavailable && remaining <= renewMinimumDelay+replayLeaseSafety {
		// An exact broker-time mapping (or the embedded clock) can distinguish a
		// genuinely unusable short lease from clock skew. Preserve that fact even
		// after it has entered or passed the ordinary safety window: one successful
		// confirmation may lengthen it, but another short result must fail closed.
		s.leaseEstimate = remaining
		s.deadline = lease.deadline
		s.deadlineUntrusted = !lease.deadline.After(now.Add(replayLeaseSafety))
		s.leaseTooShort = true
		return s
	}
	if !lease.deadline.After(now.Add(replayLeaseSafety)) {
		s.deadline = time.Time{}
		s.deadlineUntrusted = true
		return s
	}
	s.leaseEstimate = remaining
	s.deadline = now.Add(s.leaseEstimate)
	s.deadlineUntrusted = false
	return s
}

func needsInitialRenewalGate(state renewalState) bool {
	if state.deadlineUntrusted || state.leaseTooShort || state.deadline.IsZero() {
		return true
	}
	horizon := time.Until(state.deadline) - replayLeaseSafety
	return horizon <= 2*state.responseRTT+renewRTTMargin
}

func (r *Receiver) loseRenewal(cancelHandler context.CancelFunc, cause error) renewalOutcome {
	cancelHandler()
	err := cause
	if !errors.Is(err, ErrLockLost) {
		// Keep ErrLockLost as the sole semantic category. An intermediary can
		// return HTTP 503 with a misleading permission/not-found body; unwrapping
		// that body here would make an exhausted transient renewal look permanent.
		err = fmt.Errorf("%w: auto-renew could not be confirmed before the lease deadline: %s", ErrLockLost, cause.Error())
	}
	r.notify(err)
	return renewalOutcome{skipSettlement: true}
}

func (r *Receiver) stopRenewal(cancelHandler context.CancelFunc, err error, cancelled func() bool, fail func(error, bool)) renewalOutcome {
	if isPermanent(err) {
		// Stop the receive loop before releasing handler capacity. Otherwise the
		// handler can return and make a slot available while notify is still
		// running, allowing one fresh Receive to race a revoked credential.
		afterCancel := cancelled()
		fail(err, afterCancel)
	}
	cancelHandler()
	r.notify(err)
	return renewalOutcome{skipSettlement: true}
}

// confirmInitialRenewal fences handler dispatch when the lease in a fresh
// Receive response is already inside the local safety window. Starting the
// handler and an immediate renew goroutine concurrently would let a fast handler
// win the race, perform side effects, and cancel the renewal before it was sent.
func (r *Receiver) confirmInitialRenewal(ctx context.Context, m *Message, state, attemptState renewalState, cancelHandler context.CancelFunc, cancelled func() bool, fail func(error, bool), initial ...*initialRenewalPlan) (renewalState, bool) {
	var plan *initialRenewalPlan
	if len(initial) != 0 {
		plan = initial[0]
	}
	var lease renewalLease
	var err, attemptErr error
	if plan != nil && plan.result != nil {
		lease, err, attemptErr = plan.result.lease, plan.result.err, plan.result.attemptErr
	} else {
		attemptCtx, cancelAttempt := initialRenewalAttemptContext(ctx, attemptState)
		defer cancelAttempt()
		if plan != nil && !plan.attemptDeadline.IsZero() {
			cancelAttempt()
			attemptCtx, cancelAttempt = context.WithDeadline(ctx, plan.attemptDeadline)
			defer cancelAttempt()
		}
		// Waiting for a prior legacy confirmation consumes this original watchdog;
		// reaching the front of the line never starts a fresh timeout.
		if plan.wait(attemptCtx) {
			lease, err = r.renewMessage(attemptCtx, m)
		}
		attemptErr = attemptCtx.Err()
		cancelAttempt()
	}
	// A lost or transiently failed item must not hold later confirmations behind
	// its synchronous observer. Permanent errors first stop Run below.
	if attemptErr != nil || retryableManagedError(err) || !isPermanent(err) {
		plan.release()
	}
	if ctx.Err() != nil {
		return state, false
	}
	if attemptErr != nil {
		r.loseRenewal(cancelHandler, attemptErr)
		return state, false
	}
	if err != nil {
		if !retryableManagedError(err) {
			if errors.Is(err, ErrLockLost) {
				r.loseRenewal(cancelHandler, err)
			} else {
				r.stopRenewal(cancelHandler, err, cancelled, fail)
			}
			return state, false
		}
		// No trustworthy retry budget exists before the first confirmed renew.
		// The request watchdog is deliberately independent from the probe cadence,
		// so ordinary network latency is not misclassified as this failure.
		r.loseRenewal(cancelHandler, err)
		return state, false
	}

	// The successful broker acknowledgement is the dispatch fence. Do not
	// overturn it solely with a comparison against the client's wall clock.
	state = state.acceptRenewal(lease, time.Now())
	if !r.notifyDegradedClock(ctx, state.clockUnavailable) {
		return state, false
	}
	if state.leaseTooShort {
		r.loseRenewal(cancelHandler, fmt.Errorf("%w: renewed lease is shorter than the minimum safe renewal interval", ErrLockLost))
		return state, false
	}
	plan.release()
	return state, true
}

func initialRenewalAttemptContext(ctx context.Context, state renewalState) (context.Context, context.CancelFunc) {
	if state.deadlineUntrusted {
		return context.WithTimeout(ctx, renewDefaultAttemptTimeout)
	}
	deadline := state.deadline.Add(-replayLeaseSafety)
	if max := time.Now().Add(renewMaxInitialAttemptTimeout); deadline.After(max) {
		deadline = max
	}
	return context.WithDeadline(ctx, deadline)
}

func autoRenewDelay(deadline time.Time) time.Duration {
	if deadline.IsZero() {
		return renewFallbackLease / 2
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0
	}
	half := remaining / 2
	if half <= 0 {
		return remaining
	}
	delay := remaining / 3
	if delay < renewMinimumDelay {
		delay = renewMinimumDelay
	}
	if delay > half {
		delay = half
	}
	return delay
}

func (r *Receiver) renewMessage(ctx context.Context, m *Message) (renewalLease, error) {
	r.renewCapabilityMu.Lock()
	unsupported := r.deadlineRenewUnsupported
	r.renewCapabilityMu.Unlock()
	if source, ok := r.src.(deadlineRenewer); ok && !unsupported {
		lease, err := source.renewDeadline(ctx, m.queue, m.SequenceNumber, m.lockToken)
		if !errors.Is(err, ErrUnsupported) {
			return lease, err
		}
		// An older broker may not implement the deadline-bearing route. Fall back
		// to stable single-message Renew from now on, not once per heartbeat.
		r.renewCapabilityMu.Lock()
		r.deadlineRenewUnsupported = true
		r.renewCapabilityMu.Unlock()
	}
	started := time.Now()
	if err := m.Renew(ctx); err != nil {
		return renewalLease{}, err
	}
	return renewalLease{requestStarted: started}, nil
}

func renewalAttemptContext(ctx context.Context, state renewalState) (context.Context, context.CancelFunc) {
	if state.deadlineUntrusted {
		return context.WithTimeout(ctx, renewDefaultAttemptTimeout)
	}
	return context.WithDeadline(ctx, state.deadline.Add(-replayLeaseSafety))
}

func renewalDelay(state renewalState) time.Duration {
	if state.deadlineUntrusted {
		return renewUntrustedDelay
	}
	if state.leaseTooShort {
		return 0
	}
	// Schedule inside the same safety-adjusted horizon used by the RPC
	// watchdog. Basing the wait on the full lease would make a 20ms lease wait
	// 10ms and start its request exactly when the 10ms safety deadline fires.
	horizon := time.Until(state.deadline) - replayLeaseSafety
	if horizon <= 0 {
		return 0
	}
	delay := autoRenewDelay(state.deadline.Add(-replayLeaseSafety))
	latest := horizon - 2*state.responseRTT - renewRTTMargin
	if latest <= 0 {
		return 0
	}
	if delay > latest {
		return latest
	}
	return delay
}

func (r *Receiver) renewLoop(ctx context.Context, m *Message, latest *renewalState, cancelHandler context.CancelFunc, cancelled func() bool, fail func(error, bool), settling bool, stop <-chan struct{}) renewalOutcome {
	state := *latest
	defer func() { *latest = state }()
	lose := func(cause error) renewalOutcome {
		if settling {
			// The exact settlement may already have committed and be awaiting its
			// acknowledgement or receipt replay. Only that final result can resolve
			// ownership loss here: nil confirms it, Unknown must remain Unknown,
			// and an unsuccessful settlement reports its own error exactly once.
			return renewalOutcome{}
		}
		return r.loseRenewal(cancelHandler, cause)
	}
	for {
		if state.leaseTooShort {
			return lose(fmt.Errorf("%w: renewed lease is shorter than the minimum safe renewal interval", ErrLockLost))
		}
		delay := renewalDelay(state)
		if !waitRenewal(ctx, stop, delay) {
			return renewalOutcome{}
		}
		for retry := 0; ; retry++ {
			if !waitRenewal(ctx, stop, 0) {
				return renewalOutcome{}
			}
			attemptCtx, cancelAttempt := renewalAttemptContext(ctx, state)
			lease, err := r.renewMessage(attemptCtx, m)
			attemptErr := attemptCtx.Err()
			cancelAttempt()
			if ctx.Err() != nil {
				return renewalOutcome{}
			}
			if attemptErr != nil {
				// The RPC did not finish inside the last locally defensible
				// horizon. Do not leave user work running while a transport is
				// hung past the lease it was meant to protect.
				return lose(attemptErr)
			}
			if err == nil {
				state = state.acceptRenewal(lease, time.Now())
				if !r.notifyDegradedClock(ctx, state.clockUnavailable) {
					return renewalOutcome{}
				}
				break
			}
			if !retryableManagedError(err) {
				if errors.Is(err, ErrLockLost) {
					return lose(err)
				}
				return r.stopRenewal(cancelHandler, err, cancelled, fail)
			}
			if state.deadlineUntrusted {
				// Without a relative lease duration there is no safe retry horizon.
				// Fail closed after a confirmed, cross-zone-tolerant request timeout
				// or transport failure rather than guessing past lock ownership.
				return lose(err)
			}

			remaining := time.Until(state.deadline) - replayLeaseSafety
			if remaining <= 0 {
				return lose(err)
			}
			delay := jitterDuration(exponentialBackoff(renewRetryBase, renewRetryMax, retry))
			if delay >= remaining {
				// Leave another half-window for the request itself; sleeping to the
				// safety boundary creates a predictably late, usually futile retry.
				delay = remaining / 2
			}
			if delay <= 0 {
				return lose(err)
			}
			if !waitRenewal(ctx, stop, delay) {
				return renewalOutcome{}
			}
		}
	}
}

// Close releases receiver resources (no-op).
func (r *Receiver) Close() error { return nil }
