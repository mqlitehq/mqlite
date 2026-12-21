package mqlite

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mqlitehq/mqlite/engine"
	"github.com/mqlitehq/mqlite/server"
	"github.com/mqlitehq/mqlite/wire"
)

// A positive age bound must NEVER convert to 0 ms (which the engine reads as unbounded) —
// only an exact zero (no bound) does. Guards the sub-millisecond truncation that let
// `purge-dlq --older-than 1ns` delete everything (review 2026-07-12 round-2 B2).
func TestOlderThanMs(t *testing.T) {
	cases := []struct {
		d    time.Duration
		want int64
	}{
		{0, 0},
		{-time.Nanosecond, -1},
		{-time.Hour, -1},
		{time.Nanosecond, 1},
		{999999 * time.Nanosecond, 1},
		{time.Millisecond, 1},
		{1500 * time.Microsecond, 1},
		{time.Second, 1000},
	}
	for _, c := range cases {
		if got := olderThanMs(c.d); got != c.want {
			t.Errorf("olderThanMs(%s) = %d, want %d", c.d, got, c.want)
		}
	}
}

// fakeSource is a receiveSource that records the attempt id of every receiveOne
// call and can fail the first failN calls, to exercise the Receiver's same-id retry.
type fakeSource struct {
	mu                    sync.Mutex
	attempts              []string
	calls                 int
	completeCalls         int
	abandonCalls          int
	renewCalls            int
	deadlineRenewCalls    int
	failN                 int
	batch                 []*Message
	recvErr               error // if set, receiveOne always returns this (permanent-error test)
	recvErrAfterBatch     error // if set, the receive AFTER the batch returns this instead of quiescing
	abandonErr            error
	renewErr              error
	completeErr           error // if set, complete returns this (settle-error test)
	unlimited             bool  // if set, every receiveOne returns a fresh single-message batch
	completeFn            func(context.Context) error
	abandonFn             func(context.Context) error
	renewFn               func(context.Context) error
	renewDeadlineFn       func(context.Context) (time.Time, error)
	renewLeaseFn          func(context.Context) (renewalLease, error)
	renewResponseRTT      time.Duration
	renewCoarseClock      bool
	renewClockUnavailable bool
	receiveFn             func(context.Context, int, string) ([]*Message, error)
}

func (f *fakeSource) receiveOne(ctx context.Context, queue string, max int, waitMs int64, mode engine.ReceiveMode, attemptID string) ([]*Message, error) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	f.attempts = append(f.attempts, attemptID)
	fn := f.receiveFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, n, attemptID)
	}
	switch {
	case f.recvErr != nil:
		return nil, f.recvErr
	case f.unlimited:
		return []*Message{{SequenceNumber: int64(n), Body: []byte("x"), LockedUntil: time.Now().Add(30 * time.Second), queue: queue, s: f}}, nil
	case n <= f.failN:
		return nil, errors.New("simulated transient receive error")
	case n == f.failN+1:
		return f.batch, nil
	case n >= f.failN+2 && f.recvErrAfterBatch != nil:
		// every receive after the batch — including the loop's one transient retry — fails
		return nil, f.recvErrAfterBatch
	default:
		<-ctx.Done() // quiesce after the batch is delivered; no busy-spin
		return nil, ctx.Err()
	}
}

func (f *fakeSource) complete(ctx context.Context, queue string, seq int64, token string) error {
	f.mu.Lock()
	f.completeCalls++
	fn, err := f.completeFn, f.completeErr
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return err
}
func (f *fakeSource) abandon(ctx context.Context, queue string, seq int64, token string, delayMs int64) error {
	f.mu.Lock()
	f.abandonCalls++
	fn, err := f.abandonFn, f.abandonErr
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return err
}
func (f *fakeSource) reject(ctx context.Context, queue string, seq int64, token, reason, desc string) error {
	return nil
}
func (f *fakeSource) deferMsg(ctx context.Context, queue string, seq int64, token string) error {
	return nil
}
func (f *fakeSource) renew(ctx context.Context, queue string, seq int64, token string) error {
	f.mu.Lock()
	f.renewCalls++
	fn, err := f.renewFn, f.renewErr
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return err
}

// renewDeadline is the managed Receiver's optional renewal path. Production
// clients can use a response carrying the deadline actually committed by the
// broker while Message.Renew keeps its legacy error-only public signature.
func (f *fakeSource) renewDeadline(ctx context.Context, queue string, seq int64, token string) (renewalLease, error) {
	f.mu.Lock()
	f.renewCalls++
	f.deadlineRenewCalls++
	fn, leaseFn, err := f.renewDeadlineFn, f.renewLeaseFn, f.renewErr
	rtt, coarse, unavailable := f.renewResponseRTT, f.renewCoarseClock, f.renewClockUnavailable
	f.mu.Unlock()
	if leaseFn != nil {
		return leaseFn(ctx)
	}
	if fn != nil {
		deadline, err := fn(ctx)
		return renewalLease{deadline: deadline, responseRTT: rtt, coarseClock: coarse, clockUnavailable: unavailable}, err
	}
	return renewalLease{responseRTT: rtt, coarseClock: coarse, clockUnavailable: unavailable}, err
}

// MQLITE-8: a transient receive error must be retried ONCE with the SAME attempt
// id, so the broker's idempotent-receive machinery replays the lost batch instead
// of claiming new messages (no double-delivery).
func TestReceiverRetriesWithSameAttemptID(t *testing.T) {
	f := &fakeSource{failN: 1}
	f.batch = []*Message{{SequenceNumber: 1, Body: []byte("x"), LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}

	// Generous deadline: the first lost-response replay is immediate, but a loaded
	// CI runner under -race can still starve the goroutine for several seconds.
	// A correct receiver still fires in <1s locally; this only absorbs CI jitter.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var once sync.Once
	got := make(chan struct{})
	go func() {
		_ = newReceiver(f, "q", nil).Run(ctx, func(context.Context, *Message) error {
			once.Do(func() { close(got); cancel() })
			return nil
		})
	}()

	select {
	case <-got:
	case <-ctx.Done():
		// The handler cancels ctx the instant it fires, so ctx.Done() can become
		// ready in the same scheduling tick as got closing — select then picks a
		// ready case at random and occasionally reads a real delivery as a timeout
		// (the actual flake, which a wider deadline alone can't fix). got is only
		// ever closed by the handler, so re-check it before declaring failure.
		select {
		case <-got:
		default:
			t.Fatal("handler never received the replayed batch")
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.attempts) < 2 {
		t.Fatalf("a failed receive must be retried; got %d call(s)", len(f.attempts))
	}
	if f.attempts[0] == "" {
		t.Fatal("receive attempt id must be non-empty")
	}
	if f.attempts[0] != f.attempts[1] {
		t.Fatalf("retry must reuse the same attempt id: %q != %q", f.attempts[0], f.attempts[1])
	}
}

func TestReceiverRetriesBrokerCanceledReceiveWithSameAttemptID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, call int, attemptID string) ([]*Message, error) {
		switch call {
		case 1:
			return nil, &HTTPError{StatusCode: 499, cause: fmt.Errorf("mqlite: canceled: %w", context.Canceled)}
		case 2:
			return []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(time.Second), queue: "q", s: f}}, nil
		default:
			<-callCtx.Done()
			return nil, callCtx.Err()
		}
	}
	handled := 0
	err := newReceiver(f, "q", nil).Run(ctx, func(context.Context, *Message) error {
		handled++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want caller cancellation after recovered delivery", err)
	}
	if handled != 1 {
		t.Fatalf("handler calls = %d, want one", handled)
	}
	f.mu.Lock()
	attempts := append([]string(nil), f.attempts...)
	f.mu.Unlock()
	if len(attempts) < 2 || attempts[0] == "" || attempts[0] != attempts[1] {
		t.Fatalf("499 replay attempts = %q, want the same non-empty AttemptID", attempts)
	}
}

func TestReceiverDoesNotRetryBrokerCanceledResponseAfterCallerCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := &fakeSource{}
	f.receiveFn = func(context.Context, int, string) ([]*Message, error) {
		cancel()
		return nil, &HTTPError{StatusCode: 499, cause: fmt.Errorf("mqlite: canceled: %w", context.Canceled)}
	}
	err := newReceiver(f, "q", nil).Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want caller context cancellation", err)
	}
	f.mu.Lock()
	calls := f.calls
	f.mu.Unlock()
	if calls != 1 {
		t.Fatalf("Receive calls after caller cancellation = %d, want one", calls)
	}
}

func TestReceiverReportsMissingBrokerTimeOnceBeforeDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	f := &fakeSource{}
	deadline := time.Now().Add(time.Second)
	f.batch = []*Message{
		{SequenceNumber: 1, LockedUntil: deadline, localLeaseClockUnavailable: true, queue: "q", s: f},
		{SequenceNumber: 2, LockedUntil: deadline, localLeaseClockUnavailable: true, queue: "q", s: f},
	}
	var observed []error
	handlerCalls := 0
	err := newReceiver(f, "q", []ReceiverOption{
		WithConcurrency(2),
		WithErrorHandler(func(err error) {
			observed = append(observed, err)
			cancel()
		}),
	}).Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation from diagnostic observer", err)
	}
	if handlerCalls != 0 {
		t.Fatalf("handler calls = %d, want zero after observer canceled Run", handlerCalls)
	}
	if len(observed) != 1 || observed[0].Error() != degradedClockError {
		t.Fatalf("observed diagnostics = %v, want one degraded-clock warning", observed)
	}
}

func TestReceiverReportsTimeHeadersStrippedFromRenewal(t *testing.T) {
	for _, tc := range []struct {
		name        string
		deadline    time.Duration
		responseRTT time.Duration
		wantHandler bool
	}{
		{name: "initial renewal", deadline: 100 * time.Millisecond, responseRTT: 60 * time.Millisecond},
		{name: "background renewal", deadline: 300 * time.Millisecond, wantHandler: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			f := &fakeSource{renewResponseRTT: tc.responseRTT, renewClockUnavailable: true}
			deadline := time.Now().Add(tc.deadline)
			f.batch = []*Message{{
				SequenceNumber: 1, LockedUntil: deadline, localLockedUntil: deadline,
				localLeaseResponseRTT: tc.responseRTT, queue: "q", s: f,
			}}
			f.renewDeadlineFn = func(context.Context) (time.Time, error) {
				return time.Now().Add(time.Second), nil
			}
			var observed []error
			handlerCalled := false
			err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				observed = append(observed, err)
				cancel()
			})}).Run(ctx, func(hctx context.Context, _ *Message) error {
				handlerCalled = true
				<-hctx.Done()
				return hctx.Err()
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want cancellation from diagnostic observer", err)
			}
			if handlerCalled != tc.wantHandler {
				t.Fatalf("handler called = %v, want %v", handlerCalled, tc.wantHandler)
			}
			if len(observed) != 1 || observed[0].Error() != degradedClockError {
				t.Fatalf("observed diagnostics = %v, want one degraded-clock warning", observed)
			}
		})
	}
}

func TestReceiverNeverTrustsAheadWireDeadlineWithoutBrokerTime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	f := &fakeSource{renewClockUnavailable: true}
	f.batch = []*Message{{
		SequenceNumber: 1,
		// Simulate a broker clock 100s ahead with a real 30s lease. Neither time
		// header survived the intermediary, so this apparent 130s horizon is not a
		// local ownership deadline.
		LockedUntil:                time.Now().Add(130 * time.Second),
		localLeaseClockUnavailable: true,
		queue:                      "q",
		s:                          f,
	}}
	var timesMu sync.Mutex
	var renewTimes []time.Time
	secondRenew := make(chan struct{})
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		timesMu.Lock()
		renewTimes = append(renewTimes, time.Now())
		if len(renewTimes) == 2 {
			close(secondRenew)
		}
		timesMu.Unlock()
		return time.Now().Add(130 * time.Second), nil
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	handlerCalls := 0
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		handlerCalls++
		select {
		case <-secondRenew:
			return nil
		case <-hctx.Done():
			return hctx.Err()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after completion", err)
	}
	if handlerCalls != 1 {
		t.Fatalf("handler calls = %d, want one", handlerCalls)
	}
	if len(observed) != 1 || observed[0].Error() != degradedClockError {
		t.Fatalf("observed diagnostics = %v, want one degraded-clock warning", observed)
	}
	timesMu.Lock()
	times := append([]time.Time(nil), renewTimes...)
	timesMu.Unlock()
	if len(times) < 2 {
		t.Fatalf("renew calls = %d, want initial confirmation plus degraded probe", len(times))
	}
	if elapsed := times[1].Sub(times[0]); elapsed < 150*time.Millisecond || elapsed > time.Second {
		t.Fatalf("degraded renewal interval = %s, want bounded cadence rather than apparent 130s lease", elapsed)
	}
	f.mu.Lock()
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if completeCalls != 1 || abandonCalls != 0 {
		t.Fatalf("complete/abandon calls = %d/%d, want 1/0", completeCalls, abandonCalls)
	}
}

// MQLITE-77: a permanent receive error (bad token / missing queue) must stop the loop and
// be returned from Run — not retried forever with Run reporting nothing — and it is also
// handed to the error handler.
func TestReceiverPermanentReceiveErrorReturns(t *testing.T) {
	f := &fakeSource{recvErr: ErrUnauthenticated}
	var observed error
	r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(e error) { observed = e })})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := r.Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("Run must return the permanent receive error, got %v", err)
	}
	if !errors.Is(observed, ErrUnauthenticated) {
		t.Fatalf("error handler must see the error, got %v", observed)
	}
}

// MQLITE-77: a permanent settle failure (here a bad token surfaced from Complete) must stop
// Run and reach the error handler, rather than being silently dropped.
func TestReceiverPermanentSettleErrorStopsRun(t *testing.T) {
	f := &fakeSource{completeErr: ErrUnauthenticated}
	f.batch = []*Message{{SequenceNumber: 1, Body: []byte("x"), LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}
	var mu sync.Mutex
	var observed error
	r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(e error) {
		mu.Lock()
		observed = e
		mu.Unlock()
	})})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := r.Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("a permanent settle error must stop Run, got %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !errors.Is(observed, ErrUnauthenticated) {
		t.Fatalf("error handler must see the settle error, got %v", observed)
	}
}

// MQLITE-76: the receiver reserves worker capacity BEFORE claiming, so with concurrency 1 it
// does not claim a second message while the only worker is busy (which would let that
// message's lock expire, queued, before it ever runs).
func TestReceiverReservesCapacityBeforeClaim(t *testing.T) {
	f := &fakeSource{unlimited: true}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go newReceiver(f, "q", []ReceiverOption{WithConcurrency(1)}).Run(ctx, func(context.Context, *Message) error {
		entered <- struct{}{}
		<-release // hold the single worker
		return nil
	})
	<-entered // the first message is being handled; the only worker slot is taken
	// The loop is now blocked reserving a slot, so it cannot claim more. This window would
	// catch a regression to claim-before-capacity (calls would climb past 1).
	time.Sleep(250 * time.Millisecond)
	f.mu.Lock()
	calls := f.calls
	f.mu.Unlock()
	close(release)
	if calls != 1 {
		t.Fatalf("receiver claimed %d batches while its only worker was busy; must reserve capacity first (want 1)", calls)
	}
}

// Settlement may overlap the next handler, but the Receiver must keep the
// combined handler-plus-settlement population bounded. With concurrency one,
// two blocked settlements fill the 2C total-inflight budget: the second handler
// must already have run, while a third Receive must not start.
func TestReceiverOverlapsSettlementWithNextHandlerWithinBound(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	releaseSettles := make(chan struct{})
	var cleanupOnce sync.Once
	cleanup := func() {
		cancel()
		cleanupOnce.Do(func() { close(releaseSettles) })
	}
	defer cleanup()

	f := &fakeSource{}
	thirdReceive := make(chan struct{})
	var thirdOnce sync.Once
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		if call <= 2 {
			return []*Message{{SequenceNumber: int64(call), LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}, nil
		}
		thirdOnce.Do(func() { close(thirdReceive) })
		<-callCtx.Done()
		return nil, callCtx.Err()
	}
	settlesStarted := make(chan struct{}, 2)
	f.completeFn = func(settleCtx context.Context) error {
		settlesStarted <- struct{}{}
		select {
		case <-releaseSettles:
			return nil
		case <-settleCtx.Done():
			return settleCtx.Err()
		}
	}
	handlersStarted := make(chan int64, 2)
	runDone := make(chan error, 1)
	go func() {
		runDone <- newReceiver(f, "q", []ReceiverOption{WithConcurrency(1)}).
			Run(ctx, func(_ context.Context, message *Message) error {
				handlersStarted <- message.SequenceNumber
				return nil
			})
	}()

	fail := func(format string, args ...any) {
		cleanup()
		select {
		case <-runDone:
		case <-time.After(time.Second):
		}
		t.Fatalf(format, args...)
	}
	waitHandler := func(want int64) {
		t.Helper()
		select {
		case got := <-handlersStarted:
			if got != want {
				fail("handler sequence = %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			fail("handler %d did not start while the prior settlement was blocked", want)
		}
	}
	waitSettle := func(number int) {
		t.Helper()
		select {
		case <-settlesStarted:
		case <-time.After(time.Second):
			fail("settlement %d did not start", number)
		}
	}

	waitHandler(1)
	waitSettle(1)
	waitHandler(2)
	waitSettle(2)
	select {
	case <-thirdReceive:
		fail("a third Receive started while the 2C total-inflight budget was full")
	case <-time.After(150 * time.Millisecond):
	}

	// Race shutdown with the two settlements releasing total capacity. Even if
	// capacity wins reservePaired's select, Run must re-check cancellation before
	// issuing a third Receive, release both reservations, and join the workers.
	cancel()
	cleanupOnce.Do(func() { close(releaseSettles) })
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not join settlements after release")
	}
	f.mu.Lock()
	receives := f.calls
	f.mu.Unlock()
	if receives != 2 {
		t.Fatalf("receive calls = %d, want two within the 2C bound", receives)
	}
}

// A transport can race cancellation and still decode a successful batch. Once
// Run is canceled, that batch must be dropped and both reservations released;
// user code must never be entered with a delivery claimed after shutdown.
func TestReceiverDropsBatchReturnedAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	receiveStarted := make(chan struct{})
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, _ int, _ string) ([]*Message, error) {
		close(receiveStarted)
		<-callCtx.Done()
		return []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}, nil
	}
	handlerCalled := make(chan struct{}, 1)
	runDone := make(chan error, 1)
	go func() {
		runDone <- newReceiver(f, "q", nil).Run(ctx, func(context.Context, *Message) error {
			handlerCalled <- struct{}{}
			return nil
		})
	}()
	<-receiveStarted
	cancel()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run hung while dropping a post-cancellation batch")
	}
	select {
	case <-handlerCalled:
		t.Fatal("handler ran for a batch returned after cancellation")
	default:
	}
}

// A small prefetch tightens the total pipeline bound rather than always using
// 2C. With C=2 and prefetch=1, three blocked settlements fill C+batch and a
// fourth Receive must wait.
func TestReceiverSmallPrefetchTightensTotalInflightBound(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	releaseSettles := make(chan struct{})
	var cleanupOnce sync.Once
	cleanup := func() {
		cancel()
		cleanupOnce.Do(func() { close(releaseSettles) })
	}
	defer cleanup()

	f := &fakeSource{}
	fourthReceive := make(chan struct{})
	var fourthOnce sync.Once
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		if call <= 3 {
			return []*Message{{SequenceNumber: int64(call), LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}, nil
		}
		fourthOnce.Do(func() { close(fourthReceive) })
		<-callCtx.Done()
		return nil, callCtx.Err()
	}
	settlesStarted := make(chan struct{}, 3)
	f.completeFn = func(settleCtx context.Context) error {
		settlesStarted <- struct{}{}
		select {
		case <-releaseSettles:
			return nil
		case <-settleCtx.Done():
			return settleCtx.Err()
		}
	}
	runDone := make(chan error, 1)
	go func() {
		runDone <- newReceiver(f, "q", []ReceiverOption{WithConcurrency(2), WithPrefetch(1)}).
			Run(ctx, func(context.Context, *Message) error { return nil })
	}()

	for settlement := 1; settlement <= 3; settlement++ {
		select {
		case <-settlesStarted:
		case <-time.After(time.Second):
			cleanup()
			t.Fatalf("settlement %d did not start", settlement)
		}
	}
	select {
	case <-fourthReceive:
		cleanup()
		t.Fatal("a fourth Receive exceeded the C+prefetch total-inflight bound")
	case <-time.After(150 * time.Millisecond):
	}
	cancel()
	cleanupOnce.Do(func() { close(releaseSettles) })
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not join the bounded settlement pipeline")
	}
	f.mu.Lock()
	receives := f.calls
	f.mu.Unlock()
	if receives != 3 {
		t.Fatalf("receive calls = %d, want C+prefetch = 3", receives)
	}
}

func TestReceiverGoexitJoinsAutoRenewBeforeReleasingPipelineSlots(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	renewStarted := make(chan struct{})
	renewCanceled := make(chan struct{})
	allowRenewExit := make(chan struct{})
	renewExited := make(chan struct{})
	var renewOnce sync.Once
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		switch call {
		case 1:
			return []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(40 * time.Millisecond), queue: "q", s: f}}, nil
		case 2:
			return []*Message{{SequenceNumber: 2, LockedUntil: time.Now().Add(time.Hour), queue: "q", s: f}}, nil
		default:
			<-callCtx.Done()
			return nil, callCtx.Err()
		}
	}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		renewOnce.Do(func() { close(renewStarted) })
		<-renewCtx.Done()
		close(renewCanceled)
		<-allowRenewExit
		close(renewExited)
		return time.Time{}, renewCtx.Err()
	}
	secondStarted := make(chan struct{})
	runDone := make(chan error, 1)
	go func() {
		runDone <- newReceiver(f, "q", []ReceiverOption{WithConcurrency(1), WithAutoRenew()}).
			Run(ctx, func(_ context.Context, message *Message) error {
				if message.SequenceNumber == 1 {
					select {
					case <-renewStarted:
					case <-time.After(2 * time.Second):
						cancel()
						return errors.New("renew did not start")
					}
					runtime.Goexit()
				}
				close(secondStarted)
				cancel()
				return nil
			})
	}()
	select {
	case <-renewCanceled:
	case <-time.After(2 * time.Second):
		cancel()
		close(allowRenewExit)
		<-runDone
		t.Fatal("handler Goexit did not cancel auto-renew")
	}
	select {
	case <-secondStarted:
		cancel()
		close(allowRenewExit)
		<-runDone
		t.Fatal("handler Goexit released pipeline capacity before auto-renew joined")
	case <-time.After(100 * time.Millisecond):
	}
	close(allowRenewExit)
	select {
	case <-secondStarted:
	case <-time.After(2 * time.Second):
		cancel()
		<-runDone
		t.Fatal("pipeline did not continue after auto-renew exited")
	}
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	select {
	case <-renewExited:
	default:
		t.Fatal("Run returned before Goexit auto-renew joined")
	}
	f.mu.Lock()
	renews, completes := f.renewCalls, f.completeCalls
	f.mu.Unlock()
	if renews != 1 || completes != 1 {
		t.Fatalf("renew/complete calls = %d/%d, want 1/1", renews, completes)
	}
}

// MQLITE-77: an expected ErrLockLost on settle (the message was redelivered) is NOT fatal —
// the loop keeps consuming and Run ends only on ctx cancellation — but it is still observed.
func TestReceiverLockLostSettleIsNotFatal(t *testing.T) {
	f := &fakeSource{completeErr: ErrLockLost}
	f.batch = []*Message{{SequenceNumber: 1, Body: []byte("x"), LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}
	var mu sync.Mutex
	var observed error
	r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(e error) {
		mu.Lock()
		observed = e
		mu.Unlock()
	})})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := r.Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ErrLockLost settle must be non-fatal; Run should end on ctx, got %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !errors.Is(observed, ErrLockLost) {
		t.Fatalf("observer should still see the lost-lock settle error, got %v", observed)
	}
	if f.completeCalls != 1 {
		t.Fatalf("lock_lost settlement calls = %d, want one without retry", f.completeCalls)
	}
}

// A clean shutdown (ctx cancelled) still ends Run with ctx.Err(), never a spurious fatal —
// the contract this change is careful to preserve.
func TestReceiverGracefulShutdownReturnsCtxErr(t *testing.T) {
	f := &fakeSource{}
	f.batch = []*Message{{SequenceNumber: 1, Body: []byte("x"), LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}
	r := newReceiver(f, "q", nil)
	ctx, cancel := context.WithCancel(context.Background())
	handled := make(chan struct{}, 1)
	errc := make(chan error, 1)
	go func() {
		errc <- r.Run(ctx, func(context.Context, *Message) error {
			select {
			case handled <- struct{}{}:
			default:
			}
			return nil
		})
	}()
	<-handled // a message was processed
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("graceful shutdown must return context.Canceled, got %v", err)
	}
}

// Each receive round must use a fresh, unique attempt id so distinct batches are
// not collapsed by idempotent-receive dedup.
func TestNewAttemptIDUnique(t *testing.T) {
	seen := make(map[string]bool, 1000)
	for i := 0; i < 1000; i++ {
		id := newAttemptID()
		if id == "" {
			t.Fatal("attempt id must be non-empty")
		}
		if seen[id] {
			t.Fatalf("attempt id collided: %s", id)
		}
		seen[id] = true
	}
}

func TestReceiverBackoffGrowsCapsAndJitters(t *testing.T) {
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second}
	for step, expected := range want {
		if got := exponentialBackoff(receiveBackoffBase, receiveBackoffMax, step); got != expected {
			t.Fatalf("receive backoff step %d = %s, want %s", step, got, expected)
		}
	}
	for i := 0; i < 32; i++ {
		got := equalJitterDuration(3 * time.Second)
		if got < 1500*time.Millisecond || got > 3*time.Second {
			t.Fatalf("receive equal jitter = %s, want within 1.5s..3s", got)
		}
	}
	// Renew and settlement retain their established symmetric jitter policy.
	for i := 0; i < 32; i++ {
		got := jitterDuration(time.Second)
		if got < 800*time.Millisecond || got > 1200*time.Millisecond {
			t.Fatalf("managed-operation jitter = %s, want within 800ms..1.2s", got)
		}
	}
}

func TestReceiverRetryScheduleKeepsAttemptAndResetsAfterSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		switch {
		case call <= 6:
			return nil, errors.New("simulated transient receive error")
		case call == 7:
			return nil, nil // a successful empty response ends this receive round
		case call == 8:
			cancel()
			return nil, callCtx.Err()
		default:
			t.Fatalf("unexpected receive call %d", call)
			return nil, errors.New("unexpected receive call")
		}
	}
	r := newReceiver(f, "q", nil)
	r.receiveJitter = func(d time.Duration) time.Duration { return d }
	var waits []time.Duration
	r.receiveWait = func(ctx context.Context, d time.Duration) bool {
		waits = append(waits, d)
		return ctx.Err() == nil
	}
	if err := r.Run(ctx, func(context.Context, *Message) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	wantWaits := []time.Duration{0, 500 * time.Millisecond, time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second}
	if fmt.Sprint(waits) != fmt.Sprint(wantWaits) {
		t.Fatalf("receive waits = %v, want %v", waits, wantWaits)
	}
	f.mu.Lock()
	attempts := append([]string(nil), f.attempts...)
	f.mu.Unlock()
	if len(attempts) != 8 || attempts[0] == "" {
		t.Fatalf("receive attempts = %q, want eight calls with a non-empty id", attempts)
	}
	for i := 1; i < 7; i++ {
		if attempts[i] != attempts[0] {
			t.Fatalf("attempt changed within retry round at call %d: %q != %q", i+1, attempts[i], attempts[0])
		}
	}
	if attempts[7] == attempts[0] || attempts[7] == "" {
		t.Fatalf("attempt after successful round = %q, want fresh non-empty id distinct from %q", attempts[7], attempts[0])
	}
}

func TestReceiverRetryAfterIsBoundedManagedReceivePacing(t *testing.T) {
	r := newReceiver(nil, "q", nil)
	r.receiveJitter = func(d time.Duration) time.Duration { return d }
	for _, tc := range []struct {
		name       string
		failures   int
		err        error
		want       time.Duration
		wantPacing bool
	}{
		{name: "first transport replay", failures: 1, err: errors.New("connection reset"), want: 0},
		{name: "first zero hint remains silent and immediate", failures: 1, err: &HTTPError{StatusCode: 503, retryAfterOK: true}, want: 0},
		{name: "first 503 hint", failures: 1, err: &HTTPError{StatusCode: 503, retryAfter: time.Second, retryAfterOK: true}, want: time.Second, wantPacing: true},
		{name: "429 hint raises generated delay", failures: 2, err: &HTTPError{StatusCode: 429, retryAfter: 2 * time.Second, retryAfterOK: true}, want: 2 * time.Second, wantPacing: true},
		{name: "zero hint does not erase backoff", failures: 2, err: &HTTPError{StatusCode: 503, retryAfterOK: true}, want: 500 * time.Millisecond},
		{name: "server hint may exceed generated cap", failures: 5, err: &HTTPError{StatusCode: 503, retryAfter: 8 * time.Second, retryAfterOK: true}, want: 8 * time.Second, wantPacing: true},
		{name: "server hint is capped", failures: 1, err: &HTTPError{StatusCode: 503, retryAfter: time.Hour, retryAfterOK: true}, want: receiveRetryAfterMax, wantPacing: true},
		{name: "short hint does not lower generated delay", failures: 5, err: &HTTPError{StatusCode: 503, retryAfter: time.Second, retryAfterOK: true}, want: 3 * time.Second},
		{name: "500 ignores hint", failures: 2, err: &HTTPError{StatusCode: 500, retryAfter: 8 * time.Second, retryAfterOK: true}, want: 500 * time.Millisecond},
		{name: "408 ignores hint", failures: 2, err: &HTTPError{StatusCode: 408, retryAfter: 8 * time.Second, retryAfterOK: true}, want: 500 * time.Millisecond},
		{name: "missing hint uses generated delay", failures: 3, err: &HTTPError{StatusCode: 503}, want: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, paced := r.receiveRetryDelay(tc.failures, tc.err)
			if got != tc.want || paced != tc.wantPacing {
				t.Fatalf("receiveRetryDelay(%d, %v) = (%s, %t), want (%s, %t)", tc.failures, tc.err, got, paced, tc.want, tc.wantPacing)
			}
		})
	}

	// A faulty injected jitter cannot violate the generated three-second cap.
	r.receiveJitter = func(time.Duration) time.Duration { return 30 * time.Second }
	if got, paced := r.receiveRetryDelay(10, errors.New("connection reset")); got != 3*time.Second || paced {
		t.Fatalf("generated receive delay = (%s, %t), want (3s, false)", got, paced)
	}
}

func TestReceiverZeroRetryAfterDoesNotReportFirstFailure(t *testing.T) {
	first := &HTTPError{StatusCode: http.StatusServiceUnavailable, retryAfterOK: true}
	terminal := &HTTPError{StatusCode: 600}
	f := &fakeSource{}
	f.receiveFn = func(_ context.Context, call int, _ string) ([]*Message, error) {
		if call == 1 {
			return nil, first
		}
		return nil, terminal
	}
	var observed []error
	r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(err error) { observed = append(observed, err) })})
	r.receiveWait = func(ctx context.Context, delay time.Duration) bool {
		if delay != 0 {
			t.Errorf("first zero-hint delay = %s, want 0", delay)
		}
		return ctx.Err() == nil
	}
	err := r.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if !errors.Is(err, terminal) {
		t.Fatalf("Run = %v, want terminal error %v", err, terminal)
	}
	if len(observed) != 1 || !errors.Is(observed[0], terminal) {
		t.Fatalf("observed errors = %v, want only terminal error %v", observed, terminal)
	}
}

func TestAutoRenewDelayUsesOneThirdAndStaysInsideShortLease(t *testing.T) {
	for _, tc := range []struct {
		name      string
		remaining time.Duration
		want      time.Duration
		tolerance time.Duration
	}{
		{name: "just over one second", remaining: 1010 * time.Millisecond, want: 337 * time.Millisecond, tolerance: 30 * time.Millisecond},
		{name: "minimum cadence", remaining: 120 * time.Millisecond, want: 50 * time.Millisecond, tolerance: 5 * time.Millisecond},
		{name: "near boundary", remaining: 40 * time.Millisecond, want: 20 * time.Millisecond, tolerance: 10 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := autoRenewDelay(time.Now().Add(tc.remaining))
			if got < tc.want-tc.tolerance || got > tc.want+tc.tolerance {
				t.Fatalf("autoRenewDelay(%s) = %s, want %s ± %s", tc.remaining, got, tc.want, tc.tolerance)
			}
		})
	}
}

func TestRenewalDelayDoesNotStartPastWatchdogHeadroom(t *testing.T) {
	state := renewalState{deadline: time.Now().Add(20 * time.Millisecond)}
	horizon := time.Until(state.deadline.Add(-replayLeaseSafety))
	delay := renewalDelay(state)
	if delay != 0 {
		t.Fatalf("20ms lease renewal delay = %s with watchdog horizon %s, want immediate attempt", delay, horizon)
	}
	state.deadlineUntrusted = true
	if delay := renewalDelay(state); delay != renewUntrustedDelay {
		t.Fatalf("untrusted renewal delay = %s, want %s", delay, renewUntrustedDelay)
	}
}

func TestRenewalScheduleReservesObservedRoundTripHeadroom(t *testing.T) {
	state := renewalState{
		deadline:    time.Now().Add(600 * time.Millisecond),
		responseRTT: 400 * time.Millisecond,
	}
	if !needsInitialRenewalGate(state) {
		t.Fatal("tight 600ms horizon with 400ms RTT must renew before handler dispatch")
	}
	if delay := renewalDelay(state); delay != 0 {
		t.Fatalf("tight high-RTT renewal delay = %s, want immediate", delay)
	}

	state = renewalState{
		deadline:    time.Now().Add(time.Second),
		responseRTT: 100 * time.Millisecond,
	}
	if needsInitialRenewalGate(state) {
		t.Fatal("one-second horizon with 100ms RTT has enough dispatch headroom")
	}
	delay := renewalDelay(state)
	if delay < 300*time.Millisecond || delay > 350*time.Millisecond {
		t.Fatalf("comfortable high-RTT renewal delay = %s, want normal one-third cadence", delay)
	}
}

func TestRenewalSchedulePreserves180msLease120msRTTBoundary(t *testing.T) {
	// Pin the original narrow arithmetic without depending on timers being
	// scheduled within its 50ms watchdog headroom on a shared race-test runner.
	state := renewalState{
		deadline:    time.Now().Add(180 * time.Millisecond),
		responseRTT: 120 * time.Millisecond,
	}
	if !needsInitialRenewalGate(state) {
		t.Fatal("180ms lease with 120ms RTT must renew before handler dispatch")
	}
	if delay := renewalDelay(state); delay != 0 {
		t.Fatalf("180ms lease with 120ms RTT renewal delay = %s, want immediate", delay)
	}
}

func TestDateShortLowerBoundUsesDegradedWatchdog(t *testing.T) {
	state := newRenewalState(time.Now().Add(500*time.Millisecond), 150*time.Millisecond, true, false)
	if !state.deadlineUntrusted || !needsInitialRenewalGate(state) {
		t.Fatalf("coarse short state = %+v, want synchronous confirmation in degraded mode", state)
	}
	ctx, cancel := initialRenewalAttemptContext(context.Background(), state)
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("degraded initial renewal has no watchdog")
	}
	remaining := time.Until(deadline)
	if remaining < renewDefaultAttemptTimeout-100*time.Millisecond || remaining > renewDefaultAttemptTimeout+100*time.Millisecond {
		t.Fatalf("degraded initial watchdog = %s, want %s", remaining, renewDefaultAttemptTimeout)
	}
}

func TestUnavailableClockDoesNotMisclassifyShortLeaseAsExact(t *testing.T) {
	state := newRenewalState(time.Now().Add(40*time.Millisecond), 2*time.Millisecond, false, true)
	if state.leaseTooShort {
		t.Fatal("a no-header absolute timestamp must not be treated as an exact pathological lease")
	}
}

func TestExactLeaseInsideSafetyWindowRemainsTooShort(t *testing.T) {
	for _, tc := range []struct {
		name      string
		remaining time.Duration
	}{
		{name: "one millisecond", remaining: time.Millisecond},
		{name: "already expired", remaining: -time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline := time.Now().Add(tc.remaining)
			state := newRenewalState(deadline, time.Millisecond, false, false)
			if !state.leaseTooShort {
				t.Fatalf("new exact state = %+v, want too-short even inside the safety window", state)
			}

			state = renewalState{deadlineUntrusted: true}.acceptRenewal(renewalLease{
				deadline: deadline, responseRTT: time.Millisecond,
			}, time.Now())
			if !state.leaseTooShort {
				t.Fatalf("accepted exact state = %+v, want too-short even inside the safety window", state)
			}
		})
	}
}

func TestInitialRenewalAttemptContextCapsTrustedLease(t *testing.T) {
	ctx, cancel := initialRenewalAttemptContext(context.Background(), renewalState{
		deadline: time.Now().Add(time.Hour),
	})
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("initial renewal context has no deadline")
	}
	remaining := time.Until(deadline)
	if remaining < renewMaxInitialAttemptTimeout-100*time.Millisecond || remaining > renewMaxInitialAttemptTimeout+100*time.Millisecond {
		t.Fatalf("initial renewal watchdog = %s, want cap %s", remaining, renewMaxInitialAttemptTimeout)
	}
}

func TestClientMapsBrokerDeadlineOntoLocalMonotonicClock(t *testing.T) {
	now := time.Now()
	serverNow := now.Add(-2 * time.Second)
	header := make(http.Header)
	header.Set(wire.ServerTimeHeader, strconv.FormatInt(serverNow.UnixMilli(), 10))
	observation := observeServerTime(header, now.Add(-150*time.Millisecond), now)
	deadline, ok := observation.localLeaseDeadline(serverNow.Add(time.Second))
	if !ok {
		t.Fatal("server-time observation was not retained")
	}
	remaining := time.Until(deadline)
	if remaining < 800*time.Millisecond || remaining > 900*time.Millisecond {
		t.Fatalf("mapped remaining lease = %s, want conservative ~849ms", remaining)
	}
}

func TestClientRejectsPathologicallyShortConfirmedLease(t *testing.T) {
	now := time.Now()
	serverNow := now.Add(-2 * time.Second)
	header := make(http.Header)
	header.Set(wire.ServerTimeHeader, strconv.FormatInt(serverNow.UnixMilli(), 10))
	observation := observeServerTime(header, now.Add(-2*time.Millisecond), now)
	deadline, ok := observation.localLeaseDeadline(serverNow.Add(40 * time.Millisecond))
	if !ok {
		t.Fatal("server-time observation was not retained")
	}
	remaining := time.Until(deadline)
	if remaining < 30*time.Millisecond || remaining > 40*time.Millisecond {
		t.Fatalf("mapped short lease = %s, want about 37ms", remaining)
	}
	state := renewalState{deadlineUntrusted: true}.acceptRenewal(renewalLease{deadline: deadline, responseRTT: observation.responseRTT}, time.Now())
	if state.deadlineUntrusted {
		t.Fatal("exact short broker lease must not be confused with coarse/unavailable clock mode")
	}
	if !state.leaseTooShort {
		t.Fatal("confirmed lease below the minimum interval must fail closed instead of hot-looping")
	}
	if delay := renewalDelay(state); delay != 0 {
		t.Fatalf("pathological short-lease delay = %s, want immediate fail-closed decision", delay)
	}
}

func TestClientClockSkewDoesNotManufactureTinyLease(t *testing.T) {
	now := time.Now()
	serverNow := now.Add(-35 * time.Second)
	for _, tc := range []struct {
		name   string
		header http.Header
	}{
		{name: "exact", header: http.Header{wire.ServerTimeHeader: []string{strconv.FormatInt(serverNow.UnixMilli(), 10)}}},
		{name: "date fallback", header: http.Header{"Date": []string{serverNow.UTC().Format(http.TimeFormat)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observation := observeServerTime(tc.header, now.Add(-20*time.Millisecond), now)
			deadline, ok := observation.localLeaseDeadline(serverNow.Add(30 * time.Second))
			if !ok {
				t.Fatal("server-time observation was not retained")
			}
			remaining := time.Until(deadline)
			if remaining < 28*time.Second || remaining > 30*time.Second {
				t.Fatalf("mapped 30s lease = %s, want a normal lease despite 35s clock skew", remaining)
			}
			state := newRenewalState(deadline, observation.responseRTT, observation.coarseClock, false)
			if state.deadlineUntrusted || renewalDelay(state) < 9*time.Second {
				t.Fatalf("mapped state = %+v delay=%s, want trusted non-spinning cadence", state, renewalDelay(state))
			}
		})
	}
}

func TestClientLongPollNeverExtendsLeaseFromLocalWallClock(t *testing.T) {
	// Date is only precise to a second. With a long request RTT, the local clock
	// can fall inside that large uncertainty interval even when it is behind the
	// broker. Treating local wall time as authoritative would then manufacture a
	// longer lease. The conservative server-time upper bound must instead make
	// this deliberately ambiguous lease unusable and force a broker Renew fence.
	now := time.Now()
	serverFloor := now.Truncate(time.Second)
	header := make(http.Header)
	header.Set("Date", serverFloor.UTC().Format(http.TimeFormat))
	observation := observeServerTime(header, now.Add(-10*time.Second), now)
	deadline, ok := observation.localLeaseDeadline(serverFloor.Add(2 * time.Second))
	if !ok {
		t.Fatal("Date observation was not retained")
	}
	if deadline.After(time.Now()) {
		t.Fatalf("ambiguous long-poll deadline = %s, must not be extended past now", deadline)
	}
}

func TestClientLongPollObservationDoesNotContaminateShortRenewal(t *testing.T) {
	now := time.Now()
	serverNow := now.Add(-2 * time.Second)
	header := make(http.Header)
	header.Set(wire.ServerTimeHeader, strconv.FormatInt(serverNow.UnixMilli(), 10))

	longPoll := observeServerTime(header, now.Add(-10*time.Second), now)
	if deadline, ok := longPoll.localLeaseDeadline(serverNow.Add(time.Second)); !ok || deadline.After(now) {
		t.Fatalf("long-poll deadline = %s, %v; want unusable", deadline, ok)
	}

	// A Renew response carries its own short-RTT sample. It must recover a normal
	// lease immediately rather than inherit the long poll's transport padding.
	shortRenew := observeServerTime(header, now.Add(-20*time.Millisecond), now)
	deadline, ok := shortRenew.localLeaseDeadline(serverNow.Add(time.Second))
	if !ok {
		t.Fatal("short-renew observation was not retained")
	}
	remaining := time.Until(deadline)
	if remaining < 900*time.Millisecond || remaining > time.Second {
		t.Fatalf("short-renew remaining lease = %s, want about 979ms", remaining)
	}
}

func TestReceiverRenewStartsBeforeWatchdog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	f := &fakeSource{}
	// Keep the behavioral test comfortably above coarse Windows race-detector
	// scheduling granularity. TestRenewalDelayLeavesWatchdogHeadroom pins the
	// exact 20ms arithmetic without relying on sub-10ms goroutine scheduling.
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(200 * time.Millisecond), queue: "q", s: f}}
	renewed := make(chan struct{})
	var once sync.Once
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		once.Do(func() { close(renewed) })
		return time.Now().Add(200 * time.Millisecond), nil
	}
	f.abandonFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		select {
		case <-renewed:
			return errors.New("handler failed after renewal")
		case <-hctx.Done():
			return hctx.Err()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after Abandon", err)
	}
	if len(observed) != 0 {
		t.Fatalf("observed errors = %v, want none", observed)
	}
	f.mu.Lock()
	renews := f.renewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 1 || completeCalls != 0 || abandonCalls != 1 {
		t.Fatalf("renew/complete/abandon calls = %d/%d/%d, want 1/0/1", renews, completeCalls, abandonCalls)
	}
}

func TestReceiverHighRTTRenewalCompletesBeforeConservativeHorizon(t *testing.T) {
	// Preserve the lease/RTT/handler ratios while giving the real timers enough
	// scheduler headroom under the race detector. The exact original boundary is
	// pinned above; waiting one third of this lease before renewing still fails.
	const lease, responseRTT, handlerTime = 720 * time.Millisecond, 480 * time.Millisecond, 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	f := &fakeSource{renewResponseRTT: responseRTT}
	deadline := time.Now().Add(lease)
	f.batch = []*Message{{
		SequenceNumber: 1, LockedUntil: deadline, localLockedUntil: deadline,
		localLeaseResponseRTT: responseRTT, queue: "q", s: f,
	}}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		timer := time.NewTimer(responseRTT)
		defer timer.Stop()
		select {
		case <-renewCtx.Done():
			return time.Time{}, renewCtx.Err()
		case <-timer.C:
			return time.Now().Add(lease), nil
		}
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	handlerCompleted := false
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		timer := time.NewTimer(handlerTime)
		defer timer.Stop()
		select {
		case <-hctx.Done():
			return hctx.Err()
		case <-timer.C:
			handlerCompleted = true
			return nil
		}
	})
	f.mu.Lock()
	renews, completes := f.renewCalls, f.completeCalls
	f.mu.Unlock()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after Complete; handler completed=%t, renew/complete=%d/%d, observed=%v", err, handlerCompleted, renews, completes, observed)
	}
	if len(observed) != 0 {
		t.Fatalf("observed errors = %v, want none; handler completed=%t, renew/complete=%d/%d", observed, handlerCompleted, renews, completes)
	}
	if !handlerCompleted {
		t.Fatalf("high-RTT conservative lease canceled the handler; renew/complete=%d/%d", renews, completes)
	}
	if renews < 3 || completes != 1 {
		t.Fatalf("renew/complete calls = %d/%d, want at least 3/1", renews, completes)
	}
}

func TestReceiverHighRTTInitialRenewalHonorsConservativeHorizon(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	f := &fakeSource{renewResponseRTT: 120 * time.Millisecond}
	deadline := time.Now().Add(180 * time.Millisecond)
	f.batch = []*Message{{
		SequenceNumber: 1, LockedUntil: deadline, localLockedUntil: deadline,
		localLeaseResponseRTT: 120 * time.Millisecond, queue: "q", s: f,
	}}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		<-renewCtx.Done()
		return time.Time{}, renewCtx.Err()
	}
	handlerCalls := 0
	var observed []error
	started := time.Now()
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})}).Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after watchdog", err)
	}
	elapsed := time.Since(started)
	if elapsed < 120*time.Millisecond || elapsed > 750*time.Millisecond {
		t.Fatalf("trusted high-RTT watchdog fired after %s, want the 180ms lease horizon", elapsed)
	}
	if handlerCalls != 0 {
		t.Fatalf("handler calls = %d, want zero while initial renewal is unconfirmed", handlerCalls)
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
	}
}

func TestReceiverLongPollLowerBoundCanBeRenewedBeforeDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	f := &fakeSource{renewResponseRTT: 20 * time.Millisecond}
	// The full eight-second long poll is conservatively charged as transport
	// uncertainty, so a fresh five-second broker lease has an expired local lower
	// bound. This is not proof that the broker token expired: one bounded Renew may
	// establish a useful horizon before any user work is dispatched.
	f.batch = []*Message{{
		SequenceNumber:        1,
		LockedUntil:           time.Now().Add(5 * time.Second),
		localLockedUntil:      time.Now().Add(-3 * time.Second),
		localLeaseResponseRTT: 8 * time.Second,
		queue:                 "q", s: f,
	}}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		timer := time.NewTimer(20 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return time.Now().Add(5 * time.Second), nil
		case <-renewCtx.Done():
			return time.Time{}, renewCtx.Err()
		}
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	handlerCalls := 0
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
	})}).Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after completion", err)
	}
	if handlerCalls != 1 || len(observed) != 0 {
		t.Fatalf("handler calls/diagnostics = %d/%v, want 1/none", handlerCalls, observed)
	}
	f.mu.Lock()
	renews, completes, abandons := f.renewCalls, f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 1 || completes != 1 || abandons != 0 {
		t.Fatalf("renew/complete/abandon = %d/%d/%d, want 1/1/0", renews, completes, abandons)
	}
}

func TestReceiverFailsClosedBeforeDispatchForPathologicalLease(t *testing.T) {
	for _, tc := range []struct {
		name      string
		remaining time.Duration
	}{
		{name: "forty milliseconds", remaining: 40 * time.Millisecond},
		{name: "one millisecond", remaining: time.Millisecond},
		{name: "already expired", remaining: -time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			f := &fakeSource{renewResponseRTT: time.Millisecond}
			deadline := time.Now().Add(tc.remaining)
			f.batch = []*Message{{
				SequenceNumber: 1, LockedUntil: deadline, localLockedUntil: deadline,
				localLeaseResponseRTT: time.Millisecond, queue: "q", s: f,
			}}
			f.renewDeadlineFn = func(context.Context) (time.Time, error) {
				return time.Now().Add(tc.remaining), nil
			}
			handlerCalls := 0
			var observed []error
			err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				observed = append(observed, err)
				if errors.Is(err, ErrLockLost) {
					cancel()
				}
			})}).Run(ctx, func(context.Context, *Message) error {
				handlerCalls++
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want cancellation after deterministic lock-loss diagnostic", err)
			}
			if handlerCalls != 0 {
				t.Fatalf("handler calls = %d, want zero for an unsafe confirmed lease", handlerCalls)
			}
			if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
				t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
			}
			f.mu.Lock()
			renews, completes, abandons := f.renewCalls, f.completeCalls, f.abandonCalls
			f.mu.Unlock()
			if renews != 1 || completes != 0 || abandons != 0 {
				t.Fatalf("renew/complete/abandon calls = %d/%d/%d, want 1/0/0", renews, completes, abandons)
			}
		})
	}
}

func TestReceiverLegacyRenewalFailsClosedForPathologicalExactLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	f := &fakeSource{}
	deadline := time.Now().Add(40 * time.Millisecond)
	f.batch = []*Message{{
		SequenceNumber: 1, LockedUntil: deadline, localLockedUntil: deadline,
		queue: "q", s: f,
	}}
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		return time.Time{}, ErrUnsupported
	}
	f.renewFn = func(context.Context) error { return nil }
	handlerCalls := 0
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})}).Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after lock-loss diagnostic", err)
	}
	if handlerCalls != 0 {
		t.Fatalf("handler calls = %d, want zero for a legacy short lease", handlerCalls)
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
	}
	f.mu.Lock()
	renews, deadlineRenews := f.renewCalls, f.deadlineRenewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 2 || deadlineRenews != 1 || completeCalls != 0 || abandonCalls != 0 {
		t.Fatalf("renew/deadline/complete/abandon = %d/%d/%d/%d, want 2/1/0/0", renews, deadlineRenews, completeCalls, abandonCalls)
	}
}

func TestReceiverMissingRenewalClockDoesNotEraseExactShortFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	f := &fakeSource{renewClockUnavailable: true}
	deadline := time.Now().Add(40 * time.Millisecond)
	f.batch = []*Message{{
		SequenceNumber: 1, LockedUntil: deadline, localLockedUntil: deadline,
		queue: "q", s: f,
	}}
	// The raw wall-clock value looks generous, but the response no longer has a
	// broker-time observation. It cannot erase the exact short fence learned from
	// the Receive response.
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		return time.Now().Add(130 * time.Second), nil
	}
	handlerCalls := 0
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})}).Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after lock-loss diagnostic", err)
	}
	if handlerCalls != 0 {
		t.Fatalf("handler calls = %d, want zero", handlerCalls)
	}
	if len(observed) != 2 || observed[0].Error() != degradedClockError || !errors.Is(observed[1], ErrLockLost) {
		t.Fatalf("observed errors = %v, want degraded-clock warning then ErrLockLost", observed)
	}
	f.mu.Lock()
	renews, completes, abandons := f.renewCalls, f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 1 || completes != 0 || abandons != 0 {
		t.Fatalf("renew/complete/abandon = %d/%d/%d, want 1/0/0", renews, completes, abandons)
	}
}

func TestParseRetryAfter(t *testing.T) {
	responseDate := time.Date(2026, time.October, 30, 9, 0, 0, 0, time.UTC)
	received := responseDate.Add(250 * time.Millisecond)
	for _, tc := range []struct {
		name         string
		raw          string
		date         string
		receivedAt   time.Time
		want         time.Duration
		wantAccepted bool
	}{
		{name: "delta zero", raw: "0", receivedAt: received, wantAccepted: true},
		{name: "delta seconds", raw: " 3 ", receivedAt: received, want: 3 * time.Second, wantAccepted: true},
		{
			name:         "HTTP date uses response Date",
			raw:          responseDate.Add(5 * time.Second).Format(http.TimeFormat),
			date:         responseDate.Format(http.TimeFormat),
			receivedAt:   responseDate.Add(24 * time.Hour),
			want:         5 * time.Second,
			wantAccepted: true,
		},
		{
			name:         "HTTP date falls back to local receipt",
			raw:          responseDate.Add(2 * time.Second).Format(http.TimeFormat),
			receivedAt:   received,
			want:         1750 * time.Millisecond,
			wantAccepted: true,
		},
		{
			name:         "malformed Date falls back to local receipt",
			raw:          responseDate.Add(2 * time.Second).Format(http.TimeFormat),
			date:         "not-a-date",
			receivedAt:   received,
			want:         1750 * time.Millisecond,
			wantAccepted: true,
		},
		{name: "HTTP date equal to response Date", raw: responseDate.Format(http.TimeFormat), date: responseDate.Format(http.TimeFormat), receivedAt: received, wantAccepted: true},
		{name: "negative delta", raw: "-1", receivedAt: received},
		{name: "explicit plus is malformed", raw: "+1", receivedAt: received},
		{name: "fraction is malformed", raw: "1.5", receivedAt: received},
		{name: "text is malformed", raw: "later", receivedAt: received},
		{name: "delta duration overflow", raw: "9223372037", receivedAt: received},
		{
			name:       "HTTP date duration overflow",
			raw:        time.Date(2500, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat),
			date:       time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat),
			receivedAt: received,
		},
		{
			name:       "past HTTP date",
			raw:        responseDate.Add(-time.Second).Format(http.TimeFormat),
			date:       responseDate.Format(http.TimeFormat),
			receivedAt: received,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := make(http.Header)
			header.Set("Retry-After", tc.raw)
			if tc.date != "" {
				header.Set("Date", tc.date)
			}
			got, ok := parseRetryAfter(header, tc.receivedAt)
			if ok != tc.wantAccepted || got != tc.want {
				t.Fatalf("parseRetryAfter(%q, Date=%q) = %s, %v; want %s, %v", tc.raw, tc.date, got, ok, tc.want, tc.wantAccepted)
			}
		})
	}
}

func TestManagedReceiveRetryAfterStaysStatusScoped(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   bool
	}{
		{status: 429, want: true},
		{status: 503, want: true},
		{status: 408},
		{status: 500},
	} {
		resp := &http.Response{StatusCode: tc.status, Header: make(http.Header)}
		resp.Header.Set("Retry-After", "4")
		err := httpErrorFromResponse(resp, time.Now(), nil)
		got, ok := managedReceiveRetryAfter(err)
		if ok != tc.want {
			t.Fatalf("HTTP %d Retry-After accepted = %v, want %v", tc.status, ok, tc.want)
		}
		if ok && got != 4*time.Second {
			t.Fatalf("HTTP %d Retry-After = %s, want 4s", tc.status, got)
		}
	}
}

func TestManagedReceiverHonorsHTTPRetryAfterAndKeepsAttemptID(t *testing.T) {
	responseDate := time.Date(2026, time.October, 30, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		status     int
		retryAfter string
		date       string
		wantWait   time.Duration
	}{
		{name: "429 delta seconds", status: http.StatusTooManyRequests, retryAfter: "2", wantWait: 2 * time.Second},
		{
			name:       "503 absolute date",
			status:     http.StatusServiceUnavailable,
			retryAfter: responseDate.Add(4 * time.Second).Format(http.TimeFormat),
			date:       responseDate.Format(http.TimeFormat),
			wantWait:   4 * time.Second,
		},
		{name: "429 large delta is capped", status: http.StatusTooManyRequests, retryAfter: "3600", wantWait: receiveRetryAfterMax},
		{
			name:       "503 distant absolute date is capped",
			status:     http.StatusServiceUnavailable,
			retryAfter: responseDate.Add(24 * time.Hour).Format(http.TimeFormat),
			date:       responseDate.Format(http.TimeFormat),
			wantWait:   receiveRetryAfterMax,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requestMu sync.Mutex
			var attempts []string
			calls := 0
			stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.URL.Path != wire.PathReceive {
					t.Errorf("path = %q, want %q", request.URL.Path, wire.PathReceive)
					http.Error(w, "unexpected route", http.StatusNotFound)
					return
				}
				var receiveRequest wire.ReceiveRequest
				if err := json.NewDecoder(request.Body).Decode(&receiveRequest); err != nil {
					t.Errorf("decode Receive request: %v", err)
					http.Error(w, "bad request", http.StatusBadRequest)
					return
				}
				requestMu.Lock()
				calls++
				call := calls
				attempts = append(attempts, receiveRequest.AttemptID)
				requestMu.Unlock()
				switch call {
				case 1:
					w.Header().Set("Retry-After", tc.retryAfter)
					if tc.date != "" {
						w.Header().Set("Date", tc.date)
					}
					w.WriteHeader(tc.status)
					_, _ = fmt.Fprint(w, `{}`)
				case 2:
					_, _ = fmt.Fprint(w, `{"messages":[]}`)
				case 3:
					// A successful empty response ended the prior replay round. Use an
					// out-of-range status to terminate the next round deterministically.
					w.WriteHeader(600)
					_, _ = fmt.Fprint(w, `{}`)
				default:
					t.Errorf("unexpected Receive call %d", call)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer stub.Close()

			client, err := Open(context.Background(), stub.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			receiver := newReceiver(client, "jobs", nil)
			receiver.receiveJitter = func(d time.Duration) time.Duration { return d }
			var waits []time.Duration
			receiver.receiveWait = func(ctx context.Context, d time.Duration) bool {
				waits = append(waits, d)
				return ctx.Err() == nil
			}
			handlerCalls := 0
			err = receiver.Run(context.Background(), func(context.Context, *Message) error {
				handlerCalls++
				return nil
			})
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != 600 {
				t.Fatalf("Run = %v, want terminal HTTP 600", err)
			}
			if len(waits) != 1 || waits[0] != tc.wantWait {
				t.Fatalf("managed Receive waits = %v, want [%s]", waits, tc.wantWait)
			}
			if handlerCalls != 0 {
				t.Fatalf("handler calls = %d, want zero for empty Receive response", handlerCalls)
			}
			requestMu.Lock()
			gotAttempts := append([]string(nil), attempts...)
			requestMu.Unlock()
			if len(gotAttempts) != 3 || gotAttempts[0] == "" || gotAttempts[0] != gotAttempts[1] {
				t.Fatalf("Receive attempt IDs = %q, want first retry to reuse one non-empty ID", gotAttempts)
			}
			if gotAttempts[2] == "" || gotAttempts[2] == gotAttempts[0] {
				t.Fatalf("Receive attempt after empty success = %q, want fresh ID distinct from %q", gotAttempts[2], gotAttempts[0])
			}
		})
	}
}

func TestManagedRetryClassifiesHTTPStatus(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   bool
	}{
		{307, false},
		{400, false},
		{408, true},
		{429, true},
		{499, true},
		{500, true},
		{503, true},
		{599, true},
		{600, true}, // preserve the established renewal/settlement classification
	} {
		err := &HTTPError{StatusCode: tc.status}
		if got := retryableManagedError(err); got != tc.want {
			t.Errorf("HTTP %d retryable = %v, want %v", tc.status, got, tc.want)
		}
	}
	if !retryableManagedError(errors.New("connection reset")) {
		t.Error("transport failure must remain retryable")
	}
	if !retryableManagedError(context.DeadlineExceeded) {
		t.Error("request timeout must remain retryable while the controlling context is live")
	}
	if retryableManagedError(context.Canceled) {
		t.Error("a local context cancellation without an HTTP response must not be retried")
	}
	if err := (&HTTPError{StatusCode: 499, cause: context.Canceled}); !retryableManagedError(err) {
		t.Error("an HTTP 499 response must be retryable even when its body reports cancellation")
	}
	if err := (&HTTPError{StatusCode: 503, cause: ErrPermissionDenied}); !retryableManagedError(err) {
		t.Error("HTTP 503 must be retryable even when an untrusted body maps to permission_denied")
	}
	if err := (&HTTPError{StatusCode: 400, cause: errors.New("mqlite: internal")}); retryableManagedError(err) {
		t.Error("HTTP 400 must not be retryable even when its body claims an internal error")
	}
}

func TestManagedReceiveUsesStrict5xxBoundary(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   bool
	}{
		{499, true},
		{500, true},
		{599, true},
		{600, false},
	} {
		err := &HTTPError{StatusCode: tc.status}
		if got := retryableManagedReceiveError(err); got != tc.want {
			t.Errorf("HTTP %d Receive retryable = %v, want %v", tc.status, got, tc.want)
		}
	}
}

func TestSettlementExhaustionPreservesHTTPStatusClassification(t *testing.T) {
	r := newReceiver(nil, "q", nil)
	for _, tc := range []struct {
		name      string
		err       error
		wantFatal bool
	}{
		{name: "503 overrides permission body", err: &HTTPError{StatusCode: 503, cause: ErrPermissionDenied}},
		{name: "403 permission is fatal", err: &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}, wantFatal: true},
		{name: "embedded permission is fatal", err: ErrPermissionDenied, wantFatal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fatal := false
			r.settleErr(tc.err, func() bool { return false }, func(error, bool) { fatal = true })
			if fatal != tc.wantFatal {
				t.Fatalf("fatal = %v, want %v for %v", fatal, tc.wantFatal, tc.err)
			}
		})
	}
}

func TestReceiverReturnsNonRetryableHTTPError(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, 600} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			httpErr := &HTTPError{StatusCode: status}
			f := &fakeSource{recvErr: httpErr}
			var observed error
			err := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(err error) { observed = err })}).
				Run(context.Background(), func(context.Context, *Message) error { return nil })
			if !errors.Is(err, httpErr) || !errors.Is(observed, httpErr) {
				t.Fatalf("Run/observed = %v/%v, want terminal HTTP %d error", err, observed, status)
			}
			f.mu.Lock()
			calls := f.calls
			f.mu.Unlock()
			if calls != 1 {
				t.Fatalf("non-retryable HTTP %d receive calls = %d, want one", status, calls)
			}
		})
	}
}

func TestReceiverDoesNotRetryPermanent403OrHonorItsHint(t *testing.T) {
	httpErr := &HTTPError{
		StatusCode:   http.StatusForbidden,
		cause:        ErrPermissionDenied,
		retryAfter:   time.Hour,
		retryAfterOK: true,
	}
	f := &fakeSource{recvErr: httpErr}
	r := newReceiver(f, "q", nil)
	waits := 0
	r.receiveWait = func(context.Context, time.Duration) bool {
		waits++
		return true
	}
	err := r.Run(context.Background(), func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("Run = %v, want ErrPermissionDenied", err)
	}
	f.mu.Lock()
	calls := f.calls
	f.mu.Unlock()
	if calls != 1 || waits != 0 {
		t.Fatalf("403 receive calls/waits = %d/%d, want 1/0", calls, waits)
	}
}

func TestReceiverCancellationInterruptsRetryAfterWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	httpErr := &HTTPError{
		StatusCode:   http.StatusServiceUnavailable,
		retryAfter:   time.Hour,
		retryAfterOK: true,
	}
	f := &fakeSource{recvErr: httpErr}
	observed := make(chan error, 1)
	r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(err error) { observed <- err })})
	waiting := make(chan time.Duration, 1)
	r.receiveWait = func(ctx context.Context, d time.Duration) bool {
		waiting <- d
		return waitContext(ctx, d)
	}
	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx, func(context.Context, *Message) error { return nil })
	}()
	select {
	case got := <-waiting:
		if got != receiveRetryAfterMax {
			t.Fatalf("Retry-After wait = %s, want %s cap", got, receiveRetryAfterMax)
		}
	case <-time.After(time.Second):
		t.Fatal("Receiver did not enter Retry-After wait")
	}
	select {
	case got := <-observed:
		if !errors.Is(got, httpErr) {
			t.Fatalf("first paced failure notification = %v, want %v", got, httpErr)
		}
	default:
		t.Fatal("first paced failure was not reported before waiting")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Receiver did not stop after cancellation interrupted Retry-After")
	}
	f.mu.Lock()
	calls := f.calls
	f.mu.Unlock()
	if calls != 1 {
		t.Fatalf("receive calls = %d, want one before canceled wait", calls)
	}
}

func TestReceiverCachesUnsupportedDeadlineRenewal(t *testing.T) {
	f := &fakeSource{}
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		return time.Time{}, ErrUnsupported
	}
	m := &Message{SequenceNumber: 1, queue: "q", lockToken: "token", s: f}
	r := newReceiver(f, "q", nil)
	for i := 0; i < 2; i++ {
		if _, err := r.renewMessage(context.Background(), m); err != nil {
			t.Fatalf("renew %d: %v", i+1, err)
		}
	}
	f.mu.Lock()
	deadlineCalls, allCalls := f.deadlineRenewCalls, f.renewCalls
	f.mu.Unlock()
	if deadlineCalls != 1 || allCalls != 3 {
		t.Fatalf("deadline/all renew calls = %d/%d, want 1/3", deadlineCalls, allCalls)
	}
}

func TestEmbeddedReceiverMapsInjectedClockLeaseToLocalTimeline(t *testing.T) {
	const brokerNow = int64(1_600_000_000_000)
	ctx := context.Background()
	embedded, err := OpenEmbedded(ctx, ":memory:", WithClock(func() int64 { return brokerNow }), WithoutBackground())
	if err != nil {
		t.Fatal(err)
	}
	defer embedded.Close()
	if err := embedded.CreateQueue(ctx, "q", QueueConfig{LockDuration: 2 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if _, err := embedded.SendOne(ctx, "q", OutMessage{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	messages, err := embedded.Receive(ctx, "q")
	if err != nil || len(messages) != 1 {
		t.Fatalf("Receive = %d messages, %v", len(messages), err)
	}
	message := messages[0]
	if want := time.UnixMilli(brokerNow + 2_000); !message.LockedUntil.Equal(want) {
		t.Errorf("public LockedUntil = %v, want broker epoch %v", message.LockedUntil, want)
	}
	remaining := time.Until(message.localLockedUntil)
	if remaining < 1500*time.Millisecond || remaining > 2100*time.Millisecond {
		t.Errorf("local lease horizon = %s, want about 2s", remaining)
	}

	var observed []error
	handlerCalls := 0
	receiver := embedded.Receiver("q", WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
	}))
	receiver.process(ctx, message, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	}, func() {}, func() bool { return false }, func(err error, _ bool) {
		t.Errorf("Receiver stopped: %v", err)
	}, false)
	if handlerCalls != 1 {
		t.Errorf("handler calls = %d, want one", handlerCalls)
	}
	if len(observed) != 0 {
		t.Errorf("Receiver diagnostics = %v, want none", observed)
	}
}

func TestEmbeddedReceiverUsesCommittedRenewDeadline(t *testing.T) {
	now := int64(1_800_000_000_000)
	ctx := context.Background()
	embedded, err := OpenEmbedded(ctx, ":memory:", WithClock(func() int64 { return now }), WithoutBackground())
	if err != nil {
		t.Fatal(err)
	}
	defer embedded.Close()
	if err := embedded.CreateQueue(ctx, "q", QueueConfig{LockDuration: 2 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if _, err := embedded.SendOne(ctx, "q", OutMessage{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	messages, err := embedded.Receive(ctx, "q")
	if err != nil || len(messages) != 1 {
		t.Fatalf("Receive = %d messages, %v", len(messages), err)
	}
	original := messages[0].LockedUntil
	now += 500
	receiver := embedded.Receiver("q")
	lease, err := receiver.renewMessage(ctx, messages[0])
	if err != nil {
		t.Fatal(err)
	}
	remaining := time.Until(lease.deadline)
	if remaining < 1500*time.Millisecond || remaining > 2100*time.Millisecond {
		t.Fatalf("committed local deadline = %v (%s remaining), want about 2s", lease.deadline, remaining)
	}
	if !messages[0].LockedUntil.Equal(original) {
		t.Fatalf("renewal mutated public LockedUntil = %v, want original broker epoch %v", messages[0].LockedUntil, original)
	}
	if err := messages[0].Complete(ctx); err != nil {
		t.Fatal(err)
	}
}

// Settlement receipts make an exact Complete or Abandon replay safe. The managed
// Receiver must replay a transiently failed settlement before reporting it.
func TestReceiverRetriesIdempotentSettlement(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			f := &fakeSource{}
			f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}
			var attempts int
			settle := func(context.Context) error {
				attempts++
				if attempts == 1 {
					return context.DeadlineExceeded
				}
				cancel()
				return nil
			}
			if operation == "complete" {
				f.completeFn = settle
			} else {
				f.abandonFn = settle
			}
			var observed int
			r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(error) {
				observed++
				cancel() // makes the old one-shot implementation fail promptly
			})})
			err := r.Run(ctx, func(context.Context, *Message) error {
				if operation == "abandon" {
					return errors.New("handler failed")
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled after successful replay", err)
			}
			if attempts != 2 || observed != 0 {
				t.Fatalf("%s attempts=%d observed=%d, want 2/0", operation, attempts, observed)
			}
		})
	}
}

// A short outage must not permanently disable auto-renewal while the original
// lease still leaves time for a safe retry.
func TestReceiverRenewRecoversWithinLease(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		firstErr error
	}{
		{name: "transport timeout", firstErr: context.DeadlineExceeded},
		{name: "invalid successful acknowledgement", firstErr: &ambiguousAcknowledgementError{
			operation: "RenewBatch",
			cause:     &invalidSuccessResponseError{cause: errors.New("missing required ok")},
		}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			f := &fakeSource{}
			recovered := make(chan struct{})
			f.renewDeadlineFn = func(context.Context) (time.Time, error) {
				f.mu.Lock()
				calls := f.renewCalls
				f.mu.Unlock()
				if calls == 1 {
					return time.Time{}, testCase.firstErr
				}
				if calls == 2 {
					close(recovered)
				}
				return time.Now().Add(4 * time.Second), nil
			}
			f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(1300 * time.Millisecond), queue: "q", s: f}}
			var observed int
			r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(error) {
				observed++
				cancel() // the old implementation reports and stops after failure one
			})})
			err := r.Run(ctx, func(hctx context.Context, _ *Message) error {
				select {
				case <-recovered:
					cancel()
					return nil
				case <-hctx.Done():
					return hctx.Err()
				}
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			f.mu.Lock()
			renews := f.renewCalls
			f.mu.Unlock()
			if renews != 2 || observed != 0 {
				t.Fatalf("renew calls=%d observed=%d, want 2/0", renews, observed)
			}
		})
	}
}

// Exhausting the known lease cancels only this message, reports one ErrLockLost,
// and skips a terminal settle that can no longer be authoritative.
func TestReceiverRenewExhaustionCancelsOnlyMessage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	f := &fakeSource{renewErr: errors.New("renew transport unavailable"), renewDeadlineFn: func(context.Context) (time.Time, error) {
		return time.Time{}, errors.New("renew transport unavailable")
	}}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(1300 * time.Millisecond), queue: "q", s: f}}
	var observed []error
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})})
	handlerCanceled := make(chan struct{})
	err := r.Run(ctx, func(hctx context.Context, _ *Message) error {
		<-hctx.Done()
		close(handlerCanceled)
		return hctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want cancellation after lock loss", err)
	}
	select {
	case <-handlerCanceled:
	default:
		t.Fatal("lock loss did not cancel the per-message handler context")
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
	}
	f.mu.Lock()
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if completeCalls != 0 || abandonCalls != 0 {
		t.Fatalf("settlement after lost renewal: complete=%d abandon=%d, want 0/0", completeCalls, abandonCalls)
	}
}

// A successful renewal is authoritative proof that the broker still owned the
// token when it committed the renewal. An absolute deadline that looks expired
// locally can instead mean the client clock is ahead of the broker; rejecting
// that acknowledgement would consume every delivery without invoking user code.
func TestReceiverDispatchesAfterSuccessfulRenewalAcrossClockSkew(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true, renewDeadlineFn: func(context.Context) (time.Time, error) {
		return time.Now().Add(-2 * time.Second), nil
	}}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), localLeaseCoarseClock: true, queue: "q", s: f}}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})})
	handlerCalls := 0
	err := r.Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after settlement", err)
	}
	if handlerCalls != 1 {
		t.Fatalf("handler calls = %d, want one", handlerCalls)
	}
	if len(observed) != 0 {
		t.Fatalf("observed errors = %v, want none", observed)
	}
	f.mu.Lock()
	renews, completeCalls, abandonCalls := f.renewCalls, f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews < 1 || completeCalls != 1 || abandonCalls != 0 {
		t.Fatalf("calls renew/complete/abandon = %d/%d/%d, want >=1/1/0", renews, completeCalls, abandonCalls)
	}
}

func TestReceiverClockSkewRenewalAllowsCrossZoneRTT(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), localLeaseCoarseClock: true, queue: "q", s: f}}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		timer := time.NewTimer(150 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return time.Now().Add(-2 * time.Second), nil
		case <-renewCtx.Done():
			return time.Time{}, renewCtx.Err()
		}
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	handlerCompleted := false
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		timer := time.NewTimer(500 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			handlerCompleted = true
			return nil
		case <-hctx.Done():
			return hctx.Err()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after settlement", err)
	}
	if !handlerCompleted {
		t.Fatal("150ms renewal RTT canceled the handler")
	}
	if len(observed) != 0 {
		t.Fatalf("observed errors = %v, want none", observed)
	}
	f.mu.Lock()
	renews, completeCalls := f.renewCalls, f.completeCalls
	f.mu.Unlock()
	if renews < 2 || completeCalls != 1 {
		t.Fatalf("renew/complete calls = %d/%d, want >=2/1", renews, completeCalls)
	}
}

func TestReceiverContinuesRenewingAcrossClockSkew(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), localLeaseCoarseClock: true, queue: "q", s: f}}
	var timesMu sync.Mutex
	var renewTimes []time.Time
	thirdRenew := make(chan struct{})
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		timesMu.Lock()
		renewTimes = append(renewTimes, time.Now())
		if len(renewTimes) == 3 {
			close(thirdRenew)
		}
		timesMu.Unlock()
		return time.Now().Add(-2 * time.Second), nil
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		select {
		case <-thirdRenew:
			return nil
		case <-hctx.Done():
			return hctx.Err()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after settlement", err)
	}
	if len(observed) != 0 {
		t.Fatalf("observed errors = %v, want none", observed)
	}
	timesMu.Lock()
	times := append([]time.Time(nil), renewTimes...)
	timesMu.Unlock()
	if len(times) != 3 {
		t.Fatalf("renew calls = %d, want three", len(times))
	}
	if elapsed := times[2].Sub(times[0]); elapsed < 150*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("three skew-mode renewals took %s, want bounded non-spinning cadence", elapsed)
	}
	f.mu.Lock()
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if completeCalls != 1 || abandonCalls != 0 {
		t.Fatalf("complete/abandon calls = %d/%d, want 1/0", completeCalls, abandonCalls)
	}
}

func TestReceiverClockSkewModeFailsClosedOnTransientRenewalFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), localLeaseCoarseClock: true, queue: "q", s: f}}
	call := 0
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		call++
		if call == 1 {
			return time.Now().Add(-2 * time.Second), nil
		}
		return time.Time{}, errors.New("renew transport unavailable")
	}
	handlerCanceled := make(chan struct{})
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		<-hctx.Done()
		close(handlerCanceled)
		return hctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after lock loss", err)
	}
	select {
	case <-handlerCanceled:
	default:
		t.Fatal("untrusted renewal failure did not cancel the handler")
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
	}
	f.mu.Lock()
	renews := f.renewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 2 || completeCalls != 0 || abandonCalls != 0 {
		t.Fatalf("renew/complete/abandon calls = %d/%d/%d, want 2/0/0", renews, completeCalls, abandonCalls)
	}
}

func TestReceiverTrustedRenewWatchdogCancelsHungHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(300 * time.Millisecond), queue: "q", s: f}}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		<-renewCtx.Done()
		return time.Time{}, renewCtx.Err()
	}
	handlerCanceled := make(chan struct{})
	started := time.Now()
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		<-hctx.Done()
		close(handlerCanceled)
		return hctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after renewal watchdog", err)
	}
	elapsed := time.Since(started)
	if elapsed < 240*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("trusted renewal watchdog fired after %s, want near the 300ms lease horizon", elapsed)
	}
	select {
	case <-handlerCanceled:
	default:
		t.Fatal("trusted renewal watchdog did not cancel the handler")
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
	}
	f.mu.Lock()
	renews := f.renewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 1 || completeCalls != 0 || abandonCalls != 0 {
		t.Fatalf("renew/complete/abandon calls = %d/%d/%d, want 1/0/0", renews, completeCalls, abandonCalls)
	}
}

func TestReceiverUntrustedRenewWatchdogCancelsHungHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), localLeaseCoarseClock: true, queue: "q", s: f}}
	call := 0
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		call++
		if call == 1 {
			return time.Now().Add(-2 * time.Second), nil
		}
		<-renewCtx.Done()
		return time.Time{}, renewCtx.Err()
	}
	handlerCanceled := make(chan struct{})
	started := time.Now()
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		if errors.Is(err, ErrLockLost) {
			cancel()
		}
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		<-hctx.Done()
		close(handlerCanceled)
		return hctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after skew-mode watchdog", err)
	}
	elapsed := time.Since(started)
	if elapsed < time.Second || elapsed > 2*time.Second {
		t.Fatalf("untrusted renewal watchdog fired after %s, want a 250ms probe plus bounded 1s request", elapsed)
	}
	select {
	case <-handlerCanceled:
	default:
		t.Fatal("untrusted renewal watchdog did not cancel the handler")
	}
	if len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
	}
	f.mu.Lock()
	renews := f.renewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renews != 2 || completeCalls != 0 || abandonCalls != 0 {
		t.Fatalf("renew/complete/abandon calls = %d/%d/%d, want 2/0/0", renews, completeCalls, abandonCalls)
	}
}

func TestReceiverInitialRenewalHasWatchdog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), queue: "q", s: f}}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		<-renewCtx.Done()
		return time.Time{}, renewCtx.Err()
	}
	handlerCalls := 0
	var observed []error
	started := time.Now()
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(context.Context, *Message) error {
		handlerCalls++
		return nil
	})
	elapsed := time.Since(started)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after watchdog", err)
	}
	if elapsed < 900*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("initial renewal watchdog fired after %s, want about 1s", elapsed)
	}
	if handlerCalls != 0 || len(observed) != 1 || !errors.Is(observed[0], ErrLockLost) {
		t.Fatalf("handler calls=%d observed=%v, want 0 and one ErrLockLost", handlerCalls, observed)
	}
}

func TestReceiverReplayInitialRenewalUsesMappedLeaseWatchdog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		switch call {
		case 1:
			return nil, errors.New("lost receive response")
		case 2:
			return []*Message{{
				SequenceNumber:   1,
				LockedUntil:      time.Now().Add(-time.Second),
				localLockedUntil: time.Now().Add(10 * time.Second),
				queue:            "q",
				s:                f,
			}}, nil
		default:
			<-callCtx.Done()
			return nil, callCtx.Err()
		}
	}
	f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
		timer := time.NewTimer(1100 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return time.Now().Add(10 * time.Second), nil
		case <-renewCtx.Done():
			return time.Time{}, renewCtx.Err()
		}
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	handlers := 0
	err := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(context.Context, *Message) error {
		handlers++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if handlers != 1 || len(observed) != 0 {
		t.Fatalf("handler calls=%d observed=%v, want 1 and none", handlers, observed)
	}
	f.mu.Lock()
	renews, completeCalls := f.renewCalls, f.completeCalls
	f.mu.Unlock()
	if renews != 1 || completeCalls != 1 {
		t.Fatalf("renew/complete calls = %d/%d, want 1/1", renews, completeCalls)
	}
}

// Complete must wait until a healthy in-flight Renew has returned, avoiding a
// false post-completion lock_lost report without discarding a valid renewal ACK.
func TestReceiverJoinsRenewBeforeSettlement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	renewStarted, allowRenew, renewExited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	f := &fakeSource{}
	f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
		close(renewStarted)
		defer close(renewExited)
		select {
		case <-allowRenew:
			return time.Now().Add(time.Hour), nil
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		}
	}
	settledBeforeJoin := false
	f.completeFn = func(context.Context) error {
		select {
		case <-renewExited:
		default:
			settledBeforeJoin = true
		}
		cancel()
		return nil
	}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(1300 * time.Millisecond), queue: "q", s: f}}
	done := make(chan error, 1)
	go func() {
		done <- newReceiver(f, "q", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(context.Context, *Message) error { <-renewStarted; return nil })
	}()
	<-renewStarted
	select {
	case <-renewExited:
		close(allowRenew)
		<-done
		t.Fatal("normal handoff canceled the healthy renewal")
	case <-time.After(20 * time.Millisecond):
	}
	close(allowRenew)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if settledBeforeJoin {
		t.Fatal("Complete started before the in-flight Renew exited")
	}
}

// A successful renewal reschedules from the committed deadline, not the stale
// interval calculated from the original Receive response.
func TestReceiverRenewReschedulesFromCommittedDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstRenew := make(chan struct{})
	secondRenew := make(chan struct{})
	f := &fakeSource{}
	recordRenew := func() time.Time {
		f.mu.Lock()
		calls := f.renewCalls
		f.mu.Unlock()
		switch calls {
		case 1:
			close(firstRenew)
		case 2:
			close(secondRenew)
		}
		return time.Now().Add(4 * time.Second)
	}
	f.renewFn = func(context.Context) error { recordRenew(); return nil }
	f.renewDeadlineFn = func(context.Context) (time.Time, error) { return recordRenew(), nil }
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(1300 * time.Millisecond), queue: "q", s: f}}
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(hctx context.Context, _ *Message) error {
		select {
		case <-firstRenew:
		case <-hctx.Done():
			return hctx.Err()
		}
		timer := time.NewTimer(1200 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-secondRenew:
			cancel()
			return errors.New("renewal kept the stale one-second ticker")
		case <-timer.C:
			cancel()
			return nil
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	f.mu.Lock()
	renews := f.renewCalls
	f.mu.Unlock()
	if renews != 1 {
		t.Fatalf("renew calls = %d, want one before handler return", renews)
	}
}

// More than two lost Receive responses still replay the exact same broker claim:
// the idempotency key survives every backoff.
func TestReceiverKeepsAttemptIDAcrossBackoff(t *testing.T) {
	f := &fakeSource{failN: 3}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	r := newReceiver(f, "q", nil)
	r.receiveWait = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }
	err := r.Run(ctx, func(context.Context, *Message) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	f.mu.Lock()
	attempts := append([]string(nil), f.attempts...)
	f.mu.Unlock()
	if len(attempts) < 4 {
		t.Fatalf("receive calls = %d, want at least four", len(attempts))
	}
	for i := 1; i < 4; i++ {
		if attempts[i] != attempts[0] {
			t.Fatalf("attempt changed across backoff: %q then %q at call %d", attempts[0], attempts[i], i+1)
		}
	}
}

// A replay can arrive after its original lease expired. It must not enter user
// code; the Receiver starts a fresh receive round instead.
func TestReceiverDropsExpiredAttemptReplay(t *testing.T) {
	testReceiverDropsStaleAttemptReplay(t, time.Now().Add(-time.Second))
}

func TestReceiverDropsZeroDeadlineAttemptReplay(t *testing.T) {
	testReceiverDropsStaleAttemptReplay(t, time.Time{})
}

// A non-zero replay deadline cannot prove freshness against a client wall clock:
// a fast clock makes a live token look expired, while a slow clock makes a stale
// token look live. Let the broker's fenced Renew decide in auto-renew mode.
func TestReceiverAutoRenewFencesAttemptReplayRegardlessOfLocalDeadline(t *testing.T) {
	for _, tc := range []struct {
		name         string
		renewErr     error
		wantHandlers int
		wantComplete int
	}{
		{name: "broker confirms token", wantHandlers: 1, wantComplete: 1},
		{name: "broker rejects token", renewErr: ErrLockLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			f := &fakeSource{}
			f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
				switch call {
				case 1:
					return nil, errors.New("lost receive response")
				case 2:
					// A slow client clock can make an actually stale replay look
					// comfortably live. Replay status, not this timestamp, must force
					// the broker-side renewal fence.
					return []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(time.Hour), queue: "q", s: f}}, nil
				default:
					<-callCtx.Done()
					return nil, callCtx.Err()
				}
			}
			f.renewDeadlineFn = func(context.Context) (time.Time, error) {
				if tc.renewErr != nil {
					return time.Time{}, tc.renewErr
				}
				return time.Now().Add(time.Hour), nil
			}
			f.completeFn = func(context.Context) error {
				cancel()
				return nil
			}
			handlers := 0
			var observed []error
			err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				observed = append(observed, err)
				if errors.Is(err, ErrLockLost) {
					cancel()
				}
			})}).Run(ctx, func(context.Context, *Message) error {
				handlers++
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if handlers != tc.wantHandlers {
				t.Fatalf("handler calls = %d, want %d", handlers, tc.wantHandlers)
			}
			f.mu.Lock()
			completeCalls := f.completeCalls
			attempts := append([]string(nil), f.attempts...)
			f.mu.Unlock()
			if completeCalls != tc.wantComplete {
				t.Fatalf("complete calls = %d, want %d", completeCalls, tc.wantComplete)
			}
			if len(attempts) < 2 || attempts[0] != attempts[1] {
				t.Fatalf("attempt sequence = %q, want exact replay before renewal fence", attempts)
			}
			if tc.renewErr == nil && len(observed) != 0 {
				t.Fatalf("observed errors = %v, want none", observed)
			}
			if tc.renewErr != nil && (len(observed) != 1 || !errors.Is(observed[0], ErrLockLost)) {
				t.Fatalf("observed errors = %v, want one ErrLockLost", observed)
			}
		})
	}
}

func TestReceiverReplayWithoutAutoRenewUsesBrokerFenceAcrossClockSkew(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	f := &fakeSource{renewCoarseClock: true}
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		switch call {
		case 1:
			return nil, errors.New("lost receive response")
		case 2:
			// A fast client clock makes a live replay look expired locally. The
			// broker renewal fence, not that wall-clock comparison, decides.
			return []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Second), localLeaseCoarseClock: true, queue: "q", s: f}}, nil
		default:
			<-callCtx.Done()
			return nil, callCtx.Err()
		}
	}
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		return time.Now().Add(-time.Second), nil
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	handlers := 0
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(context.Context, *Message) error {
		handlers++
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if handlers != 1 || len(observed) != 0 {
		t.Fatalf("handler calls=%d observed=%v, want 1 and none", handlers, observed)
	}
	f.mu.Lock()
	renews, completeCalls := f.renewCalls, f.completeCalls
	f.mu.Unlock()
	if renews != 1 || completeCalls != 1 {
		t.Fatalf("renew/complete calls = %d/%d, want 1/1", renews, completeCalls)
	}
}

func TestReceiverReplayLegacyRenewalKeepsUntrustedCadence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		switch call {
		case 1:
			return nil, errors.New("lost receive response")
		case 2:
			// Simulate a slow client clock: this stale replay appears to have a
			// huge local horizon, which cannot be reused after a legacy Renew.
			return []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(time.Hour), queue: "q", s: f}}, nil
		default:
			<-callCtx.Done()
			return nil, callCtx.Err()
		}
	}
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		return time.Time{}, ErrUnsupported
	}
	var timesMu sync.Mutex
	var legacyRenewTimes []time.Time
	thirdLegacyRenew := make(chan struct{})
	f.renewFn = func(context.Context) error {
		timesMu.Lock()
		legacyRenewTimes = append(legacyRenewTimes, time.Now())
		if len(legacyRenewTimes) == 3 {
			close(thirdLegacyRenew)
		}
		timesMu.Unlock()
		return nil
	}
	f.completeFn = func(context.Context) error {
		cancel()
		return nil
	}
	var observed []error
	err := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		observed = append(observed, err)
		cancel()
	})}).Run(ctx, func(hctx context.Context, _ *Message) error {
		select {
		case <-thirdLegacyRenew:
			return nil
		case <-hctx.Done():
			return hctx.Err()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after settlement", err)
	}
	if len(observed) != 0 {
		t.Fatalf("observed errors = %v, want none", observed)
	}
	timesMu.Lock()
	times := append([]time.Time(nil), legacyRenewTimes...)
	timesMu.Unlock()
	if len(times) != 3 {
		t.Fatalf("legacy Renew calls = %d, want three", len(times))
	}
	if elapsed := times[2].Sub(times[0]); elapsed < 150*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("three legacy skew-mode renewals took %s, want bounded non-spinning cadence", elapsed)
	}
	f.mu.Lock()
	deadlineCalls := f.deadlineRenewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if deadlineCalls != 1 || completeCalls != 1 || abandonCalls != 0 {
		t.Fatalf("deadline-renew/complete/abandon calls = %d/%d/%d, want 1/1/0", deadlineCalls, completeCalls, abandonCalls)
	}
}

func TestReceiverDropsZeroDeadlineOnFirstSuccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	f := &fakeSource{}
	f.receiveFn = func(callCtx context.Context, call int, _ string) ([]*Message, error) {
		switch call {
		case 1:
			return []*Message{{SequenceNumber: 1, queue: "q", s: f}}, nil
		case 2:
			return []*Message{{SequenceNumber: 2, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}, nil
		default:
			<-callCtx.Done()
			return nil, callCtx.Err()
		}
	}
	var handled []int64
	err := newReceiver(f, "q", nil).Run(ctx, func(_ context.Context, message *Message) error {
		handled = append(handled, message.SequenceNumber)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if len(handled) != 1 || handled[0] != 2 {
		t.Fatalf("handled seqs = %v, want only the valid second delivery", handled)
	}
}

func TestReceiverFilterCancellationDropsRemainingBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := &fakeSource{}
	f.batch = []*Message{
		{SequenceNumber: 1, queue: "q", s: f},
		{SequenceNumber: 2, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f},
	}
	handlerCalled := make(chan struct{}, 1)
	err := newReceiver(f, "q", []ReceiverOption{
		WithConcurrency(2),
		WithErrorHandler(func(error) { cancel() }),
	}).Run(ctx, func(context.Context, *Message) error {
		handlerCalled <- struct{}{}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled from filter observer", err)
	}
	select {
	case <-handlerCalled:
		t.Fatal("filter observer canceled Run but a remaining message reached the handler")
	default:
	}
}

func TestReceiverKeepsNearExpiryOnFirstSuccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	f := &fakeSource{}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(time.Millisecond), queue: "q", s: f}}
	err := newReceiver(f, "q", nil).Run(ctx, func(context.Context, *Message) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled after preserving first response", err)
	}
	f.mu.Lock()
	completeCalls := f.completeCalls
	f.mu.Unlock()
	if completeCalls != 1 {
		t.Fatalf("near-expiry first response complete calls = %d, want one", completeCalls)
	}
}

func TestReceiverConfirmsExpiredInitialLeaseBeforeHandler(t *testing.T) {
	for _, tc := range []struct {
		name              string
		legacy            bool
		wantRenewCalls    int
		wantDeadlineCalls int
	}{
		{name: "deadline-bearing", wantRenewCalls: 1, wantDeadlineCalls: 1},
		{name: "legacy fallback", legacy: true, wantRenewCalls: 2, wantDeadlineCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			f := &fakeSource{}
			f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Millisecond), queue: "q", s: f}}
			renewStarted := make(chan struct{})
			allowRenew := make(chan struct{})
			f.renewDeadlineFn = func(renewCtx context.Context) (time.Time, error) {
				if tc.legacy {
					return time.Time{}, ErrUnsupported
				}
				close(renewStarted)
				select {
				case <-allowRenew:
					return time.Now().Add(time.Minute), nil
				case <-renewCtx.Done():
					return time.Time{}, renewCtx.Err()
				}
			}
			f.renewFn = func(renewCtx context.Context) error {
				close(renewStarted)
				select {
				case <-allowRenew:
					return nil
				case <-renewCtx.Done():
					return renewCtx.Err()
				}
			}

			handlerStarted := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- newReceiver(f, "q", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(context.Context, *Message) error {
					close(handlerStarted)
					cancel()
					return nil
				})
			}()
			select {
			case <-renewStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("initial renewal did not start")
			}
			select {
			case <-handlerStarted:
				t.Fatal("handler started before the initial renewal was confirmed")
			case <-time.After(100 * time.Millisecond):
			}
			close(allowRenew)
			select {
			case <-handlerStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("handler did not start after the initial renewal was confirmed")
			}
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			f.mu.Lock()
			renewCalls, deadlineCalls := f.renewCalls, f.deadlineRenewCalls
			completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
			f.mu.Unlock()
			if renewCalls != tc.wantRenewCalls || deadlineCalls != tc.wantDeadlineCalls {
				t.Fatalf("renew/deadline calls = %d/%d, want %d/%d", renewCalls, deadlineCalls, tc.wantRenewCalls, tc.wantDeadlineCalls)
			}
			if completeCalls != 1 || abandonCalls != 0 {
				t.Fatalf("complete/abandon calls = %d/%d, want 1/0", completeCalls, abandonCalls)
			}
		})
	}
}

func TestReceiverInitialRenewalFailureDoesNotDispatch(t *testing.T) {
	for _, tc := range []struct {
		name       string
		renewErr   error
		wantRun    error
		wantNotify error
		forbid     error
	}{
		{name: "transient becomes lock lost", renewErr: errors.New("renew transport unavailable"), wantRun: context.Canceled, wantNotify: ErrLockLost},
		{name: "gateway body stays transient", renewErr: &HTTPError{StatusCode: 503, cause: ErrPermissionDenied}, wantRun: context.Canceled, wantNotify: ErrLockLost, forbid: ErrPermissionDenied},
		{name: "permanent stops receiver", renewErr: ErrPermissionDenied, wantRun: ErrPermissionDenied, wantNotify: ErrPermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			f := &fakeSource{}
			f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Millisecond), queue: "q", s: f}}
			f.renewDeadlineFn = func(context.Context) (time.Time, error) { return time.Time{}, tc.renewErr }
			var observed []error
			handlerCalls := 0
			err := newReceiver(f, "q", []ReceiverOption{
				WithAutoRenew(),
				WithErrorHandler(func(err error) {
					observed = append(observed, err)
					if errors.Is(err, ErrLockLost) {
						cancel()
					}
				}),
			}).Run(ctx, func(context.Context, *Message) error {
				handlerCalls++
				return nil
			})
			if !errors.Is(err, tc.wantRun) {
				t.Fatalf("Run = %v, want %v", err, tc.wantRun)
			}
			if len(observed) != 1 || !errors.Is(observed[0], tc.wantNotify) {
				t.Fatalf("observed = %v, want one %v", observed, tc.wantNotify)
			}
			if tc.forbid != nil && errors.Is(observed[0], tc.forbid) {
				t.Fatalf("observed = %v, must not retain misleading %v classification", observed, tc.forbid)
			}
			f.mu.Lock()
			renewCalls := f.renewCalls
			completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
			f.mu.Unlock()
			if handlerCalls != 0 || renewCalls != 1 || completeCalls != 0 || abandonCalls != 0 {
				t.Fatalf("handler/renew/complete/abandon calls = %d/%d/%d/%d, want 0/1/0/0", handlerCalls, renewCalls, completeCalls, abandonCalls)
			}
		})
	}
}

func TestReceiverCanceledDuringInitialRenewalDoesNotDispatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := &fakeSource{}
	f.batch = []*Message{{SequenceNumber: 1, LockedUntil: time.Now().Add(-time.Millisecond), queue: "q", s: f}}
	renewStarted := make(chan struct{})
	allowRenew := make(chan struct{})
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		close(renewStarted)
		<-allowRenew // Deliberately ignore cancellation like a misbehaving transport.
		return time.Now().Add(time.Minute), nil
	}
	handlerStarted := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- newReceiver(f, "q", []ReceiverOption{WithAutoRenew()}).Run(ctx, func(context.Context, *Message) error {
			close(handlerStarted)
			return nil
		})
	}()
	select {
	case <-renewStarted:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("initial renewal did not start")
	}
	cancel()
	close(allowRenew)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancellation during initial renewal")
	}
	select {
	case <-handlerStarted:
		t.Fatal("handler started from a renewal acknowledgement returned after cancellation")
	default:
	}
	f.mu.Lock()
	renewCalls := f.renewCalls
	completeCalls, abandonCalls := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if renewCalls != 1 || completeCalls != 0 || abandonCalls != 0 {
		t.Fatalf("renew/complete/abandon calls = %d/%d/%d, want 1/0/0", renewCalls, completeCalls, abandonCalls)
	}
}

func testReceiverDropsStaleAttemptReplay(t *testing.T, staleDeadline time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	f := &fakeSource{}
	if !staleDeadline.IsZero() {
		f.renewDeadlineFn = func(context.Context) (time.Time, error) {
			return time.Time{}, ErrLockLost
		}
	}
	f.receiveFn = func(ctx context.Context, call int, _ string) ([]*Message, error) {
		switch call {
		case 1, 2:
			return nil, errors.New("lost receive response")
		case 3:
			return []*Message{{SequenceNumber: 1, LockedUntil: staleDeadline, queue: "q", s: f}}, nil
		case 4:
			return []*Message{{SequenceNumber: 2, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f}}, nil
		default:
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	var handled []int64
	err := newReceiver(f, "q", nil).Run(ctx, func(_ context.Context, message *Message) error {
		handled = append(handled, message.SequenceNumber)
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if len(handled) != 1 || handled[0] != 2 {
		t.Fatalf("handled seqs = %v, want [2]", handled)
	}
	f.mu.Lock()
	attempts := append([]string(nil), f.attempts...)
	f.mu.Unlock()
	if len(attempts) < 4 || attempts[0] != attempts[1] || attempts[1] != attempts[2] || attempts[3] == attempts[2] {
		t.Fatalf("attempt sequence = %q, want same ID through replay then a fresh round", attempts)
	}
}

// A broken source must not return more messages than the Receiver reserved:
// extra workers would otherwise block forever releasing slots never acquired.
func TestReceiverRejectsBatchAboveReservedCapacity(t *testing.T) {
	f := &fakeSource{}
	f.batch = []*Message{
		{SequenceNumber: 1, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f},
		{SequenceNumber: 2, LockedUntil: time.Now().Add(30 * time.Second), queue: "q", s: f},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	handled := 0
	go func() {
		errCh <- newReceiver(f, "q", []ReceiverOption{WithConcurrency(1)}).Run(ctx, func(context.Context, *Message) error {
			handled++
			return nil
		})
	}()
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "returned 2 messages") {
			t.Fatalf("Run = %v, want oversized receive-batch protocol error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run hung after source returned more messages than reserved")
	}
	if handled != 0 {
		t.Fatalf("handlers called = %d, want zero", handled)
	}
}

// ─── broker http.Server hardening (review F9 / MQLITE-64) ──────────────────────

// Serve's http.Server must carry the Slowloris/keep-alive hardening defaults.
// White-box: newHTTPServer is unexported, and these fields are set nowhere else.
func TestServeHTTPServerHardening(t *testing.T) {
	hs := newHTTPServer(":0", nil)
	if hs.ReadHeaderTimeout <= 0 {
		t.Fatal("ReadHeaderTimeout must be set (Slowloris)")
	}
	if hs.IdleTimeout <= 0 {
		t.Fatal("IdleTimeout must be set (dead keep-alive reclaim)")
	}
	// ReadTimeout bounds the whole request read (slow-drip body); it only covers
	// reading the request, so it doesn't touch a Receive long-poll (that wait + the
	// response come after). WriteTimeout MUST stay 0 — it would cap the response and
	// break the 20s long-poll (MQLITE-88).
	if hs.ReadTimeout <= 0 {
		t.Fatal("ReadTimeout must be set (slow-drip body); it doesn't affect the long-poll")
	}
	if hs.WriteTimeout != 0 {
		t.Fatal("WriteTimeout must stay 0: it would cap the response and break the 20s Receive long-poll")
	}
}

// A broker that does not serve one of the receiver's operations is a PERMANENT incompatibility:
// no amount of retrying makes the route appear. Before ErrUnsupported existed such a 404 arrived
// as ErrNotFound, which isPermanent already caught — so introducing the new sentinel without
// classifying it would have quietly turned a clean "this broker is too old" into an infinite
// retry loop (codex).
func TestUnsupportedIsPermanent(t *testing.T) {
	if !isPermanent(ErrUnsupported) {
		t.Error("ErrUnsupported must stop the receive loop: retrying cannot make the route exist")
	}
	// And it stays permanent when wrapped, which is how the client returns it.
	if !isPermanent(fmt.Errorf("%w: /mqlite.v1.QueueService/RenewBatch", ErrUnsupported)) {
		t.Error("a wrapped ErrUnsupported must still be permanent")
	}
	// Sanity: a transient failure is still transient.
	if isPermanent(errors.New("connection reset")) {
		t.Error("a transient error must not stop the loop")
	}
}

// A closed embedded engine surfaces ErrClosed from Receive. Run must treat it as permanent and
// return, not retry the error handler every 500ms forever after Embedded.Close (round-8).
func TestReceiverReturnsOnEngineClosed(t *testing.T) {
	if !isPermanent(ErrClosed) {
		t.Fatal("ErrClosed must be classified permanent so Run stops on engine shutdown")
	}
	f := &fakeSource{recvErr: ErrClosed}
	var observed error
	r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(e error) { observed = e })})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := r.Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Run must return ErrClosed once the engine is closed, got %v", err)
	}
	if !errors.Is(observed, ErrClosed) {
		t.Fatalf("error handler must see ErrClosed, got %v", observed)
	}
}

// The other side of the shutdown-ordering coin (round-8, codex): an ErrClosed captured while the
// Run context was LIVE — the engine was closed under a running receiver — must keep precedence even
// if the caller cancels AFTERWARDS, while a worker still holds wg.Wait open. A late ctx check in
// done() would misfile that genuine engine-close as "just cancellation"; the ordering is therefore
// recorded at capture time, and this test pins it.
//
// The sequencing is deterministic, no sleeps: receive #1 delivers a message (the handler parks on
// its own ctx); receive #2 returns ErrClosed → fail() captures it with the caller context LIVE and
// cancels the run context — which is the handler's own ctx, so the handler wakes ONLY after the
// capture is complete, cancels the caller, and returns. done() then reads a record that says
// "captured before cancellation" and must report ErrClosed.
func TestErrClosedCapturedBeforeCancelKeepsPrecedence(t *testing.T) {
	f := &fakeSource{
		batch:             []*Message{{SequenceNumber: 1, Body: []byte("x"), LockedUntil: time.Now().Add(30 * time.Second), queue: "q"}},
		recvErrAfterBatch: ErrClosed,
	}
	f.batch[0].s = f
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := newReceiver(f, "q", []ReceiverOption{WithConcurrency(2)}).
		Run(ctx, func(hctx context.Context, _ *Message) error {
			<-hctx.Done() // wakes when fail() cancels the run ctx — strictly AFTER the capture
			cancel()      // NOW the caller cancels — after the ErrClosed was already recorded
			return nil
		})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("an ErrClosed captured while the context was live must keep precedence over a LATER "+
			"cancellation; got %v", err)
	}
}

// The tightest version of the ordering hole (round-8, codex): between OBSERVING a permanent
// ErrClosed and recording it, Run used to pass through notify — and the user's error handler may
// itself cancel the context. Sampling the ordering inside fail() then read "after cancel" and Run
// reported context.Canceled for an engine-close that provably came first. The ordering is now
// sampled at observation, before notify, so a cancellation FROM the error handler cannot rewrite
// it. Fully deterministic: the cancel happens synchronously inside the handler.
func TestErrorHandlerCancelDoesNotRewriteOrdering(t *testing.T) {
	f := &fakeSource{recvErr: ErrClosed} // every receive: the engine is closed, context live
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := newReceiver(f, "q", []ReceiverOption{
		WithErrorHandler(func(error) { cancel() }), // the observer reacts by cancelling Run
	}).Run(ctx, func(context.Context, *Message) error { return nil })
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("ErrClosed was observed while the context was live; a cancellation issued BY the "+
			"error handler must not rewrite that ordering. got %v", err)
	}
}

// Permission revocation must terminate every receiver path, including the renew
// goroutine and both handler outcomes, without a same-attempt transient retry.
// A Complete/Abandon failure can race one already-pipelined fresh Receive after
// its handler slot is released; cancellation must stop that long-poll.
func TestPermanentRenewalStopsRunBeforeHandlerCancellation(t *testing.T) {
	var order []string
	r := newReceiver(&fakeSource{}, "q", []ReceiverOption{WithErrorHandler(func(error) {
		order = append(order, "notify")
	})})
	outcome := r.stopRenewal(
		func() { order = append(order, "cancel-handler") },
		ErrPermissionDenied,
		func() bool {
			order = append(order, "sample-caller")
			return false
		},
		func(err error, afterCancel bool) {
			if !errors.Is(err, ErrPermissionDenied) || afterCancel {
				t.Fatalf("fail = (%v, %v), want permission denied before caller cancellation", err, afterCancel)
			}
			order = append(order, "fail-run")
		},
	)
	if !outcome.skipSettlement {
		t.Fatal("permanent renewal failure must skip settlement")
	}
	if got, want := strings.Join(order, ","), "sample-caller,fail-run,cancel-handler,notify"; got != want {
		t.Fatalf("permanent renewal shutdown order = %q, want %q", got, want)
	}
}

func TestReceiverPermissionDeniedStopsEveryPath(t *testing.T) {
	for _, operation := range []string{"receive", "complete", "abandon", "renew"} {
		t.Run(operation, func(t *testing.T) {
			denied := fmt.Errorf("permission revoked: %w", ErrPermissionDenied)
			f := &fakeSource{}
			f.batch = []*Message{{SequenceNumber: 1, Body: []byte("x"), queue: "q", s: f, LockedUntil: time.Now().Add(time.Second)}}
			switch operation {
			case "receive":
				f.recvErr = denied
			case "complete":
				f.completeErr = denied
			case "abandon":
				f.abandonErr = denied
			case "renew":
				f.renewErr = denied
			}
			var observed bool
			r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				if errors.Is(err, ErrPermissionDenied) {
					observed = true
				}
			})})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := r.Run(ctx, func(ctx context.Context, _ *Message) error {
				if operation == "renew" {
					<-ctx.Done()
					return ctx.Err()
				}
				if operation == "abandon" {
					return errors.New("handler failed")
				}
				return nil
			})
			if !errors.Is(err, ErrPermissionDenied) || !observed {
				t.Fatalf("Run = %v, observed = %v", err, observed)
			}
			f.mu.Lock()
			calls := f.calls
			attempts := append([]string(nil), f.attempts...)
			f.mu.Unlock()
			if operation == "receive" || operation == "renew" {
				if calls != 1 {
					t.Fatalf("%s permission failure receive calls = %d, want one", operation, calls)
				}
			} else if calls < 1 || calls > 2 {
				t.Fatalf("%s permission failure receive calls = %d, want at most one pipelined receive", operation, calls)
			}
			if calls == 2 && attempts[0] == attempts[1] {
				t.Fatalf("%s permission failure retried the same receive attempt %q", operation, attempts[0])
			}
		})
	}
}

type legacyRenewObservedTransport struct {
	next    http.RoundTripper
	observe func(*http.Request)
}

func (t legacyRenewObservedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.observe(req)
	return t.next.RoundTrip(req)
}

// Repeated successful legacy Renew replies carry no deadline. Their network
// latency must reduce this RPC's remaining window, not the next lease estimate.
func TestLegacyRenewRetainsLeaseEstimate(t *testing.T) {
	for _, tc := range []struct {
		name         string
		hangAt       int
		wantComplete bool
	}{
		{"repeated-success", 0, true},
		{"hung-renewal-still-obeys-watchdog", 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var claimed bool
			var lockedUntil time.Time
			var renews, batches, completes int
			var callbackErrors []error
			type observedDeadline struct {
				deadline, actualLease time.Time
				present               bool
			}
			var deadlines []observedDeadline
			settled := make(chan struct{}, 1)
			stopServer := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Mqlite-Server-Time-Ms", strconv.FormatInt(time.Now().UnixNano()/int64(time.Millisecond), 10))
				switch req.URL.Path {
				case "/mqlite.v1.QueueService/Receive":
					mu.Lock()
					if claimed {
						mu.Unlock()
						select {
						case <-req.Context().Done():
						case <-stopServer:
						}
						return
					}
					claimed = true
					// This delivery has already spent 100ms of its one-second lease.
					// Renew below always grants the full one-second duration.
					lockedUntil = time.Now().Add(900 * time.Millisecond)
					deadline := lockedUntil.UnixNano() / int64(time.Millisecond)
					mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]interface{}{"messages": []interface{}{map[string]interface{}{
						"seq_number": 1, "body": "eA==", "lock_token": "legacy-token", "locked_until_ms": deadline,
					}}})
				case "/mqlite.v1.QueueService/RenewBatch":
					mu.Lock()
					batches++
					mu.Unlock()
					w.WriteHeader(http.StatusNotFound)
					_, _ = fmt.Fprint(w, `{"message":"no such path: RenewBatch"}`)
				case "/mqlite.v1.QueueService/Renew":
					mu.Lock()
					renews++
					call := renews
					mu.Unlock()
					if call == tc.hangAt {
						select {
						case <-req.Context().Done():
						case <-stopServer:
						}
						return
					}
					mu.Lock()
					valid := time.Now().Before(lockedUntil)
					if valid {
						lockedUntil = time.Now().Add(time.Second)
					}
					mu.Unlock()
					if !valid {
						w.WriteHeader(http.StatusConflict)
						_, _ = fmt.Fprint(w, `{"code":"lock_lost"}`)
						return
					}
					// Delay the response after the broker has extended the lock, so
					// the watchdog must account for response-path network latency.
					select {
					case <-time.After(200 * time.Millisecond):
					case <-req.Context().Done():
						return
					}
					_, _ = fmt.Fprint(w, `{"ok":true}`)
				case "/mqlite.v1.QueueService/Complete":
					mu.Lock()
					valid := time.Now().Before(lockedUntil)
					if valid {
						completes++
					}
					mu.Unlock()
					if !valid {
						w.WriteHeader(http.StatusConflict)
						_, _ = fmt.Fprint(w, `{"code":"lock_lost"}`)
						return
					}
					_, _ = fmt.Fprint(w, `{"ok":true}`)
					settled <- struct{}{}
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			defer close(stopServer)
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			transport := http.DefaultTransport.(*http.Transport).Clone()
			defer transport.CloseIdleConnections()
			observed := legacyRenewObservedTransport{next: transport, observe: func(req *http.Request) {
				if req.URL.Path != "/mqlite.v1.QueueService/Renew" {
					return
				}
				deadline, present := req.Context().Deadline()
				mu.Lock()
				deadlines = append(deadlines, observedDeadline{deadline: deadline, actualLease: lockedUntil, present: present})
				mu.Unlock()
			}}
			client, err := Open(ctx, server.URL, WithHTTPClient(&http.Client{Transport: observed}))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			type handlerResult struct {
				completed bool
				remaining time.Duration
			}
			handlerExit := make(chan handlerResult, 1)
			runDone := make(chan error, 1)
			receiver := client.Receiver("jobs", WithAutoRenew(), WithErrorHandler(func(err error) {
				mu.Lock()
				callbackErrors = append(callbackErrors, err)
				mu.Unlock()
			}))
			go func() {
				runDone <- receiver.Run(ctx, func(handlerCtx context.Context, _ *Message) error {
					var result error
					completed := false
					select {
					case <-time.After(4 * time.Second):
						completed = true
					case <-handlerCtx.Done():
						result = handlerCtx.Err()
					}
					mu.Lock()
					remaining := time.Until(lockedUntil)
					mu.Unlock()
					handlerExit <- handlerResult{completed: completed, remaining: remaining}
					return result
				})
			}()
			var outcome handlerResult
			select {
			case outcome = <-handlerExit:
			case <-ctx.Done():
				t.Fatal("handler did not finish within the test budget")
			}
			if outcome.completed {
				select {
				case <-settled:
				case <-ctx.Done():
					t.Fatal("completed handler did not settle")
				}
			}
			callerErr := ctx.Err()
			cancel()
			if err := <-runDone; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run returned %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			t.Logf("completed=%t remaining=%s renews=%d batch_probes=%d completes=%d callbacks=%v", outcome.completed, outcome.remaining, renews, batches, completes, callbackErrors)
			if batches != 1 || outcome.completed != tc.wantComplete {
				t.Fatalf("legacy renewal outcome: completed=%t want=%t; batch probes=%d", outcome.completed, tc.wantComplete, batches)
			}
			if tc.wantComplete && (completes != 1 || renews < 5 || len(callbackErrors) != 0) {
				t.Fatalf("successful renewals did not retain the lease: complete=%d renews=%d callbacks=%v", completes, renews, callbackErrors)
			}
			if tc.hangAt > 0 {
				if len(deadlines) < tc.hangAt {
					t.Fatalf("missing hung request deadline: %d", len(deadlines))
				}
				captured := deadlines[tc.hangAt-1]
				if !captured.present || captured.deadline.After(captured.actualLease) {
					t.Fatalf("hung request watchdog %s exceeds the last confirmed real lease %s", captured.deadline, captured.actualLease)
				}
			}
			if !tc.wantComplete && (completes != 0 || len(callbackErrors) != 1 || !errors.Is(callbackErrors[0], ErrLockLost) || callerErr != nil) {
				t.Fatalf("hung renewal did not stop independently or settled: complete=%d remaining=%s caller=%v callbacks=%v", completes, outcome.remaining, callerErr, callbackErrors)
			}
		})
	}
}

func TestReceiveValidatesWholeDeliveryBatch(t *testing.T) {
	valid := `{"seq_number":7,"body":"","lock_token":"private-token","locked_until_ms":1,"future":"ignored"}`
	tests := []struct {
		name, body         string
		invalid, needsLock bool
	}{
		{"null-item", `{"messages":[` + valid + `,null]}`, true, false},
		{"zero-id", `{"messages":[` + valid + `,{"seq_number":0,"lock_token":"other"}]}`, true, false},
		{"negative-id", `{"messages":[` + valid + `,{"seq_number":-1,"lock_token":"other"}]}`, true, false},
		{"duplicate-id", `{"messages":[` + valid + `,` + valid + `]}`, true, false},
		{"missing-token", `{"messages":[` + valid + `,{"seq_number":8}]}`, false, true},
		{"empty-bodies-and-unknown-field", `{"messages":[` + valid + `,{"seq_number":8,"body":"","lock_token":"other"}]}`, false, false},
		{"empty-batch", `{"messages":[]}`, false, false},
		{"max-int-and-unordered", `{"messages":[{"seq_number":9223372036854775807,"lock_token":"a"},` + valid + `]}`, false, false},
	}
	for _, method := range []string{"raw-peek", "raw-delete", "deferred", "managed"} {
		for _, tc := range tests {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				var calls int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					atomic.AddInt32(&calls, 1)
					_, _ = io.WriteString(w, tc.body)
				}))
				defer server.Close()
				client, err := Open(context.Background(), server.URL)
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				var messages []*Message
				switch method {
				case "raw-peek":
					messages, err = client.Receive(context.Background(), "jobs", RecvOpts{Max: 2})
				case "raw-delete":
					messages, err = client.Receive(context.Background(), "jobs", RecvOpts{Max: 2, AtMostOnce: true})
				case "deferred":
					messages, err = client.Receive(context.Background(), "jobs", RecvOpts{Pick: []int64{7, 8}, AtMostOnce: true})
				case "managed":
					messages, err = client.receiveOne(context.Background(), "jobs", 2, 0, engine.PeekLock, "stable-attempt")
				}
				wantInvalid := tc.invalid || tc.needsLock && method != "raw-delete"
				if wantInvalid {
					var invalid *invalidSuccessResponseError
					if !errors.As(err, &invalid) || len(messages) != 0 {
						t.Fatalf("bad whole batch escaped: n=%d err=%v", len(messages), err)
					}
					if method == "raw-delete" && !errors.Is(err, ErrOutcomeUnknown) {
						t.Fatalf("destructive receive lost Unknown: %v", err)
					}
					if strings.Contains(err.Error(), "private-token") {
						t.Fatalf("error exposed a fencing token")
					}
				} else if err != nil {
					t.Fatalf("valid delivery rejected: %v", err)
				}
				if got := atomic.LoadInt32(&calls); got != 1 {
					t.Fatalf("requests=%d, want1", got)
				}
			})
		}
	}
}

// ─── bounded settlement confirmation budget ───

// settlementClock advances context deadlines and retry waits without depending
// on scheduler timing or sleeping through multi-second remote confirmations.
type settlementClock struct {
	mu       sync.Mutex
	now      time.Time
	contexts []*settlementTestContext
	timeouts []time.Duration
}
type settlementTestContext struct {
	clock    *settlementClock
	parent   context.Context
	deadline time.Time
	done     chan struct{}
	err      error
}

func (c *settlementTestContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c *settlementTestContext) Done() <-chan struct{}       { return c.done }
func (c *settlementTestContext) Err() error {
	c.clock.mu.Lock()
	err := c.err
	c.clock.mu.Unlock()
	if err != nil {
		return err
	}
	return c.parent.Err()
}
func (c *settlementTestContext) Value(key any) any { return c.parent.Value(key) }
func (c *settlementClock) withTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	c.mu.Lock()
	deadline := c.now.Add(d)
	if limit, ok := parent.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	ctx := &settlementTestContext{clock: c, parent: parent, deadline: deadline, done: make(chan struct{})}
	c.contexts = append(c.contexts, ctx)
	c.timeouts = append(c.timeouts, d)
	c.mu.Unlock()
	return ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if ctx.err == nil {
			ctx.err = context.Canceled
			close(ctx.done)
		}
	}
}
func (c *settlementClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, ctx := range c.contexts {
		if ctx.err == nil && !ctx.deadline.After(c.now) {
			ctx.err = context.DeadlineExceeded
			close(ctx.done)
		}
	}
}
func (c *settlementClock) time() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *settlementClock) wait(ctx context.Context, d time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := deadline.Sub(c.time()); remaining < d {
			d = remaining
		}
	}
	c.advance(d)
	return ctx.Err() == nil
}
func useSettlementClock(r *Receiver) *settlementClock {
	c := &settlementClock{now: time.Now()}
	r.settlement.withTimeout = c.withTimeout
	r.settlement.wait = c.wait
	return c
}

type settlementIdentitySource struct {
	*fakeSource
	identities []string
}

func (s *settlementIdentitySource) complete(ctx context.Context, q string, seq int64, token string) error {
	s.identities = append(s.identities, fmt.Sprintf("complete:%s:%d:%s", q, seq, token))
	return s.fakeSource.complete(ctx, q, seq, token)
}
func (s *settlementIdentitySource) abandon(ctx context.Context, q string, seq int64, token string, delay int64) error {
	s.identities = append(s.identities, fmt.Sprintf("abandon:%s:%d:%s:%d", q, seq, token, delay))
	return s.fakeSource.abandon(ctx, q, seq, token, delay)
}

func TestReceiverSettlementSlowConfirmationBudget(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			f := &fakeSource{}
			source := &settlementIdentitySource{fakeSource: f}
			f.batch = []*Message{{SequenceNumber: 42, LockedUntil: time.Now().Add(time.Minute), queue: "q", lockToken: "same-token", s: source}}
			observed, handlers, attempts, effects := 0, 0, 0, 0
			r := newReceiver(source, "q", []ReceiverOption{WithErrorHandler(func(error) { observed++; cancel() })})
			clock := useSettlementClock(r)
			settle := func(callCtx context.Context) error {
				attempts++
				clock.advance(3 * time.Second)
				if err := callCtx.Err(); err != nil {
					return err
				}
				if attempts == 1 {
					effects++
					return io.EOF
				} // committed; only the acknowledgement is lost
				cancel()
				return nil // exact receipt replay confirms the first effect
			}
			if operation == "complete" {
				f.completeFn = settle
			} else {
				f.abandonFn = settle
			}
			err := r.Run(ctx, func(context.Context, *Message) error {
				handlers++
				if operation == "abandon" {
					return errors.New("handler failure")
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) || observed != 0 || handlers != 1 || attempts != 2 || effects != 1 {
				t.Fatalf("Run=%v observed=%d handlers=%d attempts=%d effects=%d", err, observed, handlers, attempts, effects)
			}
			if len(source.identities) != 2 || source.identities[0] != source.identities[1] {
				t.Fatalf("settlement identity changed: %v", source.identities)
			}
			if len(clock.timeouts) != 3 || clock.timeouts[0] != 30*time.Second || clock.timeouts[1] != 15*time.Second || clock.timeouts[2] != 15*time.Second {
				t.Fatalf("total/attempt budgets=%v, want 30s/15s/15s", clock.timeouts)
			}
			for _, ctx := range clock.contexts {
				if ctx.Err() == nil {
					t.Error("confirmation context timer was not released")
				}
			}
		})
	}
}

// A committed operation can take longer than five seconds to return, and its
// exact receipt replay can be slow too. Reserve half of the total window per
// attempt rather than canceling every otherwise healthy slow request.
func TestReceiverSettlementSlowAttemptHeadroom(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			f := &fakeSource{}
			source := &settlementIdentitySource{fakeSource: f}
			f.batch = []*Message{{SequenceNumber: 42, LockedUntil: time.Now().Add(time.Minute), queue: "q", lockToken: "same-token", s: source}}
			observed, handlers, attempts, effects := 0, 0, 0, 0
			r := newReceiver(source, "q", []ReceiverOption{WithErrorHandler(func(error) { observed++; cancel() })})
			clock := useSettlementClock(r)
			advanceRPC := func(callCtx context.Context, d time.Duration) bool {
				if deadline, ok := callCtx.Deadline(); ok && deadline.Sub(clock.time()) < d {
					d = deadline.Sub(clock.time())
				}
				clock.advance(d)
				return callCtx.Err() == nil
			}
			settle := func(callCtx context.Context) error {
				attempts++
				if attempts == 1 {
					if !advanceRPC(callCtx, time.Second) {
						return callCtx.Err()
					}
					effects++ // provider committed; the response is delayed and then lost
					if !advanceRPC(callCtx, 7*time.Second) {
						return callCtx.Err()
					}
					return io.EOF
				}
				if !advanceRPC(callCtx, 8*time.Second) {
					return callCtx.Err()
				}
				cancel()
				return nil
			}
			if operation == "complete" {
				f.completeFn = settle
			} else {
				f.abandonFn = settle
			}
			err := r.Run(ctx, func(context.Context, *Message) error {
				handlers++
				if operation == "abandon" {
					return errors.New("handler failure")
				}
				return nil
			})
			if !errors.Is(err, context.Canceled) || observed != 0 || handlers != 1 || attempts != 2 || effects != 1 {
				t.Fatalf("Run=%v observed=%d handlers=%d attempts=%d effects=%d", err, observed, handlers, attempts, effects)
			}
			if len(source.identities) != 2 || source.identities[0] != source.identities[1] {
				t.Fatalf("request identity changed: %v", source.identities)
			}
		})
	}
}

func TestReceiverSettlementBudgetDoesNotInventUncertainty(t *testing.T) {
	r := newReceiver(nil, "q", nil)
	clock := useSettlementClock(r)
	ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancel()
	err := r.retrySettlement(ctx, func(context.Context) error { clock.advance(30 * time.Second); return nil })
	if err != nil {
		t.Fatalf("confirmed acknowledgement replaced by deadline: %v", err)
	}
	ctx, cancel = clock.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancel()
	clock.advance(30 * time.Second)
	calls := 0
	err = r.retrySettlement(ctx, func(context.Context) error { calls++; return nil })
	if calls != 0 || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("pre-expired budget calls=%d err=%v", calls, err)
	}
}

func TestReceiverSettlementExhaustionPreservesLastCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"fast EOF", io.EOF}, {"HTTP 503 body is not permanent", &HTTPError{StatusCode: 503, cause: ErrPermissionDenied}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReceiver(nil, "q", nil)
			clock := useSettlementClock(r)
			start := clock.time()
			ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
			defer cancel()
			attempts := 0
			err := r.retrySettlement(ctx, func(context.Context) error { attempts++; return tc.cause })
			if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, tc.cause) {
				t.Fatalf("exhausted error=%v, want outcome unknown and original cause", err)
			}
			if attempts < 2 || clock.time().Sub(start) < 30*time.Second || clock.time().Sub(start) > 31*time.Second {
				t.Fatalf("attempts=%d elapsed=%s", attempts, clock.time().Sub(start))
			}
			if tc.name != "fast EOF" {
				var status *HTTPError
				if !errors.As(err, &status) || status.StatusCode != 503 {
					t.Fatal("HTTP error type lost")
				}
				fatal := false
				r.settleErr(err, func() bool { return false }, func(error, bool) { fatal = true })
				if fatal {
					t.Fatal("transient status became permanent after wrapping")
				}
			}
		})
	}
}

func TestReceiverSettlementAttemptTimeoutAndPermanentBoundary(t *testing.T) {
	r := newReceiver(nil, "q", nil)
	clock := useSettlementClock(r)
	var retryWait time.Duration
	r.settlement.wait = func(ctx context.Context, d time.Duration) bool {
		retryWait += d
		return clock.wait(ctx, d)
	}
	start := clock.time()
	ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
	defer cancel()
	attempts := 0
	var attemptBudgets []time.Duration
	err := r.retrySettlement(ctx, func(callCtx context.Context) error {
		attempts++
		deadline, _ := callCtx.Deadline()
		remaining := deadline.Sub(clock.time())
		if remaining <= 0 || remaining > 15*time.Second {
			t.Fatalf("attempt remaining=%s", remaining)
		}
		attemptBudgets = append(attemptBudgets, remaining)
		clock.advance(remaining)
		return callCtx.Err()
	})
	if attempts != 2 || clock.time().Sub(start) != 30*time.Second || !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("attempts=%d elapsed=%s err=%v", attempts, clock.time().Sub(start), err)
	}
	if retryWait <= 0 || attemptBudgets[0] != 15*time.Second || attemptBudgets[1] != 15*time.Second-retryWait {
		t.Fatalf("blackhole attempt budgets=%v, want first 15s and total-budget-clipped replay", attemptBudgets)
	}
	for _, terminal := range []error{ErrLockLost, ErrUnauthenticated, ErrInvalidArgument, &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}} {
		r := newReceiver(nil, "q", nil)
		clock := useSettlementClock(r)
		ctx, cancel := clock.withTimeout(context.Background(), r.settlement.totalTimeout)
		got := r.retrySettlement(ctx, func(context.Context) error { clock.advance(30 * time.Second); return terminal })
		cancel()
		if !errors.Is(got, terminal) || errors.Is(got, ErrOutcomeUnknown) {
			t.Fatalf("terminal identity lost or marked outcome unknown: %v", got)
		}
	}
}

func TestReceiverSettlementCancellationJoinsConfirmation(t *testing.T) {
	for _, operation := range []string{"complete", "abandon"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := &fakeSource{}
			source := &settlementIdentitySource{fakeSource: f}
			f.batch = []*Message{{SequenceNumber: 7, LockedUntil: time.Now().Add(time.Minute), queue: "q", lockToken: "same-token", s: source}}
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			observed, handlers, attempts := 0, 0, 0
			r := newReceiver(source, "q", []ReceiverOption{WithErrorHandler(func(error) { observed++ })})
			clock := useSettlementClock(r)
			settle := func(callCtx context.Context) error {
				attempts++
				if attempts == 1 {
					if callCtx.Err() != nil {
						t.Error("Run cancellation canceled fresh cleanup context")
					}
					close(entered)
					<-release
				}
				clock.advance(3 * time.Second)
				if err := callCtx.Err(); err != nil {
					return err
				}
				if attempts == 1 {
					return io.EOF
				}
				return nil
			}
			if operation == "complete" {
				f.completeFn = settle
			} else {
				f.abandonFn = settle
			}
			done := make(chan error, 1)
			go func() {
				done <- r.Run(ctx, func(context.Context, *Message) error {
					handlers++
					cancel()
					if operation == "abandon" {
						return context.Canceled
					}
					return nil
				})
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("cleanup did not start")
			}
			select {
			case err := <-done:
				t.Fatalf("Run returned before cleanup was released: %v", err)
			default:
			}
			releaseOnce.Do(func() { close(release) })
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Run did not join cleanup")
			}
			if observed != 0 || handlers != 1 || attempts != 2 || len(source.identities) != 2 || source.identities[0] != source.identities[1] {
				t.Fatalf("observed=%d handlers=%d attempts=%d identities=%v", observed, handlers, attempts, source.identities)
			}
		})
	}
}

// ─── broker server elapsed clock alignment ───

func TestServerElapsedMapsOnlyNetworkUncertainty(t *testing.T) {
	for _, tc := range []struct {
		name         string
		offset       time.Duration
		date         bool
		invalidExact bool
	}{
		{name: "broker behind", offset: -35 * time.Second},
		{name: "broker ahead", offset: 35 * time.Second},
		{name: "Date fallback", offset: -35 * time.Second, date: true},
		{name: "invalid exact clock uses Date", offset: 35 * time.Second, date: true, invalidExact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			received := time.Now()
			server := received.Add(tc.offset).Truncate(time.Millisecond)
			resolution := time.Millisecond
			header := make(http.Header)
			if tc.date {
				server = server.Truncate(time.Second)
				resolution = time.Second
				header.Set("Date", server.UTC().Format(http.TimeFormat))
				if tc.invalidExact {
					header.Set(wire.ServerTimeHeader, "invalid")
				}
			} else {
				header.Set(wire.ServerTimeHeader, strconv.FormatInt(server.UnixNano()/int64(time.Millisecond), 10))
			}
			header.Set("X-Mqlite-Server-Elapsed-Ms", "20000")
			const total = 20400 * time.Millisecond
			observation := observeServerTime(header, received.Add(-total), received)
			// The broker timestamp is sampled after its twenty-second wait.
			// Charge the entire remaining 400ms as network uncertainty; do not
			// charge that wait a second time or assume a symmetric response leg.
			wantUpper := server.Add(resolution).Add(400 * time.Millisecond)
			if !observation.serverUpper.Equal(wantUpper) {
				t.Fatalf("server upper bound = %v, want %v", observation.serverUpper, wantUpper)
			}
			if observation.responseRTT != total {
				t.Fatal("server elapsed changed the full RPC budget used for renewal")
			}
			deadline, ok := observation.localLeaseDeadline(server.Add(3 * time.Second))
			wantDeadline := received.Add(3*time.Second - resolution - 400*time.Millisecond)
			if !ok || deadline.Sub(wantDeadline) > time.Millisecond || wantDeadline.Sub(deadline) > time.Millisecond {
				t.Fatalf("mapped lease = %v, %v, want %v", deadline, ok, wantDeadline)
			}
		})
	}
}

func TestServerElapsedHeaderValidationKeepsUnprovenTimeCharged(t *testing.T) {
	const maxDuration = time.Duration(1<<63 - 1)
	const ordinaryRTT = 1000*time.Millisecond + 500*time.Microsecond
	for _, tc := range []struct {
		name     string
		values   []string
		rtt      time.Duration
		credited time.Duration
	}{
		{name: "missing", rtt: ordinaryRTT},
		{name: "zero", values: []string{"0"}, rtt: ordinaryRTT},
		{name: "valid", values: []string{"700"}, rtt: ordinaryRTT, credited: 700 * time.Millisecond},
		{name: "leading zeroes", values: []string{"000700"}, rtt: ordinaryRTT, credited: 700 * time.Millisecond},
		{name: "floor keeps submillisecond network budget", values: []string{"1000"}, rtt: ordinaryRTT, credited: time.Second},
		{name: "larger than measured RTT", values: []string{"1001"}, rtt: ordinaryRTT},
		{name: "empty", values: []string{""}, rtt: ordinaryRTT},
		{name: "negative", values: []string{"-1"}, rtt: ordinaryRTT},
		{name: "negative zero", values: []string{"-0"}, rtt: ordinaryRTT},
		{name: "explicit plus", values: []string{"+1"}, rtt: ordinaryRTT},
		{name: "leading space", values: []string{" 1"}, rtt: ordinaryRTT},
		{name: "trailing space", values: []string{"1 "}, rtt: ordinaryRTT},
		{name: "fractional", values: []string{"1.0"}, rtt: ordinaryRTT},
		{name: "exponent", values: []string{"1e3"}, rtt: ordinaryRTT},
		{name: "joined values", values: []string{"1, 2"}, rtt: ordinaryRTT},
		{name: "duplicate values", values: []string{"1", "1"}, rtt: ordinaryRTT},
		{name: "non ASCII digits", values: []string{"\u0661"}, rtt: ordinaryRTT},
		{name: "duration conversion overflow", values: []string{"9223372036854775807"}, rtt: ordinaryRTT},
		{name: "unsigned parse overflow", values: []string{"18446744073709551616"}, rtt: ordinaryRTT},
		{name: "maximum valid duration", values: []string{"9223372036854"}, rtt: maxDuration, credited: 9223372036854 * time.Millisecond},
		{name: "overflowing duration beyond maximum RTT", values: []string{"9223372036855"}, rtt: maxDuration},
		{name: "less than one millisecond", values: []string{"1"}, rtt: 500 * time.Microsecond},
		{name: "negative observed RTT", values: []string{"1"}, rtt: -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			received := time.Now()
			server := received.Add(-35 * time.Second).Truncate(time.Millisecond)
			header := make(http.Header)
			header.Set(wire.ServerTimeHeader, strconv.FormatInt(server.UnixNano()/int64(time.Millisecond), 10))
			if tc.values != nil {
				header["X-Mqlite-Server-Elapsed-Ms"] = tc.values
			}
			observation := observeServerTime(header, received.Add(-tc.rtt), received)
			rtt := tc.rtt
			if rtt < 0 {
				rtt = 0
			}
			want := server.Add(time.Millisecond).Add(rtt - tc.credited)
			if !observation.serverUpper.Equal(want) || observation.responseRTT != rtt {
				t.Fatalf("upper=%v RTT=%v, want upper=%v full RTT=%v", observation.serverUpper, observation.responseRTT, want, rtt)
			}
		})
	}
}

func TestServerElapsedNeverCreatesMissingClockOrContaminatesNextResponse(t *testing.T) {
	received := time.Now()
	header := make(http.Header)
	header.Set("X-Mqlite-Server-Elapsed-Ms", "20000")
	missing := observeServerTime(header, received.Add(-20*time.Second), received)
	if !missing.serverUpper.IsZero() || missing.responseRTT != 20*time.Second {
		t.Fatal("elapsed time fabricated a broker clock")
	}
	if _, ok := missing.localLeaseDeadline(received.Add(time.Minute)); ok {
		t.Fatal("a response without a broker clock mapped an absolute lease")
	}
	server := received.Add(-35 * time.Second).Truncate(time.Millisecond)
	header.Set(wire.ServerTimeHeader, strconv.FormatInt(server.UnixNano()/int64(time.Millisecond), 10))
	long := observeServerTime(header, received.Add(-20*time.Second), received)
	if !long.serverUpper.Equal(server.Add(time.Millisecond)) {
		t.Fatal("long request did not discount its own elapsed time")
	}
	// An older broker (or stripped elapsed header) keeps the full RTT, even
	// immediately after an otherwise identical response supplied elapsed time.
	header.Del("X-Mqlite-Server-Elapsed-Ms")
	next := observeServerTime(header, received.Add(-20*time.Millisecond), received)
	if !next.serverUpper.Equal(server.Add(21*time.Millisecond)) || next.responseRTT != 20*time.Millisecond {
		t.Fatal("elapsed observation escaped the response that supplied it")
	}
}

// ─── renew managed leases through terminal settlement confirmation ───

func TestRenewalHandoffStopDoesNotHideInFlightErrors(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response error
		want     error
		fatal    bool
		late     bool
	}{
		{"transient_with_live_lease", &HTTPError{StatusCode: 503}, nil, false, false},
		{"lock_lost", &HTTPError{StatusCode: 409, cause: ErrLockLost}, ErrLockLost, false, false},
		{"unauthenticated", &HTTPError{StatusCode: 401, cause: ErrUnauthenticated}, ErrUnauthenticated, true, false},
		{"permission_denied", &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}, ErrPermissionDenied, true, false},
		{"late_ack_after_deadline", nil, ErrLockLost, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeSource{}
			m := &Message{SequenceNumber: 1, queue: "q", s: f}
			started, release, stop := make(chan struct{}), make(chan struct{}), make(chan struct{})
			f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
				close(started)
				if tc.late {
					<-ctx.Done()
					return time.Now().Add(time.Hour), nil
				}
				<-release
				return time.Time{}, tc.response
			}
			observed := make(chan error, 2)
			order := make(chan string, 2)
			r := newReceiver(f, "q", []ReceiverOption{WithErrorHandler(func(err error) { order <- "notify"; observed <- err })})
			state := newRenewalState(time.Now().Add(200*time.Millisecond), 0, false, false)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan renewalOutcome, 1)
			go func() {
				done <- r.renewLoop(ctx, m, &state, func() {}, func() bool { return false }, func(error, bool) { order <- "fail" }, false, stop)
			}()
			<-started
			// Order is deterministic: quiescence was requested before this RPC finished.
			close(stop)
			close(release)
			select {
			case outcome := <-done:
				if outcome.skipSettlement != (tc.want != nil) {
					t.Fatalf("skipSettlement=%v", outcome.skipSettlement)
				}
			case <-time.After(time.Second):
				t.Fatal("stopped heartbeat did not finish its in-flight response")
			}
			if tc.want == nil {
				if len(observed) != 0 || len(order) != 0 {
					t.Fatal("live transient failure became terminal")
				}
				return
			}
			select {
			case err := <-observed:
				if !errors.Is(err, tc.want) {
					t.Fatalf("error=%v,want %v", err, tc.want)
				}
			default:
				t.Fatal("quiescence swallowed an in-flight failure")
			}
			if tc.fatal {
				if <-order != "fail" || <-order != "notify" {
					t.Fatal("permanent failure ordering changed")
				}
			} else if <-order != "notify" || len(order) != 0 {
				t.Fatal("advisory loss became fatal")
			}
		})
	}
}

func TestSettlementHandoffRetainsLeaseAfterTransientRenewalFailure(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	started, handoffStarted, allowError, settlingRenewed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls int32
	f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			return time.Now().Add(500 * time.Millisecond), nil
		case 2:
			close(started)
			<-allowError
			return time.Time{}, &HTTPError{StatusCode: 503}
		default:
			close(settlingRenewed)
			return time.Now().Add(time.Hour), nil
		}
	}
	f.completeFn = func(ctx context.Context) error {
		select {
		case <-settlingRenewed:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	observed := make(chan error, 2)
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	var once sync.Once
	r.settlement.withTimeout = func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
		once.Do(func() { close(handoffStarted) })
		return context.WithTimeout(ctx, d)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { <-started; return nil }, func() {}, func() bool { return false }, func(error, bool) {}, false)
	}()
	<-handoffStarted
	close(allowError)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handoff did not preserve a live confirmed lease after a transient renewal error")
	}
	if atomic.LoadInt32(&calls) != 3 || len(observed) != 0 {
		t.Fatalf("renew calls/errors=%d/%d", atomic.LoadInt32(&calls), len(observed))
	}
}

func TestSettlementHandoffPreservesFinalRenewalFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		response  error
		want      error
		permanent bool
		late      bool
	}{
		{"lock_lost", &HTTPError{StatusCode: 409, cause: ErrLockLost}, ErrLockLost, false, false},
		{"unauthenticated", &HTTPError{StatusCode: 401, cause: ErrUnauthenticated}, ErrUnauthenticated, true, false},
		{"permission_denied", &HTTPError{StatusCode: 403, cause: ErrPermissionDenied}, ErrPermissionDenied, true, false},
		{"late_ack_after_attempt_deadline", nil, ErrLockLost, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeSource{}
			message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
			started, handlerReturned, allowReturn := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var calls, settled int32
			f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
				if atomic.AddInt32(&calls, 1) == 1 {
					return time.Now().Add(200 * time.Millisecond), nil
				}
				close(started)
				if tc.late {
					<-ctx.Done()
					return time.Now().Add(time.Hour), nil
				}
				<-allowReturn
				return time.Time{}, tc.response
			}
			f.completeFn = func(context.Context) error { atomic.AddInt32(&settled, 1); return nil }
			observed := make(chan error, 2)
			order := make(chan string, 2)
			r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { order <- "notify"; observed <- err })})
			done := make(chan struct{})
			go func() {
				defer close(done)
				r.process(context.Background(), message, func(context.Context, *Message) error { <-started; close(handlerReturned); return nil }, func() {}, func() bool { return false }, func(error, bool) { order <- "fail" }, false)
			}()
			<-handlerReturned
			close(allowReturn)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("handoff failed to join terminal renewal")
			}
			select {
			case err := <-observed:
				if !errors.Is(err, tc.want) {
					t.Fatalf("renewal error=%v, want %v", err, tc.want)
				}
			default:
				t.Fatal("handoff swallowed terminal renewal error")
			}
			if atomic.LoadInt32(&settled) != 0 || len(observed) != 0 {
				t.Fatal("handoff settled after failure or duplicated notification")
			}
			if tc.permanent {
				if <-order != "fail" || <-order != "notify" {
					t.Fatal("permanent failure was not observed before notification")
				}
			} else if <-order != "notify" || len(order) != 0 {
				t.Fatal("advisory renewal failure became fatal")
			}
		})
	}
}

func TestSettlementHandoffSharesConfirmationBudget(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	started, canceled, allowExit := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls, settled, budgets int32
	f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return time.Now().Add(time.Second), nil
		}
		close(started)
		<-ctx.Done()
		close(canceled)
		<-allowExit
		return time.Now().Add(time.Hour), nil
	}
	f.completeFn = func(context.Context) error { atomic.AddInt32(&settled, 1); return nil }
	observed := make(chan error, 2)
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	r.settlement.totalTimeout = 30 * time.Millisecond
	r.settlement.withTimeout = func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
		if d == r.settlement.totalTimeout {
			atomic.AddInt32(&budgets, 1)
		}
		return context.WithTimeout(ctx, d)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { <-started; return nil }, func() {}, func() bool { return false }, func(error, bool) {}, false)
	}()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		close(allowExit)
		t.Fatal("handoff did not cancel at the shared confirmation deadline")
	}
	select {
	case <-done:
		close(allowExit)
		t.Fatal("handoff deadline released its worker before renewal joined")
	case <-time.After(20 * time.Millisecond):
	}
	close(allowExit)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handoff did not join after cancellation")
	}
	if atomic.LoadInt32(&budgets) != 1 || atomic.LoadInt32(&settled) != 0 {
		t.Fatal("handoff reset its budget or attempted settlement after exhaustion")
	}
	select {
	case err := <-observed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("handoff deadline error=%v", err)
		}
	default:
		t.Fatal("exhausted confirmation budget was silent")
	}
}

// A healthy, instantly-returning renewal of a realistic (1s, the minimum
// explicit lock duration) lease must be paced at a fraction of the lease rather
// than re-issued back to back. Each renewal is a write on the broker's single
// remote writer, so a request storm here would amplify load exactly when a slow
// handler needs its lease most. The standalone Go SDK pins the same contract;
// keeping it here makes an engine/client change fail in this repository first.
func TestReceiverRenewalCadenceIsPacedForHealthyShortLease(t *testing.T) {
	const (
		lease   = time.Second
		runtime = 1500 * time.Millisecond
	)
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(lease), queue: "q", s: f}
	var renewCalls int32
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		atomic.AddInt32(&renewCalls, 1)
		return time.Now().Add(lease), nil
	}
	observed := make(chan error, 4)
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	r.process(context.Background(), message, func(ctx context.Context, _ *Message) error {
		select {
		case <-time.After(runtime):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func() {}, func() bool { return false }, func(error, bool) {}, false)

	// Renewal fires near one third of the lease (about 330ms), so a 1.5s handler
	// needs roughly 4-6 calls including the handoff. Tens of calls mean the loop
	// is no longer paced by the lease.
	if got := atomic.LoadInt32(&renewCalls); got < 2 || got > 12 {
		t.Fatalf("renew calls = %d over %v with a %v lease, want a paced 2..12", got, runtime, lease)
	}
	f.mu.Lock()
	completes, abandons := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if completes != 1 || abandons != 0 || len(observed) != 0 {
		t.Fatalf("complete/abandon/errors = %d/%d/%d, want 1/0/0", completes, abandons, len(observed))
	}
}

// Under a realistic 1.5s lease and a measured high-RTT jitter spike (~760ms),
// remaining lease drops below 2*RTT+headroom so renewalDelay returns 0. Because
// real transports measure actual RPC duration as responseRTT, the loop stays
// self-throttled at <= 1/RTT during the spike and immediately returns to paced
// ~1/3-lease cadence once RTT recovers (instead of staying stuck at delay==0).
func TestReceiverRenewalCadenceBoundsHighRTTJitterAndRecovers(t *testing.T) {
	const (
		lease       = 1500 * time.Millisecond
		spikeRemain = 1100 * time.Millisecond
		spikeRTT    = 760 * time.Millisecond
		calmRTT     = 15 * time.Millisecond
		runtime     = 3000 * time.Millisecond
	)
	f := &fakeSource{}
	message := &Message{
		SequenceNumber:        1,
		LockedUntil:           time.Now().Add(lease),
		localLeaseResponseRTT: calmRTT,
		queue:                 "q",
		s:                     f,
	}
	var callsMu sync.Mutex
	var starts []time.Time
	var ends []time.Time
	f.renewLeaseFn = func(ctx context.Context) (renewalLease, error) {
		started := time.Now()
		callsMu.Lock()
		call := len(starts) + 1
		starts = append(starts, started)
		callsMu.Unlock()
		wait := calmRTT
		if call <= 2 {
			wait = spikeRTT
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return renewalLease{}, ctx.Err()
		case <-timer.C:
		}
		finished := time.Now()
		callsMu.Lock()
		ends = append(ends, finished)
		callsMu.Unlock()
		deadline := started.Add(lease)
		if call <= 2 {
			deadline = finished.Add(spikeRemain)
		}
		return renewalLease{
			deadline:    deadline,
			responseRTT: finished.Sub(started),
		}, nil
	}
	observed := make(chan error, 4)
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	r.process(context.Background(), message, func(ctx context.Context, _ *Message) error {
		select {
		case <-time.After(runtime):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func() {}, func() bool { return false }, func(error, bool) {}, false)

	callsMu.Lock()
	gotStarts := append([]time.Time(nil), starts...)
	gotEnds := append([]time.Time(nil), ends...)
	callsMu.Unlock()
	if len(gotStarts) < 4 || len(gotStarts) > 8 {
		t.Fatalf("renew calls = %d over %v across 760ms spike + 15ms recovery, want bounded 4..8", len(gotStarts), runtime)
	}
	if len(gotEnds) >= 3 && len(gotStarts) >= 4 {
		// Call 3 ran at calmRTT (15ms), so call 4 must wait near lease/3 (~490ms),
		// proving recovery from the delay==0 spike branch (a latched 760ms RTT would
		// keep 2*RTT > lease and spin at delay==0).
		if gap := gotStarts[3].Sub(gotEnds[2]); gap < 200*time.Millisecond {
			t.Fatalf("post-recovery renewal gap = %v after calm 15ms call, want paced >= 200ms", gap)
		}
	}
	f.mu.Lock()
	completes, abandons := f.completeCalls, f.abandonCalls
	f.mu.Unlock()
	if completes != 1 || abandons != 0 || len(observed) != 0 {
		t.Fatalf("complete/abandon/errors = %d/%d/%d, want 1/0/0", completes, abandons, len(observed))
	}
}

func TestSettlementHandoffFinishesHealthyRenewal(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	started, handlerReturned, allowReturn, exited := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	canceled := make(chan struct{}, 1)
	var calls int32
	f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			return time.Now().Add(time.Second), nil
		case 2:
			close(started)
			select {
			case <-ctx.Done():
				canceled <- struct{}{}
			case <-allowReturn:
			}
			close(exited)
			return time.Now().Add(time.Hour), nil
		default:
			return time.Now().Add(time.Hour), nil
		}
	}
	var settled int32
	f.completeFn = func(ctx context.Context) error {
		select {
		case <-exited:
		default:
			t.Error("Complete preceded renewal join")
		}
		atomic.AddInt32(&settled, 1)
		// A fresh confirmed lease must replace the old short schedule during handoff.
		select {
		case <-time.After(700 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	observed := make(chan error, 4)
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { <-started; close(handlerReturned); return nil }, func() {}, func() bool { return false }, func(error, bool) {}, false)
	}()
	<-handlerReturned
	select {
	case <-canceled:
		close(allowReturn)
		<-done
		t.Fatal("normal handoff canceled a healthy in-flight renewal")
	case <-time.After(20 * time.Millisecond):
	}
	close(allowReturn)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("healthy renewal did not join before settlement")
	}
	if atomic.LoadInt32(&calls) != 2 || atomic.LoadInt32(&settled) != 1 || len(observed) != 0 {
		t.Fatalf("renew/settle/errors = %d/%d/%d", atomic.LoadInt32(&calls), atomic.LoadInt32(&settled), len(observed))
	}
}

func TestSettlementHandoffAfterRunCancellationJoinsRenewAndRetainsConfirmedLease(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	secondStarted, secondCanceled, allowSecond := make(chan struct{}), make(chan struct{}), make(chan struct{})
	thirdStarted, completeStarted := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(allowSecond) }) }
	defer release()
	var calls int32
	f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
		switch atomic.AddInt32(&calls, 1) {
		case 1:
			return time.Now().Add(time.Second), nil
		case 2:
			close(secondStarted)
			<-ctx.Done()
			close(secondCanceled)
			<-allowSecond
			return time.Now().Add(time.Hour), nil
		default:
			close(thirdStarted)
			return time.Now().Add(2 * time.Second), nil
		}
	}
	f.completeFn = func(context.Context) error {
		close(completeStarted)
		select {
		case <-thirdStarted:
			return nil
		case <-time.After(2 * time.Second):
			return ErrInvalidArgument
		}
	}
	var observed int32
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
		atomic.AddInt32(&observed, 1)
		t.Errorf("handoff error: %v", err)
	})})
	ctx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(ctx, message, func(context.Context, *Message) error { <-secondStarted; cancelRun(); return nil }, func() {}, func() bool { return false }, func(error, bool) {}, false)
	}()
	select {
	case <-secondCanceled:
	case <-time.After(3 * time.Second):
		t.Fatal("handling renewal did not observe handoff cancellation")
	}
	select {
	case <-completeStarted:
		t.Fatal("settlement ran before the handling renewal joined")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement did not use the last confirmed lease after handoff")
	}
	if atomic.LoadInt32(&calls) != 3 || atomic.LoadInt32(&observed) != 0 {
		t.Fatal("handoff lost the confirmed lease or accepted a canceled late renewal")
	}
}

func TestHandlingRenewalGoexitCancelsHandlerAndSkipsSettlement(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	var goexited int32
	f.renewDeadlineFn = func(context.Context) (time.Time, error) {
		atomic.StoreInt32(&goexited, 1)
		runtime.Goexit()
		return time.Time{}, nil
	}
	observed := make(chan error, 4)
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { observed <- err })})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(ctx, message, func(handlerCtx context.Context, _ *Message) error { <-handlerCtx.Done(); return handlerCtx.Err() }, func() {}, func() bool { return false }, func(error, bool) {}, false)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handling heartbeat Goexit did not cancel and join its handler")
	}
	if atomic.LoadInt32(&goexited) != 1 {
		t.Fatal("test did not exercise transport Goexit")
	}
	select {
	case err := <-observed:
		if !errors.Is(err, ErrLockLost) {
			t.Fatalf("aborted heartbeat=%v, want LockLost", err)
		}
	default:
		t.Fatal("aborted handling heartbeat was silent")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.completeCalls != 0 || f.abandonCalls != 0 {
		t.Fatal("aborted heartbeat authorized settlement")
	}
}

func TestSettlementRenewalGoexitDoesNotStrandJoin(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	started := make(chan struct{})
	f.renewDeadlineFn = func(context.Context) (time.Time, error) { close(started); runtime.Goexit(); return time.Time{}, nil }
	f.completeFn = func(context.Context) error { <-started; return nil }
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { t.Errorf("unexpected error: %v", err) })})
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(context.Background(), message, func(context.Context, *Message) error { return nil }, func() {}, func() bool { return false }, func(error, bool) {}, false)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("heartbeat Goexit stranded settlement join")
	}
}

func TestSettlementHeartbeatPermanentFailureStopsRunBeforeNotification(t *testing.T) {
	f := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
	notifyEntered, releaseNotify := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseNotify) }) }
	defer release()
	var receiveContext context.Context
	f.receiveFn = func(ctx context.Context, call int, _ string) ([]*Message, error) {
		if call == 1 {
			receiveContext = ctx
			return []*Message{message}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f.renewDeadlineFn = func(context.Context) (time.Time, error) { return time.Time{}, ErrPermissionDenied }
	f.completeFn = func(context.Context) error { <-notifyEntered; return nil }
	var notifications int32
	r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithConcurrency(1), WithErrorHandler(func(err error) {
		if !errors.Is(err, ErrPermissionDenied) {
			t.Errorf("unexpected error: %v", err)
		}
		if receiveContext == nil || receiveContext.Err() == nil {
			t.Error("Run was not stopped before the permanent renewal notification")
		}
		atomic.AddInt32(&notifications, 1)
		close(notifyEntered)
		<-releaseNotify
	})})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, func(context.Context, *Message) error { return nil }) }()
	select {
	case <-notifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement heartbeat did not report its permanent failure")
	}
	f.mu.Lock()
	calls := f.calls
	f.mu.Unlock()
	select {
	case <-done:
		t.Fatal("Run returned before the notifying heartbeat joined")
	case <-time.After(20 * time.Millisecond):
	}
	f.mu.Lock()
	later := f.calls
	f.mu.Unlock()
	if later != calls {
		t.Fatal("claim started after permanent renewal failure")
	}
	release()
	select {
	case err := <-done:
		if !errors.Is(err, ErrPermissionDenied) {
			t.Fatalf("Run=%v, want original permanent renewal failure", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not join after notification returned")
	}
	if atomic.LoadInt32(&notifications) != 1 {
		t.Fatal("permanent heartbeat failure was not reported exactly once")
	}
}

func TestSettlementPanicAndGoexitJoinHeartbeat(t *testing.T) {
	for _, goexit := range []bool{false, true} {
		name := "panic"
		if goexit {
			name = "Goexit"
		}
		t.Run(name, func(t *testing.T) {
			f := &fakeSource{}
			message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
			started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			f.renewDeadlineFn = func(ctx context.Context) (time.Time, error) {
				close(started)
				<-ctx.Done()
				close(canceled)
				<-release
				return time.Time{}, ctx.Err()
			}
			f.completeFn = func(context.Context) error {
				<-started
				if goexit {
					runtime.Goexit()
				}
				panic("controlled settlement panic")
			}
			r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) { t.Errorf("unexpected error: %v", err) })})
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { _ = recover() }()
				r.process(context.Background(), message, func(context.Context, *Message) error { return nil }, func() {}, func() bool { return false }, func(error, bool) {}, false)
			}()
			select {
			case <-canceled:
			case <-time.After(3 * time.Second):
				t.Fatal("settlement unwind did not cancel its heartbeat")
			}
			select {
			case <-done:
				t.Fatal("settlement unwind returned before its heartbeat exited")
			case <-time.After(20 * time.Millisecond):
			}
			unblock()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("settlement unwind failed to join heartbeat")
			}
		})
	}
}

func TestSettlementRenewalLossIsResolvedByFinalSettlement(t *testing.T) {
	for _, outcome := range []string{"confirmed", "replayed", "lock lost", "unknown"} {
		t.Run(outcome, func(t *testing.T) {
			f := &fakeSource{}
			message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(500 * time.Millisecond), queue: "q", s: f}
			renewLost := make(chan struct{})
			var once sync.Once
			f.renewDeadlineFn = func(context.Context) (time.Time, error) {
				once.Do(func() { close(renewLost) })
				return time.Time{}, ErrLockLost
			}
			attempts := 0
			complete := func(context.Context) error {
				attempts++
				select {
				case <-renewLost:
				case <-time.After(2 * time.Second):
					return ErrInvalidArgument
				}
				switch outcome {
				case "confirmed":
					return nil
				case "replayed":
					if attempts == 1 {
						return errors.New("lost committed settlement acknowledgement")
					}
					return nil
				case "lock lost":
					return ErrLockLost
				default:
					return errors.New("settlement response unavailable")
				}
			}
			f.completeFn = complete
			var mu sync.Mutex
			var observed []error
			r := newReceiver(f, "q", []ReceiverOption{WithAutoRenew(), WithErrorHandler(func(err error) {
				mu.Lock()
				observed = append(observed, err)
				mu.Unlock()
			})})
			if outcome == "unknown" {
				r.settlement.totalTimeout = 350 * time.Millisecond
				r.settlement.attemptTimeout = 100 * time.Millisecond
			}
			handlers := 0
			r.process(context.Background(), message, func(context.Context, *Message) error { handlers++; return nil }, func() {}, func() bool { return false }, func(error, bool) { t.Error("ownership loss must not stop Run") }, false)
			select {
			case <-renewLost:
			default:
				t.Fatal("settlement did not overlap an ownership-losing heartbeat")
			}
			mu.Lock()
			defer mu.Unlock()
			if handlers != 1 {
				t.Fatal("handler repeated")
			}
			if outcome == "confirmed" || outcome == "replayed" {
				if outcome == "replayed" && attempts != 2 {
					t.Fatal("settlement did not replay after the lost acknowledgement")
				}
				if len(observed) != 0 {
					t.Fatalf("own settlement loss was reported: %v", observed)
				}
				return
			}
			if len(observed) != 1 {
				t.Fatalf("observed %d errors, want the single final settlement outcome", len(observed))
			}
			if outcome == "lock lost" {
				if !errors.Is(observed[0], ErrLockLost) {
					t.Fatalf("final error = %v, want lock lost", observed[0])
				}
			} else if !errors.Is(observed[0], ErrOutcomeUnknown) || errors.Is(observed[0], ErrLockLost) {
				t.Fatalf("unconfirmed settlement lost Unknown identity: %v", observed[0])
			}
		})
	}
}

func writeReceiverSettlementResponse(w http.ResponseWriter, rec *httptest.ResponseRecorder) {
	for key, values := range rec.Header() {
		w.Header()[key] = append([]string(nil), values...)
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}

type receiverSettlementBody struct {
	io.ReadCloser
	data []byte
	done func()
}

func (b *receiverSettlementBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.data = append(b.data, p[:n]...)
	if err == io.EOF && b.done != nil {
		var response wire.SettleResponse
		if json.Unmarshal(b.data, &response) == nil && response.Ok {
			b.done()
		}
		b.done = nil
	}
	return n, err
}

type receiverSettlementTransport struct {
	next http.RoundTripper
	ack  func()
}

func (t receiverSettlementTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	response, err := t.next.RoundTrip(req)
	if err == nil && response != nil && response.StatusCode == http.StatusOK && req.URL.Path == wire.PathComplete {
		response.Body = &receiverSettlementBody{ReadCloser: response.Body, done: t.ack}
	}
	return response, err
}

// The delay is before the real engine's fenced Complete, not in the response
// after it committed. Stopping renewal at handler return loses this live token.
func TestReceiverRenewsUntilRealBrokerSettlementConfirmed(t *testing.T) {
	for _, cancelDuringSettlement := range []bool{false, true} {
		name := "normal"
		if cancelDuringSettlement {
			name = "Run canceled during settlement"
		}
		t.Run(name, func(t *testing.T) {
			eng, err := engine.Open(context.Background(), engine.Options{DB: ":memory:", DisableBackground: true})
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			const queue = "settlement-renewal"
			if err = eng.CreateQueue(context.Background(), queue, engine.QueueConfig{LockDurationMs: 1000, MaxDeliveryCount: 1}); err != nil {
				t.Fatal(err)
			}
			if _, err = eng.SendOne(context.Background(), queue, engine.OutMessage{Body: []byte("payload")}); err != nil {
				t.Fatal(err)
			}
			completeStarted := make(chan struct{})
			var completeOnce sync.Once
			var renewCalls atomic.Int64
			handler := server.New(eng, nil).Handler()
			broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == wire.PathComplete {
					completeOnce.Do(func() { close(completeStarted) })
					timer := time.NewTimer(1250 * time.Millisecond)
					defer timer.Stop()
					select {
					case <-timer.C:
					case <-req.Context().Done():
						return
					}
				}
				if req.URL.Path == wire.PathRenewBatch || req.URL.Path == wire.PathRenew {
					renewCalls.Add(1)
				}
				handler.ServeHTTP(w, req)
			}))
			defer broker.Close()
			ack := make(chan struct{})
			var ackOnce sync.Once
			client, err := Open(context.Background(), broker.URL, WithHTTPClient(&http.Client{Transport: receiverSettlementTransport{
				next: broker.Client().Transport,
				ack:  func() { ackOnce.Do(func() { close(ack) }) },
			}}))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithCancel(context.Background())
			var handlers atomic.Int64
			observed := make(chan error, 8)
			runDone := make(chan error, 1)
			go func() {
				runDone <- client.Receiver(queue, WithAutoRenew(), WithConcurrency(1), WithErrorHandler(func(err error) {
					observed <- err
				})).Run(ctx, func(context.Context, *Message) error { handlers.Add(1); return nil })
			}()
			defer func() {
				cancel()
				select {
				case err := <-runDone:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("Run = %v, want context.Canceled", err)
					}
				case <-time.After(5 * time.Second):
					t.Error("Run did not join settlement and renewal")
				}
			}()
			select {
			case <-completeStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("Complete did not start")
			}
			if cancelDuringSettlement {
				cancel()
			}
			select {
			case <-ack:
			case err := <-observed:
				t.Fatalf("live token lost while Complete was waiting: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("Complete did not reach a successful response EOF")
			}
			if handlers.Load() != 1 || renewCalls.Load() == 0 {
				t.Fatalf("handlers=%d renewals=%d", handlers.Load(), renewCalls.Load())
			}
			stats, err := eng.Stats(context.Background(), queue)
			if err != nil || stats.Total != 0 || stats.DeadLettered != 0 {
				t.Fatalf("final queue=%+v err=%v", stats, err)
			}
			select {
			case err := <-observed:
				t.Fatalf("unexpected receiver error: %v", err)
			default:
			}
		})
	}
}

func TestReceiverCoalescesRealPostCommitRenewalLoss(t *testing.T) {
	for _, dropResponse := range []bool{false, true} {
		name := "delayed acknowledgement"
		if dropResponse {
			name = "lost acknowledgement exact replay"
		}
		t.Run(name, func(t *testing.T) {
			eng, err := engine.Open(context.Background(), engine.Options{DB: ":memory:", DisableBackground: true})
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			const queue = "post-commit-renewal"
			if err = eng.CreateQueue(context.Background(), queue, engine.QueueConfig{LockDurationMs: 1000, MaxDeliveryCount: 1}); err != nil {
				t.Fatal(err)
			}
			if _, err = eng.SendOne(context.Background(), queue, engine.OutMessage{Body: []byte("payload")}); err != nil {
				t.Fatal(err)
			}
			renewLost := make(chan struct{})
			var lostOnce sync.Once
			var requestsMu sync.Mutex
			var requests [][]byte
			handler := server.New(eng, nil).Handler()
			broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == wire.PathRenewBatch {
					// Exercise the legacy fenced Renew route's actual HTTP 409 as
					// well as the SDK's established batch-capability fallback.
					http.NotFound(w, req)
					return
				}
				if req.URL.Path != wire.PathComplete && req.URL.Path != wire.PathRenew {
					handler.ServeHTTP(w, req)
					return
				}
				call := 0
				if req.URL.Path == wire.PathComplete {
					body, err := io.ReadAll(req.Body)
					if err != nil {
						http.Error(w, "request read failed", 400)
						return
					}
					req.Body = io.NopCloser(bytes.NewReader(body))
					requestsMu.Lock()
					requests = append(requests, body)
					call = len(requests)
					requestsMu.Unlock()
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req) // the real settlement commits here
				if req.URL.Path == wire.PathRenew && rec.Code == http.StatusConflict {
					lostOnce.Do(func() { close(renewLost) })
				}
				if call == 1 && rec.Code == http.StatusOK {
					select {
					case <-renewLost:
					case <-time.After(2 * time.Second):
					}
					if dropResponse {
						conn, _, err := w.(http.Hijacker).Hijack()
						if err == nil {
							_ = conn.Close()
						}
						return
					}
				}
				writeReceiverSettlementResponse(w, rec)
			}))
			defer broker.Close()
			ack := make(chan struct{})
			var ackOnce sync.Once
			client, err := Open(context.Background(), broker.URL, WithHTTPClient(&http.Client{Transport: receiverSettlementTransport{
				next: broker.Client().Transport, ack: func() { ackOnce.Do(func() { close(ack) }) },
			}}))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithCancel(context.Background())
			observed := make(chan error, 8)
			var handled atomic.Int64
			done := make(chan error, 1)
			go func() {
				done <- client.Receiver(queue, WithAutoRenew(), WithConcurrency(1), WithErrorHandler(func(err error) { observed <- err })).Run(ctx, func(context.Context, *Message) error { handled.Add(1); return nil })
			}()
			defer func() {
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("Run = %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Error("Run did not join")
				}
			}()
			select {
			case <-ack:
			case err := <-observed:
				t.Fatalf("own committed settlement misreported: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("settlement acknowledgement did not arrive")
			}
			select {
			case <-renewLost:
			default:
				t.Fatal("test did not exercise a post-commit Renew 409")
			}
			requestsMu.Lock()
			defer requestsMu.Unlock()
			want := 1
			if dropResponse {
				want = 2
			}
			if len(requests) != want || handled.Load() != 1 {
				t.Fatalf("Complete calls=%d handlers=%d", len(requests), handled.Load())
			}
			for _, request := range requests[1:] {
				if !bytes.Equal(requests[0], request) {
					t.Fatal("settlement replay changed the exact request")
				}
			}
			stats, err := eng.Stats(context.Background(), queue)
			if err != nil || stats.Total != 0 {
				t.Fatalf("queue=%+v err=%v", stats, err)
			}
			select {
			case err := <-observed:
				t.Fatalf("unexpected renewal/settlement error: %v", err)
			default:
			}
		})
	}
}

// ─── batched and ordered initial lease confirmation ───

// TestReceiverInitialConfirmationBatchFitsSharedLease models one remote writer
// already occupied for 400ms followed by 350ms renewal statements. Four
// separately confirmed deliveries cannot all fit their original 1.5s lease;
// one set-based confirmation can, without relaxing an item's watchdog.
func TestReceiverInitialConfirmationBatchFitsSharedLease(t *testing.T) {
	const messages = 4
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var mu sync.Mutex
	var receiveCalls, renewalRequests, handlerCalls, completeCalls int
	var batchSizes []int
	var observed []error
	deadlines := make(map[int64]time.Time)
	handled := make(map[int64]int)
	completed := make(map[int64]int)
	writePermit := make(chan struct{}, 1)
	writePermit <- struct{}{}
	var occupied sync.Once
	allComplete := make(chan struct{})
	failed := make(chan error, 1)
	serverStop := make(chan struct{})
	writeJSON := func(w http.ResponseWriter, started time.Time, value interface{}) {
		now := time.Now()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(now.UnixNano()/int64(time.Millisecond), 10))
		w.Header().Set(wire.ServerElapsedHeader, strconv.FormatInt(now.Sub(started).Nanoseconds()/int64(time.Millisecond), 10))
		_ = json.NewEncoder(w).Encode(value)
	}
	wait := func(call context.Context, duration time.Duration) bool {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-timer.C:
			return true
		case <-call.Done():
			return false
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		started := time.Now()
		switch req.URL.Path {
		case wire.PathReceive:
			var receive wire.ReceiveRequest
			if err := json.NewDecoder(req.Body).Decode(&receive); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			receiveCalls++
			call := receiveCalls
			mu.Unlock()
			if call == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "unavailable", Message: "retry the same receive attempt"})
				return
			}
			if call > 2 {
				select {
				case <-req.Context().Done():
				case <-serverStop:
				}
				return
			}
			deadline := time.Now().Add(1500 * time.Millisecond)
			response := wire.ReceiveResponse{}
			mu.Lock()
			for i := 1; i <= messages; i++ {
				sequence := int64(i)
				deadlines[sequence] = deadline
				response.Messages = append(response.Messages, wire.Message{SeqNumber: sequence, LockToken: fmt.Sprintf("token-%d", i), DeliveryCount: 1, MessageID: fmt.Sprintf("message-%d", i), Body: []byte(fmt.Sprintf("payload-%d", i)), LockedUntilMs: deadline.UnixNano() / int64(time.Millisecond)})
			}
			mu.Unlock()
			writeJSON(w, started, response)
		case wire.PathRenewBatch:
			var request wire.RenewBatchRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			mu.Lock()
			renewalRequests++
			batchSizes = append(batchSizes, len(request.Messages))
			mu.Unlock()
			select {
			case <-writePermit:
			case <-req.Context().Done():
				return
			}
			defer func() { writePermit <- struct{}{} }()
			ready := true
			occupied.Do(func() { ready = wait(req.Context(), 400*time.Millisecond) })
			if !ready || !wait(req.Context(), 350*time.Millisecond) {
				return
			}
			response := wire.RenewBatchResponse{}
			now := time.Now()
			mu.Lock()
			for _, item := range request.Messages {
				result := wire.SettleItemResult{SeqNumber: item.SeqNumber}
				if item.LockToken == fmt.Sprintf("token-%d", item.SeqNumber) && deadlines[item.SeqNumber].After(now) {
					result.Ok = true
					deadlines[item.SeqNumber] = now.Add(3 * time.Second)
					result.LockedUntilMs = deadlines[item.SeqNumber].UnixNano() / int64(time.Millisecond)
				}
				response.Results = append(response.Results, result)
			}
			mu.Unlock()
			writeJSON(w, started, response)
		case wire.PathComplete:
			var request wire.SettleRequest
			if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			mu.Lock()
			if request.LockToken != fmt.Sprintf("token-%d", request.SeqNumber) || !deadlines[request.SeqNumber].After(time.Now()) {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			completed[request.SeqNumber]++
			completeCalls++
			count := completeCalls
			mu.Unlock()
			writeJSON(w, started, wire.SettleResponse{Ok: true})
			if count == messages {
				close(allComplete)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	defer close(serverStop)
	client, err := Open(ctx, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	done := make(chan error, 1)
	go func() {
		done <- client.Receiver("q", WithConcurrency(messages), WithPrefetch(messages), WithAutoRenew(), WithErrorHandler(func(err error) {
			mu.Lock()
			observed = append(observed, err)
			mu.Unlock()
			select {
			case failed <- err:
			default:
			}
		})).Run(ctx, func(handlerCtx context.Context, message *Message) error {
			mu.Lock()
			handlerCalls++
			handled[message.SequenceNumber]++
			mu.Unlock()
			if message.MessageID != fmt.Sprintf("message-%d", message.SequenceNumber) || string(message.Body) != fmt.Sprintf("payload-%d", message.SequenceNumber) || message.DeliveryCount != 1 {
				return errors.New("delivery identity differs")
			}
			if !wait(handlerCtx, 20*time.Millisecond) {
				return handlerCtx.Err()
			}
			return nil
		})
	}()
	select {
	case <-allComplete:
	case <-failed:
	case <-ctx.Done():
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want caller cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Receiver did not join")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(observed) != 0 || handlerCalls != messages || completeCalls != messages {
		t.Fatalf("valid shared-budget batch failed: handlers=%d complete=%d errors=%v renewRequests=%d batchSizes=%v", handlerCalls, completeCalls, observed, renewalRequests, batchSizes)
	}
	for i := 1; i <= messages; i++ {
		if handled[int64(i)] != 1 || completed[int64(i)] != 1 {
			t.Fatalf("sequence %d handled/completed %d/%d", i, handled[int64(i)], completed[int64(i)])
		}
	}
	if renewalRequests != 1 || len(batchSizes) != 1 || batchSizes[0] != messages {
		t.Fatalf("initial confirmation requests=%d batchSizes=%v, want one batch of four", renewalRequests, batchSizes)
	}
}

type initialBatchTestSource struct {
	*fakeSource
	initialFn func(context.Context, []*Message) ([]initialRenewalResult, error)
}

func (s *initialBatchTestSource) renewInitialBatch(ctx context.Context, _ string, messages []*Message) ([]initialRenewalResult, error) {
	return s.initialFn(ctx, messages)
}

func TestInitialBatchConfirmationPreservesFences(t *testing.T) {
	for _, name := range []string{"healthy", "partial-lost", "partial-expired", "partial-too-short", "unauthenticated", "permission-denied", "queue-missing", "transient", "invalid-count", "late-ack", "run-canceled", "transport-goexit", "misleading-503", "partial-permanent", "partial-misleading-503", "late-unsupported", "canceled-late-404", "canceled-late-403"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			base := &fakeSource{}
			source := &initialBatchTestSource{fakeSource: base}
			want := 4
			switch name {
			case "partial-lost", "partial-expired", "partial-too-short", "partial-misleading-503":
				want = 3
			case "healthy":
			default:
				want = 0
			}
			deadline := time.Now().Add(2 * time.Second)
			if name == "late-ack" || name == "late-unsupported" {
				deadline = time.Now().Add(150 * time.Millisecond)
			}
			for i := int64(1); i <= 4; i++ {
				base.batch = append(base.batch, &Message{SequenceNumber: i, LockedUntil: deadline, localLockedUntil: deadline, localLeaseResponseRTT: 2 * time.Second, queue: "q", s: source})
			}
			var calls int
			source.initialFn = func(call context.Context, messages []*Message) ([]initialRenewalResult, error) {
				calls++
				switch name {
				case "unauthenticated":
					return nil, ErrUnauthenticated
				case "permission-denied":
					return nil, ErrPermissionDenied
				case "queue-missing":
					return nil, ErrQueueNotFound
				case "transient":
					return nil, &HTTPError{StatusCode: http.StatusServiceUnavailable}
				case "misleading-503":
					return nil, &HTTPError{StatusCode: http.StatusServiceUnavailable, cause: ErrPermissionDenied}
				case "invalid-count":
					return nil, nil
				case "late-ack":
					<-call.Done()
				case "late-unsupported":
					<-call.Done()
					return nil, ErrUnsupported
				case "run-canceled":
					cancel()
				case "canceled-late-404":
					cancel()
					return nil, &HTTPError{StatusCode: http.StatusNotFound, cause: ErrUnsupported}
				case "canceled-late-403":
					cancel()
					return nil, &HTTPError{StatusCode: http.StatusForbidden, cause: ErrPermissionDenied}
				case "transport-goexit":
					runtime.Goexit()
				}
				results := make([]initialRenewalResult, len(messages))
				for i := range results {
					results[i].lease.deadline = time.Now().Add(30 * time.Second)
				}
				switch name {
				case "partial-lost":
					results[0].err = ErrLockLost
				case "partial-expired":
					results[0].lease.deadline = time.Now().Add(-time.Millisecond)
				case "partial-too-short":
					results[0].lease.deadline = time.Now().Add(20 * time.Millisecond)
				case "partial-permanent":
					results[3].err = ErrPermissionDenied
				case "partial-misleading-503":
					results[0].err = &HTTPError{StatusCode: http.StatusServiceUnavailable, cause: ErrPermissionDenied}
				}
				return results, nil
			}
			var mu sync.Mutex
			var handled, observed int
			var observedErrors []error
			base.completeFn = func(context.Context) error {
				base.mu.Lock()
				complete := base.completeCalls
				base.mu.Unlock()
				if complete == want {
					cancel()
				}
				return nil
			}
			receiver := newReceiver(source, "q", []ReceiverOption{WithConcurrency(4), WithPrefetch(4), WithAutoRenew(), WithErrorHandler(func(err error) {
				mu.Lock()
				observed++
				observedErrors = append(observedErrors, err)
				mu.Unlock()
				if want == 0 {
					cancel()
				}
			})})
			err := receiver.Run(ctx, func(context.Context, *Message) error { mu.Lock(); handled++; mu.Unlock(); return nil })
			switch name {
			case "unauthenticated":
				if !errors.Is(err, ErrUnauthenticated) {
					t.Fatalf("Run = %v", err)
				}
			case "permission-denied", "partial-permanent":
				if !errors.Is(err, ErrPermissionDenied) {
					t.Fatalf("Run = %v", err)
				}
			case "queue-missing":
				if !errors.Is(err, ErrQueueNotFound) {
					t.Fatalf("Run = %v", err)
				}
			default:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Run = %v", err)
				}
			}
			base.mu.Lock()
			complete, receives, renews := base.completeCalls, base.calls, base.renewCalls
			base.mu.Unlock()
			mu.Lock()
			gotHandled, gotObserved := handled, observed
			mu.Unlock()
			if calls != 1 || gotHandled != want || complete != want || renews != 0 {
				t.Fatalf("initial=%d handler=%d complete=%d renew=%d want handler/complete=%d", calls, gotHandled, complete, renews, want)
			}
			if (name == "run-canceled" || name == "canceled-late-404" || name == "canceled-late-403") && gotObserved != 0 {
				t.Fatal("late result notified after caller cancellation")
			}
			if name == "misleading-503" || name == "partial-misleading-503" {
				for _, failure := range observedErrors {
					if errors.Is(failure, ErrPermissionDenied) || !errors.Is(failure, ErrLockLost) {
						t.Fatalf("misleading 503 escaped lock-loss classification: %v", failure)
					}
				}
			}
			if name == "unauthenticated" || name == "permission-denied" || name == "queue-missing" || name == "partial-permanent" {
				if receives != 1 || gotObserved != 1 {
					t.Fatalf("permanent failure performed extra receive or notification: %d/%d", receives, gotObserved)
				}
			}
		})
	}
}

type initialLegacyTestSource struct {
	*fakeSource
	confirm func(context.Context, int64) (renewalLease, error)
}

func (s *initialLegacyTestSource) renewDeadline(ctx context.Context, _ string, sequence int64, _ string) (renewalLease, error) {
	return s.confirm(ctx, sequence)
}

func TestInitialLegacyConfirmationOrdersWithoutWaitingForHandlers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	base := &fakeSource{}
	source := &initialLegacyTestSource{fakeSource: base}
	firstHandler := make(chan struct{})
	allConfirmed := make(chan struct{})
	var mu sync.Mutex
	var order []int64
	var handlers int
	now := time.Now()
	for _, sequence := range []int64{3, 1, 2} {
		deadline := now.Add(time.Duration(sequence+2) * 500 * time.Millisecond)
		base.batch = append(base.batch, &Message{SequenceNumber: sequence, LockedUntil: deadline, localLockedUntil: deadline, localLeaseResponseRTT: 3 * time.Second, queue: "q", s: source})
	}
	source.confirm = func(call context.Context, sequence int64) (renewalLease, error) {
		mu.Lock()
		order = append(order, sequence)
		mu.Unlock()
		if sequence == 2 {
			select {
			case <-firstHandler:
			case <-call.Done():
				return renewalLease{}, call.Err()
			}
		}
		if sequence == 3 {
			close(allConfirmed)
		}
		return renewalLease{deadline: time.Now().Add(30 * time.Second)}, nil
	}
	base.completeFn = func(context.Context) error {
		base.mu.Lock()
		done := base.completeCalls == 3
		base.mu.Unlock()
		if done {
			cancel()
		}
		return nil
	}
	err := newReceiver(source, "q", []ReceiverOption{WithConcurrency(3), WithPrefetch(3), WithAutoRenew()}).Run(ctx, func(call context.Context, message *Message) error {
		if message.SequenceNumber == 1 {
			close(firstHandler)
			select {
			case <-allConfirmed:
			case <-call.Done():
				return call.Err()
			}
		}
		mu.Lock()
		handlers++
		mu.Unlock()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v", err)
	}
	if fmt.Sprint(order) != "[1 2 3]" || handlers != 3 {
		t.Fatalf("confirmation order=%v handlers=%d", order, handlers)
	}
}

func TestInitialBatchCapUsesOrderedFallback(t *testing.T) {
	source := &initialBatchTestSource{fakeSource: &fakeSource{}}
	source.initialFn = func(context.Context, []*Message) ([]initialRenewalResult, error) {
		t.Fatal("over-cap batch must not be issued")
		return nil, nil
	}
	receiver := newReceiver(source, "q", []ReceiverOption{WithAutoRenew()})
	now := time.Now()
	var messages []*Message
	for i := 0; i <= MaxRenewBatch; i++ {
		deadline := now.Add(2 * time.Second)
		messages = append(messages, &Message{SequenceNumber: int64(i + 1), LockedUntil: deadline, localLockedUntil: deadline, localLeaseResponseRTT: 2 * time.Second, queue: "q", s: source})
	}
	plans, err := receiver.prepareInitialRenewals(context.Background(), messages, false)
	if err != nil || len(plans) != len(messages) {
		t.Fatalf("plans=%d err=%v", len(plans), err)
	}
	for i, message := range messages {
		plan := plans[message]
		if plan.result != nil || plan.attemptDeadline.IsZero() || plan.done == nil || (i == 0) != (plan.previous == nil) {
			t.Fatal("over-cap fallback lost its original watchdog or order")
		}
	}
}

func TestInitialBatchClientValidatesEveryAcknowledgement(t *testing.T) {
	for _, name := range []string{"valid", "partial", "missing", "duplicate", "unknown", "missing-deadline", "malformed", "unauthenticated", "permission-denied", "unsupported"} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				var request wire.RenewBatchRequest
				if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
					t.Error(err)
					w.WriteHeader(400)
					return
				}
				if len(request.Messages) != 3 {
					t.Error("initial confirmation did not use all items")
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(time.Now().UnixNano()/int64(time.Millisecond), 10))
				switch name {
				case "unauthenticated":
					w.WriteHeader(401)
					_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "unauthenticated"})
					return
				case "permission-denied":
					w.WriteHeader(403)
					_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "permission_denied"})
					return
				case "unsupported":
					w.WriteHeader(404)
					_ = json.NewEncoder(w).Encode(wire.ErrorBody{Message: "no such path"})
					return
				case "malformed":
					_, _ = w.Write([]byte(`{"results":`))
					return
				}
				response := wire.RenewBatchResponse{}
				for i := int64(1); i <= 3; i++ {
					response.Results = append(response.Results, wire.SettleItemResult{SeqNumber: i, Ok: true, LockedUntilMs: time.Now().Add(30*time.Second).UnixNano() / int64(time.Millisecond)})
				}
				switch name {
				case "partial":
					response.Results[1].Ok = false
					response.Results[1].LockedUntilMs = 0
				case "missing":
					response.Results = response.Results[:2]
				case "duplicate":
					response.Results[1].SeqNumber = 1
				case "unknown":
					response.Results[1].SeqNumber = 9
				case "missing-deadline":
					response.Results[1].LockedUntilMs = 0
				}
				_ = json.NewEncoder(w).Encode(response)
			}))
			defer server.Close()
			client, err := Open(context.Background(), server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			messages := []*Message{client.Message("q", 1, "one"), client.Message("q", 2, "two"), client.Message("q", 3, "three")}
			result, err := client.renewInitialBatch(context.Background(), "q", messages)
			switch name {
			case "valid", "partial":
				if err != nil || len(result) != 3 {
					t.Fatalf("results=%v err=%v", result, err)
				}
				for i, item := range result {
					if name == "partial" && i == 1 {
						if !errors.Is(item.err, ErrLockLost) {
							t.Fatal("lost item was not fenced")
						}
						continue
					}
					if item.err != nil || item.lease.clockUnavailable || !item.lease.deadline.After(time.Now().Add(29*time.Second)) {
						t.Fatalf("invalid confirmed result: %+v", item)
					}
				}
			default:
				if err == nil {
					t.Fatal("invalid acknowledgement was accepted")
				}
				if name == "unsupported" && !errors.Is(err, ErrUnsupported) {
					t.Fatalf("unsupported=%v", err)
				}
			}
		})
	}
}

func TestInitialBatchDuplicateInputCannotCreateCyclicFallback(t *testing.T) {
	base := &fakeSource{}
	message := &Message{SequenceNumber: 1, LockedUntil: time.Now().Add(time.Second), queue: "q", s: base}
	receiver := newReceiver(base, "q", []ReceiverOption{WithAutoRenew()})
	_, err := receiver.prepareInitialRenewals(context.Background(), []*Message{message, message}, true)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("duplicate input = %v", err)
	}
}

func TestInitialLegacyGoexitReleasesFollowingConfirmation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	base := &fakeSource{}
	source := &initialLegacyTestSource{fakeSource: base}
	now := time.Now()
	for i := int64(1); i <= 2; i++ {
		deadline := now.Add(time.Duration(i+1) * time.Second)
		base.batch = append(base.batch, &Message{SequenceNumber: i, LockedUntil: deadline, localLockedUntil: deadline, localLeaseResponseRTT: 2 * time.Second, queue: "q", s: source})
	}
	source.confirm = func(call context.Context, sequence int64) (renewalLease, error) {
		if sequence == 1 {
			runtime.Goexit()
		}
		return renewalLease{deadline: time.Now().Add(30 * time.Second)}, nil
	}
	base.completeFn = func(context.Context) error { cancel(); return nil }
	var handled int64
	err := newReceiver(source, "q", []ReceiverOption{WithAutoRenew(), WithConcurrency(2), WithPrefetch(2)}).Run(ctx, func(_ context.Context, message *Message) error {
		if message.SequenceNumber != 2 {
			t.Error("Goexit delivery reached handler")
		}
		handled++
		return nil
	})
	if !errors.Is(err, context.Canceled) || handled != 1 {
		t.Fatalf("Run=%v handlers=%d", err, handled)
	}
}
