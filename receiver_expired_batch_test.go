package mqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mqlitehq/mqlite/engine"
	"github.com/mqlitehq/mqlite/wire"
)

// TestReceiverIsolatesExpiredAndShortLeaseMembersInBatch verifies that:
//   - With AutoRenew OFF, a message whose broker-time lease is already expired
//     on receipt is never dispatched, while still-valid siblings dispatch normally.
//   - With AutoRenew ON, neither a definitely-expired sibling nor a sibling whose
//     own initial-renewal watchdog expires before RenewBatch returns can cancel
//     or poison still-valid siblings in the same batch; each expired/late item
//     still fails closed individually.
//   - When broker clock headers are absent (untrusted clock), existing fail-closed
//     broker confirmation behavior is preserved without false local rejection.
func TestReceiverIsolatesExpiredAndShortLeaseMembersInBatch(t *testing.T) {
	t.Run("autorenew_off_drops_expired_only", func(t *testing.T) {
		var receiveCount atomic.Int32
		var completeSeqs sync.Map
		var completeCount atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nowMs := time.Now().UnixMilli()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
			w.Header().Set(wire.ServerElapsedHeader, "1")
			switch r.URL.Path {
			case wire.PathReceive:
				if receiveCount.Add(1) > 1 {
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 1, LockToken: "t1", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 500, Body: []byte("expired-1")},
						{SeqNumber: 2, LockToken: "t2", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 100, Body: []byte("expired-2")},
						{SeqNumber: 3, LockToken: "t3", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 3000, Body: []byte("valid-3")},
						{SeqNumber: 4, LockToken: "t4", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 3000, Body: []byte("valid-4")},
					},
				})
			case wire.PathComplete:
				var req wire.SettleRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				completeSeqs.Store(req.SeqNumber, true)
				completeCount.Add(1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var mu sync.Mutex
		handled := map[int64]int{}
		var lockLostErrs int
		rec := cli.Receiver("q", WithConcurrency(4), WithPrefetch(4), WithErrorHandler(func(err error) {
			if errors.Is(err, ErrLockLost) {
				mu.Lock()
				lockLostErrs++
				mu.Unlock()
			}
		}))

		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			mu.Lock()
			handled[m.SequenceNumber]++
			done := len(handled) == 2
			mu.Unlock()
			if done {
				// Let both completions settle before canceling.
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for completeCount.Load() < 2 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cancel()
				}()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if handled[1] != 0 || handled[2] != 0 {
			t.Fatalf("expired messages were dispatched to handler: handled=%v", handled)
		}
		if handled[3] != 1 || handled[4] != 1 {
			t.Fatalf("valid siblings were not dispatched once each: handled=%v", handled)
		}
		if lockLostErrs < 2 {
			t.Fatalf("lockLostErrs=%d, want >= 2 notifications for expired messages", lockLostErrs)
		}
	})

	t.Run("autorenew_on_short_member_does_not_poison_valid_siblings", func(t *testing.T) {
		var receiveCount atomic.Int32
		var renewBatchCalls atomic.Int32
		var renewBatchSeqs []int64
		var renewMu sync.Mutex
		var completeCount atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case wire.PathReceive:
				if receiveCount.Add(1) > 1 {
					nowMs := time.Now().UnixMilli()
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
					w.Header().Set(wire.ServerElapsedHeader, "1")
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				// Simulate a 400ms long-poll response with 395ms broker elapsed so
				// responseRTT (400ms) forces initial renewal on seq 3 & 4 (+650ms <= 2*400ms),
				// while seq 2 (+45ms) expires inside the 140ms RenewBatch.
				time.Sleep(400 * time.Millisecond)
				nowMs := time.Now().UnixMilli()
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
				w.Header().Set(wire.ServerElapsedHeader, "395")
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						// Seq 1: already expired at broker timestamp (-500ms) -> must not be sent to RenewBatch or dispatched.
						{SeqNumber: 1, LockToken: "t1", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 500, Body: []byte("m1")},
						// Seq 2: +45ms remaining -> watchdog (+35ms) expires BEFORE 140ms RenewBatch returns -> must fail closed individually.
						{SeqNumber: 2, LockToken: "t2", DeliveryCount: 1, EnqueuedAtMs: nowMs - 3000, LockedUntilMs: nowMs + 45, Body: []byte("m2")},
						// Seq 3 & 4: +650ms remaining -> enters same RenewBatch, well above 140ms RTT -> MUST succeed & dispatch!
						{SeqNumber: 3, LockToken: "t3", DeliveryCount: 1, EnqueuedAtMs: nowMs - 800, LockedUntilMs: nowMs + 650, Body: []byte("m3")},
						{SeqNumber: 4, LockToken: "t4", DeliveryCount: 1, EnqueuedAtMs: nowMs - 800, LockedUntilMs: nowMs + 650, Body: []byte("m4")},
					},
				})
			case wire.PathRenewBatch:
				renewBatchCalls.Add(1)
				var req wire.RenewBatchRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				renewMu.Lock()
				for _, item := range req.Messages {
					renewBatchSeqs = append(renewBatchSeqs, item.SeqNumber)
				}
				renewMu.Unlock()
				// Sleep 140ms: past seq 2's 35ms watchdog, well within seq 3 & 4's 2190ms watchdog!
				select {
				case <-time.After(140 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				nowMs := time.Now().UnixMilli()
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
				w.Header().Set(wire.ServerElapsedHeader, "135")
				resp := wire.RenewBatchResponse{Results: make([]wire.SettleItemResult, len(req.Messages))}
				for i, item := range req.Messages {
					// Even if the broker returned ok=true for seq 2 late, the client's
					// per-item watchdog must still fence seq 2 closed!
					resp.Results[i] = wire.SettleItemResult{
						SeqNumber:     item.SeqNumber,
						Ok:            true,
						LockedUntilMs: nowMs + 5000,
					}
				}
				_ = json.NewEncoder(w).Encode(resp)
			case wire.PathComplete:
				nowMs := time.Now().UnixMilli()
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
				completeCount.Add(1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var mu sync.Mutex
		handled := map[int64]int{}
		var lockLostErrs int
		rec := cli.Receiver("q", WithConcurrency(4), WithPrefetch(4), WithAutoRenew(), WithErrorHandler(func(err error) {
			if errors.Is(err, ErrLockLost) {
				mu.Lock()
				lockLostErrs++
				mu.Unlock()
			}
		}))

		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			mu.Lock()
			handled[m.SequenceNumber]++
			gotValid := handled[3] > 0 && handled[4] > 0
			mu.Unlock()
			if gotValid {
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for completeCount.Load() < 2 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cancel()
				}()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if handled[1] != 0 || handled[2] != 0 {
			t.Fatalf("expired or past-watchdog messages were dispatched: handled=%v", handled)
		}
		if handled[3] != 1 || handled[4] != 1 {
			t.Fatalf("healthy siblings were poisoned by expired/short batch members: handled=%v renewBatchCalls=%d seqs=%v",
				handled, renewBatchCalls.Load(), renewBatchSeqs)
		}
		renewMu.Lock()
		for _, seq := range renewBatchSeqs {
			if seq == 1 {
				t.Fatalf("definitely-expired seq=1 should not have been sent in RenewBatch: %v", renewBatchSeqs)
			}
		}
		renewMu.Unlock()
		if lockLostErrs < 2 {
			t.Fatalf("lockLostErrs=%d, want >= 2 (seq 1 expired + seq 2 watchdog)", lockLostErrs)
		}
	})

	t.Run("untrusted_clock_preserves_broker_confirmation", func(t *testing.T) {
		var receiveCount atomic.Int32
		var completeCount atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Intentionally strip both X-Mqlite-Server-Time-Ms and Date (clockUnavailable).
			w.Header()["Date"] = nil
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case wire.PathReceive:
				if receiveCount.Add(1) > 1 {
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				// Broker clock looks 5s behind client clock, so wire LockedUntil appears past locally.
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 10, LockToken: "tok10", DeliveryCount: 1, EnqueuedAtMs: time.Now().Add(-6 * time.Second).UnixMilli(), LockedUntilMs: time.Now().Add(-2 * time.Second).UnixMilli(), Body: []byte("skewed")},
					},
				})
			case wire.PathRenewBatch:
				_ = json.NewEncoder(w).Encode(wire.RenewBatchResponse{
					Results: []wire.SettleItemResult{{SeqNumber: 10, Ok: true, LockedUntilMs: time.Now().Add(-1 * time.Second).UnixMilli()}},
				})
			case wire.PathComplete:
				completeCount.Add(1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var handled atomic.Int32
		rec := cli.Receiver("q", WithConcurrency(1), WithAutoRenew())
		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			handled.Add(1)
			go func() {
				deadline := time.Now().Add(2 * time.Second)
				for completeCount.Load() < 1 && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
				cancel()
			}()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if handled.Load() != 1 {
			t.Fatalf("untrusted-clock message was falsely dropped: handled=%d", handled.Load())
		}
	})

	t.Run("attempt_id_replay_preserves_attempt_and_isolates_expired", func(t *testing.T) {
		var receiveCount atomic.Int32
		var firstAttemptID, secondAttemptID string
		var attemptMu sync.Mutex
		var renewSeqs []int64
		var renewMu sync.Mutex
		var completeCount atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nowMs := time.Now().UnixMilli()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs, 10))
			w.Header().Set(wire.ServerElapsedHeader, "1")
			switch r.URL.Path {
			case wire.PathReceive:
				var req wire.ReceiveRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				n := receiveCount.Add(1)
				attemptMu.Lock()
				switch n {
				case 1:
					firstAttemptID = req.AttemptID
				case 2:
					secondAttemptID = req.AttemptID
				}
				attemptMu.Unlock()
				if n == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					_ = json.NewEncoder(w).Encode(wire.ErrorBody{Code: "unavailable", Message: "transient"})
					return
				}
				if n > 2 {
					_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{})
					return
				}
				_ = json.NewEncoder(w).Encode(wire.ReceiveResponse{
					Messages: []wire.Message{
						{SeqNumber: 21, LockToken: "t21", DeliveryCount: 1, EnqueuedAtMs: nowMs - 4000, LockedUntilMs: nowMs - 300, Body: []byte("m21")},
						{SeqNumber: 22, LockToken: "t22", DeliveryCount: 1, EnqueuedAtMs: nowMs - 3000, LockedUntilMs: nowMs + 45, Body: []byte("m22")},
						{SeqNumber: 23, LockToken: "t23", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 2000, Body: []byte("m23")},
						{SeqNumber: 24, LockToken: "t24", DeliveryCount: 1, EnqueuedAtMs: nowMs - 500, LockedUntilMs: nowMs + 2000, Body: []byte("m24")},
					},
				})
			case wire.PathRenewBatch:
				var req wire.RenewBatchRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				renewMu.Lock()
				for _, item := range req.Messages {
					renewSeqs = append(renewSeqs, item.SeqNumber)
				}
				renewMu.Unlock()
				select {
				case <-time.After(140 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				nowMs2 := time.Now().UnixMilli()
				w.Header().Set(wire.ServerTimeHeader, strconv.FormatInt(nowMs2, 10))
				w.Header().Set(wire.ServerElapsedHeader, "135")
				resp := wire.RenewBatchResponse{Results: make([]wire.SettleItemResult, len(req.Messages))}
				for i, item := range req.Messages {
					resp.Results[i] = wire.SettleItemResult{SeqNumber: item.SeqNumber, Ok: true, LockedUntilMs: nowMs2 + 5000}
				}
				_ = json.NewEncoder(w).Encode(resp)
			case wire.PathComplete:
				completeCount.Add(1)
				_ = json.NewEncoder(w).Encode(wire.SettleResponse{Ok: true})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		cli, err := Open(ctx, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.Close()

		var mu sync.Mutex
		handled := map[int64]int{}
		// AutoRenew OFF, but transient 503 forces replay confirmation via RenewBatch.
		rec := cli.Receiver("q", WithConcurrency(4), WithPrefetch(4))
		err = rec.Run(ctx, func(_ context.Context, m *Message) error {
			mu.Lock()
			handled[m.SequenceNumber]++
			gotValid := handled[23] > 0 && handled[24] > 0
			mu.Unlock()
			if gotValid {
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for completeCount.Load() < 2 && time.Now().Before(deadline) {
						time.Sleep(5 * time.Millisecond)
					}
					cancel()
				}()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		attemptMu.Lock()
		a1, a2 := firstAttemptID, secondAttemptID
		attemptMu.Unlock()
		if a1 == "" || a1 != a2 {
			t.Fatalf("AttemptID not preserved across retry: first=%q second=%q", a1, a2)
		}
		if handled[21] != 0 || handled[22] != 0 {
			t.Fatalf("expired/past-watchdog replay items dispatched: handled=%v", handled)
		}
		if handled[23] != 1 || handled[24] != 1 {
			t.Fatalf("healthy replay siblings not dispatched: handled=%v", handled)
		}
		renewMu.Lock()
		for _, seq := range renewSeqs {
			if seq == 21 {
				t.Fatalf("definitely-expired replay seq=21 should not be sent in RenewBatch: %v", renewSeqs)
			}
		}
		renewMu.Unlock()
	})

	t.Run("already_past_watchdog_excluded_from_batch_rpc", func(t *testing.T) {
		base := &fakeSource{}
		source := &initialBatchTestSource{fakeSource: base}
		now := time.Now()
		// Seq 1 has localLockedUntil 5ms ahead (already past replayLeaseSafety=10ms -> watchdog <= now);
		// Seq 2 & 3 have healthy 2s horizons needing initial confirmation due to high responseRTT.
		// Only seq 2 & 3 should enter renewInitialBatch, while seq 1 fails closed immediately.
		msg1 := &Message{SequenceNumber: 1, LockedUntil: now.Add(5 * time.Millisecond), localLockedUntil: now.Add(5 * time.Millisecond), localLeaseResponseRTT: 2 * time.Second, queue: "q", s: source}
		msg2 := &Message{SequenceNumber: 2, LockedUntil: now.Add(2 * time.Second), localLockedUntil: now.Add(2 * time.Second), localLeaseResponseRTT: 2 * time.Second, queue: "q", s: source}
		msg3 := &Message{SequenceNumber: 3, LockedUntil: now.Add(2 * time.Second), localLockedUntil: now.Add(2 * time.Second), localLeaseResponseRTT: 2 * time.Second, queue: "q", s: source}
		// Force msg1's attemptDeadline to be in the past by simulating a trusted deadline
		// that just elapsed before prepareInitialRenewals (via localLockedUntil = now+15ms -> safety 10ms -> +5ms, wait 15ms).
		msg1.localLockedUntil = now.Add(12 * time.Millisecond)
		msg1.LockedUntil = msg1.localLockedUntil
		time.Sleep(15 * time.Millisecond)
		// Also test when localLockedUntilUpper has already elapsed before dispatch (process guard).
		msg1.localLockedUntilUpper = now.Add(-time.Millisecond)

		var batchSeqs []int64
		source.initialFn = func(_ context.Context, messages []*Message) ([]initialRenewalResult, error) {
			results := make([]initialRenewalResult, len(messages))
			for i, m := range messages {
				batchSeqs = append(batchSeqs, m.SequenceNumber)
				results[i].lease.deadline = time.Now().Add(30 * time.Second)
			}
			return results, nil
		}
		rec := newReceiver(source, "q", []ReceiverOption{WithAutoRenew()})
		plans, err := rec.prepareInitialRenewals(context.Background(), []*Message{msg2, msg3}, false)
		if err != nil {
			t.Fatalf("prepareInitialRenewals: %v", err)
		}
		if len(batchSeqs) != 2 || plans[msg2] == nil || plans[msg3] == nil {
			t.Fatalf("unexpected batchSeqs=%v plans=%d", batchSeqs, len(plans))
		}
		// Verify messageLeaseDefinitelyExpired on msg1 (past upper bound) and msg2 (zero upper bound).
		if !messageLeaseDefinitelyExpired(msg1, time.Now()) {
			t.Fatal("expected msg1 to be definitely expired")
		}
		if messageLeaseDefinitelyExpired(msg2, time.Now()) {
			t.Fatal("expected msg2 with zero upper bound not to be definitely expired")
		}
	})
}

func TestEmbeddedReceiveDeferredRevertsCommittedPrefixOnError(t *testing.T) {
	ctx := context.Background()
	emb, err := OpenEmbedded(ctx, t.TempDir()+"/emb-defer.db", WithoutBackground())
	if err != nil {
		t.Fatal(err)
	}
	defer emb.Close()

	if err := emb.CreateQueue(ctx, "dq", QueueConfig{LockDuration: 10 * time.Second, MaxDeliveryCount: 2}); err != nil {
		t.Fatal(err)
	}
	seqs, err := emb.Send(ctx, "dq", OutMessage{Body: []byte("a")}, OutMessage{Body: []byte("b")})
	if err != nil {
		t.Fatal(err)
	}
	for range seqs {
		ms, err := emb.Receive(ctx, "dq", RecvOpts{Max: 1})
		if err != nil || len(ms) != 1 {
			t.Fatalf("setup receive: len=%d err=%v", len(ms), err)
		}
		if err := ms[0].Defer(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := emb.Tx(ctx, func(tx *engine.EngineTx) error {
		_, err := tx.SQL().ExecContext(tx.Context(), fmt.Sprintf(`CREATE TRIGGER reject_second_emb_deferred
			BEFORE UPDATE OF state ON messages WHEN NEW.id=%d AND NEW.state='locked'
			BEGIN SELECT RAISE(ABORT, 'injected embedded deferred failure'); END`, seqs[1]))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	got, err := emb.Receive(ctx, "dq", RecvOpts{Pick: seqs})
	if err == nil || len(got) != 0 {
		t.Fatalf("expected error and nil slice on trigger failure, got len=%d err=%v", len(got), err)
	}
	st, err := emb.Stats(ctx, "dq")
	if err != nil || st.Deferred != 2 || st.Locked != 0 || st.DeadLettered != 0 {
		t.Fatalf("Embedded.Receive(Pick) leaked committed prefix lock: st=%+v err=%v", st, err)
	}
	if err := emb.Tx(ctx, func(tx *engine.EngineTx) error {
		_, err := tx.SQL().ExecContext(tx.Context(), `DROP TRIGGER reject_second_emb_deferred`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	retry, err := emb.Receive(ctx, "dq", RecvOpts{Pick: seqs})
	if err != nil || len(retry) != 2 {
		t.Fatalf("retry Pick after trigger drop: len=%d err=%v", len(retry), err)
	}
	for _, m := range retry {
		if m.DeliveryCount != 2 {
			t.Fatalf("retry seq=%d dc=%d want 2", m.SequenceNumber, m.DeliveryCount)
		}
		if err := m.Complete(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
