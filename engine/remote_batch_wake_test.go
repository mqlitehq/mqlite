package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mqlitehq/mqlite/internal/receivegate"
)

// TestRemoteParkedBatchWakeMatrix pins the remote HTTP Hrana Receive fast path
// across MaxMessages={1,2,16,17}, park-first vs send-first, with and without
// AttemptID, keeping a realistic 3s lock duration and 200ms per-HTTP RTT.
// Previously, park-first + AttemptID + MaxMessages>=2 bypassed the bounded fast
// batch path and ran 1-by-1 inside an interactive transaction (~23 HTTP POSTs,
// ~3.9s), expiring the earliest message locks before Receive returned.
func TestRemoteParkedBatchWakeMatrix(t *testing.T) {
	const (
		lockDurationMs = 3_000
		wanRTT         = 200 * time.Millisecond
	)

	type matrixCase struct {
		max       int
		sendCount int
		park      bool
		withID    bool
		wantCount int
		maxWrites int // max DB write HTTP POSTs across Send + Receive
		maxProbes int // max DB read-probe HTTP POSTs across Send + Receive (after parking)
	}

	cases := []matrixCase{
		// e.Send(16 msgs) uses 3 write POSTs (BEGIN, INSERT, COMMIT) + 1 interactive BEGIN;
		// Receive on the fast path adds at most 1 write POST (0 interactive BEGINs) and
		// 0 probes (Max=1 wake) or 1 probe (batch / send-first).
		{max: 1, sendCount: 16, park: false, withID: false, wantCount: 1, maxWrites: 4, maxProbes: 1},
		{max: 1, sendCount: 16, park: false, withID: true, wantCount: 1, maxWrites: 4, maxProbes: 1},
		{max: 1, sendCount: 16, park: true, withID: false, wantCount: 1, maxWrites: 4, maxProbes: 0},
		{max: 1, sendCount: 16, park: true, withID: true, wantCount: 1, maxWrites: 4, maxProbes: 0},
		// Max=2: minimum multi-message batch.
		{max: 2, sendCount: 16, park: false, withID: false, wantCount: 2, maxWrites: 4, maxProbes: 1},
		{max: 2, sendCount: 16, park: false, withID: true, wantCount: 2, maxWrites: 4, maxProbes: 1},
		{max: 2, sendCount: 16, park: true, withID: false, wantCount: 2, maxWrites: 4, maxProbes: 1},
		{max: 2, sendCount: 16, park: true, withID: true, wantCount: 2, maxWrites: 4, maxProbes: 1},
		// Max=16: exact fast-batch ceiling.
		{max: 16, sendCount: 16, park: false, withID: false, wantCount: 16, maxWrites: 4, maxProbes: 1},
		{max: 16, sendCount: 16, park: false, withID: true, wantCount: 16, maxWrites: 4, maxProbes: 1},
		{max: 16, sendCount: 16, park: true, withID: false, wantCount: 16, maxWrites: 4, maxProbes: 1},
		{max: 16, sendCount: 16, park: true, withID: true, wantCount: 16, maxWrites: 4, maxProbes: 1},
		// Max=17 with 17 queued: bounded remote fast path claims 16 live messages
		// without exhausting the 3s lease; the 17th remains active for the next call.
		{max: 17, sendCount: 17, park: false, withID: false, wantCount: 16, maxWrites: 4, maxProbes: 1},
		{max: 17, sendCount: 17, park: false, withID: true, wantCount: 16, maxWrites: 4, maxProbes: 1},
		{max: 17, sendCount: 17, park: true, withID: false, wantCount: 16, maxWrites: 4, maxProbes: 1},
		{max: 17, sendCount: 17, park: true, withID: true, wantCount: 16, maxWrites: 4, maxProbes: 1},
	}

	for _, tc := range cases {
		tc := tc
		name := fmt.Sprintf("max=%d/park=%v/attempt=%v", tc.max, tc.park, tc.withID)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			f := newSQLiteHranaFixture(t)
			e := f.openEngine(t, true)
			q := "q-matrix"
			if err := e.CreateQueue(ctx, q, QueueConfig{LockDurationMs: lockDurationMs}); err != nil {
				t.Fatal(err)
			}
			// Warm queue metadata cache so measurements reflect steady-state Receive.
			if _, err := e.loadQueue(ctx, q); err != nil {
				t.Fatal(err)
			}

			out := make([]OutMessage, tc.sendCount)
			for i := range out {
				id := fmt.Sprintf("m-%02d", i)
				out[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			attemptID := ""
			if tc.withID {
				attemptID = fmt.Sprintf("att-%d-%v", tc.max, tc.park)
			}

			type recvRes struct {
				msgs []*Message
				err  error
			}
			var before sqliteHranaStats
			var sentAt time.Time
			var msgs []*Message
			var recvErr error

			if tc.park {
				gate := receivegate.New()
				parkCtx := receivegate.WithContext(ctx, gate)
				ch := make(chan recvRes, 1)
				go func() {
					m, err := e.Receive(parkCtx, q, ReceiveOptions{
						MaxMessages: tc.max,
						WaitMs:      10_000,
						Mode:        PeekLock,
						AttemptID:   attemptID,
					})
					ch <- recvRes{msgs: m, err: err}
				}()
				select {
				case <-gate.FirstParked():
				case <-time.After(3 * time.Second):
					t.Fatal("consumer did not reach FirstParked")
				}
				f.delay.Store(int64(wanRTT))
				before = f.snapshot()
				seqs, err := e.Send(ctx, q, out...)
				if err != nil || len(seqs) != tc.sendCount {
					t.Fatalf("Send: len=%d err=%v", len(seqs), err)
				}
				sentAt = time.Now()
				res := <-ch
				msgs, recvErr = res.msgs, res.err
			} else {
				f.delay.Store(int64(wanRTT))
				before = f.snapshot()
				seqs, err := e.Send(ctx, q, out...)
				if err != nil || len(seqs) != tc.sendCount {
					t.Fatalf("Send: len=%d err=%v", len(seqs), err)
				}
				sentAt = time.Now()
				msgs, recvErr = e.Receive(ctx, q, ReceiveOptions{
					MaxMessages: tc.max,
					WaitMs:      0,
					Mode:        PeekLock,
					AttemptID:   attemptID,
				})
			}

			after := f.snapshot()
			elapsedAfterSend := time.Since(sentAt)
			nowMs := e.now()
			f.delay.Store(0)

			if recvErr != nil {
				t.Fatalf("Receive failed: %v", recvErr)
			}
			if len(msgs) != tc.wantCount {
				t.Fatalf("Receive returned %d messages, want %d", len(msgs), tc.wantCount)
			}

			deltaReqs := after.Requests - before.Requests
			deltaProbes := after.ProbeRequests - before.ProbeRequests
			deltaWrites := after.WriteRequests - before.WriteRequests
			// Batch Send uses 1 interactive BEGIN; Receive on the fast path must add 0.
			deltaInteractiveBegins := after.InteractiveBegins - before.InteractiveBegins

			t.Logf("%s: got=%d elapsed_after_send=%v http_total=%d probes=%d writes=%d interactive_begins=%d first_rem_ms=%d",
				name, len(msgs), elapsedAfterSend, deltaReqs, deltaProbes, deltaWrites, deltaInteractiveBegins, msgs[0].LockedUntilMs-nowMs)

			if deltaInteractiveBegins > 1 {
				t.Fatalf("Receive opened %d interactive transactions beyond batch Send (writes=%d probes=%d total=%d)",
					deltaInteractiveBegins-1, deltaWrites, deltaProbes, deltaReqs)
			}
			if deltaWrites > tc.maxWrites {
				t.Fatalf("write HTTP requests=%d, want <= %d (probes=%d total=%d)",
					deltaWrites, tc.maxWrites, deltaProbes, deltaReqs)
			}
			if deltaProbes > tc.maxProbes {
				t.Fatalf("probe HTTP requests=%d, want <= %d (writes=%d total=%d)",
					deltaProbes, tc.maxProbes, deltaWrites, deltaReqs)
			}

			// Verify every returned message has a healthy unexpired lease and matching identity.
			expired := 0
			for i, m := range msgs {
				wantBody := fmt.Sprintf("m-%02d", i)
				if m.MessageID != wantBody || string(m.Body) != wantBody {
					t.Fatalf("msg[%d] identity mismatch: id=%q body=%q want=%q", i, m.MessageID, string(m.Body), wantBody)
				}
				remMs := m.LockedUntilMs - nowMs
				if remMs <= 0 {
					expired++
				}
			}
			if expired > 0 {
				t.Fatalf("%d/%d messages already expired on Receive return (first rem=%dms, elapsed=%v)",
					expired, len(msgs), msgs[0].LockedUntilMs-nowMs, elapsedAfterSend)
			}
			if remFirst := msgs[0].LockedUntilMs - nowMs; remFirst < 1500 {
				t.Fatalf("first message remaining lease=%dms too short for 3s lock @200ms RTT", remFirst)
			}

			// If AttemptID was supplied, replay must return the exact same roster, tokens, and deadlines.
			if tc.withID {
				replay, err := e.Receive(ctx, q, ReceiveOptions{
					MaxMessages: tc.max,
					WaitMs:      0,
					Mode:        PeekLock,
					AttemptID:   attemptID,
				})
				if err != nil {
					t.Fatalf("AttemptID replay failed: %v", err)
				}
				if len(replay) != len(msgs) {
					t.Fatalf("AttemptID replay returned %d msgs, want %d", len(replay), len(msgs))
				}
				for i := range msgs {
					if replay[i].SeqNumber != msgs[i].SeqNumber ||
						replay[i].LockToken != msgs[i].LockToken ||
						replay[i].LockedUntilMs != msgs[i].LockedUntilMs {
						t.Fatalf("replay[%d] mismatch: got (%d,%s,%d) want (%d,%s,%d)",
							i, replay[i].SeqNumber, replay[i].LockToken, replay[i].LockedUntilMs,
							msgs[i].SeqNumber, msgs[i].LockToken, msgs[i].LockedUntilMs)
					}
				}
			}

			// Immediate Complete of the first message must succeed (proving usable live lock).
			if err := e.Complete(ctx, q, msgs[0].SeqNumber, msgs[0].LockToken); err != nil {
				t.Fatalf("immediate Complete(first msg seq=%d) failed: %v", msgs[0].SeqNumber, err)
			}

			// Verify remaining messages stay active and are immediately claimable.
			if tc.sendCount > tc.wantCount {
				wantNext := tc.sendCount - tc.wantCount
				if wantNext > tc.wantCount {
					wantNext = tc.wantCount
				}
				rest, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: tc.max, Mode: PeekLock})
				if err != nil {
					t.Fatalf("follow-up Receive for remaining messages: %v", err)
				}
				if len(rest) != wantNext {
					t.Fatalf("follow-up Receive got %d msgs, want %d", len(rest), wantNext)
				}
			}
		})
	}
}

// TestRemoteParkedBatchWakeEdgeCases covers same-queue contention, partial
// visibility, cancellation, lost-ACK AttemptID replay, and engine restart on
// the remote parked batch Receive path with AttemptID.
func TestRemoteParkedBatchWakeEdgeCases(t *testing.T) {
	t.Run("same_queue_contention", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "q-contend", QueueConfig{LockDurationMs: 3_000}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.loadQueue(ctx, "q-contend"); err != nil {
			t.Fatal(err)
		}

		// Park 2 competing consumers with distinct AttemptIDs; send 6 messages.
		type outRes struct {
			msgs []*Message
			err  error
		}
		g1, g2 := receivegate.New(), receivegate.New()
		ch1, ch2 := make(chan outRes, 1), make(chan outRes, 1)
		go func() {
			m, err := e.Receive(receivegate.WithContext(ctx, g1), "q-contend", ReceiveOptions{MaxMessages: 16, WaitMs: 1_500, AttemptID: "c1"})
			ch1 <- outRes{m, err}
		}()
		go func() {
			m, err := e.Receive(receivegate.WithContext(ctx, g2), "q-contend", ReceiveOptions{MaxMessages: 16, WaitMs: 1_500, AttemptID: "c2"})
			ch2 <- outRes{m, err}
		}()
		<-g1.FirstParked()
		<-g2.FirstParked()

		f.delay.Store(int64(200 * time.Millisecond))
		before := f.snapshot()
		batch := make([]OutMessage, 6)
		for i := range batch {
			id := fmt.Sprintf("c-%d", i)
			batch[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		if _, err := e.Send(ctx, "q-contend", batch...); err != nil {
			t.Fatal(err)
		}
		r1, r2 := <-ch1, <-ch2
		after := f.snapshot()
		f.delay.Store(0)

		if r1.err != nil || r2.err != nil {
			t.Fatalf("competing Receives failed: r1=%v r2=%v", r1.err, r2.err)
		}
		seen := make(map[int64]bool)
		for _, m := range append(r1.msgs, r2.msgs...) {
			if seen[m.SeqNumber] {
				t.Fatalf("duplicate claim of seq=%d across competing consumers", m.SeqNumber)
			}
			seen[m.SeqNumber] = true
		}
		if len(seen) != 6 {
			t.Fatalf("claimed %d unique msgs across competing consumers, want 6 (r1=%d r2=%d)", len(seen), len(r1.msgs), len(r2.msgs))
		}
		// Batch Send opens 1 interactive BEGIN; neither competing Receive may open one.
		if deltaInteractiveBegins := after.InteractiveBegins - before.InteractiveBegins; deltaInteractiveBegins > 1 {
			t.Fatalf("competing consumers opened %d interactive transactions beyond Send, want 0", deltaInteractiveBegins-1)
		}
	})

	t.Run("partial_visibility", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "q-vis", QueueConfig{LockDurationMs: 3_000}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.loadQueue(ctx, "q-vis"); err != nil {
			t.Fatal(err)
		}

		// Schedule 10 future messages first (not yet visible), then park consumer.
		futureAt := e.now() + 60_000
		for i := 0; i < 10; i++ {
			id := fmt.Sprintf("fut-%02d", i)
			if _, err := e.Schedule(ctx, "q-vis", OutMessage{MessageID: id, Body: []byte(id)}, futureAt); err != nil {
				t.Fatal(err)
			}
		}

		gate := receivegate.New()
		type outRes struct {
			msgs []*Message
			err  error
		}
		ch := make(chan outRes, 1)
		go func() {
			m, err := e.Receive(receivegate.WithContext(ctx, gate), "q-vis", ReceiveOptions{MaxMessages: 16, WaitMs: 10_000, AttemptID: "vis-att"})
			ch <- outRes{m, err}
		}()
		<-gate.FirstParked()

		f.delay.Store(int64(200 * time.Millisecond))
		before := f.snapshot()
		nowBatch := make([]OutMessage, 6)
		for i := range nowBatch {
			id := fmt.Sprintf("now-%02d", i)
			nowBatch[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		if _, err := e.Send(ctx, "q-vis", nowBatch...); err != nil {
			t.Fatal(err)
		}
		res := <-ch
		after := f.snapshot()
		nowMs := e.now()
		f.delay.Store(0)

		if res.err != nil {
			t.Fatalf("partial visibility Receive failed: %v", res.err)
		}
		if len(res.msgs) != 6 {
			t.Fatalf("got %d visible msgs, want 6", len(res.msgs))
		}
		for _, m := range res.msgs {
			if !strings.HasPrefix(m.MessageID, "now-") {
				t.Fatalf("claimed future scheduled message prematurely: %s", m.MessageID)
			}
			if m.LockedUntilMs <= nowMs {
				t.Fatalf("visible msg %s expired on return", m.MessageID)
			}
		}
		// Batch Send opens 1 interactive BEGIN and 3 write POSTs; Receive adds 1 probe + 1 write POST.
		if after.InteractiveBegins-before.InteractiveBegins > 1 || after.WriteRequests-before.WriteRequests > 4 || after.ProbeRequests-before.ProbeRequests > 1 {
			t.Fatalf("unexpected remote traffic on partial visibility: interactive_begins=%d writes=%d probes=%d",
				after.InteractiveBegins-before.InteractiveBegins, after.WriteRequests-before.WriteRequests, after.ProbeRequests-before.ProbeRequests)
		}
		st, err := e.Stats(ctx, "q-vis")
		if err != nil || st.Locked != 6 || st.Scheduled != 10 {
			t.Fatalf("stats=%+v err=%v, want Locked=6 Scheduled=10", st, err)
		}
	})

	t.Run("cancellation_leaves_messages_active", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "q-cancel", QueueConfig{LockDurationMs: 3_000}); err != nil {
			t.Fatal(err)
		}
		gate := receivegate.New()
		rctx, cancelRecv := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			_, err := e.Receive(receivegate.WithContext(rctx, gate), "q-cancel", ReceiveOptions{MaxMessages: 16, WaitMs: 10_000, AttemptID: "cancel-att"})
			errCh <- err
		}()
		<-gate.FirstParked()
		cancelRecv()
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Receive err=%v, want context.Canceled", err)
		}
		// Sending after cancellation must leave messages active for a fresh consumer.
		if _, err := e.SendOne(ctx, "q-cancel", OutMessage{MessageID: "after-cancel", Body: []byte("ok")}); err != nil {
			t.Fatal(err)
		}
		got, err := e.Receive(ctx, "q-cancel", ReceiveOptions{MaxMessages: 16, AttemptID: "cancel-att"})
		if err != nil || len(got) != 1 || got[0].MessageID != "after-cancel" {
			t.Fatalf("post-cancel Receive: len=%d err=%v", len(got), err)
		}
	})

	t.Run("lost_ack_replay_and_restart", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)

		// Put a programmable fault proxy in front of f.server that drops ONE
		// response AFTER the fast batch claim + receive_attempts has committed.
		target, err := url.Parse(f.server.URL)
		if err != nil {
			t.Fatal(err)
		}
		rp := httputil.NewSingleHostReverseProxy(target)
		var dropRequestWithAttempts atomic.Bool
		var droppedCommit atomic.Bool
		var proxyMu sync.Mutex
		proxy2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var reqBuf strings.Builder
			buf := make([]byte, 32*1024)
			for {
				n, rerr := r.Body.Read(buf)
				if n > 0 {
					reqBuf.Write(buf[:n])
				}
				if rerr != nil {
					break
				}
			}
			raw := reqBuf.String()
			r.Body = http.NoBody
			r2 := r.Clone(r.Context())
			r2.Body = newReadCloserString(raw)
			r2.ContentLength = int64(len(raw))
			if dropRequestWithAttempts.Load() && strings.Contains(raw, "INSERT OR REPLACE INTO receive_attempts") {
				rec := httptest.NewRecorder()
				rp.ServeHTTP(rec, r2) // commit on server first!
				proxyMu.Lock()
				shouldDrop := dropRequestWithAttempts.CompareAndSwap(true, false)
				proxyMu.Unlock()
				if shouldDrop {
					droppedCommit.Store(true)
					if hj, ok := w.(http.Hijacker); ok {
						if conn, _, herr := hj.Hijack(); herr == nil {
							_ = conn.Close()
							return
						}
					}
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				for k, vs := range rec.Header() {
					w.Header()[k] = vs
				}
				w.WriteHeader(rec.Code)
				_, _ = w.Write(rec.Body.Bytes())
				return
			}
			rp.ServeHTTP(w, r2)
		}))
		defer proxy2.Close()

		dsn2 := "libsql://" + strings.TrimPrefix(proxy2.URL, "http://") + "?tls=0"
		open2 := func() *Engine {
			eng, err := Open(ctx, Options{
				DB:                      dsn2,
				DisableBackground:       true,
				PreserveUnexpiredLeases: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			return eng
		}

		e2 := open2()
		if err := e2.CreateQueue(ctx, "q-lost-ack-2", QueueConfig{LockDurationMs: 10_000}); err != nil {
			t.Fatal(err)
		}
		if _, err := e2.loadQueue(ctx, "q-lost-ack-2"); err != nil {
			t.Fatal(err)
		}
		type outRes struct {
			msgs []*Message
			err  error
		}
		out := make([]OutMessage, 16)
		for i := range out {
			id := fmt.Sprintf("la-%02d", i)
			out[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		gate2 := receivegate.New()
		ch2 := make(chan outRes, 1)
		go func() {
			m, err := e2.Receive(receivegate.WithContext(ctx, gate2), "q-lost-ack-2", ReceiveOptions{
				MaxMessages: 16,
				WaitMs:      10_000,
				Mode:        PeekLock,
				AttemptID:   "lost-ack-att-2",
			})
			ch2 <- outRes{m, err}
		}()
		<-gate2.FirstParked()

		dropRequestWithAttempts.Store(true)
		if _, err := e2.Send(ctx, "q-lost-ack-2", out...); err != nil {
			t.Fatal(err)
		}
		first := <-ch2
		if !droppedCommit.Load() {
			t.Fatal("proxy did not intercept and drop fast batch receive_attempts commit")
		}
		if !errors.Is(first.err, ErrOutcomeUnknown) {
			t.Fatalf("lost-ACK fast batch Receive err=%v, want ErrOutcomeUnknown", first.err)
		}

		// Close and reopen engine (simulating broker restart with PreserveUnexpiredLeases).
		if err := e2.Close(); err != nil {
			t.Fatal(err)
		}
		e3 := open2()
		defer func() {
			if err := e3.Close(); err != nil {
				t.Error(err)
			}
		}()

		replayed, err := e3.Receive(ctx, "q-lost-ack-2", ReceiveOptions{
			MaxMessages: 16,
			Mode:        PeekLock,
			AttemptID:   "lost-ack-att-2",
		})
		if err != nil {
			t.Fatalf("post-restart AttemptID replay failed: %v", err)
		}
		if len(replayed) != 16 {
			t.Fatalf("post-restart replay returned %d msgs, want 16", len(replayed))
		}
		// Replay again before settlement: tokens & deadlines must stay identical.
		replayed2, err := e3.Receive(ctx, "q-lost-ack-2", ReceiveOptions{
			MaxMessages: 16,
			Mode:        PeekLock,
			AttemptID:   "lost-ack-att-2",
		})
		if err != nil || len(replayed2) != 16 {
			t.Fatalf("second replay: len=%d err=%v", len(replayed2), err)
		}
		items := make([]SettleItem, 16)
		for i := range replayed {
			if replayed[i].DeliveryCount != 1 {
				t.Fatalf("replayed[%d] delivery_count=%d, want 1 (no redelivery)", i, replayed[i].DeliveryCount)
			}
			if replayed2[i].SeqNumber != replayed[i].SeqNumber ||
				replayed2[i].LockToken != replayed[i].LockToken ||
				replayed2[i].LockedUntilMs != replayed[i].LockedUntilMs {
				t.Fatalf("second replay[%d] changed token/deadline", i)
			}
			items[i] = SettleItem{SeqNumber: replayed[i].SeqNumber, LockToken: replayed[i].LockToken}
		}
		resBatch, err := e3.CompleteBatch(ctx, "q-lost-ack-2", items)
		if err != nil {
			t.Fatalf("post-restart CompleteBatch failed: %v", err)
		}
		for i, item := range resBatch {
			if !item.Ok {
				t.Fatalf("post-restart CompleteBatch[%d] not ok", i)
			}
		}
		st, err := e3.Stats(ctx, "q-lost-ack-2")
		if err != nil || st.Total != 0 {
			t.Fatalf("stats after post-restart settlement: %+v err=%v, want Total=0", st, err)
		}
	})
}

type stringReadCloser struct{ *strings.Reader }

func (stringReadCloser) Close() error { return nil }

func newReadCloserString(s string) stringReadCloser {
	return stringReadCloser{strings.NewReader(s)}
}
