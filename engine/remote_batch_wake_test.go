package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

func TestRemoteStaleAttemptBoundedReclaim(t *testing.T) {
	t.Run("full_expiry_bounded_16_17_256", func(t *testing.T) {
		for _, maxReq := range []int{16, 17, 256} {
			maxReq := maxReq
			t.Run(fmt.Sprintf("max_%d", maxReq), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				f := newSQLiteHranaFixture(t)
				e := f.openEngine(t, true)
				if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
					t.Fatal(err)
				}
				const initialBatch = 16
				const freshBatch = 20
				msgs := make([]OutMessage, initialBatch+freshBatch)
				for i := range msgs {
					id := fmt.Sprintf("exp-%d-%02d", maxReq, i)
					msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
				}
				seqs, err := e.Send(ctx, "q", msgs...)
				if err != nil {
					t.Fatal(err)
				}

				f.delay.Store(int64(200 * time.Millisecond))
				first, err := e.Receive(ctx, "q", ReceiveOptions{
					MaxMessages: maxReq,
					WaitMs:      20000,
					Mode:        PeekLock,
					AttemptID:   "att-full-exp",
				})
				if err != nil || len(first) != 16 {
					t.Fatalf("initial Receive: len=%d err=%v, want 16", len(first), err)
				}

				// Wait past the 3s lease while the 5m receive_attempts row stays live.
				time.Sleep(3200 * time.Millisecond)

				before := f.snapshot()
				start := time.Now()
				got, err := e.Receive(ctx, "q", ReceiveOptions{
					MaxMessages: maxReq,
					WaitMs:      20000,
					Mode:        PeekLock,
					AttemptID:   "att-full-exp",
				})
				elapsed := time.Since(start)
				after := f.snapshot()
				now := e.now()
				f.delay.Store(0)

				if err != nil {
					t.Fatalf("stale-attempt retry err=%v", err)
				}
				if len(got) != 16 {
					t.Fatalf("stale-attempt retry len=%d, want 16 (bounded)", len(got))
				}
				totalHTTP := after.Requests - before.Requests
				interactive := after.InteractiveBegins - before.InteractiveBegins
				if totalHTTP > 2 || interactive != 0 {
					t.Fatalf("stale-attempt retry HTTP=%d interactive=%d elapsed=%v, want HTTP<=2 interactive=0",
						totalHTTP, interactive, elapsed)
				}
				for i, m := range got {
					if m.SeqNumber != seqs[initialBatch+i] || m.DeliveryCount != 1 {
						t.Fatalf("got[%d] seq=%d dc=%d, want seq=%d dc=1", i, m.SeqNumber, m.DeliveryCount, seqs[initialBatch+i])
					}
					if m.LockedUntilMs <= now {
						t.Fatalf("got[%d] expired at return (rem=%dms)", i, m.LockedUntilMs-now)
					}
				}
				// Expired tokens from the first batch must never be re-granted or settleable.
				if err := e.Complete(ctx, "q", first[0].SeqNumber, first[0].LockToken); !errors.Is(err, ErrLockLost) {
					t.Fatalf("Complete with expired first token err=%v, want ErrLockLost", err)
				}
				// Fresh batch must settle immediately.
				items := make([]SettleItem, len(got))
				for i, m := range got {
					items[i] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
				}
				res, err := e.CompleteBatch(ctx, "q", items)
				if err != nil {
					t.Fatalf("CompleteBatch fresh: %v", err)
				}
				for i, r := range res {
					if !r.Ok {
						t.Fatalf("CompleteBatch fresh[%d] not ok", i)
					}
				}
			})
		}
	})

	t.Run("live_replay_preserves_tokens_and_deadlines", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 5000}); err != nil {
			t.Fatal(err)
		}
		msgs := make([]OutMessage, 20)
		for i := range msgs {
			id := fmt.Sprintf("live-%02d", i)
			msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		if _, err := e.Send(ctx, "q", msgs...); err != nil {
			t.Fatal(err)
		}

		f.delay.Store(int64(200 * time.Millisecond))
		first, err := e.Receive(ctx, "q", ReceiveOptions{
			MaxMessages: 17,
			Mode:        PeekLock,
			AttemptID:   "att-live-replay",
		})
		if err != nil || len(first) != 16 {
			t.Fatalf("first Receive: len=%d err=%v, want 16", len(first), err)
		}
		time.Sleep(100 * time.Millisecond)

		before := f.snapshot()
		replayed, err := e.Receive(ctx, "q", ReceiveOptions{
			MaxMessages: 17,
			Mode:        PeekLock,
			AttemptID:   "att-live-replay",
		})
		after := f.snapshot()
		f.delay.Store(0)

		if err != nil || len(replayed) != 16 {
			t.Fatalf("live replay: len=%d err=%v, want 16", len(replayed), err)
		}
		if gotHTTP := after.Requests - before.Requests; gotHTTP > 2 {
			t.Fatalf("live replay HTTP=%d, want <=2", gotHTTP)
		}
		if gotInter := after.InteractiveBegins - before.InteractiveBegins; gotInter != 0 {
			t.Fatalf("live replay interactive=%d, want 0", gotInter)
		}
		for i := range first {
			if replayed[i].SeqNumber != first[i].SeqNumber ||
				replayed[i].LockToken != first[i].LockToken ||
				replayed[i].LockedUntilMs != first[i].LockedUntilMs ||
				replayed[i].DeliveryCount != 1 {
				t.Fatalf("live replay[%d] mismatch: got (%d,%s,%d,%d) want (%d,%s,%d,1)",
					i, replayed[i].SeqNumber, replayed[i].LockToken, replayed[i].LockedUntilMs, replayed[i].DeliveryCount,
					first[i].SeqNumber, first[i].LockToken, first[i].LockedUntilMs)
			}
		}
		// Remaining 4 messages must still be active (replay must not claim extra work).
		st, err := e.Stats(ctx, "q")
		if err != nil || st.Active != 4 || st.Locked != 16 {
			t.Fatalf("stats after live replay: %+v err=%v, want Active=4 Locked=16", st, err)
		}
	})

	t.Run("partial_token_invalidation_keeps_other_live_leases", func(t *testing.T) {
		for _, op := range []string{"complete", "abandon"} {
			op := op
			t.Run(op, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				f := newSQLiteHranaFixture(t)
				e := f.openEngine(t, true)
				if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 10000}); err != nil {
					t.Fatal(err)
				}
				msgs := make([]OutMessage, 32)
				for i := range msgs {
					id := fmt.Sprintf("part-%s-%02d", op, i)
					msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
				}
				if _, err := e.Send(ctx, "q", msgs...); err != nil {
					t.Fatal(err)
				}

				first, err := e.Receive(ctx, "q", ReceiveOptions{
					MaxMessages: 16,
					Mode:        PeekLock,
					AttemptID:   "att-partial",
				})
				if err != nil || len(first) != 16 {
					t.Fatalf("first Receive: len=%d err=%v", len(first), err)
				}

				// Invalidate exactly ONE lease (index 7) while the other 15 remain live.
				if op == "complete" {
					if err := e.Complete(ctx, "q", first[7].SeqNumber, first[7].LockToken); err != nil {
						t.Fatalf("complete index 7: %v", err)
					}
				} else {
					if err := e.Abandon(ctx, "q", first[7].SeqNumber, first[7].LockToken, 0); err != nil {
						t.Fatalf("abandon index 7: %v", err)
					}
				}

				liveSet := make(map[int64]string, 15)
				for i, m := range first {
					if i != 7 {
						liveSet[m.SeqNumber] = m.LockToken
					}
				}

				f.delay.Store(int64(200 * time.Millisecond))
				before := f.snapshot()
				reclaimed, err := e.Receive(ctx, "q", ReceiveOptions{
					MaxMessages: 17,
					Mode:        PeekLock,
					AttemptID:   "att-partial",
				})
				after := f.snapshot()
				now := e.now()
				f.delay.Store(0)

				if err != nil || len(reclaimed) != 16 {
					t.Fatalf("partial-invalidated retry: len=%d err=%v, want 16", len(reclaimed), err)
				}
				if gotHTTP := after.Requests - before.Requests; gotHTTP > 2 {
					t.Fatalf("partial-invalidated retry HTTP=%d, want <=2", gotHTTP)
				}
				if gotInter := after.InteractiveBegins - before.InteractiveBegins; gotInter != 0 {
					t.Fatalf("partial-invalidated retry interactive=%d, want 0", gotInter)
				}
				for i, m := range reclaimed {
					if m.LockedUntilMs <= now {
						t.Fatalf("reclaimed[%d] expired at return", i)
					}
					if _, stillLive := liveSet[m.SeqNumber]; stillLive {
						t.Fatalf("reclaimed[%d] seq=%d stole a still-live lease from original batch", i, m.SeqNumber)
					}
				}
				// All 15 still-live original tokens must remain intact and settleable.
				origItems := make([]SettleItem, 0, 15)
				for seq, tok := range liveSet {
					origItems = append(origItems, SettleItem{SeqNumber: seq, LockToken: tok})
				}
				origRes, err := e.CompleteBatch(ctx, "q", origItems)
				if err != nil {
					t.Fatalf("CompleteBatch original 15 live leases: %v", err)
				}
				for i, r := range origRes {
					if !r.Ok {
						t.Fatalf("original live lease[%d] lost ownership after partial invalidation", i)
					}
				}
				// All 16 newly reclaimed messages must also settle cleanly.
				newItems := make([]SettleItem, len(reclaimed))
				for i, m := range reclaimed {
					newItems[i] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
				}
				newRes, err := e.CompleteBatch(ctx, "q", newItems)
				if err != nil {
					t.Fatalf("CompleteBatch reclaimed 16: %v", err)
				}
				for i, r := range newRes {
					if !r.Ok {
						t.Fatalf("reclaimed[%d] settlement not ok", i)
					}
				}
				wantActive := int64(0)
				if op == "abandon" {
					wantActive = 1 // 16 fresh + 1 abandoned = 17 eligible, 16 reclaimed -> 1 active left
				}
				st, err := e.Stats(ctx, "q")
				if err != nil || st.Active != wantActive || st.Locked != 0 {
					t.Fatalf("final stats: %+v err=%v, want Active=%d Locked=0", st, err, wantActive)
				}
			})
		}
	})

	t.Run("concurrent_retries_after_stale_expiry", func(t *testing.T) {
		for _, callers := range []int{4, 6, 8} {
			callers := callers
			t.Run(fmt.Sprintf("callers_%d", callers), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				f := newSQLiteHranaFixture(t)
				e := f.openEngine(t, true)
				if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
					t.Fatal(err)
				}
				msgs := make([]OutMessage, 48)
				for i := range msgs {
					id := fmt.Sprintf("conc-%d-%02d", callers, i)
					msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
				}
				if _, err := e.Send(ctx, "q", msgs...); err != nil {
					t.Fatal(err)
				}
				first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 17, Mode: PeekLock, AttemptID: "att-conc"})
				if err != nil || len(first) != 16 {
					t.Fatalf("first: len=%d err=%v", len(first), err)
				}
				time.Sleep(3200 * time.Millisecond)

				f.delay.Store(int64(200 * time.Millisecond))
				type resT struct {
					msgs       []*Message
					err        error
					returnedAt int64
					elapsed    time.Duration
				}
				results := make([]resT, callers)
				var wg sync.WaitGroup
				startCh := make(chan struct{})
				for i := 0; i < callers; i++ {
					wg.Add(1)
					go func(idx int) {
						defer wg.Done()
						<-startCh
						t0 := time.Now()
						m, rerr := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 17, Mode: PeekLock, AttemptID: "att-conc"})
						results[idx] = resT{msgs: m, err: rerr, returnedAt: e.now(), elapsed: time.Since(t0)}
					}(i)
				}
				close(startCh)
				wg.Wait()
				f.delay.Store(0)

				base := results[0].msgs
				if results[0].err != nil || len(base) != 16 {
					t.Fatalf("caller[0]: len=%d err=%v, want 16", len(base), results[0].err)
				}
				for c := 0; c < callers; c++ {
					if results[c].err != nil || len(results[c].msgs) != 16 {
						t.Fatalf("caller[%d]: len=%d err=%v, want 16", c, len(results[c].msgs), results[c].err)
					}
					for j := range base {
						m := results[c].msgs[j]
						if m.LockedUntilMs <= results[c].returnedAt {
							t.Fatalf("caller[%d][%d] expired at return (rem=%dms elapsed=%v)",
								c, j, m.LockedUntilMs-results[c].returnedAt, results[c].elapsed)
						}
						if m.SeqNumber != base[j].SeqNumber || m.LockToken != base[j].LockToken || m.LockedUntilMs != base[j].LockedUntilMs {
							t.Fatalf("caller[%d][%d] diverged from caller[0]: double-claim detected", c, j)
						}
					}
				}
				// Exactly 16 fresh messages should be locked; the remaining 16 fresh stay active.
				st, err := e.Stats(ctx, "q")
				if err != nil || st.Active != 16 {
					t.Fatalf("stats after concurrent retries: %+v err=%v, want Active=16 (no double-claim)", st, err)
				}
				items := make([]SettleItem, len(base))
				for i, m := range base {
					items[i] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
				}
				if res, err := e.CompleteBatch(ctx, "q", items); err != nil {
					t.Fatalf("CompleteBatch: %v", err)
				} else {
					for i, r := range res {
						if !r.Ok {
							t.Fatalf("CompleteBatch[%d] not ok", i)
						}
					}
				}
			})
		}
	})

	t.Run("controllable_clock_boundary_crossing", func(t *testing.T) {
		openClockRemote := func(t *testing.T, f *sqliteHranaFixture, clock *atomic.Int64, onReq func(body []byte)) *Engine {
			t.Helper()
			targetURL, err := url.Parse(f.server.URL)
			if err != nil {
				t.Fatal(err)
			}
			rp := httputil.NewSingleHostReverseProxy(targetURL)
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, rerr := io.ReadAll(r.Body)
				if rerr != nil {
					http.Error(w, rerr.Error(), http.StatusInternalServerError)
					return
				}
				_ = r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(raw))
				rp.ServeHTTP(w, r)
				if onReq != nil {
					onReq(raw)
				}
			}))
			t.Cleanup(proxy.Close)
			dsn := "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0"
			e, err := Open(context.Background(), Options{
				DB:                      dsn,
				Now:                     clock.Load,
				DisableBackground:       true,
				PreserveUnexpiredLeases: true,
				Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			return e
		}

		t.Run("replay_crosses_expiry_reclaims_fresh", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newSQLiteHranaFixture(t)
			var clock atomic.Int64
			clock.Store(1_000_000)
			var armJump atomic.Bool
			e := openClockRemote(t, f, &clock, func(body []byte) {
				if armJump.Load() && bytes.Contains(body, []byte("DELETE FROM receive_attempts")) {
					if armJump.CompareAndSwap(true, false) {
						clock.Add(200) // crosses 1_003_000 deadline during replay RTT
					}
				}
			})
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
				t.Fatal(err)
			}
			msgs := make([]OutMessage, 32)
			for i := range msgs {
				id := fmt.Sprintf("clk-%02d", i)
				msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			seqs, err := e.Send(ctx, "q", msgs...)
			if err != nil {
				t.Fatal(err)
			}
			first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 17, Mode: PeekLock, AttemptID: "att-clk"})
			if err != nil || len(first) != 16 || first[0].LockedUntilMs != 1_003_000 {
				t.Fatalf("first: len=%d err=%v", len(first), err)
			}
			clock.Store(1_002_900) // 100ms before expiry
			armJump.Store(true)

			got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 17, Mode: PeekLock, AttemptID: "att-clk"})
			now := clock.Load()
			if err != nil || len(got) != 16 {
				t.Fatalf("boundary retry: len=%d err=%v, want 16 fresh messages", len(got), err)
			}
			for i, m := range got {
				if m.SeqNumber != seqs[16+i] {
					t.Fatalf("got[%d] seq=%d, want fresh seq=%d", i, m.SeqNumber, seqs[16+i])
				}
				if m.LockedUntilMs <= now {
					t.Fatalf("got[%d] already expired at return: until=%d now=%d", i, m.LockedUntilMs, now)
				}
			}
			if err := e.Complete(ctx, "q", got[0].SeqNumber, got[0].LockToken); err != nil {
				t.Fatalf("immediate Complete on fresh batch failed: %v", err)
			}
		})

		t.Run("replay_crosses_expiry_empty_queue_returns_empty", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newSQLiteHranaFixture(t)
			var clock atomic.Int64
			clock.Store(2_000_000)
			var armJump atomic.Bool
			e := openClockRemote(t, f, &clock, func(body []byte) {
				if armJump.Load() && bytes.Contains(body, []byte("DELETE FROM receive_attempts")) {
					if armJump.CompareAndSwap(true, false) {
						clock.Add(200)
					}
				}
			})
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
				t.Fatal(err)
			}
			msgs := make([]OutMessage, 16)
			for i := range msgs {
				id := fmt.Sprintf("empty-%02d", i)
				msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			if _, err := e.Send(ctx, "q", msgs...); err != nil {
				t.Fatal(err)
			}
			first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-empty"})
			if err != nil || len(first) != 16 {
				t.Fatalf("first: len=%d err=%v", len(first), err)
			}
			clock.Store(2_002_900)
			armJump.Store(true)

			got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-empty"})
			if err != nil || len(got) != 0 {
				t.Fatalf("expected empty non-expired result, got len=%d err=%v", len(got), err)
			}
		})

		t.Run("fresh_claim_expires_during_stall_reverts_and_never_returns_unavailable", func(t *testing.T) {
			t.Parallel()
			for _, maxDC := range []int{1, 2} {
				maxDC := maxDC
				t.Run(fmt.Sprintf("dc%d", maxDC), func(t *testing.T) {
					t.Parallel()
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					f := newSQLiteHranaFixture(t)
					var clock atomic.Int64
					clock.Store(3_000_000)
					var armStall atomic.Bool
					e := openClockRemote(t, f, &clock, func(body []byte) {
						if armStall.Load() && bytes.Contains(body, []byte("INSERT OR REPLACE INTO receive_attempts")) {
							if armStall.CompareAndSwap(true, false) {
								clock.Add(3500) // exceeds 3000ms LockDuration during DB write RTT
							}
						}
					})
					if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: maxDC}); err != nil {
						t.Fatal(err)
					}
					seq, err := e.SendOne(ctx, "q", OutMessage{MessageID: "stall-1", Body: []byte("stall")})
					if err != nil {
						t.Fatal(err)
					}
					armStall.Store(true)
					got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, Mode: PeekLock, AttemptID: "att-stall"})
					if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrUnavailable) || len(got) != 0 {
						t.Fatalf("expected ErrOutcomeUnknown (not ErrUnavailable) for committed expired claim, got len=%d err=%v", len(got), err)
					}
					// CAS revert must have restored the unreturned claim back to active with delivery_count=0.
					retry, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, Mode: PeekLock, AttemptID: "att-stall"})
					if err != nil || len(retry) != 1 {
						t.Fatalf("retry after CAS revert: len=%d err=%v", len(retry), err)
					}
					if retry[0].SeqNumber != seq || retry[0].MessageID != "stall-1" || retry[0].DeliveryCount != 1 {
						t.Fatalf("retry identity/dc mismatch: seq=%d id=%q dc=%d", retry[0].SeqNumber, retry[0].MessageID, retry[0].DeliveryCount)
					}
					if err := e.Complete(ctx, "q", retry[0].SeqNumber, retry[0].LockToken); err != nil {
						t.Fatalf("complete after retry: %v", err)
					}
					st, err := e.Stats(ctx, "q")
					if err != nil || st.Total != 0 || st.DeadLettered != 0 {
						t.Fatalf("want drained queue with 0 DLQ, got %+v err=%v", st, err)
					}
				})
			}
		})

		t.Run("fresh_claim_when_sweeper_already_reaped_never_returns_unavailable", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newSQLiteHranaFixture(t)
			var clock atomic.Int64
			clock.Store(3_500_000)
			var armStall atomic.Bool
			e := openClockRemote(t, f, &clock, func(body []byte) {
				if armStall.Load() && bytes.Contains(body, []byte("INSERT OR REPLACE INTO receive_attempts")) {
					if armStall.CompareAndSwap(true, false) {
						clock.Add(3500)
						// Simulate background reaper already moving the expired dc=1 message to DLQ
						// before CAS revert executes.
						_, _ = f.db.Exec(`UPDATE messages SET state='dead_lettered', locked_until=0, lock_token=NULL, dead_letter_reason='MaxDeliveryCountExceeded' WHERE state='locked'`)
					}
				}
			})
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 1}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "q", OutMessage{MessageID: "reaped-1", Body: []byte("r")}); err != nil {
				t.Fatal(err)
			}
			armStall.Store(true)
			got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, Mode: PeekLock, AttemptID: "att-reaped"})
			if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrUnavailable) || len(got) != 0 {
				t.Fatalf("must return ErrOutcomeUnknown (never ErrUnavailable) when already reaped, got len=%d err=%v", len(got), err)
			}
			st, err := e.Stats(ctx, "q")
			if err != nil || st.DeadLettered != 1 {
				t.Fatalf("expected reaped DLQ row preserved, got %+v err=%v", st, err)
			}
		})

		t.Run("remote_receive_deferred_batches_in_one_rtt", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newSQLiteHranaFixture(t)
			e := f.openEngine(t, true)
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
				t.Fatal(err)
			}
			in := make([]OutMessage, 6)
			for i := range in {
				id := fmt.Sprintf("def-%d", i)
				in[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			seqs, err := e.Send(ctx, "q", in...)
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 6, Mode: PeekLock})
			if err != nil || len(claimed) != 6 {
				t.Fatalf("initial receive: len=%d err=%v", len(claimed), err)
			}
			for _, m := range claimed {
				if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
			}

			f.delay.Store(int64(200 * time.Millisecond))
			beforePosts := f.snapshot().Requests
			t0 := time.Now()
			picked, err := e.ReceiveDeferred(ctx, "q", seqs...)
			elapsed := time.Since(t0)
			posts := f.snapshot().Requests - beforePosts
			afterNow := e.now()
			f.delay.Store(0)
			if err != nil || len(picked) != 6 {
				t.Fatalf("remote ReceiveDeferred: len=%d err=%v posts=%d elapsed=%v", len(picked), err, posts, elapsed)
			}
			if posts > 2 {
				t.Fatalf("remote ReceiveDeferred used %d HTTP posts (want <= 2 for 6 seqs)", posts)
			}
			for i, m := range picked {
				if m.SeqNumber != seqs[i] || m.MessageID != in[i].MessageID || m.DeliveryCount != 2 {
					t.Fatalf("picked[%d] mismatch: %+v", i, m)
				}
				if m.LockedUntilMs <= afterNow {
					t.Fatalf("picked[%d] already expired: until=%d now=%d", i, m.LockedUntilMs, afterNow)
				}
				if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatalf("complete picked[%d]: %v", i, err)
				}
			}
			st, err := e.Stats(ctx, "q")
			if err != nil || st.Total != 0 || st.DeadLettered != 0 {
				t.Fatalf("want drained 0/0 after ReceiveDeferred, got %+v err=%v", st, err)
			}
		})

		t.Run("receive_deferred_full_expiry_reverts_and_never_returns_unavailable", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newSQLiteHranaFixture(t)
			var clock atomic.Int64
			clock.Store(6_000_000)
			var armStall atomic.Bool
			e := openClockRemote(t, f, &clock, func(body []byte) {
				if armStall.Load() && bytes.Contains(body, []byte("state='deferred'")) {
					if armStall.CompareAndSwap(true, false) {
						clock.Add(3500)
					}
				}
			})
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
				t.Fatal(err)
			}
			in := make([]OutMessage, 6)
			for i := range in {
				id := fmt.Sprintf("defstall-%d", i)
				in[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			seqs, err := e.Send(ctx, "q", in...)
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 6, Mode: PeekLock})
			if err != nil || len(claimed) != 6 {
				t.Fatalf("initial receive: len=%d err=%v", len(claimed), err)
			}
			for _, m := range claimed {
				if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
			}

			armStall.Store(true)
			picked, err := e.ReceiveDeferred(ctx, "q", seqs...)
			if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrUnavailable) || len(picked) != 0 {
				t.Fatalf("expected ErrOutcomeUnknown (not ErrUnavailable) for stalled ReceiveDeferred, got len=%d err=%v", len(picked), err)
			}
			// CAS revert must restore all 6 back to deferred with delivery_count=1 so retry succeeds with dc=2.
			st, err := e.Stats(ctx, "q")
			if err != nil || st.Deferred != 6 || st.Locked != 0 || st.DeadLettered != 0 {
				t.Fatalf("expected all 6 reverted to deferred, got %+v err=%v", st, err)
			}
			retry, err := e.ReceiveDeferred(ctx, "q", seqs...)
			if err != nil || len(retry) != 6 {
				t.Fatalf("retry ReceiveDeferred: len=%d err=%v", len(retry), err)
			}
			for i, m := range retry {
				if m.SeqNumber != seqs[i] || m.MessageID != in[i].MessageID || m.DeliveryCount != 2 {
					t.Fatalf("retry[%d] mismatch: %+v", i, m)
				}
				if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatalf("complete retry[%d]: %v", i, err)
				}
			}
			st, err = e.Stats(ctx, "q")
			if err != nil || st.Total != 0 || st.DeadLettered != 0 {
				t.Fatalf("expected drained queue 0/0, got %+v err=%v", st, err)
			}
		})

		t.Run("receive_deferred_partial_expiry_preserves_live_and_reverts_expired", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			var clock atomic.Int64
			clock.Store(7_000_000)
			var step atomic.Bool
			e, err := Open(ctx, Options{
				DB:                ":memory:",
				DisableBackground: true,
				Now: func() int64 {
					if step.Load() {
						return clock.Add(800) // each per-item ReceiveDeferred advances 800ms -> items 0-1 expire before item 5 finishes
					}
					return clock.Load()
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
				t.Fatal(err)
			}
			in := make([]OutMessage, 6)
			for i := range in {
				id := fmt.Sprintf("part-%d", i)
				in[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			seqs, err := e.Send(ctx, "q", in...)
			if err != nil {
				t.Fatal(err)
			}
			initClaim, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 6, Mode: PeekLock})
			if err != nil || len(initClaim) != 6 {
				t.Fatalf("init claim: len=%d err=%v", len(initClaim), err)
			}
			for _, m := range initClaim {
				if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
			}

			step.Store(true)
			got, err := e.ReceiveDeferred(ctx, "q", seqs...)
			step.Store(false)
			nowAfter := clock.Load()
			if err != nil {
				t.Fatalf("partial-expiry ReceiveDeferred should return live subset without error, got err=%v", err)
			}
			if len(got) == 0 || len(got) >= 6 {
				t.Fatalf("expected strict live subset (1..5), got %d", len(got))
			}
			seen := map[int64]bool{}
			for _, m := range got {
				if m.LockedUntilMs <= nowAfter {
					t.Fatalf("returned expired member seq=%d until=%d now=%d", m.SeqNumber, m.LockedUntilMs, nowAfter)
				}
				if m.DeliveryCount != 2 {
					t.Fatalf("live member seq=%d dc=%d want 2", m.SeqNumber, m.DeliveryCount)
				}
				if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatalf("complete live member seq=%d: %v", m.SeqNumber, err)
				}
				seen[m.SeqNumber] = true
			}
			var missing []int64
			for _, s := range seqs {
				if !seen[s] {
					missing = append(missing, s)
				}
			}
			// Reverted expired items must still be deferred at dc=1 and immediately pickable at dc=2.
			retry, err := e.ReceiveDeferred(ctx, "q", missing...)
			if err != nil || len(retry) != len(missing) {
				t.Fatalf("retry reverted deferred items: got=%d want=%d err=%v", len(retry), len(missing), err)
			}
			for _, m := range retry {
				if m.DeliveryCount != 2 {
					t.Fatalf("reverted retry seq=%d dc=%d want 2", m.SeqNumber, m.DeliveryCount)
				}
				if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatalf("complete reverted retry seq=%d: %v", m.SeqNumber, err)
				}
			}
			st, err := e.Stats(ctx, "q")
			if err != nil || st.Total != 0 || st.DeadLettered != 0 {
				t.Fatalf("want all 6 settled with 0 DLQ, got %+v err=%v", st, err)
			}
		})

		t.Run("renewed_past_original_deadline_keeps_live_ownership", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newSQLiteHranaFixture(t)
			var clock atomic.Int64
			clock.Store(4_000_000)
			e := openClockRemote(t, f, &clock, nil)
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
				t.Fatal(err)
			}
			msgs := make([]OutMessage, 20)
			for i := range msgs {
				id := fmt.Sprintf("rnw-%02d", i)
				msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
			}
			if _, err := e.Send(ctx, "q", msgs...); err != nil {
				t.Fatal(err)
			}
			first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-rnw"})
			if err != nil || len(first) != 16 || first[0].LockedUntilMs != 4_003_000 {
				t.Fatalf("first: len=%d err=%v", len(first), err)
			}
			clock.Store(4_002_000)
			items := make([]SettleItem, len(first))
			for i, m := range first {
				items[i] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
			}
			res, err := e.RenewBatch(ctx, "q", items)
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range res {
				if !r.Ok {
					t.Fatalf("RenewBatch[%d] not ok", i)
				}
			}
			// Past original 4_003_000 deadline, still well before renewed 4_005_000 deadline.
			clock.Store(4_003_500)
			replayed, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-rnw"})
			if err != nil || len(replayed) != 16 {
				t.Fatalf("renewed replay: len=%d err=%v", len(replayed), err)
			}
			for i, m := range replayed {
				if m.SeqNumber != first[i].SeqNumber || m.LockToken != first[i].LockToken {
					t.Fatalf("renewed replay[%d] lost original ownership", i)
				}
				if m.LockedUntilMs != 4_005_000 || m.LockedUntilMs <= clock.Load() {
					t.Fatalf("renewed replay[%d] deadline=%d, want live renewed deadline 4005000", i, m.LockedUntilMs)
				}
			}
		})

		t.Run("local_claim_round_replay_crosses_expiry", func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var clock atomic.Int64
			clock.Store(6_000_000)
			var calls atomic.Int64
			var jumpAt atomic.Int64
			e, err := Open(ctx, Options{
				DB:                ":memory:",
				DisableBackground: true,
				Now: func() int64 {
					n := calls.Add(1)
					if target := jumpAt.Load(); target > 0 && n == target {
						clock.Add(200) // crosses 6_003_000 between lookupAttempt and post-tx return check
					}
					return clock.Load()
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
				t.Fatal(err)
			}
			seqs, err := e.Send(ctx, "q",
				OutMessage{MessageID: "l1", Body: []byte("one")},
				OutMessage{MessageID: "l2", Body: []byte("two")},
			)
			if err != nil {
				t.Fatal(err)
			}
			first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, Mode: PeekLock, AttemptID: "att-local"})
			if err != nil || len(first) != 1 || first[0].SeqNumber != seqs[0] || first[0].LockedUntilMs != 6_003_000 {
				t.Fatalf("first: %+v err=%v", first, err)
			}
			clock.Store(6_002_900) // 100ms before expiry
			// In claimRoundInternal: call 1 = claimNow, call 2 = queueLiveAt, call 3 = post-inTx returnNow.
			// Jumping on call 3 simulates clock crossing deadline between tx and return.
			jumpAt.Store(calls.Load() + 3)
			got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, Mode: PeekLock, AttemptID: "att-local"})
			jumpAt.Store(0)
			now := clock.Load()
			if err != nil || len(got) != 1 {
				t.Fatalf("local boundary retry: got=%+v err=%v, want 1 fresh msg", got, err)
			}
			if got[0].SeqNumber != seqs[1] || got[0].LockedUntilMs <= now {
				t.Fatalf("local boundary retry returned seq=%d until=%d now=%d, want fresh seq=%d",
					got[0].SeqNumber, got[0].LockedUntilMs, now, seqs[1])
			}
		})
	})

	t.Run("restart_before_and_after_expiry", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		openEng := func() *Engine {
			eng, err := Open(ctx, Options{
				DB:                      f.dsn,
				DisableBackground:       true,
				PreserveUnexpiredLeases: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			return eng
		}

		e1 := openEng()
		if err := e1.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
			t.Fatal(err)
		}
		msgs := make([]OutMessage, 36)
		for i := range msgs {
			id := fmt.Sprintf("rst-%02d", i)
			msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		if _, err := e1.Send(ctx, "q", msgs...); err != nil {
			t.Fatal(err)
		}
		first, err := e1.Receive(ctx, "q", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-rst"})
		if err != nil || len(first) != 16 {
			t.Fatalf("first: len=%d err=%v", len(first), err)
		}
		if err := e1.Close(); err != nil {
			t.Fatal(err)
		}

		// Restart #1 BEFORE expiry: valid replay must return identical tokens in <=2 HTTP POSTs.
		e2 := openEng()
		if _, err := e2.loadQueue(ctx, "q"); err != nil {
			t.Fatal(err)
		}
		f.delay.Store(int64(200 * time.Millisecond))
		before1 := f.snapshot()
		replayed, err := e2.Receive(ctx, "q", ReceiveOptions{MaxMessages: 17, Mode: PeekLock, AttemptID: "att-rst"})
		after1 := f.snapshot()
		f.delay.Store(0)
		if err != nil || len(replayed) != 16 {
			t.Fatalf("post-restart live replay: len=%d err=%v", len(replayed), err)
		}
		if gotHTTP := after1.Requests - before1.Requests; gotHTTP > 2 {
			t.Fatalf("post-restart live replay HTTP=%d, want <=2", gotHTTP)
		}
		for i := range first {
			if replayed[i].SeqNumber != first[i].SeqNumber || replayed[i].LockToken != first[i].LockToken {
				t.Fatalf("post-restart live replay[%d] token changed", i)
			}
		}
		if err := e2.Close(); err != nil {
			t.Fatal(err)
		}

		// Wait past 3s expiry, then Restart #2 AFTER expiry: bounded reclaim in <=2 HTTP POSTs.
		time.Sleep(3200 * time.Millisecond)
		e3 := openEng()
		defer func() { _ = e3.Close() }()
		if _, err := e3.loadQueue(ctx, "q"); err != nil {
			t.Fatal(err)
		}
		f.delay.Store(int64(200 * time.Millisecond))
		before2 := f.snapshot()
		reclaimed, err := e3.Receive(ctx, "q", ReceiveOptions{MaxMessages: 17, Mode: PeekLock, AttemptID: "att-rst"})
		after2 := f.snapshot()
		now := e3.now()
		f.delay.Store(0)
		if err != nil || len(reclaimed) != 16 {
			t.Fatalf("post-restart expired reclaim: len=%d err=%v", len(reclaimed), err)
		}
		if gotHTTP := after2.Requests - before2.Requests; gotHTTP > 2 {
			t.Fatalf("post-restart expired reclaim HTTP=%d, want <=2", gotHTTP)
		}
		for i, m := range reclaimed {
			if m.LockedUntilMs <= now {
				t.Fatalf("reclaimed[%d] expired at return", i)
			}
		}
		if err := e3.Complete(ctx, "q", first[0].SeqNumber, first[0].LockToken); !errors.Is(err, ErrLockLost) {
			t.Fatalf("expired token Complete err=%v, want ErrLockLost", err)
		}
		if err := e3.Complete(ctx, "q", reclaimed[0].SeqNumber, reclaimed[0].LockToken); err != nil {
			t.Fatalf("reclaimed[0] immediate Complete err=%v", err)
		}
	})

	t.Run("legacy_over32_lease_stale_fallback", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 3000}); err != nil {
			t.Fatal(err)
		}
		msgs := make([]OutMessage, 20)
		for i := range msgs {
			id := fmt.Sprintf("leg-%02d", i)
			msgs[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		if _, err := e.Send(ctx, "q", msgs...); err != nil {
			t.Fatal(err)
		}
		// Seed a synthetic stale attempt with 33 leases (> maxFastAttemptLeases=32)
		// referencing nonexistent/expired sequence numbers so lookupAttempt invalidates it.
		var leases []storedReceiveLease
		now := e.now()
		for i := 1; i <= 33; i++ {
			leases = append(leases, storedReceiveLease{
				SeqNumber:     int64(10000 + i),
				LockToken:     fmt.Sprintf("stale-tok-%d", i),
				LockedUntilMs: now - 1000,
			})
		}
		if err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
			var dummy []*Message
			for _, l := range leases {
				dummy = append(dummy, &Message{SeqNumber: l.SeqNumber, LockToken: l.LockToken, LockedUntilMs: l.LockedUntilMs})
			}
			_, err := storeAttempt(ctx, tx, "q", "att-legacy-33", PeekLock, dummy, now, now+300000)
			return err
		}); err != nil {
			t.Fatal(err)
		}

		f.delay.Store(int64(200 * time.Millisecond))
		got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 256, Mode: PeekLock, AttemptID: "att-legacy-33"})
		afterNow := e.now()
		f.delay.Store(0)
		if err != nil || len(got) != 16 {
			t.Fatalf("legacy >32 stale fallback: len=%d err=%v, want 16", len(got), err)
		}
		for i, m := range got {
			if m.LockedUntilMs <= afterNow {
				t.Fatalf("legacy fallback got[%d] expired at return", i)
			}
		}
		if err := e.Complete(ctx, "q", got[0].SeqNumber, got[0].LockToken); err != nil {
			t.Fatalf("legacy fallback immediate Complete: %v", err)
		}
	})
}

func TestRemoteBatchResponseSizingAndCommittedPrefix(t *testing.T) {
	seedDirect := func(t *testing.T, f *sqliteHranaFixture, queue, state string, dc int, now int64, bodies [][]byte, idPrefix string) []int64 {
		t.Helper()
		tx, err := f.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := tx.Prepare(`INSERT INTO messages(queue, state, delivery_count, enqueued_at, message_id, body) VALUES(?, ?, ?, ?, ?, ?)`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		seqs := make([]int64, 0, len(bodies))
		for i, body := range bodies {
			res, err := stmt.Exec(queue, state, dc, now, fmt.Sprintf("%s-%02d", idPrefix, i), body)
			if err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				t.Fatal(err)
			}
			id, err := res.LastInsertId()
			if err != nil {
				_ = stmt.Close()
				_ = tx.Rollback()
				t.Fatal(err)
			}
			seqs = append(seqs, id)
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return seqs
	}

	t.Run("large_receive_proactive_cap_and_adaptive_halving", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		// Mirror default sqld 10 MiB raw (~13.3 MiB base64 JSON) response cap.
		f.maxBatchResponseBytes.Store(13 << 20)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "qbig", QueueConfig{LockDurationMs: 120_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		payload := bytes.Repeat([]byte("A"), 1<<20)
		bodies := make([][]byte, 16)
		for i := range bodies {
			bodies[i] = payload
		}
		seedDirect(t, f, "qbig", "active", 0, e.now(), bodies, "b")

		// Proactive 8 MiB raw cap avoids hitting the 13 MiB JSON cap altogether.
		batch1, err := e.Receive(ctx, "qbig", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-big-1"})
		if err != nil || len(batch1) != 7 {
			t.Fatalf("proactive large Receive(Max=16): len=%d err=%v, want 7", len(batch1), err)
		}
		if hits := f.responseTooLargeHits.Load(); hits != 0 {
			t.Fatalf("proactive cap hit RESPONSE_TOO_LARGE %d times, want 0", hits)
		}
		// Exact AttemptID replay must also stay within the response cap.
		replay1, err := e.Receive(ctx, "qbig", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-big-1"})
		if err != nil || len(replay1) != len(batch1) {
			t.Fatalf("AttemptID replay of large batch: len=%d err=%v", len(replay1), err)
		}
		for i := range batch1 {
			if replay1[i].SeqNumber != batch1[i].SeqNumber || replay1[i].LockToken != batch1[i].LockToken {
				t.Fatalf("replay[%d] mismatch", i)
			}
			if err := e.Complete(ctx, "qbig", batch1[i].SeqNumber, batch1[i].LockToken); err != nil {
				t.Fatal(err)
			}
		}

		// Now tighten the provider cap to 4 MiB JSON (< proactive 8 MiB raw cap)
		// to verify adaptive halving recovers cleanly while preserving AttemptID.
		f.maxBatchResponseBytes.Store(4 << 20)
		batch2, err := e.Receive(ctx, "qbig", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-tight"})
		if err != nil || len(batch2) == 0 || len(batch2) > 3 {
			t.Fatalf("adaptive halving Receive(Max=16, 4MiB cap): len=%d err=%v, want 1..3", len(batch2), err)
		}
		if f.responseTooLargeHits.Load() == 0 {
			t.Fatal("expected tightened 4 MiB cap to exercise RESPONSE_TOO_LARGE adaptive halving")
		}
		replay2, err := e.Receive(ctx, "qbig", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-tight"})
		if err != nil || len(replay2) != len(batch2) {
			t.Fatalf("tight-cap AttemptID replay: len=%d err=%v", len(replay2), err)
		}
		for i, m := range batch2 {
			if replay2[i].SeqNumber != m.SeqNumber || replay2[i].LockToken != m.LockToken {
				t.Fatalf("tight-cap replay[%d] mismatch", i)
			}
			if err := e.Complete(ctx, "qbig", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
		// Also exercise tryFastReceiveAttemptRemote adaptive halving by seeding a
		// stale attempt whose leases expired, then claiming under the tight 4 MiB cap.
		if err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
			now := e.now()
			_, err := storeAttempt(ctx, tx, "qbig", "att-stale-halve", PeekLock, []*Message{
				{SeqNumber: 999991, LockToken: "expired-tok", LockedUntilMs: now - 1000},
			}, now, now+300_000)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		batch3, err := e.Receive(ctx, "qbig", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-stale-halve"})
		if err != nil || len(batch3) == 0 || len(batch3) > 3 {
			t.Fatalf("stale-attempt adaptive halving: len=%d err=%v, want 1..3", len(batch3), err)
		}
		for _, m := range batch3 {
			if err := e.Complete(ctx, "qbig", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
		// Drain remaining messages cleanly with zero DLQ.
		f.maxBatchResponseBytes.Store(0)
		for {
			rem, err := e.Receive(ctx, "qbig", ReceiveOptions{MaxMessages: 16, Mode: PeekLock})
			if err != nil {
				t.Fatalf("drain remaining: %v", err)
			}
			if len(rem) == 0 {
				break
			}
			for _, m := range rem {
				if err := e.Complete(ctx, "qbig", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
			}
		}
		st, err := e.Stats(ctx, "qbig")
		if err != nil || st.Total != 0 || st.DeadLettered != 0 {
			t.Fatalf("want drained 0/0, got %+v err=%v", st, err)
		}
	})

	t.Run("receive_deferred_mixed_sizes_and_adaptive_halving", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		// Force adaptive halving on the 1 MiB chunk after a small-message prefix commits.
		f.maxBatchResponseBytes.Store(2 << 20)
		e := f.openEngine(t, true)
		for _, mode := range []string{"small-first", "big-first"} {
			q := "qdef-" + mode
			if err := e.CreateQueue(ctx, q, QueueConfig{LockDurationMs: 120_000, MaxDeliveryCount: 2}); err != nil {
				t.Fatal(err)
			}
			bodies := make([][]byte, 8)
			for i := 0; i < 8; i++ {
				sz := 1024
				if (i < 4) == (mode == "big-first") {
					sz = 1 << 20
				}
				bodies[i] = bytes.Repeat([]byte{byte(i + 1)}, sz)
			}
			seqs := seedDirect(t, f, q, "deferred", 1, e.now(), bodies, mode)
			done := map[int64]bool{}
			for round := 0; round < 16 && len(done) < len(seqs); round++ {
				var rem []int64
				for _, s := range seqs {
					if !done[s] {
						rem = append(rem, s)
					}
				}
				got, err := e.ReceiveDeferred(ctx, q, rem...)
				if err != nil || len(got) == 0 {
					t.Fatalf("%s round %d: len=%d err=%v", mode, round, len(got), err)
				}
				for _, m := range got {
					if m.DeliveryCount != 2 {
						t.Fatalf("%s seq=%d dc=%d want 2", mode, m.SeqNumber, m.DeliveryCount)
					}
					if err := e.Complete(ctx, q, m.SeqNumber, m.LockToken); err != nil {
						t.Fatal(err)
					}
					done[m.SeqNumber] = true
				}
			}
			st, err := e.Stats(ctx, q)
			if err != nil || len(done) != 8 || st.Total != 0 || st.DeadLettered != 0 {
				t.Fatalf("%s end: done=%d st=%+v err=%v", mode, len(done), st, err)
			}
		}
		if f.responseTooLargeHits.Load() == 0 {
			t.Fatal("expected ReceiveDeferred mixed-size test to trigger adaptive halving")
		}
	})

	t.Run("receive_deferred_response_budget_parity", func(t *testing.T) {
		old := maxResponseBytes
		defer func() { maxResponseBytes = old }()

		// 1. Metadata-heavy small budget (4096 bytes, \x00 properties -> 6x JSON escape).
		maxResponseBytes = 4096
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "qmeta", QueueConfig{LockDurationMs: 60_000}); err != nil {
			t.Fatal(err)
		}
		item := OutMessage{Body: []byte("x"), Properties: map[string]string{"pad": strings.Repeat("\x00", 800)}}
		seqs := make([]int64, 0, 5)
		for i := 0; i < 5; i++ {
			seq, err := e.SendOne(ctx, "qmeta", item)
			if err != nil {
				t.Fatal(err)
			}
			m := recvOne(t, e, "qmeta")
			if err := e.Defer(ctx, "qmeta", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
			seqs = append(seqs, seq)
		}
		got, err := e.ReceiveDeferred(ctx, "qmeta", seqs...)
		if err != nil || len(got) != 1 {
			t.Fatalf("metadata budget ReceiveDeferred: len=%d err=%v, want 1", len(got), err)
		}
		st, err := e.Stats(ctx, "qmeta")
		if err != nil || st.Locked != 1 || st.Deferred != 4 {
			t.Fatalf("metadata budget stats = %+v err=%v, want locked=1 deferred=4", st, err)
		}

		// 2. Default 32 MiB budget on 32 x 1 MiB deferred messages (crossing item = 24).
		maxResponseBytes = old
		if err := e.CreateQueue(ctx, "q32m", QueueConfig{LockDurationMs: 120_000}); err != nil {
			t.Fatal(err)
		}
		bigBody := make([]byte, 1<<20)
		bodies32 := make([][]byte, 32)
		for i := range bodies32 {
			bodies32[i] = bigBody
		}
		seqs32 := seedDirect(t, f, "q32m", "deferred", 1, e.now(), bodies32, "b32")
		got32, err := e.ReceiveDeferred(ctx, "q32m", seqs32...)
		if err != nil || len(got32) != 24 {
			t.Fatalf("32 MiB budget ReceiveDeferred: len=%d err=%v, want 24", len(got32), err)
		}
		st32, err := e.Stats(ctx, "q32m")
		if err != nil || st32.Locked != 24 || st32.Deferred != 8 {
			t.Fatalf("32 MiB budget stats = %+v err=%v, want locked=24 deferred=8", st32, err)
		}
	})

	t.Run("receive_deferred_later_chunk_busy_returns_committed_prefix", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		var pickChunks, busyInjected atomic.Int64
		var armed atomic.Bool
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if armed.Load() && bytes.Contains(body, []byte("state='deferred'")) && bytes.Contains(body, []byte("delivery_count=delivery_count+1")) {
				if pickChunks.Add(1) > 1 {
					busyInjected.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"results":[{"type":"error","error":{"message":"database is locked","code":"SQLITE_BUSY"}},{"type":"ok","response":{"type":"close"}}]}`))
					return
				}
			}
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, f.server.URL+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxy.Close()

		e, err := Open(ctx, Options{
			DB:                      "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0",
			DisableBackground:       true,
			PreserveUnexpiredLeases: true,
			Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		if err := e.CreateQueue(ctx, "qbusy", QueueConfig{LockDurationMs: 5000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		in := make([]OutMessage, 17)
		for i := range in {
			in[i] = OutMessage{MessageID: fmt.Sprintf("m-%02d", i), Body: []byte("ok")}
		}
		seqs, err := e.Send(ctx, "qbusy", in...)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < 17; {
			ms, err := e.Receive(ctx, "qbusy", ReceiveOptions{MaxMessages: 17 - n, Mode: PeekLock})
			if err != nil || len(ms) == 0 {
				t.Fatalf("setup receive: len=%d err=%v", len(ms), err)
			}
			for _, m := range ms {
				if err := e.Defer(ctx, "qbusy", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
				n++
			}
		}

		// Chunk 0 commits 16; chunk 1 hits exhausted SQLITE_BUSY -> must return
		// the 16 live committed messages with err==nil (never ErrUnavailable).
		armed.Store(true)
		got, err := e.ReceiveDeferred(ctx, "qbusy", seqs...)
		armed.Store(false)
		if err != nil || len(got) != 16 {
			t.Fatalf("later-chunk BUSY ReceiveDeferred: len=%d err=%v, want 16 with nil err", len(got), err)
		}
		if busyInjected.Load() == 0 {
			t.Fatal("expected injected SQLITE_BUSY on chunk 1")
		}
		for _, m := range got {
			if err := e.Complete(ctx, "qbusy", m.SeqNumber, m.LockToken); err != nil {
				t.Fatalf("complete committed prefix seq=%d: %v", m.SeqNumber, err)
			}
		}
		// Disable busy injection and verify remaining 1 item completes cleanly.
		pickChunks.Store(-100)
		rem, err := e.ReceiveDeferred(ctx, "qbusy", seqs[16])
		if err != nil || len(rem) != 1 {
			t.Fatalf("retry remaining deferred item: len=%d err=%v", len(rem), err)
		}
		if err := e.Complete(ctx, "qbusy", rem[0].SeqNumber, rem[0].LockToken); err != nil {
			t.Fatal(err)
		}
		st, err := e.Stats(ctx, "qbusy")
		if err != nil || st.Total != 0 || st.DeadLettered != 0 {
			t.Fatalf("want drained 0/0, got %+v err=%v", st, err)
		}
	})

	t.Run("receive_deferred_cleanup_delay_rechecks_remaining_leases", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		var clock atomic.Int64
		clock.Store(9_000_000)
		var armed atomic.Bool
		var pickCount, undoCount atomic.Int64
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			isPick := bytes.Contains(body, []byte("state='deferred'")) && bytes.Contains(body, []byte("delivery_count=delivery_count+1"))
			isUndo := bytes.Contains(body, []byte("delivery_count=delivery_count-1"))
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, f.server.URL+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			respBody, _ := io.ReadAll(resp.Body)
			if armed.Load() {
				if isPick {
					switch pickCount.Add(1) {
					case 1:
						// Chunk 0 takes 1100ms (still > half of 3000ms lock so chunk 1 runs).
						clock.Add(1100)
					case 2:
						// Chunk 1 takes 2150ms -> chunk 0 expired (-250ms), chunk 1 live (+850ms).
						clock.Add(2150)
					}
				} else if isUndo {
					// First cleanup takes 1100ms -> chunk 1 ALSO crosses its lease deadline!
					if undoCount.Add(1) == 1 {
						clock.Add(1100)
					}
				}
			}
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(respBody)
		}))
		defer proxy.Close()

		e, err := Open(ctx, Options{
			DB:                      "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0",
			DisableBackground:       true,
			PreserveUnexpiredLeases: true,
			Now:                     clock.Load,
			Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		if err := e.CreateQueue(ctx, "qclean", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		in := make([]OutMessage, 17)
		for i := range in {
			in[i] = OutMessage{MessageID: fmt.Sprintf("c-%02d", i), Body: []byte("ok")}
		}
		seqs, err := e.Send(ctx, "qclean", in...)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < 17; {
			ms, err := e.Receive(ctx, "qclean", ReceiveOptions{MaxMessages: 17 - n, Mode: PeekLock})
			if err != nil || len(ms) == 0 {
				t.Fatalf("setup receive: len=%d err=%v", len(ms), err)
			}
			for _, m := range ms {
				if err := e.Defer(ctx, "qclean", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
				n++
			}
		}

		armed.Store(true)
		got, err := e.ReceiveDeferred(ctx, "qclean", seqs...)
		armed.Store(false)
		if len(got) != 0 || !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("cleanup-delay ReceiveDeferred: len=%d err=%v, want 0 + ErrOutcomeUnknown", len(got), err)
		}
		if undoCount.Load() < 2 {
			t.Fatalf("expected 2 CAS cleanup passes (chunk 0 + newly-expired chunk 1), got %d", undoCount.Load())
		}
		st, err := e.Stats(ctx, "qclean")
		if err != nil || st.Deferred != 17 || st.Locked != 0 || st.DeadLettered != 0 {
			t.Fatalf("expected all 17 reverted to deferred, got %+v err=%v", st, err)
		}
		retry, err := e.ReceiveDeferred(ctx, "qclean", seqs...)
		if err != nil || len(retry) != 17 {
			t.Fatalf("retry after full cleanup revert: len=%d err=%v", len(retry), err)
		}
		for _, m := range retry {
			if m.DeliveryCount != 2 {
				t.Fatalf("retry seq=%d dc=%d want 2", m.SeqNumber, m.DeliveryCount)
			}
			if err := e.Complete(ctx, "qclean", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("receive_deferred_later_chunk_outcome_unknown_preserves_prefix", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		var pickChunks atomic.Int64
		var armed atomic.Bool
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			if armed.Load() && bytes.Contains(body, []byte("state='deferred'")) && bytes.Contains(body, []byte("delivery_count=delivery_count+1")) {
				if pickChunks.Add(1) == 2 {
					// Simulate ambiguous transport error (HTTP 502) after chunk 1 committed.
					w.WriteHeader(http.StatusBadGateway)
					return
				}
			}
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, f.server.URL+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxy.Close()

		e, err := Open(ctx, Options{
			DB:                      "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0",
			DisableBackground:       true,
			PreserveUnexpiredLeases: true,
			Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		if err := e.CreateQueue(ctx, "qunk", QueueConfig{LockDurationMs: 10_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		in := make([]OutMessage, 17)
		for i := range in {
			in[i] = OutMessage{MessageID: fmt.Sprintf("u-%02d", i), Body: []byte("ok")}
		}
		seqs, err := e.Send(ctx, "qunk", in...)
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < 17; {
			ms, err := e.Receive(ctx, "qunk", ReceiveOptions{MaxMessages: 17 - n, Mode: PeekLock})
			if err != nil || len(ms) == 0 {
				t.Fatalf("setup receive: len=%d err=%v", len(ms), err)
			}
			for _, m := range ms {
				if err := e.Defer(ctx, "qunk", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
				n++
			}
		}

		armed.Store(true)
		got, err := e.ReceiveDeferred(ctx, "qunk", seqs...)
		armed.Store(false)
		if !errors.Is(err, ErrOutcomeUnknown) || len(got) != 16 {
			t.Fatalf("later-chunk HTTP 502 ReceiveDeferred: len=%d err=%v, want 16 + ErrOutcomeUnknown", len(got), err)
		}
		// Verify RevertUnreturnedExpiredClaims cleanly restores the unreturned prefix.
		if rev := e.RevertUnreturnedExpiredClaims("qunk", StateDeferred, got); rev != 16 {
			t.Fatalf("reverted=%d want 16", rev)
		}
		st, err := e.Stats(ctx, "qunk")
		if err != nil || st.Deferred != 17 || st.Locked != 0 {
			t.Fatalf("after prefix revert: st=%+v err=%v, want deferred=17 locked=0", st, err)
		}
	})

	t.Run("sizing_and_single_oversized_edge_cases", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)

		// Unit-test fastReceiveClaimCount boundary caps.
		q := queueRow{name: "qs", ordering: OrderStandard}
		if k, _, ok := e.fastReceiveClaimCount(q, 0, remoteActiveProbe{}); ok || k != 0 {
			t.Fatalf("max=0: k=%d ok=%v, want 0/false", k, ok)
		}
		if k, est, ok := e.fastReceiveClaimCount(queueRow{ordering: OrderStrictFIFO}, 16, remoteActiveProbe{}); !ok || k != 1 || est <= 0 {
			t.Fatalf("strict_fifo: k=%d est=%d ok=%v", k, est, ok)
		}
		if k, _, ok := e.fastReceiveClaimCount(q, 16, remoteActiveProbe{
			activeCount: 16, maxRawBytes: remoteHranaSafeRawBytes * 2, sumRawBytes: remoteHranaSafeRawBytes * 32,
			maxRespBytes: maxResponseBytes * 2, sumRespBytes: maxResponseBytes * 32,
		}); !ok || k != 1 {
			t.Fatalf("oversized single candidate: k=%d ok=%v, want 1/true", k, ok)
		}
		if k, est, ok := e.fastReceiveClaimCount(q, 16, remoteActiveProbe{}); !ok || k < 1 || est <= 0 {
			t.Fatalf("unprobed fallback: k=%d est=%d ok=%v", k, est, ok)
		}

		// ReceiveDeferred: single oversized item after a committed small prefix
		// stops cleanly and returns the committed prefix; also cover missing seq in probe.
		if err := e.CreateQueue(ctx, "qedge", QueueConfig{LockDurationMs: 10_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		seqs, err := e.Send(ctx, "qedge",
			OutMessage{MessageID: "s1", Body: []byte("small")},
			OutMessage{MessageID: "b1", Body: bytes.Repeat([]byte("X"), 512<<10)},
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.db.ExecContext(ctx, `UPDATE messages SET state='deferred', delivery_count=1, locked_until=0, lock_token=NULL WHERE queue='qedge'`); err != nil {
			t.Fatal(err)
		}
		// Force RESPONSE_TOO_LARGE even for a single 512 KiB row while allowing small rows.
		f.maxBatchResponseBytes.Store(256 << 10)
		got, err := e.ReceiveDeferred(ctx, "qedge", seqs[0], 999999, seqs[1])
		if err != nil || len(got) != 1 || got[0].SeqNumber != seqs[0] {
			t.Fatalf("prefix + single oversized deferred: got=%d err=%v, want 1 (%d)", len(got), err, seqs[0])
		}
		// Single oversized deferred with no committed prefix returns the error directly.
		got2, err2 := e.ReceiveDeferred(ctx, "qedge", seqs[1])
		if len(got2) != 0 || err2 == nil {
			t.Fatalf("single oversized deferred without prefix: got=%d err=%v, want error", len(got2), err2)
		}
		// Lift cap and drain cleanly.
		f.maxBatchResponseBytes.Store(0)
		if err := e.Complete(ctx, "qedge", got[0].SeqNumber, got[0].LockToken); err != nil {
			t.Fatal(err)
		}
		got3, err := e.ReceiveDeferred(ctx, "qedge", seqs[1])
		if err != nil || len(got3) != 1 {
			t.Fatalf("drain oversized after cap lifted: len=%d err=%v", len(got3), err)
		}
		if err := e.Complete(ctx, "qedge", got3[0].SeqNumber, got3[0].LockToken); err != nil {
			t.Fatal(err)
		}

		// Queue config drift during ReceiveDeferred refreshes cache and succeeds cleanly.
		if err := e.CreateQueue(ctx, "qdrift", QueueConfig{LockDurationMs: 10_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.loadQueue(ctx, "qdrift"); err != nil {
			t.Fatal(err)
		}
		dSeqs := seedDirect(t, f, "qdrift", "deferred", 1, e.now(), [][]byte{[]byte("a"), []byte("b")}, "dr")
		// Mutate lock_duration_ms directly behind the engine's qcache.
		if _, err := f.db.ExecContext(ctx, `UPDATE queues SET lock_duration_ms=25000 WHERE name='qdrift'`); err != nil {
			t.Fatal(err)
		}
		gotDrift, err := e.ReceiveDeferred(ctx, "qdrift", dSeqs...)
		if err != nil || len(gotDrift) != 2 {
			t.Fatalf("queue drift ReceiveDeferred: len=%d err=%v, want 2", len(gotDrift), err)
		}
		for _, m := range gotDrift {
			if err := e.Complete(ctx, "qdrift", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("short_lease_deterministic_clock_slow_retry_budget", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		var clock atomic.Int64
		clock.Store(10_000_000)
		var mode, chunks, busy atomic.Int64
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			isPick := bytes.Contains(body, []byte("state='deferred'")) && bytes.Contains(body, []byte("delivery_count=delivery_count+1"))
			ph := mode.Load()
			if ph > 0 && isPick {
				idx := chunks.Add(1)
				// ph==1 ("once"): reject attempt 2 once (+600ms), then let attempt 3 succeed (+600ms).
				// ph==2 ("recover"): reject attempts 2..6 (+600ms each); attempt 7 would succeed (+600ms).
				if (ph == 1 && idx == 2) || (ph == 2 && idx >= 2 && idx <= 6) {
					busy.Add(1)
					clock.Add(600)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"results":[{"type":"error","error":{"message":"database is locked","code":"SQLITE_BUSY"}},{"type":"ok","response":{"type":"close"}}]}`))
					return
				}
				if idx > 1 {
					clock.Add(600)
				}
			}
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, f.server.URL+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxy.Close()

		e, err := Open(ctx, Options{
			DB:                      "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0",
			DisableBackground:       true,
			PreserveUnexpiredLeases: true,
			Now:                     clock.Load,
			Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		// 1. Short 3s lease proactive cap + AttemptID replay under deterministic clock.
		if err := e.CreateQueue(ctx, "qshort", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		big := bytes.Repeat([]byte("S"), 1<<20)
		bigBodies := make([][]byte, 10)
		for i := range bigBodies {
			bigBodies[i] = big
		}
		seedDirect(t, f, "qshort", "active", 0, clock.Load(), bigBodies, "sh")
		f.maxBatchResponseBytes.Store(13 << 20)
		b1, err := e.Receive(ctx, "qshort", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-short"})
		if err != nil || len(b1) != 7 {
			t.Fatalf("short-lease proactive cap: len=%d err=%v, want 7", len(b1), err)
		}
		clock.Add(500)
		rep1, err := e.Receive(ctx, "qshort", ReceiveOptions{MaxMessages: 16, Mode: PeekLock, AttemptID: "att-short"})
		if err != nil || len(rep1) != 7 || rep1[0].LockToken != b1[0].LockToken {
			t.Fatalf("short-lease replay: len=%d err=%v", len(rep1), err)
		}
		f.maxBatchResponseBytes.Store(0)

		// 2. Single 600ms busy rejection on chunk 1 recovers within half-lease -> returns all 17/17.
		if err := e.CreateQueue(ctx, "qonce", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		smallBodies := make([][]byte, 17)
		for i := range smallBodies {
			smallBodies[i] = []byte("ok")
		}
		seqsOnce := seedDirect(t, f, "qonce", "deferred", 1, clock.Load(), smallBodies, "on")
		chunks.Store(0)
		busy.Store(0)
		mode.Store(1)
		gotOnce, err := e.ReceiveDeferred(ctx, "qonce", seqsOnce...)
		mode.Store(0)
		if err != nil || len(gotOnce) != 17 || busy.Load() != 1 {
			t.Fatalf("once busy recovery: len=%d busy=%d err=%v, want 17/1/nil", len(gotOnce), busy.Load(), err)
		}
		for _, m := range gotOnce {
			if m.LockedUntilMs <= clock.Load() {
				t.Fatalf("once msg seq=%d expired on return", m.SeqNumber)
			}
			if err := e.Complete(ctx, "qonce", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}

		// 3. Repeated 600ms busy rejections on chunk 1 MUST stop before half-lease (1500ms)
		// and hand back the 16 live committed messages from chunk 0 with zero DLQ.
		if err := e.CreateQueue(ctx, "qrec", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		seqsRec := seedDirect(t, f, "qrec", "deferred", 1, clock.Load(), smallBodies, "rc")
		chunks.Store(0)
		busy.Store(0)
		mode.Store(2)
		gotRec, err := e.ReceiveDeferred(ctx, "qrec", seqsRec...)
		mode.Store(0)
		if err != nil || len(gotRec) != 16 {
			t.Fatalf("slow-retry budget: len=%d busy=%d err=%v, want 16 + nil", len(gotRec), busy.Load(), err)
		}
		if busy.Load() > 2 {
			t.Fatalf("slow-retry issued %d busy attempts, expected <= 2 within half-lease budget", busy.Load())
		}
		nowAfter := clock.Load()
		for _, m := range gotRec {
			if m.LockedUntilMs <= nowAfter {
				t.Fatalf("slow-retry returned expired seq=%d until=%d now=%d", m.SeqNumber, m.LockedUntilMs, nowAfter)
			}
			if err := e.Complete(ctx, "qrec", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
		remRec, err := e.ReceiveDeferred(ctx, "qrec", seqsRec[16])
		if err != nil || len(remRec) != 1 {
			t.Fatalf("retry remaining 17th item: len=%d err=%v", len(remRec), err)
		}
		if err := e.Complete(ctx, "qrec", remRec[0].SeqNumber, remRec[0].LockToken); err != nil {
			t.Fatal(err)
		}
		st, err := e.Stats(ctx, "qrec")
		if err != nil || st.Total != 0 || st.DeadLettered != 0 {
			t.Fatalf("slow-retry final stats = %+v err=%v, want 0/0", st, err)
		}
	})

	t.Run("receive_deferred_128_probe_window_boundary", func(t *testing.T) {
		old := maxResponseBytes
		defer func() { maxResponseBytes = old }()
		// Scale down 32 MiB -> 384 KiB so 4 x 45 KiB + 124 x 100 B (~364 KiB)
		// leaves ~29 KiB remaining, causing item #129 (45 KiB, past the 128-seq
		// probe window) to cross the budget so ReceiveDeferred returns 129 + 4 deferred.
		maxResponseBytes = 384 << 10
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "q128", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		bodies := make([][]byte, 133)
		for i := range bodies {
			if i < 4 || i >= 128 {
				bodies[i] = bytes.Repeat([]byte{byte(i + 1)}, 45<<10)
			} else {
				bodies[i] = bytes.Repeat([]byte{byte(i + 1)}, 100)
			}
		}
		seqs := seedDirect(t, f, "q128", "deferred", 1, e.now(), bodies, "w128")
		got, err := e.ReceiveDeferred(ctx, "q128", seqs...)
		if err != nil || len(got) != 129 {
			t.Fatalf("128-probe-window boundary: len=%d err=%v, want 129", len(got), err)
		}
		st, err := e.Stats(ctx, "q128")
		if err != nil || st.Locked != 129 || st.Deferred != 4 {
			t.Fatalf("128-probe-window stats = %+v err=%v, want locked=129 deferred=4", st, err)
		}
	})

	t.Run("receive_and_delete_attempt_blob_cap_and_remote_peek_halving", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "qdel", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		bodies := make([][]byte, 6)
		for i := range bodies {
			bodies[i] = bytes.Repeat([]byte{byte(i + 1)}, 1<<20)
		}
		seqs := seedDirect(t, f, "qdel", "active", 0, e.now(), bodies, "del")

		// 1. Remote Peek with tight 4 MiB provider response cap adaptively halves and paginates all 6.
		f.maxBatchResponseBytes.Store(4 << 20)
		peeked, err := e.Peek(ctx, "qdel", PeekOptions{Max: 6})
		if err != nil || len(peeked) != 6 {
			t.Fatalf("remote Peek(Max=6, 4MiB cap): len=%d err=%v, want 6", len(peeked), err)
		}
		if f.responseTooLargeHits.Load() == 0 {
			t.Fatal("expected remote Peek to exercise RESPONSE_TOO_LARGE adaptive halving")
		}
		for i, p := range peeked {
			if p.SeqNumber != seqs[i] || len(p.Body) != 1<<20 {
				t.Fatalf("peek[%d] mismatch seq=%d bodyLen=%d", i, p.SeqNumber, len(p.Body))
			}
		}
		// Peek missing queue returns ErrQueueNotFound; empty queue returns 0/nil.
		if _, err := e.Peek(ctx, "no-such-q", PeekOptions{Max: 4}); !errors.Is(err, ErrQueueNotFound) {
			t.Fatalf("missing queue Peek err=%v, want ErrQueueNotFound", err)
		}
		if err := e.CreateQueue(ctx, "qempty", QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		if emptyP, err := e.Peek(ctx, "qempty", PeekOptions{Max: 4}); err != nil || len(emptyP) != 0 {
			t.Fatalf("empty queue Peek len=%d err=%v, want 0/nil", len(emptyP), err)
		}
		f.maxBatchResponseBytes.Store(0)

		// 2. Remote ReceiveAndDelete + AttemptID caps persisted receipt <= 4.5 MB (3 x 1 MiB)
		// and replays identically on retry without hitting sqld's 5 MB string/blob limit.
		got1, err := e.Receive(ctx, "qdel", ReceiveOptions{MaxMessages: 6, Mode: ReceiveAndDelete, AttemptID: "att-del-1"})
		if err != nil || len(got1) != 3 {
			t.Fatalf("ReceiveAndDelete+Attempt(6x1MiB): len=%d err=%v, want 3", len(got1), err)
		}
		st1, err := e.Stats(ctx, "qdel")
		if err != nil || st1.Active != 3 || st1.Total != 3 {
			t.Fatalf("after ReceiveAndDelete+Attempt: st=%+v err=%v, want active=3", st1, err)
		}
		rep1, err := e.Receive(ctx, "qdel", ReceiveOptions{MaxMessages: 6, Mode: ReceiveAndDelete, AttemptID: "att-del-1"})
		if err != nil || len(rep1) != 3 {
			t.Fatalf("ReceiveAndDelete replay: len=%d err=%v, want 3", len(rep1), err)
		}
		for i := range got1 {
			if rep1[i].SeqNumber != got1[i].SeqNumber || !bytes.Equal(rep1[i].Body, got1[i].Body) {
				t.Fatalf("ReceiveAndDelete replay[%d] mismatch", i)
			}
		}
		// Remaining 3 drain cleanly with fresh attempt ID.
		got2, err := e.Receive(ctx, "qdel", ReceiveOptions{MaxMessages: 6, Mode: ReceiveAndDelete, AttemptID: "att-del-2"})
		if err != nil || len(got2) != 3 {
			t.Fatalf("ReceiveAndDelete drain: len=%d err=%v, want 3", len(got2), err)
		}
		st2, err := e.Stats(ctx, "qdel")
		if err != nil || st2.Total != 0 {
			t.Fatalf("after drain: st=%+v err=%v, want 0", st2, err)
		}
	})

	t.Run("read_probe_slow_retry_budget_across_128_window", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		var clock atomic.Int64
		clock.Store(20_000_000)
		var mode, probes, busy atomic.Int64
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			isProbe := bytes.Contains(body, []byte("LENGTH(body)")) && bytes.Contains(body, []byte("AND id IN ("))
			ph := mode.Load()
			if ph > 0 && isProbe {
				idx := probes.Add(1)
				if (ph == 1 && idx == 2) || (ph == 2 && idx >= 2 && idx <= 7) {
					busy.Add(1)
					clock.Add(600)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"results":[{"type":"error","error":{"message":"database is locked","code":"SQLITE_BUSY"}},{"type":"ok","response":{"type":"close"}}]}`))
					return
				}
			}
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, f.server.URL+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxy.Close()

		e, err := Open(ctx, Options{
			DB:                      "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0",
			DisableBackground:       true,
			PreserveUnexpiredLeases: true,
			Now:                     clock.Load,
			Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		bodies := make([][]byte, 129)
		for i := range bodies {
			bodies[i] = []byte("ok")
		}

		// Single 600ms read-probe BUSY on window 2 recovers all 129/129 within half-lease.
		if err := e.CreateQueue(ctx, "qronce", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		seqsOnce := seedDirect(t, f, "qronce", "deferred", 1, clock.Load(), bodies, "ro")
		probes.Store(0)
		busy.Store(0)
		mode.Store(1)
		gotOnce, err := e.ReceiveDeferred(ctx, "qronce", seqsOnce...)
		mode.Store(0)
		if err != nil || len(gotOnce) != 129 || busy.Load() != 1 {
			t.Fatalf("read-probe once recovery: len=%d busy=%d err=%v, want 129/1/nil", len(gotOnce), busy.Load(), err)
		}

		// Repeated 600ms read-probe BUSY on window 2 MUST stop before half-lease (1500ms)
		// and return the 128 live committed messages cleanly with 1 deferred and 0 DLQ.
		if err := e.CreateQueue(ctx, "qrmany", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		seqsMany := seedDirect(t, f, "qrmany", "deferred", 1, clock.Load(), bodies, "rm")
		probes.Store(0)
		busy.Store(0)
		mode.Store(2)
		gotMany, err := e.ReceiveDeferred(ctx, "qrmany", seqsMany...)
		mode.Store(0)
		if err != nil || len(gotMany) != 128 {
			t.Fatalf("read-probe budget: len=%d busy=%d err=%v, want 128 + nil", len(gotMany), busy.Load(), err)
		}
		if busy.Load() > 2 {
			t.Fatalf("read-probe issued %d busy retries, expected <= 2 within half-lease", busy.Load())
		}
		nowAfter := clock.Load()
		for _, m := range gotMany {
			if m.LockedUntilMs <= nowAfter {
				t.Fatalf("read-probe returned expired seq=%d until=%d now=%d", m.SeqNumber, m.LockedUntilMs, nowAfter)
			}
			if err := e.Complete(ctx, "qrmany", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
		rem, err := e.ReceiveDeferred(ctx, "qrmany", seqsMany[128])
		if err != nil || len(rem) != 1 {
			t.Fatalf("retry 129th deferred: len=%d err=%v", len(rem), err)
		}
		if err := e.Complete(ctx, "qrmany", rem[0].SeqNumber, rem[0].LockToken); err != nil {
			t.Fatal(err)
		}
		st, err := e.Stats(ctx, "qrmany")
		if err != nil || st.Total != 0 || st.DeadLettered != 0 {
			t.Fatalf("read-probe final stats = %+v err=%v, want 0/0", st, err)
		}
	})

	t.Run("writer_permit_queue_and_caller_cancel_budget", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)

		// 1. Writer permit held past half-lease (1500ms) while chunk 1 waits:
		// ReceiveDeferred stops at half-lease and returns chunk 0's 16 live messages.
		if err := e.CreateQueue(ctx, "qperm", QueueConfig{LockDurationMs: 2000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		bodies := make([][]byte, 17)
		for i := range bodies {
			bodies[i] = []byte("p")
		}
		seqs := seedDirect(t, f, "qperm", "deferred", 1, e.now(), bodies, "pm")

		// Queue a rival writer permit holder while chunk 0 is still in-flight so
		// FIFO handoff immediately grants it the permit as soon as chunk 0 releases,
		// forcing chunk 1 to wait in d.writer.acquire(wctx).
		var chunkCalls atomic.Int64
		chunk0InFlight := make(chan struct{})
		releaseChunk0 := make(chan struct{})
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			isPick := bytes.Contains(body, []byte("state='deferred'")) && bytes.Contains(body, []byte("delivery_count=delivery_count+1"))
			if isPick && chunkCalls.Add(1) == 1 {
				close(chunk0InFlight)
				<-releaseChunk0
			}
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, f.server.URL+r.URL.RequestURI(), bytes.NewReader(body))
			req.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			for k, vs := range resp.Header {
				for _, v := range vs {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer proxy.Close()

		e2, err := Open(ctx, Options{
			DB:                      "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0",
			DisableBackground:       true,
			PreserveUnexpiredLeases: true,
			Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e2.Close()

		holderDone := make(chan struct{})
		go func() {
			defer close(holderDone)
			<-chunk0InFlight
			// Start acquiring while chunk 0 holds the permit, then let chunk 0 finish.
			acqDone := make(chan func(), 1)
			go func() {
				rel, aerr := e2.db.writer.acquire(ctx)
				if aerr == nil {
					acqDone <- rel
				} else {
					acqDone <- nil
				}
			}()
			time.Sleep(30 * time.Millisecond)
			close(releaseChunk0)
			rel := <-acqDone
			time.Sleep(1500 * time.Millisecond)
			if rel != nil {
				rel()
			}
		}()

		start := time.Now()
		got, err := e2.ReceiveDeferred(ctx, "qperm", seqs...)
		elapsed := time.Since(start)
		<-holderDone
		if err != nil || len(got) != 16 {
			t.Fatalf("writer-permit queue budget: len=%d err=%v elapsed=%v, want 16 + nil", len(got), err, elapsed)
		}
		now := e2.now()
		for _, m := range got {
			if m.LockedUntilMs <= now {
				t.Fatalf("writer-permit queue returned expired seq=%d", m.SeqNumber)
			}
			if err := e2.Complete(ctx, "qperm", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
		st, err := e2.Stats(ctx, "qperm")
		if err != nil || st.Deferred != 1 || st.DeadLettered != 0 {
			t.Fatalf("writer-permit queue stats=%+v err=%v, want deferred=1 dlq=0", st, err)
		}

		// 2. Caller cancellation while waiting on chunk 1 permit MUST return
		// context.Canceled (never masked as ErrUnavailable).
		if err := e2.CreateQueue(ctx, "qcancel", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		seqsCancel := seedDirect(t, f, "qcancel", "deferred", 1, e2.now(), bodies, "cn")
		chunkCalls.Store(0)
		chunk0InFlight = make(chan struct{})
		releaseChunk0 = make(chan struct{})
		callCtx, callCancel := context.WithCancel(ctx)
		cancelHolderDone := make(chan struct{})
		go func() {
			defer close(cancelHolderDone)
			<-chunk0InFlight
			acqDone := make(chan func(), 1)
			go func() {
				rel, aerr := e2.db.writer.acquire(ctx)
				if aerr == nil {
					acqDone <- rel
				} else {
					acqDone <- nil
				}
			}()
			time.Sleep(30 * time.Millisecond)
			close(releaseChunk0)
			rel := <-acqDone
			time.Sleep(80 * time.Millisecond)
			callCancel()
			time.Sleep(80 * time.Millisecond)
			if rel != nil {
				rel()
			}
		}()
		gotCancel, cerr := e2.ReceiveDeferred(callCtx, "qcancel", seqsCancel...)
		<-cancelHolderDone
		if !errors.Is(cerr, context.Canceled) {
			t.Fatalf("caller cancel during chunk 1 wait: len=%d err=%v, want context.Canceled", len(gotCancel), cerr)
		}
		if len(gotCancel) != 16 {
			t.Fatalf("caller cancel committed prefix len=%d, want 16", len(gotCancel))
		}
		for _, m := range gotCancel {
			if err := e2.Complete(ctx, "qcancel", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
		}
	})

	t.Run("receive_and_delete_attempt_escaped_metadata_savepoint_cap", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "qmeta", QueueConfig{LockDurationMs: 3000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		escapedSubj := strings.Repeat("<", 144<<10)
		for i := 0; i < 3; i++ {
			subj := ""
			if i == 2 {
				subj = escapedSubj
			}
			if _, err := e.Send(ctx, "qmeta", OutMessage{
				MessageID: fmt.Sprintf("meta-%02d", i),
				Body:      bytes.Repeat([]byte{byte(i + 1)}, 1<<20),
				Subject:   subj,
			}); err != nil {
				t.Fatal(err)
			}
		}
		// Exact JSON encoding of 2 x 1 MiB + (1 MiB + 144 KiB '<' -> 864 KiB escaped) exceeds 4.5 MB,
		// so savepoint rollback MUST stop at 2 messages and leave msg #3 untouched active (dc=0).
		got, err := e.Receive(ctx, "qmeta", ReceiveOptions{MaxMessages: 3, Mode: ReceiveAndDelete, AttemptID: "att-meta-1"})
		if err != nil || len(got) != 2 {
			t.Fatalf("ReceiveAndDelete+Attempt(escaped-last): len=%d err=%v, want 2/nil", len(got), err)
		}
		var blob string
		if err := f.db.QueryRowContext(ctx, `SELECT response FROM receive_attempts WHERE queue='qmeta' AND attempt_id='att-meta-1'`).Scan(&blob); err != nil {
			t.Fatal(err)
		}
		if int64(len(blob)) > remoteDeleteAttemptMaxBlobBytes {
			t.Fatalf("stored attempt blob=%d > cap %d", len(blob), remoteDeleteAttemptMaxBlobBytes)
		}
		st, err := e.Stats(ctx, "qmeta")
		if err != nil || st.Active != 1 || st.Total != 1 {
			t.Fatalf("after escaped-last cap: st=%+v err=%v, want active=1", st, err)
		}
		// Replay returns exact same 2 messages.
		rep, err := e.Receive(ctx, "qmeta", ReceiveOptions{MaxMessages: 3, Mode: ReceiveAndDelete, AttemptID: "att-meta-1"})
		if err != nil || len(rep) != 2 || rep[0].SeqNumber != got[0].SeqNumber || rep[1].SeqNumber != got[1].SeqNumber {
			t.Fatalf("replay mismatch: len=%d err=%v", len(rep), err)
		}
		// Remaining 3rd message drains with DeliveryCount==1 and intact escaped Subject.
		rem, err := e.Receive(ctx, "qmeta", ReceiveOptions{MaxMessages: 3, Mode: ReceiveAndDelete, AttemptID: "att-meta-2"})
		if err != nil || len(rem) != 1 || rem[0].DeliveryCount != 1 || rem[0].Subject != escapedSubj {
			t.Fatalf("drain 3rd message: len=%d err=%v", len(rem), err)
		}
		st2, err := e.Stats(ctx, "qmeta")
		if err != nil || st2.Total != 0 {
			t.Fatalf("final stats=%+v err=%v, want 0", st2, err)
		}
	})
}
