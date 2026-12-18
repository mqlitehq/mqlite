package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRound7RemoteReceivePaths(t *testing.T) {
	t.Run("receive_deferred_fallback_respects_earliest_lease_budget", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		f := newSQLiteHranaFixture(t)
		backendURL, err := url.Parse(f.server.URL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(backendURL)

		var (
			armed       atomic.Bool
			claimCalls  atomic.Int64
			injectedErr atomic.Int64
		)
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			isPick := bytes.Contains(raw, []byte("state='deferred'")) && bytes.Contains(raw, []byte("delivery_count=delivery_count+1"))
			if isPick && armed.Load() {
				n := claimCalls.Add(1)
				if n == 1 {
					injectedErr.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprint(w, `{"results":[{"type":"error","error":{"message":"database schema has changed","code":"SQLITE_SCHEMA"}},{"type":"ok","response":{"type":"close"}}]}`)
					return
				}
				rr := httptest.NewRecorder()
				proxy.ServeHTTP(rr, r)
				time.Sleep(300 * time.Millisecond)
				for k, v := range rr.Header() {
					w.Header()[k] = v
				}
				w.WriteHeader(rr.Code)
				_, _ = w.Write(rr.Body.Bytes())
				return
			}
			proxy.ServeHTTP(w, r)
		}))
		defer proxySrv.Close()

		e, err := Open(ctx, Options{
			DB:                "libsql://" + strings.TrimPrefix(proxySrv.URL, "http://") + "?tls=0",
			DisableBackground: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		const total = 17
		if err := e.CreateQueue(ctx, "qfb", QueueConfig{LockDurationMs: 3_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		in := make([]OutMessage, total)
		for i := 0; i < total; i++ {
			id := fmt.Sprintf("fb-%02d", i)
			in[i] = OutMessage{MessageID: id, Body: []byte(id)}
		}
		seqs, err := e.Send(ctx, "qfb", in...)
		if err != nil {
			t.Fatal(err)
		}
		wantBySeq := make(map[int64]string, total)
		for i, seq := range seqs {
			wantBySeq[seq] = in[i].MessageID
		}
		for deferred := 0; deferred < total; {
			batch, err := e.Receive(ctx, "qfb", ReceiveOptions{MaxMessages: total - deferred})
			if err != nil || len(batch) == 0 {
				t.Fatalf("setup receive: len=%d err=%v", len(batch), err)
			}
			for _, m := range batch {
				if err := e.Defer(ctx, "qfb", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
				deferred++
			}
		}

		armed.Store(true)
		got, err := e.ReceiveDeferred(ctx, "qfb", seqs...)
		armed.Store(false)
		if err != nil {
			t.Fatalf("fallback ReceiveDeferred failed: %v", err)
		}
		if injectedErr.Load() != 1 {
			t.Fatalf("expected 1 injected SQLITE_SCHEMA on chunk 0, got %d", injectedErr.Load())
		}
		if len(got) == 0 || len(got) >= total {
			t.Fatalf("expected bounded live prefix (1..%d), got %d", total-1, len(got))
		}

		settled := make(map[int64]bool, total)
		nowMs := e.now()
		for _, m := range got {
			if m.LockedUntilMs <= nowMs {
				t.Fatalf("returned expired lock seq=%d until=%d now=%d", m.SeqNumber, m.LockedUntilMs, nowMs)
			}
			if m.DeliveryCount != 2 || m.MessageID != wantBySeq[m.SeqNumber] || string(m.Body) != m.MessageID {
				t.Fatalf("identity/dc mismatch: %+v", m)
			}
			if err := e.Complete(ctx, "qfb", m.SeqNumber, m.LockToken); err != nil {
				t.Fatalf("complete prefix seq=%d: %v", m.SeqNumber, err)
			}
			settled[m.SeqNumber] = true
		}

		var remaining []int64
		for _, seq := range seqs {
			if !settled[seq] {
				remaining = append(remaining, seq)
			}
		}
		rest, err := e.ReceiveDeferred(ctx, "qfb", remaining...)
		if err != nil || len(rest) != len(remaining) {
			t.Fatalf("retry remaining deferred: got=%d want=%d err=%v", len(rest), len(remaining), err)
		}
		for _, m := range rest {
			if m.DeliveryCount != 2 || m.MessageID != wantBySeq[m.SeqNumber] || string(m.Body) != m.MessageID {
				t.Fatalf("remaining identity/dc mismatch: %+v", m)
			}
			if err := e.Complete(ctx, "qfb", m.SeqNumber, m.LockToken); err != nil {
				t.Fatalf("complete remaining seq=%d: %v", m.SeqNumber, err)
			}
			settled[m.SeqNumber] = true
		}
		st, err := e.Stats(ctx, "qfb")
		if err != nil || st.Total != 0 || st.DeadLettered != 0 || len(settled) != total {
			t.Fatalf("final stats=%+v settled=%d err=%v, want total=0 dlq=0 settled=%d", st, len(settled), err, total)
		}
	})

	t.Run("receive_deferred_fallback_permit_wait_honors_budget_and_cancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "qpermit", QueueConfig{LockDurationMs: 3_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		seqs, err := e.Send(ctx, "qpermit", OutMessage{Body: []byte("a")}, OutMessage{Body: []byte("b")})
		if err != nil {
			t.Fatal(err)
		}
		for range seqs {
			m, err := e.Receive(ctx, "qpermit", ReceiveOptions{MaxMessages: 1})
			if err != nil || len(m) != 1 {
				t.Fatalf("setup receive: %v", err)
			}
			if err := e.Defer(ctx, "qpermit", m[0].SeqNumber, m[0].LockToken); err != nil {
				t.Fatal(err)
			}
		}

		// Hold the single remote writer permit before entering remoteTransactionAttempt
		// under a short remoteRetryBudget: budget exhaustion returns ErrUnavailable,
		// while caller cancellation returns context.Canceled.
		release, err := e.db.writer.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer release()

		bctx := withRemoteRetryBudget(ctx, e.now, e.now()+120)
		start := time.Now()
		err = e.inTx(bctx, func(ctx context.Context, tx *txn) error {
			t.Fatal("transaction callback should not run while writer permit is held")
			return nil
		})
		if elapsed := time.Since(start); !errors.Is(err, ErrUnavailable) || elapsed > time.Second {
			t.Fatalf("budget permit wait: err=%v elapsed=%v, want ErrUnavailable quickly", err, elapsed)
		}

		parent, stop := context.WithCancel(ctx)
		time.AfterFunc(30*time.Millisecond, stop)
		cctx := withRemoteRetryBudget(parent, e.now, e.now()+500)
		err = e.inTx(cctx, func(ctx context.Context, tx *txn) error {
			t.Fatal("transaction callback should not run after caller cancel")
			return nil
		})
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("canceled permit wait: err=%v, want context.Canceled", err)
		}
	})

	t.Run("retry_remote_returning_canceled_busy_preserves_cancel_and_outcomes", func(t *testing.T) {
		d := &db{remote: true}

		// Safe retryable BUSY + canceled parent must return context.Canceled, not ErrUnavailable.
		parent, cancel := context.WithCancel(context.Background())
		var now int64
		bctx := withRemoteRetryBudget(parent, func() int64 { return now }, 1500)
		err := d.retryRemoteReturning(bctx, func() (bool, bool, error) {
			now = 800
			cancel()
			return true, false, sqliteBusyEvidence{}
		})
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("canceled busy: got %v, want context.Canceled", err)
		}

		// Confirmed success still wins over concurrent cancellation.
		parentOK, cancelOK := context.WithCancel(context.Background())
		err = d.retryRemoteReturning(withRemoteRetryBudget(parentOK, func() int64 { return 100 }, 1500), func() (bool, bool, error) {
			cancelOK()
			return true, true, nil
		})
		if err != nil {
			t.Fatalf("confirmed success after cancel: got %v, want nil", err)
		}

		// Real outcome-unknown transport failure still returns ErrOutcomeUnknown.
		parentUnk, cancelUnk := context.WithCancel(context.Background())
		err = d.retryRemoteReturning(withRemoteRetryBudget(parentUnk, func() int64 { return 100 }, 1500), func() (bool, bool, error) {
			cancelUnk()
			return true, false, io.ErrUnexpectedEOF
		})
		if !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("unknown write after cancel: got %v, want ErrOutcomeUnknown", err)
		}
	})

	t.Run("receive_and_delete_commit_503_too_big_text_never_retries", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		f := newSQLiteHranaFixture(t)
		backendURL, err := url.Parse(f.server.URL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(backendURL)

		var (
			armed   atomic.Bool
			commits atomic.Int64
			errText atomic.Value
		)
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			if bytes.Contains(raw, []byte("COMMIT")) {
				commits.Add(1)
				if armed.CompareAndSwap(true, false) {
					rr := httptest.NewRecorder()
					proxy.ServeHTTP(rr, r)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = fmt.Fprintf(w, `{"error":%q}`, errText.Load().(string))
					return
				}
			}
			proxy.ServeHTTP(w, r)
		}))
		defer proxySrv.Close()

		e, err := Open(ctx, Options{
			DB:                "libsql://" + strings.TrimPrefix(proxySrv.URL, "http://") + "?tls=0",
			DisableBackground: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		for i, text := range []string{"upstream unavailable", "string or blob too big"} {
			q := fmt.Sprintf("ack-%d", i)
			if err := e.CreateQueue(ctx, q, QueueConfig{}); err != nil {
				t.Fatal(err)
			}
			ids, err := e.Send(ctx, q, OutMessage{Body: []byte("a")}, OutMessage{Body: []byte("b")})
			if err != nil {
				t.Fatal(err)
			}
			errText.Store(text)
			commits.Store(0)
			armed.Store(true)
			opts := ReceiveOptions{MaxMessages: 2, Mode: ReceiveAndDelete, AttemptID: "same"}
			got, err := e.Receive(ctx, q, opts)
			if !errors.Is(err, ErrOutcomeUnknown) || len(got) != 0 || commits.Load() != 1 {
				t.Fatalf("text=%q: got=%d commits=%d err=%v, want 0/1/ErrOutcomeUnknown", text, len(got), commits.Load(), err)
			}
			replay, err := e.Receive(ctx, q, opts)
			if err != nil || len(replay) != 2 || replay[0].SeqNumber != ids[0] || replay[1].SeqNumber != ids[1] {
				t.Fatalf("text=%q explicit replay: len=%d err=%v", text, len(replay), err)
			}
			st, err := e.Stats(ctx, q)
			if err != nil || st.Total != 0 {
				t.Fatalf("text=%q stats=%+v err=%v, want total=0", text, st, err)
			}
		}
	})

	t.Run("receive_and_delete_precommit_shrink_reaches_one_on_local_and_remote", func(t *testing.T) {
		for _, remote := range []bool{false, true} {
			for _, size := range []int{32, 64} {
				name := fmt.Sprintf("remote=%t/max=%d", remote, size)
				t.Run(name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
					defer cancel()
					var e *Engine
					if remote {
						f := newSQLiteHranaFixture(t)
						e = f.openEngine(t, true)
						if _, err := f.db.Exec(`CREATE TRIGGER tighter BEFORE INSERT ON receive_attempts WHEN length(NEW.response)>2200 BEGIN SELECT RAISE(ABORT,'string or blob too big'); END;`); err != nil {
							t.Fatal(err)
						}
					} else {
						var err error
						e, err = Open(ctx, Options{DB: ":memory:", DisableBackground: true})
						if err != nil {
							t.Fatal(err)
						}
						defer e.Close()
						if _, err := e.db.exec(ctx, `CREATE TRIGGER tighter BEFORE INSERT ON receive_attempts WHEN length(NEW.response)>2200 BEGIN SELECT RAISE(ABORT,'string or blob too big'); END;`); err != nil {
							t.Fatal(err)
						}
					}
					if err := e.CreateQueue(ctx, "probe", QueueConfig{MaxDeliveryCount: 2}); err != nil {
						t.Fatal(err)
					}
					msgs := make([]OutMessage, size)
					for i := 0; i < size; i++ {
						msgs[i] = OutMessage{Body: bytes.Repeat([]byte("v"), 1024), MessageID: fmt.Sprint(i)}
					}
					if _, err := e.Send(ctx, "probe", msgs...); err != nil {
						t.Fatal(err)
					}
					opts := ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: "probe", MaxMessages: size}
					got, err := e.Receive(ctx, "probe", opts)
					if err != nil || len(got) != 1 || got[0].MessageID != "0" {
						t.Fatalf("shrink: len=%d err=%v, want 1/nil", len(got), err)
					}
					var active, sumDC, recs int
					if err := e.db.sql.QueryRowContext(ctx,
						`SELECT count(*), COALESCE(sum(delivery_count),0), (SELECT count(*) FROM receive_attempts WHERE queue='probe') FROM messages WHERE queue='probe' AND state='active'`).
						Scan(&active, &sumDC, &recs); err != nil {
						t.Fatal(err)
					}
					if active != size-1 || sumDC != 0 || recs != 1 {
						t.Fatalf("after shrink: active=%d sumDC=%d recs=%d, want %d/0/1", active, sumDC, recs, size-1)
					}
					// Replay with same AttemptID must not consume another message.
					opts.MaxMessages = 1
					rep, err := e.Receive(ctx, "probe", opts)
					if err != nil || len(rep) != 1 || rep[0].MessageID != "0" {
						t.Fatalf("replay: len=%d err=%v", len(rep), err)
					}
					if err := e.db.sql.QueryRowContext(ctx,
						`SELECT count(*), COALESCE(sum(delivery_count),0), (SELECT count(*) FROM receive_attempts WHERE queue='probe') FROM messages WHERE queue='probe' AND state='active'`).
						Scan(&active, &sumDC, &recs); err != nil {
						t.Fatal(err)
					}
					if active != size-1 || sumDC != 0 || recs != 1 {
						t.Fatalf("after replay: active=%d sumDC=%d recs=%d, want %d/0/1", active, sumDC, recs, size-1)
					}
				})
			}
		}
	})

	t.Run("receive_and_delete_bounded_remote_tx_unblocks_side_complete_and_drains_48", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		f := newSQLiteHranaFixture(t)
		backendURL, err := url.Parse(f.server.URL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(backendURL)

		var (
			active atomic.Bool
			claims atomic.Int64
			spHits atomic.Int64
		)
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if active.Load() {
				raw, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(raw))
				if bytes.Contains(raw, []byte("SAVEPOINT")) {
					spHits.Add(1)
				}
				if bytes.Contains(raw, []byte("delivery_count=delivery_count+1")) {
					claims.Add(1)
				}
				time.Sleep(25 * time.Millisecond)
			}
			proxy.ServeHTTP(w, r)
		}))
		defer proxySrv.Close()

		e, err := Open(ctx, Options{
			DB:                "libsql://" + strings.TrimPrefix(proxySrv.URL, "http://") + "?tls=0",
			DisableBackground: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()

		const total = 48
		if err := e.CreateQueue(ctx, "small", QueueConfig{MaxDeliveryCount: 2, LockDurationMs: 30_000}); err != nil {
			t.Fatal(err)
		}
		in := make([]OutMessage, total)
		for i := 0; i < total; i++ {
			in[i] = OutMessage{Body: []byte("x"), MessageID: fmt.Sprintf("msg-%03d", i)}
		}
		ids, err := e.Send(ctx, "small", in...)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.CreateQueue(ctx, "writer", QueueConfig{LockDurationMs: 4_000, MaxDeliveryCount: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Send(ctx, "writer", OutMessage{Body: []byte("y"), MessageID: "other"}); err != nil {
			t.Fatal(err)
		}
		sideMsgs, err := e.Receive(ctx, "writer", ReceiveOptions{MaxMessages: 1})
		if err != nil || len(sideMsgs) != 1 {
			t.Fatalf("side receive: %v", err)
		}

		sideErrCh := make(chan error, 1)
		active.Store(true)
		go func() {
			for claims.Load() < 2 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			sideErrCh <- e.Complete(ctx, "writer", sideMsgs[0].SeqNumber, sideMsgs[0].LockToken)
		}()

		opt := ReceiveOptions{MaxMessages: total, Mode: ReceiveAndDelete, AttemptID: "rtt"}
		first, err := e.Receive(ctx, "small", opt)
		sideErr := <-sideErrCh
		active.Store(false)
		if sideErr != nil {
			t.Fatalf("concurrent side Complete failed: %v", sideErr)
		}
		if spHits.Load() != 0 {
			t.Fatalf("expected 0 SAVEPOINT calls, got %d", spHits.Load())
		}
		if err != nil || len(first) == 0 || len(first) > remoteDeleteTxMaxMessages {
			t.Fatalf("bounded prefix: len=%d err=%v", len(first), err)
		}
		sideSt, err := e.Stats(ctx, "writer")
		if err != nil || sideSt.Total != 0 || sideSt.DeadLettered != 0 {
			t.Fatalf("side queue stats=%+v err=%v, want 0/0", sideSt, err)
		}

		// Replay with same AttemptID returns exact same prefix.
		replay, err := e.Receive(ctx, "small", opt)
		if err != nil || len(replay) != len(first) {
			t.Fatalf("replay prefix: len=%d want=%d err=%v", len(replay), len(first), err)
		}
		for i := range first {
			if replay[i].SeqNumber != first[i].SeqNumber || replay[i].MessageID != first[i].MessageID {
				t.Fatalf("replay[%d] mismatch: got=%+v want=%+v", i, replay[i], first[i])
			}
		}

		// Drain remaining with new AttemptIDs and verify all 48 identities exactly once.
		gotSeqs := make([]int64, 0, total)
		gotIDs := make([]string, 0, total)
		for _, m := range first {
			gotSeqs = append(gotSeqs, m.SeqNumber)
			gotIDs = append(gotIDs, m.MessageID)
		}
		for round := 1; len(gotSeqs) < total; round++ {
			more, err := e.Receive(ctx, "small", ReceiveOptions{
				MaxMessages: total,
				Mode:        ReceiveAndDelete,
				AttemptID:   fmt.Sprintf("rtt-drain-%d", round),
			})
			if err != nil || len(more) == 0 {
				t.Fatalf("drain round %d: len=%d err=%v", round, len(more), err)
			}
			for _, m := range more {
				gotSeqs = append(gotSeqs, m.SeqNumber)
				gotIDs = append(gotIDs, m.MessageID)
			}
		}
		if len(gotSeqs) != total {
			t.Fatalf("drained %d, want %d", len(gotSeqs), total)
		}
		for i := 0; i < total; i++ {
			if gotSeqs[i] != ids[i] || gotIDs[i] != in[i].MessageID {
				t.Fatalf("identity[%d] mismatch: got (%d,%s) want (%d,%s)", i, gotSeqs[i], gotIDs[i], ids[i], in[i].MessageID)
			}
		}
		st, err := e.Stats(ctx, "small")
		if err != nil || st.Total != 0 || st.DeadLettered != 0 {
			t.Fatalf("final small stats=%+v err=%v, want 0/0", st, err)
		}
	})

	t.Run("receive_and_delete_single_oversized_chunked_receipt_utf8_cleanup_and_legacy", func(t *testing.T) {
		for _, mode := range []struct {
			name         string
			truncateText bool
		}{
			{name: "ordinary_text", truncateText: false},
			{name: "nul_truncated_text", truncateText: true},
		} {
			t.Run(mode.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()

				var clock atomic.Int64
				clock.Store(1_700_000_000_000)

				f := newSQLiteHranaFixture(t)
				f.truncateText.Store(mode.truncateText)
				e, err := Open(ctx, Options{
					DB:                f.dsn,
					DisableBackground: true,
					Now:               func() int64 { return clock.Load() },
				})
				if err != nil {
					t.Fatal(err)
				}
				defer e.Close()

				cases := []struct {
					name    string
					maxReq  int
					subject string
				}{
					{name: "escaped_520k_max1", maxReq: 1, subject: strings.Repeat("<", 520<<10)},
					{name: "escaped_600k_max1", maxReq: 1, subject: strings.Repeat("<", 600<<10)},
					{name: "escaped_600k_max2", maxReq: 2, subject: strings.Repeat("<", 600<<10)},
					// 1.3M 3-byte UTF-8 runes (~3.9 MB) + 1 MiB base64 body (~1.4 MB) -> > 5.3 MB; exercises UTF-8 chunk split.
					{name: "utf8_multibyte_max1", maxReq: 1, subject: strings.Repeat("\u20ac", 1_300_000)},
				}

				for _, tc := range cases {
					q := "qchunk-" + tc.name
					if err := e.CreateQueue(ctx, q, QueueConfig{LockDurationMs: 3_000, MaxDeliveryCount: 2}); err != nil {
						t.Fatal(err)
					}
					body0 := bytes.Repeat([]byte{0x42}, 1<<20)
					seqs, err := e.Send(ctx, q,
						OutMessage{MessageID: "big-0", Body: body0, Subject: tc.subject},
						OutMessage{MessageID: "tail-1", Body: []byte("tail")},
					)
					if err != nil {
						t.Fatal(err)
					}
					opts := ReceiveOptions{MaxMessages: tc.maxReq, Mode: ReceiveAndDelete, AttemptID: "att-big"}
					got, err := e.Receive(ctx, q, opts)
					if err != nil || len(got) != 1 || got[0].SeqNumber != seqs[0] || got[0].Subject != tc.subject || !bytes.Equal(got[0].Body, body0) {
						t.Fatalf("%s first receive: len=%d err=%v", tc.name, len(got), err)
					}
					// Every persisted receive_attempts.response cell must stay <= remoteDeleteAttemptMaxBlobBytes
					// and valid UTF-8, while the tail message stays untouched active with delivery_count=0.
					rows, err := f.db.QueryContext(ctx, `SELECT response FROM receive_attempts WHERE queue=?`, q)
					if err != nil {
						t.Fatal(err)
					}
					var rowCount int
					for rows.Next() {
						var resp string
						if err := rows.Scan(&resp); err != nil {
							rows.Close()
							t.Fatal(err)
						}
						rowCount++
						if int64(len(resp)) > remoteDeleteAttemptMaxBlobBytes {
							rows.Close()
							t.Fatalf("%s stored row bytes=%d > %d", tc.name, len(resp), remoteDeleteAttemptMaxBlobBytes)
						}
						if !utf8.ValidString(resp) {
							rows.Close()
							t.Fatalf("%s stored chunk is not valid UTF-8", tc.name)
						}
					}
					rows.Close()
					if rowCount < 3 {
						t.Fatalf("%s expected chunked manifest + >=2 chunk rows, got %d", tc.name, rowCount)
					}

					var tailActive, tailDC int
					if err := f.db.QueryRowContext(ctx, `SELECT count(*), COALESCE(sum(delivery_count),0) FROM messages WHERE queue=? AND state='active'`, q).Scan(&tailActive, &tailDC); err != nil {
						t.Fatal(err)
					}
					if tailActive != 1 || tailDC != 0 {
						t.Fatalf("%s tail state: active=%d sumDC=%d, want 1/0", tc.name, tailActive, tailDC)
					}

					// Exact same-ID replay succeeds identically without touching tail.
					rep, err := e.Receive(ctx, q, opts)
					if err != nil || len(rep) != 1 || rep[0].SeqNumber != seqs[0] || rep[0].Subject != tc.subject || !bytes.Equal(rep[0].Body, body0) {
						t.Fatalf("%s replay mismatch: len=%d err=%v", tc.name, len(rep), err)
					}

					// Tail drains cleanly under a new AttemptID.
					tail, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete, AttemptID: "att-tail"})
					if err != nil || len(tail) != 1 || tail[0].SeqNumber != seqs[1] || tail[0].DeliveryCount != 1 {
						t.Fatalf("%s tail drain: len=%d err=%v", tc.name, len(tail), err)
					}
				}

				// Force-delete cleans up manifest + all chunk rows and retires queue metadata.
				res, err := e.DeleteQueueWithOptions(ctx, "qchunk-escaped_600k_max1", DeleteOptions{Force: true})
				if err != nil || !res.Deleted {
					t.Fatalf("force delete chunked queue: res=%+v err=%v", res, err)
				}
				var remRows int
				if err := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM receive_attempts WHERE queue='qchunk-escaped_600k_max1'`).Scan(&remRows); err != nil {
					t.Fatal(err)
				}
				if remRows != 0 {
					t.Fatalf("force delete left %d receive_attempts rows", remRows)
				}

				// Corrupting a chunk fails cleanly with checksum mismatch rather than returning bad data.
				if _, err := f.db.ExecContext(ctx,
					`UPDATE receive_attempts SET response = response || 'X' WHERE queue='qchunk-escaped_520k_max1' AND attempt_id LIKE ?`,
					receiveAttemptChunkPrefix+"%:0"); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Receive(ctx, "qchunk-escaped_520k_max1", ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete, AttemptID: "att-big"}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
					t.Fatalf("corrupted chunk replay: err=%v, want checksum mismatch", err)
				}

				// Legacy single-row [...] record still replays cleanly alongside chunked format.
				legacyJSON, err := json.Marshal([]*Message{{SeqNumber: 999, Body: []byte("legacy-ok"), DeliveryCount: 1}})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.db.ExecContext(ctx,
					`INSERT INTO receive_attempts(queue,attempt_id,response,created_at,expires_at) VALUES (?,?,?,?,?)`,
					"qchunk-escaped_600k_max2", "legacy-att", string(legacyJSON), clock.Load(), clock.Load()+60_000); err != nil {
					t.Fatal(err)
				}
				leg, err := e.Receive(ctx, "qchunk-escaped_600k_max2", ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete, AttemptID: "legacy-att"})
				if err != nil || len(leg) != 1 || string(leg[0].Body) != "legacy-ok" {
					t.Fatalf("legacy replay: len=%d err=%v", len(leg), err)
				}

				// TTL expiration prunes BOTH manifest AND all chunk rows cleanly.
				clock.Add(recvAttemptTTLFloorMs + 60_000)
				e.RunMaintenanceOnce(ctx)
				if err := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM receive_attempts WHERE queue='qchunk-escaped_600k_max2'`).Scan(&remRows); err != nil {
					t.Fatal(err)
				}
				if remRows != 0 {
					t.Fatalf("TTL maintenance left %d receive_attempts rows", remRows)
				}
			})
		}
	})

	t.Run("receive_and_delete_reverted_overflow_aligns_delivered_and_deleted_counters", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, true)
		if err := e.CreateQueue(ctx, "qcnt", QueueConfig{LockDurationMs: 3_000, MaxDeliveryCount: 2}); err != nil {
			t.Fatal(err)
		}
		escaped := strings.Repeat("<", 144<<10)
		for i := 0; i < 3; i++ {
			subj := ""
			if i == 2 {
				subj = escaped
			}
			if _, err := e.Send(ctx, "qcnt", OutMessage{
				MessageID: fmt.Sprintf("c-%02d", i),
				Body:      bytes.Repeat([]byte{byte(i + 1)}, 1<<20),
				Subject:   subj,
			}); err != nil {
				t.Fatal(err)
			}
		}

		countEvents := func() (delivered, deleted uint64) {
			for _, c := range e.Observability(ctx).Messages {
				if c.Queue != "qcnt" {
					continue
				}
				switch c.Event {
				case "delivered":
					delivered = c.Count
				case "receive_deleted":
					deleted = c.Count
				}
			}
			return delivered, deleted
		}

		got, err := e.Receive(ctx, "qcnt", ReceiveOptions{MaxMessages: 3, Mode: ReceiveAndDelete, AttemptID: "att-1"})
		if err != nil || len(got) != 2 {
			t.Fatalf("first batch: len=%d err=%v, want 2/nil", len(got), err)
		}
		deliv, del := countEvents()
		if deliv != 2 || del != 2 {
			t.Fatalf("after first batch: delivered=%d receive_deleted=%d, want 2/2", deliv, del)
		}

		// Replay must not increment counters.
		rep, err := e.Receive(ctx, "qcnt", ReceiveOptions{MaxMessages: 3, Mode: ReceiveAndDelete, AttemptID: "att-1"})
		if err != nil || len(rep) != 2 {
			t.Fatalf("replay: len=%d err=%v", len(rep), err)
		}
		deliv, del = countEvents()
		if deliv != 2 || del != 2 {
			t.Fatalf("after replay: delivered=%d receive_deleted=%d, want 2/2", deliv, del)
		}

		// Drain 3rd message with a new AttemptID: both counters must equal 3.
		rem, err := e.Receive(ctx, "qcnt", ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete, AttemptID: "att-2"})
		if err != nil || len(rem) != 1 || rem[0].DeliveryCount != 1 {
			t.Fatalf("drain 3rd: len=%d err=%v", len(rem), err)
		}
		deliv, del = countEvents()
		if deliv != 3 || del != 3 {
			t.Fatalf("after drain: delivered=%d receive_deleted=%d, want 3/3", deliv, del)
		}
	})
}
