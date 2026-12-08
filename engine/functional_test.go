package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mqlitehq/mqlite/internal/receivegate"
	"log/slog"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueNotFoundIsGeneralNotFound(t *testing.T) {
	if !errors.Is(ErrQueueNotFound, ErrQueueNotFound) {
		t.Fatal("ErrQueueNotFound must match itself")
	}
	if !errors.Is(ErrQueueNotFound, ErrNotFound) {
		t.Fatal("ErrQueueNotFound must also match the general ErrNotFound category")
	}
}

// Every application-set field survives a send -> receive round-trip.
func TestAllFieldsRoundTrip(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})

	in := OutMessage{
		Body:          []byte("the body \x00\x01 with NULs"),
		MessageID:     "msg-123",
		GroupID:       "sess-A",
		CorrelationID: "corr-9",
		ReplyTo:       "reply.queue.A",
		Subject:       "orders.created",
		ContentType:   "application/json",
		Properties:    map[string]string{"tenant": "acme", "trace": "abc-中文", "x": ""},
	}
	if _, err := e.SendOne(ctx, "q", in); err != nil {
		t.Fatal(err)
	}
	m := recvOne(t, e, "q")
	if m == nil {
		t.Fatal("no message")
	}
	if string(m.Body) != string(in.Body) {
		t.Errorf("body mismatch: %q != %q", m.Body, in.Body)
	}
	if m.MessageID != in.MessageID || m.GroupID != in.GroupID || m.CorrelationID != in.CorrelationID {
		t.Errorf("id/session/correlation mismatch: %+v", m)
	}
	if m.ReplyTo != in.ReplyTo {
		t.Errorf("reply_to mismatch: %q != %q", m.ReplyTo, in.ReplyTo)
	}
	if m.Subject != in.Subject || m.ContentType != in.ContentType {
		t.Errorf("subject/content_type mismatch: %+v", m)
	}
	if !reflect.DeepEqual(m.Properties, in.Properties) {
		t.Errorf("properties mismatch: %#v != %#v", m.Properties, in.Properties)
	}
}

// Empty and nil bodies are valid (NOT NULL column coerces nil -> empty blob).
func TestEmptyAndNilBody(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte{}}); err != nil {
		t.Fatalf("empty body: %v", err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: nil}); err != nil {
		t.Fatalf("nil body: %v", err)
	}
	for i := 0; i < 2; i++ {
		m := recvOne(t, e, "q")
		if m == nil || len(m.Body) != 0 {
			t.Fatalf("expected empty body, got %+v", m)
		}
	}
}

// Unicode / binary payloads and property values survive intact.
func TestUnicodeAndBinary(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	body := []byte("emoji 🚀 中文 \xff\xfe binary")
	props := map[string]string{"键": "值🚀", "emoji": "😀"}
	e.SendOne(ctx, "q", OutMessage{Body: body, Properties: props})
	m := recvOne(t, e, "q")
	if string(m.Body) != string(body) {
		t.Errorf("unicode/binary body corrupted")
	}
	if !reflect.DeepEqual(m.Properties, props) {
		t.Errorf("unicode properties corrupted: %#v", m.Properties)
	}
}

// Max message size: at the limit succeeds, one byte over is rejected.
func TestMaxMessageSize(t *testing.T) {
	ctx := context.Background()
	var ms int64 = 1_700_000_000_000
	e, err := Open(ctx, Options{
		DB:                "file:" + filepath.Join(t.TempDir(), "mq.db"),
		Now:               func() int64 { return ms },
		DisableBackground: true,
		MaxMessageBytes:   1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	mustQueue(t, e, "q", QueueConfig{})

	if _, err := e.SendOne(ctx, "q", OutMessage{Body: make([]byte, 1024)}); err != nil {
		t.Fatalf("1024 bytes should pass: %v", err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: make([]byte, 1025)}); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("1025 bytes should be ErrMessageTooLarge, got %v", err)
	}
	// default cap is 1 MiB
	e2, _ := testEngine(t)
	mustQueue(t, e2, "q", QueueConfig{})
	if _, err := e2.SendOne(ctx, "q", OutMessage{Body: make([]byte, DefaultMaxMessageBytes+1)}); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("over default 1MiB should be rejected, got %v", err)
	}
	if _, err := e2.SendOne(ctx, "q", OutMessage{Body: make([]byte, DefaultMaxMessageBytes)}); err != nil {
		t.Fatalf("exactly 1MiB should pass: %v", err)
	}
}

// Abandon with a delay parks the message in 'scheduled' until the backoff lapses — invisible
// during the backoff, reactivated by the scheduler pass once it is over (MQLITE-66).
func TestAbandonWithDelay(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{MaxDeliveryCount: 10})
	e.SendOne(ctx, "q", OutMessage{Body: []byte("x")})
	m := recvOne(t, e, "q")
	if err := e.Abandon(ctx, "q", m.SeqNumber, m.LockToken, (2 * time.Second).Milliseconds()); err != nil {
		t.Fatal(err)
	}
	if got := recvOne(t, e, "q"); got != nil {
		t.Fatal("message should be hidden during backoff delay")
	}
	advance(msp, 3*time.Second)
	e.RunMaintenanceOnce(ctx) // the scheduler pass reactivates the parked message (in prod: ~1s tick)
	if got := recvOne(t, e, "q"); got == nil {
		t.Fatal("message should reappear after backoff delay")
	}
}

func TestAbandonRejectsInvalidDelayWithoutMutation(t *testing.T) {
	ctx := context.Background()
	for _, maximum := range []int{1, 3} {
		for _, delay := range []int64{-1, math.MaxInt64} {
			t.Run(fmt.Sprintf("max=%d delay=%d", maximum, delay), func(t *testing.T) {
				e, _ := testEngine(t)
				mustQueue(t, e, "q", QueueConfig{MaxDeliveryCount: maximum})
				if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("keep")}); err != nil {
					t.Fatal(err)
				}
				message := recvOne(t, e, "q")
				before, err := e.Peek(ctx, "q", PeekOptions{State: StateLocked})
				if err != nil {
					t.Fatal(err)
				}
				if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken, delay); !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("Abandon(%d) = %v, want ErrInvalidArgument", delay, err)
				}
				after, err := e.Peek(ctx, "q", PeekOptions{State: StateLocked})
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("invalid delay changed delivery: before=%+v after=%+v err=%v", before, after, err)
				}
				var receipts int
				if err := e.db.sql.QueryRowContext(ctx, `SELECT COUNT(*) FROM settlement_receipts`).Scan(&receipts); err != nil || receipts != 0 {
					t.Fatalf("invalid delay wrote receipts=%d err=%v", receipts, err)
				}
			})
		}
	}
}

func TestAbandonDelayBoundaryAndOverflowingReceiptReplay(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	atomic.StoreInt64(clock, math.MaxInt64-2000)
	mustQueue(t, e, "q", QueueConfig{MaxDeliveryCount: 3})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("boundary")}); err != nil {
		t.Fatal(err)
	}
	message := recvOne(t, e, "q")
	if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken, 2000); err != nil {
		t.Fatalf("exact MaxInt64 boundary rejected: %v", err)
	}
	before, err := e.Peek(ctx, "q", PeekOptions{State: StateScheduled})
	if err != nil || len(before) != 1 || before[0].VisibleAtMs != math.MaxInt64 {
		t.Fatalf("maximum deadline = %+v, %v", before, err)
	}
	advance(clock, time.Millisecond)
	// Recomputing now+delay would now overflow, but this exact request already
	// committed and its receipt remains live. Replay must retain that success.
	if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken, 2000); err != nil {
		t.Fatalf("clock advancement broke exact receipt replay: %v", err)
	}
	if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken, 2001); !errors.Is(err, ErrLockLost) {
		t.Fatalf("different overflowing request inherited a receipt: %v", err)
	}
	if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken+"wrong", 2000); !errors.Is(err, ErrLockLost) {
		t.Fatalf("wrong token inherited a receipt: %v", err)
	}
	after, err := e.Peek(ctx, "q", PeekOptions{State: StateScheduled})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("receipt replay mutated deadline: before=%+v after=%+v err=%v", before, after, err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("new ownership")}); err != nil {
		t.Fatal(err)
	}
	fresh := recvOne(t, e, "q")
	if fresh == nil {
		t.Fatal("fresh message was not claimable")
	}
	if err := e.Abandon(ctx, "q", fresh.SeqNumber, fresh.LockToken, 2000); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("new effect overflowing by one millisecond = %v, want ErrInvalidArgument", err)
	}
	if err := e.Complete(ctx, "q", fresh.SeqNumber, fresh.LockToken); err != nil {
		t.Fatalf("overflow rejection changed the new token: %v", err)
	}
}

func TestAbandonZeroAndOneMillisecondDelay(t *testing.T) {
	ctx := context.Background()
	for _, delay := range []int64{0, 1} {
		t.Run(fmt.Sprint(delay), func(t *testing.T) {
			e, clock := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{MaxDeliveryCount: 3})
			if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("valid")}); err != nil {
				t.Fatal(err)
			}
			message := recvOne(t, e, "q")
			if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken, delay); err != nil {
				t.Fatal(err)
			}
			state := StateActive
			if delay > 0 {
				state = StateScheduled
			}
			rows, err := e.Peek(ctx, "q", PeekOptions{State: state})
			if err != nil || len(rows) != 1 || rows[0].VisibleAtMs != atomicNow(clock)+delay {
				t.Fatalf("valid Abandon(%d) = %+v, %v", delay, rows, err)
			}
		})
	}
}

// TTL expiry routes to the DLQ (dead_letter_on_expire=1) with reason TTLExpired.
func TestTTLToDeadLetter(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})
	e.SendOne(ctx, "q", OutMessage{Body: []byte("perishable")})
	advance(msp, 2*time.Second)
	e.RunMaintenanceOnce(ctx)
	if got := recvOne(t, e, "q"); got != nil {
		t.Fatal("expired message must not be deliverable")
	}
	pk, _ := e.Peek(ctx, "q", PeekOptions{State: StateDeadLettered})
	if len(pk) != 1 || pk[0].DeadLetterReason != ReasonTTLExpired {
		t.Fatalf("expected 1 DLQ msg with TTLExpired, got %+v", pk)
	}
}

// A message that expires while STILL in state 'scheduled' is dead-lettered by the
// TTL pass, same as active/locked/deferred (MQLITE-61) — both TTL branches cover
// the same state set. TTL is anchored at visible_at (§8.7), so this state is only
// reachable when the scheduler lags past visible_at + ttl: a paused/stopped broker
// (downtime longer than the ttl) or the 1s scheduler cadence with a sub-second ttl.
// The TTL pass is called directly (white-box) because RunMaintenanceOnce runs the
// scheduler first, which would activate the row and mask the scheduled branch.
func TestTTLScheduledToDeadLetter(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})
	// visible_at = now+1s, expires_at = visible_at + 1s (queue default) = now+2s.
	if _, err := e.Schedule(ctx, "q", OutMessage{Body: []byte("stale")}, e.now()+1000); err != nil {
		t.Fatal(err)
	}
	advance(msp, 3*time.Second) // both lapsed; no scheduler ran (downtime simulation)
	e.expireTTL(ctx)
	pk, _ := e.Peek(ctx, "q", PeekOptions{State: StateDeadLettered})
	if len(pk) != 1 || pk[0].DeadLetterReason != ReasonTTLExpired {
		t.Fatalf("scheduled message must dead-letter once expired, got %+v", pk)
	}
	// The scheduler afterwards must not resurrect it.
	e.RunMaintenanceOnce(ctx)
	if got := recvOne(t, e, "q"); got != nil {
		t.Fatalf("dead-lettered row must not be deliverable, got %q", got.Body)
	}
}

// TTL expiry discards when dead_letter_on_expire=0.
func TestTTLDiscard(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	no := false
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000, DeadLetterOnExpire: &no})
	e.SendOne(ctx, "q", OutMessage{Body: []byte("perishable")})
	advance(msp, 2*time.Second)
	e.RunMaintenanceOnce(ctx)
	mt, _ := e.Stats(ctx, "q")
	if mt.Total != 0 {
		t.Fatalf("expired message should be discarded, got %+v", mt)
	}
}

// TTL cap: a per-message TTL is honored but the queue default is a ceiling (Azure Service
// Bus DefaultMessageTimeToLive semantics). Also exercises Peek surfacing expires_at.
func TestTTLCapAtQueueDefault(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	now := e.now()
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 3_600_000}) // 1h ceiling

	expiresOf := func(seq int64) int64 {
		t.Helper()
		pk, _ := e.Peek(ctx, "q", PeekOptions{Max: 1000})
		for _, p := range pk {
			if p.SeqNumber == seq {
				return p.ExpiresAtMs
			}
		}
		t.Fatalf("seq %d not found", seq)
		return 0
	}

	long, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("a"), TTLMs: 2 * 3_600_000}) // 2h > 1h
	if got := expiresOf(long); got != now+3_600_000 {
		t.Errorf("over-long TTL: expires=%d, want capped to now+1h=%d", got, now+3_600_000)
	}
	short, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("b"), TTLMs: 600_000}) // 10m < 1h
	if got := expiresOf(short); got != now+600_000 {
		t.Errorf("short TTL: expires=%d, want honored now+10m=%d", got, now+600_000)
	}
	deflt, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("c")}) // none → queue default
	if got := expiresOf(deflt); got != now+3_600_000 {
		t.Errorf("no msg TTL: expires=%d, want queue default now+1h=%d", got, now+3_600_000)
	}
}

// A queue with no default TTL does not cap a per-message TTL; Peek returns 0 when no TTL.
func TestTTLNoQueueDefault(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	now := e.now()
	mustQueue(t, e, "q", QueueConfig{}) // unlimited

	withTTL, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("x"), TTLMs: 5 * 60_000})
	noTTL, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("y")})
	pk, _ := e.Peek(ctx, "q", PeekOptions{Max: 10})
	exp := map[int64]int64{}
	for _, p := range pk {
		exp[p.SeqNumber] = p.ExpiresAtMs
	}
	if exp[withTTL] != now+5*60_000 {
		t.Errorf("uncapped TTL: expires=%d, want now+5m=%d", exp[withTTL], now+5*60_000)
	}
	if exp[noTTL] != 0 {
		t.Errorf("no TTL: expires=%d, want 0", exp[noTTL])
	}
}

// Negative TTL is an invalid request, never an alias for unlimited retention.
// Validate the complete public enqueue surface before a transaction can write an
// earlier item from the same batch.
func TestNegativeMessageTTLRejectedBeforeWrite(t *testing.T) {
	ctx := context.Background()
	negative := OutMessage{Body: []byte("negative"), TTLMs: -1}
	valid := OutMessage{Body: []byte("must-not-commit")}
	for _, tc := range []struct {
		name string
		run  func(*Engine, int64) error
	}{
		{"SendOne", func(e *Engine, _ int64) error {
			_, err := e.SendOne(ctx, "q", negative)
			return err
		}},
		{"Send", func(e *Engine, _ int64) error {
			_, err := e.Send(ctx, "q", valid, negative)
			return err
		}},
		{"Schedule", func(e *Engine, at int64) error {
			_, err := e.Schedule(ctx, "q", negative, at)
			return err
		}},
		{"ScheduleBatch", func(e *Engine, at int64) error {
			_, err := e.ScheduleBatch(ctx, "q", []OutMessage{valid, negative}, at)
			return err
		}},
		{"EngineTx.SendOne", func(e *Engine, _ int64) error {
			return e.Tx(ctx, func(tx *EngineTx) error {
				_, err := tx.SendOne("q", negative)
				return err
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _ := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{})
			if err := tc.run(e, e.now()+time.Minute.Milliseconds()); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("error=%v, want ErrInvalidArgument", err)
			}
			stats, err := e.Stats(ctx, "q")
			if err != nil {
				t.Fatalf("stats: %v", err)
			}
			if stats.Total != 0 {
				t.Fatalf("invalid request wrote %d rows", stats.Total)
			}
		})
	}
}

func TestMessageTTLExpiryOverflowRejectedAtomically(t *testing.T) {
	ctx := context.Background()
	overflow := OutMessage{Body: []byte("overflow"), TTLMs: math.MaxInt64}
	valid := OutMessage{Body: []byte("must-not-commit")}
	for _, tc := range []struct {
		name string
		run  func(*Engine, int64) error
	}{
		{"SendOne", func(e *Engine, _ int64) error {
			_, err := e.SendOne(ctx, "q", overflow)
			return err
		}},
		{"SendBatch", func(e *Engine, _ int64) error {
			_, err := e.Send(ctx, "q", valid, overflow)
			return err
		}},
		{"Schedule", func(e *Engine, at int64) error {
			_, err := e.Schedule(ctx, "q", overflow, at)
			return err
		}},
		{"ScheduleBatch", func(e *Engine, at int64) error {
			_, err := e.ScheduleBatch(ctx, "q", []OutMessage{valid, overflow}, at)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _ := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{})
			if err := tc.run(e, e.now()+time.Minute.Milliseconds()); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("error=%v, want ErrInvalidArgument", err)
			}
			stats, err := e.Stats(ctx, "q")
			if err != nil {
				t.Fatalf("stats: %v", err)
			}
			if stats.Total != 0 {
				t.Fatalf("overflowing batch committed %d rows", stats.Total)
			}
		})
	}
}

func TestMessageTTLDeadlineSurvivesRenewAndDelayedRetry(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 10_000})
	const ttl = int64(60_000)
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("x"), TTLMs: ttl}); err != nil {
		t.Fatalf("send: %v", err)
	}
	wantExpiry := atomicNow(clock) + ttl
	assertStateAndExpiry := func(wantState State) {
		t.Helper()
		messages, err := e.Peek(ctx, "q", PeekOptions{Max: 10})
		if err != nil {
			t.Fatalf("peek: %v", err)
		}
		if len(messages) != 1 || messages[0].State != wantState || messages[0].ExpiresAtMs != wantExpiry {
			t.Fatalf("message=%+v, want state=%s expires_at=%d", messages, wantState, wantExpiry)
		}
	}
	assertStateAndExpiry(StateActive)

	message := recvOne(t, e, "q")
	if message == nil {
		t.Fatal("receive returned no message")
	}
	assertStateAndExpiry(StateLocked)
	advance(clock, time.Second)
	if err := e.Renew(ctx, "q", message.SeqNumber, message.LockToken); err != nil {
		t.Fatalf("renew: %v", err)
	}
	assertStateAndExpiry(StateLocked)
	if err := e.Abandon(ctx, "q", message.SeqNumber, message.LockToken, 2_000); err != nil {
		t.Fatalf("delayed abandon: %v", err)
	}
	assertStateAndExpiry(StateScheduled)
	advance(clock, 3*time.Second)
	e.RunMaintenanceOnce(ctx)
	assertStateAndExpiry(StateActive)
}

// Cancel prevents a future scheduled message from ever activating.
func TestCancelScheduled(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	at := atomicNow(msp) + (5 * time.Second).Milliseconds()
	seq, _ := e.Schedule(ctx, "q", OutMessage{Body: []byte("x")}, at)
	if err := e.Cancel(ctx, "q", seq); err != nil {
		t.Fatal(err)
	}
	advance(msp, 6*time.Second)
	e.RunMaintenanceOnce(ctx)
	if got := recvOne(t, e, "q"); got != nil {
		t.Fatal("cancelled scheduled message must not be delivered")
	}
	if err := e.Cancel(ctx, "q", 99999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cancel of unknown seq should be ErrNotFound, got %v", err)
	}
}

// ─── seq allocation: never reused (MQLITE-71) ───────────────────────────────

// After the highest message is deleted, the next insert must NOT reuse its seq: without
// AUTOINCREMENT SQLite recycles a freed max rowid, which let a stale handle alias a later
// message. The id must be strictly greater.
func TestSeqNumberNeverReused(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})

	first, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("first")})
	if err != nil {
		t.Fatal(err)
	}
	m := recvOne(t, e, "q")
	if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
		t.Fatal(err)
	}
	// a full VACUUM must not rebase the AUTOINCREMENT high-water either.
	if err := e.Compact(ctx, true); err != nil {
		t.Fatal(err)
	}
	// the table is empty again; the next send must get a strictly greater seq, not `first`.
	second, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("second")})
	if err != nil {
		t.Fatal(err)
	}
	if second <= first {
		t.Fatalf("seq reused/regressed after drain+vacuum: first=%d second=%d (want second > first)", first, second)
	}
}

// The never-reuse guarantee must survive a broker restart: the AUTOINCREMENT high-water
// lives in the DB (sqlite_sequence), so a stale Cancel replayed after a bounce still can't
// alias a message scheduled post-restart.
func TestSeqHighWaterSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "mq.db")
	e, msp := testEngineAt(t, path)
	mustQueue(t, e, "q", QueueConfig{})
	at := atomicNow(msp) + time.Hour.Milliseconds()

	seqA, err := e.Schedule(ctx, "q", OutMessage{Body: []byte("A")}, at)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Cancel(ctx, "q", seqA); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	// reopen the same file — a fresh broker process.
	e2, msp2 := testEngineAt(t, path)
	at2 := atomicNow(msp2) + time.Hour.Milliseconds()
	seqB, err := e2.Schedule(ctx, "q", OutMessage{Body: []byte("B")}, at2)
	if err != nil {
		t.Fatal(err)
	}
	if seqB <= seqA {
		t.Fatalf("seq high-water not durable across reopen: A=%d B=%d (want B > A)", seqA, seqB)
	}
	// a Cancel(seqA) replayed after the restart must not touch B.
	if err := e2.Cancel(ctx, "q", seqA); !errors.Is(err, ErrNotFound) {
		t.Fatalf("post-restart stale Cancel(%d) should be ErrNotFound, got %v", seqA, err)
	}
	pk, err := e2.Peek(ctx, "q", PeekOptions{State: StateScheduled})
	if err != nil {
		t.Fatal(err)
	}
	if len(pk) != 1 || pk[0].SeqNumber != seqB {
		t.Fatalf("message B must survive the post-restart stale cancel; peek=%+v", pk)
	}
}

// The B03 data-loss scenario: a stale Cancel of a former seq must not delete a later
// message. With AUTOINCREMENT the freed id is never reused, so B gets a fresh seq and the
// replayed Cancel(seqA) hits no row.
func TestStaleCancelDoesNotDeleteLaterMessage(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	at := atomicNow(msp) + time.Hour.Milliseconds()

	seqA, err := e.Schedule(ctx, "q", OutMessage{Body: []byte("A")}, at)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Cancel(ctx, "q", seqA); err != nil {
		t.Fatal(err)
	}
	seqB, err := e.Schedule(ctx, "q", OutMessage{Body: []byte("B")}, at)
	if err != nil {
		t.Fatal(err)
	}
	if seqB == seqA {
		t.Fatalf("seq reused: A and B both got %d", seqA)
	}
	// replay the stale Cancel(seqA): it must be a no-op (row gone), never delete B.
	if err := e.Cancel(ctx, "q", seqA); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale Cancel(%d) should be ErrNotFound, got %v", seqA, err)
	}
	pk, err := e.Peek(ctx, "q", PeekOptions{State: StateScheduled})
	if err != nil {
		t.Fatal(err)
	}
	if len(pk) != 1 || pk[0].SeqNumber != seqB || string(pk[0].Body) != "B" {
		t.Fatalf("message B must survive the stale cancel; peek=%+v", pk)
	}
}

// A scheduled multi-message batch is atomic: a mid-batch failure rolls back the whole batch,
// never leaving earlier items scheduled (MQLITE-72).
func TestScheduleBatchAtomic(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{Ordering: OrderGroupFIFO})
	at := atomicNow(msp) + time.Hour.Milliseconds()

	// item 2 lacks a group_id → group_fifo requires it → the whole batch must roll back.
	_, err := e.ScheduleBatch(ctx, "q", []OutMessage{
		{Body: []byte("a"), GroupID: "g1"},
		{Body: []byte("b")},
	}, at)
	if !errors.Is(err, ErrGroupRequired) {
		t.Fatalf("want ErrGroupRequired, got %v", err)
	}
	if pk, _ := e.Peek(ctx, "q", PeekOptions{State: StateScheduled}); len(pk) != 0 {
		t.Fatalf("failed scheduled batch must leave nothing; got %d scheduled", len(pk))
	}

	// a valid batch schedules all of them in one transaction.
	seqs, err := e.ScheduleBatch(ctx, "q", []OutMessage{
		{Body: []byte("a"), GroupID: "g1"},
		{Body: []byte("b"), GroupID: "g2"},
	}, at)
	if err != nil || len(seqs) != 2 {
		t.Fatalf("valid batch: seqs=%v err=%v", seqs, err)
	}
	if pk, _ := e.Peek(ctx, "q", PeekOptions{State: StateScheduled}); len(pk) != 2 {
		t.Fatalf("valid batch should schedule 2, got %d", len(pk))
	}
}

// Re-subscribing to update a filter must NOT reset the backing queue's config (MQLITE-73):
// only the mapping/filter changes; lock/delivery/etc. set on the backing queue survive.
func TestSubscribeFilterUpdatePreservesQueueConfig(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)

	if err := e.Subscribe(ctx, "events", "sub", &Filter{Expr: `subject == "a"`}); err != nil {
		t.Fatal(err)
	}
	// give the backing queue non-default config (the documented reconfigure path).
	on := true
	if err := e.CreateQueue(ctx, "sub", QueueConfig{
		Kind: "subscription", LockDurationMs: 60000, MaxDeliveryCount: 25, DeadLetterOnExpire: &on,
	}); err != nil {
		t.Fatal(err)
	}
	// update the filter by re-subscribing — must leave the queue config untouched.
	if err := e.Subscribe(ctx, "events", "sub", &Filter{Expr: `subject == "b"`}); err != nil {
		t.Fatal(err)
	}
	q, err := e.loadQueue(ctx, "sub")
	if err != nil {
		t.Fatal(err)
	}
	if q.lockDurationMs != 60000 || q.maxDeliveryCount != 25 {
		t.Fatalf("filter update reset backing queue config: lock=%d maxdc=%d (want 60000/25)",
			q.lockDurationMs, q.maxDeliveryCount)
	}
}

// Receive stops claiming once the response reaches the byte budget, and only locks the
// messages it returns — the rest stay active and nothing is lost (MQLITE-80).
func TestReceiveRespectsByteBudget(t *testing.T) {
	old := maxResponseBytes
	maxResponseBytes = 4096
	defer func() { maxResponseBytes = old }()

	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	body := make([]byte, 2048) // ~2 KiB each; the 4 KiB budget stops the batch early
	for i := 0; i < 5; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: body}); err != nil {
			t.Fatal(err)
		}
	}

	got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 || len(got) >= 5 {
		t.Fatalf("byte budget should cap the batch below 5; got %d", len(got))
	}
	// Drain the rest: every message must still be claimable — nothing was claimed-then-dropped.
	total := 0
	for _, batch := range [][]*Message{got} {
		for _, m := range batch {
			if m.LockToken == "" {
				t.Fatalf("returned message %d must be locked", m.SeqNumber)
			}
			if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
			total++
		}
	}
	for {
		more, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 5})
		if err != nil {
			t.Fatal(err)
		}
		if len(more) == 0 {
			break
		}
		for _, m := range more {
			if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
			total++
		}
	}
	if total != 5 {
		t.Fatalf("draining must retrieve all 5 messages (none lost/dropped); got %d", total)
	}
}

// Peek bounds its response by the byte budget and pages past it with FromSeq (MQLITE-80).
func TestPeekRespectsByteBudget(t *testing.T) {
	old := maxResponseBytes
	maxResponseBytes = 4096
	defer func() { maxResponseBytes = old }()

	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	body := make([]byte, 2048)
	for i := 0; i < 5; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: body}); err != nil {
			t.Fatal(err)
		}
	}

	pk, err := e.Peek(ctx, "q", PeekOptions{Max: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(pk) == 0 || len(pk) >= 5 {
		t.Fatalf("peek byte budget should cap below 5; got %d", len(pk))
	}
	// FromSeq paging returns the remaining messages.
	pk2, err := e.Peek(ctx, "q", PeekOptions{Max: 5, FromSeq: pk[len(pk)-1].SeqNumber + 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(pk2) == 0 {
		t.Fatal("FromSeq paging should return the messages past the first budgeted page")
	}
}

// A small accounting budget makes this a bounded regression: metadata and JSON
// escaping must count even when the body is tiny (MQLITE-151).
func TestResponseBudgetIncludesMetadata(t *testing.T) {
	old := maxResponseBytes
	maxResponseBytes = 4096
	defer func() { maxResponseBytes = old }()
	for _, path := range []string{"peek", "receive", "receive-delete", "deferred"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			e, _ := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{})
			var seqs []int64
			for i := 0; i < 5; i++ {
				seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("x"), Properties: map[string]string{"pad": strings.Repeat("\x00", 800)}})
				if err != nil {
					t.Fatal(err)
				}
				seqs = append(seqs, seq)
			}
			if path == "peek" {
				items, err := e.Peek(ctx, "q", PeekOptions{Max: 5})
				if err != nil || len(items) != 1 || items[0].SeqNumber != seqs[0] {
					t.Fatalf("metadata budget: messages=%d err=%v", len(items), err)
				}
				more, err := e.Peek(ctx, "q", PeekOptions{Max: 5, FromSeq: seqs[1]})
				if err != nil || len(more) != 1 || more[0].SeqNumber != seqs[1] {
					t.Fatalf("metadata page continuation: messages=%d err=%v", len(more), err)
				}
				return
			}
			if path == "deferred" {
				for range seqs {
					m := recvOne(t, e, "q")
					if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
						t.Fatal(err)
					}
				}
			}
			mode := PeekLock
			if path == "receive-delete" {
				mode = ReceiveAndDelete
			}
			var items []*Message
			var err error
			if path == "deferred" {
				items, err = e.ReceiveDeferred(ctx, "q", seqs...)
			} else {
				items, err = e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 5, Mode: mode, AttemptID: "small-metadata-budget"})
			}
			if err != nil || len(items) != 1 || items[0].SeqNumber != seqs[0] {
				t.Fatalf("metadata budget: messages=%d err=%v", len(items), err)
			}
			if path != "deferred" {
				replay, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 5, Mode: mode, AttemptID: "small-metadata-budget"})
				if err != nil || len(replay) != 1 || replay[0].SeqNumber != items[0].SeqNumber || replay[0].LockToken != items[0].LockToken {
					t.Fatalf("budgeted replay changed: messages=%d err=%v", len(replay), err)
				}
			}
			stats, err := e.Stats(ctx, "q")
			if err != nil {
				t.Fatal(err)
			}
			switch path {
			case "receive":
				if stats.Locked != 1 || stats.Active != 4 || stats.Total != 5 {
					t.Fatalf("unreturned messages were claimed: %+v", stats)
				}
			case "receive-delete":
				if stats.Active != 4 || stats.Total != 4 {
					t.Fatalf("unreturned messages were removed: %+v", stats)
				}
			case "deferred":
				if stats.Locked != 1 || stats.Deferred != 4 || stats.Total != 5 {
					t.Fatalf("unreturned deferred messages were claimed: %+v", stats)
				}
			}
		})
	}
}

func TestResponseBudgetDoesNotTruncateAttemptReplay(t *testing.T) {
	old := maxResponseBytes
	defer func() { maxResponseBytes = old }()
	for _, tc := range []struct {
		name string
		mode ReceiveMode
	}{{"peek-lock", PeekLock}, {"receive-delete", ReceiveAndDelete}} {
		t.Run(tc.name, func(t *testing.T) {
			maxResponseBytes = 4096
			ctx := context.Background()
			e, _ := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{})
			for i := 0; i < 3; i++ {
				if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("small")}); err != nil {
					t.Fatal(err)
				}
			}
			opts := ReceiveOptions{MaxMessages: 3, Mode: tc.mode, AttemptID: "existing-batch"}
			original, err := e.Receive(ctx, "q", opts)
			if err != nil || len(original) != 3 {
				t.Fatalf("original batch: messages=%d err=%v", len(original), err)
			}
			// An already committed response belongs to its caller. A changed budget after
			// restart/upgrade must not hide tokens or silently change the exact replay.
			maxResponseBytes = 1
			replay, err := e.Receive(ctx, "q", opts)
			if err != nil || len(replay) != len(original) {
				t.Fatalf("existing batch was truncated: messages=%d err=%v", len(replay), err)
			}
			for i, m := range replay {
				if m.SeqNumber != original[i].SeqNumber || m.LockToken != original[i].LockToken || m.DeliveryCount != 1 || !bytes.Equal(m.Body, original[i].Body) {
					t.Fatalf("replay changed message or ownership at item %d", i)
				}
			}
		})
	}
}

// A single message larger than the whole budget must still be delivered — Receive returns
// and locks it, Peek returns it — otherwise it would be stuck forever. Golden-pins the
// append-then-break ordering (a refactor to "check budget before claiming" would strand it).
func TestSingleOverBudgetMessageStillDelivered(t *testing.T) {
	old := maxResponseBytes
	maxResponseBytes = 1024
	defer func() { maxResponseBytes = old }()

	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: make([]byte, 2048)}); err != nil { // one body > budget
		t.Fatal(err)
	}
	pk, err := e.Peek(ctx, "q", PeekOptions{Max: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(pk) != 1 {
		t.Fatalf("Peek must return the single oversized message; got %d", len(pk))
	}
	got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].LockToken == "" {
		t.Fatalf("Receive must return and lock the single oversized message; got %+v", got)
	}
}

// RenewLock extends the lease so the reaper does not reclaim mid-processing.
func TestRenewLockExtendsLease(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 10_000})
	e.SendOne(ctx, "q", OutMessage{Body: []byte("x")})
	m := recvOne(t, e, "q")
	first := m.LockedUntilMs
	advance(msp, 5*time.Second)
	if err := e.Renew(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
		t.Fatal(err)
	}
	pk, _ := e.Peek(ctx, "q", PeekOptions{State: StateLocked})
	if len(pk) != 1 || pk[0].LockedUntilMs <= first {
		t.Fatalf("renew should advance locked_until beyond %d, got %+v", first, pk)
	}
	// renew with a stale token fails safely.
	if err := e.Renew(ctx, "q", m.SeqNumber, "bad"); !errors.Is(err, ErrLockLost) {
		t.Fatalf("renew with bad token should be LockLost, got %v", err)
	}
}

// Dedup window expiry: the same key becomes a fresh message after the window.
func TestDedupWindowExpiry(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{DedupWindowMs: (10 * time.Minute).Milliseconds()})
	s1, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("a"), MessageID: "k"})
	s2, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("a"), MessageID: "k"})
	if s1 != s2 {
		t.Fatal("in-window duplicate should return original seq")
	}
	advance(msp, 11*time.Minute) // past the window
	s3, _ := e.SendOne(ctx, "q", OutMessage{Body: []byte("a"), MessageID: "k"})
	if s3 == s1 {
		t.Fatalf("after window expiry the key should produce a NEW message, got same seq %d", s3)
	}
	mt, _ := e.Stats(ctx, "q")
	if mt.Active != 2 {
		t.Fatalf("expected 2 active after window expiry, got %d", mt.Active)
	}
}

// Deferred and scheduled messages must be discoverable via Peek (§8.7).
func TestDeferredScheduledPeekable(t *testing.T) {
	ctx := context.Background()
	e, msp := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	e.Schedule(ctx, "q", OutMessage{Body: []byte("sched")}, atomicNow(msp)+100000)
	e.SendOne(ctx, "q", OutMessage{Body: []byte("def")})
	m := recvOne(t, e, "q")
	e.Defer(ctx, "q", m.SeqNumber, m.LockToken)

	sch, _ := e.Peek(ctx, "q", PeekOptions{State: StateScheduled})
	def, _ := e.Peek(ctx, "q", PeekOptions{State: StateDeferred})
	if len(sch) != 1 || len(def) != 1 {
		t.Fatalf("scheduled and deferred must be peekable: sched=%d def=%d", len(sch), len(def))
	}
}

// Competing consumers: every message delivered exactly once, no double-delivery.
func TestCompetingConsumersNoDouble(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 100})
	const n = 500
	for i := 0; i < n; i++ {
		e.SendOne(ctx, "q", OutMessage{Body: []byte(fmt.Sprintf("m%d", i))})
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	var completed int64
	var wg sync.WaitGroup
	for c := 0; c < 6; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 8})
				if err != nil || len(msgs) == 0 {
					if atomic.LoadInt64(&completed) >= n {
						return
					}
					continue
				}
				for _, m := range msgs {
					mu.Lock()
					seen[m.SeqNumber]++
					mu.Unlock()
					e.Complete(ctx, "q", m.SeqNumber, m.LockToken)
					atomic.AddInt64(&completed, 1)
				}
			}
		}()
	}
	wg.Wait()
	if completed != n {
		t.Fatalf("expected %d completed, got %d", n, completed)
	}
	for seq, cnt := range seen {
		if cnt != 1 {
			t.Fatalf("seq %d delivered %d times (double delivery)", seq, cnt)
		}
	}
}

// Topic/subscription isolation: a subscription's backing queue is the bare
// subscription name, so reusing a name across topics (or against a plain queue)
// must be rejected rather than silently merging two delivery targets into one
// queue (eval report r2 §architecture / P0-3). Same (topic,name) stays idempotent.
func TestTopicSubscriptionIsolation(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)

	// First subscription under "orders" creates backing queue "processor".
	if err := e.Subscribe(ctx, "orders", "processor", nil); err != nil {
		t.Fatalf("first subscription: %v", err)
	}
	// Re-creating the same (topic, name) is idempotent, not an error.
	if err := e.Subscribe(ctx, "orders", "processor", nil); err != nil {
		t.Fatalf("idempotent re-create should succeed: %v", err)
	}
	// Same name under a DIFFERENT topic is rejected (would alias the backing queue).
	if err := e.Subscribe(ctx, "payments", "processor", nil); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("cross-topic duplicate name should be ErrNameConflict, got %v", err)
	}
	// The rejected subscription must not have registered "payments" as a topic.
	if _, err := e.SendOne(ctx, "payments", OutMessage{Body: []byte("x")}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("payments must not exist after rejected subscription, got %v", err)
	}
	// A subscription name clashing with an existing plain queue is rejected too.
	mustQueue(t, e, "plainq", QueueConfig{})
	if err := e.Subscribe(ctx, "topicX", "plainq", nil); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("subscription name clashing with a queue should be ErrNameConflict, got %v", err)
	}

	// Distinct names under distinct topics stay fully isolated.
	if err := e.Subscribe(ctx, "orders", "orders_audit", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.Subscribe(ctx, "payments", "payments_audit", nil); err != nil {
		t.Fatal(err)
	}
	e.SendOne(ctx, "orders", OutMessage{Body: []byte("o")})
	e.SendOne(ctx, "payments", OutMessage{Body: []byte("p")})
	oa, _ := e.Stats(ctx, "orders_audit")
	pa, _ := e.Stats(ctx, "payments_audit")
	proc, _ := e.Stats(ctx, "processor")
	if oa.Active != 1 || pa.Active != 1 {
		t.Fatalf("each topic's own subscription gets exactly its message: orders_audit=%d payments_audit=%d", oa.Active, pa.Active)
	}
	if proc.Active != 1 { // processor subscribes to "orders" only
		t.Fatalf("processor (orders) should have 1, got %d", proc.Active)
	}
}

// Queue, subscription and topic names are ONE disjoint namespace (MQLITE-57).
// Without the symmetric guards, a queue and topic could share an address and a
// Send would have no unambiguous route. Conflicts must fail loud
// (ErrNameConflict, HTTP 409) at creation time, in BOTH directions, including
// against subscription backing queues and the degenerate self-reference. Legal
// upserts (same-name queue reconfig, same (topic,name) re-subscribe) stay open.
// CreateQueue/Subscribe must reject a request that would otherwise fault a SQLite
// CHECK / NOT NULL into an opaque 500: an empty name or an unknown kind/ordering enum
// comes back as the typed ErrInvalidArgument (→ 400) on BOTH paths (MQLITE-86 / D5).
func TestCreateQueueValidation(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)

	bad := []struct {
		name string
		q    string
		cfg  QueueConfig
	}{
		{"empty name", "", QueueConfig{}},
		{"unknown kind", "q", QueueConfig{Kind: "bogus"}},
		{"unknown ordering", "q", QueueConfig{Ordering: "fifo"}},
	}
	for _, c := range bad {
		if err := e.CreateQueue(ctx, c.q, c.cfg); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: CreateQueue err = %v, want ErrInvalidArgument", c.name, err)
		}
	}

	// Every valid ordering enum is still accepted (the guard didn't over-reject).
	for _, ord := range []OrderingMode{OrderStandard, OrderGroupFIFO, OrderStrictFIFO} {
		if err := e.CreateQueue(ctx, "q_"+string(ord), QueueConfig{Ordering: ord}); err != nil {
			t.Errorf("ordering %q must be accepted: %v", ord, err)
		}
	}

	// Subscribe routes through the same guard (empty subscription name).
	if err := e.Subscribe(ctx, "ev", "", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Subscribe empty name = %v, want ErrInvalidArgument", err)
	}
}

func TestTopicQueueNamespaceDisjoint(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)

	// Forward guard: a live plain queue's name cannot become a topic.
	mustQueue(t, e, "orders", QueueConfig{})
	if err := e.Subscribe(ctx, "orders", "s1", nil); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("topic shadowing a live queue must be ErrNameConflict, got %v", err)
	}
	// ...and Send still reaches the queue afterwards (nothing was half-created).
	if _, err := e.SendOne(ctx, "orders", OutMessage{Body: []byte("x")}); err != nil {
		t.Fatalf("send to the queue after the rejected subscribe: %v", err)
	}
	if m := recvOne(t, e, "orders"); m == nil || string(m.Body) != "x" {
		t.Fatalf("queue must still receive its messages, got %+v", m)
	}

	// Reverse guard: a live topic's name cannot become a queue.
	if err := e.Subscribe(ctx, "billing", "billing_sub", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "billing", QueueConfig{}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("queue under a live topic's name must be ErrNameConflict, got %v", err)
	}

	// A topic cannot shadow a subscription backing queue either (queues table
	// holds both kinds — the guard must not filter to kind='queue').
	if err := e.Subscribe(ctx, "billing_sub", "y", nil); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("topic shadowing a subscription backing queue must be ErrNameConflict, got %v", err)
	}

	// A subscription cannot take a live topic's name (its backing queue would
	// itself resolve as that topic), and the failed call must not half-register
	// its own topic.
	if err := e.Subscribe(ctx, "t2", "billing", nil); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("subscription named after a live topic must be ErrNameConflict, got %v", err)
	}
	if _, err := e.SendOne(ctx, "t2", OutMessage{Body: []byte("x")}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("t2 must not exist after the rejected subscribe, got %v", err)
	}

	// Degenerate self-reference: Subscribe(topic=X, name=X) is rejected.
	if err := e.Subscribe(ctx, "same", "same", nil); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("self-referential subscription must be ErrNameConflict, got %v", err)
	}

	// Cross-kind upsert is rejected: a plain CreateQueue must not silently
	// retune a subscription's backing queue, nor a kind=subscription request a
	// plain queue. A deliberate same-kind reconfig stays open.
	if err := e.CreateQueue(ctx, "billing_sub", QueueConfig{}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("plain CreateQueue over a backing queue must be ErrNameConflict, got %v", err)
	}
	if err := e.CreateQueue(ctx, "orders", QueueConfig{Kind: "subscription"}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("kind=subscription over a plain queue must be ErrNameConflict, got %v", err)
	}
	if err := e.CreateQueue(ctx, "billing_sub", QueueConfig{Kind: "subscription", LockDurationMs: 60_000}); err != nil {
		t.Fatalf("explicit same-kind backing-queue reconfig should succeed: %v", err)
	}

	// Legal upserts stay open: reconfiguring an existing queue by name, and
	// re-subscribing the same (topic, name).
	mustQueue(t, e, "orders", QueueConfig{LockDurationMs: 60_000})
	if err := e.Subscribe(ctx, "billing", "billing_sub", nil); err != nil {
		t.Fatalf("idempotent re-subscribe should succeed: %v", err)
	}
}

// Concurrent claim with mixed session/no-session messages (eval report r2 P0-4 TCK):
// no-session messages are claimed in parallel by competing consumers, while each
// session group is delivered strictly FIFO and groups never block one another.
func TestConcurrentSessionClaimIsolation(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 100})

	const noSession = 12
	for i := 0; i < noSession; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte(fmt.Sprintf("free-%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	groups := map[string]int{"A": 3, "B": 2, "C": 2}
	total := noSession
	for g, n := range groups {
		for i := 0; i < n; i++ {
			if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte(fmt.Sprintf("%s-%d", g, i)), GroupID: g}); err != nil {
				t.Fatal(err)
			}
			total++
		}
	}

	var mu sync.Mutex
	seen := map[string]int{}    // body -> delivery count
	order := map[string][]int{} // session -> claim order (parsed indices)
	var completed int64

	var wg sync.WaitGroup
	for c := 0; c < 6; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for atomic.LoadInt64(&completed) < int64(total) {
				msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 2})
				if err != nil {
					t.Errorf("receive: %v", err)
					return
				}
				for _, m := range msgs {
					mu.Lock()
					seen[string(m.Body)]++
					if m.GroupID != "" {
						var idx int
						fmt.Sscanf(string(m.Body), m.GroupID+"-%d", &idx)
						order[m.GroupID] = append(order[m.GroupID], idx)
					}
					mu.Unlock()
					if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
						t.Errorf("complete: %v", err)
						return
					}
					atomic.AddInt64(&completed, 1)
				}
			}
		}()
	}
	wg.Wait()

	if completed != int64(total) {
		t.Fatalf("expected %d completed, got %d", total, completed)
	}
	if len(seen) != total {
		t.Fatalf("expected %d distinct messages, got %d", total, len(seen))
	}
	for body, cnt := range seen {
		if cnt != 1 {
			t.Fatalf("message %q delivered %d times (double delivery)", body, cnt)
		}
	}
	// Each session group was claimed strictly in FIFO order (0,1,2,...).
	for g, n := range groups {
		got := order[g]
		if len(got) != n {
			t.Fatalf("session %s: expected %d messages, got %v", g, n, got)
		}
		for i, idx := range got {
			if idx != i {
				t.Fatalf("session %s claimed out of FIFO order: %v", g, got)
			}
		}
	}
}

// atomicNow reads the test clock pointer.
func atomicNow(ms *int64) int64 { return atomic.LoadInt64(ms) }

// strict_fifo: the queue delivers strictly one message at a time in id order,
// regardless of grouping. A second message is not claimable while the head is
// still in flight; completing the head releases the next id in order.
func TestStrictFIFOOrdering(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{Ordering: OrderStrictFIFO})

	// Three ungrouped messages (no GroupID). Under strict_fifo they must still
	// be delivered strictly head-of-line.
	for _, b := range []string{"m1", "m2", "m3"} {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte(b)}); err != nil {
			t.Fatalf("send %s: %v", b, err)
		}
	}

	// First claim returns m1 only.
	first := recvOne(t, e, "q")
	if first == nil || string(first.Body) != "m1" {
		t.Fatalf("expected m1 first, got %+v", first)
	}
	// While m1 is locked (unsettled), nothing else is claimable.
	if blocked := recvOne(t, e, "q"); blocked != nil {
		t.Fatalf("expected head-of-line block, but got %q", blocked.Body)
	}
	// Complete m1 -> m2 becomes claimable, in id order.
	if err := e.Complete(ctx, "q", first.SeqNumber, first.LockToken); err != nil {
		t.Fatalf("complete m1: %v", err)
	}
	second := recvOne(t, e, "q")
	if second == nil || string(second.Body) != "m2" {
		t.Fatalf("expected m2 second, got %+v", second)
	}
	// m3 still blocked behind the in-flight m2.
	if blocked := recvOne(t, e, "q"); blocked != nil {
		t.Fatalf("expected m3 blocked behind m2, got %q", blocked.Body)
	}
	if err := e.Complete(ctx, "q", second.SeqNumber, second.LockToken); err != nil {
		t.Fatalf("complete m2: %v", err)
	}
	third := recvOne(t, e, "q")
	if third == nil || string(third.Body) != "m3" {
		t.Fatalf("expected m3 third, got %+v", third)
	}
}

// group_fifo: every message must carry a GroupID; sending one without surfaces
// ErrGroupRequired. A message with a GroupID enqueues normally.
func TestGroupFIFORequiresGroupID(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{Ordering: OrderGroupFIFO})

	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("no-group")}); !errors.Is(err, ErrGroupRequired) {
		t.Fatalf("expected ErrGroupRequired for missing GroupID, got %v", err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("grouped"), GroupID: "g1"}); err != nil {
		t.Fatalf("grouped send should succeed: %v", err)
	}
	m := recvOne(t, e, "q")
	if m == nil || string(m.Body) != "grouped" || m.GroupID != "g1" {
		t.Fatalf("expected grouped message, got %+v", m)
	}
}

// ─── defer × ordering: head-of-line (MQLITE-48) ────────────────────────────────

// A Defer'd message keeps its head-of-line position: in an ordered queue the
// messages behind it (its group, or the whole queue under strict_fifo) are NOT
// claimable until it is retrieved via ReceiveDeferred and settled. Ungrouped
// standard messages are exempt (group_id IS NULL short-circuits the claim's
// head-of-line check). This pins the claim-SQL semantics documented in
// docs/conformance.md §2.4; removing deferred from the head-of-line block set
// would silently violate FIFO.
func TestDeferHoldsHeadOfLine(t *testing.T) {
	ctx := context.Background()

	t.Run("standard ungrouped does not block", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("a")})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("b")})

		head := recvOne(t, e, "q")
		if err := e.Defer(ctx, "q", head.SeqNumber, head.LockToken); err != nil {
			t.Fatal(err)
		}
		// "b" stays claimable — no head-of-line for ungrouped standard messages.
		if got := recvOne(t, e, "q"); got == nil || string(got.Body) != "b" {
			t.Fatalf("ungrouped defer must not block later messages, got %+v", got)
		}
	})

	t.Run("group_fifo: deferred head blocks its group, others proceed", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderGroupFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g1a"), GroupID: "G1"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g1b"), GroupID: "G1"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g2a"), GroupID: "G2"})

		head := recvOne(t, e, "q") // G1 head
		if head == nil || head.GroupID != "G1" {
			t.Fatalf("expected G1 head first, got %+v", head)
		}
		if err := e.Defer(ctx, "q", head.SeqNumber, head.LockToken); err != nil {
			t.Fatal(err)
		}
		// Other group proceeds; G1's next stays blocked behind the deferred head.
		if other := recvOne(t, e, "q"); other == nil || other.GroupID != "G2" {
			t.Fatalf("independent group must proceed, got %+v", other)
		}
		if blocked := recvOne(t, e, "q"); blocked != nil {
			t.Fatalf("G1 must stay blocked behind its deferred head, got %q", blocked.Body)
		}
		// Retrieve + settle the deferred head -> G1 advances to g1b.
		got, err := e.ReceiveDeferred(ctx, "q", head.SeqNumber)
		if err != nil || len(got) != 1 {
			t.Fatalf("receive deferred: %v %+v", err, got)
		}
		if err := e.Complete(ctx, "q", got[0].SeqNumber, got[0].LockToken); err != nil {
			t.Fatal(err)
		}
		if next := recvOne(t, e, "q"); next == nil || string(next.Body) != "g1b" {
			t.Fatalf("after settling the deferred head, G1 should advance to g1b, got %+v", next)
		}
	})

	t.Run("strict_fifo: one deferred message stalls the whole queue", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderStrictFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("m1")})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("m2")})

		m1 := recvOne(t, e, "q")
		if m1 == nil || string(m1.Body) != "m1" {
			t.Fatalf("expected m1 first, got %+v", m1)
		}
		if err := e.Defer(ctx, "q", m1.SeqNumber, m1.LockToken); err != nil {
			t.Fatal(err)
		}
		// Whole queue stalls behind the single deferred message.
		if blocked := recvOne(t, e, "q"); blocked != nil {
			t.Fatalf("strict_fifo must stall the whole queue behind a deferred message, got %q", blocked.Body)
		}
		got, err := e.ReceiveDeferred(ctx, "q", m1.SeqNumber)
		if err != nil || len(got) != 1 {
			t.Fatalf("receive deferred: %v %+v", err, got)
		}
		if err := e.Complete(ctx, "q", got[0].SeqNumber, got[0].LockToken); err != nil {
			t.Fatal(err)
		}
		if m2 := recvOne(t, e, "q"); m2 == nil || string(m2.Body) != "m2" {
			t.Fatalf("after settling the deferred m1, m2 should be claimable, got %+v", m2)
		}
	})
}

// ─── lock expiry × ordering: head-of-line (MQLITE-56) ──────────────────────────

// FIFO must survive a consumer timeout. A locked head whose lock has EXPIRED but
// which the reaper has not yet resettled keeps blocking its group (strict_fifo:
// the whole queue): successors are never delivered ahead of it, and the expired
// head itself is redelivered first — in id order — once the reaper runs. Before
// MQLITE-56 the locked head-of-line probe carried `AND b.locked_until>?`, so in
// the ≤1s reaper window successors overtook the head (out-of-order delivery) and
// the group ran two messages in flight at once. SQS FIFO semantics: a group with
// an in-flight message stays blocked for the whole in-flight window, expired or
// not. Cost of the fix: a consumer timeout stalls the group ≤ one reaper
// interval; Abandon (explicit settle) still releases immediately.
func TestFIFOHoldsAcrossLockExpiry(t *testing.T) {
	ctx := context.Background()

	t.Run("group_fifo: expired head still blocks its group, others proceed", func(t *testing.T) {
		e, ms := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderGroupFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g1a"), GroupID: "G1"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g1b"), GroupID: "G1"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g2a"), GroupID: "G2"})

		head := recvOne(t, e, "q") // G1 head, locked for the default 30s
		if head == nil || string(head.Body) != "g1a" {
			t.Fatalf("expected g1a first, got %+v", head)
		}
		advance(ms, 31*time.Second) // lock expired; reaper has NOT run

		// The expired-but-unreaped head must still hold its group's line...
		if got := recvOne(t, e, "q"); got == nil || got.GroupID != "G2" {
			t.Fatalf("only G2 may proceed past G1's expired head, got %+v", got)
		}
		if blocked := recvOne(t, e, "q"); blocked != nil {
			t.Fatalf("g1b must not overtake G1's expired head, got %q", blocked.Body)
		}

		// ...until the reaper resettles it; then the HEAD is redelivered first.
		e.RunMaintenanceOnce(ctx)
		redelivered := recvOne(t, e, "q")
		if redelivered == nil || string(redelivered.Body) != "g1a" {
			t.Fatalf("expired head must be redelivered before its successors, got %+v", redelivered)
		}
		if redelivered.DeliveryCount != 2 {
			t.Fatalf("redelivery must bump delivery_count to 2, got %d", redelivered.DeliveryCount)
		}
		if err := e.Complete(ctx, "q", redelivered.SeqNumber, redelivered.LockToken); err != nil {
			t.Fatal(err)
		}
		if next := recvOne(t, e, "q"); next == nil || string(next.Body) != "g1b" {
			t.Fatalf("after the head settles, G1 advances to g1b, got %+v", next)
		}
	})

	t.Run("strict_fifo: expired head stalls the whole queue until reaped", func(t *testing.T) {
		e, ms := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderStrictFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("m1")})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("m2")})

		m1 := recvOne(t, e, "q")
		if m1 == nil || string(m1.Body) != "m1" {
			t.Fatalf("expected m1 first, got %+v", m1)
		}
		advance(ms, 31*time.Second) // lock expired; reaper has NOT run

		if blocked := recvOne(t, e, "q"); blocked != nil {
			t.Fatalf("m2 must not overtake the expired head, got %q", blocked.Body)
		}
		e.RunMaintenanceOnce(ctx)
		redelivered := recvOne(t, e, "q")
		if redelivered == nil || string(redelivered.Body) != "m1" {
			t.Fatalf("expired head must be redelivered first, got %+v", redelivered)
		}
		if err := e.Complete(ctx, "q", redelivered.SeqNumber, redelivered.LockToken); err != nil {
			t.Fatal(err)
		}
		if m2 := recvOne(t, e, "q"); m2 == nil || string(m2.Body) != "m2" {
			t.Fatalf("m2 follows once the head settles, got %+v", m2)
		}
	})
}

// TestAbandonDelayHoldsGroupOrder pins MQLITE-66: Abandon with delay_ms>0 used to requeue
// the head as 'active' with a future visible_at — invisible to the head-of-line probe
// (which covers deferred/scheduled/locked only) — so successors overtook the group head
// during the backoff. The fix parks a delayed-abandon head in 'scheduled' (probe-covered)
// until the scheduler re-activates it, mirroring what delayed sends already do.
func TestAbandonDelayHoldsGroupOrder(t *testing.T) {
	ctx := context.Background()

	t.Run("group_fifo: backing-off head holds its group, others proceed", func(t *testing.T) {
		e, ms := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderGroupFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g1a"), GroupID: "G1"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g1b"), GroupID: "G1"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("g2a"), GroupID: "G2"})

		head := recvOne(t, e, "q")
		if head == nil || string(head.Body) != "g1a" {
			t.Fatalf("expected g1a first, got %+v", head)
		}
		if err := e.Abandon(ctx, "q", head.SeqNumber, head.LockToken, 10_000); err != nil {
			t.Fatalf("abandon with delay: %v", err)
		}

		// During the backoff: G1 is frozen behind its parked head...
		if got := recvOne(t, e, "q"); got == nil || got.GroupID != "G2" {
			t.Fatalf("only G2 may proceed while G1's head backs off, got %+v", got)
		}
		if blocked := recvOne(t, e, "q"); blocked != nil {
			t.Fatalf("g1b must not overtake a backing-off head, got %q", blocked.Body)
		}

		// ...until the backoff lapses and the scheduler re-activates the head,
		// which is then redelivered BEFORE its successors.
		advance(ms, 11*time.Second)
		e.RunMaintenanceOnce(ctx)
		redelivered := recvOne(t, e, "q")
		if redelivered == nil || string(redelivered.Body) != "g1a" {
			t.Fatalf("the backing-off head must be redelivered before its successors, got %+v", redelivered)
		}
		if redelivered.DeliveryCount != 2 {
			t.Fatalf("redelivery must bump delivery_count to 2, got %d", redelivered.DeliveryCount)
		}
		if err := e.Complete(ctx, "q", redelivered.SeqNumber, redelivered.LockToken); err != nil {
			t.Fatal(err)
		}
		if next := recvOne(t, e, "q"); next == nil || string(next.Body) != "g1b" {
			t.Fatalf("after the head settles, G1 advances to g1b, got %+v", next)
		}
	})

	t.Run("strict_fifo: backing-off head stalls the whole queue", func(t *testing.T) {
		e, ms := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderStrictFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("m1")})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("m2")})

		m1 := recvOne(t, e, "q")
		if m1 == nil || string(m1.Body) != "m1" {
			t.Fatalf("expected m1 first, got %+v", m1)
		}
		if err := e.Abandon(ctx, "q", m1.SeqNumber, m1.LockToken, 10_000); err != nil {
			t.Fatalf("abandon with delay: %v", err)
		}
		if blocked := recvOne(t, e, "q"); blocked != nil {
			t.Fatalf("m2 must not overtake a backing-off head, got %q", blocked.Body)
		}
		advance(ms, 11*time.Second)
		e.RunMaintenanceOnce(ctx)
		redelivered := recvOne(t, e, "q")
		if redelivered == nil || string(redelivered.Body) != "m1" {
			t.Fatalf("the backing-off head must be redelivered first, got %+v", redelivered)
		}
		if err := e.Complete(ctx, "q", redelivered.SeqNumber, redelivered.LockToken); err != nil {
			t.Fatal(err)
		}
		if m2 := recvOne(t, e, "q"); m2 == nil || string(m2.Body) != "m2" {
			t.Fatalf("m2 follows once the head settles, got %+v", m2)
		}
	})

	t.Run("zero delay redelivers immediately, still in order", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderGroupFIFO})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("a"), GroupID: "G"})
		e.SendOne(ctx, "q", OutMessage{Body: []byte("b"), GroupID: "G"})

		head := recvOne(t, e, "q")
		if head == nil || string(head.Body) != "a" {
			t.Fatalf("expected a first, got %+v", head)
		}
		if err := e.Abandon(ctx, "q", head.SeqNumber, head.LockToken, 0); err != nil {
			t.Fatalf("abandon: %v", err)
		}
		again := recvOne(t, e, "q")
		if again == nil || string(again.Body) != "a" {
			t.Fatalf("zero-delay abandon must redeliver the head immediately, got %+v", again)
		}
	})

	t.Run("a backoff-parked message is not cancellable", func(t *testing.T) {
		e, ms := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{})

		// A genuine scheduled send is still cancellable (never delivered).
		sseq, err := e.Schedule(ctx, "q", OutMessage{Body: []byte("later")}, atomic.LoadInt64(ms)+60_000)
		if err != nil {
			t.Fatalf("schedule: %v", err)
		}
		if err := e.Cancel(ctx, "q", sseq); err != nil {
			t.Fatalf("a not-yet-delivered scheduled send must stay cancellable, got %v", err)
		}

		// A delayed-abandon backoff parks in 'scheduled' too, but it has been delivered
		// (delivery_count=1): Cancel must not silently remove it from the retry discipline.
		seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("x")})
		if err != nil {
			t.Fatal(err)
		}
		m := recvOne(t, e, "q")
		if m == nil {
			t.Fatal("expected the message")
		}
		if err := e.Abandon(ctx, "q", m.SeqNumber, m.LockToken, 60_000); err != nil {
			t.Fatalf("abandon with delay: %v", err)
		}
		if err := e.Cancel(ctx, "q", seq); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Cancel on a backoff-parked (already-delivered) message must be ErrNotFound, got %v", err)
		}
		// And it still comes back after the backoff — it was not lost.
		advance(ms, 61*time.Second)
		e.RunMaintenanceOnce(ctx)
		if back := recvOne(t, e, "q"); back == nil || string(back.Body) != "x" {
			t.Fatalf("the parked message must be redelivered after its backoff, got %+v", back)
		}
	})
}

// ─── claim time and TTL eligibility (MQLITE-108) ───────────────────────────────

// Hold the sole connection until the public call is observably queued for it.
// Unlike a fixed sleep, WaitCount proves the admission wait actually happened.
func claimAfterWriterWait(t *testing.T, e *Engine, advanceClock func(), receive func() ([]*Message, error)) []*Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held, err := e.db.sql.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	before := e.db.sql.Stats().WaitCount
	type result struct {
		msgs []*Message
		err  error
	}
	done := make(chan result, 1)
	go func() {
		msgs, err := receive()
		done <- result{msgs, err}
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for e.db.sql.Stats().WaitCount == before {
		select {
		case r := <-done:
			t.Fatalf("claim returned without waiting for the writer: %+v", r)
		case <-ctx.Done():
			t.Fatal("claim never waited for the writer")
		case <-ticker.C:
		}
	}
	advanceClock()
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.msgs
	case <-ctx.Done():
		t.Fatal("claim never finished after releasing the writer")
		return nil
	}
}

func TestClaimTimeAfterWriterAdmission(t *testing.T) {
	for _, ordering := range []OrderingMode{OrderStandard, OrderGroupFIFO, OrderStrictFIFO} {
		for _, path := range []string{"plain", "attempt", "plain-delete", "attempt-delete", "deferred"} {
			for _, timing := range []struct {
				name    string
				ttl, ms int64
				want    int
			}{
				{"lease", 0, 2_000, 1},
				{"before-ttl", 1_000, 999, 1},
				{"at-ttl", 1_000, 1_000, 0},
				{"after-ttl", 1_000, 2_000, 0},
			} {
				t.Run(string(ordering)+"/"+path+"/"+timing.name, func(t *testing.T) {
					eachLocalStore(t, func(t *testing.T, dsn string) {
						ctx := context.Background()
						var now atomic.Int64
						now.Store(100_000)
						e, err := Open(ctx, Options{DB: dsn, Now: now.Load, DisableBackground: true})
						if err != nil {
							t.Fatal(err)
						}
						defer e.Close()
						mustQueue(t, e, "q", QueueConfig{Ordering: ordering, LockDurationMs: 1_000})
						seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("kept"), GroupID: "g", TTLMs: timing.ttl})
						if err != nil {
							t.Fatal(err)
						}
						// Warm the cache before occupying the writer, so metadata lookup cannot
						// accidentally hide a timestamp sampled before the claim's own wait.
						if _, err := e.loadQueue(ctx, "q"); err != nil {
							t.Fatal(err)
						}
						opts := ReceiveOptions{MaxMessages: 1}
						if path == "attempt" || path == "attempt-delete" {
							opts.AttemptID = "admission"
						}
						if path == "plain-delete" || path == "attempt-delete" {
							opts.Mode = ReceiveAndDelete
						}
						receive := func() ([]*Message, error) { return e.Receive(ctx, "q", opts) }
						wantDelivery := 1
						if path == "deferred" {
							m := recvOne(t, e, "q")
							if err := e.Defer(ctx, "q", seq, m.LockToken); err != nil {
								t.Fatal(err)
							}
							receive = func() ([]*Message, error) { return e.ReceiveDeferred(ctx, "q", seq) }
							wantDelivery = 2
						}
						msgs := claimAfterWriterWait(t, e, func() { now.Add(timing.ms) }, receive)
						if len(msgs) != timing.want {
							t.Fatalf("received %d messages, want %d", len(msgs), timing.want)
						}
						if timing.want == 0 {
							stats, err := e.Stats(ctx, "q")
							if err != nil || stats.Locked != 0 || stats.Total != 1 {
								t.Fatalf("expired message must not be claimed/deleted: %+v, %v", stats, err)
							}
							return
						}
						m := msgs[0]
						if m.SeqNumber != seq || string(m.Body) != "kept" || m.DeliveryCount != wantDelivery {
							t.Fatalf("wrong identity/delivery: %+v", m)
						}
						if opts.Mode == ReceiveAndDelete {
							if m.LockToken != "" || m.LockedUntilMs != 0 {
								t.Fatalf("receive-delete returned a lease: %+v", m)
							}
						} else if m.LockedUntilMs != now.Load()+1_000 {
							t.Fatalf("lease starts before writer admission: until=%d now=%d", m.LockedUntilMs, now.Load())
						}
						if opts.Mode != ReceiveAndDelete {
							e.RunMaintenanceOnce(ctx)
							if err := e.Complete(ctx, "q", seq, m.LockToken); err != nil {
								t.Fatalf("fresh claim lost its lease: %v", err)
							}
						}
					})
				})
			}
		}
	}
}

func TestClaimBatchUsesEachItemsTime(t *testing.T) {
	for _, path := range []string{"plain", "attempt", "deferred"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			e, clock := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{LockDurationMs: 30_000})
			seqs, err := e.Send(ctx, "q", OutMessage{Body: []byte("a")}, OutMessage{Body: []byte("b")}, OutMessage{Body: []byte("c")})
			if err != nil {
				t.Fatal(err)
			}
			if path == "deferred" {
				for range seqs {
					m := recvOne(t, e, "q")
					if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
						t.Fatal(err)
					}
				}
			}
			// Time passes between statements, even with no other writer in the pool.
			e.now = func() int64 { return atomic.AddInt64(clock, 100) }
			opts := ReceiveOptions{MaxMessages: 3}
			if path == "attempt" {
				opts.AttemptID = "batch"
			}
			var msgs []*Message
			if path == "deferred" {
				msgs, err = e.ReceiveDeferred(ctx, "q", seqs...)
			} else {
				msgs, err = e.Receive(ctx, "q", opts)
			}
			if err != nil || len(msgs) != 3 {
				t.Fatalf("batch: %d messages, %v", len(msgs), err)
			}
			for i, m := range msgs {
				if m.SeqNumber != seqs[i] || (i > 0 && m.LockedUntilMs <= msgs[i-1].LockedUntilMs) {
					t.Fatalf("item %d reused an earlier claim's time: %+v", i, msgs)
				}
			}
			if path == "attempt" {
				var created, expires int64
				if err := e.db.queryRowScan(ctx, []any{&created, &expires},
					`SELECT created_at, expires_at FROM receive_attempts WHERE queue='q' AND attempt_id='batch'`); err != nil {
					t.Fatal(err)
				}
				if created < msgs[2].LockedUntilMs-30_000 || expires < created+recvAttemptTTLFloorMs {
					t.Fatalf("attempt lifetime predates its final claim: created=%d expires=%d", created, expires)
				}
			}
		})
	}
}

func TestReceiveAttemptExpiryAfterWriterWait(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("old")}); err != nil {
		t.Fatal(err)
	}
	opts := ReceiveOptions{AttemptID: "expiry"}
	first, err := e.Receive(ctx, "q", opts)
	if err != nil || len(first) != 1 {
		t.Fatalf("initial claim: %v, %v", first, err)
	}
	if err := e.Complete(ctx, "q", first[0].SeqNumber, first[0].LockToken); err != nil {
		t.Fatal(err)
	}
	seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("new")})
	if err != nil {
		t.Fatal(err)
	}
	msgs := claimAfterWriterWait(t, e, func() { advance(clock, 5*time.Minute) },
		func() ([]*Message, error) { return e.Receive(ctx, "q", opts) })
	if len(msgs) != 1 || msgs[0].SeqNumber != seq || string(msgs[0].Body) != "new" {
		t.Fatalf("expired attempt replayed after writer wait: %+v", msgs)
	}
}

func TestReceiveAttemptUsesOneExpiryInstantForGuardAndReplay(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	seqs, err := e.Send(ctx, "q", OutMessage{Body: []byte("replay")}, OutMessage{Body: []byte("untouched")})
	if err != nil {
		t.Fatal(err)
	}
	const attemptID = "boundary"
	first, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(first) != 1 || first[0].SeqNumber != seqs[0] {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	q, err := e.loadQueue(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	boundary := atomic.LoadInt64(clock) + 2
	if _, err := e.db.exec(ctx,
		`UPDATE receive_attempts SET expires_at=? WHERE queue='q' AND attempt_id=?`, boundary, attemptID); err != nil {
		t.Fatal(err)
	}
	// The first claim instant is boundary-1, so its UPDATE sees a live attempt.
	// Queue classification advances to boundary. Reusing that later instant for
	// lookup would miss the record and return an empty batch.
	tick := boundary - 2
	e.now = func() int64 { return atomic.AddInt64(&tick, 1) }
	replay, err := e.claimRound(ctx, q, 1, PeekLock, attemptID)
	if err != nil || len(replay) != 1 || replay[0].SeqNumber != first[0].SeqNumber || replay[0].LockToken != first[0].LockToken {
		t.Fatalf("boundary replay=%+v, %v; want original %+v", replay, err, first)
	}
	if tick < boundary {
		t.Fatalf("test did not cross attempt expiry: clock=%d boundary=%d", tick, boundary)
	}
	var state string
	var deliveries int
	if err := e.db.queryRowScan(ctx, []any{&state, &deliveries},
		`SELECT state,delivery_count FROM messages WHERE id=?`, seqs[1]); err != nil {
		t.Fatal(err)
	}
	if state != string(StateActive) || deliveries != 0 {
		t.Fatalf("replay claimed the next message: state=%s delivery_count=%d", state, deliveries)
	}
}

func TestReceiveAttemptDoesNotReplayStaleLeaseAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "restart-attempt.db")
	e1, _ := testEngineAt(t, path)
	mustQueue(t, e1, "q", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 10})
	seq, err := e1.SendOne(ctx, "q", OutMessage{Body: []byte("survives")})
	if err != nil {
		t.Fatal(err)
	}
	const attemptID = "before-restart"
	first, err := e1.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(first) != 1 || first[0].SeqNumber != seq {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	oldToken := first[0].LockToken
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}

	e2, _ := testEngineAt(t, path)
	recovered, err := e2.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(recovered) != 1 || recovered[0].SeqNumber != seq {
		t.Fatalf("receive after restart=%+v, %v", recovered, err)
	}
	if recovered[0].LockToken == "" || recovered[0].LockToken == oldToken || recovered[0].DeliveryCount != 2 {
		t.Fatalf("restart replayed stale lease instead of reclaiming: before=%+v after=%+v", first[0], recovered[0])
	}
	if err := e2.Complete(ctx, "q", seq, recovered[0].LockToken); err != nil {
		t.Fatalf("recovered lease cannot settle: %v", err)
	}
}

func TestReceiveAttemptBatchDoesNotReplayStaleLeasesAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "restart-attempt-batch.db")
	e1, _ := testEngineAt(t, path)
	mustQueue(t, e1, "q", QueueConfig{MaxDeliveryCount: 10})
	seqs, err := e1.Send(ctx, "q",
		OutMessage{Body: []byte("a")},
		OutMessage{Body: []byte("b")},
		OutMessage{Body: []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	const attemptID = "before-restart-batch"
	first, err := e1.Receive(ctx, "q", ReceiveOptions{MaxMessages: 3, AttemptID: attemptID})
	if err != nil || len(first) != 3 {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	oldTokens := make(map[int64]string, len(first))
	for _, msg := range first {
		oldTokens[msg.SeqNumber] = msg.LockToken
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}

	e2, _ := testEngineAt(t, path)
	recovered, err := e2.Receive(ctx, "q", ReceiveOptions{MaxMessages: 3, AttemptID: attemptID})
	if err != nil || len(recovered) != 3 {
		t.Fatalf("receive after restart=%+v, %v", recovered, err)
	}
	for i, msg := range recovered {
		if msg.SeqNumber != seqs[i] || msg.LockToken == "" || msg.LockToken == oldTokens[msg.SeqNumber] || msg.DeliveryCount != 2 {
			t.Fatalf("message %d did not get a valid recovered lease: %+v", i, msg)
		}
		if err := e2.Complete(ctx, "q", msg.SeqNumber, msg.LockToken); err != nil {
			t.Fatalf("complete recovered message %d: %v", i, err)
		}
	}
}

func TestReceiveAttemptDoesNotReplayDeadLetteredLeaseAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "restart-final-attempt.db")
	e1, _ := testEngineAt(t, path)
	mustQueue(t, e1, "q", QueueConfig{MaxDeliveryCount: 1})
	if _, err := e1.SendOne(ctx, "q", OutMessage{Body: []byte("final")}); err != nil {
		t.Fatal(err)
	}
	const attemptID = "final-attempt"
	first, err := e1.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(first) != 1 || first[0].DeliveryCount != 1 {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}

	e2, _ := testEngineAt(t, path)
	replay, err := e2.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil {
		t.Fatal(err)
	}
	if len(replay) != 0 {
		t.Fatalf("restart replayed a delivery already moved to the DLQ: %+v", replay)
	}
	dead, err := e2.Peek(ctx, "q", PeekOptions{State: StateDeadLettered})
	if err != nil || len(dead) != 1 || string(dead[0].Body) != "final" {
		t.Fatalf("dead-letter recovery=%+v, %v", dead, err)
	}
}

func TestReceiveAndDeleteAttemptStillReplaysAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "restart-delete-attempt.db")
	e1, _ := testEngineAt(t, path)
	mustQueue(t, e1, "q", QueueConfig{})
	seq, err := e1.SendOne(ctx, "q", OutMessage{Body: []byte("deleted-but-replayable")})
	if err != nil {
		t.Fatal(err)
	}
	const attemptID = "delete-attempt"
	first, err := e1.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: attemptID})
	if err != nil || len(first) != 1 || first[0].SeqNumber != seq || first[0].LockToken != "" {
		t.Fatalf("initial receive-and-delete=%+v, %v", first, err)
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}

	e2, _ := testEngineAt(t, path)
	replay, err := e2.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: attemptID})
	if err != nil || len(replay) != 1 || replay[0].SeqNumber != seq || replay[0].LockToken != "" ||
		string(replay[0].Body) != "deleted-but-replayable" {
		t.Fatalf("receive-and-delete attempt was not replayed after restart: %+v, %v", replay, err)
	}
}

func TestReceiveAttemptDoesNotReplayExpiredLease(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 1_000, MaxDeliveryCount: 10})
	seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("expired")})
	if err != nil {
		t.Fatal(err)
	}
	const attemptID = "expired-attempt"
	first, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(first) != 1 {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	advance(clock, 2*time.Second)
	e.RunMaintenanceOnce(ctx)

	reclaimed, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(reclaimed) != 1 || reclaimed[0].SeqNumber != seq {
		t.Fatalf("receive after lease expiry=%+v, %v", reclaimed, err)
	}
	if reclaimed[0].LockToken == first[0].LockToken || reclaimed[0].DeliveryCount != 2 {
		t.Fatalf("expired attempt replayed stale lease: before=%+v after=%+v", first[0], reclaimed[0])
	}
}

func TestReceiveAttemptRejectsModeMismatchWithoutDestroyingReplay(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name      string
		stored    ReceiveMode
		mismatch  ReceiveMode
		wantToken bool
	}{
		{name: "peek-lock then receive-and-delete", stored: PeekLock, mismatch: ReceiveAndDelete, wantToken: true},
		{name: "receive-and-delete then peek-lock", stored: ReceiveAndDelete, mismatch: PeekLock},
	} {
		t.Run(test.name, func(t *testing.T) {
			e, _ := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{})
			seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte(test.name)})
			if err != nil {
				t.Fatal(err)
			}
			const attemptID = "mode-bound"
			first, err := e.Receive(ctx, "q", ReceiveOptions{Mode: test.stored, AttemptID: attemptID})
			if err != nil || len(first) != 1 || first[0].SeqNumber != seq || (first[0].LockToken != "") != test.wantToken {
				t.Fatalf("initial receive=%+v, %v", first, err)
			}
			if _, err := e.Receive(ctx, "q", ReceiveOptions{Mode: test.mismatch, AttemptID: attemptID}); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("mode mismatch error=%v, want ErrInvalidArgument", err)
			}
			replay, err := e.Receive(ctx, "q", ReceiveOptions{Mode: test.stored, AttemptID: attemptID})
			if err != nil || len(replay) != 1 || replay[0].SeqNumber != seq ||
				replay[0].LockToken != first[0].LockToken || string(replay[0].Body) != test.name {
				t.Fatalf("original replay was changed by mode mismatch: first=%+v replay=%+v err=%v", first, replay, err)
			}
		})
	}
}

func TestReceiveRejectsUnknownModeWithoutMutation(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("untouched")}); err != nil {
		t.Fatal(err)
	}
	for _, attemptID := range []string{"", "unknown-mode"} {
		if _, err := e.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveMode(2), AttemptID: attemptID}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("unknown receive mode with attempt %q error=%v, want ErrInvalidArgument", attemptID, err)
		}
	}
	stats, err := e.Stats(ctx, "q")
	if err != nil || stats.Active != 1 || stats.Locked != 0 || stats.Total != 1 {
		t.Fatalf("unknown mode mutated the queue: %+v, %v", stats, err)
	}
}

func TestEmptyReceiveAttemptDoesNotBindMode(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	const attemptID = "empty-attempt"
	if msgs, err := e.Receive(ctx, "q", ReceiveOptions{Mode: PeekLock, AttemptID: attemptID}); err != nil || len(msgs) != 0 {
		t.Fatalf("empty peek-lock receive=%+v, %v", msgs, err)
	}
	if msgs, err := e.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: attemptID}); err != nil || len(msgs) != 0 {
		t.Fatalf("empty receive-and-delete after mode switch=%+v, %v", msgs, err)
	}
}

func TestExpiredReceiveAttemptDoesNotBindMode(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("deleted")}); err != nil {
		t.Fatal(err)
	}
	const attemptID = "expired-mode-binding"
	first, err := e.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: attemptID})
	if err != nil || len(first) != 1 {
		t.Fatalf("initial receive-and-delete=%+v, %v", first, err)
	}
	advance(clock, 5*time.Minute)
	if msgs, err := e.Receive(ctx, "q", ReceiveOptions{Mode: PeekLock, AttemptID: attemptID}); err != nil || len(msgs) != 0 {
		t.Fatalf("expired attempt still bound its old mode: %+v, %v", msgs, err)
	}
}

func TestReceiveAttemptInvalidatesWholePartiallySettledBatch(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	seqs, err := e.Send(ctx, "q", OutMessage{Body: []byte("done")}, OutMessage{Body: []byte("still-owned")})
	if err != nil {
		t.Fatal(err)
	}
	const attemptID = "partial-batch"
	first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 2, AttemptID: attemptID})
	if err != nil || len(first) != 2 {
		t.Fatalf("initial batch=%+v, %v", first, err)
	}
	// Keep the first cached lease valid and invalidate only the later item. This
	// catches an implementation that checks just the first row instead of the whole batch.
	if err := e.Complete(ctx, "q", first[1].SeqNumber, first[1].LockToken); err != nil {
		t.Fatal(err)
	}

	replay, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 2, AttemptID: attemptID})
	if err != nil || len(replay) != 0 {
		t.Fatalf("partially settled attempt replayed a mixed-ownership batch: %+v, %v", replay, err)
	}
	// Invalidating the replay cache must not revoke a lease from the response the
	// caller already observed: that handler may still be processing this message.
	if err := e.Complete(ctx, "q", seqs[0], first[0].LockToken); err != nil {
		t.Fatalf("invalidating the attempt released its remaining valid lock: %v", err)
	}
}

func TestReceiveAttemptReplaysMaximumBatch(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	input := make([]OutMessage, 256)
	for i := range input {
		input[i] = OutMessage{Body: []byte(fmt.Sprintf("message-%03d", i))}
	}
	if _, err := e.Send(ctx, "q", input...); err != nil {
		t.Fatal(err)
	}
	const attemptID = "maximum-batch"
	first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 256, AttemptID: attemptID})
	if err != nil || len(first) != 256 {
		t.Fatalf("initial maximum batch=%d, %v", len(first), err)
	}
	replay, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 256, AttemptID: attemptID})
	if err != nil || len(replay) != len(first) {
		t.Fatalf("maximum replay batch=%d, %v", len(replay), err)
	}
	for i := range first {
		if replay[i].SeqNumber != first[i].SeqNumber || replay[i].LockToken != first[i].LockToken ||
			replay[i].DeliveryCount != first[i].DeliveryCount {
			t.Fatalf("maximum replay item %d changed ownership: first=%+v replay=%+v", i, first[i], replay[i])
		}
	}
}

func TestPeekLockAttemptStoresCompactRoster(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	body := []byte(strings.Repeat("payload-", 512))
	if _, err := e.SendOne(ctx, "q", OutMessage{
		Body: body, MessageID: "message-id", GroupID: "group-id",
		CorrelationID: "correlation-id", ReplyTo: "reply-address",
		Subject: "subject", ContentType: "application/octet-stream",
		Properties: map[string]string{"tenant": "acme", "trace": "trace-id"},
	}); err != nil {
		t.Fatal(err)
	}
	const attemptID = "compact-peek-lock"
	first, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(first) != 1 {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	var blob string
	if err := e.db.queryRowScan(ctx, []any{&blob},
		`SELECT response FROM receive_attempts WHERE queue=? AND attempt_id=?`, "q", attemptID); err != nil {
		t.Fatal(err)
	}
	if len(blob) >= len(body)/4 {
		t.Fatalf("compact attempt bytes=%d for %d-byte body; response still appears to contain the body", len(blob), len(body))
	}
	var stored storedReceiveAttempt
	if err := json.Unmarshal([]byte(blob), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Version != receiveAttemptFormatVersion || stored.Mode != PeekLock || len(stored.Leases) != 1 || len(stored.Messages) != 0 {
		t.Fatalf("stored attempt=%+v", stored)
	}
	if lease := stored.Leases[0]; lease.SeqNumber != first[0].SeqNumber || lease.LockToken != first[0].LockToken ||
		lease.LockedUntilMs != first[0].LockedUntilMs {
		t.Fatalf("stored lease=%+v, want message=%+v", lease, first[0])
	}
	replay, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("compact replay=%+v, %v; want %+v", replay, err, first)
	}
}

func TestPeekLockAttemptReplayKeepsOriginalDeadlineAfterRenew(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 30_000})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("renewed")}); err != nil {
		t.Fatal(err)
	}
	const attemptID = "renewed-compact-replay"
	first, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(first) != 1 {
		t.Fatalf("initial receive=%+v, %v", first, err)
	}
	originalDeadline := first[0].LockedUntilMs
	advance(clock, time.Second)
	if err := e.Renew(ctx, "q", first[0].SeqNumber, first[0].LockToken); err != nil {
		t.Fatal(err)
	}
	var currentDeadline int64
	if err := e.db.queryRowScan(ctx, []any{&currentDeadline},
		`SELECT locked_until FROM messages WHERE queue=? AND id=?`, "q", first[0].SeqNumber); err != nil {
		t.Fatal(err)
	}
	if currentDeadline <= originalDeadline {
		t.Fatalf("renewed deadline=%d, want later than original %d", currentDeadline, originalDeadline)
	}
	replay, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: attemptID})
	if err != nil || len(replay) != 1 {
		t.Fatalf("replay=%+v, %v", replay, err)
	}
	if replay[0].LockedUntilMs != originalDeadline {
		t.Fatalf("replay deadline=%d, want original response deadline %d", replay[0].LockedUntilMs, originalDeadline)
	}
}

func TestReceiveAndDeleteAttemptKeepsBodyAndExistingReplayWindow(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 60 * 60 * 1000})
	body := []byte("deleted response must remain replayable")
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: body}); err != nil {
		t.Fatal(err)
	}
	const attemptID = "delete-snapshot"
	first, err := e.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: attemptID})
	if err != nil || len(first) != 1 {
		t.Fatalf("initial receive-and-delete=%+v, %v", first, err)
	}
	var blob string
	var created, expires int64
	if err := e.db.queryRowScan(ctx, []any{&blob, &created, &expires},
		`SELECT response,created_at,expires_at FROM receive_attempts WHERE queue=? AND attempt_id=?`, "q", attemptID); err != nil {
		t.Fatal(err)
	}
	var stored storedReceiveAttempt
	if err := json.Unmarshal([]byte(blob), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Mode != ReceiveAndDelete || len(stored.Messages) != 1 || len(stored.Leases) != 0 ||
		!reflect.DeepEqual(stored.Messages, first) {
		t.Fatalf("stored receive-and-delete attempt=%+v, want %+v", stored, first)
	}
	if got, want := expires-created, int64(60*time.Minute/time.Millisecond); got != want {
		t.Fatalf("receive-and-delete attempt TTL=%dms, want existing %dms queue-scoped window", got, want)
	}
}

func TestReceiveAttemptReadsLegacyFullResponseFormat(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	legacy := []*Message{{SeqNumber: 41, Body: []byte("pre-upgrade deleted response"), DeliveryCount: 1}}
	blob, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	now := e.now()
	if _, err := e.db.exec(ctx, `INSERT INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
		VALUES(?,?,?,?,?)`, "q", "legacy-delete", string(blob), now, now+recvAttemptTTLFloorMs); err != nil {
		t.Fatal(err)
	}
	replay, err := e.Receive(ctx, "q", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: "legacy-delete"})
	if err != nil || !reflect.DeepEqual(replay, legacy) {
		t.Fatalf("legacy replay=%+v, %v; want %+v", replay, err, legacy)
	}
}

func TestPeekLockAttemptReadsLegacyFullResponseFormat(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{
		Body:       []byte("pre-upgrade leased response"),
		Properties: map[string]string{"source": "legacy"},
	}); err != nil {
		t.Fatal(err)
	}
	legacy, err := e.Receive(ctx, "q", ReceiveOptions{})
	if err != nil || len(legacy) != 1 {
		t.Fatalf("initial receive=%+v, %v", legacy, err)
	}
	blob, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	now := e.now()
	if _, err := e.db.exec(ctx, `INSERT INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
		VALUES(?,?,?,?,?)`, "q", "legacy-peek-lock", string(blob), now, now+recvAttemptTTLFloorMs); err != nil {
		t.Fatal(err)
	}
	replay, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: "legacy-peek-lock"})
	if err != nil || !reflect.DeepEqual(replay, legacy) {
		t.Fatalf("legacy replay=%+v, %v; want %+v", replay, err, legacy)
	}
}

func TestReceiveAttemptRejectsUnknownCompactVersionWithoutClaiming(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("must remain active")}); err != nil {
		t.Fatal(err)
	}
	stored := storedReceiveAttempt{
		Version: receiveAttemptFormatVersion + 1,
		Mode:    PeekLock,
		Leases: []storedReceiveLease{{
			SeqNumber: 1, LockToken: "future-token", LockedUntilMs: e.now() + 30_000,
		}},
	}
	blob, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	now := e.now()
	if _, err := e.db.exec(ctx, `INSERT INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
		VALUES(?,?,?,?,?)`, "q", "future-version", string(blob), now, now+recvAttemptTTLFloorMs); err != nil {
		t.Fatal(err)
	}
	msgs, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: "future-version"})
	if err == nil || !strings.Contains(err.Error(), "unsupported stored receive attempt version") {
		t.Fatalf("Receive messages=%+v error=%v, want unsupported-version failure", msgs, err)
	}
	stats, err := e.Stats(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if stats.Active != 1 || stats.Locked != 0 || stats.DeadLettered != 0 {
		t.Fatalf("unknown attempt version changed queue state: %+v", stats)
	}
	var attempts int
	if err := e.db.queryRowScan(ctx, []any{&attempts},
		`SELECT COUNT(*) FROM receive_attempts WHERE queue=? AND attempt_id=?`, "q", "future-version"); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("unknown-version attempt rows=%d, want record retained for safe expiry", attempts)
	}
}

func TestClaimRefreshesStaleCachedConfiguration(t *testing.T) {
	t.Run("lease", func(t *testing.T) {
		ctx := context.Background()
		e, _ := testEngine(t)
		const currentLease = 9_000
		mustQueue(t, e, "q", QueueConfig{LockDurationMs: currentLease})
		seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("lease")})
		if err != nil {
			t.Fatal(err)
		}
		current, err := e.loadQueue(ctx, "q")
		if err != nil {
			t.Fatal(err)
		}
		stale := current
		stale.lockDurationMs = 1_000
		msgs, err := e.claimRound(ctx, stale, 1, PeekLock, "")
		if err != nil || len(msgs) != 1 || msgs[0].SeqNumber != seq {
			t.Fatalf("claim=%+v, %v", msgs, err)
		}
		if got := msgs[0].LockedUntilMs - e.now(); got != currentLease {
			t.Fatalf("lease=%dms, want refreshed %dms", got, currentLease)
		}
	})

	t.Run("strict_fifo", func(t *testing.T) {
		ctx := context.Background()
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{Ordering: OrderStrictFIFO})
		seqs, err := e.Send(ctx, "q",
			OutMessage{Body: []byte("head"), GroupID: "a"},
			OutMessage{Body: []byte("blocked"), GroupID: "b"})
		if err != nil {
			t.Fatal(err)
		}
		head := recvOne(t, e, "q")
		if head.SeqNumber != seqs[0] {
			t.Fatalf("head=%d, want %d", head.SeqNumber, seqs[0])
		}
		current, err := e.loadQueue(ctx, "q")
		if err != nil {
			t.Fatal(err)
		}
		stale := current
		stale.ordering = OrderStandard
		msgs, err := e.claimRound(ctx, stale, 1, PeekLock, "")
		if err != nil || len(msgs) != 0 {
			t.Fatalf("stale standard config bypassed strict head: %+v, %v", msgs, err)
		}
		var state string
		var deliveries int
		if err := e.db.queryRowScan(ctx, []any{&state, &deliveries},
			`SELECT state,delivery_count FROM messages WHERE id=?`, seqs[1]); err != nil {
			t.Fatal(err)
		}
		if state != string(StateActive) || deliveries != 0 {
			t.Fatalf("blocked message changed: state=%s delivery_count=%d", state, deliveries)
		}
	})
}

func TestClaimBatchTTLBetweenItems(t *testing.T) {
	for _, path := range []string{"plain", "attempt", "deferred"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			e, clock := testEngine(t)
			const lease = 30_000
			mustQueue(t, e, "q", QueueConfig{LockDurationMs: lease})
			seqs, err := e.Send(ctx, "q", OutMessage{Body: []byte("first")},
				OutMessage{Body: []byte("expires-next"), TTLMs: lease}, OutMessage{Body: []byte("last")})
			if err != nil {
				t.Fatal(err)
			}
			wantState, wantUnclaimedDelivery := StateActive, 0
			if path == "deferred" {
				for range seqs {
					m := recvOne(t, e, "q")
					if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
						t.Fatal(err)
					}
				}
				wantState, wantUnclaimedDelivery = StateDeferred, 1
			}
			// Arm the second item's expiry relative to the FIRST actual claim. This avoids
			// depending on how many bookkeeping clock reads precede it (attempt lookup, etc.).
			// The next clock read reaches the exact TTL boundary; a stale batch time admits it.
			if _, err := e.db.exec(ctx, fmt.Sprintf(`CREATE TRIGGER expire_next_claim
				AFTER UPDATE OF state ON messages WHEN NEW.id=%d AND NEW.state='locked'
				BEGIN UPDATE messages SET expires_at=NEW.locked_until-%d+100 WHERE id=%d; END`,
				seqs[0], lease, seqs[1])); err != nil {
				t.Fatal(err)
			}
			e.now = func() int64 { return atomic.AddInt64(clock, 100) }
			opts := ReceiveOptions{MaxMessages: 3}
			if path == "attempt" {
				opts.AttemptID = "batch-ttl"
			}
			var msgs []*Message
			if path == "deferred" {
				msgs, err = e.ReceiveDeferred(ctx, "q", seqs...)
			} else {
				msgs, err = e.Receive(ctx, "q", opts)
			}
			if err != nil || len(msgs) != 2 || msgs[0].SeqNumber != seqs[0] || msgs[1].SeqNumber != seqs[2] {
				t.Fatalf("batch must skip only the expired middle item: %+v, %v", msgs, err)
			}
			peek, err := e.Peek(ctx, "q", PeekOptions{FromSeq: seqs[1], Max: 1})
			if err != nil || len(peek) != 1 {
				t.Fatalf("expired item disappeared: %+v, %v", peek, err)
			}
			p := peek[0]
			if p.SeqNumber != seqs[1] || string(p.Body) != "expires-next" || p.State != wantState ||
				p.DeliveryCount != wantUnclaimedDelivery || p.LockedUntilMs != 0 ||
				p.ExpiresAtMs != msgs[0].LockedUntilMs-lease+100 {
				t.Fatalf("expired item must remain unclaimed with its identity and delivery count intact: %+v", p)
			}
			for _, m := range msgs {
				if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatalf("valid batch member cannot settle: %v", err)
				}
			}
			stats, err := e.Stats(ctx, "q")
			if err != nil || stats.Total != 1 || stats.Locked != 0 {
				t.Fatalf("only the skipped expired item must remain: %+v, %v", stats, err)
			}
		})
	}
}

func TestReceiveDeferredMixedItemsAndCommittedPrefix(t *testing.T) {
	for _, failSecond := range []bool{false, true} {
		name := "mixed"
		if failSecond {
			name = "failure-prefix"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			e, clock := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{LockDurationMs: 30_000})
			bodies := []string{"first", "expired", "second", "tail"}
			seqs, err := e.Send(ctx, "q", OutMessage{Body: []byte(bodies[0])},
				OutMessage{Body: []byte(bodies[1]), TTLMs: 1},
				OutMessage{Body: []byte(bodies[2])}, OutMessage{Body: []byte(bodies[3])})
			if err != nil {
				t.Fatal(err)
			}
			for range seqs {
				m := recvOne(t, e, "q")
				if err := e.Defer(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
			}
			advance(clock, time.Millisecond)
			if failSecond {
				if _, err := e.db.exec(ctx, fmt.Sprintf(`CREATE TRIGGER reject_second_claim
					BEFORE UPDATE OF state ON messages WHEN NEW.id=%d AND NEW.state='locked'
					BEGIN SELECT RAISE(ABORT, 'injected deferred claim failure'); END`, seqs[2])); err != nil {
					t.Fatal(err)
				}
			}
			// Missing, expired, and already-claimed duplicate identities are skipped. A later
			// SQL failure returns the earlier committed item, and must not touch the suffix.
			msgs, err := e.ReceiveDeferred(ctx, "q", 0, seqs[1], seqs[0], seqs[0], seqs[2], seqs[3])
			wantSeqs := []int64{seqs[0], seqs[2], seqs[3]}
			if failSecond {
				wantSeqs = wantSeqs[:1]
				if err == nil || !strings.Contains(err.Error(), "injected deferred claim failure") {
					t.Fatalf("want the injected second-item failure, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if len(msgs) != len(wantSeqs) {
				t.Fatalf("returned %d messages, want committed prefix %v", len(msgs), wantSeqs)
			}
			claimed := make(map[int64]bool)
			for i, m := range msgs {
				if m.SeqNumber != wantSeqs[i] || m.DeliveryCount != 2 || m.LockToken == "" {
					t.Fatalf("wrong committed prefix item %d: %+v", i, m)
				}
				claimed[m.SeqNumber] = true
			}
			peek, err := e.Peek(ctx, "q", PeekOptions{Max: len(seqs) + 1})
			if err != nil || len(peek) != len(seqs) {
				t.Fatalf("persisted set changed: %+v, %v", peek, err)
			}
			for i, p := range peek {
				wantState, wantDelivery := StateDeferred, 1
				var wantUntil int64
				if claimed[seqs[i]] {
					wantState, wantDelivery = StateLocked, 2
					wantUntil = atomic.LoadInt64(clock) + 30_000
				}
				if p.SeqNumber != seqs[i] || string(p.Body) != bodies[i] || p.State != wantState ||
					p.DeliveryCount != wantDelivery || p.LockedUntilMs != wantUntil {
					t.Fatalf("persisted item %d: %+v; want state=%s delivery_count=%d locked_until=%d",
						i, p, wantState, wantDelivery, wantUntil)
				}
			}
			for _, m := range msgs {
				if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
					t.Fatalf("returned prefix was not committed: %v", err)
				}
			}
			if failSecond {
				if _, err := e.db.exec(ctx, `DROP TRIGGER reject_second_claim`); err != nil {
					t.Fatal(err)
				}
				retry, err := e.ReceiveDeferred(ctx, "q", seqs[2], seqs[3])
				if err != nil || len(retry) != 2 || retry[0].SeqNumber != seqs[2] || retry[1].SeqNumber != seqs[3] ||
					retry[0].DeliveryCount != 2 || retry[1].DeliveryCount != 2 {
					t.Fatalf("failed item and untouched suffix must remain receivable: %+v, %v", retry, err)
				}
				for _, m := range retry {
					if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
						t.Fatalf("retry after an item failure cannot settle: %v", err)
					}
				}
			}
			stats, err := e.Stats(ctx, "q")
			if err != nil || stats.Total != 1 || stats.Deferred != 1 || stats.Locked != 0 {
				t.Fatalf("only the skipped expired item must remain: %+v, %v", stats, err)
			}
		})
	}
}

// ─── Canonical observations (MQLITE-124) ─────────────────────────────────────

func observedEvents(t *testing.T, e *Engine, queue string) map[string]uint64 {
	t.Helper()
	out := map[string]uint64{}
	for _, c := range e.Observability(context.Background()).Messages {
		if c.Queue == queue {
			out[c.Event] = c.Count
		}
	}
	return out
}

func requireEvents(t *testing.T, e *Engine, queue string, want map[string]uint64) {
	t.Helper()
	got := observedEvents(t, e, queue)
	for _, event := range MessageEventNames() {
		if got[event] != want[event] {
			t.Fatalf("%s event %s=%d, want %d; all=%v", queue, event, got[event], want[event], got)
		}
	}
}

func TestObservabilityCommitReplayAndDelivery(t *testing.T) {
	e, _ := testEngine(t)
	ctx := context.Background()
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.Send(ctx, "q", OutMessage{Body: []byte("one")}, OutMessage{Body: []byte("two")}); err != nil {
		t.Fatal(err)
	}
	opts := ReceiveOptions{MaxMessages: 2, AttemptID: "attempt"}
	ms, err := e.Receive(ctx, "q", opts)
	if err != nil || len(ms) != 2 {
		t.Fatalf("receive=%d %v", len(ms), err)
	}
	if _, err = e.Receive(ctx, "q", opts); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = e.Abandon(ctx, "q", ms[0].SeqNumber, ms[0].LockToken, 0); err != nil {
			t.Fatal(err)
		}
	}
	again := recvOne(t, e, "q")
	if again == nil {
		t.Fatal("missing redelivery")
	}
	for i := 0; i < 2; i++ {
		if err = e.Defer(ctx, "q", again.SeqNumber, again.LockToken); err != nil {
			t.Fatal(err)
		}
	}
	deferred, err := e.ReceiveDeferred(ctx, "q", again.SeqNumber)
	if err != nil || len(deferred) != 1 {
		t.Fatalf("deferred=%d %v", len(deferred), err)
	}
	items := []SettleItem{{SeqNumber: deferred[0].SeqNumber, LockToken: deferred[0].LockToken}, {SeqNumber: ms[1].SeqNumber, LockToken: ms[1].LockToken}}
	for i := 0; i < 2; i++ {
		if _, err = e.CompleteBatch(ctx, "q", items); err != nil {
			t.Fatal(err)
		}
	}
	requireEvents(t, e, "q", map[string]uint64{"enqueued": 2, "delivered": 4, "redelivered": 2, "abandoned": 1, "deferred": 1, "completed": 2})
	if e.CompletedCounts()["q"] != 2 {
		t.Fatal("legacy completion projection drift")
	}
	mustQueue(t, e, "deleted", QueueConfig{})
	if _, err = e.SendOne(ctx, "deleted", OutMessage{}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err = e.Receive(ctx, "deleted", ReceiveOptions{Mode: ReceiveAndDelete, AttemptID: "delete"}); err != nil {
			t.Fatal(err)
		}
	}
	requireEvents(t, e, "deleted", map[string]uint64{"enqueued": 1, "delivered": 1, "receive_deleted": 1})
}

func TestObservabilityEnqueueDedupFanoutOutbox(t *testing.T) {
	e, _ := testEngine(t)
	ctx := context.Background()
	mustQueue(t, e, "dedup", QueueConfig{DedupWindowMs: 10000})
	for _, body := range []string{"one", "one"} {
		if _, err := e.SendOne(ctx, "dedup", OutMessage{MessageID: "id", Body: []byte(body)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.Send(ctx, "dedup", OutMessage{MessageID: "id", Body: []byte("different")}, OutMessage{MessageID: "two"}); err != nil {
		t.Fatal(err)
	}
	requireEvents(t, e, "dedup", map[string]uint64{"enqueued": 2, "deduplicated": 1, "dedup_conflict": 1})
	if err := e.Subscribe(ctx, "topic", "a", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.Subscribe(ctx, "topic", "b", &Filter{Expr: `subject == "yes"`}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "topic", OutMessage{Subject: "no"}); err != nil {
		t.Fatal(err)
	}
	if err := e.Tx(ctx, func(tx *EngineTx) error { _, err := tx.SendOne("topic", OutMessage{Subject: "yes"}); return err }); err != nil {
		t.Fatal(err)
	}
	requireEvents(t, e, "a", map[string]uint64{"enqueued": 2})
	requireEvents(t, e, "b", map[string]uint64{"enqueued": 1})
	if err := e.Tx(ctx, func(tx *EngineTx) error {
		if _, err := tx.SendOne("topic", OutMessage{Subject: "yes"}); err != nil {
			return err
		}
		return ErrInvalidArgument
	}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
	requireEvents(t, e, "a", map[string]uint64{"enqueued": 2})
	requireEvents(t, e, "b", map[string]uint64{"enqueued": 1})
	// A later invalid group rolls the complete batch back, including earlier counters.
	mustQueue(t, e, "group", QueueConfig{Ordering: OrderGroupFIFO})
	if _, err := e.Send(ctx, "group", OutMessage{GroupID: "g"}, OutMessage{}); !errors.Is(err, ErrGroupRequired) {
		t.Fatal(err)
	}
	requireEvents(t, e, "group", nil)
}

func TestObservabilityMessageLifecycleInventory(t *testing.T) {
	wantNames := []string{"enqueued", "scheduled", "deduplicated", "dedup_conflict", "delivered", "redelivered", "completed", "receive_deleted", "abandoned", "deferred", "rejected", "dead_lettered", "ttl_discarded", "retention_deleted", "purged", "canceled", "redriven", "lock_expired", "recovered", "activated"}
	if !reflect.DeepEqual(MessageEventNames(), wantNames) {
		t.Fatal("event inventory changed; extend lifecycle matrix")
	}
	ctx := context.Background()
	t.Run("schedule cancel and activate", func(t *testing.T) {
		e, clock := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{})
		first, err := e.Schedule(ctx, "q", OutMessage{}, *clock+1000)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = e.Schedule(ctx, "q", OutMessage{}, *clock+1000); err != nil {
			t.Fatal(err)
		}
		if err = e.Cancel(ctx, "q", first); err != nil {
			t.Fatal(err)
		}
		advance(clock, time.Second)
		e.RunMaintenanceOnce(ctx)
		requireEvents(t, e, "q", map[string]uint64{"enqueued": 2, "scheduled": 2, "canceled": 1, "activated": 1})
	})
	t.Run("reject redrive and purge", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{})
		mustQueue(t, e, "target", QueueConfig{})
		if _, err := e.SendOne(ctx, "q", OutMessage{}); err != nil {
			t.Fatal(err)
		}
		m := recvOne(t, e, "q")
		for i := 0; i < 2; i++ {
			if err := e.Reject(ctx, "q", m.SeqNumber, m.LockToken, "", ""); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := e.Redrive(ctx, "q", RedriveOptions{}); err != nil || n != 1 {
			t.Fatalf("redrive %d %v", n, err)
		}
		m = recvOne(t, e, "q")
		if err := e.Reject(ctx, "q", m.SeqNumber, m.LockToken, "", ""); err != nil {
			t.Fatal(err)
		}
		if n, err := e.Redrive(ctx, "q", RedriveOptions{Target: "target"}); err != nil || n != 1 {
			t.Fatalf("cross redrive %d %v", n, err)
		}
		m = recvOne(t, e, "target")
		if err := e.Reject(ctx, "target", m.SeqNumber, m.LockToken, "", ""); err != nil {
			t.Fatal(err)
		}
		if n, err := e.Purge(ctx, "target", RedriveOptions{}); err != nil || n != 1 {
			t.Fatalf("purge %d %v", n, err)
		}
		requireEvents(t, e, "q", map[string]uint64{"enqueued": 1, "delivered": 2, "rejected": 2, "dead_lettered": 2, "redriven": 2})
		requireEvents(t, e, "target", map[string]uint64{"enqueued": 1, "delivered": 1, "rejected": 1, "dead_lettered": 1, "purged": 1})
	})
	t.Run("lease expiry and max-delivery abandon", func(t *testing.T) {
		e, clock := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{LockDurationMs: 1_000, MaxDeliveryCount: 2})
		if _, err := e.SendOne(ctx, "q", OutMessage{}); err != nil {
			t.Fatal(err)
		}
		if recvOne(t, e, "q") == nil {
			t.Fatal("claim")
		}
		advance(clock, time.Second)
		e.RunMaintenanceOnce(ctx)
		m := recvOne(t, e, "q")
		if err := e.Abandon(ctx, "q", m.SeqNumber, m.LockToken, 0); err != nil {
			t.Fatal(err)
		}
		requireEvents(t, e, "q", map[string]uint64{"enqueued": 1, "delivered": 2, "redelivered": 1, "lock_expired": 1, "abandoned": 1, "dead_lettered": 1})
	})
	t.Run("TTL discard DLQ and retention", func(t *testing.T) {
		e, clock := testEngine(t)
		no := false
		mustQueue(t, e, "discard", QueueConfig{DefaultTTLMs: 1, DeadLetterOnExpire: &no})
		mustQueue(t, e, "retain", QueueConfig{DefaultTTLMs: 1, DLQMaxCount: 1})
		if _, err := e.SendOne(ctx, "discard", OutMessage{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Send(ctx, "retain", OutMessage{}, OutMessage{}); err != nil {
			t.Fatal(err)
		}
		advance(clock, time.Millisecond)
		e.RunMaintenanceOnce(ctx)
		requireEvents(t, e, "discard", map[string]uint64{"enqueued": 1, "ttl_discarded": 1})
		requireEvents(t, e, "retain", map[string]uint64{"enqueued": 2, "dead_lettered": 2, "retention_deleted": 1})
	})
	t.Run("restart recovery", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "observe.db")
		e, clock := testEngineAt(t, path)
		mustQueue(t, e, "q", QueueConfig{MaxDeliveryCount: 1})
		if _, err := e.SendOne(ctx, "q", OutMessage{}); err != nil {
			t.Fatal(err)
		}
		if recvOne(t, e, "q") == nil {
			t.Fatal("claim")
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(ctx, Options{
			DB: "file:" + path, Now: func() int64 { return *clock }, DisableBackground: true,
			ReclaimUnexpiredLeases: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		requireEvents(t, reopened, "q", map[string]uint64{"recovered": 1, "dead_lettered": 1})
	})
}

// ─── Queue deletion ────────────────────────────────────────────────────────

func TestDeleteQueueProtectsEveryMessageState(t *testing.T) {
	for _, state := range []State{StateActive, StateLocked, StateScheduled, StateDeferred, StateDeadLettered, "completed"} {
		t.Run(string(state), func(t *testing.T) {
			e, _ := testEngine(t)
			ctx := context.Background()
			mustQueue(t, e, "q", QueueConfig{})
			seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("keep this body")})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.db.exec(ctx, `UPDATE messages SET state=? WHERE id=?`, string(state), seq); err != nil {
				t.Fatal(err)
			}
			if err := deleteCurrentQueue(ctx, e, "q"); !errors.Is(err, ErrQueueNotEmpty) {
				t.Fatalf("delete: %v", err)
			}
			var body []byte
			var got string
			if err := e.db.queryRowScan(ctx, []any{&body, &got}, `SELECT body,state FROM messages WHERE id=?`, seq); err != nil || string(body) != "keep this body" || got != string(state) {
				t.Fatalf("message changed: %q %q %v", body, got, err)
			}
		})
	}
}

func TestDeleteQueueCleanupRollbackAndNameReuse(t *testing.T) {
	e, _ := testEngine(t)
	ctx := context.Background()
	for _, q := range []string{"q", "other"} {
		mustQueue(t, e, q, QueueConfig{DedupWindowMs: 600000})
		if _, err := e.SendOne(ctx, q, OutMessage{MessageID: "same", Body: []byte("old")}); err != nil {
			t.Fatal(err)
		}
		ms, err := e.Receive(ctx, q, ReceiveOptions{AttemptID: "attempt"})
		if err != nil || len(ms) != 1 {
			t.Fatalf("receive: %v %v", ms, err)
		}
		if err := e.Complete(ctx, q, ms[0].SeqNumber, ms[0].LockToken); err != nil {
			t.Fatal(err)
		}
	}
	count := func(table, q string) int {
		t.Helper()
		var n int
		if err := e.db.queryRowScan(ctx, []any{&n}, `SELECT COUNT(*) FROM `+table+` WHERE queue=?`, q); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if _, err := e.db.exec(ctx, `CREATE TRIGGER fail_queue_delete BEFORE DELETE ON queues BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := deleteCurrentQueue(ctx, e, "q"); err == nil {
		t.Fatal("wanted rollback")
	}
	for _, table := range []string{"dedup", "settlement_receipts", "receive_attempts"} {
		if count(table, "q") != 1 {
			t.Fatalf("%s cleanup escaped rollback", table)
		}
	}
	if _, err := e.db.exec(ctx, `DROP TRIGGER fail_queue_delete`); err != nil {
		t.Fatal(err)
	}
	if err := deleteCurrentQueue(ctx, e, "q"); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"dedup", "settlement_receipts", "receive_attempts"} {
		if count(table, "q") != 0 || count(table, "other") != 1 {
			t.Fatalf("%s cleanup crossed queue boundary", table)
		}
	}
	if _, err := e.Receive(ctx, "q", ReceiveOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("deleted queue still cached: %v", err)
	}
	if err := deleteCurrentQueue(ctx, e, "q"); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("missing delete: %v", err)
	}
	mustQueue(t, e, "q", QueueConfig{DedupWindowMs: 600000, LockDurationMs: 12345})
	seq, err := e.SendOne(ctx, "q", OutMessage{MessageID: "same", Body: []byte("new")})
	if err != nil || seq == 0 {
		t.Fatalf("stale dedup: %d %v", seq, err)
	}
	ms, err := e.Receive(ctx, "q", ReceiveOptions{AttemptID: "attempt"})
	if err != nil || len(ms) != 1 || ms[0].SeqNumber != seq || string(ms[0].Body) != "new" || ms[0].LockedUntilMs-e.now() != 12345 {
		t.Fatalf("stale receipt/config: %+v %v", ms, err)
	}
	if err := deleteCurrentQueue(ctx, e, ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty name: %v", err)
	}
	if err := e.Subscribe(ctx, "topic", "sub", nil); err != nil {
		t.Fatal(err)
	}
	if err := deleteCurrentQueue(ctx, e, "sub"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("subscription: %v", err)
	}
	subs, err := e.ListSubscriptions(ctx)
	if err != nil || len(subs) != 1 {
		t.Fatalf("subscription changed: %v %v", subs, err)
	}
}

func TestDeleteQueueWakesLongPoll(t *testing.T) {
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := e.Receive(ctx, "q", ReceiveOptions{WaitMs: 20000}); done <- err }()
	for {
		e.note.mu.Lock()
		waiting := e.note.chans["q"] != nil
		e.note.mu.Unlock()
		if waiting {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("receiver did not park")
		}
		time.Sleep(time.Millisecond)
	}
	if err := deleteCurrentQueue(ctx, e, "q"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrQueueNotFound) {
			t.Fatalf("receive: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("deleted queue left receiver waiting")
	}
}

func TestReceiveDrainGateWakesParkedPollWithoutClaiming(t *testing.T) {
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	gate := receivegate.New()
	ctx, cancel := context.WithTimeout(receivegate.WithContext(context.Background(), gate), 3*time.Second)
	defer cancel()
	type result struct {
		msgs []*Message
		err  error
	}
	done := make(chan result, 1)
	go func() {
		msgs, err := e.Receive(ctx, "q", ReceiveOptions{
			WaitMs: 20_000, Mode: ReceiveAndDelete, AttemptID: "drain-wait",
		})
		done <- result{msgs: msgs, err: err}
	}()
	select {
	case <-gate.FirstParked():
	case <-ctx.Done():
		t.Fatal("Receive did not reach its parked long-poll boundary")
	}

	gate.Stop()
	if _, err := e.SendOne(context.Background(), "q", OutMessage{Body: []byte("after-drain")}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil || len(got.msgs) != 0 {
			t.Fatalf("drained long poll = %+v, %v; want empty success", got.msgs, got.err)
		}
	case <-ctx.Done():
		t.Fatal("drain gate did not wake parked Receive")
	}
	msgs, err := e.Receive(context.Background(), "q", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(msgs) != 1 || string(msgs[0].Body) != "after-drain" {
		t.Fatalf("message sent after drain was claimed: %+v, %v", msgs, err)
	}
}

func TestReceiveDrainGateLetsAdmittedClaimReturn(t *testing.T) {
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	if _, err := e.SendOne(context.Background(), "q", OutMessage{Body: []byte("admitted")}); err != nil {
		t.Fatal(err)
	}
	gate := receivegate.New()
	ctx := receivegate.WithContext(context.Background(), gate)
	type result struct {
		msgs []*Message
		err  error
	}
	done := make(chan result, 1)
	go func() {
		msgs, err := e.Receive(ctx, "q", ReceiveOptions{WaitMs: 20_000, AttemptID: "admitted-claim"})
		done <- result{msgs: msgs, err: err}
	}()
	select {
	case <-gate.FirstClaimEntered():
	case <-time.After(3 * time.Second):
		t.Fatal("claim did not reach the drain admission boundary")
	}
	// TryEnterClaim is the atomic admission boundary. Stop may win before the SQL
	// call itself starts, but the already-admitted claim must still return its real
	// result rather than being rewritten as an empty shutdown response.
	gate.Stop()
	select {
	case got := <-done:
		if got.err != nil || len(got.msgs) != 1 || string(got.msgs[0].Body) != "admitted" {
			t.Fatalf("admitted claim = %+v, %v", got.msgs, got.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("admitted claim did not finish after drain")
	}
}

func TestReceiveDrainGatePreservesCallerCancellation(t *testing.T) {
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	gate := receivegate.New()
	request, cancel := context.WithCancel(context.Background())
	ctx := receivegate.WithContext(request, gate)
	done := make(chan error, 1)
	go func() {
		_, err := e.Receive(ctx, "q", ReceiveOptions{WaitMs: 20_000})
		done <- err
	}()
	select {
	case <-gate.FirstParked():
	case <-time.After(3 * time.Second):
		t.Fatal("Receive did not park before caller cancellation")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("caller cancellation = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("caller cancellation did not wake Receive")
	}
}

func TestReceiveDrainGatePreservesAttemptReplay(t *testing.T) {
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	firstSeq, err := e.SendOne(context.Background(), "q", OutMessage{Body: []byte("first")})
	if err != nil {
		t.Fatal(err)
	}
	first, err := e.Receive(context.Background(), "q", ReceiveOptions{
		MaxMessages: 1, AttemptID: "lost-response",
	})
	if err != nil || len(first) != 1 || first[0].SeqNumber != firstSeq {
		t.Fatalf("initial attempt = %+v, %v", first, err)
	}

	// Simulate a committed claim whose HTTP response was lost. A retry arriving
	// after the new broker's drain barrier must receive retryable ErrDraining,
	// never an empty success that causes the client to discard this AttemptID.
	draining := receivegate.New()
	draining.Stop()
	drainingCtx := receivegate.WithContext(context.Background(), draining)
	retry, err := e.Receive(drainingCtx, "q", ReceiveOptions{
		MaxMessages: 1, WaitMs: 20_000, AttemptID: "lost-response",
	})
	if !errors.Is(err, receivegate.ErrDraining) || len(retry) != 0 {
		t.Fatalf("retry during drain = %+v, %v; want ErrDraining", retry, err)
	}
	select {
	case <-draining.FirstClaimEntered():
		t.Fatal("draining retry entered a database claim round")
	default:
	}

	// After restart, the same AttemptID replays the exact committed token.
	restarted := receivegate.New()
	replayed, err := e.Receive(receivegate.WithContext(context.Background(), restarted), "q", ReceiveOptions{
		MaxMessages: 1, AttemptID: "lost-response",
	})
	if err != nil || len(replayed) != 1 || replayed[0].SeqNumber != first[0].SeqNumber ||
		replayed[0].LockToken != first[0].LockToken || replayed[0].DeliveryCount != first[0].DeliveryCount {
		t.Fatalf("attempt replay = %+v, %v; want original %+v", replayed, err, first)
	}

	// A brand-new attempt fenced before its first round likewise returns draining
	// without touching an active message.
	secondSeq, err := e.SendOne(context.Background(), "q", OutMessage{Body: []byte("second")})
	if err != nil {
		t.Fatal(err)
	}
	blocked := receivegate.New()
	blocked.Stop()
	if msgs, err := e.Receive(receivegate.WithContext(context.Background(), blocked), "q", ReceiveOptions{
		MaxMessages: 1, AttemptID: "brand-new",
	}); !errors.Is(err, receivegate.ErrDraining) || len(msgs) != 0 {
		t.Fatalf("new attempt during drain = %+v, %v", msgs, err)
	}
	available, err := e.Receive(context.Background(), "q", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(available) != 1 || available[0].SeqNumber != secondSeq || available[0].DeliveryCount != 1 {
		t.Fatalf("new attempt touched active message: %+v, %v", available, err)
	}
}

func TestReceiveDrainGatePreservesReceiveAndDeleteAttemptAcrossRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "drain-delete-attempt.db")
	e1, _ := testEngineAt(t, path)
	mustQueue(t, e1, "q", QueueConfig{})
	seq, err := e1.SendOne(ctx, "q", OutMessage{Body: []byte("deleted-but-replayable")})
	if err != nil {
		t.Fatal(err)
	}

	const attemptID = "lost-delete-response"
	first, err := e1.Receive(ctx, "q", ReceiveOptions{
		Mode: ReceiveAndDelete, AttemptID: attemptID,
	})
	if err != nil || len(first) != 1 || first[0].SeqNumber != seq || first[0].LockToken != "" {
		t.Fatalf("initial receive-and-delete = %+v, %v", first, err)
	}

	// A response-lost retry must retain its AttemptID while the old broker is
	// draining. The gate rejects it before any attempt lookup or new claim, so a
	// subsequent broker process can still replay the persisted tokenless result.
	draining := receivegate.New()
	draining.Stop()
	retry, err := e1.Receive(receivegate.WithContext(ctx, draining), "q", ReceiveOptions{
		Mode: ReceiveAndDelete, AttemptID: attemptID,
	})
	if !errors.Is(err, receivegate.ErrDraining) || len(retry) != 0 {
		t.Fatalf("receive-and-delete retry during drain = %+v, %v; want ErrDraining", retry, err)
	}
	select {
	case <-draining.FirstClaimEntered():
		t.Fatal("draining receive-and-delete retry entered a database claim round")
	default:
	}
	if err := e1.Close(); err != nil {
		t.Fatal(err)
	}

	e2, _ := testEngineAt(t, path)
	replayed, err := e2.Receive(ctx, "q", ReceiveOptions{
		Mode: ReceiveAndDelete, AttemptID: attemptID,
	})
	if err != nil || len(replayed) != 1 || replayed[0].SeqNumber != first[0].SeqNumber ||
		replayed[0].LockToken != "" || replayed[0].DeliveryCount != first[0].DeliveryCount ||
		string(replayed[0].Body) != "deleted-but-replayable" {
		t.Fatalf("receive-and-delete replay after drain/restart = %+v, %v; want original %+v", replayed, err, first)
	}
}

func TestDeleteQueueConcurrentSendNeverLosesAcknowledgedMessage(t *testing.T) {
	e, _ := testEngine(t)
	ctx := context.Background()
	for i := 0; i < 40; i++ {
		q := fmt.Sprintf("q-%d", i)
		mustQueue(t, e, q, QueueConfig{})
		start := make(chan struct{})
		sent := make(chan error, 1)
		deleted := make(chan error, 1)
		go func() { <-start; _, err := e.SendOne(ctx, q, OutMessage{Body: []byte("must survive")}); sent <- err }()
		go func() { <-start; deleted <- deleteCurrentQueue(ctx, e, q) }()
		close(start)
		sendErr, deleteErr := <-sent, <-deleted
		if sendErr == nil {
			if !errors.Is(deleteErr, ErrQueueNotEmpty) {
				t.Fatalf("acknowledged send with deletion: %v", deleteErr)
			}
			ms, err := e.Receive(ctx, q, ReceiveOptions{})
			if err != nil || len(ms) != 1 || string(ms[0].Body) != "must survive" {
				t.Fatalf("acknowledged message lost: %v %v", ms, err)
			}
		} else if deleteErr != nil {
			t.Fatalf("neither operation succeeded: send=%v delete=%v", sendErr, deleteErr)
		}
	}
}

func deleteCurrentQueue(ctx context.Context, e *Engine, name string) error {
	return e.DeleteQueue(ctx, name)
}

func TestDeleteQueueNameTargetsCurrentQueue(t *testing.T) {
	ctx := context.Background()
	path := "file:" + filepath.Join(t.TempDir(), "queue.db")
	opts := Options{DB: path, DisableBackground: true, Now: func() int64 { return 1700000000000 }}
	e, err := Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	mustQueue(t, e, "q", QueueConfig{})
	if err := e.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}

	// Queue names are resolved by each operation. Reusing a deleted name makes
	// subsequent calls address the replacement, even with an identical clock.
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 54321})
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("replacement")}); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteQueue(ctx, "q"); !errors.Is(err, ErrQueueNotEmpty) {
		t.Fatalf("replacement was not addressed by name: %v", err)
	}
	msg := recvOne(t, e, "q")
	if msg == nil || string(msg.Body) != "replacement" || msg.LockedUntilMs-e.now() != 54321 {
		t.Fatalf("wrong replacement contents or configuration: %+v", msg)
	}
	if err := e.Complete(ctx, "q", msg.SeqNumber, msg.LockToken); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteQueue(ctx, "q"); err != nil {
		t.Fatalf("delete current queue after restart: %v", err)
	}
	if err := e.DeleteQueue(ctx, "q"); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("missing queue: %v", err)
	}
}
func subscriptionTimes(t *testing.T, e *Engine, name string) (createdAt, expiresAt int64, filter string) {
	t.Helper()
	var filterJSON *string
	if err := e.db.queryRowScan(context.Background(), []any{&createdAt, &expiresAt, &filterJSON}, `
		SELECT s.created_at,q.expires_at,s.filter_json
		  FROM subscriptions s JOIN queues q ON q.name=s.subscription
		 WHERE s.subscription=?`, name); err != nil {
		t.Fatalf("read subscription %q: %v", name, err)
	}
	if filterJSON != nil {
		filter = *filterJSON
	}
	return createdAt, expiresAt, filter
}

func TestSubscribeFixedLifetimeIsCreationAnchored(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	created := *clock
	if err := e.SubscribeWithOptions(ctx, "events", "worker", &Filter{Expr: "true"}, SubscribeOptions{TTLMs: 1000}); err != nil {
		t.Fatal(err)
	}
	createdAt, expiresAt, _ := subscriptionTimes(t, e, "worker")
	if createdAt != created || expiresAt != created+1000 {
		t.Fatalf("created/expires=%d/%d, want %d/%d", createdAt, expiresAt, created, created+1000)
	}

	advance(clock, 200*time.Millisecond)
	if err := e.Subscribe(ctx, "events", "worker", &Filter{Expr: `subject == "zero-preserves"`}); err != nil {
		t.Fatalf("zero TTL retry: %v", err)
	}
	if gotCreated, gotExpires, _ := subscriptionTimes(t, e, "worker"); gotCreated != createdAt || gotExpires != expiresAt {
		t.Fatalf("zero TTL extended lifetime: created/expires=%d/%d", gotCreated, gotExpires)
	}

	advance(clock, 200*time.Millisecond)
	if err := e.SubscribeWithOptions(ctx, "events", "worker", &Filter{Expr: `subject == "same"`}, SubscribeOptions{TTLMs: 1000}); err != nil {
		t.Fatalf("same TTL retry: %v", err)
	}
	_, gotExpires, beforeConflict := subscriptionTimes(t, e, "worker")
	if gotExpires != expiresAt {
		t.Fatalf("same TTL retry extended expiry to %d, want %d", gotExpires, expiresAt)
	}
	if err := e.SubscribeWithOptions(ctx, "events", "worker", &Filter{Expr: "false"}, SubscribeOptions{TTLMs: 999}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("different fixed TTL=%v, want ErrNameConflict", err)
	}
	_, gotExpires, afterConflict := subscriptionTimes(t, e, "worker")
	if gotExpires != expiresAt || afterConflict != beforeConflict {
		t.Fatalf("TTL conflict mutated expiry/filter: expiry=%d filter=%q, want %d/%q", gotExpires, afterConflict, expiresAt, beforeConflict)
	}

	if err := e.Subscribe(ctx, "permanent-topic", "permanent", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.SubscribeWithOptions(ctx, "permanent-topic", "permanent", nil, SubscribeOptions{TTLMs: 1000}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("permanent-to-temporary retry=%v, want ErrNameConflict", err)
	}
	if err := e.SubscribeWithOptions(ctx, "negative", "negative-sub", nil, SubscribeOptions{TTLMs: -1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative TTL=%v, want ErrInvalidArgument", err)
	}
	atomic.StoreInt64(clock, -2)
	if err := e.SubscribeWithOptions(ctx, "pre-epoch", "pre-epoch-sub", nil, SubscribeOptions{TTLMs: 1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("negative creation time=%v, want ErrInvalidArgument", err)
	}
	var preEpochRows int
	if err := e.db.queryRowScan(ctx, []any{&preEpochRows}, `
		SELECT (SELECT COUNT(*) FROM queues WHERE name='pre-epoch-sub')+
		       (SELECT COUNT(*) FROM subscriptions WHERE subscription='pre-epoch-sub')`); err != nil {
		t.Fatal(err)
	}
	if preEpochRows != 0 {
		t.Fatalf("negative creation time left %d queue/mapping rows", preEpochRows)
	}
	atomic.StoreInt64(clock, math.MaxInt64)
	if err := e.SubscribeWithOptions(ctx, "overflow", "overflow-sub", nil, SubscribeOptions{TTLMs: 1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("overflow TTL=%v, want ErrInvalidArgument", err)
	}
}

func TestSubscribeTTLUsesOneCreationTimestamp(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	var clock int64 = 1700000000000
	e.now = func() int64 { return atomic.AddInt64(&clock, 1) }

	// A one-millisecond TTL remains valid even when the injected clock advances
	// on every read. Creation and expiration must derive from the same sample.
	if err := e.SubscribeWithOptions(ctx, "moving-clock", "moving-sub", nil, SubscribeOptions{TTLMs: 1}); err != nil {
		t.Fatalf("subscribe with advancing clock: %v", err)
	}
	createdAt, expiresAt, _ := subscriptionTimes(t, e, "moving-sub")
	if expiresAt-createdAt != 1 {
		t.Fatalf("created/expires=%d/%d, want one-millisecond fixed lifetime", createdAt, expiresAt)
	}
}

func TestSubscriptionExpiryIsImmediateInCacheAndInventory(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	created := *clock
	if err := e.SubscribeWithOptions(ctx, "events", "worker", nil, SubscribeOptions{TTLMs: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.loadQueue(ctx, "worker"); err != nil { // warm qcache
		t.Fatal(err)
	}
	before, err := e.ListSubscriptionsWithOptions(ctx, ListSubscriptionsOptions{Topic: "events"})
	if err != nil || before.Total != 1 || len(before.Subscriptions) != 1 {
		t.Fatalf("before expiry page=%+v err=%v", before, err)
	}
	item := before.Subscriptions[0]
	if item.State != "active" || item.CreatedAtMs != created || item.ExpiresAtMs != created+100 {
		t.Fatalf("before expiry item=%+v", item)
	}

	advance(clock, 100*time.Millisecond) // the boundary is expired (now >= expires_at)
	if _, err := e.loadQueue(ctx, "worker"); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("cached queue at expiry=%v, want ErrQueueNotFound", err)
	}
	if _, err := e.Stats(ctx, "worker"); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("stats at expiry=%v, want ErrQueueNotFound", err)
	}
	legacy, err := e.ListSubscriptions(ctx)
	if err != nil || len(legacy) != 0 {
		t.Fatalf("legacy inventory exposed expired subscription: %+v err=%v", legacy, err)
	}
	active, err := e.ListSubscriptionsWithOptions(ctx, ListSubscriptionsOptions{Topic: "events"})
	if err != nil || active.Total != 0 || len(active.Subscriptions) != 0 {
		t.Fatalf("active inventory exposed expired subscription: %+v err=%v", active, err)
	}
	retained, err := e.ListSubscriptionsWithOptions(ctx, ListSubscriptionsOptions{Topic: "events", IncludeDeleting: true})
	if err != nil || retained.Total != 1 || len(retained.Subscriptions) != 1 || retained.Subscriptions[0].State != "deleting" {
		t.Fatalf("retained expiry inventory=%+v err=%v", retained, err)
	}
	if state, ok := queueLifecycleState(t, e, "worker"); !ok || state != "deleting" {
		t.Fatalf("ListQueues state=%q present=%t, want deleting", state, ok)
	}
	if err := e.Subscribe(ctx, "events", "worker", &Filter{Expr: "false"}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("expired name retry=%v, want reserved ErrNameConflict", err)
	}
}

func TestExpiredSubscriptionCannotBeReconfiguredThroughCreateQueue(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	if err := e.SubscribeWithOptions(ctx, "events", "worker", nil, SubscribeOptions{TTLMs: 100}); err != nil {
		t.Fatal(err)
	}
	advance(clock, 100*time.Millisecond) // equality is expired
	if err := e.CreateQueue(ctx, "worker", QueueConfig{Kind: "subscription", LockDurationMs: 99_999}); !errors.Is(err, ErrNameConflict) {
		t.Fatalf("expired subscription reconfiguration=%v, want ErrNameConflict", err)
	}
	var lockDuration int64
	var state string
	if err := e.db.queryRowScan(ctx, []any{&lockDuration, &state},
		`SELECT lock_duration_ms,lifecycle_state FROM queues WHERE name='worker'`); err != nil {
		t.Fatal(err)
	}
	if lockDuration != 30_000 || state != "active" {
		t.Fatalf("reconfiguration mutated expired subscription: lock=%d state=%q", lockDuration, state)
	}
}

func TestExpiredSubscriptionAuthorizesForcedDiscard(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	if err := e.SubscribeWithOptions(ctx, "requests", "reply", nil, SubscribeOptions{TTLMs: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "requests", OutMessage{Body: []byte("pending")}); err != nil {
		t.Fatal(err)
	}
	advance(clock, time.Millisecond)
	result, err := e.DeleteSubscriptionWithOptions(ctx, "requests", "reply", DeleteOptions{})
	if err != nil || !result.Deleted || result.State != "deleted" {
		t.Fatalf("pre-authorized expiry delete=%+v err=%v", result, err)
	}
	if mappings, queues := subscriptionMetadataRows(t, e, "reply"); mappings != 0 || queues != 0 {
		t.Fatalf("expired subscription retained metadata mapping/queue=%d/%d", mappings, queues)
	}
}

func TestExpiredSubscriptionIsFencedFromBackgroundMessageMutation(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	if err := e.SubscribeWithOptions(ctx, "topic", "sub", nil, SubscribeOptions{TTLMs: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `UPDATE queues SET dlq_max_count=1,dedup_window_ms=100 WHERE name='sub'`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `INSERT INTO messages(queue,state,visible_at,locked_until,enqueued_at,expires_at,body) VALUES
		('sub','locked',0,?,1,0,x'01'),
		('sub','scheduled',?,0,1,0,x'02'),
		('sub','active',0,0,1,?,x'03'),
		('sub','dead_lettered',0,0,1,0,x'04'),
		('sub','dead_lettered',0,0,2,0,x'05'),
		('sub','dead_lettered',0,0,3,0,x'06')`, *clock, *clock, *clock); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `INSERT INTO dedup(queue,message_id,seq_number,seen_at) VALUES('sub','id',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `INSERT INTO settlement_receipts(lock_token,queue,seq_number,operation,args,created_at,expires_at)
		VALUES('token','sub',1,'complete','',1,2)`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `INSERT INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
		VALUES('sub','attempt','[]',1,2)`); err != nil {
		t.Fatal(err)
	}
	advance(clock, time.Millisecond)

	e.reapLocks(ctx)
	e.activateScheduled(ctx)
	e.expireTTL(ctx)
	e.cleanupDedup(ctx)
	e.cleanupExpiredAux(ctx)
	e.reapDLQ(ctx)

	for state, want := range map[string]int{"locked": 1, "scheduled": 1, "active": 1, "dead_lettered": 3} {
		var got int
		if err := e.db.queryRowScan(ctx, []any{&got}, `SELECT COUNT(*) FROM messages WHERE queue='sub' AND state=?`, state); err != nil || got != want {
			t.Fatalf("expired background state %s=%d want=%d err=%v", state, got, want, err)
		}
	}
	for _, table := range []string{"dedup", "settlement_receipts", "receive_attempts"} {
		if got := lifecycleRows(t, e, table, "sub"); got != 1 {
			t.Fatalf("expired background pruned %s: rows=%d", table, got)
		}
	}
}

func TestBackgroundMutationNotifiesOnlyQueuesChangedAtExpiryBoundary(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	if err := e.SubscribeWithOptions(ctx, "topic", "sub", nil, SubscribeOptions{TTLMs: 100}); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "live", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `INSERT INTO messages(queue,state,locked_until,enqueued_at,body)
		VALUES('sub','locked',?,1,x'01'),('live','locked',?,1,x'02')`, *clock, *clock); err != nil {
		t.Fatal(err)
	}
	expiredWake, releaseExpired := e.note.subscribe("sub")
	defer releaseExpired()
	liveWake, releaseLive := e.note.subscribe("live")
	defer releaseLive()
	advance(clock, 100*time.Millisecond) // equality is expired

	e.reapLocks(ctx)
	select {
	case <-expiredWake:
		t.Fatal("expired subscription was notified without a committed mutation")
	default:
	}
	select {
	case <-liveWake:
	default:
		t.Fatal("changed live queue was not notified")
	}
	for queue, want := range map[string]string{"sub": string(StateLocked), "live": string(StateActive)} {
		var state string
		if err := e.db.queryRowScan(ctx, []any{&state}, `SELECT state FROM messages WHERE queue=?`, queue); err != nil {
			t.Fatal(err)
		}
		if state != want {
			t.Fatalf("queue %q state=%q, want %q", queue, state, want)
		}
	}
}

// A dedup conflict inside a batch Send must skip only the offending message, not
// roll back the whole batch (§11 / Bug-4).
func TestSendBatchDedupConflictSkipsOne(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{DedupWindowMs: 60_000})

	seqs, err := e.Send(ctx, "q",
		OutMessage{MessageID: "A", Body: []byte("one")},
		OutMessage{MessageID: "A", Body: []byte("TWO-different-body")}, // conflict: same id, diff body
		OutMessage{MessageID: "B", Body: []byte("three")},
	)
	if err != nil {
		t.Fatalf("Send must not fail the whole batch on one conflict: %v", err)
	}
	if len(seqs) != 3 || seqs[0] == 0 || seqs[2] == 0 {
		t.Fatalf("good messages must commit, got seqs=%v", seqs)
	}
	if seqs[1] != 0 {
		t.Fatalf("conflicting message must be skipped (seq 0), got %d", seqs[1])
	}
	mm, _ := e.Stats(ctx, "q")
	if mm.Active != 2 {
		t.Fatalf("want 2 enqueued (A,B), got active=%d", mm.Active)
	}

	// single Send still surfaces the conflict as an error.
	if _, err := e.SendOne(ctx, "q", OutMessage{MessageID: "A", Body: []byte("yet-another")}); !errors.Is(err, ErrDedupConflict) {
		t.Fatalf("single Send conflict must return ErrDedupConflict, got %v", err)
	}
}

// Idempotent receive: retrying Receive with the same attempt id replays the same
// batch (same lock token, no delivery_count increment) — a dropped Receive
// response must not burn a delivery or hand out a different message (§11).
func TestIdempotentReceive(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	e.SendOne(ctx, "q", OutMessage{Body: []byte("first")})
	e.SendOne(ctx, "q", OutMessage{Body: []byte("second")})

	first, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, AttemptID: "A1"})
	if err != nil || len(first) != 1 {
		t.Fatalf("first receive: n=%d err=%v", len(first), err)
	}
	m1 := first[0]
	if m1.DeliveryCount != 1 {
		t.Fatalf("delivery_count want 1, got %d", m1.DeliveryCount)
	}

	// retry with the SAME attempt id -> replay, identical token, dc unchanged.
	replay, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, AttemptID: "A1"})
	if err != nil || len(replay) != 1 {
		t.Fatalf("replay receive: n=%d err=%v", len(replay), err)
	}
	if replay[0].SeqNumber != m1.SeqNumber || replay[0].LockToken != m1.LockToken {
		t.Fatalf("replay must return same msg+token: got seq=%d tok=%s want seq=%d tok=%s",
			replay[0].SeqNumber, replay[0].LockToken, m1.SeqNumber, m1.LockToken)
	}
	if replay[0].DeliveryCount != 1 {
		t.Fatalf("replay must NOT burn delivery_count, got %d", replay[0].DeliveryCount)
	}

	// a different attempt id claims the next message (not a replay).
	next, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, AttemptID: "A2"})
	if err != nil || len(next) != 1 || next[0].SeqNumber == m1.SeqNumber {
		t.Fatalf("different attempt id must claim a new message, got %+v err=%v", next, err)
	}

	// the replayed token still settles the message exactly once.
	if err := e.Complete(ctx, "q", replay[0].SeqNumber, replay[0].LockToken); err != nil {
		t.Fatalf("complete via replayed token: %v", err)
	}
}

// deadLetterN sends n messages to q and dead-letters all of them.
func deadLetterN(t *testing.T, e *Engine, q string, n int) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < n; i++ {
		e.SendOne(ctx, q, OutMessage{Body: []byte("x")})
	}
	for i := 0; i < n; i++ {
		m := recvOne(t, e, q)
		if m == nil {
			t.Fatalf("expected a message to dead-letter")
		}
		if err := e.Reject(ctx, q, m.SeqNumber, m.LockToken, "test", ""); err != nil {
			t.Fatalf("deadletter: %v", err)
		}
	}
}

// Cross-queue redrive moves the whole set atomically into the target, and the
// source DLQ ends empty. (§11 Bug-3: was per-row tx.)
func TestCrossQueueRedrive(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "src", QueueConfig{})
	mustQueue(t, e, "dst", QueueConfig{})
	deadLetterN(t, e, "src", 5)

	moved, err := e.Redrive(ctx, "src", RedriveOptions{Target: "dst"})
	if err != nil || moved != 5 {
		t.Fatalf("cross-queue redrive moved=%d err=%v (want 5, nil)", moved, err)
	}
	src, _ := e.Stats(ctx, "src")
	dst, _ := e.Stats(ctx, "dst")
	if src.DeadLettered != 0 || dst.Active != 5 {
		t.Fatalf("after move: src.dlq=%d dst.active=%d (want 0, 5)", src.DeadLettered, dst.Active)
	}
}

// RatePerSec chunks the move but still relocates everything.
func TestRedriveRatePerSec(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "src", QueueConfig{})
	mustQueue(t, e, "dst", QueueConfig{})
	deadLetterN(t, e, "src", 3)

	moved, err := e.Redrive(ctx, "src", RedriveOptions{Target: "dst", RatePerSec: 2}) // 2 chunks
	if err != nil || moved != 3 {
		t.Fatalf("rate-limited redrive moved=%d err=%v (want 3, nil)", moved, err)
	}
	dst, _ := e.Stats(ctx, "dst")
	if dst.Active != 3 {
		t.Fatalf("dst.active=%d (want 3)", dst.Active)
	}
}

// Purge permanently deletes DLQ messages.
func TestPurgeDeadLetter(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{})
	deadLetterN(t, e, "q", 4)

	purged, err := e.Purge(ctx, "q", RedriveOptions{Max: 3})
	if err != nil || purged != 3 {
		t.Fatalf("purge max=3 got=%d err=%v", purged, err)
	}
	purged, err = e.Purge(ctx, "q", RedriveOptions{}) // purge the rest
	if err != nil || purged != 1 {
		t.Fatalf("purge rest got=%d err=%v", purged, err)
	}
	mm, _ := e.Stats(ctx, "q")
	if mm.DeadLettered != 0 || mm.Total != 0 {
		t.Fatalf("after purge dlq=%d total=%d (want 0,0)", mm.DeadLettered, mm.Total)
	}
}

// Idempotent settle: a client retrying a Complete whose ack was lost must get
// success (receipt), but a genuinely lost lock (message reclaimed) must still
// fail with ErrLockLost. This is the difference §11 calls out.
func TestSettleIdempotentVsLockLost(t *testing.T) {
	ctx := context.Background()
	e, ms := testEngine(t)
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 1000, MaxDeliveryCount: 50})

	// --- idempotent replay: double Complete with the SAME token succeeds twice.
	e.SendOne(ctx, "q", OutMessage{Body: []byte("a")})
	m := recvOne(t, e, "q")
	if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
		t.Fatalf("first complete: %v", err)
	}
	if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
		t.Fatalf("retry of already-completed token must be idempotent success, got %v", err)
	}

	// --- genuine lock-loss: lock expires, message reclaimed (new token), the
	// stale token's Complete must be ErrLockLost (no receipt for it).
	e.SendOne(ctx, "q", OutMessage{Body: []byte("b")})
	m1 := recvOne(t, e, "q")
	advance(ms, 2*time.Second) // past the 1s lock
	e.RunMaintenanceOnce(ctx)  // reaper returns it to active
	m2 := recvOne(t, e, "q")
	if m2 == nil || m2.LockToken == m1.LockToken {
		t.Fatalf("expected redelivery with a fresh token; m2=%v", m2)
	}
	if err := e.Complete(ctx, "q", m1.SeqNumber, m1.LockToken); !errors.Is(err, ErrLockLost) {
		t.Fatalf("stale token after reclaim must be ErrLockLost, got %v", err)
	}
	// the legitimate holder still completes fine.
	if err := e.Complete(ctx, "q", m2.SeqNumber, m2.LockToken); err != nil {
		t.Fatalf("legit complete: %v", err)
	}
}

// openWithDLQ opens a deterministic (clock-injected, no background) engine with
// the DLQ retention bounds set, for the reapDLQ tests.
func openWithDLQ(t *testing.T, ageMs int64, count int, maxBytes int64) (*Engine, *int64) {
	t.Helper()
	var ms int64 = 1_700_000_000_000
	e, err := Open(context.Background(), Options{
		DB:                "file:" + filepath.Join(t.TempDir(), "mq.db"),
		Now:               func() int64 { return atomic.LoadInt64(&ms) },
		DisableBackground: true,
		DLQMaxAgeMs:       ageMs,
		DLQMaxCount:       count,
		DLQMaxBytes:       maxBytes,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e, &ms
}

func sendBodies(t *testing.T, e *Engine, q string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := e.SendOne(context.Background(), q, OutMessage{Body: []byte{byte(i)}}); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
}

func dlqBodies(t *testing.T, e *Engine, q string) []byte {
	t.Helper()
	msgs, err := e.Peek(context.Background(), q, PeekOptions{State: StateDeadLettered, Max: 100})
	if err != nil {
		t.Fatalf("peek: %v", err)
	}
	var b []byte
	for _, m := range msgs { // Peek is ORDER BY id ASC -> oldest first
		if len(m.Body) > 0 {
			b = append(b, m.Body[0])
		}
	}
	return b
}

// A per-queue count cap keeps the newest N dead letters (drop-oldest) and never
// touches messages in any other state or queue.
func TestDLQRetentionCountDropsOldest(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, 0, 2, 0) // keep at most 2 dead letters per queue
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})
	mustQueue(t, e, "live", QueueConfig{}) // no TTL -> stays active, must be untouched

	sendBodies(t, e, "q", 5)    // bodies 0..4
	sendBodies(t, e, "live", 3) // active work, never expires

	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx) // expireTTL dead-letters the 5; reapDLQ keeps newest 2

	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 2 {
		t.Fatalf("DLQ count cap: want 2 dead-lettered, got %d", mt.DeadLettered)
	}
	if live, _ := e.Stats(ctx, "live"); live.Active != 3 {
		t.Fatalf("retention must never touch non-DLQ work: want 3 active in 'live', got %d", live.Active)
	}
	// drop-oldest: survivors are the two NEWEST (bodies 3 and 4)
	if got := dlqBodies(t, e, "q"); len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("want survivors {3,4} (newest), got %v", got)
	}
}

// A per-queue byte cap keeps the newest dead letters whose bodies fit, dropping the
// oldest until total body bytes are under the cap.
func TestDLQRetentionBytesDropsOldest(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, 0, 0, 250) // keep newest dead letters whose bodies sum <= 250B
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})
	for i := 0; i < 5; i++ { // 100-byte bodies, first byte = index
		b := make([]byte, 100)
		b[0] = byte(i)
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: b}); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx) // 5 dead-lettered; byte cap keeps newest 2 (200B <= 250)
	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 2 {
		t.Fatalf("byte cap: want 2 (2*100B <= 250B), got %d", mt.DeadLettered)
	}
	if got := dlqBodies(t, e, "q"); len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("want survivors {3,4} (newest), got %v", got)
	}
}

// An age cap drops dead letters older than the bound while keeping fresh ones.
func TestDLQRetentionAgeDropsOld(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, time.Hour.Milliseconds(), 0, 0) // drop dead letters older than 1h
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})

	sendBodies(t, e, "q", 3) // enqueued at T0
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx) // 3 dead-lettered, age ~0 -> under 1h, kept
	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 3 {
		t.Fatalf("fresh dead letters must be kept: got %d", mt.DeadLettered)
	}

	advance(ms, 2*time.Hour) // the 3 are now >1h old
	sendBodies(t, e, "q", 1) // a fresh message, enqueued at ~T0+2h
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx) // age purge drops the 3 old; the fresh one stays

	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 1 {
		t.Fatalf("age retention: want 1 (only the fresh dead letter), got %d", mt.DeadLettered)
	}
}

// With no bounds set (engine default), reapDLQ is a no-op — the DLQ is unbounded.
func TestDLQRetentionDisabledByDefault(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, 0, 0, 0) // all bounds off
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})
	sendBodies(t, e, "q", 5)
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx)
	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 5 {
		t.Fatalf("unbounded DLQ: want all 5 kept, got %d", mt.DeadLettered)
	}
}

// ─── Per-queue retention overrides (MQLITE-29) ──────────────────────────────

func TestEffectiveBound(t *testing.T) {
	cases := []struct{ perQueue, def, want int64 }{
		{0, 100, 100}, // 0 inherits the engine default
		{50, 100, 50}, // a positive override wins
		{200, 0, 200}, // override even when the default is off
		{-1, 100, 0},  // negative = explicitly unbounded (opt out)
		{0, 0, 0},     // both off
		{-1, 0, 0},    // unbounded over an off default
	}
	for _, c := range cases {
		if got := effectiveBound(c.perQueue, c.def); got != c.want {
			t.Errorf("effectiveBound(%d, %d) = %d, want %d", c.perQueue, c.def, got, c.want)
		}
	}
}

// A per-queue count bound applies even when the engine default is off, and a queue
// without an override stays unbounded.
func TestDLQRetentionPerQueueOverride(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, 0, 0, 0) // engine defaults OFF
	mustQueue(t, e, "capped", QueueConfig{DefaultTTLMs: 1000, DLQMaxCount: 2})
	mustQueue(t, e, "uncapped", QueueConfig{DefaultTTLMs: 1000}) // inherits off -> unbounded

	sendBodies(t, e, "capped", 5)
	sendBodies(t, e, "uncapped", 5)
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx)

	if mt, _ := e.Stats(ctx, "capped"); mt.DeadLettered != 2 {
		t.Fatalf("per-queue cap=2: want 2 dead-lettered, got %d", mt.DeadLettered)
	}
	if mt, _ := e.Stats(ctx, "uncapped"); mt.DeadLettered != 5 {
		t.Fatalf("no override inherits off (unbounded): want 5, got %d", mt.DeadLettered)
	}
	if got := dlqBodies(t, e, "capped"); len(got) != 2 || got[0] != 3 || got[1] != 4 {
		t.Fatalf("drop-oldest survivors {3,4}, got %v", got)
	}
}

// A per-queue bound of 0 inherits the engine default; -1 explicitly opts out.
func TestDLQRetentionPerQueueInheritAndOptOut(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, 0, 2, 0)                                             // engine default: keep 2
	mustQueue(t, e, "inherit", QueueConfig{DefaultTTLMs: 1000})                  // 0 -> inherit (2)
	mustQueue(t, e, "keepall", QueueConfig{DefaultTTLMs: 1000, DLQMaxCount: -1}) // -1 -> unbounded

	sendBodies(t, e, "inherit", 5)
	sendBodies(t, e, "keepall", 5)
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx)

	if mt, _ := e.Stats(ctx, "inherit"); mt.DeadLettered != 2 {
		t.Fatalf("inherit engine default (2): want 2, got %d", mt.DeadLettered)
	}
	if mt, _ := e.Stats(ctx, "keepall"); mt.DeadLettered != 5 {
		t.Fatalf("per-queue -1 overrides default to unbounded: want 5, got %d", mt.DeadLettered)
	}
}

// A per-queue age bound is applied per queue independent of the engine default.
func TestDLQRetentionPerQueueAge(t *testing.T) {
	ctx := context.Background()
	e, ms := openWithDLQ(t, 0, 0, 0) // engine defaults off
	mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000, DLQMaxAgeMs: time.Hour.Milliseconds()})

	sendBodies(t, e, "q", 3) // dead-lettered at ~T0
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx) // fresh (<1h) -> kept
	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 3 {
		t.Fatalf("fresh dead letters kept: got %d", mt.DeadLettered)
	}
	advance(ms, 2*time.Hour) // the 3 are now >1h old
	sendBodies(t, e, "q", 1)
	advance(ms, 2*time.Second)
	e.RunMaintenanceOnce(ctx) // per-queue age drops the 3 old; fresh one stays
	if mt, _ := e.Stats(ctx, "q"); mt.DeadLettered != 1 {
		t.Fatalf("per-queue age bound: want 1, got %d", mt.DeadLettered)
	}
}

// Round-3 §3.2: a DLQ that is UNDER its cap has nothing to purge — the cutoff query returns
// sql.ErrNoRows, which is the normal steady state, not a failure. It used to be logged as an
// ERROR, so a perfectly healthy broker cried wolf every 60 seconds; with the default cap of a
// million dead letters that is very nearly every broker.
//
// Captures the retention loop's log for BOTH bounds (count and bytes) and for both an empty and
// a populated-but-under-cap DLQ, and requires silence.
func TestDLQRetentionUnderCapLogsNoError(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name         string
		count        int
		maxBytes     int64
		deadLettered int
	}{
		{"count bound, empty DLQ", 100, 0, 0},
		{"count bound, under cap", 100, 0, 3},
		{"bytes bound, empty DLQ", 0, 1 << 20, 0},
		{"bytes bound, under cap", 0, 1 << 20, 3},
		{"both bounds, under cap", 100, 1 << 20, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			var logbuf bytes.Buffer
			var ms int64 = 1_700_000_000_000
			e, err := Open(ctx, Options{
				DB:                "file:" + filepath.Join(t.TempDir(), "mq.db"),
				Now:               func() int64 { return atomic.LoadInt64(&ms) },
				DisableBackground: true,
				DLQMaxCount:       c.count,
				DLQMaxBytes:       c.maxBytes,
				Logger:            slog.New(slog.NewTextHandler(&logbuf, &slog.HandlerOptions{Level: slog.LevelDebug})),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			mustQueue(t, e, "q", QueueConfig{DefaultTTLMs: 1000})
			if c.deadLettered > 0 {
				sendBodies(t, e, "q", c.deadLettered)
				advance(&ms, 2*time.Second) // TTL dead-letters them
			}

			e.RunMaintenanceOnce(ctx)
			e.RunMaintenanceOnce(ctx) // a second pass: the reviewer saw this repeat every minute

			if m, _ := e.Stats(ctx, "q"); m.DeadLettered != int64(c.deadLettered) {
				t.Errorf("an under-cap DLQ must not be purged: dead_lettered=%d, want %d", m.DeadLettered, c.deadLettered)
			}
			if out := logbuf.String(); strings.Contains(out, "level=ERROR") {
				t.Errorf("an under-cap DLQ logged an ERROR (it has simply nothing to purge):\n%s", out)
			}
		})
	}
}

func waitForQueueWaiter(t *testing.T, e *Engine, queue string) {
	t.Helper()
	dl := time.Now().Add(2 * time.Second)
	for {
		e.note.mu.Lock()
		waiting := e.note.chans[queue] != nil
		e.note.mu.Unlock()
		if waiting {
			return
		}
		if time.Now().After(dl) {
			t.Fatalf("timed out waiting for Receive waiter to park on %q", queue)
		}
		time.Sleep(time.Millisecond)
	}
}

// Removing a head-of-line blocker (Complete, CompleteBatch, Reject, or Cancel
// of a scheduled head) on an ordered queue or grouped standard queue must wake
// parked long-polling receivers immediately instead of stalling for WaitMs.
func TestOrderedQueueSettlementWakesLongPoll(t *testing.T) {
	ctx := context.Background()
	modes := []struct {
		name     string
		ordering OrderingMode
		groupID  string
	}{
		{"group_fifo", OrderGroupFIFO, "grp-a"},
		{"strict_fifo", OrderStrictFIFO, ""},
		{"standard_grouped", OrderStandard, "grp-a"},
	}
	verbs := []string{"complete", "complete_batch", "reject", "cancel"}

	for _, mode := range modes {
		for _, verb := range verbs {
			t.Run(mode.name+"/"+verb, func(t *testing.T) {
				e, _ := testEngine(t)
				mustQueue(t, e, "q", QueueConfig{
					LockDurationMs: 30_000,
					Ordering:       mode.ordering,
				})

				var headSeq int64
				var headMsg *Message
				var err error
				if verb == "cancel" {
					headSeq, err = e.Schedule(ctx, "q", OutMessage{Body: []byte("head"), GroupID: mode.groupID}, e.now()+60_000)
					if err != nil {
						t.Fatal(err)
					}
				} else {
					headSeq, err = e.SendOne(ctx, "q", OutMessage{Body: []byte("head"), GroupID: mode.groupID})
					if err != nil {
						t.Fatal(err)
					}
				}
				tailSeq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("tail"), GroupID: mode.groupID})
				if err != nil {
					t.Fatal(err)
				}
				if verb != "cancel" {
					got, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1})
					if err != nil || len(got) != 1 || got[0].SeqNumber != headSeq {
						t.Fatalf("claim head: msgs=%v err=%v", got, err)
					}
					headMsg = got[0]
				}

				type recvResult struct {
					msgs []*Message
					err  error
					dur  time.Duration
				}
				ch := make(chan recvResult, 1)
				go func() {
					t0 := time.Now()
					msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, WaitMs: 5000})
					ch <- recvResult{msgs: msgs, err: err, dur: time.Since(t0)}
				}()
				waitForQueueWaiter(t, e, "q")

				switch verb {
				case "complete":
					err = e.Complete(ctx, "q", headMsg.SeqNumber, headMsg.LockToken)
				case "complete_batch":
					res, berr := e.CompleteBatch(ctx, "q", []SettleItem{{SeqNumber: headMsg.SeqNumber, LockToken: headMsg.LockToken}})
					if berr != nil || len(res) != 1 || !res[0].Ok {
						t.Fatalf("CompleteBatch res=%+v err=%v", res, berr)
					}
				case "reject":
					err = e.Reject(ctx, "q", headMsg.SeqNumber, headMsg.LockToken, "poison", "")
				case "cancel":
					err = e.Cancel(ctx, "q", headSeq)
				}
				if err != nil {
					t.Fatalf("%s head: %v", verb, err)
				}

				select {
				case res := <-ch:
					if res.err != nil || len(res.msgs) != 1 || res.msgs[0].SeqNumber != tailSeq {
						t.Fatalf("long-poll after %s: msgs=%v err=%v want seq=%d", verb, res.msgs, res.err, tailSeq)
					}
					if res.dur >= time.Second {
						t.Fatalf("long-poll took %v after %s (expected immediate wakeup << 1s)", res.dur, verb)
					}
				case <-time.After(1500 * time.Millisecond):
					t.Fatalf("long-poll did not wake after %s on %s queue", verb, mode.name)
				}
			})
		}
	}

	t.Run("standard_ungrouped_complete_does_not_wake_idle", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{LockDurationMs: 30_000, Ordering: OrderStandard})
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("only")}); err != nil {
			t.Fatal(err)
		}
		head := recvOne(t, e, "q")
		wake, release := e.note.subscribe("q")
		defer release()
		if err := e.Complete(ctx, "q", head.SeqNumber, head.LockToken); err != nil {
			t.Fatal(err)
		}
		select {
		case <-wake:
			t.Fatal("ungrouped OrderStandard Complete must not spuriously wake idle long-pollers")
		default:
		}
	})

	t.Run("group_fifo_defer_keeps_successor_blocked", func(t *testing.T) {
		e, _ := testEngine(t)
		mustQueue(t, e, "q", QueueConfig{LockDurationMs: 30_000, Ordering: OrderGroupFIFO})
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("head"), GroupID: "g1"}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("tail"), GroupID: "g1"}); err != nil {
			t.Fatal(err)
		}
		head := recvOne(t, e, "q")
		wake, release := e.note.subscribe("q")
		defer release()
		if err := e.Defer(ctx, "q", head.SeqNumber, head.LockToken); err != nil {
			t.Fatal(err)
		}
		select {
		case <-wake:
			t.Fatal("Defer keeps the head-of-line blocker active and must not spuriously wake waiters")
		default:
		}
	})
}
