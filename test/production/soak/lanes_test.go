package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	mq "github.com/mqlitehq/mqlite"
)

// partialBatchAPI wraps an embedded client and caps the first non-empty
// Receive on a given queue so the soak lane exercises partial-batch AttemptID
// collection and exact per-chunk AttemptID replay.
type partialBatchAPI struct {
	*mq.Embedded
	firstCap   int
	cappedOnce bool
	attempts   []string
	breakAt    string // optional attempt ID whose replay intentionally omits 1 message
}

func (p *partialBatchAPI) Receive(ctx context.Context, q string, opts ...mq.RecvOpts) ([]*mq.Message, error) {
	var o mq.RecvOpts
	if len(opts) > 0 {
		o = opts[0]
	}
	p.attempts = append(p.attempts, o.Attempt)
	if !p.cappedOnce && o.Max > p.firstCap && p.firstCap > 0 {
		p.cappedOnce = true
		o.Max = p.firstCap
	}
	rows, err := p.Embedded.Receive(ctx, q, o)
	if err != nil {
		return nil, err
	}
	if p.breakAt != "" && o.Attempt == p.breakAt && len(rows) > 1 {
		return rows[:len(rows)-1], nil
	}
	return rows, nil
}

func TestSoakOrdinaryLanePartialAttemptBatchReplaysEachSubset(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	emb, err := mq.OpenEmbedded(ctx, "file:"+filepath.ToSlash(filepath.Join(t.TempDir(), "soak.db")), mq.WithoutBackground())
	if err != nil {
		t.Fatal(err)
	}
	defer emb.Close()

	seed := "partial-batch-test"
	q := queue(seed, "ordinary")
	if err := emb.CreateQueue(ctx, q, mq.QueueConfig{
		LockDuration:     15 * time.Second,
		MaxDeliveryCount: 3,
		DedupWindow:      5 * time.Minute,
	}); err != nil {
		t.Fatal(err)
	}

	evDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(evDir, "pending"), 0o755); err != nil {
		t.Fatal(err)
	}
	p := makePlan(seed, 0, 0, time.Now().UnixMilli())
	ledger, err := beginBatch(evDir, p)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.close()

	api := &partialBatchAPI{Embedded: emb, firstCap: 2}
	b := &batch{
		plan:      p,
		ledger:    ledger,
		api:       api,
		embedded:  emb,
		acked:     map[string]bool{},
		owners:    map[string]ownership{},
		sequences: map[string]string{},
		reset:     map[string]bool{},
		done:      map[string]bool{},
		hits:      map[string]bool{},
	}

	if err := b.sendAll(ctx); err != nil {
		t.Fatalf("sendAll: %v", err)
	}
	if err := b.ordinary(ctx, q); err != nil {
		t.Fatalf("ordinary with partial initial batch failed: %v", err)
	}
	if b.deliveries != 4 {
		t.Fatalf("deliveries=%d, want 4", b.deliveries)
	}
	if b.replays != 4 {
		t.Fatalf("replays=%d, want 4 (both partial chunks replayed)", b.replays)
	}
	baseAttempt := seed + "/ordinary/0"
	chunks := b.attemptChunks[baseAttempt]
	if len(chunks) != 2 || len(chunks[0].indices) != 2 || len(chunks[1].indices) != 2 {
		t.Fatalf("attemptChunks=%+v, want 2 chunks of 2 messages each", chunks)
	}
	if chunks[0].attempt != baseAttempt || chunks[1].attempt == baseAttempt {
		t.Fatalf("chunk attempt IDs did not separate fresh continuation: %+v", chunks)
	}
	st, err := emb.Stats(ctx, q)
	if err != nil || st.Total != 0 {
		t.Fatalf("stats after ordinary lane: %+v err=%v, want Total=0", st, err)
	}

	if err := ledger.close(); err != nil {
		t.Fatal(err)
	}
	if err := ledger.remove(); err != nil {
		t.Fatal(err)
	}

	// Falsification control: a replay that drops an item from its recorded subset must fail.
	p2 := makePlan(seed, 0, 1, time.Now().UnixMilli())
	ledger2, err := beginBatch(evDir, p2)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger2.close()
	apiBad := &partialBatchAPI{Embedded: emb, firstCap: 2}
	b2 := &batch{
		plan:      p2,
		ledger:    ledger2,
		api:       apiBad,
		embedded:  emb,
		acked:     map[string]bool{},
		owners:    map[string]ownership{},
		sequences: map[string]string{},
		reset:     map[string]bool{},
		done:      map[string]bool{},
		hits:      map[string]bool{},
	}
	if err := b2.sendAll(ctx); err != nil {
		t.Fatalf("sendAll(2): %v", err)
	}
	opts2 := mq.RecvOpts{Attempt: seed + "/ordinary/1"}
	if _, err := b2.receive(ctx, q, []int{0, 1, 2, 3}, 1, opts2, false); err != nil {
		t.Fatalf("initial partial receive(2): %v", err)
	}
	apiBad.breakAt = seed + "/ordinary/1"
	if _, err := b2.receive(ctx, q, []int{0, 1, 2, 3}, 1, opts2, true); err == nil {
		t.Fatal("truncated attempt replay unexpectedly succeeded")
	}
}
