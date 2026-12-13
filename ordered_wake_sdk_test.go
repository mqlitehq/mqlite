package mqlite_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mqlitehq/mqlite"
	"github.com/mqlitehq/mqlite/server"
)

// TestSDKSettlementWakesParkedLongPollOverEveryTransport pins, through the public
// client API, that settling the head of an ordered group wakes a Receive that is
// already parked in its long poll. Without the wake the next message of the group
// waits for the whole poll (up to 20 seconds), which makes ordered queues look
// hung. The engine tests pin the same contract at a lower layer; this one fails
// first if the client, server or engine wiring stops delivering the wake.
func TestSDKSettlementWakesParkedLongPollOverEveryTransport(t *testing.T) {
	type mode struct {
		name     string
		ordering mqlite.OrderingMode
		group    string
	}
	modes := []mode{
		{"group_fifo", mqlite.OrderGroupFIFO, "g"},
		{"strict_fifo", mqlite.OrderStrictFIFO, ""},
		// A grouped message on a standard queue still blocks its group head.
		{"standard_grouped", "", "g"},
	}
	verbs := []string{"complete", "complete_batch", "reject"}

	for _, transport := range []string{"embedded", "http"} {
		for _, m := range modes {
			for _, verb := range verbs {
				m, verb, transport := m, verb, transport
				t.Run(fmt.Sprintf("%s/%s/%s", transport, m.name, verb), func(t *testing.T) {
					ctx := context.Background()
					eng, err := mqlite.OpenEmbedded(ctx, ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = eng.Close() })

					var receive func(context.Context, string, ...mqlite.RecvOpts) ([]*mqlite.Message, error)
					var completeBatch func(context.Context, string, ...*mqlite.Message) ([]mqlite.SettleResult, error)
					if transport == "http" {
						ts := httptest.NewServer(server.New(eng.Engine(), []string{"wake-test"}).Handler())
						t.Cleanup(ts.Close)
						remote, err := mqlite.Open(ctx, ts.URL, mqlite.WithToken("wake-test"))
						if err != nil {
							t.Fatal(err)
						}
						t.Cleanup(func() { _ = remote.Close() })
						receive, completeBatch = remote.Receive, remote.CompleteBatch
					} else {
						receive, completeBatch = eng.Receive, eng.CompleteBatch
					}

					if err := eng.CreateQueue(ctx, "q", mqlite.QueueConfig{LockDuration: 30 * time.Second, Ordering: m.ordering}); err != nil {
						t.Fatal(err)
					}
					headSeq, err := eng.SendOne(ctx, "q", mqlite.OutMessage{Body: []byte("head"), GroupID: m.group})
					if err != nil {
						t.Fatal(err)
					}
					tailSeq, err := eng.SendOne(ctx, "q", mqlite.OutMessage{Body: []byte("tail"), GroupID: m.group})
					if err != nil {
						t.Fatal(err)
					}
					head, err := receive(ctx, "q", mqlite.RecvOpts{Max: 1})
					if err != nil || len(head) != 1 || head[0].SequenceNumber != headSeq {
						t.Fatalf("claim head = %+v, %v", head, err)
					}

					type result struct {
						msgs []*mqlite.Message
						err  error
						took time.Duration
					}
					done := make(chan result, 1)
					go func() {
						start := time.Now()
						msgs, err := receive(ctx, "q", mqlite.RecvOpts{Max: 1, Wait: 10 * time.Second})
						done <- result{msgs, err, time.Since(start)}
					}()
					// Let the poll find the group blocked and park. A poll that has
					// not parked yet would find the tail on its own and hide a
					// missing wake, so prove the wait is real first.
					select {
					case r := <-done:
						t.Fatalf("long poll returned before settlement: %+v, %v", r.msgs, r.err)
					case <-time.After(300 * time.Millisecond):
					}

					switch verb {
					case "complete":
						err = head[0].Complete(ctx)
					case "complete_batch":
						var res []mqlite.SettleResult
						res, err = completeBatch(ctx, "q", head[0])
						if err == nil && (len(res) != 1 || !res[0].Ok) {
							err = fmt.Errorf("CompleteBatch result = %+v", res)
						}
					case "reject":
						err = head[0].Reject(ctx, mqlite.RejectOpts{Reason: "poison"})
					}
					if err != nil {
						t.Fatalf("%s: %v", verb, err)
					}

					select {
					case r := <-done:
						if r.err != nil || len(r.msgs) != 1 || r.msgs[0].SequenceNumber != tailSeq {
							t.Fatalf("parked long poll got %+v, %v; want tail seq %d", r.msgs, r.err, tailSeq)
						}
						if r.took > 3*time.Second {
							t.Fatalf("parked long poll took %v after %s; want an immediate wake", r.took, verb)
						}
					case <-time.After(5 * time.Second):
						t.Fatalf("parked long poll was not woken by %s", verb)
					}
				})
			}
		}
	}
}
