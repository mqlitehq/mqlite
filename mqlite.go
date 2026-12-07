// Package mqlite is the native Go SDK for mqlite (design §17.1). The same method
// set drives two modes:
//
//	Open         — a remote client talking to an mqlite broker over HTTP.
//	OpenEmbedded — the queue engine in-process (like goqite), with same-DB
//	               transactional enqueue and a one-line upgrade to a broker.
//
// Settlement methods hang off *Message so the lock token never leaks into user
// code, and receive comes in two tiers: low-level Receive (you settle) and
// high-level Receiver.Run (handler returns nil -> Complete, error -> Abandon).
package mqlite

import (
	"context"
	"fmt"
	"time"

	"github.com/mqlitehq/mqlite/engine"
	"github.com/mqlitehq/mqlite/wire"
)

// Re-exported sentinel errors so callers can use errors.Is on either mode.
var (
	ErrLockLost         = engine.ErrLockLost
	ErrUnauthenticated  = engine.ErrUnauthenticated
	ErrPermissionDenied = engine.ErrPermissionDenied
	ErrKeyConflict      = engine.ErrKeyConflict
	ErrOutcomeUnknown   = engine.ErrOutcomeUnknown
	// ErrUnavailable reports temporary overload, backpressure, or broker draining
	// when no mutation was committed. Unlike ErrOutcomeUnknown, callers may retry
	// with backoff (and honor any Retry-After header from the broker).
	ErrUnavailable          = engine.ErrUnavailable
	ErrInvalidArgument      = engine.ErrInvalidArgument
	ErrNotFound             = engine.ErrNotFound
	ErrUnsupported          = engine.ErrUnsupported
	ErrQueueNotFound        = engine.ErrQueueNotFound
	ErrDedupConflict        = engine.ErrDedupConflict
	ErrMessageTooLarge      = engine.ErrMessageTooLarge
	ErrNameConflict         = engine.ErrNameConflict
	ErrQueueNotEmpty        = engine.ErrQueueNotEmpty
	ErrSubscriptionNotFound = engine.ErrSubscriptionNotFound
	ErrSubscriptionNotEmpty = engine.ErrSubscriptionNotEmpty
	ErrSubscriptionLimit    = engine.ErrSubscriptionLimit
	ErrGroupRequired        = engine.ErrGroupRequired
	// ErrDBLocked is returned by OpenEmbedded when the local file DB is already open
	// in another process: embedded mode is single-process, single-writer (MQLITE-6).
	ErrDBLocked = engine.ErrDBLocked
	// ErrClosed is returned by an operation that starts during or after Close: once Close begins,
	// new work is refused immediately rather than racing a store being torn down (round-8).
	ErrClosed = engine.ErrClosed
)

// OrderingMode mirrors engine.OrderingMode for queue-level delivery ordering.
type OrderingMode = engine.OrderingMode

const (
	OrderStandard   = engine.OrderStandard
	OrderGroupFIFO  = engine.OrderGroupFIFO
	OrderStrictFIFO = engine.OrderStrictFIFO
)

// State mirrors engine.State for Peek filtering.
type State = engine.State

const (
	Active       = engine.StateActive
	Locked       = engine.StateLocked
	Deferred     = engine.StateDeferred
	Scheduled    = engine.StateScheduled
	DeadLettered = engine.StateDeadLettered
)

// Filter is a subscription filter (equality-AND + subject prefix).
type Filter = engine.Filter

// OutMessage is a message to send. Body is opaque; broker never parses it.
type OutMessage struct {
	Body      []byte
	MessageID string // dedup/idempotency key; empty -> body SHA-256 when dedup on
	// GroupID is an ordering/partition key (= SQS MessageGroupId, ASB SessionId):
	// same GroupID = strict in-order (FIFO per group); empty = own group (max
	// parallelism). NOT a consumer group — competing consumers just Receive the
	// same queue; peek-lock gives each message to exactly one.
	GroupID       string
	CorrelationID string
	ReplyTo       string // = ASB ReplyTo; opaque address the consumer should reply to
	Subject       string // = ASB Label
	ContentType   string
	Properties    map[string]string // custom KV (headers)
	TTL           time.Duration     // 0 -> queue default; positive values must be >=1ms; a positive queue default caps longer values
}

func validateOutMessageTTL(m OutMessage) error {
	if m.TTL < 0 {
		return fmt.Errorf("%w: message TTL cannot be negative", ErrInvalidArgument)
	}
	if m.TTL > 0 && m.TTL < time.Millisecond {
		return fmt.Errorf("%w: message TTL must be at least 1ms", ErrInvalidArgument)
	}
	return nil
}

func (m OutMessage) toEngine() engine.OutMessage {
	return engine.OutMessage{
		Body:          m.Body,
		MessageID:     m.MessageID,
		GroupID:       m.GroupID,
		CorrelationID: m.CorrelationID,
		ReplyTo:       m.ReplyTo,
		Subject:       m.Subject,
		ContentType:   m.ContentType,
		Properties:    m.Properties,
		TTLMs:         m.TTL.Milliseconds(),
	}
}

// QueueConfig configures a queue (durations as time.Duration).
type QueueConfig struct {
	LockDuration       time.Duration // 0 -> 30s default; otherwise 1s..1h
	MaxDeliveryCount   int           // ordinary claim budget; the final claim remains usable
	DefaultTTL         time.Duration // default and ceiling for message TTL; 0 -> unlimited
	DeadLetterOnExpire *bool
	DedupWindow        time.Duration
	Ordering           OrderingMode // "" -> standard
	// Per-queue DLQ retention overrides (MQLITE-29). For each: 0 -> inherit the
	// broker default; >0 -> this queue's drop-oldest bound; a negative value ->
	// explicitly unbounded (opt out of the default).
	DLQMaxAge   time.Duration
	DLQMaxCount int
	DLQMaxBytes int64
}

const (
	minQueueLockDuration = time.Second
	maxQueueLockDuration = time.Hour
)

func (c QueueConfig) toEngine() (engine.QueueConfig, error) {
	if c.LockDuration < 0 || c.LockDuration > 0 && (c.LockDuration < minQueueLockDuration || c.LockDuration > maxQueueLockDuration) {
		return engine.QueueConfig{}, fmt.Errorf(
			"%w: queue lock duration must be zero (30s default) or between 1s and 1h",
			ErrInvalidArgument,
		)
	}
	return engine.QueueConfig{
		LockDurationMs:     c.LockDuration.Milliseconds(),
		MaxDeliveryCount:   c.MaxDeliveryCount,
		DefaultTTLMs:       c.DefaultTTL.Milliseconds(),
		DeadLetterOnExpire: c.DeadLetterOnExpire,
		DedupWindowMs:      c.DedupWindow.Milliseconds(),
		Ordering:           c.Ordering,
		DLQMaxAgeMs:        c.DLQMaxAge.Milliseconds(),
		DLQMaxCount:        c.DLQMaxCount,
		DLQMaxBytes:        c.DLQMaxBytes,
	}, nil
}

// Metrics mirrors engine.Metrics with the same fields.
type Metrics = engine.Metrics

// Observation is the canonical broker and engine observation. Check Collection.State
// before interpreting queue gauges; process counters reset when the engine restarts.
type Observation = wire.ObserveResponse

// QueueInfo mirrors engine.QueueInfo. State is active or deleting.
type QueueInfo = engine.QueueInfo

// DeleteQueueOpts configures queue deletion.
type DeleteQueueOpts struct {
	Force bool // retire immediately and discard retained messages during bounded cleanup
}

// DeleteSubscriptionOpts configures subscription deletion.
type DeleteSubscriptionOpts struct {
	Force bool // retire immediately and discard retained messages during bounded cleanup
}

// SubscribeOptions configures a subscription's fixed lifetime. TTL is applied
// only when the subscription is first created: retries, filter updates and
// message activity never extend it. Zero leaves a new subscription permanent
// and preserves an existing subscription's lifetime.
type SubscribeOptions struct {
	TTL time.Duration
}

func (o SubscribeOptions) toEngine() (engine.SubscribeOptions, error) {
	if o.TTL < 0 {
		return engine.SubscribeOptions{}, fmt.Errorf("%w: subscription TTL cannot be negative", ErrInvalidArgument)
	}
	if o.TTL > 0 && o.TTL < time.Millisecond {
		return engine.SubscribeOptions{}, fmt.Errorf("%w: subscription TTL must be at least 1ms", ErrInvalidArgument)
	}
	return engine.SubscribeOptions{TTLMs: o.TTL.Milliseconds()}, nil
}

// DeleteResult reports whether physical removal is complete or cleanup is pending.
type DeleteResult = engine.DeleteResult

// SubscriptionInfo mirrors engine.SubscriptionInfo for the legacy complete,
// active-only inventory.
type SubscriptionInfo = engine.SubscriptionInfo

// SubscriptionPageItem is one lifecycle-aware entry in SubscriptionPage.
// State is active or deleting.
type SubscriptionPageItem = engine.SubscriptionPageItem

// ListSubscriptionsOptions configures a consistent subscription inventory page.
// Separate page requests may observe concurrent roster changes.
type ListSubscriptionsOptions = engine.ListSubscriptionsOptions

// SubscriptionPage is one current-snapshot page plus its exact scoped total and
// continuation cursor. A multi-request traversal is not a frozen snapshot.
type SubscriptionPage = engine.SubscriptionPage

// FilterTestResult mirrors engine.FilterTestResult — the dry-run of a filter expression.
type FilterTestResult = engine.FilterTestResult

// StatusInfo is a desensitized runtime snapshot of the backend (Client.Status /
// Embedded.Status): never a connection string or token — Location is a local path or a
// masked remote host. Version/Queues/Subscriptions come from the broker on the remote
// path; embedded fills what it can locally (Version is empty embedded).
type StatusInfo struct {
	Version       string `json:"version,omitempty"`
	Backend       string `json:"backend"`
	Remote        bool   `json:"remote"`
	Location      string `json:"location"`
	SchemaVersion string `json:"schema_version"`
	PingMs        int64  `json:"ping_ms"`
	DBSizeBytes   int64  `json:"db_size_bytes"` // local on-disk footprint; 0 for memory/remote
	Queues        int    `json:"queues"`
	Subscriptions int    `json:"subscriptions"`
	// ServerTimeMs is the broker engine clock used for TTL and other lifecycle deadlines.
	// Zero means unavailable, including when a remote broker predates this field.
	ServerTimeMs int64 `json:"server_time_ms,omitempty"`
	// Broker-only facts: zero/false in embedded mode, which has no process uptime and no auth.
	UptimeMs int64 `json:"uptime_ms"`
	Auth     bool  `json:"auth"`
}

// MaxRenewBatch is the most messages one RenewBatch call may renew. Renewal must fit in a single
// statement so that every Ok is decided against ONE clock reading rather than drifting across a
// chunked write — see engine.MaxRenewBatch. Ok does not promise the lease is still live when you
// read it; SettleResult.LockedUntil is the deadline that was committed, and that is what to pace
// yourself by. Receive hands out at most 256 messages, so a consumer never meets this cap by
// accident; a caller holding more renews in several calls.
const MaxRenewBatch = engine.MaxRenewBatch

// ── data-plane options ───────────────────────────────────────────────────────
//
// These are plain option structs passed as a trailing variadic argument: callers
// pass nothing for defaults, or a single literal to set fields. Construction and
// receiver/loop config (Open/OpenEmbedded/Receiver) keep their functional With…
// options — those configure the transport, not a single call.

// RecvOpts configures a Receive call.
type RecvOpts struct {
	Max        int           // most messages to claim (0 -> 1)
	Wait       time.Duration // long-poll wait (0 -> don't wait); capped at 20s
	AtMostOnce bool          // receive-and-delete (no lock, no settle)
	Attempt    string        // idempotency key; a live non-empty saved response also binds the AtMostOnce value
	Pick       []int64       // fetch these deferred seqs by seq instead of claiming
}

func (o RecvOpts) mode() engine.ReceiveMode {
	if o.AtMostOnce {
		return engine.ReceiveAndDelete
	}
	return engine.PeekLock
}

func (o RecvOpts) toEngine() engine.ReceiveOptions {
	max := o.Max
	if max <= 0 {
		max = 1
	}
	return engine.ReceiveOptions{MaxMessages: max, WaitMs: o.Wait.Milliseconds(), Mode: o.mode(), AttemptID: o.Attempt}
}

// SendOpts configures a SendOne call.
type SendOpts struct {
	At time.Time // schedule delivery for t (zero -> immediate)
}

// AbandonOpts configures a Message.Abandon call.
type AbandonOpts struct {
	Delay time.Duration // re-hide for this long before redelivery (backoff)
}

// RejectOpts configures a Message.Reject call.
type RejectOpts struct {
	Reason string // dead-letter reason
	Detail string // dead-letter description
}

// PeekOpts configures a Peek call.
type PeekOpts struct {
	From  int64 // start browsing at this seq
	State State // filter by state
	Max   int   // cap results
}

func (o PeekOpts) toEngine() engine.PeekOptions {
	return engine.PeekOptions{FromSeq: o.From, State: o.State, Max: o.Max}
}

// RedriveOpts configures a Redrive call.
type RedriveOpts struct {
	To        string        // target queue (empty -> back to source)
	Max       int           // cap how many messages move
	OlderThan time.Duration // only move messages older than this
	Rate      int           // throughput limit per second
}

// olderThanMs converts an age bound to ms without ever letting a NON-ZERO duration become 0
// (which the engine reads as "no bound" — an unrestricted destructive op). A negative maps
// to -1 so validation rejects it; a positive value under 1 ms rounds UP to 1 ms so it stays
// a real bound; only an exact zero (no bound requested) stays 0 (review 2026-07-12 round-2).
func olderThanMs(d time.Duration) int64 {
	switch {
	case d == 0:
		return 0
	case d < 0:
		return -1
	default:
		if ms := d.Milliseconds(); ms > 0 {
			return ms
		}
		return 1 // positive but sub-millisecond — round up so it never means "unbounded"
	}
}

func (o RedriveOpts) toEngine() engine.RedriveOptions {
	return engine.RedriveOptions{Target: o.To, Max: o.Max, OlderThanMs: olderThanMs(o.OlderThan), RatePerSec: o.Rate}
}

// PurgeOpts configures a Purge call.
type PurgeOpts struct {
	Max       int           // cap how many messages are deleted
	OlderThan time.Duration // only delete messages older than this
}

func (o PurgeOpts) toEngine() engine.RedriveOptions {
	return engine.RedriveOptions{Max: o.Max, OlderThanMs: olderThanMs(o.OlderThan)}
}

// firstOpt returns opts[0] or the zero value, the shared "trailing variadic"
// idiom for the option structs above.
func firstOpt[T any](opts []T) T {
	if len(opts) > 0 {
		return opts[0]
	}
	var zero T
	return zero
}

// settler is implemented by both the remote Client and the Embedded engine, so
// a *Message settles the same way regardless of transport.
type settler interface {
	complete(ctx context.Context, queue string, seq int64, token string) error
	abandon(ctx context.Context, queue string, seq int64, token string, delayMs int64) error
	reject(ctx context.Context, queue string, seq int64, token, reason, desc string) error
	deferMsg(ctx context.Context, queue string, seq int64, token string) error
	renew(ctx context.Context, queue string, seq int64, token string) error
}

// receiveSource is implemented by Client and Embedded so Receiver works on both.
type receiveSource interface {
	settler
	receiveOne(ctx context.Context, queue string, max int, waitMs int64, mode engine.ReceiveMode, attemptID string) ([]*Message, error)
}
