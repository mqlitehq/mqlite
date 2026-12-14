package mqlite

import (
	"context"
	"fmt"
	"time"
)

// Message is a delivered message handle. The lock token is held internally so settlement
// through the Complete/Abandon/… methods can't be misrouted (§17.1); LockToken() exposes it
// for callers that must settle out of band (e.g. the CLI across processes).
type Message struct {
	SequenceNumber int64
	Body           []byte
	MessageID      string
	GroupID        string
	CorrelationID  string
	ReplyTo        string
	Subject        string
	ContentType    string
	Properties     map[string]string
	DeliveryCount  int
	EnqueuedAt     time.Time
	LockedUntil    time.Time

	queue     string
	lockToken string
	s         settler
	// localLockedUntil is the broker deadline mapped onto this process's
	// monotonic clock from an HTTP server-time observation (conservative lower
	// bound charging network uncertainty). localLockedUntilUpper is the
	// monotonic upper bound derived strictly from the broker's timestamp lower
	// bound (zero when no broker clock header was observed); once passed, the
	// broker lease is provably expired regardless of client clock skew.
	localLockedUntil           time.Time
	localLockedUntilUpper      time.Time
	localLeaseResponseRTT      time.Duration
	localLeaseCoarseClock      bool
	localLeaseClockUnavailable bool
}

// LockToken returns the Peek-Lock fencing token for this message. Normal SDK use never
// needs it — settle through the Complete/Abandon/… methods and the token stays internal.
// It is exposed for callers that must settle out of band across process boundaries (the
// `mqlite` CLI: receive with --no-ack, print the token, settle it in a later invocation
// via Client.Message / Embedded.Message). The same token is already in every Receive HTTP
// response, so this exposes nothing the wire protocol doesn't.
func (m *Message) LockToken() string { return m.lockToken }

// Complete removes a successfully-processed message.
func (m *Message) Complete(ctx context.Context) error {
	return m.s.complete(ctx, m.queue, m.SequenceNumber, m.lockToken)
}

// Abandon ends the current delivery attempt. Below the delivery limit the message
// becomes available again immediately or after the optional delay; at the limit it
// is dead-lettered instead. Delay must be zero or at least one millisecond.
func (m *Message) Abandon(ctx context.Context, opts ...AbandonOpts) error {
	o := firstOpt(opts)
	if o.Delay < 0 || o.Delay > 0 && o.Delay < time.Millisecond {
		return fmt.Errorf("%w: abandon delay must be zero or at least 1ms", ErrInvalidArgument)
	}
	return m.s.abandon(ctx, m.queue, m.SequenceNumber, m.lockToken, o.Delay.Milliseconds())
}

// Reject moves the message to the dead-letter state (optionally with a reason).
func (m *Message) Reject(ctx context.Context, opts ...RejectOpts) error {
	o := firstOpt(opts)
	return m.s.reject(ctx, m.queue, m.SequenceNumber, m.lockToken, o.Reason, o.Detail)
}

// Defer sets the message aside, to be retrieved later by SequenceNumber.
func (m *Message) Defer(ctx context.Context) error {
	return m.s.deferMsg(ctx, m.queue, m.SequenceNumber, m.lockToken)
}

// Renew extends this delivery's live lock lease without increasing DeliveryCount.
// It cannot revive an expired lease.
func (m *Message) Renew(ctx context.Context) error {
	return m.s.renew(ctx, m.queue, m.SequenceNumber, m.lockToken)
}
