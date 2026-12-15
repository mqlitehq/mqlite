package engine

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Engine is the embeddable queue core: a Store plus Service Bus semantics,
// independent of any network/transport (design §12.3). Both the in-process
// embedded API and the network broker drive this same type.
type Engine struct {
	db   *db
	note *notifier
	now  func() int64 // epoch ms; injectable for tests
	log  *slog.Logger // structured logging for background-loop failures (MQLITE-5)

	bgWG      sync.WaitGroup
	bgCancel  context.CancelFunc
	closed    chan struct{}
	closeOnce sync.Once

	maxMsgBytes      int64
	maxSubscriptions int

	dlqMaxAgeMs int64 // DLQ retention: drop dead letters older than this (0 = off)
	dlqMaxCount int   // DLQ retention: keep at most N dead letters per queue (0 = off)
	dlqMaxBytes int64 // DLQ retention: cap dead-letter body bytes per queue (0 = off)

	qmu    sync.RWMutex
	qcache map[string]queueRow
	tcache map[string][]target // remote topic routing cache, fenced in SQL on every fast write
	qepoch uint64              // invalidates cache fills racing metadata changes

	warmMu  sync.Mutex
	warming map[string]*routeWarmCall // deduplicates cold remote route warm-ups per address

	attemptFlightMu sync.Mutex
	attemptFlights  map[attemptFlightKey]*attemptFlight // deduplicates concurrent remote same-AttemptID claims/reclaims

	filterMu    sync.Mutex              // guards filterCache
	filterCache map[string]*filterEntry // compiled subscription filters, keyed by subscription

	commitMu                 sync.Mutex    // orders confirmed commits and their in-memory topology effects
	lifecycleWake            chan struct{} // coalesced durable-cleanup work; never closed
	uncertainLifecycleProbes atomic.Int32  // delayed discovery after an ambiguous remote delete commit
	observation              observations
}

// Options configures Open.
type Options struct {
	DB                string       // DB DSN: file:./mq.db | :memory: | libsql://host
	AuthToken         string       // injected from env; never compiled in
	Now               func() int64 // test clock (epoch ms)
	DisableBackground bool         // skip reaper/scheduler loops (tests)
	// PreserveUnexpiredLeases is retained for source compatibility. Open now
	// preserves live Peek-Lock deliveries by default, so setting this field is no
	// longer necessary. Resource lifecycle and message TTL remain authoritative.
	//
	// Deprecated: live leases are preserved unless ReclaimUnexpiredLeases is set.
	PreserveUnexpiredLeases bool
	// ReclaimUnexpiredLeases explicitly treats every live Peek-Lock delivery as an
	// orphan during Open. Use this only for an embedded owner that knows all of its
	// in-process handlers are gone. It invalidates their fencing tokens and can
	// dead-letter a message on its final delivery attempt.
	ReclaimUnexpiredLeases bool
	Synchronous            string // local SQLite PRAGMA synchronous: NORMAL(default)|FULL|OFF
	MaxMessageBytes        int64  // reject bodies larger than this; 0 -> 1 MiB (§11.4)
	MaxSubscriptions       int    // retained active + deleting subscriptions; 0 -> 10,000
	// DLQ retention bounds (MQLITE-21): a background pass drops dead letters
	// oldest-first past these. ONLY state='dead_lettered' is touched; 0 = that
	// dimension unbounded. Defaults are applied by the broker, not the engine.
	DLQMaxAgeMs int64        // dead letters older than this (by enqueued_at) are dropped
	DLQMaxCount int          // keep at most this many dead letters per queue (drop oldest)
	DLQMaxBytes int64        // cap total dead-letter body bytes per queue (drop oldest)
	Logger      *slog.Logger // background-loop failures log here; nil -> slog.Default()
}

const (
	// DefaultMaxMessageBytes is the default body-size cap (1 MiB, design §14-Q7).
	DefaultMaxMessageBytes = 1 << 20
	// DefaultMaxSubscriptions bounds retained subscription metadata and fan-out growth.
	// Deleting subscriptions continue to count until bounded cleanup removes them.
	DefaultMaxSubscriptions = 10_000
	// maxAddressNameBytes bounds newly created queue, topic and subscription
	// addresses, keeping stateless subscription cursors bounded and losslessly
	// JSON-encodable. Inventory and deletion still accept legacy stored topics.
	maxAddressNameBytes = 128
)

type queueRow struct {
	name             string
	kind             string
	lifecycleState   string
	lockDurationMs   int64
	maxDeliveryCount int
	defaultTTLMs     int64
	deadLetterOnExp  bool
	dedupWindowMs    int64
	ordering         OrderingMode
	expiresAtMs      int64
	// per-queue DLQ retention overrides (MQLITE-29): 0 = inherit engine default,
	// >0 = this queue's bound, -1 = explicitly unbounded.
	dlqMaxAgeMs int64
	dlqMaxCount int64
	dlqMaxBytes int64
}

// Open opens the store (initializing the schema), performs startup lease
// recovery according to Options, and starts background maintenance loops.
func Open(ctx context.Context, opts Options) (*Engine, error) {
	if opts.MaxSubscriptions < 0 {
		return nil, fmt.Errorf("%w: max subscriptions must not be negative", ErrInvalidArgument)
	}
	if opts.PreserveUnexpiredLeases && opts.ReclaimUnexpiredLeases {
		return nil, fmt.Errorf("%w: preserve and reclaim unexpired leases are mutually exclusive", ErrInvalidArgument)
	}
	d, err := openDB(ctx, opts.DB, opts.AuthToken, opts.Synchronous)
	if err != nil {
		return nil, err
	}
	if err := d.initSchema(ctx); err != nil {
		_ = d.close()
		return nil, err
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = func() int64 { return time.Now().UnixMilli() }
	}
	maxMsg := opts.MaxMessageBytes
	if maxMsg <= 0 {
		maxMsg = DefaultMaxMessageBytes
	}
	maxSubscriptions := opts.MaxSubscriptions
	if maxSubscriptions == 0 {
		maxSubscriptions = DefaultMaxSubscriptions
	}
	lg := opts.Logger
	if lg == nil {
		lg = slog.Default()
	}
	d.log = lg
	e := &Engine{
		db:               d,
		note:             newNotifier(),
		now:              nowFn,
		log:              lg,
		closed:           make(chan struct{}),
		lifecycleWake:    make(chan struct{}, 1),
		qcache:           map[string]queueRow{},
		tcache:           map[string][]target{},
		warming:          map[string]*routeWarmCall{},
		attemptFlights:   map[attemptFlightKey]*attemptFlight{},
		filterCache:      map[string]*filterEntry{},
		maxMsgBytes:      maxMsg,
		maxSubscriptions: maxSubscriptions,
		observation:      observations{started: nowFn(), background: !opts.DisableBackground},
		dlqMaxAgeMs:      opts.DLQMaxAgeMs,
		dlqMaxCount:      opts.DLQMaxCount,
		dlqMaxBytes:      opts.DLQMaxBytes,
	}
	if err := e.initializeObservations(ctx); err != nil {
		_ = d.close()
		return nil, err
	}
	// Expiry is pre-authorized forced deletion. Persist one bounded due batch before
	// lifecycle cleanup and crash recovery; all remaining expired rows are still
	// fenced immediately by their absolute timestamps.
	expiredChanged, expiryPending, expiryErr := e.transitionExpiredSubscriptionsPass(ctx)
	if expiryErr != nil && !errors.Is(expiryErr, ErrOutcomeUnknown) {
		_ = d.close()
		return nil, fmt.Errorf("subscription expiry: %w", expiryErr)
	}
	// A forced deletion is durable. Resume one bounded pass before crash recovery
	// so deleting queues never have their old locks revived on restart. Remember
	// unfinished/error work for the event-driven worker started below.
	lifecyclePending := e.maintainLifecyclePass(ctx)

	// Safe startup recovery preserves every unexpired fencing token by default.
	// The process opening this database cannot prove that another process did not
	// hand the token to a still-running remote or out-of-process handler. Embedded
	// owners that can prove all handlers died may explicitly reclaim live leases.
	// In either mode delivery_count was already incremented at claim, and the
	// existing max-delivery transition remains the boundary.
	recoveryLeaseFilter := " AND locked_until<=?"
	if opts.ReclaimUnexpiredLeases {
		recoveryLeaseFilter = ""
	}
	if err := e.mutateMessagesFresh(ctx, "recovered", `
		UPDATE messages SET
		    state = CASE WHEN delivery_count >= (SELECT max_delivery_count FROM queues WHERE name=messages.queue)
		                 THEN 'dead_lettered' ELSE 'active' END,
		    locked_until = 0, lock_token = NULL,
		    dead_letter_reason = CASE WHEN delivery_count >= (SELECT max_delivery_count FROM queues WHERE name=messages.queue)
		                              THEN 'MaxDeliveryCountExceeded' ELSE dead_letter_reason END
		 WHERE state='locked'`+recoveryLeaseFilter+`
		   AND queue IN (SELECT name FROM queues
		                 WHERE lifecycle_state='active' AND (expires_at=0 OR expires_at>?))`,
		func() []any {
			now := e.now()
			if opts.ReclaimUnexpiredLeases {
				return []any{now}
			}
			return []any{now, now}
		}); err != nil {
		_ = d.close()
		return nil, fmt.Errorf("crash recovery: %w", err)
	}

	if !opts.DisableBackground {
		var bgctx context.Context
		bgctx, e.bgCancel = context.WithCancel(context.Background())
		e.startBackground(bgctx)
		if expiredChanged > 0 || expiryPending || lifecyclePending {
			e.signalLifecycle()
		}
	}
	return e, nil
}

const closeDrainGrace = 5 * time.Second

// Close stops the background workers and shuts the store down. It refuses new operations immediately
// (they get ErrClosed) and then waits for the operations already in flight — a statement executing, a
// transaction committing — to finish before releasing the single-writer file lock, so the lock is
// never dropped out from under a live write.
//
// Admitted operations get up to five seconds to finish before background contexts are canceled.
// This is not a deadline for Close: it still joins admitted foreground work and background cleanup.
//
// Because it waits for in-flight work, Close MUST NOT be called from inside an operation it would
// wait for — in particular, not from within an Engine.Tx callback (see Tx). Doing so deadlocks.
func (e *Engine) Close() error {
	var err error
	e.closeOnce.Do(func() {
		// Shut the admission gate BEFORE draining the background workers: that drain can be slow (a
		// maintenance pass may be inside an uninterruptible vacuum or a large retention delete), and
		// an external Send/Tx arriving during it must fail fast with ErrClosed, not be admitted and
		// left to keep Close waiting (round-8 P2). db.close() then waits for the ops already in flight.
		e.db.beginClosing()
		// Wake the long-poll waiters NOW, not after the background drain: a Receive parked on the
		// notifier holds no admission (deliberately — Close must not wait 20s for it), so nothing
		// else would ever wake it and it would sleep out its full window against a closed engine
		// (round-8).
		close(e.closed)
		// beginClosing forbids further inFlight.Add calls under the admission mutex.
		// Allow an admitted COMMIT to acknowledge before canceling its background
		// context; otherwise an ordinary shutdown can manufacture ErrOutcomeUnknown.
		drained := make(chan struct{})
		go func() {
			e.db.inFlight.Wait()
			close(drained)
		}()
		timer := time.NewTimer(closeDrainGrace)
		select {
		case <-drained:
		case <-timer.C:
		}
		timer.Stop()
		if e.bgCancel != nil {
			e.bgCancel()
		}
		e.bgWG.Wait()
		err = e.db.close()
		// The grace only delays background cancellation. db.close still joins all
		// admitted work, so the sole admission-wait goroutine must join as well.
		<-drained
	})
	return err
}

// Remote reports whether the underlying store is a remote Turso/libSQL DB.
func (e *Engine) Remote() bool { return e.db.remote }

// ── queue metadata ──────────────────────────────────────────────────────────

// CreateQueue creates a queue (idempotent on name; updates config if exists).
// validateQueueConfig rejects a request that would otherwise hit a SQLite CHECK or
// NOT NULL constraint and surface as an opaque 500. The enum/name guards are
// centralized here so BOTH CreateQueue and Subscribe fail loud with a typed
// ErrInvalidArgument (→ 400) — agent-facing APIs must fail predictably (MQLITE-86 / D5).
func validateQueueConfig(name string, cfg QueueConfig) error {
	if err := validateAddressName("queue", name); err != nil {
		return err
	}
	if cfg.LockDurationMs < 0 || cfg.LockDurationMs > 0 && (cfg.LockDurationMs < minQueueLockDurationMs || cfg.LockDurationMs > maxQueueLockDurationMs) {
		return fmt.Errorf("%w: queue lock duration must be zero (30s default) or between 1s and 1h", ErrInvalidArgument)
	}
	switch cfg.Kind {
	case "", "queue", "subscription":
	default:
		return fmt.Errorf("%w: unknown kind %q (want \"queue\" or \"subscription\")", ErrInvalidArgument, cfg.Kind)
	}
	switch cfg.Ordering {
	case "", OrderStandard, OrderGroupFIFO, OrderStrictFIFO:
	default:
		return fmt.Errorf("%w: unknown ordering_mode %q (want standard, group_fifo or strict_fifo)", ErrInvalidArgument, cfg.Ordering)
	}
	return nil
}

func validateAddressName(kind, name string) error {
	if name == "" {
		return fmt.Errorf("%w: %s name required", ErrInvalidArgument, kind)
	}
	if len(name) > maxAddressNameBytes || !utf8.ValidString(name) {
		return fmt.Errorf("%w: %s name must be valid UTF-8 and at most %d bytes", ErrInvalidArgument, kind, maxAddressNameBytes)
	}
	return nil
}

func (e *Engine) CreateQueue(ctx context.Context, name string, cfg QueueConfig) error {
	if err := validateQueueConfig(name, cfg); err != nil {
		return err
	}
	if err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		now := e.now()
		return e.createQueueTx(ctx, tx, name, cfg, true, false, 0, now)
	}); err != nil {
		if errors.Is(err, ErrOutcomeUnknown) {
			e.invalidateQueue(name)
			e.fenceUncertainObservation()
		}
		return err
	}
	e.invalidateQueue(name)
	return nil
}

// DeleteQueue removes an empty plain queue. An accepted deletion returns nil
// whether bounded physical cleanup completed in this call or continues in the
// background. DeleteQueueWithOptions exposes the detailed state and the explicit
// force-discard option.
func (e *Engine) DeleteQueue(ctx context.Context, name string) error {
	_, err := e.DeleteQueueWithOptions(ctx, name, DeleteOptions{})
	return err
}

// createQueueTx is CreateQueue's body bound to a transaction so callers
// (CreateQueue, Subscribe) keep the name guards and insert atomic.
//
// Queue, subscription and topic names share ONE flat namespace and must stay
// disjoint (MQLITE-57): a queue and topic sharing one address would
// make Send routing ambiguous. Refuse the collision at creation so every valid
// name has exactly one meaning.
// The upsert path for an existing queue of the same name stays open ONLY for
// the same kind: a plain CreateQueue over a subscription's backing queue (or a
// kind='subscription' request over a plain queue) is rejected rather than
// silently retuning an entity the caller doesn't think they own. CreateQueue may
// reconfigure an existing, mapped subscription backing queue, but only Subscribe
// may create one: this prevents public creation of unreachable orphan metadata.
// createQueueTx creates the queue `name`, or — when overwrite is true — reconfigures an
// existing one from cfg (CreateQueue's documented "update config if exists" contract).
// overwrite=false only ensures the row exists and never touches an existing queue's config:
// Subscribe uses it so re-subscribing (a filter update) can't reset the backing queue's
// lock/delivery/TTL/dedup/ordering/DLQ settings (MQLITE-73). The name guards run either way.
func (e *Engine) createQueueTx(ctx context.Context, tx *txn, name string, cfg QueueConfig, overwrite, fromSubscribe bool, expiresAtMs, now int64) error {
	// Central guard: also runs for Subscribe's backing-queue creation, so a bad name
	// or enum can't reach the INSERT and CHECK-fault into a 500 (MQLITE-86).
	if err := validateQueueConfig(name, cfg); err != nil {
		return err
	}
	kind := cfg.Kind
	if kind == "" {
		kind = "queue"
	}
	var one int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM subscriptions WHERE topic=? LIMIT 1`, name).Scan(&one)
	if err == nil {
		return fmt.Errorf("%w: %q is already a topic", ErrNameConflict, name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var existingKind, lifecycleState string
	var existingExpiresAt int64
	err = tx.QueryRowContext(ctx,
		`SELECT kind,lifecycle_state,expires_at FROM queues WHERE name=?`, name).
		Scan(&existingKind, &lifecycleState, &existingExpiresAt)
	if err == nil && existingKind != kind {
		return fmt.Errorf("%w: %q is already a %s", ErrNameConflict, name, existingKind)
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	newQueue := errors.Is(err, sql.ErrNoRows)
	if !newQueue && (lifecycleState != "active" || existingExpiresAt > 0 && existingExpiresAt <= now) {
		return fmt.Errorf("%w: queue name is reserved until cleanup completes", ErrNameConflict)
	}
	if kind == "subscription" {
		if newQueue && !fromSubscribe {
			return fmt.Errorf("%w: create subscriptions with Subscribe", ErrInvalidArgument)
		}
		if !newQueue && overwrite && !fromSubscribe {
			var mapped int
			err := tx.QueryRowContext(ctx,
				`SELECT 1 FROM subscriptions WHERE subscription=? LIMIT 1`, name).Scan(&mapped)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: subscription backing queue has no topic mapping", ErrInvalidArgument)
			}
			if err != nil {
				return err
			}
		}
	}
	lock := cfg.LockDurationMs
	if lock == 0 {
		lock = defaultQueueLockDurationMs
	}
	maxdc := cfg.MaxDeliveryCount
	if maxdc <= 0 {
		maxdc = 10
	}
	dle := 1
	if cfg.DeadLetterOnExpire != nil && !*cfg.DeadLetterOnExpire {
		dle = 0
	}
	ordering := cfg.Ordering
	if ordering == "" {
		ordering = OrderStandard
	}
	// One statement either way (Hrana wants one per exec). overwrite chooses the conflict
	// action: reconfigure (CreateQueue) vs leave an existing queue untouched (Subscribe).
	conflict := ` ON CONFLICT(name) DO NOTHING`
	if overwrite {
		conflict = ` ON CONFLICT(name) DO UPDATE SET
		    lock_duration_ms=excluded.lock_duration_ms,
		    max_delivery_count=excluded.max_delivery_count,
		    default_ttl_ms=excluded.default_ttl_ms,
		    dead_letter_on_expire=excluded.dead_letter_on_expire,
		    dedup_window_ms=excluded.dedup_window_ms,
		    ordering_mode=excluded.ordering_mode,
		    dlq_max_age_ms=excluded.dlq_max_age_ms,
		    dlq_max_count=excluded.dlq_max_count,
		    dlq_max_bytes=excluded.dlq_max_bytes,
		    updated_at=excluded.updated_at`
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO queues (name,kind,lock_duration_ms,max_delivery_count,default_ttl_ms,
		                    dead_letter_on_expire,dedup_window_ms,ordering_mode,
		                    dlq_max_age_ms,dlq_max_count,dlq_max_bytes,expires_at,created_at,updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`+conflict,
		name, kind, lock, maxdc, cfg.DefaultTTLMs, dle, cfg.DedupWindowMs, string(ordering),
		cfg.DLQMaxAgeMs, cfg.DLQMaxCount, cfg.DLQMaxBytes, expiresAtMs, now, now)
	if err != nil {
		return err
	}
	if newQueue {
		tx.rememberQueue(name)
	}
	return err
}

// Subscribe registers subscription `name` under `topic`, creating the
// subscription's backing queue and the fan-out mapping (§10.1).
//
// Names are guarded in BOTH directions so queue, subscription and topic names
// stay one disjoint namespace (MQLITE-57; ASB works the same way — entities
// share a namespace and same-name creation conflicts):
//   - the subscription name must not belong to a plain queue or to a different
//     topic's subscription — reusing it would silently merge two delivery
//     targets into one backing queue (a pub/sub isolation breach);
//   - the TOPIC name must not belong to any existing queue or subscription —
//     otherwise queue and fan-out routing would share one address and a Send
//     could not resolve it unambiguously;
//   - topic == name is rejected: it would make the backing queue's own name
//     resolve as the topic.
//
// Per-topic-scoped subscription naming (reusing a name across topics) was
// considered and rejected in favor of this flat disjoint namespace — it moves
// the ambiguity into addressing instead of removing it.
func (e *Engine) Subscribe(ctx context.Context, topic, name string, filter *Filter) error {
	return e.SubscribeWithOptions(ctx, topic, name, filter, SubscribeOptions{})
}

// SubscribeOptions controls creation-only subscription properties. TTLMs is a
// fixed lifetime measured from the first successful creation. Zero creates a
// permanent subscription and, on a retry, preserves any existing lifetime.
type SubscribeOptions struct {
	TTLMs int64
}

// SubscribeWithOptions registers a subscription with an optional fixed
// lifetime. Re-subscribing may update the filter but never extends or changes
// the lifetime: an omitted TTL preserves it, the same positive TTL is
// idempotent, and a different positive TTL is rejected before any mutation.
func (e *Engine) SubscribeWithOptions(ctx context.Context, topic, name string, filter *Filter, opts SubscribeOptions) error {
	if err := validateAddressName("topic", topic); err != nil {
		return err
	}
	if err := validateAddressName("subscription", name); err != nil {
		return err
	}
	if topic == name {
		return fmt.Errorf("%w: subscription %q cannot use its own topic's name", ErrNameConflict, name)
	}
	if opts.TTLMs < 0 {
		return fmt.Errorf("%w: subscription TTL must not be negative", ErrInvalidArgument)
	}
	// Validate the filter expression up front: a bad one is rejected here
	// (ErrInvalidFilter -> 400) with the precise compiler error and never stored.
	if filter != nil {
		if _, err := compileFilter(filter.Expr); err != nil {
			return err
		}
	}
	var fj sql.NullString
	if filter != nil {
		b, err := json.Marshal(filter)
		if err != nil {
			return err
		}
		fj = sql.NullString{String: string(b), Valid: true}
	}
	// Guards + backing-queue upsert + mapping upsert run in ONE transaction so a
	// concurrent CreateQueue/Subscribe can't slip between check and insert (the
	// local single connection serializes anyway; the remote pool does not).
	if err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		now := e.now()
		if now < 0 {
			return fmt.Errorf("%w: engine clock must be a non-negative Unix epoch millisecond", ErrInvalidArgument)
		}
		if opts.TTLMs > 0 && now > math.MaxInt64-opts.TTLMs {
			return fmt.Errorf("%w: subscription TTL overflows its absolute expiration", ErrInvalidArgument)
		}
		expiresAtMs := int64(0)
		if opts.TTLMs > 0 {
			expiresAtMs = now + opts.TTLMs
		}
		mappingExists := false
		var topicKind string
		err := tx.QueryRowContext(ctx,
			`SELECT kind FROM queues WHERE name=?`, topic).Scan(&topicKind)
		if err == nil {
			return fmt.Errorf("%w: topic %q is already a %s", ErrNameConflict, topic, topicKind)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var existingKind, lifecycleState sql.NullString
		var existingExpiresAt sql.NullInt64
		if err := tx.QueryRowContext(ctx,
			`SELECT kind,lifecycle_state,expires_at FROM queues WHERE name=?`, name).
			Scan(&existingKind, &lifecycleState, &existingExpiresAt); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if existingKind.Valid {
			if existingKind.String != "subscription" {
				return fmt.Errorf("%w: %q is already a queue", ErrNameConflict, name)
			}
			if lifecycleState.String != "active" || (existingExpiresAt.Int64 > 0 && existingExpiresAt.Int64 <= now) {
				return fmt.Errorf("%w: subscription name is reserved until cleanup completes", ErrNameConflict)
			}
			var mappedTopic string
			var firstCreatedAt int64
			err := tx.QueryRowContext(ctx,
				`SELECT topic,created_at FROM subscriptions WHERE subscription=? LIMIT 1`, name).
				Scan(&mappedTopic, &firstCreatedAt)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if err == nil && mappedTopic != topic {
				return fmt.Errorf("%w: subscription %q already exists under topic %q",
					ErrNameConflict, name, mappedTopic)
			}
			mappingExists = err == nil
			if mappingExists && opts.TTLMs > 0 {
				if existingExpiresAt.Int64 == 0 || firstCreatedAt > math.MaxInt64-opts.TTLMs ||
					firstCreatedAt+opts.TTLMs != existingExpiresAt.Int64 {
					return fmt.Errorf("%w: subscription TTL is fixed after creation", ErrNameConflict)
				}
			}
		}
		// createQueueTx additionally rejects a subscription name that is itself a
		// live topic — the same shadowing hazard from the other side.
		if err := e.createQueueTx(ctx, tx, name, QueueConfig{Kind: "subscription"}, false, true, expiresAtMs, now); err != nil {
			return err
		}
		if !mappingExists {
			var retained int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM subscriptions`).Scan(&retained); err != nil {
				return err
			}
			limit := e.maxSubscriptions
			if limit == 0 { // keep directly-constructed test engines on the documented default
				limit = DefaultMaxSubscriptions
			}
			if retained >= limit {
				return fmt.Errorf("%w: maximum %d retained subscriptions", ErrSubscriptionLimit, limit)
			}
			// Repairing an old orphan backing row is equivalent to its first
			// successful subscription creation, so this transaction establishes
			// the requested fixed expiration together with the new mapping.
			if existingKind.Valid {
				if _, err := tx.ExecContext(ctx, `UPDATE queues SET expires_at=?,updated_at=? WHERE name=?`, expiresAtMs, now, name); err != nil {
					return err
				}
			}
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO subscriptions (topic,subscription,filter_json,created_at)
			VALUES (?,?,?,?)
			ON CONFLICT(topic,subscription) DO UPDATE SET filter_json=excluded.filter_json`,
			topic, name, fj, now)
		return err
	}); err != nil {
		if errors.Is(err, ErrOutcomeUnknown) {
			e.invalidateTopicSubscription(topic, name)
			e.fenceUncertainObservation()
		}
		return err
	}
	e.invalidateTopicSubscription(topic, name)
	// A re-subscribe may have changed the filter — drop any cached program so the
	// next publish recompiles from the freshly stored expression.
	e.invalidateFilter(name)
	return nil
}

// SubscriptionInfo describes one topic→subscription mapping and its filter.
type SubscriptionInfo struct {
	Topic string `json:"topic"`
	Name  string `json:"name"`
	Expr  string `json:"expr,omitempty"` // the filter expression; "" = match all
}

// SubscriptionPageItem is one subscription in the lifecycle-aware paged
// inventory. State is active or deleting.
type SubscriptionPageItem struct {
	Topic       string `json:"topic"`
	Name        string `json:"name"`
	Expr        string `json:"expr,omitempty"` // the filter expression; "" = match all
	State       string `json:"state"`
	CreatedAtMs int64  `json:"created_at_ms"`
	ExpiresAtMs int64  `json:"expires_at_ms"`
}

// ListSubscriptionsOptions controls a bounded subscription inventory page.
// After is the opaque NextAfter cursor returned by the preceding request. Total
// and Subscriptions are read from one snapshot; later pages may observe changes.
type ListSubscriptionsOptions struct {
	Topic           string
	After           string
	Limit           int
	IncludeDeleting bool
}

// SubscriptionPage is one keyset-ordered inventory page from a consistent
// current snapshot. Total is the exact number of subscriptions in the requested
// scope before applying After; separate page requests do not share a snapshot.
type SubscriptionPage struct {
	Subscriptions []SubscriptionPageItem `json:"subscriptions"`
	Total         int                    `json:"total"`
	NextAfter     string                 `json:"next_after,omitempty"`
}

const (
	defaultSubscriptionPageSize = 100
	maxSubscriptionPageSize     = 1000
	subscriptionCursorVersion   = 1
	maxSubscriptionCursorBytes  = 1 << 20
)

type subscriptionCursor struct {
	Version         int    `json:"v"`
	Topic           string `json:"topic"`
	Name            string `json:"name"`
	Scope           string `json:"scope,omitempty"`
	IncludeDeleting bool   `json:"include_deleting,omitempty"`
}

func decodeSubscriptionCursor(encoded string) (subscriptionCursor, error) {
	var cursor subscriptionCursor
	if encoded == "" || len(encoded) > maxSubscriptionCursorBytes {
		return cursor, fmt.Errorf("%w: invalid subscription cursor", ErrInvalidArgument)
	}
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return cursor, fmt.Errorf("%w: invalid subscription cursor", ErrInvalidArgument)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cursor); err != nil {
		return subscriptionCursor{}, fmt.Errorf("%w: invalid subscription cursor", ErrInvalidArgument)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return subscriptionCursor{}, fmt.Errorf("%w: invalid subscription cursor", ErrInvalidArgument)
	}
	return cursor, nil
}

func subscriptionInfo(topic, name string, filterJSON sql.NullString) SubscriptionInfo {
	info := SubscriptionInfo{Topic: topic, Name: name}
	if filterJSON.Valid && filterJSON.String != "" {
		var filter Filter
		if json.Unmarshal([]byte(filterJSON.String), &filter) == nil {
			info.Expr = filter.Expr
		}
	}
	return info
}

func subscriptionPageItem(topic, name, state string, filterJSON sql.NullString, createdAtMs, expiresAtMs int64) SubscriptionPageItem {
	legacy := subscriptionInfo(topic, name, filterJSON)
	return SubscriptionPageItem{
		Topic: legacy.Topic, Name: legacy.Name, Expr: legacy.Expr, State: state,
		CreatedAtMs: createdAtMs, ExpiresAtMs: expiresAtMs,
	}
}

// ListSubscriptions returns every active, unexpired subscription with its topic and
// filter expression, ordered by topic then name. (ListQueues shows the backing queues;
// this exposes the topic membership + filter that ListQueues does not.)
//
// Compatibility note: use ListSubscriptionsWithOptions for bounded inventory and
// lifecycle reconciliation, including deleting name reservations.
func (e *Engine) ListSubscriptions(ctx context.Context) ([]SubscriptionInfo, error) {
	var out []SubscriptionInfo
	err := e.db.queryFresh(ctx, `
		SELECT s.topic,s.subscription,s.filter_json
		FROM subscriptions s JOIN queues q ON q.name=s.subscription
		WHERE q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?)
		ORDER BY s.topic,s.subscription`,
		func() []any {
			out = out[:0]
			return []any{e.now()}
		},
		func(rows *sql.Rows) error {
			for rows.Next() {
				var topic, sub string
				var fj sql.NullString
				if err := rows.Scan(&topic, &sub, &fj); err != nil {
					return err
				}
				out = append(out, subscriptionInfo(topic, sub, fj))
			}
			return rows.Err()
		})
	return out, err
}

// ListSubscriptionsWithOptions returns one bounded keyset page. Active-only is
// the public default; IncludeDeleting exposes retained name reservations for
// management and reconciliation.
func (e *Engine) ListSubscriptionsWithOptions(ctx context.Context, opts ListSubscriptionsOptions) (SubscriptionPage, error) {
	if opts.Limit < 0 || opts.Limit > maxSubscriptionPageSize {
		return SubscriptionPage{}, fmt.Errorf("%w: subscription list limit must be between 0 and %d", ErrInvalidArgument, maxSubscriptionPageSize)
	}
	if opts.Limit == 0 {
		opts.Limit = defaultSubscriptionPageSize
	}

	var cursor subscriptionCursor
	if opts.After != "" {
		var err error
		cursor, err = decodeSubscriptionCursor(opts.After)
		if err != nil || cursor.Version != subscriptionCursorVersion || cursor.Name == "" ||
			cursor.Scope != opts.Topic || cursor.IncludeDeleting != opts.IncludeDeleting ||
			(opts.Topic != "" && cursor.Topic != opts.Topic) || (opts.Topic == "" && cursor.Topic == "") {
			return SubscriptionPage{}, fmt.Errorf("%w: invalid subscription cursor", ErrInvalidArgument)
		}
	}

	var page SubscriptionPage
	err := e.inReadTx(ctx, func(ctx context.Context, tx *txn) error {
		// Allocate the exact page ceiling on each transaction attempt. The item
		// includes lifecycle timestamps, so geometric append growth is otherwise
		// material for the common 100-row page.
		page = SubscriptionPage{Subscriptions: make([]SubscriptionPageItem, 0, opts.Limit+1)}
		now := e.now()
		where := ` WHERE 1=1`
		args := make([]any, 0, 7)
		if opts.Topic != "" {
			where += ` AND s.topic=?`
			args = append(args, opts.Topic)
		}
		if !opts.IncludeDeleting {
			where += ` AND q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?)`
			args = append(args, now)
		}
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM subscriptions s JOIN queues q ON q.name=s.subscription`+where,
			args...).Scan(&page.Total); err != nil {
			return err
		}
		if opts.After != "" {
			if opts.Topic != "" {
				where += ` AND s.subscription>?`
				args = append(args, cursor.Name)
			} else {
				where += ` AND (s.topic,s.subscription)>(?,?)`
				args = append(args, cursor.Topic, cursor.Name)
			}
		}
		args = append(args, opts.Limit+1)
		rows, err := tx.QueryContext(ctx, `
			SELECT s.topic,s.subscription,s.filter_json,
			       CASE WHEN q.lifecycle_state='active' AND q.expires_at>0 AND q.expires_at<=?
			            THEN 'deleting' ELSE q.lifecycle_state END,
			       s.created_at,q.expires_at
			FROM subscriptions s JOIN queues q ON q.name=s.subscription`+where+`
			ORDER BY s.topic,s.subscription LIMIT ?`, append([]any{now}, args...)...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var topic, name, state string
			var createdAtMs, expiresAtMs int64
			var filterJSON sql.NullString
			if err := rows.Scan(&topic, &name, &filterJSON, &state, &createdAtMs, &expiresAtMs); err != nil {
				_ = rows.Close()
				return err
			}
			page.Subscriptions = append(page.Subscriptions,
				subscriptionPageItem(topic, name, state, filterJSON, createdAtMs, expiresAtMs))
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if len(page.Subscriptions) > opts.Limit {
			page.Subscriptions = page.Subscriptions[:opts.Limit]
			last := page.Subscriptions[len(page.Subscriptions)-1]
			encoded, err := json.Marshal(subscriptionCursor{
				Version:         subscriptionCursorVersion,
				Topic:           last.Topic,
				Name:            last.Name,
				Scope:           opts.Topic,
				IncludeDeleting: opts.IncludeDeleting,
			})
			if err != nil {
				return err
			}
			page.NextAfter = base64.RawURLEncoding.EncodeToString(encoded)
		}
		return nil
	})
	return page, err
}

func (e *Engine) loadQueue(ctx context.Context, name string) (queueRow, error) {
	for {
		e.qmu.RLock()
		q, ok := e.qcache[name]
		epoch := e.qepoch
		e.qmu.RUnlock()
		if ok {
			return q, queueLiveAt(q, e.now())
		}
		if remoteQ, handled, err := e.loadQueueRemote(ctx, name); handled {
			if err != nil {
				return queueRow{}, err
			}
			q = remoteQ
		} else {
			var dle int
			var ordering string
			err := e.db.queryRowScan(ctx,
				[]any{&q.name, &q.kind, &q.lockDurationMs, &q.maxDeliveryCount, &q.defaultTTLMs, &dle, &q.dedupWindowMs, &ordering,
					&q.dlqMaxAgeMs, &q.dlqMaxCount, &q.dlqMaxBytes, &q.lifecycleState, &q.expiresAtMs},
				`SELECT `+queueSelectColumns+` FROM queues WHERE name=?`, name)
			if errors.Is(err, sql.ErrNoRows) {
				return queueRow{}, ErrQueueNotFound
			}
			if err != nil {
				return queueRow{}, err
			}
			q.deadLetterOnExp = dle != 0
			q.ordering = OrderingMode(ordering)
		}
		if err := queueLiveAt(q, e.now()); err != nil {
			return queueRow{}, err
		}
		e.qmu.Lock()
		if e.qepoch != epoch {
			e.qmu.Unlock()
			continue
		}
		e.qcache[name] = q
		e.qmu.Unlock()
		return q, nil
	}
}

// ListQueues lists all queues/subscriptions.
func (e *Engine) ListQueues(ctx context.Context) ([]QueueInfo, error) {
	collectionEpoch := e.observationEpoch()
	var out []QueueInfo
	err := e.db.queryFresh(ctx, `
		SELECT name,kind,lock_duration_ms,max_delivery_count,default_ttl_ms,dedup_window_ms,
		       CASE WHEN lifecycle_state='active' AND expires_at>0 AND expires_at<=?
		            THEN 'deleting' ELSE lifecycle_state END
		FROM queues ORDER BY name`,
		func() []any {
			out = out[:0]
			return []any{e.now()}
		},
		func(rows *sql.Rows) error {
			for rows.Next() {
				var qi QueueInfo
				if err := rows.Scan(&qi.Name, &qi.Kind, &qi.LockDurationMs, &qi.MaxDeliveryCount,
					&qi.DefaultTTLMs, &qi.DedupWindowMs, &qi.State); err != nil {
					return err
				}
				out = append(out, qi)
			}
			return rows.Err()
		})
	if err == nil {
		live := make(map[string]bool, len(out))
		for _, q := range out {
			if q.State == "active" {
				live[q.Name] = true
			}
		}
		e.observation.mu.Lock()
		e.observation.reconcileTopologyLocked(live, collectionEpoch)
		e.observation.mu.Unlock()
	}
	return out, err
}

// ── send / schedule ─────────────────────────────────────────────────────────

// SendOne enqueues one message, returning its seq_number. A dedup conflict
// (same id, different body) surfaces as ErrDedupConflict. Publishing to a topic
// that no subscription filter accepts is a valid no-op: it returns (0, nil).
func (e *Engine) SendOne(ctx context.Context, queue string, m OutMessage) (int64, error) {
	seqs, conflicts, err := e.sendTracked(ctx, queue, []OutMessage{m}, 0, StateActive)
	if err != nil {
		return 0, err
	}
	if seqs[0] == 0 && conflicts[0] { // 0 because of a dedup conflict, not a no-match
		return 0, ErrDedupConflict
	}
	return seqs[0], nil
}

// Send enqueues one or many messages in one transaction (§11.3 Batch).
func (e *Engine) Send(ctx context.Context, queue string, ms ...OutMessage) ([]int64, error) {
	if len(ms) == 0 {
		return nil, nil
	}
	return e.send(ctx, queue, ms, 0, StateActive)
}

// Schedule enqueues a message that becomes visible at `atMs` (epoch ms) (§8.7).
// As with SendOne, a dedup conflict surfaces as ErrDedupConflict while a publish that
// no subscription accepts is a no-op returning (0, nil).
func (e *Engine) Schedule(ctx context.Context, queue string, m OutMessage, atMs int64) (int64, error) {
	if err := validateScheduleTime(atMs, e.now()); err != nil {
		return 0, err
	}
	seqs, conflicts, err := e.sendTracked(ctx, queue, []OutMessage{m}, atMs, StateScheduled)
	if err != nil {
		return 0, err
	}
	if seqs[0] == 0 && conflicts[0] {
		return 0, ErrDedupConflict
	}
	return seqs[0], nil
}

// ScheduleBatch enqueues one or more messages to become visible at atMs, atomically: like
// Send, the whole batch commits in one transaction or none does — a mid-batch failure never
// leaves earlier items scheduled. A conflicting slot (same message_id, different body) comes
// back as seq 0 while the rest commit; a publish that matches no subscription is a valid
// no-op (seq 0). Use Schedule for a single message when you must tell a dedup conflict apart
// from a no-subscriber no-op.
func (e *Engine) ScheduleBatch(ctx context.Context, queue string, ms []OutMessage, atMs int64) ([]int64, error) {
	if len(ms) == 0 {
		return nil, nil
	}
	if err := validateScheduleTime(atMs, e.now()); err != nil {
		return nil, err
	}
	return e.send(ctx, queue, ms, atMs, StateScheduled)
}

// validateScheduleTime enforces future delivery against the ENGINE (broker) clock, so a
// schedule accepted/rejected decision doesn't depend on the caller's clock (a CLI on a
// skewed host would otherwise reject a broker-future time or accept a broker-past one —
// review 2026-07-12 P2-1 / codex). `schedule` is future delivery; use Send for immediate.
func validateScheduleTime(atMs, nowMs int64) error {
	if atMs <= nowMs {
		return fmt.Errorf("%w: scheduled time must be in the future (use Send for immediate delivery)", ErrInvalidArgument)
	}
	return nil
}

// Cancel deletes a scheduled message that has never been delivered (delivery_count=0)
// — the delayed-Send case. An over-max redelivery or a delayed-Abandon backoff can also
// sit in 'scheduled', but those rows have already been delivered and stay under the
// retry/DLQ discipline (max_delivery_count, Reject); Cancel must not silently remove
// them (MQLITE-66).
func (e *Engine) Cancel(ctx context.Context, queue string, seq int64) error {
	var hadGroup bool
	err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		hadGroup = false
		q, err := e.checkQueueLiveTx(ctx, tx, queue)
		if err != nil {
			return err
		}
		now := e.now()
		if err := queueLiveAt(q, now); err != nil {
			return err
		}
		var grp int
		err = tx.QueryRowContext(ctx, `
			DELETE FROM messages
			 WHERE id=? AND queue=? AND state='scheduled' AND delivery_count=0
			   AND EXISTS (SELECT 1 FROM queues cq
			                WHERE cq.name=messages.queue AND cq.lifecycle_state='active'
			                  AND (cq.expires_at=0 OR cq.expires_at>?))
			 RETURNING CASE WHEN group_id IS NULL THEN 0 ELSE 1 END`, seq, queue, now).Scan(&grp)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		hadGroup = grp != 0
		tx.record(queue, "canceled", 1)
		return nil
	})
	if err != nil {
		return err
	}
	if e.shouldNotifyOrderedSettlement(queue, hadGroup) {
		e.note.notify(queue)
	}
	return nil
}

// Compact reclaims free database pages to the OS (MQLITE-31). New local DBs use
// auto_vacuum=INCREMENTAL, so the default drives the incremental reclaim — a WAL checkpoint,
// incremental_vacuum to completion, then a second checkpoint that hands the truncated tail
// back to the OS (the same reclaimPages the background janitor runs) — bounded, no global
// lock, janitor-friendly. full=true runs a full `VACUUM`, which rewrites the whole file and
// holds a global write lock (a maintenance-window operation). Both are local-only — a remote
// Turso/libSQL store manages its own storage.
func (e *Engine) Compact(ctx context.Context, full bool) error {
	if e.Remote() {
		return errors.New("mqlite: compact is not supported on a remote (Turso/libSQL) store")
	}
	if full {
		_, err := e.db.exec(ctx, "VACUUM")
		return err
	}
	// Incremental: run the SAME reclaim the background janitor uses. A single Exec of
	// `PRAGMA incremental_vacuum` frees only one page and never checkpoints, so almost
	// nothing is returned to the OS and the file never shrinks (MQLITE-78).
	return e.reclaimPages(ctx)
}

// send is the shared enqueue path. forced state is 'active' or 'scheduled'.
func (e *Engine) send(ctx context.Context, name string, ms []OutMessage, atMs int64, forced State) ([]int64, error) {
	seqs, _, err := e.sendTracked(ctx, name, ms, atMs, forced)
	return seqs, err
}

func (e *Engine) invalidateQueue(name string) {
	e.qmu.Lock()
	if name != "" {
		delete(e.qcache, name)
		delete(e.tcache, name)
	}
	e.qepoch++
	e.qmu.Unlock()
}

func (e *Engine) invalidateTopicSubscription(topic, sub string) {
	e.qmu.Lock()
	if sub != "" {
		delete(e.qcache, sub)
		delete(e.tcache, sub)
	}
	if topic != "" {
		delete(e.tcache, topic)
	}
	e.qepoch++
	e.qmu.Unlock()
}

func (e *Engine) invalidateTopology(name string) {
	e.qmu.Lock()
	if name != "" {
		delete(e.qcache, name)
	}
	e.tcache = map[string][]target{}
	e.qepoch++
	e.qmu.Unlock()
}

func (e *Engine) rememberRemoteTargets(name string, targets []target, epoch uint64) {
	if !e.db.isRemoteHTTP() || len(targets) == 0 {
		return
	}
	copied := append([]target(nil), targets...)
	e.qmu.Lock()
	if e.qepoch == epoch {
		if e.tcache == nil {
			e.tcache = map[string][]target{}
		}
		e.tcache[name] = copied
	}
	e.qmu.Unlock()
}

// sendTracked is send with per-message dedup-conflict tracking. conflicts[i] is true
// only when message i was rejected by a dedup conflict (same id, different body) —
// distinct from a 0 seq because the message matched no subscription filter, which is
// a valid no-op. The single-message wrappers use this to avoid reporting a spurious
// ErrDedupConflict for a publish that simply had no interested subscriber.
func (e *Engine) sendTracked(ctx context.Context, name string, ms []OutMessage, atMs int64, forced State) ([]int64, []bool, error) {
	for i := range ms {
		if ms[i].TTLMs < 0 {
			return nil, nil, fmt.Errorf("%w: messages[%d].ttl_ms must be non-negative", ErrInvalidArgument, i)
		}
		if int64(len(ms[i].Body)) > e.maxMsgBytes {
			return nil, nil, fmt.Errorf("%w: %d > %d bytes", ErrMessageTooLarge, len(ms[i].Body), e.maxMsgBytes)
		}
	}
	if e.db.isRemoteHTTP() && len(ms) == 1 {
		if seq, conflict, handled, err := e.trySendOneFastRemote(ctx, name, ms[0], atMs, forced); handled {
			if err != nil {
				return nil, nil, err
			}
			return []int64{seq}, []bool{conflict}, nil
		}
	}
	seqs := make([]int64, len(ms))
	conflicts := make([]bool, len(ms))
	woke := map[string]bool{}
	var resolvedTargets []target
	e.qmu.RLock()
	routeEpoch := e.qepoch
	e.qmu.RUnlock()

	err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		// A publish has one timestamp across every message copy. Remote transaction
		// retries refresh it together with routing, while subscription-expiry fences
		// below may take a later clock sample immediately before each temporary target.
		publishNow := e.now()
		targets, err := e.resolveTargetsTx(ctx, tx, name, publishNow)
		if err != nil {
			return err
		}
		resolvedTargets = targets
		// reset per-attempt accumulators (inTx may retry the whole closure).
		for i := range seqs {
			seqs[i] = 0
			conflicts[i] = false
		}
		woke = map[string]bool{}
		if e.canBatchDirectSend(targets, ms) {
			batchSeqs, batchConflicts, inserted, err := e.insertDirectBatch(ctx, tx, targets[0].queue, ms, atMs, forced, publishNow)
			if err != nil {
				return err
			}
			copy(seqs, batchSeqs)
			copy(conflicts, batchConflicts)
			if inserted && forced == StateActive {
				woke[targets[0].name] = true
			}
			return nil
		}
		for i, m := range ms {
			// fan-out: identical body to each subscription target (topic) or the one queue.
			var lastSeq int64
			for _, t := range targets {
				visibleAt := publishNow
				if atMs > 0 {
					visibleAt = atMs
				}
				if !e.filterAccepts(t, m, publishNow, visibleAt) { // empty/nil filter matches all
					continue
				}
				// Lifecycle cannot change under the transaction's resolved snapshot. Only
				// fixed-lifetime subscriptions need a later wall-clock sample, taken next
				// to the dedup/insert effect rather than changing the message timestamp.
				if t.queue.expiresAtMs > 0 {
					fenceNow := e.now()
					if err := queueLiveAt(t.queue, fenceNow); err != nil {
						if t.fanout {
							continue // a topic target that expired after roster resolution
						}
						return err
					}
				}
				q := t.queue
				if q.ordering == OrderGroupFIFO && m.GroupID == "" {
					return ErrGroupRequired
				}
				seq, deduped, err := e.insertOne(ctx, tx, q, m, atMs, forced, publishNow)
				if errors.Is(err, ErrDedupConflict) {
					// Batch-safe: a dedup conflict (same id, different body) skips
					// only the offending message — the rest of the batch still
					// commits. The conflicting slot stays seq=0; single Send /
					// Schedule re-surface it as ErrDedupConflict (vs a 0 that just
					// means no subscription filter accepted the message).
					conflicts[i] = true
					continue
				}
				if err != nil {
					return err
				}
				lastSeq = seq
				if !deduped && forced == StateActive {
					woke[t.name] = true
				}
			}
			seqs[i] = lastSeq
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	e.rememberRemoteTargets(name, resolvedTargets, routeEpoch)
	for q := range woke {
		e.note.notify(q)
	}
	return seqs, conflicts, nil
}

// target is a concrete deliverable queue name plus an optional compiled filter.
// entry is nil for a plain queue or an empty filter (match all).
type target struct {
	name       string
	queue      queueRow
	entry      *filterEntry
	filterJSON string // raw stored filter_json ("" for NULL/empty); used to fence remote fast send
	fanout     bool   // topic target: expiry skips this target instead of failing the publish
}

// targetFor builds a fan-out target from a subscription row, compiling and caching
// its filter expression (empty or absent → entry nil → match all).
func (e *Engine) targetFor(q queueRow, fj sql.NullString) target {
	t := target{name: q.name, queue: q, fanout: true}
	if fj.Valid && fj.String != "" {
		t.filterJSON = fj.String
		var f Filter
		if json.Unmarshal([]byte(fj.String), &f) == nil && f.Expr != "" {
			t.entry = e.compiledFilter(q.name, f.Expr)
		}
	}
	return t
}

func propsJSON(p map[string]string) (sql.NullString, error) {
	if len(p) == 0 {
		return sql.NullString{}, nil
	}
	b, err := json.Marshal(p)
	if err != nil {
		return sql.NullString{}, err
	}
	return sql.NullString{String: string(b), Valid: true}, nil
}

func parseProps(s sql.NullString) map[string]string {
	if !s.Valid || s.String == "" {
		return nil
	}
	var m map[string]string
	if json.Unmarshal([]byte(s.String), &m) != nil {
		return nil
	}
	return m
}

func nz(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}
