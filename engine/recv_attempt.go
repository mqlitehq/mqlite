package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

type attemptLookupState uint8

const (
	attemptMissing attemptLookupState = iota
	attemptReplayable
	attemptInvalidated
)

// recvAttemptTTLFloorMs is the minimum lifetime of a receive-attempt record. The
// real TTL is max(queue lock duration, this) so a replay stays valid at least as
// long as the lock the client is holding.
const recvAttemptTTLFloorMs = 5 * 60 * 1000 // 5 min

// receiveAttemptFormatVersion identifies the compact envelope stored in the
// existing receive_attempts.response column. Versioned JSON lets upgraded
// brokers replay pre-upgrade full-message arrays until they expire without a
// schema migration.
const receiveAttemptFormatVersion = 1

// remoteDeleteAttemptMaxBlobBytes bounds the exact serialized
// receive_attempts.response JSON persisted in a single row for remote
// ReceiveAndDelete + AttemptID batches below default sqld's 5,000,000-byte
// SQLITE_MAX_LENGTH string/blob limit (and below its 10 MiB Hrana response
// limit on replay).
const remoteDeleteAttemptMaxBlobBytes int64 = 4_500_000

// remoteDeleteAttemptChunkBytes caps every persisted chunk row when a single
// legal ReceiveAndDelete + AttemptID message exceeds remoteDeleteAttemptMaxBlobBytes,
// keeping every stored cell and every chunk replay read strictly below both
// sqld's 5 MB SQLITE_MAX_LENGTH and Hrana's 10 MiB response cap without a schema change.
const remoteDeleteAttemptChunkBytes int64 = 4_000_000

// receiveAttemptChunkPrefix marks internal chunk rows stored in receive_attempts
// under a random 128-bit key so decodeStoredReceiveAttempt can never mistake a
// chunk row for a standalone attempt record and chunk keys never collide with
// caller AttemptIDs.
const receiveAttemptChunkPrefix = "\x00mqlite:chunk:v1:"

// maxReceiveAttemptChunks bounds reassembly of chunked ReceiveAndDelete receipts
// (64 * 4 MB = 256 MB >> 32 MiB MaxBodyBytes).
const maxReceiveAttemptChunks = 64

// remoteDeleteTxMaxMessages bounds one interactive remote ReceiveAndDelete
// transaction so large MaxMessages (e.g. 48..256) cannot hold the single remote
// writer permit for dozens of seconds and starve concurrent settlement on other queues.
const remoteDeleteTxMaxMessages = maxFastBatchClaim

const deleteAttemptEnvelopeBytes int64 = 64

func isStringOrBlobTooBigErr(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "string or blob too big")
}

// receiptTooBigPreCommitError marks a proven pre-COMMIT rejection from
// storeAttempt (before Commit was ever attempted and before deferred Rollback
// returned). Only this error authorizes shrinking a ReceiveAndDelete batch;
// COMMIT-time transport errors (ErrOutcomeUnknown) can never match it.
type receiptTooBigPreCommitError struct {
	cause error
}

func (e *receiptTooBigPreCommitError) Error() string { return e.cause.Error() }
func (e *receiptTooBigPreCommitError) Unwrap() error { return e.cause }

type storedReceiveAttempt struct {
	Version     int                  `json:"version"`
	Mode        ReceiveMode          `json:"mode"`
	Leases      []storedReceiveLease `json:"leases,omitempty"`
	Messages    []*Message           `json:"messages,omitempty"`
	ChunkKey    string               `json:"chunk_key,omitempty"`
	ChunkCount  int                  `json:"chunk_count,omitempty"`
	ChunkSHA256 string               `json:"chunk_sha256,omitempty"`
}

type storedReceiveLease struct {
	SeqNumber     int64  `json:"seq_number"`
	LockToken     string `json:"lock_token"`
	LockedUntilMs int64  `json:"locked_until_ms"`
}

// claimRound performs one transactional claim attempt. With an attempt id the whole round —
// replay-check, lease validation, claim, and record — runs in one transaction so
// a client retrying a Receive whose response was lost replays the same still-owned
// batch, and can never receive a stale lock after recovery or lease expiry.
func (e *Engine) claimRound(ctx context.Context, q queueRow, max int, mode ReceiveMode, attemptID string) ([]*Message, error) {
	msgs, _, _, err := e.claimRoundInternal(ctx, q, max, mode, attemptID, false)
	return msgs, err
}

func (e *Engine) claimRoundRemote(ctx context.Context, q queueRow, max int, mode ReceiveMode, attemptID string) ([]*Message, bool, queueRow, error) {
	deferReclaim := e.db.isRemoteHTTP() && mode == PeekLock && max > 1 && utf8.ValidString(attemptID) && e.maxFastBatchByBudget() >= 2
	return e.claimRoundInternal(ctx, q, max, mode, attemptID, deferReclaim)
}

func (e *Engine) claimRoundInternal(ctx context.Context, q queueRow, max int, mode ReceiveMode, attemptID string, deferRemoteReclaim bool) ([]*Message, bool, queueRow, error) {
	if attemptID == "" {
		msgs, err := e.claimUpTo(ctx, q, max, mode)
		return msgs, false, q, err
	}
	var (
		out          []*Message
		staleCleared bool
		refreshed    = q
		wasReplay    bool
		storedBlob   string
		claimedLen   int
		leasePass    int
	)
	for {
		err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
			// A remote transaction callback may be replayed after a definite failed
			// statement or commit. Never retain output or refreshed metadata from a
			// previous transaction attempt.
			out = nil
			staleCleared = false
			wasReplay = false
			storedBlob = ""
			claimedLen = 0
			current := q
			refreshed = q
			claimNow := e.now()
			first, err := e.claimFirstTx(ctx, tx, current, attemptID, claimNow)
			if err != nil {
				return err
			}
			var msgs []*Message
			if first != nil {
				limit := max
				if deferRemoteReclaim {
					// Avoid O(max * RTT) sequential claimOneTx round trips if a
					// remote fallback races past an expiring attempt record.
					limit = 1
				}
				msgs, err = e.claimUpToLiveTxFrom(ctx, tx, current, limit, mode, true, first)
			} else {
				// The fenced UPDATE returning zero can mean replay, stale cached
				// configuration, an empty queue, or a deleted/expired queue. Classify
				// only after the UPDATE has established write intent, so these reads
				// cannot create a deferred read snapshot that later fails to upgrade.
				current, err = e.readQueueTx(ctx, tx, q.name)
				if err != nil {
					return err
				}
				refreshed = current
				if err := queueLiveAt(current, e.now()); err != nil {
					return err
				}
				// Use the same instant as the UPDATE guard. If a live attempt caused
				// that statement to return zero, advancing the clock here must not
				// turn the same transaction into an empty response.
				replay, state, lookupErr := e.lookupAttempt(ctx, tx, q.name, attemptID, mode, claimNow)
				if lookupErr != nil {
					return lookupErr
				}
				if state == attemptReplayable {
					out = replay
					wasReplay = true
					return nil
				}
				// A stale lease-bearing attempt is removed in this transaction. On a
				// remote HTTP backend with batch PeekLock, commit only the stale-row
				// deletion and let the caller re-enter the bounded 1-RTT fast claim
				// path instead of running an O(max * RTT) interactive claim loop.
				if state == attemptInvalidated && deferRemoteReclaim {
					staleCleared = true
					return nil
				}
				// Otherwise claim immediately with the same attempt ID instead of
				// returning an empty response that could be mistaken for a definite
				// replay result.
				if state == attemptMissing && claimConfigEqual(q, current) {
					return nil
				}
				limit := max
				if deferRemoteReclaim {
					limit = 1
				}
				msgs, err = e.claimUpToLiveTx(ctx, tx, current, limit, mode, true)
			}
			if err != nil {
				return err
			}
			if len(msgs) > 0 {
				claimedLen = len(msgs)
				// Preserve the existing attempt lifetime for both modes. Peek-Lock
				// needs it to cover the lease; ReceiveAndDelete has historically used
				// the same queue-scoped replay window even though it grants no lease.
				ttl := current.lockDurationMs
				if ttl < recvAttemptTTLFloorMs {
					ttl = recvAttemptTTLFloorMs
				}
				now := e.now()
				if err := queueLiveAt(current, now); err != nil {
					return err
				}
				expires := boundedDeadlineMs(now, ttl, current.expiresAtMs)
				blob, err := storeAttempt(ctx, tx, current.name, attemptID, mode, msgs, now, expires)
				if err != nil {
					return err
				}
				storedBlob = blob
			}
			out = msgs
			return nil
		})
		if err != nil {
			// Only a proven pre-COMMIT SQLITE_MAX_LENGTH rejection from storeAttempt
			// (rolled back before Commit was ever attempted) authorizes shrinking max.
			// Never match COMMIT-time ErrOutcomeUnknown, and shrink strictly down to 1
			// independently of PeekLock lease retries.
			var tooBig *receiptTooBigPreCommitError
			if mode == ReceiveAndDelete && errors.As(err, &tooBig) && !errors.Is(err, ErrOutcomeUnknown) {
				if claimedLen > 1 {
					nextMax := claimedLen / 2
					if nextMax >= max {
						nextMax = max - 1
					}
					if nextMax < 1 {
						nextMax = 1
					}
					max = nextMax
					continue
				}
				return nil, false, q, tooBig.cause
			}
			return nil, false, q, err
		}
		if mode == PeekLock && len(out) > 0 && hasExpiredPeekLockLease(out, e.now()) {
			if wasReplay {
				if leasePass == 0 {
					// The replay was still valid inside the transaction but crossed its
					// deadline before returning. Re-run once at e.now() to invalidate the
					// expired attempt and reclaim fresh leases instead of returning dead ones.
					q = refreshed
					leasePass++
					continue
				}
				return nil, false, refreshed, e.committedLeaseExpiredErr()
			}
			live, ferr := e.finalizeCommittedFreshPeekLock(refreshed.name, attemptID, storedBlob, StateActive, out, false, 0)
			if ferr != nil {
				return nil, false, refreshed, ferr
			}
			return live, staleCleared, refreshed, nil
		}
		return out, staleCleared, refreshed, nil
	}
}

// claimConfigEqual compares only metadata consumed by the claim statement. A
// mismatch makes the first fenced UPDATE return zero so the caller can refresh
// and continue in the same write transaction. Other queue configuration does
// not affect ordering, lease calculation or subscription lifetime.
func claimConfigEqual(cached, current queueRow) bool {
	return cached.lockDurationMs == current.lockDurationMs &&
		cached.ordering == current.ordering &&
		cached.expiresAtMs == current.expiresAtMs
}

func (e *Engine) lookupAttempt(ctx context.Context, tx *txn, queue, attemptID string, mode ReceiveMode, now int64) ([]*Message, attemptLookupState, error) {
	var blob string
	err := tx.QueryRowContext(ctx,
		`SELECT response FROM receive_attempts WHERE queue=? AND attempt_id=? AND expires_at>?`,
		queue, attemptID, now).Scan(&blob)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, attemptMissing, nil
	}
	if err != nil {
		return nil, attemptMissing, err
	}
	stored, err := decodeStoredReceiveAttempt(blob)
	if err != nil {
		return nil, attemptMissing, err
	}
	if stored.Mode != mode {
		if stored.Mode == PeekLock {
			return nil, attemptMissing, fmt.Errorf("%w: receive attempt was created for peek-lock mode", ErrInvalidArgument)
		}
		return nil, attemptMissing, fmt.Errorf("%w: receive attempt was created for receive-and-delete mode", ErrInvalidArgument)
	}
	if mode == ReceiveAndDelete {
		if stored.ChunkCount > 0 {
			msgs, err := loadChunkedReceiveAttempt(ctx, tx, queue, now, stored)
			if err != nil {
				return nil, attemptMissing, err
			}
			return msgs, attemptReplayable, nil
		}
		return stored.Messages, attemptReplayable, nil
	}

	// Peek-Lock stores only ownership coordinates. The message rows are immutable
	// while locked, so one set query both validates every token and reconstructs
	// the original response without duplicating bodies in receive_attempts.
	expected := make(map[int64]storedReceiveLease, len(stored.Leases))
	placeholders := make([]string, len(stored.Leases))
	args := make([]any, 0, len(stored.Leases)+1)
	args = append(args, queue)
	for i, lease := range stored.Leases {
		if lease.SeqNumber <= 0 || lease.LockToken == "" || lease.LockedUntilMs <= 0 {
			return nil, attemptMissing, errors.New("mqlite: stored receive attempt contains an invalid lease")
		}
		if _, duplicate := expected[lease.SeqNumber]; duplicate {
			return nil, attemptMissing, errors.New("mqlite: stored receive attempt contains a duplicate message")
		}
		expected[lease.SeqNumber] = lease
		placeholders[i] = "?"
		args = append(args, lease.SeqNumber)
	}
	rows, err := tx.QueryContext(ctx, `SELECT `+messageClaimResultColumns(e.db.remote)+`,lock_token FROM messages
		WHERE queue=? AND state='locked' AND id IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return nil, attemptMissing, err
	}
	actual := make(map[int64]*Message, len(stored.Leases))
	for rows.Next() {
		var msg Message
		var groupID, messageID, correlationID, replyTo, subject, ctype, props sql.NullString
		if err := rows.Scan(&msg.SeqNumber, &msg.Body, &msg.DeliveryCount, &groupID, &messageID,
			&correlationID, &replyTo, &subject, &ctype, &props, &msg.EnqueuedAtMs, &msg.LockedUntilMs, &msg.LockToken); err != nil {
			_ = rows.Close()
			return nil, attemptMissing, err
		}
		msg.GroupID = groupID.String
		msg.MessageID = messageID.String
		msg.CorrelationID = correlationID.String
		msg.ReplyTo = replyTo.String
		msg.Subject = subject.String
		msg.ContentType = ctype.String
		msg.Properties = parseProps(props)
		actual[msg.SeqNumber] = &msg
	}
	if err := rows.Close(); err != nil {
		return nil, attemptMissing, err
	}
	if err := rows.Err(); err != nil {
		return nil, attemptMissing, err
	}
	valid := len(actual) == len(expected)
	if valid {
		for seq, lease := range expected {
			current, ok := actual[seq]
			if !ok || current.LockToken != lease.LockToken || current.LockedUntilMs <= now {
				valid = false
				break
			}
		}
	}
	if valid {
		msgs := make([]*Message, len(stored.Leases))
		for i, lease := range stored.Leases {
			msg := actual[lease.SeqNumber]
			// Preserve the deadline observed in the original response while still
			// strictly live. If Renew extended the row past the original deadline,
			// expose the live renewed deadline rather than an expired timestamp.
			if lease.LockedUntilMs > now {
				msg.LockedUntilMs = lease.LockedUntilMs
			}
			msgs[i] = msg
		}
		return msgs, attemptReplayable, nil
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM receive_attempts WHERE queue=? AND attempt_id=?`, queue, attemptID); err != nil {
		return nil, attemptMissing, err
	}
	return nil, attemptInvalidated, nil
}

func decodeStoredReceiveAttempt(blob string) (storedReceiveAttempt, error) {
	trimmed := strings.TrimSpace(blob)
	if trimmed == "" {
		return storedReceiveAttempt{}, errors.New("mqlite: stored receive attempt has an empty response")
	}
	if trimmed[0] == '[' {
		// Before compact envelopes, both modes stored the complete []*Message.
		// Convert that representation in memory so live attempts survive upgrade.
		var msgs []*Message
		if err := json.Unmarshal([]byte(trimmed), &msgs); err != nil {
			return storedReceiveAttempt{}, err
		}
		if len(msgs) == 0 {
			return storedReceiveAttempt{}, errors.New("mqlite: stored receive attempt has an empty response")
		}
		tokenless, tokenBearing := true, true
		for _, msg := range msgs {
			if msg == nil {
				return storedReceiveAttempt{}, errors.New("mqlite: stored receive attempt contains a null message")
			}
			if msg.LockToken == "" {
				tokenBearing = false
			} else {
				tokenless = false
			}
		}
		if !tokenless && !tokenBearing {
			return storedReceiveAttempt{}, errors.New("mqlite: stored receive attempt mixes leased and deleted messages")
		}
		if tokenless {
			for _, msg := range msgs {
				if msg.LockedUntilMs != 0 {
					return storedReceiveAttempt{}, errors.New("mqlite: stored receive-and-delete attempt contains a lease deadline")
				}
			}
			return storedReceiveAttempt{Version: receiveAttemptFormatVersion, Mode: ReceiveAndDelete, Messages: msgs}, nil
		}
		leases := make([]storedReceiveLease, len(msgs))
		for i, msg := range msgs {
			leases[i] = storedReceiveLease{SeqNumber: msg.SeqNumber, LockToken: msg.LockToken, LockedUntilMs: msg.LockedUntilMs}
		}
		return storedReceiveAttempt{Version: receiveAttemptFormatVersion, Mode: PeekLock, Leases: leases}, nil
	}
	if trimmed[0] != '{' {
		return storedReceiveAttempt{}, errors.New("mqlite: stored receive attempt has an unknown format")
	}
	var stored storedReceiveAttempt
	if err := json.Unmarshal([]byte(trimmed), &stored); err != nil {
		return storedReceiveAttempt{}, err
	}
	if stored.Version != receiveAttemptFormatVersion {
		return storedReceiveAttempt{}, fmt.Errorf("mqlite: unsupported stored receive attempt version %d", stored.Version)
	}
	switch stored.Mode {
	case PeekLock:
		if len(stored.Leases) == 0 || len(stored.Messages) != 0 || stored.ChunkCount != 0 || stored.ChunkKey != "" || stored.ChunkSHA256 != "" {
			return storedReceiveAttempt{}, errors.New("mqlite: stored peek-lock attempt has an invalid response")
		}
	case ReceiveAndDelete:
		if len(stored.Leases) != 0 {
			return storedReceiveAttempt{}, errors.New("mqlite: stored receive-and-delete attempt has an invalid response")
		}
		if stored.ChunkCount > 0 {
			if len(stored.Messages) != 0 || stored.ChunkCount > maxReceiveAttemptChunks || stored.ChunkKey == "" || len(stored.ChunkSHA256) != 64 {
				return storedReceiveAttempt{}, errors.New("mqlite: stored receive-and-delete attempt has an invalid chunk manifest")
			}
			return stored, nil
		}
		if len(stored.Messages) == 0 || stored.ChunkKey != "" || stored.ChunkSHA256 != "" {
			return storedReceiveAttempt{}, errors.New("mqlite: stored receive-and-delete attempt has an invalid response")
		}
		for _, msg := range stored.Messages {
			if msg == nil || msg.LockToken != "" || msg.LockedUntilMs != 0 {
				return storedReceiveAttempt{}, errors.New("mqlite: stored receive-and-delete attempt contains a lease")
			}
		}
	default:
		return storedReceiveAttempt{}, fmt.Errorf("mqlite: stored receive attempt has unknown mode %d", stored.Mode)
	}
	return stored, nil
}

func chunkAttemptRowID(chunkKey string, idx int) string {
	return receiveAttemptChunkPrefix + chunkKey + ":" + strconv.Itoa(idx)
}

func loadChunkedReceiveAttempt(ctx context.Context, tx *txn, queue string, now int64, manifest storedReceiveAttempt) ([]*Message, error) {
	var assembled strings.Builder
	for idx := 0; idx < manifest.ChunkCount; idx++ {
		var raw string
		// Project chunk response as BLOB so remote Hrana/Turso servers that truncate
		// ordinary TEXT results at embedded NUL bytes (MQLITE-197) preserve the leading
		// "\x00mqlite:chunk:v1:" prefix and full chunk payload verbatim.
		err := tx.QueryRowContext(ctx,
			`SELECT CAST(response AS BLOB) FROM receive_attempts WHERE queue=? AND attempt_id=? AND expires_at>?`,
			queue, chunkAttemptRowID(manifest.ChunkKey, idx), now).Scan(&raw)
		if err != nil {
			return nil, fmt.Errorf("mqlite: read receive attempt chunk %d/%d: %w", idx+1, manifest.ChunkCount, err)
		}
		if !strings.HasPrefix(raw, receiveAttemptChunkPrefix) {
			return nil, fmt.Errorf("mqlite: stored receive attempt chunk %d/%d has invalid prefix", idx+1, manifest.ChunkCount)
		}
		assembled.WriteString(raw[len(receiveAttemptChunkPrefix):])
	}
	payload := assembled.String()
	sum := sha256.Sum256([]byte(payload))
	if hex.EncodeToString(sum[:]) != manifest.ChunkSHA256 {
		return nil, errors.New("mqlite: stored receive attempt chunk checksum mismatch")
	}
	inner, err := decodeStoredReceiveAttempt(payload)
	if err != nil {
		return nil, err
	}
	if inner.Mode != ReceiveAndDelete || inner.ChunkCount != 0 || len(inner.Messages) == 0 {
		return nil, errors.New("mqlite: stored receive attempt chunk payload is invalid")
	}
	return inner.Messages, nil
}

func splitUTF8Chunks(s string, maxBytes int) []string {
	var chunks []string
	for off := 0; off < len(s); {
		end := off + maxBytes
		if end >= len(s) {
			chunks = append(chunks, s[off:])
			break
		}
		// Never split inside a multi-byte UTF-8 rune so every chunk stays valid TEXT.
		for end > off && !utf8.RuneStart(s[end]) {
			end--
		}
		if end == off {
			_, width := utf8.DecodeRuneInString(s[off:])
			if width < 1 {
				width = 1
			}
			end = off + width
		}
		chunks = append(chunks, s[off:end])
		off = end
	}
	return chunks
}

func storeAttempt(ctx context.Context, tx *txn, queue, attemptID string, mode ReceiveMode, msgs []*Message, now, expires int64) (string, error) {
	stored := storedReceiveAttempt{Version: receiveAttemptFormatVersion, Mode: mode}
	if mode == ReceiveAndDelete {
		stored.Messages = msgs
	} else {
		stored.Leases = make([]storedReceiveLease, len(msgs))
		for i, msg := range msgs {
			stored.Leases[i] = storedReceiveLease{
				SeqNumber: msg.SeqNumber, LockToken: msg.LockToken, LockedUntilMs: msg.LockedUntilMs,
			}
		}
	}
	blob, err := json.Marshal(stored)
	if err != nil {
		return "", err
	}
	blobStr := string(blob)
	if mode == ReceiveAndDelete && int64(len(blobStr)) > remoteDeleteAttemptMaxBlobBytes {
		maxPayloadBytes := int(remoteDeleteAttemptChunkBytes) - len(receiveAttemptChunkPrefix)
		parts := splitUTF8Chunks(blobStr, maxPayloadBytes)
		if len(parts) > maxReceiveAttemptChunks {
			return "", fmt.Errorf("mqlite: receive attempt receipt requires %d chunks (max %d)", len(parts), maxReceiveAttemptChunks)
		}
		chunkKey := randToken()
		sum := sha256.Sum256(blob)
		for idx, part := range parts {
			if _, err := tx.ExecContext(ctx,
				`INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
				 VALUES (?,?,?,?,?)`,
				queue, chunkAttemptRowID(chunkKey, idx), receiveAttemptChunkPrefix+part, now, expires); err != nil {
				if isStringOrBlobTooBigErr(err) {
					return "", &receiptTooBigPreCommitError{cause: err}
				}
				return "", err
			}
		}
		manifest, err := json.Marshal(storedReceiveAttempt{
			Version:     receiveAttemptFormatVersion,
			Mode:        ReceiveAndDelete,
			ChunkKey:    chunkKey,
			ChunkCount:  len(parts),
			ChunkSHA256: hex.EncodeToString(sum[:]),
		})
		if err != nil {
			return "", err
		}
		manifestStr := string(manifest)
		if _, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
			 VALUES (?,?,?,?,?)`, queue, attemptID, manifestStr, now, expires); err != nil {
			if isStringOrBlobTooBigErr(err) {
				return "", &receiptTooBigPreCommitError{cause: err}
			}
			return "", err
		}
		return manifestStr, nil
	}
	_, err = tx.ExecContext(ctx,
		`INSERT OR REPLACE INTO receive_attempts(queue,attempt_id,response,created_at,expires_at)
		 VALUES (?,?,?,?,?)`, queue, attemptID, blobStr, now, expires)
	if isStringOrBlobTooBigErr(err) {
		return "", &receiptTooBigPreCommitError{cause: err}
	}
	return blobStr, err
}

// claimUpToTx is claimUpTo bound to an explicit transaction (idempotent receive).
func (e *Engine) claimUpToTx(ctx context.Context, tx *txn, q queueRow, max int, mode ReceiveMode) ([]*Message, error) {
	first, err := e.claimFirstTx(ctx, tx, q, "", e.now())
	if err != nil {
		return nil, err
	}
	if first != nil {
		return e.claimUpToLiveTxFrom(ctx, tx, q, max, mode, false, first)
	}
	// Zero rows needs a read to distinguish a genuinely empty queue from a
	// stale/deleting/expired one. The UPDATE above already made this a write
	// transaction, avoiding a deferred read-snapshot upgrade.
	current, err := e.checkQueueLiveTx(ctx, tx, q.name)
	if err != nil {
		return nil, err
	}
	if claimConfigEqual(q, current) {
		return nil, nil
	}
	return e.claimUpToLiveTx(ctx, tx, current, max, mode, false)
}

// claimUpToLiveTx claims a batch after its caller has already established a
// write transaction and loaded current queue configuration.
func (e *Engine) claimUpToLiveTx(ctx context.Context, tx *txn, q queueRow, max int, mode ReceiveMode, hasAttemptID bool) ([]*Message, error) {
	return e.claimUpToLiveTxFrom(ctx, tx, q, max, mode, hasAttemptID, nil)
}

// claimUpToLiveTxFrom continues a batch after an optional first claim. Only the
// first statement in the transaction needs the queue fence and write intent;
// the same transaction prevents lifecycle/configuration changes while the
// remaining messages use the smaller hot-path statement.
func (e *Engine) claimUpToLiveTxFrom(ctx context.Context, tx *txn, q queueRow, max int, mode ReceiveMode, hasAttemptID bool, first *Message) ([]*Message, error) {
	if e.db.isRemoteHTTP() && mode == ReceiveAndDelete && max > remoteDeleteTxMaxMessages {
		max = remoteDeleteTxMaxMessages
	}
	var (
		out             []*Message
		bytes           int64
		exactReceiptCap = e.db.isRemoteHTTP() && mode == ReceiveAndDelete && hasAttemptID
		receiptBytes    = deleteAttemptEnvelopeBytes
	)
	for i := 0; i < max; i++ {
		m := first
		first = nil
		if m == nil {
			var err error
			m, err = e.claimOneTx(ctx, tx, q)
			if err != nil {
				return out, err
			}
		}
		if m == nil {
			break
		}
		var msgReceiptBytes int64
		if exactReceiptCap {
			// Measure exact JSON encoding (including metadata and JSON escapes)
			// before deleting the row so multi-message receipts stay within one
			// single-row cell without per-item SAVEPOINT round trips. A single
			// message exceeding remoteDeleteAttemptMaxBlobBytes still makes
			// progress via atomic chunked storage in storeAttempt.
			storedCopy := *m
			storedCopy.LockToken = ""
			storedCopy.LockedUntilMs = 0
			enc, merr := json.Marshal(&storedCopy)
			if merr != nil {
				return out, merr
			}
			msgReceiptBytes = int64(len(enc))
			if len(out) > 0 && receiptBytes+1+msgReceiptBytes > remoteDeleteAttemptMaxBlobBytes {
				// Revert only this uncommitted candidate inside the same tx so it
				// remains active with delivery_count unchanged, and record zero
				// delivered/receive_deleted events for it.
				if _, rerr := tx.ExecContext(ctx, `
					UPDATE messages
					   SET state='active', locked_until=0, lock_token=NULL, delivery_count=delivery_count-1
					 WHERE id=? AND queue=? AND state='locked' AND lock_token=?`,
					m.SeqNumber, q.name, m.LockToken); rerr != nil {
					return out, rerr
				}
				break
			}
		}
		// Record delivery only after the candidate is definitively accepted into
		// the committed batch (never for reverted overflow candidates).
		tx.record(q.name, "delivered", 1)
		if m.DeliveryCount > 1 {
			tx.record(q.name, "redelivered", 1)
		}
		if mode == ReceiveAndDelete {
			if _, err := tx.ExecContext(ctx,
				`DELETE FROM messages WHERE id=? AND lock_token=?`, m.SeqNumber, m.LockToken); err != nil {
				return out, err
			}
			tx.record(q.name, "receive_deleted", 1)
			m.LockToken = ""
			m.LockedUntilMs = 0 // The row is gone; neither response nor attempt replay grants a lease.
		}
		out = append(out, m)
		if exactReceiptCap {
			receiptBytes += 1 + msgReceiptBytes
			if receiptBytes >= remoteDeleteAttemptMaxBlobBytes {
				break
			}
		}
		// Stop once the response reaches the byte budget: we only ever claim messages we
		// return (no claim-then-truncate), so the un-claimed rest stays active for the next
		// Receive, and a single legal batch can't materialize gigabytes (MQLITE-80).
		size, err := responseMessageBytes(m)
		if err != nil {
			return out, err
		}
		bytes += size
		if bytes >= maxResponseBytes {
			break
		}
	}
	return out, nil
}

// claimFirstTx is the first storage statement in both ordinary and AttemptID
// Receive transactions. It deliberately does not pre-read queue metadata: the
// fenced UPDATE proves the cached claim fields still describe a live queue, or
// returns no row for the caller to classify after write intent is established.
func (e *Engine) claimFirstTx(ctx context.Context, tx *txn, q queueRow, attemptID string, now int64) (*Message, error) {
	token := randToken()
	// Placeholder order follows the composed SQL fragments: lockUntil, token,
	// queue, queueNow, lockDuration, ordering, expiresAt, then (for AttemptID)
	// attemptID, attemptNow, followed by messageNow twice.
	args := []any{
		queueLockUntil(q, now), token,
		q.name, now, q.lockDurationMs, string(q.ordering), q.expiresAtMs,
	}
	if attemptID != "" {
		args = append(args, attemptID, now)
	}
	args = append(args, now, now)
	return e.claimRowTx(ctx, tx, q.name, token, firstClaimSQLFor(q.ordering, attemptID != "", e.db.remote), args...)
}

func (e *Engine) claimOneTx(ctx context.Context, tx *txn, q queueRow) (*Message, error) {
	// Read after acquiring the writer and for each item: a pool wait, retry, or
	// preceding claim must not consume this item's lease or reuse stale TTL eligibility.
	now := e.now()
	if err := queueLiveAt(q, now); err != nil {
		return nil, err
	}
	token := randToken()
	lockUntil := queueLockUntil(q, now)
	return e.claimRowTx(ctx, tx, q.name, token, claimSQLFor(q.ordering, e.db.remote), lockUntil, token, q.name, now, now)
}

func (e *Engine) claimRowTx(ctx context.Context, tx *txn, queue, token, query string, args ...any) (*Message, error) {
	var (
		m                                                          Message
		groupID, messageID, correlationID, replyTo, subject, ctype sql.NullString
		props                                                      sql.NullString
	)
	err := tx.QueryRowContext(ctx, query, args...).Scan(
		&m.SeqNumber, &m.Body, &m.DeliveryCount, &groupID, &messageID,
		&correlationID, &replyTo, &subject, &ctype, &props, &m.EnqueuedAtMs, &m.LockedUntilMs)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	m.LockToken = token
	m.GroupID = groupID.String
	m.MessageID = messageID.String
	m.CorrelationID = correlationID.String
	m.ReplyTo = replyTo.String
	m.Subject = subject.String
	m.ContentType = ctype.String
	m.Properties = parseProps(props)
	return &m, nil
}
