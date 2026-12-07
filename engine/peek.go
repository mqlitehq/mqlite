package engine

import (
	"context"
	"database/sql"
	"encoding/json"
)

// maxResponseBytes is a complete-message serialization budget for browsing and
// delivery batches (MQLITE-151). Bodies, metadata, JSON escaping and base64 count.
// Stop after the message that crosses the budget: every claimed item is returned,
// and one individually large message still makes progress. This is a batch bound
// plus one message, not a rejection limit for existing messages. Peek continues
// with FromSeq; ReceiveDeferred callers retry the unreturned sequence numbers.
// A var so bounded tests can lower it without creating large data.
var maxResponseBytes int64 = 32 << 20 // 32 MiB

// responseMessageBytes uses the engine value's JSON size without depending on
// the HTTP wire package. That includes the same base64 and string escaping as
// the wire representation, including Properties. The fixed allowance covers
// differing field names and the response envelope. It also avoids turning a
// future small wire-field addition into an unaccounted per-item cost.
func responseMessageBytes(message any) (int64, error) {
	encoded, err := json.Marshal(message)
	if err != nil {
		return 0, err
	}
	return int64(len(encoded)) + 512, nil
}

const peekResultColumns = `id,state,body,message_id,group_id,correlation_id,reply_to,subject,content_type,
                   properties,delivery_count,enqueued_at,visible_at,expires_at,locked_until,
                   dead_letter_reason,dead_letter_description`
const remotePeekResultColumns = `id,state,body,
                   CAST(message_id AS BLOB) AS message_id, CAST(group_id AS BLOB) AS group_id,
                   CAST(correlation_id AS BLOB) AS correlation_id, CAST(reply_to AS BLOB) AS reply_to,
                   CAST(subject AS BLOB) AS subject, CAST(content_type AS BLOB) AS content_type,
                   properties,delivery_count,enqueued_at,visible_at,expires_at,locked_until,
                   CAST(dead_letter_reason AS BLOB) AS dead_letter_reason,
                   CAST(dead_letter_description AS BLOB) AS dead_letter_description`

func messagePeekResultColumns(remote bool) string {
	if remote {
		return remotePeekResultColumns
	}
	return peekResultColumns
}

// Peek browses messages without locking or settling them (§7.3). Useful for
// triage and for recovering the seq_number of a deferred message.
func (e *Engine) Peek(ctx context.Context, queue string, opts PeekOptions) ([]*PeekedMessage, error) {
	max := opts.Max
	if max <= 0 {
		max = 32
	}
	if max > 1000 {
		max = 1000
	}
	args := []any{queue, opts.FromSeq}
	stateClause := ""
	if opts.State != "" {
		stateClause = " AND state=?"
		args = append(args, string(opts.State))
	}
	args = append(args, max)
	var out []*PeekedMessage
	var bytes int64
	err := e.inReadTx(ctx, func(ctx context.Context, tx *txn) error {
		out = nil
		bytes = 0
		if _, err := e.checkQueueLiveTx(ctx, tx, queue); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT `+messagePeekResultColumns(e.db.remote)+`
			FROM messages WHERE queue=? AND id>=?`+stateClause+`
			ORDER BY id ASC LIMIT ?`, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p PeekedMessage
			var st string
			var messageID, groupID, correlationID, replyTo, subject, ctype, props, dlr, dld sql.NullString
			if err := rows.Scan(&p.SeqNumber, &st, &p.Body, &messageID, &groupID, &correlationID,
				&replyTo, &subject, &ctype, &props, &p.DeliveryCount, &p.EnqueuedAtMs, &p.VisibleAtMs, &p.ExpiresAtMs, &p.LockedUntilMs,
				&dlr, &dld); err != nil {
				return err
			}
			p.State = State(st)
			p.MessageID = messageID.String
			p.GroupID = groupID.String
			p.CorrelationID = correlationID.String
			p.ReplyTo = replyTo.String
			p.Subject = subject.String
			p.ContentType = ctype.String
			p.Properties = parseProps(props)
			p.DeadLetterReason = dlr.String
			p.DeadLetterDescription = dld.String
			out = append(out, &p)
			// Bound the response size; page past this with FromSeq (MQLITE-80).
			size, err := responseMessageBytes(&p)
			if err != nil {
				return err
			}
			bytes += size
			if bytes >= maxResponseBytes {
				break
			}
		}
		return rows.Err()
	})
	return out, err
}

// Stats returns pgmq-style counters for a queue (§7.3).
func (e *Engine) Stats(ctx context.Context, queue string) (Metrics, error) {
	row, err := e.queueMetrics(ctx, queue)
	if err != nil {
		return Metrics{}, err
	}
	return row.Metrics, nil
}

const queueMetricsSQL = `SELECT
	a.n,a.oldest,l.n,l.oldest,d.n,s.n,c.n,dl.n
	FROM queues q
	CROSS JOIN (SELECT COUNT(*) AS n,MIN(enqueued_at) AS oldest FROM messages WHERE queue=? AND state='active') a
	CROSS JOIN (SELECT COUNT(*) AS n,MIN(enqueued_at) AS oldest FROM messages WHERE queue=? AND state='locked') l
	CROSS JOIN (SELECT COUNT(*) AS n FROM messages WHERE queue=? AND state='deferred') d
	CROSS JOIN (SELECT COUNT(*) AS n FROM messages WHERE queue=? AND state='scheduled') s
	CROSS JOIN (SELECT COUNT(*) AS n FROM messages WHERE queue=? AND state='completed') c
	CROSS JOIN (SELECT COUNT(*) AS n FROM messages WHERE queue=? AND state='dead_lettered') dl
	WHERE q.name=? AND q.lifecycle_state='active' AND (q.expires_at=0 OR q.expires_at>?)`

// queueMetrics keeps an exact per-queue snapshot while making every message
// branch match one existing state-specific partial index. This avoids scanning
// unrelated queues; completed is included in Total and reported as unexpected.
func (e *Engine) queueMetrics(ctx context.Context, queue string) (QueueObservation, error) {
	var out QueueObservation
	var activeOldest, lockedOldest sql.NullInt64
	var now int64
	err := e.db.queryFreshRead(ctx, queueMetricsSQL, func() []any {
		now = e.now()
		return []any{queue, queue, queue, queue, queue, queue, queue, now}
	}, func(rows *sql.Rows) error {
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return err
			}
			return ErrQueueNotFound
		}
		if err := rows.Scan(&out.Active, &activeOldest, &out.Locked, &lockedOldest,
			&out.Deferred, &out.Scheduled, &out.Unexpected, &out.DeadLettered); err != nil {
			return err
		}
		return rows.Err()
	})
	if err != nil {
		return QueueObservation{}, err
	}
	out.Queue = queue
	out.Total = out.Active + out.Locked + out.Deferred + out.Scheduled + out.DeadLettered + out.Unexpected
	oldest := activeOldest
	if lockedOldest.Valid && (!oldest.Valid || lockedOldest.Int64 < oldest.Int64) {
		oldest = lockedOldest
	}
	if oldest.Valid && now > oldest.Int64 {
		out.OldestMessageAgeMs = now - oldest.Int64
	}
	return out, nil
}
