package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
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
	if e.db.isRemoteHTTP() && utf8.ValidString(queue) && utf8.ValidString(string(opts.State)) {
		if msgs, handled, err := e.peekRemote(ctx, queue, opts, max); handled {
			return msgs, err
		}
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

func decodePeekPipelineRow(row []any) (*PeekedMessage, error) {
	if len(row) != 17 {
		return nil, fmt.Errorf("mqlite: invalid pipelined peek row width %d", len(row))
	}
	seq, ok := row[0].(int64)
	if !ok || seq <= 0 {
		return nil, fmt.Errorf("mqlite: invalid pipelined peek seq %T", row[0])
	}
	st, stOK := pipelineRowQueueName(row[1])
	var body []byte
	switch b := row[2].(type) {
	case nil:
		body = []byte{}
	case []byte:
		body = append([]byte(nil), b...)
	case string:
		body = []byte(b)
	default:
		return nil, fmt.Errorf("mqlite: invalid pipelined peek body %T", row[2])
	}
	msgID, _, mOK := pipelineRowNullableString(row[3])
	groupID, _, gOK := pipelineRowNullableString(row[4])
	corrID, _, cOK := pipelineRowNullableString(row[5])
	replyTo, _, rOK := pipelineRowNullableString(row[6])
	subject, _, sOK := pipelineRowNullableString(row[7])
	ctype, _, ctOK := pipelineRowNullableString(row[8])
	propsStr, propsValid, pOK := pipelineRowNullableString(row[9])
	dc, dcOK := row[10].(int64)
	enqAt, eOK := row[11].(int64)
	visAt, vOK := row[12].(int64)
	expAt, xOK := row[13].(int64)
	lockUntil, lOK := row[14].(int64)
	dlr, _, dlrOK := pipelineRowNullableString(row[15])
	dld, _, dldOK := pipelineRowNullableString(row[16])
	if !stOK || !mOK || !gOK || !cOK || !rOK || !sOK || !ctOK || !pOK || !dcOK || !eOK || !vOK || !xOK || !lOK || !dlrOK || !dldOK {
		return nil, fmt.Errorf("mqlite: invalid pipelined peek column types")
	}
	return &PeekedMessage{
		SeqNumber:             seq,
		State:                 State(st),
		Body:                  body,
		MessageID:             msgID,
		GroupID:               groupID,
		CorrelationID:         corrID,
		ReplyTo:               replyTo,
		Subject:               subject,
		ContentType:           ctype,
		Properties:            parseProps(sql.NullString{String: propsStr, Valid: propsValid}),
		DeliveryCount:         int(dc),
		EnqueuedAtMs:          enqAt,
		VisibleAtMs:           visAt,
		ExpiresAtMs:           expAt,
		LockedUntilMs:         lockUntil,
		DeadLetterReason:      dlr,
		DeadLetterDescription: dld,
	}, nil
}

// peekRemote browses messages on a remote HTTP Hrana backend using read-only
// pipeline queries, adaptively halving page size on provider RESPONSE_TOO_LARGE
// rejections and paginating by seq up to max and maxResponseBytes.
func (e *Engine) peekRemote(ctx context.Context, queue string, opts PeekOptions, max int) ([]*PeekedMessage, bool, error) {
	stateClause := ""
	if opts.State != "" {
		stateClause = " AND state=?"
	}
	querySQL := `SELECT ` + remotePeekResultColumns + `
		FROM messages
		WHERE queue=? AND id>=?` + stateClause + `
		  AND EXISTS (
		    SELECT 1 FROM queues q
		     WHERE q.name=? AND q.lifecycle_state='active'
		       AND (q.expires_at=0 OR q.expires_at>?)
		  )
		ORDER BY id ASC LIMIT ?`

	var (
		out      []*PeekedMessage
		bytes    int64
		fromSeq  = opts.FromSeq
		curLimit = max
	)
	for len(out) < max && bytes < maxResponseBytes {
		rem := max - len(out)
		if curLimit > rem {
			curLimit = rem
		}
		if curLimit < 1 {
			curLimit = 1
		}
		sr, handled, err := e.db.pipelineRead(ctx, func() libsqlcompat.PipelineStmt {
			now := e.now()
			args := make([]any, 0, 6)
			args = append(args, queue, fromSeq)
			if opts.State != "" {
				args = append(args, string(opts.State))
			}
			args = append(args, queue, now, curLimit)
			return libsqlcompat.PipelineStmt{
				SQL:      querySQL,
				Args:     args,
				WantRows: true,
			}
		})
		if !handled {
			if len(out) == 0 {
				return nil, false, nil
			}
			return out, true, nil
		}
		if err != nil {
			if libsqlcompat.IsResponseTooLargeRejection(err) {
				if curLimit > 1 {
					curLimit /= 2
					if curLimit < 1 {
						curLimit = 1
					}
					continue
				}
				if len(out) > 0 {
					return out, true, nil
				}
			}
			return nil, true, err
		}
		if len(sr.Rows) == 0 {
			if len(out) == 0 {
				if lerr := e.inReadTx(ctx, func(ctx context.Context, tx *txn) error {
					_, err := e.checkQueueLiveTx(ctx, tx, queue)
					return err
				}); lerr != nil {
					return nil, true, lerr
				}
			}
			break
		}
		var lastSeq int64
		for _, row := range sr.Rows {
			p, derr := decodePeekPipelineRow(row)
			if derr != nil {
				return nil, true, derr
			}
			lastSeq = p.SeqNumber
			out = append(out, p)
			size, serr := responseMessageBytes(p)
			if serr != nil {
				return nil, true, serr
			}
			bytes += size
			if bytes >= maxResponseBytes || len(out) >= max {
				break
			}
		}
		if len(sr.Rows) < curLimit {
			break
		}
		fromSeq = lastSeq + 1
	}
	return out, true, nil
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
