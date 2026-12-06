package hranaV2

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat/hrana"
)

// PipelineStmt describes one independent auto-commit SQL statement to execute
// inside a single Hrana HTTP /v2/pipeline request.
type PipelineStmt struct {
	SQL      string
	Args     []any
	WantRows bool
}

// PipelineStepResult holds the outcome of one statement in an independent
// Hrana pipeline. Per-statement SQL rejections populate Err without invalidating
// sibling statements in the same pipeline.
type PipelineStepResult struct {
	Rows     [][]any
	Affected int64
	LastID   int64
	Err      error
}

// PipelineExecutor executes a batch of independent statements in one HTTP
// round trip on a single-lease HTTP Hrana connection.
type PipelineExecutor interface {
	ExecuteIndependentPipeline(ctx context.Context, stmts []PipelineStmt) ([]PipelineStepResult, error)
}

// ExecuteIndependentPipeline sends one Hrana /v2/pipeline request containing
// len(stmts) independent "execute" requests followed by a trailing "close"
// request. Because each statement runs outside a shared BEGIN/COMMIT block,
// one statement's SQL error or zero-row result never rolls back its peers, and
// closing the stream inline avoids detached stream-cleanup HTTP traffic.
func (h *hranaV2Conn) ExecuteIndependentPipeline(ctx context.Context, stmts []PipelineStmt) ([]PipelineStepResult, error) {
	if len(stmts) == 0 {
		return nil, nil
	}
	msg := &hrana.PipelineRequest{}
	for i := range stmts {
		sqlCopy := stmts[i].SQL
		stmt := &hrana.Stmt{
			Sql:      &sqlCopy,
			WantRows: stmts[i].WantRows,
		}
		if len(stmts[i].Args) > 0 {
			converted := make([]any, len(stmts[i].Args))
			for j, arg := range stmts[i].Args {
				val, err := driver.DefaultParameterConverter.ConvertValue(arg)
				if err != nil {
					return nil, fmt.Errorf("pipeline statement %d arg %d: %w", i, j, err)
				}
				converted[j] = val
			}
			if err := stmt.AddPositionalArgs(converted); err != nil {
				return nil, fmt.Errorf("pipeline statement %d args: %w", i, err)
			}
		}
		msg.Add(hrana.StreamRequest{Type: "execute", Stmt: stmt})
	}
	msg.Add(hrana.CloseStream())

	reply, err := h.sendPipelineRequest(ctx, msg, true)
	// The pipeline ended with an explicit close request; mark the stream closed
	// locally so ResetSession/Close will never emit a detached close POST.
	h.baton = ""
	h.streamClosed = true
	if err != nil {
		return nil, fmt.Errorf("failed to execute pipeline:\n%w", err)
	}
	if err := validateAcknowledgement(msg, reply); err != nil {
		return nil, err
	}

	out := make([]PipelineStepResult, len(stmts))
	for i := range stmts {
		r := reply.Results[i]
		if r.Error != nil {
			cause := errors.New(r.Error.Message)
			if r.Type == "error" && r.Response == nil && r.Error.Code != nil && *r.Error.Code == "SQLITE_BUSY" {
				out[i].Err = &sqliteBusyRejection{cause: cause}
			} else {
				out[i].Err = cause
			}
			continue
		}
		if r.Response == nil {
			return nil, hrana.InvalidAcknowledgement(fmt.Errorf("pipeline result %d missing execute response", i))
		}
		execRes, err := r.Response.ExecuteResult()
		if err != nil {
			return nil, err
		}
		out[i].Affected = int64(execRes.AffectedRowCount)
		out[i].LastID = execRes.GetLastInsertRowId()
		if len(execRes.Rows) > 0 {
			rows := make([][]any, len(execRes.Rows))
			for ri, row := range execRes.Rows {
				decoded := make([]any, len(row))
				for ci, cell := range row {
					decoded[ci] = cell.ToValue(execRes.Cols[ci].Type)
				}
				rows[ri] = decoded
			}
			out[i].Rows = rows
		}
	}
	return out, nil
}
