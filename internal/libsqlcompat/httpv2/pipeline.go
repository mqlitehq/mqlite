package hranaV2

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat/hrana"
)

// PipelineStmt describes one independent operation inside a single Hrana HTTP
// /v2/pipeline request: either a single auto-commit SQL statement (Batch empty)
// or one independent transactional Hrana batch (Batch non-empty, starting with
// BEGIN and ending with COMMIT, guarded by an automatic conditional ROLLBACK).
type PipelineStmt struct {
	SQL      string
	Args     []any
	WantRows bool
	Batch    []PipelineStmt
}

// PipelineStepResult holds the outcome of one operation in an independent
// Hrana pipeline. Per-operation SQL rejections populate Err without
// invalidating sibling operations in the same pipeline.
type PipelineStepResult struct {
	Rows      [][]any
	Affected  int64
	LastID    int64
	BatchRows [][][]any
	Err       error
}

// PipelineExecutor executes a batch of independent statements/batches in one
// HTTP round trip on a single-lease HTTP Hrana connection.
type PipelineExecutor interface {
	ExecuteIndependentPipeline(ctx context.Context, stmts []PipelineStmt) ([]PipelineStepResult, error)
}

func buildHranaStmt(stmtSpec PipelineStmt, opIdx, stepIdx int) (*hrana.Stmt, error) {
	sqlCopy := stmtSpec.SQL
	stmt := &hrana.Stmt{
		Sql:      &sqlCopy,
		WantRows: stmtSpec.WantRows,
	}
	if len(stmtSpec.Args) > 0 {
		converted := make([]any, len(stmtSpec.Args))
		for j, arg := range stmtSpec.Args {
			val, err := driver.DefaultParameterConverter.ConvertValue(arg)
			if err != nil {
				if stepIdx >= 0 {
					return nil, fmt.Errorf("pipeline batch %d step %d arg %d: %w", opIdx, stepIdx, j, err)
				}
				return nil, fmt.Errorf("pipeline statement %d arg %d: %w", opIdx, j, err)
			}
			converted[j] = val
		}
		if err := stmt.AddPositionalArgs(converted); err != nil {
			if stepIdx >= 0 {
				return nil, fmt.Errorf("pipeline batch %d step %d args: %w", opIdx, stepIdx, err)
			}
			return nil, fmt.Errorf("pipeline statement %d args: %w", opIdx, err)
		}
	}
	return stmt, nil
}

func decodeStmtRows(execRes *hrana.StmtResult) [][]any {
	if execRes == nil || len(execRes.Rows) == 0 {
		return nil
	}
	rows := make([][]any, len(execRes.Rows))
	for ri, row := range execRes.Rows {
		decoded := make([]any, len(row))
		for ci, cell := range row {
			decoded[ci] = cell.ToValue(execRes.Cols[ci].Type)
		}
		rows[ri] = decoded
	}
	return rows
}

func buildIndependentBatch(steps []PipelineStmt, opIdx int) (*hrana.Batch, error) {
	if len(steps) < 2 {
		return nil, fmt.Errorf("pipeline batch %d requires at least BEGIN and COMMIT", opIdx)
	}
	batch := &hrana.Batch{Steps: make([]hrana.BatchStep, 0, len(steps)+1)}
	for sIdx, spec := range steps {
		stmt, err := buildHranaStmt(spec, opIdx, sIdx)
		if err != nil {
			return nil, err
		}
		var cond *hrana.BatchCondition
		if sIdx > 0 {
			prev := int32(sIdx - 1)
			cond = &hrana.BatchCondition{Type: "ok", Step: &prev}
		}
		batch.Add(*stmt, cond)
	}
	// Roll back only if BEGIN (step 0) succeeded and COMMIT (last step) did not,
	// leaving the Hrana stream clean for subsequent operations in the pipeline.
	beginIdx := int32(0)
	commitIdx := int32(len(steps) - 1)
	rollbackSQL := "ROLLBACK"
	batch.Add(
		hrana.Stmt{Sql: &rollbackSQL, WantRows: false},
		&hrana.BatchCondition{
			Type: "and",
			Conds: []hrana.BatchCondition{
				{Type: "ok", Step: &beginIdx},
				{Type: "not", Cond: &hrana.BatchCondition{Type: "ok", Step: &commitIdx}},
			},
		},
	)
	return batch, nil
}

// ExecuteIndependentPipeline sends one Hrana /v2/pipeline request containing
// len(stmts) independent "execute" or transactional "batch" requests followed
// by a trailing "close" request. One operation's SQL error or zero-row result
// never rolls back its peers, and closing the stream inline avoids detached
// stream-cleanup HTTP traffic.
func (h *hranaV2Conn) ExecuteIndependentPipeline(ctx context.Context, stmts []PipelineStmt) ([]PipelineStepResult, error) {
	if len(stmts) == 0 {
		return nil, nil
	}
	msg := &hrana.PipelineRequest{}
	for i := range stmts {
		if len(stmts[i].Batch) > 0 {
			batch, err := buildIndependentBatch(stmts[i].Batch, i)
			if err != nil {
				return nil, err
			}
			msg.Add(hrana.StreamRequest{Type: "batch", Batch: batch})
			continue
		}
		stmt, err := buildHranaStmt(stmts[i], i, -1)
		if err != nil {
			return nil, err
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
			if r.Type == "error" && r.Response == nil && r.Error.Code != nil {
				switch *r.Error.Code {
				case "SQLITE_BUSY":
					out[i].Err = &sqliteBusyRejection{cause: cause}
				case "RESPONSE_TOO_LARGE":
					if (len(stmts[i].Batch) > 0 && isTransactionalNonReturningCommitBatch(stmts[i].Batch)) ||
						(len(stmts[i].Batch) == 0 && isReadOnlySelectStmt(stmts[i].SQL)) {
						out[i].Err = &responseTooLargeRejection{cause: cause}
					} else {
						out[i].Err = cause
					}
				default:
					out[i].Err = cause
				}
			} else {
				out[i].Err = cause
			}
			continue
		}
		if r.Response == nil {
			return nil, hrana.InvalidAcknowledgement(fmt.Errorf("pipeline result %d missing response", i))
		}
		if len(stmts[i].Batch) > 0 {
			batchRes, err := r.Response.BatchResult()
			if err != nil {
				var invalid *hrana.InvalidAcknowledgementError
				if errors.As(err, &invalid) {
					return nil, err
				}
				// Inspect the validated raw BatchResult to classify definite
				// rolled-back SQLITE_BUSY and pre-COMMIT RESPONSE_TOO_LARGE
				// rejections safely while keeping ambiguous commit/rollback
				// failures non-retryable.
				out[i].Err = classifyPipelineBatchError(r.Response.Result, stmts[i].Batch, err)
				continue
			}
			stepRows := make([][][]any, len(stmts[i].Batch))
			for sIdx := range stmts[i].Batch {
				stepRows[sIdx] = decodeStmtRows(batchRes.StepResults[sIdx])
			}
			out[i].BatchRows = stepRows
			continue
		}
		execRes, err := r.Response.ExecuteResult()
		if err != nil {
			return nil, err
		}
		out[i].Affected = int64(execRes.AffectedRowCount)
		out[i].LastID = execRes.GetLastInsertRowId()
		out[i].Rows = decodeStmtRows(execRes)
	}
	return out, nil
}

func classifyPipelineBatchError(raw json.RawMessage, steps []PipelineStmt, fallback error) error {
	stepCount := len(steps)
	var res hrana.BatchResult
	if err := json.Unmarshal(raw, &res); err != nil || len(res.StepErrors) != stepCount+1 || len(res.StepResults) != stepCount+1 {
		return fallback
	}
	failIdx := -1
	var failErr *hrana.Error
	for i := 0; i < stepCount; i++ {
		if res.StepErrors[i] != nil {
			failIdx = i
			failErr = res.StepErrors[i]
			break
		}
	}
	if failIdx < 0 || failErr == nil {
		return fallback
	}
	// Definite non-commit holds only when the error occurred either before
	// BEGIN succeeded (step 0) OR the conditional ROLLBACK step succeeded cleanly.
	if failErr.Code != nil {
		rolledBack := failIdx == 0 || (res.StepResults[stepCount] != nil && res.StepErrors[stepCount] == nil)
		switch *failErr.Code {
		case "SQLITE_BUSY":
			if rolledBack {
				return &sqliteBusyRejection{cause: errors.New(failErr.Message)}
			}
		case "RESPONSE_TOO_LARGE":
			if rolledBack && failIdx < stepCount-1 && isTransactionalNonReturningCommitBatch(steps) {
				return &responseTooLargeRejection{cause: errors.New(failErr.Message)}
			}
		}
	}
	return fallback
}
