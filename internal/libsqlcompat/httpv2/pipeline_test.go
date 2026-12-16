package hranaV2

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat/hrana"
)

func TestExecuteIndependentPipelinePartialErrorAndValidation(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var req hrana.PipelineRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(req.Requests) != 4 || req.Requests[3].Type != "close" {
			t.Errorf("unexpected pipeline requests: %d last=%s", len(req.Requests), req.Requests[len(req.Requests)-1].Type)
			http.Error(w, "bad request count", http.StatusBadRequest)
			return
		}
		resp := map[string]any{
			"baton":    nil,
			"base_url": nil,
			"results": []any{
				map[string]any{
					"type": "ok",
					"response": map[string]any{
						"type": "execute",
						"result": map[string]any{
							"cols":               []any{map[string]any{"name": "id", "decltype": "INTEGER"}},
							"rows":               []any{[]any{map[string]any{"type": "integer", "value": "101"}}},
							"affected_row_count": 1,
							"last_insert_rowid":  "101",
						},
					},
				},
				map[string]any{
					"type": "error",
					"error": map[string]any{
						"message": "database is locked",
						"code":    "SQLITE_BUSY",
					},
				},
				map[string]any{
					"type": "ok",
					"response": map[string]any{
						"type": "execute",
						"result": map[string]any{
							"cols":               []any{map[string]any{"name": "id", "decltype": "INTEGER"}},
							"rows":               []any{[]any{map[string]any{"type": "integer", "value": "102"}}},
							"affected_row_count": 1,
							"last_insert_rowid":  "102",
						},
					},
				},
				map[string]any{
					"type":     "ok",
					"response": map[string]any{"type": "close"},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	cm := NewCleanupManager()
	raw := Connect(srv.URL, "", "", false, "", cm)
	exec := raw.(PipelineExecutor)

	res, err := exec.ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "INSERT INTO messages VALUES (?)", Args: []any{"a"}, WantRows: true},
		{SQL: "INSERT INTO messages VALUES (?)", Args: []any{"b"}, WantRows: true},
		{SQL: "INSERT INTO messages VALUES (?)", Args: []any{"c"}, WantRows: true},
	})
	if err != nil {
		t.Fatalf("ExecuteIndependentPipeline failed: %v", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("HTTP requests=%d, want 1", got)
	}
	if len(res) != 3 {
		t.Fatalf("len(res)=%d, want 3", len(res))
	}
	if res[0].Err != nil || len(res[0].Rows) != 1 || res[0].Rows[0][0] != int64(101) {
		t.Fatalf("step 0=%+v, want seq 101", res[0])
	}
	var coded interface{ Code() int }
	if res[1].Err == nil || !errors.As(res[1].Err, &coded) || coded.Code() != 5 {
		t.Fatalf("step 1 err=%v, want typed SQLITE_BUSY (code 5)", res[1].Err)
	}
	if res[2].Err != nil || len(res[2].Rows) != 1 || res[2].Rows[0][0] != int64(102) {
		t.Fatalf("step 2=%+v, want seq 102", res[2])
	}
	_ = raw.Close()
	if got := requests.Load(); got != 1 {
		t.Fatalf("inline close emitted extra HTTP requests: got=%d want=1", got)
	}
	if stats := cm.Stats(); stats.Active != 0 || stats.Skipped != 0 {
		t.Fatalf("inline close should not emit detached cleanup: stats=%+v", stats)
	}
}

func TestExecuteIndependentPipelineRejectsTruncatedAcknowledgement(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{
			"baton":    nil,
			"base_url": nil,
			"results": []any{
				map[string]any{
					"type": "ok",
					"response": map[string]any{
						"type": "execute",
						"result": map[string]any{
							"cols":               []any{},
							"rows":               []any{},
							"affected_row_count": 1,
						},
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	raw := Connect(srv.URL, "", "", false, "", NewCleanupManager())
	defer raw.Close()
	exec := raw.(PipelineExecutor)

	_, err := exec.ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "INSERT INTO t VALUES (1)", WantRows: true},
		{SQL: "INSERT INTO t VALUES (2)", WantRows: true},
	})
	var invalid *hrana.InvalidAcknowledgementError
	if !errors.As(err, &invalid) {
		t.Fatalf("truncated pipeline reply err=%v, want InvalidAcknowledgementError", err)
	}
}

func TestExecuteIndependentPipelineBatchBusyClassification(t *testing.T) {
	okEmpty := map[string]any{"cols": []any{}, "rows": []any{}, "affected_row_count": 0}
	okSeq := map[string]any{
		"cols":               []any{map[string]any{"name": "id", "decltype": "INTEGER"}},
		"rows":               []any{[]any{map[string]any{"type": "integer", "value": "77"}}},
		"affected_row_count": 1,
		"last_insert_rowid":  "77",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req hrana.PipelineRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(req.Requests) != 4 || req.Requests[0].Type != "batch" || req.Requests[1].Type != "batch" || req.Requests[2].Type != "batch" || req.Requests[3].Type != "close" {
			t.Errorf("unexpected pipeline shape: %d", len(req.Requests))
			http.Error(w, "bad shape", http.StatusBadRequest)
			return
		}
		resp := map[string]any{
			"baton":    nil,
			"base_url": nil,
			"results": []any{
				// Batch 0: BEGIN + INSERT + COMMIT all ok; conditional ROLLBACK skipped.
				map[string]any{
					"type": "ok",
					"response": map[string]any{
						"type": "batch",
						"result": map[string]any{
							"step_results": []any{okEmpty, okSeq, okEmpty, nil},
							"step_errors":  []any{nil, nil, nil, nil},
						},
					},
				},
				// Batch 1: BEGIN ok, INSERT SQLITE_BUSY, COMMIT skipped, ROLLBACK ok -> definite retryable SQLITE_BUSY.
				map[string]any{
					"type": "ok",
					"response": map[string]any{
						"type": "batch",
						"result": map[string]any{
							"step_results": []any{okEmpty, nil, nil, okEmpty},
							"step_errors":  []any{nil, map[string]any{"message": "database is locked", "code": "SQLITE_BUSY"}, nil, nil},
						},
					},
				},
				// Batch 2: BEGIN ok, INSERT ok, COMMIT SQLITE_BUSY, ROLLBACK failed -> NOT typed retryable SQLITE_BUSY.
				map[string]any{
					"type": "ok",
					"response": map[string]any{
						"type": "batch",
						"result": map[string]any{
							"step_results": []any{okEmpty, okSeq, nil, nil},
							"step_errors":  []any{nil, nil, map[string]any{"message": "database is locked", "code": "SQLITE_BUSY"}, map[string]any{"message": "rollback failed", "code": "SQLITE_ERROR"}},
						},
					},
				},
				map[string]any{"type": "ok", "response": map[string]any{"type": "close"}},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	raw := Connect(srv.URL, "", "", false, "", NewCleanupManager())
	defer raw.Close()
	exec := raw.(PipelineExecutor)

	txBatch := []PipelineStmt{
		{SQL: "BEGIN"},
		{SQL: "INSERT INTO messages VALUES (?)", Args: []any{"x"}, WantRows: true},
		{SQL: "COMMIT"},
	}
	res, err := exec.ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{Batch: txBatch},
		{Batch: txBatch},
		{Batch: txBatch},
	})
	if err != nil {
		t.Fatalf("ExecuteIndependentPipeline batch failed: %v", err)
	}
	if res[0].Err != nil || len(res[0].BatchRows) != 3 || len(res[0].BatchRows[1]) != 1 || res[0].BatchRows[1][0][0] != int64(77) {
		t.Fatalf("batch 0 = %+v, want seq 77", res[0])
	}
	var coded interface{ Code() int }
	if res[1].Err == nil || !errors.As(res[1].Err, &coded) || coded.Code() != 5 {
		t.Fatalf("batch 1 err = %v, want typed SQLITE_BUSY (code 5)", res[1].Err)
	}
	var coded2 interface{ Code() int }
	if res[2].Err == nil || errors.As(res[2].Err, &coded2) {
		t.Fatalf("batch 2 err = %v, want untyped non-retryable error when ROLLBACK failed", res[2].Err)
	}
}

func TestExecuteIndependentPipelineValidationAndErrorEdges(t *testing.T) {
	var hits atomic.Int32
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch mode.Load() {
		case 1:
			http.Error(w, "upstream failure", http.StatusInternalServerError)
		case 2:
			// Non-SQLITE_BUSY step error + malformed response payload.
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"baton":    nil,
				"base_url": nil,
				"results": []any{
					map[string]any{
						"type": "error",
						"error": map[string]any{
							"message": "constraint failed",
							"code":    "SQLITE_CONSTRAINT",
						},
					},
					map[string]any{"type": "ok", "response": map[string]any{"type": "close"}},
				},
			})
		case 3:
			// Invalid batch result payload triggers InvalidAcknowledgementError.
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"baton":    nil,
				"base_url": nil,
				"results": []any{
					map[string]any{
						"type": "ok",
						"response": map[string]any{
							"type":   "batch",
							"result": "not-an-object",
						},
					},
					map[string]any{"type": "ok", "response": map[string]any{"type": "close"}},
				},
			})
		}
	}))
	defer srv.Close()

	newExec := func() PipelineExecutor {
		raw := Connect(srv.URL, "", "", false, "", NewCleanupManager())
		t.Cleanup(func() { _ = raw.Close() })
		return raw.(PipelineExecutor)
	}
	exec := newExec()

	// Empty pipeline returns nil with zero HTTP traffic.
	res, err := exec.ExecuteIndependentPipeline(context.Background(), nil)
	if err != nil || res != nil || hits.Load() != 0 {
		t.Fatalf("empty pipeline res=%v err=%v hits=%d", res, err, hits.Load())
	}

	// Batch with <2 steps fails before sending HTTP.
	if _, err := exec.ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{Batch: []PipelineStmt{{SQL: "BEGIN"}}},
	}); err == nil || hits.Load() != 0 {
		t.Fatalf("short batch err=%v hits=%d, want pre-request error", err, hits.Load())
	}

	// Unsupported argument type fails cleanly for both single stmt and batch step.
	if _, err := exec.ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "SELECT ?", Args: []any{struct{}{}}},
	}); err == nil || hits.Load() != 0 {
		t.Fatalf("bad single arg err=%v hits=%d, want pre-request error", err, hits.Load())
	}
	if _, err := exec.ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{Batch: []PipelineStmt{
			{SQL: "BEGIN"},
			{SQL: "SELECT ?", Args: []any{struct{}{}}},
			{SQL: "COMMIT"},
		}},
	}); err == nil || hits.Load() != 0 {
		t.Fatalf("bad batch arg err=%v hits=%d, want pre-request error", err, hits.Load())
	}

	// Transport/HTTP 500 error returns wrapped error.
	mode.Store(1)
	if _, err := newExec().ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "SELECT 1", WantRows: true},
	}); err == nil {
		t.Fatal("expected HTTP 500 error")
	}

	// Non-SQLITE_BUSY step error is returned untyped (not retryable SQLITE_BUSY).
	mode.Store(2)
	res, err = newExec().ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "INSERT INTO t VALUES (1)", WantRows: true},
	})
	if err != nil || len(res) != 1 || res[0].Err == nil {
		t.Fatalf("non-busy step res=%+v err=%v", res, err)
	}
	var coded interface{ Code() int }
	if errors.As(res[0].Err, &coded) {
		t.Fatalf("SQLITE_CONSTRAINT must not be classified as retryable busy: %v", res[0].Err)
	}

	// Malformed batch result triggers InvalidAcknowledgementError.
	mode.Store(3)
	if _, err := newExec().ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{Batch: []PipelineStmt{{SQL: "BEGIN"}, {SQL: "COMMIT"}}},
	}); err == nil {
		t.Fatal("expected malformed batch acknowledgement error")
	}

	// Direct unit tests for classifyPipelineBatchError fallback branches.
	fb := errors.New("fallback")
	twoSteps := []PipelineStmt{{SQL: "BEGIN"}, {SQL: "COMMIT"}}
	if got := classifyPipelineBatchError(json.RawMessage("{"), twoSteps, fb); !errors.Is(got, fb) {
		t.Fatalf("malformed JSON returned %v, want fallback", got)
	}
	noErrBatch, _ := json.Marshal(hrana.BatchResult{
		StepResults: make([]*hrana.StmtResult, 3),
		StepErrors:  make([]*hrana.Error, 3),
	})
	if got := classifyPipelineBatchError(noErrBatch, twoSteps, fb); !errors.Is(got, fb) {
		t.Fatalf("no-error batch returned %v, want fallback", got)
	}
}

func TestPipelineResponseTooLargeClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/pipeline" {
			http.NotFound(w, r)
			return
		}
		var req hrana.PipelineRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		code := "RESPONSE_TOO_LARGE"
		resp := hrana.PipelineResponse{Results: make([]hrana.StreamResult, len(req.Requests))}
		for i, sr := range req.Requests {
			if sr.Type == "close" {
				resp.Results[i] = hrana.StreamResult{Type: "ok", Response: &hrana.StreamResponse{Type: "close"}}
				continue
			}
			resp.Results[i] = hrana.StreamResult{
				Type:  "error",
				Error: &hrana.Error{Message: "Response is too large", Code: &code},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	newExec := func() PipelineExecutor {
		raw := Connect(srv.URL, "", "", false, "", NewCleanupManager())
		t.Cleanup(func() { _ = raw.Close() })
		return raw.(PipelineExecutor)
	}

	// 1. Transactional batch with non-row-returning COMMIT -> typed rejection.
	res, err := newExec().ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{Batch: []PipelineStmt{
			{SQL: "BEGIN", WantRows: false},
			{SQL: "UPDATE messages SET state='locked' RETURNING id, body", WantRows: true},
			{SQL: "COMMIT", WantRows: false},
		}},
	})
	if err != nil || len(res) != 1 || res[0].Err == nil || !IsResponseTooLargeRejection(res[0].Err) {
		t.Fatalf("transactional batch RESPONSE_TOO_LARGE: res=%+v err=%v, want IsResponseTooLargeRejection=true", res, err)
	}

	// 2. Read-only SELECT / WITH -> typed rejection.
	res, err = newExec().ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "SELECT id, body FROM messages", WantRows: true},
	})
	if err != nil || len(res) != 1 || res[0].Err == nil || !IsResponseTooLargeRejection(res[0].Err) {
		t.Fatalf("read-only SELECT RESPONSE_TOO_LARGE: res=%+v err=%v, want IsResponseTooLargeRejection=true", res, err)
	}

	// 3. Single auto-commit UPDATE ... RETURNING -> NOT typed as provably uncommitted.
	res, err = newExec().ExecuteIndependentPipeline(context.Background(), []PipelineStmt{
		{SQL: "UPDATE messages SET state='locked' RETURNING id, body", WantRows: true},
	})
	if err != nil || len(res) != 1 || res[0].Err == nil || IsResponseTooLargeRejection(res[0].Err) {
		t.Fatalf("single auto-commit UPDATE RESPONSE_TOO_LARGE: res=%+v err=%v, want IsResponseTooLargeRejection=false", res, err)
	}

	// 4. Joined errors must never carry IsResponseTooLargeRejection proof.
	if IsResponseTooLargeRejection(errors.Join(&responseTooLargeRejection{cause: errors.New("too large")}, errors.New("other"))) {
		t.Fatal("joined error must not satisfy IsResponseTooLargeRejection")
	}

	// 5. BatchResult step-level RESPONSE_TOO_LARGE before COMMIT with clean ROLLBACK -> typed rejection.
	rtlCode := "RESPONSE_TOO_LARGE"
	threeSteps := []PipelineStmt{
		{SQL: "BEGIN", WantRows: false},
		{SQL: "UPDATE messages SET state='locked' RETURNING id, body", WantRows: true},
		{SQL: "COMMIT", WantRows: false},
	}
	okStmt := &hrana.StmtResult{Cols: []hrana.Column{}, Rows: [][]hrana.Value{}}
	preCommitOK, _ := json.Marshal(hrana.BatchResult{
		StepResults: []*hrana.StmtResult{okStmt, nil, nil, okStmt},
		StepErrors:  []*hrana.Error{nil, {Message: "Response is too large", Code: &rtlCode}, nil, nil},
	})
	if got := classifyPipelineBatchError(preCommitOK, threeSteps, errors.New("fb")); !IsResponseTooLargeRejection(got) {
		t.Fatalf("pre-commit rolled-back RESPONSE_TOO_LARGE = %v, want typed rejection", got)
	}

	// 6. BatchResult step-level RESPONSE_TOO_LARGE where ROLLBACK failed -> fallback (untyped).
	rollbackFailed, _ := json.Marshal(hrana.BatchResult{
		StepResults: []*hrana.StmtResult{okStmt, nil, nil, nil},
		StepErrors:  []*hrana.Error{nil, {Message: "Response is too large", Code: &rtlCode}, nil, {Message: "rb fail"}},
	})
	if got := classifyPipelineBatchError(rollbackFailed, threeSteps, errors.New("fb")); IsResponseTooLargeRejection(got) {
		t.Fatalf("failed rollback RESPONSE_TOO_LARGE must stay untyped, got %v", got)
	}

	// 7. Helper edge cases.
	if isTransactionalNonReturningCommitBatch([]PipelineStmt{{SQL: "COMMIT"}}) {
		t.Fatal("single step must not qualify as transactional batch")
	}
	if isReadOnlySelectStmt("") || isReadOnlySelectStmt("   ") || !isReadOnlySelectStmt("WITH cte AS (SELECT 1) SELECT * FROM cte") {
		t.Fatal("isReadOnlySelectStmt edge cases mismatch")
	}
	rtl := &responseTooLargeRejection{cause: errors.New("too large")}
	if rtl.Error() != "too large" || rtl.Unwrap().Error() != "too large" {
		t.Fatalf("unexpected rtl Error/Unwrap: %q / %v", rtl.Error(), rtl.Unwrap())
	}
}
