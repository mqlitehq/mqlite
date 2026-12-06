package libsqlcompat

import httpv2 "github.com/mqlitehq/mqlite/internal/libsqlcompat/httpv2"

// PipelineStmt describes one independent statement inside a Hrana HTTP pipeline.
type PipelineStmt = httpv2.PipelineStmt

// PipelineStepResult holds one statement's independent outcome inside a pipeline.
type PipelineStepResult = httpv2.PipelineStepResult

// PipelineExecutor executes independent statements in one HTTP Hrana round trip.
type PipelineExecutor = httpv2.PipelineExecutor
