package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
	libsql "github.com/tursodatabase/libsql-client-go/libsql"
)

// openHTTPHranaDB opens the documented libsql:// transport through a conservative
// compatibility adapter for libsql-client-go's HTTP v2 connection lifecycle
// (MQLITE-163).
//
// A successful Hrana response may carry no baton, which means the server closed
// that logical stream. The deprecated driver records that fact internally but
// does not implement driver.Validator, so database/sql can otherwise return the
// known-closed connection to an idle slot or directly to a waiting caller. The
// next operation then fails locally with driver.ErrBadConn before sending HTTP.
//
// Treat each driver connection as one database/sql lease (a whole transaction is
// one lease). Validator runs only when that lease is returned, so it never breaks
// a transaction in progress; returning false prevents both idle reuse and direct
// waiter handoff. The driver's shared http.DefaultTransport still reuses the
// underlying TCP/TLS connection. The pinned internal HTTP compatibility copy
// also bounds detached cleanup without changing foreground SQL (MQLITE-164).
// Remove this adapter when a maintained pure-Go driver provides both contracts.
func openHTTPHranaDB(dsn string) (*sql.DB, error) {
	// Use the driver's sql.Open-compatible DSN parser so this adapter preserves
	// the existing authToken/tls URL contract exactly. NewConnector intentionally
	// rejects those legacy query parameters, while resolveDSN still emits them.
	// Re-parsing the URL here would risk changing credential or TLS behavior.
	base := libsqlDSNConnector{dsn: dsn, opener: libsqlcompat.NewOpener()}
	return sql.OpenDB(singleLeaseConnector{Connector: base}), nil
}

// libsqlDSNConnector is the driver.Connector equivalent of sql.Open("libsql",
// dsn). The upstream Driver does not implement driver.DriverContext, so this is
// the narrow bridge needed to place the validity adapter around each connection.
type libsqlDSNConnector struct {
	dsn    string
	opener *libsqlcompat.Opener
}

func (c libsqlDSNConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateRemoteConnectionDSN(c.dsn); err != nil {
		return nil, err
	}
	opener := c.opener
	if opener == nil {
		opener = libsqlcompat.NewOpener()
	}
	conn, err := opener.OpenHTTP(c.dsn)
	return conn, redactedRemoteURLError(err)
}

func validateRemoteConnectionDSN(dsn string) error {
	u, err := url.Parse(dsn)
	if err != nil {
		return redactedRemoteURLError(err)
	}
	// Fragments are omitted from HTTP requests and can capture an appended token.
	if u.Fragment != "" || strings.Contains(dsn, "#") {
		return errors.New("remote database URL must not contain a fragment")
	}
	return nil
}

// Remote connection strings can contain an injected authentication token.
// Preserve the URL operation and cause while omitting the connection string.
func redactedRemoteURLError(err error) error {
	var urlError *url.Error
	if errors.As(err, &urlError) {
		return &url.Error{Op: urlError.Op, Err: urlError.Err}
	}
	return err
}

func (libsqlDSNConnector) Driver() driver.Driver { return libsql.Driver{} }

type singleLeaseConnector struct {
	driver.Connector
}

func (c singleLeaseConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	httpConn, ok := conn.(httpHranaConn)
	if !ok {
		_ = conn.Close()
		return nil, fmt.Errorf("libsql HTTP connection does not provide the required context interfaces")
	}
	return &singleLeaseConn{httpHranaConn: httpConn}, nil
}

// singleLeaseConn deliberately reports itself invalid when database/sql returns
// it to the pool. Requiring and embedding the current driver's context-aware
// interface set preserves query, transaction, and cancellation behavior without
// falling back to the deprecated driver.Conn.Begin method.
type httpHranaConn interface {
	driver.Conn
	driver.ConnPrepareContext
	driver.ConnBeginTx
	driver.ExecerContext
	driver.QueryerContext
}

type singleLeaseConn struct {
	httpHranaConn
}

func (*singleLeaseConn) IsValid() bool { return false }

func (c *singleLeaseConn) ExecuteIndependentPipeline(ctx context.Context, stmts []libsqlcompat.PipelineStmt) ([]libsqlcompat.PipelineStepResult, error) {
	exec, ok := c.httpHranaConn.(libsqlcompat.PipelineExecutor)
	if !ok {
		return nil, fmt.Errorf("libsql HTTP connection does not support independent pipeline execution")
	}
	return exec.ExecuteIndependentPipeline(ctx, stmts)
}

// The pinned HTTP driver uses context.Background in driver.Tx.Commit and
// Rollback, even when BeginTx received a deadline. Keep transaction control on
// that same logical connection, but use the caller's context for COMMIT. This
// does not return while the HTTP operation is still running in a goroutine
// (MQLITE-163). Detached stream-close cleanup retains its separate per-opener
// budget (MQLITE-164); this wrapper neither joins nor confirms that work.
func (c *singleLeaseConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if _, err := c.httpHranaConn.BeginTx(ctx, opts); err != nil {
		return nil, err
	}
	return &singleLeaseTx{conn: c.httpHranaConn, ctx: ctx}, nil
}

const remoteTransactionCleanupTimeout = 5 * time.Second

type singleLeaseTx struct {
	conn httpHranaConn
	ctx  context.Context
}

// database/sql marks its transaction done before calling driver.Tx.Commit.
// A cancellation found here must still roll back, and the engine must know no
// COMMIT was sent rather than classifying a deadline as an ambiguous timeout.
type remoteCommitNotStartedError struct{ cause error }

func (e *remoteCommitNotStartedError) Error() string { return e.cause.Error() }
func (e *remoteCommitNotStartedError) Unwrap() error { return e.cause }

func (t *singleLeaseTx) Commit() error {
	if err := t.ctx.Err(); err != nil {
		_ = t.Rollback()
		return &remoteCommitNotStartedError{cause: err}
	}
	_, err := t.conn.ExecContext(t.ctx, "COMMIT", nil)
	if err != nil && t.ctx.Err() != nil {
		// Once COMMIT starts, cancellation cannot prove that the server did not
		// apply it. Preserve the engine's unknown-outcome contract; exposing the
		// context sentinel here could invite an unsafe replay of the closure.
		return fmt.Errorf("%w: remote commit interrupted before acknowledgement", ErrOutcomeUnknown)
	}
	return err
}

func (t *singleLeaseTx) Rollback() error {
	// The caller is often canceled when database/sql asks for rollback. Give
	// cleanup its own finite budget so cancellation does not skip the request,
	// and a broken storage path cannot block this transaction's cleanup forever.
	ctx, cancel := context.WithTimeout(context.Background(), remoteTransactionCleanupTimeout)
	defer cancel()
	_, err := t.conn.ExecContext(ctx, "ROLLBACK", nil)
	return err
}

var (
	_ driver.Connector              = libsqlDSNConnector{}
	_ driver.Connector              = singleLeaseConnector{}
	_ driver.Validator              = (*singleLeaseConn)(nil)
	_ driver.ConnPrepareContext     = (*singleLeaseConn)(nil)
	_ driver.ConnBeginTx            = (*singleLeaseConn)(nil)
	_ driver.ExecerContext          = (*singleLeaseConn)(nil)
	_ driver.QueryerContext         = (*singleLeaseConn)(nil)
	_ libsqlcompat.PipelineExecutor = (*singleLeaseConn)(nil)
	_ driver.Tx                     = (*singleLeaseTx)(nil)
)
