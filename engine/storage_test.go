package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mqlitehq/mqlite/internal/authkey"
	"github.com/mqlitehq/mqlite/internal/libsqlcompat"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

// netTimeout is a net.Error whose message contains none of isConnErr's substrings,
// so it exercises the errors.As(net.Error).Timeout() branch specifically (MQLITE-59).
type netTimeout struct{}

func (netTimeout) Error() string   { return "deadline exceeded" }
func (netTimeout) Timeout() bool   { return true }
func (netTimeout) Temporary() bool { return true }

var _ net.Error = netTimeout{}

// ─── Durability pragma ──────────────────────────────────────────────────────

// MQLITE-7: the Synchronous option sets SQLite's PRAGMA synchronous on the local
// connection (0=OFF, 1=NORMAL, 2=FULL). This is the durability vs throughput knob.
func TestSynchronousPragma(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		mode string
		want int64
	}{
		{"", 1}, // default -> NORMAL
		{"NORMAL", 1},
		{"FULL", 2},
		{"OFF", 0},
	} {
		e, err := Open(ctx, Options{
			DB:                "file:" + filepath.Join(t.TempDir(), "mq.db"),
			Synchronous:       tc.mode,
			DisableBackground: true,
		})
		if err != nil {
			t.Fatalf("open synchronous=%q: %v", tc.mode, err)
		}
		var got int64
		if err := e.db.sql.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&got); err != nil {
			t.Fatalf("read pragma (%q): %v", tc.mode, err)
		}
		if got != tc.want {
			t.Errorf("synchronous=%q -> PRAGMA synchronous=%d, want %d", tc.mode, got, tc.want)
		}
		_ = e.Close()
	}
}

// ─── Schema version guard ───────────────────────────────────────────────────

// A fresh DB records the current schema version, and reopening a DB stamped with a
// different version is refused rather than silently running today's DDL against an
// incompatible layout. (Value-agnostic: it asserts the round-trip + the refusal, not
// any particular version string.)
func TestSchemaVersionGuard(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "mq.db")

	e, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if err != nil {
		t.Fatalf("fresh open: %v", err)
	}
	var v string
	if err := e.db.queryRowScan(ctx, []any{&v}, `SELECT value FROM meta WHERE key='schema_version'`); err != nil {
		t.Fatalf("read recorded version: %v", err)
	}
	if v != schemaVersion {
		t.Fatalf("fresh DB recorded version %q, want %q", v, schemaVersion)
	}

	// Stamp an incompatible version, as if the DB were created by another build.
	if _, err := e.db.exec(ctx, `UPDATE meta SET value='legacy' WHERE key='schema_version'`); err != nil {
		t.Fatalf("stamp legacy version: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopening must refuse rather than run new DDL against the old layout (MQLITE-24).
	e2, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if e2 != nil {
		_ = e2.Close()
	}
	if !errors.Is(err, ErrSchemaVersionMismatch) {
		t.Fatalf("reopen with mismatched version: got %v, want ErrSchemaVersionMismatch", err)
	}
}

// The schema-content golden guard (review F13): schemaVersion is an opaque token
// that MUST change whenever the DDL changes incompatibly — but nothing tied the
// token to the actual statements, so a schema edit with a forgotten bump would
// let an old DB pass the version guard and run against a layout it doesn't
// match. Pin both: any DDL drift fails here and forces a DELIBERATE update of
// the hash AND a decision about the token.
//
// If this test fails you changed schemaStmts. Update wantHash to the printed
// value, and bump schemaVersion in schema.go unless the change is provably
// compatible with existing DBs (a comment-only edit inside a statement is not —
// the statements are the contract).
func TestSchemaContentPinnedToVersionToken(t *testing.T) {
	const (
		wantVersion = "7"
		wantHash    = "623db1d9c1f74775cced0fd73494dc8a04d4921de415d617139f0e84b75e0bc8"
	)
	sum := sha256.Sum256([]byte(strings.Join(schemaStmts, "\n")))
	if got := hex.EncodeToString(sum[:]); got != wantHash {
		t.Fatalf("schemaStmts changed (hash %s, pinned %s):\nbump schemaVersion (schema.go) if incompatible, then update wantHash here", got, wantHash)
	}
	if schemaVersion != wantVersion {
		t.Fatalf("schemaVersion changed to %q without updating this pin (wantVersion %q): update both together", schemaVersion, wantVersion)
	}
}

func schemaVersionSixFixture(t *testing.T) []string {
	t.Helper()
	const expiryColumns = `
	    -- Subscription lifetime is fixed when the mapping is first created. Plain
	    -- queues never expire; zero keeps a subscription permanent.
	    expires_at            INTEGER NOT NULL DEFAULT 0 CHECK (
	                              expires_at=0 OR (kind='subscription' AND expires_at>created_at)),`
	var previous []string
	for _, statement := range schemaStmts {
		if strings.Contains(statement, "idx_subscription_expiry") {
			continue
		}
		if strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS queues") {
			statement = strings.Replace(statement, expiryColumns, "", 1)
		}
		previous = append(previous, statement)
	}
	const previousHash = "d3265e30bf62c91a0956a51b664aaabaa487a798a333fa28fcd90e883646c0a4"
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(previous, "\n")))); got != previousHash {
		t.Fatalf("version 6 fixture drifted: %s", got)
	}
	return previous
}

// Version 6 has no fixed subscription lifetime column or expiry index. Refuse
// it before any current DDL runs so a stale broker cannot silently ignore TTLs
// and a current broker cannot reinterpret the old queue layout.
func TestSubscriptionExpirySchemaRejectsVersionSixWithoutMutation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "version-six.db")
	d, err := openDB(ctx, path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range schemaVersionSixFixture(t) {
		if _, err := d.exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.exec(ctx, `INSERT INTO meta VALUES('schema_version','6')`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.exec(ctx, `INSERT INTO queues(name,created_at,updated_at) VALUES('preserved',1,1)`); err != nil {
		t.Fatal(err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}

	if e, err := Open(ctx, Options{DB: path, DisableBackground: true}); !errors.Is(err, ErrSchemaVersionMismatch) || e != nil {
		if e != nil {
			_ = e.Close()
		}
		t.Fatalf("version 6 accepted: %v", err)
	}
	d, err = openDB(ctx, path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	var count int
	if err := d.queryRowScan(ctx, []any{&count}, `SELECT COUNT(*) FROM queues WHERE name='preserved'`); err != nil || count != 1 {
		t.Fatalf("version 6 data changed: count=%d err=%v", count, err)
	}
	if err := d.queryRowScan(ctx, []any{&count}, `SELECT COUNT(*) FROM pragma_table_info('queues') WHERE name='expires_at'`); err != nil || count != 0 {
		t.Fatalf("current column leaked into version 6: count=%d err=%v", count, err)
	}
	if err := d.queryRowScan(ctx, []any{&count}, `SELECT COUNT(*) FROM sqlite_master WHERE name='idx_subscription_expiry'`); err != nil || count != 0 {
		t.Fatalf("current expiry index leaked into version 6: count=%d err=%v", count, err)
	}
}

func TestSubscriptionExpirySchemaConstraintsAndIndex(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	for _, tc := range []struct {
		name, kind         string
		created, expiresAt int64
	}{
		{"plain-positive", "queue", 1, 2},
		{"subscription-negative", "subscription", 1, -1},
		{"subscription-equal", "subscription", 2, 2},
		{"subscription-before", "subscription", 3, 2},
	} {
		if _, err := e.db.exec(ctx, `INSERT INTO queues(name,kind,expires_at,created_at,updated_at) VALUES(?,?,?,?,?)`,
			tc.name, tc.kind, tc.expiresAt, tc.created, tc.created); err == nil {
			t.Fatalf("invalid expiry row %+v passed schema CHECK", tc)
		}
	}
	if _, err := e.db.exec(ctx, `INSERT INTO queues(name,kind,expires_at,created_at,updated_at)
		VALUES('valid-temporary','subscription',2,1,1)`); err != nil {
		t.Fatalf("valid temporary subscription row: %v", err)
	}
	var indexSQL string
	if err := e.db.queryRowScan(ctx, []any{&indexSQL}, `SELECT sql FROM sqlite_master WHERE name='idx_subscription_expiry'`); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(indexSQL, "kind='subscription'") || !strings.Contains(indexSQL, "lifecycle_state='active'") || !strings.Contains(indexSQL, "expires_at>0") {
		t.Fatalf("expiry index is not the bounded active-subscription partial index: %s", indexSQL)
	}
}

// Version 5 had no queue lifecycle columns, bounded-cleanup indexes, or indexed
// message-parent guards. Open must reject it before applying any schema
// statement or changing retained data.
func TestLifecycleSchemaRejectsVersionFiveWithoutMutation(t *testing.T) {
	var previous []string
	for _, statement := range schemaVersionSixFixture(t) {
		if strings.Contains(statement, "idx_queue_deleting") || strings.Contains(statement, "idx_msg_completed") ||
			strings.Contains(statement, "idx_subs_by_subscription") || strings.Contains(statement, "trg_messages_queue_") ||
			strings.Contains(statement, "trg_queues_messages_") {
			continue
		}
		if strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS queues") {
			var kept []string
			for _, line := range strings.Split(statement, "\n") {
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "lifecycle_state ") || strings.HasPrefix(trimmed, "delete_started_at ") {
					continue
				}
				kept = append(kept, line)
			}
			statement = strings.Join(kept, "\n")
		}
		if strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS messages") {
			statement = strings.Replace(statement, "queue          TEXT NOT NULL,",
				"queue          TEXT NOT NULL REFERENCES queues(name) ON DELETE CASCADE,", 1)
		}
		previous = append(previous, statement)
	}
	const previousHash = "755981e5ff9dbd1e04a7e0f1152358452464053ff1a6276300f20135b5c21ec0"
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(previous, "\n")))); got != previousHash {
		t.Fatalf("version 5 fixture drifted: %s", got)
	}

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "version-five.db")
	d, err := openDB(ctx, path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range previous {
		if _, err := d.exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.exec(ctx, `INSERT INTO meta VALUES('schema_version','5')`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.exec(ctx, `INSERT INTO queues(name,created_at,updated_at) VALUES('old',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.exec(ctx, `INSERT INTO messages(queue,enqueued_at,body) VALUES('old',1,?)`, []byte("preserve me")); err != nil {
		t.Fatal(err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}

	if e, err := Open(ctx, Options{DB: path, DisableBackground: true}); !errors.Is(err, ErrSchemaVersionMismatch) || e != nil {
		if e != nil {
			_ = e.Close()
		}
		t.Fatalf("version 5 accepted: %v", err)
	}
	d, err = openDB(ctx, path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	var body []byte
	if err := d.queryRowScan(ctx, []any{&body}, `SELECT body FROM messages WHERE queue='old'`); err != nil || string(body) != "preserve me" {
		t.Fatalf("previous data changed: %q %v", body, err)
	}
	var count int
	if err := d.queryRowScan(ctx, []any{&count}, `SELECT COUNT(*) FROM pragma_table_info('queues') WHERE name='lifecycle_state'`); err != nil || count != 0 {
		t.Fatalf("previous layout mutated: %d %v", count, err)
	}
	if err := d.queryRowScan(ctx, []any{&count}, `SELECT COUNT(*) FROM sqlite_master WHERE name IN (
		'idx_queue_deleting','idx_msg_completed','idx_subs_by_subscription',
		'trg_messages_queue_update','trg_queues_messages_delete','trg_queues_messages_rename')`); err != nil || count != 0 {
		t.Fatalf("version 6 indexes leaked into version 5: %d %v", count, err)
	}
}

// ─── Free-page reclamation ──────────────────────────────────────────────────

// Compact(full=false) must actually return freed pages to the OS — a single
// incremental_vacuum step with no checkpoint reclaimed almost nothing and never shrank the
// file (MQLITE-78). After draining a queue, Compact empties the freelist and shrinks the file.
func TestCompactReclaimsFreePages(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "mq.db")
	e, _ := testEngineAt(t, path)
	mustQueue(t, e, "q", QueueConfig{})

	body := make([]byte, 4096)
	for i := 0; i < 500; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 500; i++ {
		m := recvOne(t, e, "q")
		if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
			t.Fatal(err)
		}
	}
	// Materialize the deletes onto the main-DB freelist so the "before" state is deterministic.
	if _, err := e.db.exec(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	fi1, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	var before int
	if err := e.db.queryRowScan(ctx, []any{&before}, `PRAGMA freelist_count`); err != nil {
		t.Fatal(err)
	}
	if before < 100 {
		t.Fatalf("expected a sizable freelist to reclaim; got %d free pages", before)
	}

	if err := e.Compact(ctx, false); err != nil {
		t.Fatal(err)
	}

	var after int
	if err := e.db.queryRowScan(ctx, []any{&after}, `PRAGMA freelist_count`); err != nil {
		t.Fatal(err)
	}
	if after > 16 {
		t.Fatalf("Compact left %d free pages (was %d); incremental reclaim should empty the freelist", after, before)
	}
	fi2, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi2.Size() >= fi1.Size() {
		t.Fatalf("Compact did not shrink the file: %d -> %d bytes", fi1.Size(), fi2.Size())
	}
}

// ─── Single-writer lock ─────────────────────────────────────────────────────

// MQLITE-6: a local file DB is single-writer — a second opener is rejected with
// ErrDBLocked rather than racing the first on crash recovery / claims.
func TestFileDBSingleWriter(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "mq.db")

	e1, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}

	e2, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if !errors.Is(err, ErrDBLocked) {
		if e2 != nil {
			_ = e2.Close()
		}
		t.Fatalf("second open of the same file: got err=%v, want ErrDBLocked", err)
	}

	// Releasing the first frees the lock so the file can be reopened.
	if err := e1.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}
	e3, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	_ = e3.Close()
}

// MQLITE-60: the lock sidecar is keyed on the CANONICAL path, so every spelling
// of the same physical file must collide on one .lock — dot segments, DSN query
// options, and (where the file exists) symlinked directories included. Before
// the fix each spelling derived its own sidecar and two writers could open one
// file.
func TestFileDBSingleWriterPathSpellings(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clean := filepath.Join(dir, "mq.db")

	e1, err := Open(ctx, Options{DB: "file:" + clean, DisableBackground: true})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	defer e1.Close()

	sep := string(os.PathSeparator)
	dotted := dir + sep + "." + sep + "mq.db"                                      // dir/./mq.db
	parent := dir + sep + ".." + sep + filepath.Base(dir) + sep + "mq.db"          // dir/../dir/mq.db
	for _, spelling := range []string{dotted, parent, clean + "?_pragma=foo(1)"} { // + DSN options
		e2, err := Open(ctx, Options{DB: "file:" + spelling, DisableBackground: true})
		if !errors.Is(err, ErrDBLocked) {
			if e2 != nil {
				_ = e2.Close()
			}
			t.Fatalf("spelling %q must collide on the same lock: got err=%v, want ErrDBLocked", spelling, err)
		}
	}

	if runtime.GOOS != "windows" { // symlinks need privileges on Windows runners
		link := filepath.Join(t.TempDir(), "dir-link")
		if err := os.Symlink(dir, link); err != nil {
			t.Skipf("symlink: %v", err)
		}
		e2, err := Open(ctx, Options{DB: "file:" + filepath.Join(link, "mq.db"), DisableBackground: true})
		if !errors.Is(err, ErrDBLocked) {
			if e2 != nil {
				_ = e2.Close()
			}
			t.Fatalf("symlinked spelling must collide on the same lock: got err=%v, want ErrDBLocked", err)
		}
	}
}

// :memory: DBs are private per handle, so concurrent opens must NOT be locked.
func TestMemoryDBNotLocked(t *testing.T) {
	ctx := context.Background()
	e1, err := Open(ctx, Options{DB: ":memory:", DisableBackground: true})
	if err != nil {
		t.Fatalf("first :memory: open: %v", err)
	}
	defer e1.Close()
	e2, err := Open(ctx, Options{DB: ":memory:", DisableBackground: true})
	if err != nil {
		t.Fatalf("second :memory: open must not be locked: %v", err)
	}
	defer e2.Close()
}

// ─── Remote retry classification ────────────────────────────────────────────

const closedStreamHranaResponse = `{
  "baton": null,
  "base_url": null,
  "results": [{
    "type": "ok",
    "response": {
      "type": "execute",
      "result": {
        "cols": [{"name": "value", "decltype": "INTEGER"}],
        "rows": [[{"type": "integer", "value": "1"}]],
        "affected_row_count": 1,
        "last_insert_rowid": "1",
        "replication_index": "1"
      }
    }
  }]
}`

func newClosedStreamHranaPool(tb testing.TB, maxOpen, maxIdle int) (*sql.DB, *atomic.Int64) {
	tb.Helper()
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Method != http.MethodPost || r.URL.Path != "/v2/pipeline" {
			tb.Errorf("Hrana request = %s %s, want POST /v2/pipeline", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer regression-token" {
			tb.Errorf("Hrana request authorization was not propagated")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, closedStreamHranaResponse)
	}))
	tb.Cleanup(server.Close)

	dsn := "libsql://" + strings.TrimPrefix(server.URL, "http://") + "?tls=0&authToken=regression-token"
	pool, err := openHTTPHranaDB(dsn)
	if err != nil {
		tb.Fatalf("open HTTP Hrana pool: %v", err)
	}
	pool.SetMaxOpenConns(maxOpen)
	pool.SetMaxIdleConns(maxIdle)
	tb.Cleanup(func() { _ = pool.Close() })
	return pool, &calls
}

// MQLITE-164: the cleanup cap must be shared by all logical leases of one
// database, without making a foreground lease wait for a cleanup slot. A
// separate database handle must retain its own capacity.
func TestHTTPHranaCleanupCapacityIsSharedAndDoesNotBlockSQL(t *testing.T) {
	var sqlCalls, closeCalls, active, canceled atomic.Int64
	release := make(chan struct{})
	var releaseOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var request struct {
			Requests []struct {
				Type string `json:"type"`
			} `json:"requests"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Requests) != 1 {
			t.Error("invalid cleanup-capacity request")
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if request.Requests[0].Type == "close" {
			closeCalls.Add(1)
			active.Add(1)
			defer active.Add(-1)
			select {
			case <-release:
				_, _ = io.WriteString(w, `{"baton":null,"results":[{"type":"ok","response":{"type":"close"}}]}`)
			case <-r.Context().Done():
				canceled.Add(1)
			}
			return
		}
		n := sqlCalls.Add(1)
		response := strings.Replace(closedStreamHranaResponse, `"baton": null`, fmt.Sprintf(`"baton":"cleanup-%d"`, n), 1)
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(server.Close)
	dsn := "libsql://" + strings.TrimPrefix(server.URL, "http://") + "?tls=0"
	pool, err := openHTTPHranaDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(4)
	pool.SetMaxIdleConns(0)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		cancel()
		_ = pool.Close()
		deadline := time.Now().Add(3 * time.Second)
		for active.Load() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if got := active.Load(); got != 0 {
			t.Errorf("cleanup HTTP requests remain after release: %d", got)
		}
	})
	waitActive := func(want int64) {
		t.Helper()
		for active.Load() != want && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		if got := active.Load(); got != want {
			t.Fatalf("active cleanup requests = %d, want %d", got, want)
		}
	}
	for i := 0; i < 16; i++ {
		if _, err := pool.ExecContext(ctx, "UPDATE messages SET state='active'"); err != nil {
			t.Fatal(err)
		}
	}
	waitActive(16)
	for i := 0; i < 32; i++ {
		if _, err := pool.ExecContext(ctx, "UPDATE messages SET state='active'"); err != nil {
			t.Fatalf("healthy SQL blocked behind stream cleanup: %v", err)
		}
	}
	if got := closeCalls.Load(); got != 16 || canceled.Load() != 0 {
		t.Fatalf("saturated cleanup changed or expired before foreground returned: calls=%d canceled=%d", got, canceled.Load())
	}
	other, err := openHTTPHranaDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	other.SetMaxIdleConns(0)
	if _, err := other.ExecContext(ctx, "UPDATE messages SET state='active'"); err != nil {
		t.Fatal(err)
	}
	waitActive(17)
	if got := sqlCalls.Load(); got != 49 {
		t.Fatalf("SQL calls = %d, want 49 without retries", got)
	}
}

// The HTTP Hrana server may return a successful result with no baton, which means
// it closed the logical stream. libsql-client-go remembers that state but lacks a
// driver.Validator, so an ordinary database/sql pool can hand the known-closed
// connection to the next explicit *sql.Conn user. MQLite's adapter must discard it
// before both idle reuse and direct handoff to a waiter (MQLITE-163).
func TestHranaClosedStreamIsDiscardedBeforeFreshReuse(t *testing.T) {
	runQuery := func(t *testing.T, pool *sql.DB) {
		t.Helper()
		conn, err := pool.Conn(context.Background())
		if err != nil {
			t.Fatalf("acquire query connection: %v", err)
		}
		defer conn.Close()
		rows, err := conn.QueryContext(context.Background(), "SELECT 1")
		if err != nil {
			t.Fatalf("query on a fresh logical stream: %v", err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("query returned no row: %v", rows.Err())
		}
		var got int64
		if err := rows.Scan(&got); err != nil || got != 1 {
			t.Fatalf("query row = %d, %v; want 1", got, err)
		}
	}

	t.Run("idle", func(t *testing.T) {
		pool, calls := newClosedStreamHranaPool(t, 1, 1)
		runQuery(t, pool)
		runQuery(t, pool)
		if got := calls.Load(); got != 2 {
			t.Fatalf("HTTP calls = %d, want one successful request per lease", got)
		}
	})

	t.Run("waiter_handoff", func(t *testing.T) {
		pool, calls := newClosedStreamHranaPool(t, 1, 1)
		first, err := pool.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		rows, err := first.QueryContext(context.Background(), "SELECT 1")
		if err != nil {
			t.Fatalf("first query: %v", err)
		}
		_ = rows.Close()

		waiter := make(chan *sql.Conn, 1)
		waitErr := make(chan error, 1)
		go func() {
			conn, err := pool.Conn(context.Background())
			if err != nil {
				waitErr <- err
				return
			}
			waiter <- conn
		}()
		deadline := time.Now().Add(5 * time.Second)
		for pool.Stats().WaitCount == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if pool.Stats().WaitCount == 0 {
			_ = first.Close()
			t.Fatal("second connection never waited for the MaxOpen=1 lease")
		}
		if err := first.Close(); err != nil {
			t.Fatalf("release first connection: %v", err)
		}

		var second *sql.Conn
		select {
		case second = <-waiter:
		case err := <-waitErr:
			t.Fatalf("waiter acquire: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("waiter did not receive a replacement connection")
		}
		defer second.Close()
		rows, err = second.QueryContext(context.Background(), "SELECT 1")
		if err != nil {
			t.Fatalf("waiter reused the closed logical stream: %v", err)
		}
		_ = rows.Close()
		if got := calls.Load(); got != 2 {
			t.Fatalf("HTTP calls = %d, want two successful requests on separate leases", got)
		}
	})

	t.Run("exec", func(t *testing.T) {
		pool, calls := newClosedStreamHranaPool(t, 1, 1)
		for i := 0; i < 2; i++ {
			conn, err := pool.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			_, execErr := conn.ExecContext(context.Background(), "DELETE FROM messages WHERE 0")
			closeErr := conn.Close()
			if execErr != nil || closeErr != nil {
				t.Fatalf("exec lease %d: exec=%v close=%v", i+1, execErr, closeErr)
			}
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("HTTP calls = %d, want one successful request per lease", got)
		}
	})
}

// BenchmarkHranaSingleLeaseExec tracks the cost of the conservative lifecycle
// adapter without a noisy pass/fail latency threshold. Each operation gets a new
// logical driver connection after a successful null-baton response, while the
// loopback HTTP transport remains shared. The weekly benchmark workflow records
// time and allocations for trend comparison.
func BenchmarkHranaSingleLeaseExec(b *testing.B) {
	pool, calls := newClosedStreamHranaPool(b, 4, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := pool.ExecContext(context.Background(), "DELETE FROM messages WHERE 0"); err != nil {
			b.Fatalf("exec %d: %v", i, err)
		}
	}
	b.StopTimer()
	got := calls.Load()
	if got != int64(b.N) {
		b.Fatalf("HTTP calls = %d, want %d", got, b.N)
	}
	b.ReportMetric(float64(got)/float64(b.N), "http_req/op")
}

// A single database/sql lease spans the entire transaction. Validator must not
// discard the wrapped connection between BEGIN, the body, and COMMIT; it only
// rejects the connection after the transaction returns its lease to the pool.
func TestHranaTransactionKeepsOneLease(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Method != http.MethodPost || r.URL.Path != "/v2/pipeline" {
			t.Errorf("Hrana request = %s %s, want POST /v2/pipeline", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer regression-token" {
			t.Errorf("Hrana request authorization was not propagated")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read Hrana request: %v", err)
			http.Error(w, "read request", http.StatusInternalServerError)
			return
		}
		n := calls.Add(1)
		wantSQL := []string{"BEGIN", "UPDATE messages SET state='active'", "COMMIT", "DELETE FROM messages WHERE 0"}
		if n > int64(len(wantSQL)) {
			t.Errorf("unexpected Hrana request %d: %s", n, body)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		if !bytes.Contains(body, []byte(wantSQL[n-1])) {
			t.Errorf("Hrana request %d does not contain %q: %s", n, wantSQL[n-1], body)
		}
		if n == 1 {
			if bytes.Contains(body, []byte(`"baton":"transaction-baton"`)) {
				t.Errorf("BEGIN unexpectedly carried an existing baton: %s", body)
			}
		} else if n <= 3 && !bytes.Contains(body, []byte(`"baton":"transaction-baton"`)) {
			t.Errorf("transaction request %d lost its baton: %s", n, body)
		}

		response := closedStreamHranaResponse
		if n < 3 {
			response = strings.Replace(response, `"baton": null`, `"baton": "transaction-baton"`, 1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(server.Close)

	dsn := "libsql://" + strings.TrimPrefix(server.URL, "http://") + "?tls=0&authToken=regression-token"
	pool, err := openHTTPHranaDB(dsn)
	if err != nil {
		t.Fatalf("open HTTP Hrana pool: %v", err)
	}
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = pool.Close() })

	tx, err := pool.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	if _, err := tx.ExecContext(context.Background(), "UPDATE messages SET state='active'"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("transaction body: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit transaction: %v", err)
	}
	if _, err := pool.ExecContext(context.Background(), "DELETE FROM messages WHERE 0"); err != nil {
		t.Fatalf("fresh post-transaction lease: %v", err)
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("HTTP calls = %d, want BEGIN, body, COMMIT, and one fresh lease", got)
	}
}

type hranaTerminalFixture struct {
	mu           sync.Mutex
	requests     []string
	batons       []string
	target       string
	lostReply    bool
	entered      chan struct{}
	finished     chan struct{}
	release      chan struct{}
	enteredOnce  sync.Once
	finishedOnce sync.Once
	releaseOnce  sync.Once
}

func newHranaTerminalFixture(t *testing.T, target string, lostReply bool) (*sql.DB, *hranaTerminalFixture) {
	t.Helper()
	f := &hranaTerminalFixture{target: target, lostReply: lostReply, entered: make(chan struct{}), finished: make(chan struct{}), release: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var request struct {
			Baton    string `json:"baton"`
			Requests []struct {
				Type string `json:"type"`
				Stmt struct {
					SQL string `json:"sql"`
				} `json:"stmt"`
			} `json:"requests"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			http.Error(w, "bad request", 400)
			return
		}
		if len(request.Requests) != 1 {
			t.Errorf("request item count=%d", len(request.Requests))
			http.Error(w, "bad request", 400)
			return
		}
		item := request.Requests[0]
		query := strings.ToUpper(strings.TrimSpace(item.Stmt.SQL))
		if item.Type == "close" {
			query = "CLOSE_STREAM"
		}
		f.mu.Lock()
		f.requests = append(f.requests, query)
		f.batons = append(f.batons, request.Baton)
		f.mu.Unlock()
		if query == target {
			f.enteredOnce.Do(func() { close(f.entered) })
			defer f.finishedOnce.Do(func() { close(f.finished) })
			if f.lostReply {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
				return
			}
			select {
			case <-r.Context().Done():
				return
			case <-f.release:
			}
		}
		response := closedStreamHranaResponse
		if query == "BEGIN" || query == "UPDATE MESSAGES SET STATE='ACTIVE'" {
			response = strings.Replace(response, `"baton": null`, `"baton": "bounded-transaction"`, 1)
		}
		if query == "CLOSE_STREAM" {
			response = `{"baton":null,"results":[{"type":"ok","response":{"type":"close"}}]}`
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(func() { f.releaseOnce.Do(func() { close(f.release) }); server.Close() })
	pool, err := openHTTPHranaDB("libsql://" + strings.TrimPrefix(server.URL, "http://") + "?tls=0")
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = pool.Close() })
	return pool, f
}

func (f *hranaTerminalFixture) count(query string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, got := range f.requests {
		if got == query {
			count++
		}
	}
	return count
}

func TestHranaCommitHonorsTransactionContext(t *testing.T) {
	for _, deadline := range []bool{true, false} {
		t.Run(fmt.Sprintf("deadline=%v", deadline), func(t *testing.T) {
			pool, f := newHranaTerminalFixture(t, "COMMIT", false)
			e := &Engine{db: &db{sql: pool, remote: true}, now: func() int64 { return 1_700_000_000_000 }, observation: observations{background: true}}
			var ctx context.Context
			var cancel context.CancelFunc
			if deadline {
				ctx, cancel = context.WithTimeout(context.Background(), time.Second)
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			var callbacks atomic.Int64
			done := make(chan error, 1)
			go func() {
				done <- e.inTx(ctx, func(ctx context.Context, tx *txn) error {
					callbacks.Add(1)
					_, err := tx.ExecContext(ctx, "UPDATE messages SET state='active'")
					return err
				})
			}()
			select {
			case <-f.entered:
			case err := <-done:
				t.Fatalf("returned before COMMIT: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("COMMIT did not start")
			}
			if !deadline {
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, driver.ErrBadConn) {
					t.Fatalf("interrupted commit=%v, want only ErrOutcomeUnknown", err)
				}
			case <-time.After(2 * time.Second):
				f.releaseOnce.Do(func() { close(f.release) })
				t.Fatal("COMMIT ignored transaction cancellation")
			}
			select {
			case <-f.finished:
			case <-time.After(time.Second):
				t.Fatal("canceled COMMIT HTTP request is still running")
			}
			if got := callbacks.Load(); got != 1 {
				t.Errorf("callback calls=%d, want one", got)
			}
			if got := f.count("COMMIT"); got != 1 {
				t.Errorf("COMMIT calls=%d, want one", got)
			}
			if _, err := pool.ExecContext(context.Background(), "DELETE FROM messages WHERE 0"); err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			for i, query := range f.requests {
				if query == "DELETE FROM MESSAGES WHERE 0" && f.batons[i] != "" {
					t.Error("failed transaction connection was reused")
				}
			}
		})
	}
}

func TestHranaRollbackHasIndependentCleanupDeadline(t *testing.T) {
	pool, f := newHranaTerminalFixture(t, "ROLLBACK", false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	started := time.Now()
	go func() { done <- tx.Rollback() }()
	select {
	case <-f.entered:
	case <-time.After(time.Second):
		t.Fatal("ROLLBACK did not start")
	}
	cancel()
	select {
	case err := <-done:
		t.Fatalf("caller cancellation stopped independent cleanup early: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("rollback=%v, want cleanup deadline", err)
		}
		elapsed := time.Since(started)
		if elapsed < remoteTransactionCleanupTimeout || elapsed > remoteTransactionCleanupTimeout+2*time.Second {
			t.Errorf("cleanup elapsed=%s, want bounded %s", elapsed, remoteTransactionCleanupTimeout)
		}
	case <-time.After(remoteTransactionCleanupTimeout + 2*time.Second):
		f.releaseOnce.Do(func() { close(f.release) })
		t.Fatal("ROLLBACK ignored cleanup deadline")
	}
	select {
	case <-f.finished:
	case <-time.After(time.Second):
		t.Fatal("cleanup HTTP request is still running")
	}
	if got := f.count("ROLLBACK"); got != 1 {
		t.Errorf("rollback calls=%d, want one", got)
	}
	if _, err = pool.ExecContext(context.Background(), "DELETE FROM messages WHERE 0"); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, query := range f.requests {
		if query == "DELETE FROM MESSAGES WHERE 0" && f.batons[i] != "" {
			t.Error("rollback connection was reused")
		}
	}
}

type hranaCommitCountingConn struct {
	httpHranaConn
	commits         int
	rollbacks       int
	cleanupDeadline bool
	cleanupCanceled bool
	rollbackErr     error
}

func (c *hranaCommitCountingConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	switch query {
	case "COMMIT":
		c.commits++
	case "ROLLBACK":
		c.rollbacks++
		_, c.cleanupDeadline = ctx.Deadline()
		c.cleanupCanceled = ctx.Err() != nil
		return driver.RowsAffected(0), c.rollbackErr
	}
	return driver.RowsAffected(0), nil
}

func TestHranaCommitAlreadyCanceledDoesNotSubmit(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		for _, rollbackFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("deadline=%v/rollback-fails=%v", deadline, rollbackFails), func(t *testing.T) {
				var ctx context.Context
				var cancel context.CancelFunc
				if deadline {
					ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				} else {
					ctx, cancel = context.WithCancel(context.Background())
					cancel()
				}
				defer cancel()
				conn := &hranaCommitCountingConn{}
				if rollbackFails {
					conn.rollbackErr = errors.New("controlled rollback failure")
				}
				err := (&singleLeaseTx{conn: conn, ctx: ctx}).Commit()
				if !errors.Is(err, ctx.Err()) || errors.Is(err, ErrOutcomeUnknown) || conn.commits != 0 || conn.rollbacks != 1 || !conn.cleanupDeadline || conn.cleanupCanceled {
					t.Fatalf("already-canceled COMMIT err=%v commits=%d rollbacks=%d cleanup-deadline=%t cleanup-canceled=%t", err, conn.commits, conn.rollbacks, conn.cleanupDeadline, conn.cleanupCanceled)
				}
			})
		}
	}
}

type hranaCancelBeforeCommitConnector struct {
	conn *hranaCommitCountingConn
	stop func()
}

func (c hranaCancelBeforeCommitConnector) Driver() driver.Driver { return nil }
func (c hranaCancelBeforeCommitConnector) Connect(context.Context) (driver.Conn, error) {
	return &hranaCancelBeforeCommitConn{hranaCommitCountingConn: c.conn, stop: c.stop}, nil
}

type hranaCancelBeforeCommitConn struct {
	*hranaCommitCountingConn
	stop func()
}

func (*hranaCancelBeforeCommitConn) Close() error { return nil }
func (c *hranaCancelBeforeCommitConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	return hranaCancelBeforeCommitTx{singleLeaseTx: &singleLeaseTx{conn: c.hranaCommitCountingConn, ctx: ctx}, stop: c.stop}, nil
}

type hranaCancelBeforeCommitTx struct {
	*singleLeaseTx
	stop func()
}

func (t hranaCancelBeforeCommitTx) Commit() error {
	// database/sql has already marked this transaction done. Exercise the
	// cancellation window after its own check but before the adapter dispatches.
	t.stop()
	return t.singleLeaseTx.Commit()
}

func TestHranaCancellationBeforeDriverCommitRemainsNotStarted(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadline=%v", deadline), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			stop := cancel
			if deadline {
				stop = func() { <-ctx.Done() }
			}
			conn := &hranaCommitCountingConn{}
			pool := sql.OpenDB(hranaCancelBeforeCommitConnector{conn: conn, stop: stop})
			defer pool.Close()
			tx, err := pool.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			e := &Engine{}
			err, notStarted := e.commitAttempt(&txn{tx: tx, caller: ctx})
			if !notStarted || !errors.Is(err, ctx.Err()) || errors.Is(err, ErrOutcomeUnknown) || conn.commits != 0 || conn.rollbacks != 1 {
				t.Fatalf("pre-dispatch cancellation err=%v not-started=%t commits=%d rollbacks=%d", err, notStarted, conn.commits, conn.rollbacks)
			}
			if err := tx.Rollback(); !errors.Is(err, sql.ErrTxDone) || conn.rollbacks != 1 {
				t.Fatalf("database/sql completed state err=%v rollback count=%d", err, conn.rollbacks)
			}
		})
	}
}

type hranaConfirmAndCancelConn struct {
	httpHranaConn
	cancel context.CancelFunc
}

func (c hranaConfirmAndCancelConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	c.cancel()
	return driver.RowsAffected(0), nil
}

func TestHranaConfirmedCommitStaysSuccessfulAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := hranaConfirmAndCancelConn{cancel: cancel}
	if err := (&singleLeaseTx{conn: conn, ctx: ctx}).Commit(); err != nil {
		t.Fatalf("acknowledged commit changed to failure: %v", err)
	}
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("control did not cancel the caller")
	}
}

func TestHranaRollbackCompletesAfterCallerCancellation(t *testing.T) {
	pool, f := newHranaTerminalFixture(t, "ROLLBACK", false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, "UPDATE messages SET state='active'"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- tx.Rollback() }()
	select {
	case <-f.entered:
	case <-time.After(time.Second):
		t.Fatal("ROLLBACK did not start")
	}
	cancel()
	f.releaseOnce.Do(func() { close(f.release) })
	select {
	case err = <-done:
		if err != nil {
			t.Fatalf("caller cancellation stopped cleanup: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("released ROLLBACK did not finish")
	}
	if f.count("ROLLBACK") != 1 {
		t.Fatalf("rollback calls=%d", f.count("ROLLBACK"))
	}
	if _, err = pool.ExecContext(context.Background(), "DELETE FROM messages WHERE 0"); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, query := range f.requests {
		if query == "ROLLBACK" && f.batons[i] != "bounded-transaction" {
			t.Error("cleanup lost its original transaction baton")
		}
		if query == "DELETE FROM MESSAGES WHERE 0" && f.batons[i] != "" {
			t.Error("settled transaction connection was reused")
		}
	}
}

func TestHranaLostCommitReplyRemainsOutcomeUnknown(t *testing.T) {
	pool, f := newHranaTerminalFixture(t, "COMMIT", true)
	e := &Engine{db: &db{sql: pool, remote: true}, now: func() int64 { return 1_700_000_000_000 }, observation: observations{background: true}}
	var calls int
	err := e.inTx(context.Background(), func(ctx context.Context, tx *txn) error {
		calls++
		_, err := tx.ExecContext(ctx, "UPDATE messages SET state='active'")
		return err
	})
	if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, io.EOF) || errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("lost commit reply=%v, want ErrOutcomeUnknown without a replayable cause", err)
	}
	if calls != 1 || f.count("BEGIN") != 1 || f.count("COMMIT") != 1 {
		t.Fatalf("ambiguous closure replayed: callbacks=%d BEGIN=%d COMMIT=%d", calls, f.count("BEGIN"), f.count("COMMIT"))
	}
}

// The remote (Turso/libSQL) retry path turns on exactly when isConnErr says an
// error is a dropped Hrana stream — never on a logical error, where a blind retry
// could double-execute. This hermetic test pins that classification contract so a
// later refactor can't silently widen or narrow it (MQLITE-4); the live round-trip
// lives in the creds-gated TestTursoIntegration / TestTursoExtended.
func TestIsConnErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"wrapped ErrBadConn", fmt.Errorf("exec: %w", driver.ErrBadConn), true},
		{"stream is closed", errors.New("driver: bad connection: stream is closed"), true},
		{"stream closed", errors.New("Hrana: stream closed"), true},
		{"connection reset", errors.New("read tcp: connection reset by peer"), true},
		{"plain bad connection", errors.New("write: bad connection"), true},
		// Transport siblings of "connection reset": how a lost commit ack actually
		// surfaces from the libSQL POST behind a proxy (Fly upstream drop → EOF, not
		// RST). These MUST classify as conn errors so a write wraps ErrOutcomeUnknown
		// instead of leaking a raw "EOF" that reads as safe-to-retry (MQLITE-59).
		{"wrapped io.EOF", fmt.Errorf("read response: %w", io.EOF), true},
		{"bare EOF string", errors.New("EOF"), true},
		{"unexpected EOF", errors.New("unexpected EOF"), true},
		{"wrapped ErrUnexpectedEOF", fmt.Errorf("body: %w", io.ErrUnexpectedEOF), true},
		{"broken pipe", errors.New("write tcp 10.0.0.1->10.0.0.2: broken pipe"), true},
		{"i/o timeout string", errors.New("read tcp: i/o timeout"), true},
		{"net.Error timeout (no substring)", netTimeout{}, true},
		// A transient HTTP reply can follow a committed write; a permanent
		// rejection must still win over misleading body text.
		{"server 500 response", errors.New("error code 500: SQLITE_ERROR"), true},
		{"server 400 rejection", errors.New("error code 400: SQLITE_BUSY EOF"), false},
		{"no such table", errors.New("no such table: messages"), false},
		{"unique constraint", errors.New("UNIQUE constraint failed: dedup.message_id"), false},
		{"context canceled", errors.New("context canceled"), false},
	}
	for _, c := range cases {
		if got := isConnErr(c.err); got != c.want {
			t.Errorf("isConnErr(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// retryable gates retries on remote-ness AND a connection error; attempts() caps
// the loop. Local stores must never retry (a single conn IS the single writer, and
// a logical failure there is final).
func TestRetryableAndAttempts(t *testing.T) {
	remote := &db{remote: true}
	local := &db{remote: false}

	connErr := errors.New("stream is closed")
	busyErr := errors.New("SQLite error: database is locked")
	logicalErr := errors.New("UNIQUE constraint failed")

	if !remote.retryable(connErr) {
		t.Error("remote must retry a dropped-stream connection error")
	}
	if !remote.retryable(busyErr) {
		t.Error("remote must retry a contended write (database is locked) — MQLITE-4")
	}
	if remote.retryable(logicalErr) {
		t.Error("remote must NOT retry a logical error (double-execution risk)")
	}
	if local.retryable(connErr) || local.retryable(busyErr) {
		t.Error("local must never retry, even on a connection or busy error")
	}

	if got := remote.attempts(); got != maxConnAttempts {
		t.Errorf("remote attempts = %d, want %d", got, maxConnAttempts)
	}
	if got := local.attempts(); got != 1 {
		t.Errorf("local attempts = %d, want 1", got)
	}
}

// A WRITE/COMMIT may only be replayed when the error guarantees it never applied
// (driver.ErrBadConn or busy). A broad transport error like "connection reset" is
// outcome-unknown — replaying it could double-apply, so it is NOT retryable for a write
// (the caller gets ErrOutcomeUnknown). MQLITE-59.
func TestRetryableWrite(t *testing.T) {
	remote := &db{remote: true}
	if !remote.retryableWrite(fmt.Errorf("exec: %w", driver.ErrBadConn)) {
		t.Error("write on ErrBadConn must be retryable (the statement never ran)")
	}
	if !remote.retryableWrite(sqliteBusyEvidence{}) {
		t.Error("write on typed SQLITE_BUSY must be retryable")
	}
	if remote.retryableWrite(errors.New("database is locked")) {
		t.Error("untyped busy text cannot prove an issued write did not commit")
	}
	// Every broad transport error — including the EOF/timeout/broken-pipe siblings
	// isConnErr now spans — is outcome-unknown for a write: it may have applied before
	// the ack was lost, so it must NOT be replayed (MQLITE-59). retryableWrite stays
	// narrow (ErrBadConn/busy only) even though isConnErr(these) is true.
	for _, broad := range []string{
		"stream is closed", "read tcp: connection reset by peer", "bad connection",
		"EOF", "unexpected EOF", "write tcp: broken pipe", "read tcp: i/o timeout",
	} {
		e := errors.New(broad)
		if remote.retryableWrite(e) {
			t.Errorf("write on %q must NOT be retryable — outcome unknown, don't double-apply", broad)
		}
		if !isConnErr(e) {
			t.Errorf("isConnErr(%q) = false; a write on it must still wrap ErrOutcomeUnknown", broad)
		}
	}
	if (&db{}).retryableWrite(fmt.Errorf("x: %w", driver.ErrBadConn)) {
		t.Error("local writes must never retry")
	}
}

// An unrecognized MQLITE_SYNC / Options.Synchronous must fail Open loudly, not silently
// downgrade to NORMAL — a durability typo can't quietly weaken the guarantee (MQLITE-88).
func TestValidateSync(t *testing.T) {
	for _, ok := range []string{"", "NORMAL", "normal", " full ", "OFF", "EXTRA"} {
		if err := validateSync(ok); err != nil {
			t.Errorf("validateSync(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"FULLL", "fastest", "1", "yes"} {
		if err := validateSync(bad); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("validateSync(%q) = %v, want ErrInvalidArgument", bad, err)
		}
	}
	// End to end: a bad value fails Open rather than opening on the NORMAL default.
	if _, err := Open(context.Background(), Options{DB: ":memory:", Synchronous: "FULLL", DisableBackground: true}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Open with bad Synchronous = %v, want ErrInvalidArgument", err)
	}
}

// isBusyErr classifies a contended-write failure from the remote primary, which —
// unlike a logical error — is safe to retry because the lock was never acquired
// (MQLITE-4 concurrency hardening).
func TestIsBusyErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"database is locked", errors.New("SQLite error: database is locked"), true},
		{"database table is locked", errors.New("database table is locked"), true},
		{"SQLITE_BUSY", errors.New("SQLITE_BUSY: ..."), true},
		{"unique constraint", errors.New("UNIQUE constraint failed: dedup.message_id"), false},
		{"no such table", errors.New("no such table: messages"), false},
	}
	for _, c := range cases {
		if got := isBusyErr(c.err); got != c.want {
			t.Errorf("isBusyErr(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// ─── Compaction ─────────────────────────────────────────────────────────────

// New local DBs are created with auto_vacuum=INCREMENTAL, and Compact reclaims free
// pages with either incremental_vacuum (default) or a full VACUUM — neither errors.
func TestCompact(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t) // local file DB

	var av int64
	if err := e.db.queryRowScan(ctx, []any{&av}, "PRAGMA auto_vacuum"); err != nil {
		t.Fatalf("read auto_vacuum: %v", err)
	}
	if av != 2 { // 0=NONE, 1=FULL, 2=INCREMENTAL
		t.Fatalf("fresh local DB auto_vacuum=%d, want 2 (INCREMENTAL)", av)
	}

	// Churn so there are free pages to reclaim, then compact both ways.
	mustQueue(t, e, "q", QueueConfig{})
	for i := 0; i < 300; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: make([]byte, 256)}); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	for {
		ms, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 64})
		if err != nil {
			t.Fatalf("receive: %v", err)
		}
		if len(ms) == 0 {
			break
		}
		for _, m := range ms {
			if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
				t.Fatalf("complete: %v", err)
			}
		}
	}
	if err := e.Compact(ctx, false); err != nil {
		t.Fatalf("incremental compact: %v", err)
	}
	if err := e.Compact(ctx, true); err != nil {
		t.Fatalf("full compact: %v", err)
	}
}

// reclaimFreePages (the background MQLITE-53 pass) returns freed pages to the OS on a
// local file DB once the freelist has grown past freePageReclaimMin, and is a safe no-op
// for :memory: (no OS pages to return).
func TestBackgroundReclaimFreePages(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t) // local file DB, auto_vacuum=INCREMENTAL
	mustQueue(t, e, "q", QueueConfig{})

	// Churn enough rows to free well over freePageReclaimMin pages.
	body := make([]byte, 1024)
	for i := 0; i < 2000; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: body}); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	for {
		ms, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 200})
		if err != nil {
			t.Fatalf("receive: %v", err)
		}
		if len(ms) == 0 {
			break
		}
		items := make([]SettleItem, len(ms))
		for i, m := range ms {
			items[i] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
		}
		if _, err := e.CompleteBatch(ctx, "q", items); err != nil {
			t.Fatalf("complete batch: %v", err)
		}
	}
	// Flush the WAL so the freed pages land on the main-DB freelist.
	if rows, err := e.db.query(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err == nil {
		rows.Close()
	}

	freelist := func() int {
		var n int
		if err := e.db.queryRowScan(ctx, []any{&n}, "PRAGMA freelist_count"); err != nil {
			t.Fatalf("freelist_count: %v", err)
		}
		return n
	}
	before := freelist()
	if before < freePageReclaimMin {
		t.Fatalf("churn freed only %d pages, need >= %d to exercise reclaim", before, freePageReclaimMin)
	}
	path, _ := localFilePath(e.db.dsn)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	sizeBefore := fi.Size()

	e.reclaimFreePages(ctx) // checkpoint + incremental_vacuum + checkpoint → file shrinks

	afterFree := freelist()
	fi2, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat db after: %v", err)
	}
	t.Logf("reclaim: freelist %d -> %d pages, file %d -> %d bytes (%.0f%% returned to OS)",
		before, afterFree, sizeBefore, fi2.Size(), 100*float64(sizeBefore-fi2.Size())/float64(sizeBefore))
	// The unattended janitor is deliberately bounded: one pass returns at most
	// 256 pages so high churn cannot monopolize the only writer.
	reclaimed := before - afterFree
	if reclaimed <= 0 || reclaimed > 256 {
		t.Fatalf("background reclaim moved %d pages (before=%d after=%d), want 1..256", reclaimed, before, afterFree)
	}
	if fi2.Size() >= sizeBefore {
		t.Fatalf("bounded reclaim did not shrink the database: %d -> %d", sizeBefore, fi2.Size())
	}

	// :memory: has no OS pages to return — reclaim must be a harmless no-op.
	mem, err := Open(ctx, Options{DB: ":memory:", DisableBackground: true})
	if err != nil {
		t.Fatalf("open memory: %v", err)
	}
	defer mem.Close()
	mem.reclaimFreePages(ctx)
}

// ─── remote retry: time-sensitive statement arguments (MQLITE-97) ──────────────
//
// execFresh/queryFresh exist because a remote retry BACKS OFF: arguments computed once, before
// the loop, are stale by the time a later attempt lands. For a lock deadline that is not
// cosmetic — the write can commit a lease that has ALREADY EXPIRED, while still reporting
// success, and the reaper reclaims the message immediately.
//
// A fake driver is the only way to see this: retries fire only on a remote store, and a real
// Turso round trip cannot be made to fail on demand. It returns a busy error for the first N
// calls — database/sql passes that straight through (unlike driver.ErrBadConn, which it retries
// on its own), so OUR loop is the one doing the retrying.

// ─── a driver that is busy for the first n calls ───────────────────────────────

type busyConn struct{ st *busyState }

type busyState struct {
	failsLeft       int
	onFailure       func()
	connectErr      error
	connects        atomic.Int64
	args            [][]driver.NamedValue // the args of every attempt, in order
	queries         []string
	statements      []string // every query/exec, including lifecycle reads excluded from queries
	noEffect        bool     // a fenced write matched no message; exercise receipt lookup instead
	commitErr       error
	execErr         error
	queryResultRows driver.Rows
	onCommit        func()
	queueReads      int
	queueExpiresAt  int64
	queueMissing    bool
	rosterRows      int
	rosterRead      int
	lifecycleLimits []int64
	insertIDs       bool
	inserted        int64
	insertQueues    []string
	attemptResponse string
	attemptLeases   [][]driver.Value
	replacementRow  []driver.Value
	attemptChecks   int
	attemptDeletes  int
	attemptStores   int
	replacementRuns int
}

func (c *busyConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("prepare unused") }
func (c *busyConn) Close() error                        { return nil }

// Begin always succeeds; the COMMIT is what fails while failsLeft > 0. That is the interesting
// fault: it lands AFTER the closure has run, so replaying the transaction replays the closure —
// which is the whole contract being pinned. A failure at Begin would prove nothing.
func (c *busyConn) Begin() (driver.Tx, error) { return &busyTx{st: c.st}, nil }

type busyTx struct{ st *busyState }

func (t *busyTx) Commit() error {
	if t.st.onCommit != nil {
		t.st.onCommit()
	}
	if t.st.failsLeft > 0 {
		t.st.failsLeft--
		return sqliteBusyEvidence{} // This fixture explicitly rejects before commit.
	}
	return t.st.commitErr
}
func (t *busyTx) Rollback() error { return nil }

func (c *busyConn) record(query string, args []driver.NamedValue) bool {
	c.st.args = append(c.st.args, args)
	c.st.queries = append(c.st.queries, query)
	if c.st.failsLeft > 0 {
		c.st.failsLeft--
		if c.st.onFailure != nil {
			c.st.onFailure()
		}
		return false
	}
	return true
}

func (c *busyConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.st.statements = append(c.st.statements, query)
	// Lifecycle guards read the current queue inside the mutation transaction.
	// Keep that metadata probe outside the injected mutation failures so these
	// tests still count retries of the time-sensitive statement itself.
	normalized := strings.Join(strings.Fields(query), " ")
	if strings.Contains(normalized, "lifecycle_state") && strings.Contains(normalized, "FROM queues WHERE name=?") {
		c.st.queueReads++
		if c.st.queueMissing && strings.HasPrefix(normalized, "SELECT kind,lifecycle_state,expires_at") {
			return emptyRows{}, nil
		}
		name := "q"
		if len(args) > 0 {
			name, _ = args[0].Value.(string)
		}
		if name == "topic" {
			return emptyRows{}, nil
		}
		if strings.Contains(normalized, "name,default_ttl_ms,dedup_window_ms,ordering_mode,expires_at") {
			return &oneQueueRow{values: []driver.Value{name, int64(0), int64(0), "standard", c.st.queueExpiresAt}}, nil
		}
		return &oneQueueRow{values: []driver.Value{name, "queue", int64(1000), int64(10), int64(0), int64(1), int64(0), "standard", int64(0), int64(0), int64(0), "active", c.st.queueExpiresAt}}, nil
	}
	if !c.record(query, args) {
		return nil, sqliteBusyEvidence{} // Explicitly rejected before execution.
	}
	if rows := c.st.queryResultRows; rows != nil {
		return rows, nil
	}

	if strings.Contains(normalized, "SELECT response FROM receive_attempts") {
		if c.st.attemptResponse == "" {
			return emptyRows{}, nil
		}
		return &oneQueueRow{values: []driver.Value{c.st.attemptResponse}}, nil
	}
	if strings.Contains(normalized, "SELECT id, body, delivery_count,") &&
		strings.Contains(normalized, "FROM messages") &&
		strings.Contains(normalized, "AND id IN (") {
		c.st.attemptChecks++
		return &valueRows{values: c.st.attemptLeases}, nil
	}
	if c.st.replacementRow != nil && strings.HasPrefix(normalized, "UPDATE messages SET") &&
		!strings.Contains(normalized, "receive_attempts") {
		c.st.replacementRuns++
		return &oneQueueRow{values: c.st.replacementRow}, nil
	}
	if c.st.rosterRows > 0 && strings.Contains(query, "FROM subscriptions s JOIN queues q") {
		c.st.rosterRead++
		values := make([][]driver.Value, c.st.rosterRows)
		for i := range values {
			name := fmt.Sprintf("sub-%04d", i)
			values[i] = []driver.Value{name, int64(0), int64(0), "standard", nil, int64(0)}
		}
		return &valueRows{values: values}, nil
	}
	if strings.Contains(query, "ORDER BY delete_started_at,name LIMIT ?") {
		if len(args) > 0 {
			if limit, ok := args[len(args)-1].Value.(int64); ok {
				c.st.lifecycleLimits = append(c.st.lifecycleLimits, limit)
			}
		}
		return emptyRows{}, nil
	}
	if c.st.insertIDs && strings.Contains(query, "INSERT INTO messages") {
		c.st.inserted++
		if len(args) > 0 {
			queue, _ := args[0].Value.(string)
			c.st.insertQueues = append(c.st.insertQueues, queue)
		}
		return &oneQueueRow{values: []driver.Value{c.st.inserted}}, nil
	}
	return emptyRows{}, nil
}

func (c *busyConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.st.statements = append(c.st.statements, query)
	if !c.record(query, args) {
		return nil, sqliteBusyEvidence{}
	}
	if c.st.execErr != nil {
		return nil, c.st.execErr
	}
	normalized := strings.Join(strings.Fields(query), " ")
	if strings.HasPrefix(normalized, "DELETE FROM receive_attempts WHERE queue=? AND attempt_id=?") {
		c.st.attemptDeletes++
	}
	if strings.HasPrefix(normalized, "INSERT OR REPLACE INTO receive_attempts") {
		c.st.attemptStores++
	}
	if c.st.noEffect {
		return driver.RowsAffected(0), nil
	}
	return driver.RowsAffected(1), nil
}

type emptyRows struct{}

func (emptyRows) Columns() []string         { return []string{"id"} }
func (emptyRows) Close() error              { return nil }
func (emptyRows) Next([]driver.Value) error { return io.EOF }

type oneQueueRow struct {
	values []driver.Value
	done   bool
}

func (r *oneQueueRow) Columns() []string {
	columns := make([]string, len(r.values))
	for i := range columns {
		columns[i] = fmt.Sprint(i)
	}
	return columns
}
func (*oneQueueRow) Close() error { return nil }
func (r *oneQueueRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.values)
	return nil
}

type valueRows struct {
	values [][]driver.Value
	next   int
}

func (r *valueRows) Columns() []string {
	if len(r.values) == 0 {
		return nil
	}
	columns := make([]string, len(r.values[0]))
	for i := range columns {
		columns[i] = fmt.Sprint(i)
	}
	return columns
}
func (*valueRows) Close() error { return nil }
func (r *valueRows) Next(dest []driver.Value) error {
	if r.next >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.next])
	r.next++
	return nil
}

type busyConnector struct{ st *busyState }

func (c busyConnector) Connect(context.Context) (driver.Conn, error) {
	c.st.connects.Add(1)
	if c.st.connectErr != nil {
		return nil, c.st.connectErr
	}
	return &busyConn{st: c.st}, nil
}
func (c busyConnector) Driver() driver.Driver { return nil }

// remoteDBFailingFirst builds a *db that looks remote (so the retry loop is armed) and whose
// first n statements come back busy.
func remoteDBFailingFirst(t *testing.T, n int) (*db, *busyState) {
	t.Helper()
	st := &busyState{failsLeft: n}
	sdb := sql.OpenDB(busyConnector{st: st})
	t.Cleanup(func() { _ = sdb.Close() })
	return &db{sql: sdb, remote: true}, st
}

func fakeRemoteEngine(d *db) *Engine {
	return &Engine{
		db:          d,
		note:        newNotifier(),
		now:         func() int64 { return 1000 },
		maxMsgBytes: DefaultMaxMessageBytes,
		qcache:      map[string]queueRow{},
		filterCache: map[string]*filterEntry{},
	}
}

func TestSendLoadsPlainQueueMetadataOncePerTransactionAttempt(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry=%t", retry), func(t *testing.T) {
			d, state := remoteDBFailingFirst(t, 0)
			state.insertIDs = true
			commits := 0
			state.onCommit = func() {
				commits++
				if retry && commits == 1 {
					state.failsLeft = 1
				}
			}
			e := fakeRemoteEngine(d)
			const batchSize = 64
			seqs, err := e.Send(context.Background(), "q", make([]OutMessage, batchSize)...)
			if err != nil || len(seqs) != batchSize {
				t.Fatalf("batch=%v, %v", seqs, err)
			}
			wantAttempts := 1
			if retry {
				wantAttempts = 2
			}
			if state.queueReads != wantAttempts || commits != wantAttempts || state.inserted != int64(batchSize*wantAttempts) {
				t.Fatalf("metadata reads=%d commits=%d inserts=%d; want one metadata statement for each of %d attempts",
					state.queueReads, commits, state.inserted, wantAttempts)
			}
		})
	}
}

func TestSendRejectsSubscriptionExpiryOnRemoteRetry(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	state.insertIDs = true
	state.queueExpiresAt = 2_000
	var clock int64 = 1_000
	commits := 0
	state.onCommit = func() {
		commits++
		if commits == 1 {
			atomic.StoreInt64(&clock, state.queueExpiresAt)
			state.failsLeft = 1
		}
	}
	e := fakeRemoteEngine(d)
	e.now = func() int64 { return atomic.LoadInt64(&clock) }

	if _, err := e.SendOne(context.Background(), "q", OutMessage{Body: []byte("payload")}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("send retry at subscription expiry=%v, want ErrQueueNotFound", err)
	}
	if state.queueReads != 2 || state.inserted != 1 || commits != 1 {
		t.Fatalf("metadata reads=%d inserts=%d commits=%d, want 2/1/1", state.queueReads, state.inserted, commits)
	}
}

func TestTopicFanoutCarriesMetadataWithoutPerSubscriptionReads(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	state.rosterRows = 256
	state.insertIDs = true
	e := fakeRemoteEngine(d)
	seq, err := e.SendOne(context.Background(), "topic", OutMessage{Body: []byte("fanout")})
	if err != nil || seq == 0 {
		t.Fatalf("fanout seq=%d, %v", seq, err)
	}
	if state.queueReads != 1 || state.rosterRead != 1 || state.inserted != int64(state.rosterRows) {
		t.Fatalf("direct metadata reads=%d roster reads=%d inserts=%d, want 1/1/%d",
			state.queueReads, state.rosterRead, state.inserted, state.rosterRows)
	}
	if len(state.insertQueues) != state.rosterRows {
		t.Fatalf("fanout insert count=%d, want %d", len(state.insertQueues), state.rosterRows)
	}
	if state.insertQueues[0] != "sub-0000" || state.insertQueues[len(state.insertQueues)-1] != "sub-0255" {
		t.Fatalf("fanout order changed: first/last=%q/%q count=%d",
			state.insertQueues[0], state.insertQueues[len(state.insertQueues)-1], len(state.insertQueues))
	}
}

func TestResolveTargetsUsesOnlyIndexedSeeks(t *testing.T) {
	e, _ := testEngine(t)
	directPlan := explainPlan(t, e, resolveDirectTargetSQL, "q", e.now())
	if strings.Contains(directPlan, "SCAN ") || strings.Contains(directPlan, "USE TEMP B-TREE") || !strings.Contains(directPlan, "SEARCH queues USING") {
		t.Fatalf("direct routing query must use a queue-key seek:\n%s", directPlan)
	}
	topicPlan := explainPlan(t, e, resolveTopicTargetsSQL, "topic", e.now())
	if strings.Contains(topicPlan, "SCAN ") || strings.Contains(topicPlan, "USE TEMP B-TREE") {
		t.Fatalf("topic routing query must not scan or sort in SQLite:\n%s", topicPlan)
	}
	if !strings.Contains(topicPlan, "SEARCH s USING") || !strings.Contains(topicPlan, "SEARCH q USING") {
		t.Fatalf("topic routing query lost an indexed subscription or queue seek:\n%s", topicPlan)
	}
	remotePlan := explainPlan(t, e, resolveTargetsRemoteSQL, "q", e.now(), "topic", e.now())
	if strings.Contains(remotePlan, "SCAN ") || strings.Contains(remotePlan, "USE TEMP B-TREE") {
		t.Fatalf("remote combined routing query must not scan or sort in SQLite:\n%s", remotePlan)
	}
	if !strings.Contains(remotePlan, "SEARCH queues USING") || !strings.Contains(remotePlan, "SEARCH s USING") || !strings.Contains(remotePlan, "SEARCH q USING") {
		t.Fatalf("remote combined routing query lost an indexed seek:\n%s", remotePlan)
	}
}

func TestSubscriptionInventoryUsesKeysetIndexes(t *testing.T) {
	e, _ := testEngine(t)
	topicPage := explainPlan(t, e, `
		SELECT s.topic,s.subscription,s.filter_json,q.lifecycle_state
		FROM subscriptions s JOIN queues q ON q.name=s.subscription
		WHERE s.topic=? AND q.lifecycle_state='active' AND s.subscription>?
		ORDER BY s.topic,s.subscription LIMIT ?`, "topic", "after", 101)
	if strings.Contains(topicPage, "SCAN s") || strings.Contains(topicPage, "USE TEMP B-TREE") {
		t.Fatalf("topic subscription page lost its keyset seek:\n%s", topicPage)
	}
	if !strings.Contains(topicPage, "SEARCH s USING") || !strings.Contains(topicPage, "SEARCH q USING") {
		t.Fatalf("topic subscription page must seek both mapping and queue metadata:\n%s", topicPage)
	}

	globalPage := explainPlan(t, e, `
		SELECT s.topic,s.subscription,s.filter_json,q.lifecycle_state
		FROM subscriptions s JOIN queues q ON q.name=s.subscription
		WHERE q.lifecycle_state='active' AND (s.topic,s.subscription)>(?,?)
		ORDER BY s.topic,s.subscription LIMIT ?`, "topic", "after", 101)
	if strings.Contains(globalPage, "USE TEMP B-TREE") || !strings.Contains(globalPage, "sqlite_autoindex_subscriptions_1") || !strings.Contains(globalPage, "SEARCH q USING") {
		t.Fatalf("global subscription page must walk the ordered primary key and seek queue metadata:\n%s", globalPage)
	}

	topicCount := explainPlan(t, e, `
		SELECT COUNT(*) FROM subscriptions s JOIN queues q ON q.name=s.subscription
		WHERE s.topic=? AND q.lifecycle_state='active'`, "topic")
	if strings.Contains(topicCount, "SCAN s") || !strings.Contains(topicCount, "SEARCH s USING") || !strings.Contains(topicCount, "SEARCH q USING") {
		t.Fatalf("topic subscription count lost indexed joins:\n%s", topicCount)
	}
}

func TestResolveTargetsKeepsStableTopicOrder(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	for _, name := range []string{"sub-z", "sub-a", "sub-m"} {
		if err := e.Subscribe(ctx, "topic", name, nil); err != nil {
			t.Fatal(err)
		}
	}
	var targets []target
	if err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
		var err error
		targets, err = e.resolveTargetsTx(ctx, tx, "topic", e.now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	got := make([]string, len(targets))
	for i := range targets {
		got[i] = targets[i].name
	}
	want := []string{"sub-a", "sub-m", "sub-z"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("targets=%v, want %v", got, want)
	}
}

func TestAttemptReceiveReadsLifecycleMetadataOnce(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	e := fakeRemoteEngine(d)
	q := queueRow{name: "q", lifecycleState: "active", lockDurationMs: 1000, maxDeliveryCount: 10, ordering: OrderStandard}
	msgs, err := e.claimRound(context.Background(), q, 1, PeekLock, "attempt")
	if err != nil || len(msgs) != 0 {
		t.Fatalf("claim=%v, %v", msgs, err)
	}
	if state.queueReads != 1 {
		t.Fatalf("attempt receive metadata reads=%d, want 1", state.queueReads)
	}
}

func TestReceiveAttemptReplayValidationUsesOneSetQuery(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	e := fakeRemoteEngine(d)
	q := queueRow{name: "q", lifecycleState: "active", lockDurationMs: 1000, maxDeliveryCount: 10, ordering: OrderStandard}
	want := []*Message{
		{SeqNumber: 10, Body: []byte("a"), DeliveryCount: 1, LockedUntilMs: 2000, LockToken: "token-a"},
		{SeqNumber: 11, Body: []byte("b"), DeliveryCount: 1, LockedUntilMs: 2000, LockToken: "token-b"},
	}
	blob, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	state.attemptResponse = string(blob)
	state.attemptLeases = [][]driver.Value{
		{int64(10), []byte("a"), int64(1), nil, nil, nil, nil, nil, nil, nil, int64(0), int64(2000), "token-a"},
		{int64(11), []byte("b"), int64(1), nil, nil, nil, nil, nil, nil, nil, int64(0), int64(2000), "token-b"},
	}

	got, err := e.claimRound(context.Background(), q, 2, PeekLock, "attempt")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("replay=%+v, %v; want %+v", got, err, want)
	}
	if state.attemptChecks != 1 {
		t.Fatalf("batch lease validation queries=%d, want one set query", state.attemptChecks)
	}
	found := false
	for i, query := range state.queries {
		normalized := strings.Join(strings.Fields(query), " ")
		if !strings.Contains(normalized, "SELECT id, body, delivery_count,") ||
			!strings.Contains(normalized, "FROM messages") || !strings.Contains(normalized, "AND id IN (") {
			continue
		}
		found = true
		args := state.args[i]
		if len(args) != 3 || args[0].Value != "q" || args[1].Value != int64(10) || args[2].Value != int64(11) {
			t.Fatalf("set validation args=%v, want queue and every cached sequence", args)
		}
	}
	if !found {
		t.Fatal("missing set-based lease validation query")
	}
}

func TestStaleReceiveAttemptReplacementRebuildsOnRemoteTransactionRetry(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	e := fakeRemoteEngine(d)
	q := queueRow{name: "q", lifecycleState: "active", lockDurationMs: 1000, maxDeliveryCount: 10, ordering: OrderStandard}
	stale, err := json.Marshal([]*Message{{
		SeqNumber: 7, Body: []byte("stale"), DeliveryCount: 1,
		LockedUntilMs: 2000, LockToken: "old-token",
	}})
	if err != nil {
		t.Fatal(err)
	}
	state.attemptResponse = string(stale)
	state.replacementRow = []driver.Value{
		int64(9), []byte("replacement"), int64(2), nil, nil, nil,
		nil, nil, nil, nil, int64(900), int64(2000),
	}
	commits := 0
	state.onCommit = func() {
		commits++
		if commits == 1 {
			state.failsLeft = 1 // definite non-commit; rerun the whole callback
		}
	}

	got, err := e.claimRound(context.Background(), q, 1, PeekLock, "attempt")
	if err != nil || len(got) != 1 || got[0].SeqNumber != 9 || got[0].DeliveryCount != 2 ||
		string(got[0].Body) != "replacement" || got[0].LockToken == "" || got[0].LockToken == "old-token" {
		t.Fatalf("replacement=%+v, %v", got, err)
	}
	if commits != 2 || state.attemptChecks != 2 || state.attemptDeletes != 2 ||
		state.replacementRuns != 2 || state.attemptStores != 2 {
		t.Fatalf("commits=%d checks=%d deletes=%d replacement-claims=%d stores=%d; want every callback step twice",
			commits, state.attemptChecks, state.attemptDeletes, state.replacementRuns, state.attemptStores)
	}
}

func TestClaimTransactionStartsWithFencedUpdate(t *testing.T) {
	for _, attemptID := range []string{"", "attempt"} {
		name := "plain"
		if attemptID != "" {
			name = "attempt"
		}
		t.Run(name, func(t *testing.T) {
			d, state := remoteDBFailingFirst(t, 0)
			e := fakeRemoteEngine(d)
			q := queueRow{name: "q", lifecycleState: "active", lockDurationMs: 1000, ordering: OrderStandard}
			msgs, err := e.claimRound(context.Background(), q, 1, PeekLock, attemptID)
			if err != nil || len(msgs) != 0 {
				t.Fatalf("claim=%v, %v", msgs, err)
			}
			if len(state.statements) < 2 {
				t.Fatalf("statements=%v, want claim followed by zero-row classification", state.statements)
			}
			first := strings.Join(strings.Fields(state.statements[0]), " ")
			for _, fragment := range []string{
				"UPDATE messages", "FROM queues q JOIN messages m", "q.lifecycle_state='active'",
				"(q.expires_at=0 OR q.expires_at>?)", "q.lock_duration_ms=?",
				"q.ordering_mode=?", "q.expires_at=?",
			} {
				if !strings.Contains(first, fragment) {
					t.Errorf("first claim statement lacks %q:\n%s", fragment, first)
				}
			}
			if attemptID == "" && strings.Contains(first, "receive_attempts") {
				t.Errorf("ordinary claim unexpectedly pays for AttemptID guard:\n%s", first)
			}
			if attemptID != "" && (!strings.Contains(first, "NOT EXISTS") ||
				!strings.Contains(first, "receive_attempts") || !strings.Contains(first, "ra.expires_at>?")) {
				t.Errorf("AttemptID claim lacks live replay guard:\n%s", first)
			}
			second := strings.Join(strings.Fields(state.statements[1]), " ")
			if !strings.HasPrefix(second, "SELECT "+queueSelectColumns[:4]) || !strings.Contains(second, "FROM queues WHERE name=?") {
				t.Fatalf("second statement must classify current queue after the write:\n%s", second)
			}
		})
	}
}

func TestRedriveOlderThanRefreshesOnRemoteRetry(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 2)
	e := fakeRemoteEngine(d)
	var clock int64 = 10_000
	e.now = func() int64 { return atomic.AddInt64(&clock, 100) }

	moved, err := e.Redrive(context.Background(), "q", RedriveOptions{OlderThanMs: 1_000})
	if err != nil || moved != 0 {
		t.Fatalf("redrive=%d, %v", moved, err)
	}
	if len(state.args) != 3 {
		t.Fatalf("candidate attempts=%d, want two failures and one success: %v", len(state.args), state.args)
	}
	var previous int64
	for i, args := range state.args {
		if len(args) != 2 || args[0].Value != "q" {
			t.Fatalf("attempt %d args=%v", i, args)
		}
		cutoff, ok := args[1].Value.(int64)
		if !ok || cutoff <= previous {
			t.Fatalf("attempt %d reused OlderThan cutoff %v after %d", i, args[1].Value, previous)
		}
		previous = cutoff
	}
}

func TestEmptyLifecycleCleanupUsesOneMutationStatement(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	e := fakeRemoteEngine(d)
	var done bool
	err := e.inTx(context.Background(), func(ctx context.Context, tx *txn) error {
		budget := cleanupBudget{rows: lifecyclePassRows, bytes: lifecycleBatchBytes}
		var err error
		done, err = e.cleanEntityTx(ctx, tx, "q", "queue", &budget)
		return err
	})
	if err != nil || !done {
		t.Fatalf("cleanup done=%t, %v", done, err)
	}
	if len(state.queries) != 1 || !strings.Contains(state.queries[0], "DELETE FROM queues") {
		t.Fatalf("empty cleanup statements=%d, want one direct retirement: %v", len(state.queries), state.queries)
	}
}

func TestRemoteLifecycleSelectionCapsEachPassToOneResource(t *testing.T) {
	d, state := remoteDBFailingFirst(t, 0)
	e := fakeRemoteEngine(d)
	e.maintainLifecycle(context.Background())
	if len(state.lifecycleLimits) == 0 {
		t.Fatal("lifecycle resource selection did not run")
	}
	for _, limit := range state.lifecycleLimits {
		if limit != 1 {
			t.Fatalf("remote lifecycle selection limit=%d, want 1", limit)
		}
	}
	// One indexed empty-subscription probe, two cursor metadata probes, and at
	// most the forward+wrap range reads.
	if len(state.queries) > 5 {
		t.Fatalf("idle remote lifecycle pass used %d statements: %v", len(state.queries), state.queries)
	}
}

// ─── the contract ──────────────────────────────────────────────────────────────

// queryFresh/execFresh must rebuild their arguments for EVERY attempt. If the args are built
// once, the retry replays a stale deadline — and after a backoff that deadline can be in the
// past, so the row commits an already-expired lease while reporting success.
func TestFreshHelpersRebuildArgsPerAttempt(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		run  func(d *db, build func() []any) error
	}{
		{"queryFresh", func(d *db, build func() []any) error {
			return d.queryFresh(ctx, "UPDATE t SET x=?", build, func(*sql.Rows) error { return nil })
		}},
		{"execFresh", func(d *db, build func() []any) error {
			_, err := d.execFresh(ctx, "UPDATE t SET x=?", build)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, st := remoteDBFailingFirst(t, 2) // two busy failures, then success

			// A "clock" that ticks on every read: each attempt must see a NEW value.
			tick := int64(0)
			build := func() []any {
				tick++
				return []any{tick}
			}
			if err := tc.run(d, build); err != nil {
				t.Fatalf("after the retries the statement should succeed, got %v", err)
			}
			if len(st.args) != 3 {
				t.Fatalf("attempts = %d, want 3 (two busy + one success)", len(st.args))
			}
			// The third attempt — the one that actually lands — must carry the value built AT
			// THAT ATTEMPT, not the one computed before the loop backed off.
			for i, got := range st.args {
				want := int64(i + 1)
				if len(got) != 1 || got[0].Value != want {
					t.Errorf("attempt %d wrote %v, want %d — the args were not rebuilt for this attempt",
						i+1, got, want)
				}
			}
		})
	}
}

// The plain (non-fresh) helpers keep their existing behavior: args are fixed, and a retry
// replays them verbatim. That is correct for a statement whose arguments are not time-sensitive,
// and it is what makes the distinction between the two worth having.
func TestPlainHelpersReplayTheSameArgs(t *testing.T) {
	d, st := remoteDBFailingFirst(t, 1)
	if _, err := d.exec(context.Background(), "UPDATE t SET x=?", int64(7)); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if len(st.args) != 2 {
		t.Fatalf("attempts = %d, want 2 (one busy + one success)", len(st.args))
	}
	for i, got := range st.args {
		if got[0].Value != int64(7) {
			t.Errorf("attempt %d wrote %v, want the same 7 on every replay", i+1, got)
		}
	}
}

// The arguments must be built only ONCE A CONNECTION IS IN HAND. Building them before the call is
// not enough: DB.Exec/Query can BLOCK waiting for a free connection (and will transparently retry
// a bad connection, reusing the arguments it was handed). A lock deadline computed before that
// wait can therefore be committed already expired — reported as a successful renewal, and
// reclaimed by the reaper at once (codex).
//
// Saturate the pool, and watch: while the helper is stuck waiting for a connection, it must not
// have read the clock yet.
func TestFreshHelpersBuildArgsAfterAcquiringAConn(t *testing.T) {
	d, _ := remoteDBFailingFirst(t, 0)
	d.sql.SetMaxOpenConns(1)

	// Take the only connection and hold it.
	held, err := d.sql.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	var built atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- d.queryFresh(context.Background(), "UPDATE t SET x=?",
			func() []any { built.Store(true); return []any{int64(1)} },
			func(*sql.Rows) error { return nil })
	}()

	// The helper is now blocked in Conn(). If it had built its arguments up front, the clock would
	// already have been read — and by the time a connection frees up, that deadline is stale.
	time.Sleep(150 * time.Millisecond)
	if built.Load() {
		t.Fatal("the arguments were built while still waiting for a connection — a deadline read there is stale by the time the statement runs")
	}

	_ = held.Close() // release the pool
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("queryFresh: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queryFresh never completed after the connection was released")
	}
	if !built.Load() {
		t.Error("the arguments were never built")
	}
}

// An in-memory database lives INSIDE its connection: discard the connection and the schema goes
// with it. So the statement helpers must never hand a local connection back to the pool to be
// dropped — a renewal that quietly destroys the database is a spectacular way to fail.
//
// This is not hypothetical: reserving a *sql.Conn per attempt (right for a remote store, where
// retries and backoff live) made a `:memory:` engine intermittently come back with
// "no such table: messages" on CI. Hammer the fresh-argument paths and require the database to
// still be there.
func TestMemoryDBSurvivesRepeatedFreshStatements(t *testing.T) {
	ctx := context.Background()
	e, err := Open(ctx, Options{DB: ":memory:", DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 60_000, MaxDeliveryCount: 10}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("m")}); err != nil {
		t.Fatal(err)
	}
	msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("receive: %v n=%d", err, len(msgs))
	}
	item := SettleItem{SeqNumber: msgs[0].SeqNumber, LockToken: msgs[0].LockToken}

	for i := 0; i < 200; i++ {
		if _, err := e.RenewBatch(ctx, "q", []SettleItem{item}); err != nil {
			t.Fatalf("RenewBatch #%d: %v", i, err)
		}
		if err := e.Renew(ctx, "q", item.SeqNumber, item.LockToken); err != nil {
			t.Fatalf("Renew #%d: %v", i, err)
		}
	}
	// The database — and the message — must still be there.
	if m, err := e.Stats(ctx, "q"); err != nil {
		t.Fatalf("stats after 200 renewals: %v (the in-memory database was destroyed)", err)
	} else if m.Locked != 1 {
		t.Errorf("locked=%d after renewals, want 1", m.Locked)
	}
	pool := e.db.sql.Stats()
	if pool.MaxOpenConnections != 1 || pool.MaxLifetimeClosed != 0 {
		t.Errorf("local pool changed by remote compatibility policy: max_open=%d max_lifetime_closed=%d, want 1/0",
			pool.MaxOpenConnections, pool.MaxLifetimeClosed)
	}
}

type remoteCanceledCommitState struct {
	rollbackOnce sync.Once
	rolledBack   chan struct{}
	commitCalls  atomic.Int64
	afterBegin   func()
}

type remoteCanceledCommitConnector struct{ state *remoteCanceledCommitState }

func (c remoteCanceledCommitConnector) Connect(context.Context) (driver.Conn, error) {
	return &remoteCanceledCommitConn{state: c.state}, nil
}
func (remoteCanceledCommitConnector) Driver() driver.Driver { return nil }

type remoteCanceledCommitConn struct{ state *remoteCanceledCommitState }

func (*remoteCanceledCommitConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("remote canceled-commit test does not prepare statements")
}
func (*remoteCanceledCommitConn) Close() error { return nil }
func (c *remoteCanceledCommitConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *remoteCanceledCommitConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	if c.state.afterBegin != nil {
		c.state.afterBegin()
	}
	return &remoteCanceledCommitTx{state: c.state}, nil
}

type remoteCanceledCommitTx struct{ state *remoteCanceledCommitState }

func (t *remoteCanceledCommitTx) Commit() error {
	t.state.commitCalls.Add(1)
	return nil
}
func (t *remoteCanceledCommitTx) Rollback() error {
	t.state.rollbackOnce.Do(func() { close(t.state.rolledBack) })
	return nil
}

func newRemoteCanceledCommitEngine(t *testing.T) (*Engine, *remoteCanceledCommitState) {
	t.Helper()
	state := &remoteCanceledCommitState{rolledBack: make(chan struct{})}
	sdb := sql.OpenDB(remoteCanceledCommitConnector{state: state})
	t.Cleanup(func() { _ = sdb.Close() })
	return &Engine{
		db:          &db{sql: sdb, remote: true},
		now:         func() int64 { return 1_700_000_000_000 },
		observation: observations{background: true},
	}, state
}

func awaitRemoteCanceledCommitRollback(t *testing.T, state *remoteCanceledCommitState) {
	t.Helper()
	select {
	case <-state.rolledBack:
	case <-time.After(5 * time.Second):
		t.Fatal("database/sql did not roll back the canceled remote transaction")
	}
}

func onlyRemoteCanceledCommitStorageOperation(t *testing.T, e *Engine) StorageOperation {
	t.Helper()
	var found []StorageOperation
	for _, op := range e.db.storage.snapshot(e.db.sql.Stats()).Operations {
		if op.Duration.Count != 0 {
			found = append(found, op)
		}
	}
	if len(found) != 1 || found[0].Operation != "transaction" || found[0].Duration.Count != 1 {
		t.Fatalf("unexpected storage observations: %+v", found)
	}
	return found[0]
}

func canceledRemoteCommit(t *testing.T, e *Engine, state *remoteCanceledCommitState, ctx context.Context, cancel context.CancelFunc) error {
	t.Helper()
	err := e.inTx(ctx, func(context.Context, *txn) error {
		cancel()
		awaitRemoteCanceledCommitRollback(t, state)
		return nil
	})
	if got := state.commitCalls.Load(); got != 0 {
		t.Fatalf("canceled transaction reached the remote Commit driver %d times", got)
	}
	return err
}

// MQLITE-147: database/sql may roll a remote transaction back after caller
// cancellation and then surface sql.ErrTxDone from Commit. Preserve the exact
// caller cancellation identity in storage and maintenance observability.
func TestRemoteCanceledCommitPreservesCallerCancellation(t *testing.T) {
	t.Run("storage", func(t *testing.T) {
		e, state := newRemoteCanceledCommitEngine(t)
		ctx, cancel := context.WithCancel(context.Background())
		err := canceledRemoteCommit(t, e, state, ctx, cancel)
		if !errors.Is(err, context.Canceled) || errors.Is(err, sql.ErrTxDone) {
			t.Fatalf("canceled commit error = %v, want context.Canceled only", err)
		}
		op := onlyRemoteCanceledCommitStorageOperation(t, e)
		if op.Outcome != "error" || op.ErrorCode != "canceled" {
			t.Fatalf("canceled commit storage observation = %+v", op)
		}
	})

	t.Run("deadline", func(t *testing.T) {
		e, state := newRemoteCanceledCommitEngine(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		err := e.inTx(ctx, func(context.Context, *txn) error {
			<-ctx.Done()
			awaitRemoteCanceledCommitRollback(t, state)
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, sql.ErrTxDone) {
			t.Fatalf("expired commit error = %v, want context.DeadlineExceeded only", err)
		}
		op := onlyRemoteCanceledCommitStorageOperation(t, e)
		if op.Outcome != "error" || op.ErrorCode != "canceled" {
			t.Fatalf("expired commit storage observation = %+v", op)
		}
	})

	t.Run("maintenance", func(t *testing.T) {
		e, state := newRemoteCanceledCommitEngine(t)
		ctx, cancel := context.WithCancel(context.Background())
		e.runMaintenance(ctx, "locks", func(maintenanceCtx context.Context) {
			if err := canceledRemoteCommit(t, e, state, maintenanceCtx, cancel); err != nil {
				e.maintenanceFailure(maintenanceCtx, "reclaim_locks", err)
			}
		})
		m := e.observation.maintenance["locks"]
		if m.Runs != 1 || m.Interrupted != 1 || m.Failures != 0 || m.Diagnostics == nil || m.Diagnostics.LastOutcome != "interrupted" {
			t.Fatalf("canceled commit maintenance observation = %+v", m)
		}
		op := onlyRemoteCanceledCommitStorageOperation(t, e)
		if op.Outcome != "error" || op.ErrorCode != "canceled" {
			t.Fatalf("canceled maintenance storage observation = %+v", op)
		}
	})
}

// MQLITE-147: only the Commit race is normalized. An application callback owns
// its error identity even if it returns sql.ErrTxDone after cancellation.
func TestRemoteCanceledCallbackPreservesApplicationErrTxDone(t *testing.T) {
	e, state := newRemoteCanceledCommitEngine(t)
	ctx, cancel := context.WithCancel(context.Background())
	want := fmt.Errorf("application callback: %w", sql.ErrTxDone)
	err := e.Tx(ctx, func(*EngineTx) error {
		cancel()
		awaitRemoteCanceledCommitRollback(t, state)
		return want
	})
	if !errors.Is(err, sql.ErrTxDone) || errors.Is(err, context.Canceled) {
		t.Fatalf("canceled callback error = %v, want application sql.ErrTxDone only", err)
	}
	op := onlyRemoteCanceledCommitStorageOperation(t, e)
	if op.Outcome != "rejected" || op.ErrorCode != "application" {
		t.Fatalf("callback ErrTxDone storage observation = %+v", op)
	}
}

// MQLITE-147: a live caller's Commit ErrTxDone remains a transaction-state
// failure. Cancellation normalization must not hide application misuse.
func TestRemoteLiveCommitPreservesErrTxDone(t *testing.T) {
	e, _ := newRemoteCanceledCommitEngine(t)
	err := e.inTx(context.Background(), func(_ context.Context, tx *txn) error {
		if err := tx.tx.Rollback(); err != nil {
			return err
		}
		return nil
	})
	if !errors.Is(err, sql.ErrTxDone) || errors.Is(err, context.Canceled) {
		t.Fatalf("live commit error = %v, want sql.ErrTxDone only", err)
	}
	op := onlyRemoteCanceledCommitStorageOperation(t, e)
	if op.Outcome != "error" || op.ErrorCode != "other" {
		t.Fatalf("live ErrTxDone storage observation = %+v", op)
	}
}

// MQLITE-147: if cancellation wins while BeginTx is returning, no remote
// transaction callback may begin. Callback code is application code and can
// have effects outside the transaction that a later rollback cannot undo.
func TestRemoteCancellationAfterBeginSkipsCallback(t *testing.T) {
	e, state := newRemoteCanceledCommitEngine(t)
	ctx, cancel := context.WithCancel(context.Background())
	state.afterBegin = cancel
	ran := false
	err := e.inTx(ctx, func(context.Context, *txn) error {
		ran = true
		return nil
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("post-BeginTx cancellation error = %v, want context.Canceled only", err)
	}
	if ran {
		t.Fatal("remote transaction callback ran after its caller was canceled")
	}
	if got := state.commitCalls.Load(); got != 0 {
		t.Fatalf("post-BeginTx cancellation reached Commit %d times", got)
	}
	awaitRemoteCanceledCommitRollback(t, state)
}

// MQLITE-147: deadline expiry is distinct from explicit cancellation, and an
// unrelated commit error must never be rewritten merely because the caller ended.
func TestNormalizeCanceledRemoteCommitErrorIsNarrow(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	err, normalized := normalizeCanceledRemoteCommitError(ctx, fmt.Errorf("remote commit: %w", sql.ErrTxDone))
	if !normalized || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("expired commit error = %v normalized=%t, want context.DeadlineExceeded only", err, normalized)
	}
	want := errors.New("independent commit failure")
	if got, changed := normalizeCanceledRemoteCommitError(ctx, want); !errors.Is(got, want) || changed {
		t.Fatalf("unrelated canceled-context error = %v normalized=%t, want original %v", got, changed, want)
	}
}

// MQLITE-147: a caller deadline observed before a remote write starts is not an
// ambiguous transport timeout. This covers both write implementations and the
// safe-retry window; an error from an already-issued write remains governed by
// the existing ErrOutcomeUnknown contract.
func TestRemoteWriteCancellationBeforeRequestPreservesIdentity(t *testing.T) {
	for _, fresh := range []bool{false, true} {
		name := "exec"
		if fresh {
			name = "exec-fresh"
		}
		t.Run(name, func(t *testing.T) {
			for _, afterSafeFailure := range []bool{false, true} {
				phase := "before-first-attempt"
				if afterSafeFailure {
					phase = "after-safe-failure"
				}
				t.Run(phase, func(t *testing.T) {
					failures := 0
					if afterSafeFailure {
						failures = 1
					}
					d, state := remoteDBFailingFirst(t, failures)
					var ctx context.Context
					var cancel context.CancelFunc
					if afterSafeFailure {
						ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
						state.onFailure = func() { <-ctx.Done() }
					} else {
						ctx, cancel = context.WithDeadline(context.Background(), time.Unix(0, 0))
					}
					defer cancel()

					builds := 0
					var err error
					if fresh {
						_, err = d.execFresh(ctx, `UPDATE messages SET state='active'`, func() []any {
							builds++
							return nil
						})
					} else {
						_, err = d.exec(ctx, `UPDATE messages SET state='active'`)
					}
					if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
						t.Fatalf("remote write error = %v, want context.DeadlineExceeded only", err)
					}
					wantAttempts := 0
					if afterSafeFailure {
						wantAttempts = 1
					}
					if got := len(state.args); got != wantAttempts {
						t.Fatalf("remote driver attempts = %d, want %d", got, wantAttempts)
					}
					if fresh && builds != wantAttempts {
						t.Fatalf("fresh argument builds = %d, want %d", builds, wantAttempts)
					}
					ops := nonzeroStorageOperations(d.storage.snapshot(d.sql.Stats()))
					if len(ops) != 1 || ops[0].Outcome != "error" || ops[0].ErrorCode != "canceled" {
						t.Fatalf("remote write storage observation = %+v", ops)
					}
				})
			}

			t.Run("while-waiting-for-pool", func(t *testing.T) {
				d, state := remoteDBFailingFirst(t, 0)
				d.sql.SetMaxOpenConns(1)
				held, err := d.sql.Conn(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				defer held.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
				defer cancel()
				builds := 0
				if fresh {
					_, err = d.execFresh(ctx, `UPDATE messages SET state='active'`, func() []any {
						builds++
						return nil
					})
				} else {
					_, err = d.exec(ctx, `UPDATE messages SET state='active'`)
				}
				if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
					t.Fatalf("pool-wait error = %v, want context.DeadlineExceeded only", err)
				}
				if len(state.args) != 0 || builds != 0 {
					t.Fatalf("pool-wait issued SQL: attempts=%d builds=%d", len(state.args), builds)
				}
			})

			t.Run("while-establishing-connection", func(t *testing.T) {
				d, state := remoteDBFailingFirst(t, 0)
				state.connectErr = io.EOF
				builds := 0
				var err error
				if fresh {
					_, err = d.execFresh(context.Background(), `UPDATE messages SET state='active'`, func() []any {
						builds++
						return nil
					})
				} else {
					_, err = d.exec(context.Background(), `UPDATE messages SET state='active'`)
				}
				if !errors.Is(err, io.EOF) || errors.Is(err, ErrOutcomeUnknown) {
					t.Fatalf("connection error = %v, want original io.EOF only", err)
				}
				if state.connects.Load() != maxConnAttempts || len(state.args) != 0 || builds != 0 {
					t.Fatalf("connection attempts=%d SQL attempts=%d builds=%d", state.connects.Load(), len(state.args), builds)
				}
			})
		})
	}

	t.Run("maintenance", func(t *testing.T) {
		d, state := remoteDBFailingFirst(t, 0)
		e := &Engine{db: d, now: func() int64 { return 1_700_000_000_000 }}
		ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
		defer cancel()
		e.runMaintenance(ctx, "locks", func(maintenanceCtx context.Context) {
			if _, err := e.db.exec(maintenanceCtx, `UPDATE messages SET state='active'`); err != nil {
				e.maintenanceFailure(maintenanceCtx, "reclaim_locks", err)
			}
		})
		m := e.observation.maintenance["locks"]
		if m.Runs != 1 || m.Interrupted != 1 || m.Failures != 0 || m.Diagnostics == nil || m.Diagnostics.LastOutcome != "interrupted" {
			t.Fatalf("pre-expired maintenance observation = %+v", m)
		}
		if len(state.args) != 0 {
			t.Fatalf("pre-expired maintenance issued %d remote writes", len(state.args))
		}
	})

	t.Run("in-flight-timeout-remains-unknown", func(t *testing.T) {
		d, state := remoteDBFailingFirst(t, 0)
		state.execErr = context.DeadlineExceeded
		_, err := d.exec(context.Background(), `UPDATE messages SET state='active'`)
		if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("in-flight timeout error = %v, want ErrOutcomeUnknown only", err)
		}
		if len(state.args) != 1 {
			t.Fatalf("in-flight timeout driver attempts = %d, want 1", len(state.args))
		}
	})
}

// On a remote store, a transaction that fails on a retryable connection/busy error is replayed
// from the start — so the closure handed to inTx (and therefore to the PUBLIC Engine.Tx, which is
// how the transactional outbox is written) MAY RUN MORE THAN ONCE.
//
// The database work of the failed attempt rolled back, so the data stays correct. But anything the
// closure did outside the transaction — an HTTP call, a charge, a counter — happened twice, and no
// rollback undoes it. That is now the documented contract (round-4 §5.2); this pins it, so it
// cannot quietly become untrue in either direction.
func TestRemoteTxClosureCanBeReplayed(t *testing.T) {
	d, _ := remoteDBFailingFirst(t, 2) // two retryable failures, then success
	e := &Engine{db: d}

	runs := 0
	if err := e.inTx(context.Background(), func(ctx context.Context, tx *txn) error {
		runs++
		return nil
	}); err != nil {
		t.Fatalf("inTx: %v", err)
	}
	if runs != 3 {
		t.Fatalf("the closure ran %d time(s); a remote store replays it on a retryable failure (want 3: two busy + one success)", runs)
	}

	// Local stores never retry: exactly once, which is what the embedded outbox relies on.
	local, _ := testEngine(t)
	runs = 0
	if err := local.inTx(context.Background(), func(ctx context.Context, tx *txn) error {
		runs++
		return nil
	}); err != nil {
		t.Fatalf("local inTx: %v", err)
	}
	if runs != 1 {
		t.Errorf("a local transaction ran its closure %d times, want exactly 1 — the outbox depends on it", runs)
	}
}

// TestCloseWaitsForInFlightWritesBeforeReleasingTheLock pins the round-8 P1: Close must not release
// the single-writer file lock — nor let its transaction be abandoned open — while a write is still
// in flight. Before the fix, db.close() called sql.DB.Close() (which does NOT wait for a checked-out
// connection) and then dropped the advisory lock, so a SECOND opener could take the file and run
// crash recovery while the first writer's transaction was still committing.
func TestCloseWaitsForInFlightWritesBeforeReleasingTheLock(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "mq.db")
	e, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}

	release := make(chan struct{})
	inTx := make(chan struct{})
	txDone := make(chan error, 1)

	// A transaction that has begun and is holding the single writer, parked until we release it.
	go func() {
		txDone <- e.inTx(ctx, func(ec context.Context, tx *txn) error {
			if _, err := tx.ExecContext(ec, `INSERT INTO meta(key,value) VALUES ('k','v')`); err != nil {
				return err
			}
			close(inTx)
			<-release // hold the transaction open
			return nil
		})
	}()

	<-inTx // the transaction is open and holds the writer

	// Close in the background: it MUST block until the transaction finishes.
	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()

	// Deterministically wait until Close has begun (flipped closing, now blocked on the in-flight
	// transaction), then confirm it has NOT returned — no scheduler-timing guess (round-8, codex).
	awaitClosing(t, e)
	select {
	case <-closed:
		t.Fatal("Close returned while a transaction was still open — it released the writer/lock early")
	default:
		// Good: Close has begun but is blocked on the in-flight transaction.
	}

	// While Close is blocked, the file lock is still held, so a second open must be refused.
	if e2, err := Open(ctx, Options{DB: dsn, DisableBackground: true}); !errors.Is(err, ErrDBLocked) {
		if e2 != nil {
			_ = e2.Close()
		}
		t.Fatalf("a second open during an in-flight-then-closing engine must get ErrDBLocked, got %v", err)
	}

	close(release) // let the transaction commit and return

	if err := <-txDone; err != nil {
		t.Fatalf("transaction: %v", err)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the transaction finished")
	}

	// Now — and only now — the file can be reopened, and the write is durably there.
	e2, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if err != nil {
		t.Fatalf("reopen after a clean close: %v", err)
	}
	defer e2.Close()
	var got string
	if err := e2.db.queryRowScan(ctx, []any{&got}, `SELECT value FROM meta WHERE key='k'`); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if got != "v" {
		t.Fatalf("the committed write is missing after reopen: got %q", got)
	}

	// And once closed, further operations fail fast rather than racing a torn-down store.
	if err := e.Complete(ctx, "q", 1, "tok"); !errors.Is(err, ErrClosed) && !errors.Is(err, ErrLockLost) {
		t.Fatalf("an operation after Close should be refused, got %v", err)
	}
}

// awaitClosing blocks until db.close has flipped the closing flag — a deterministic substitute for
// sleeping, so a slow scheduler cannot make the close-gate tests race (round-8, codex).
func awaitClosing(t *testing.T, e *Engine) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		e.db.closeMu.Lock()
		closing := e.db.closing
		e.db.closeMu.Unlock()
		if closing {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("Close never reached its waiting state (closing flag not set)")
}

// TestOperationsFailFastWhileClosing pins the round-8 P2: a new operation that arrives while Close is
// waiting for an in-flight write must FAIL FAST with ErrClosed, not block. An RWMutex gate would give
// the pending Close writer-priority and make every later operation wait — uncancellably, behind
// arbitrary in-flight user SQL — so a deadline-bound caller could hang and then get the wrong error.
func TestOperationsFailFastWhileClosing(t *testing.T) {
	ctx := context.Background()
	dsn := "file:" + filepath.Join(t.TempDir(), "mq.db")
	e, err := Open(ctx, Options{DB: dsn, DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	mustQueue(t, e, "q", QueueConfig{})

	inTx := make(chan struct{})
	release := make(chan struct{})
	txDone := make(chan error, 1)
	go func() {
		txDone <- e.inTx(ctx, func(ec context.Context, tx *txn) error {
			close(inTx)
			<-release // hold the writer (and the in-flight count) open
			return nil
		})
	}()
	<-inTx

	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()
	awaitClosing(t, e) // deterministically wait until Close has flipped the closing flag

	// A new operation must now return promptly with ErrClosed — it must NOT block behind the pending
	// Close (which is itself blocked on the held transaction).
	opDone := make(chan error, 1)
	go func() { _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("x")}); opDone <- err }()
	select {
	case err := <-opDone:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("an operation arriving while closing must fail fast with ErrClosed, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("an operation blocked behind a pending Close instead of failing fast — the close gate " +
			"is not cancellation-safe")
	}

	close(release)
	if err := <-txDone; err != nil {
		t.Fatalf("tx: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatalf("close: %v", err)
	}
}

// TestCloseGateCoversRemoteAndFailsFastBeforeTeardown pins two round-8 P2 follow-ups:
//   - beginClosing shuts the admission gate BEFORE the pool is torn down, so a new op is refused the
//     moment Close starts (Engine.Close flips it before draining background workers, which can be
//     slow), not only once the pool is closed;
//   - the REMOTE code paths (which bypass withConn) are gated too, so a remote op after close returns
//     the typed ErrClosed and remote work is counted in the in-flight set.
func TestCloseGateCoversRemoteAndFailsFastBeforeTeardown(t *testing.T) {
	// A "remote" db over the fake driver — its exec/query/inTx take the remote branch.
	d, _ := remoteDBFailingFirst(t, 0)

	// Before closing, the remote path works (admitted).
	if _, err := d.exec(context.Background(), "SELECT 1"); err != nil {
		t.Fatalf("remote exec before close: %v", err)
	}

	// beginClosing alone — no pool teardown yet — must already refuse new work.
	d.beginClosing()
	if d.enter() {
		t.Fatal("enter admitted an operation after beginClosing, before teardown")
	}
	if _, err := d.exec(context.Background(), "SELECT 1"); !errors.Is(err, ErrClosed) {
		t.Fatalf("a remote exec after beginClosing must be ErrClosed, got %v", err)
	}
	if err := d.queryRowScan(context.Background(), []any{new(int)}, "SELECT 1"); !errors.Is(err, ErrClosed) {
		t.Fatalf("a remote queryRowScan after beginClosing must be ErrClosed, got %v", err)
	}
}

// TestRemoteQueryRowsHoldsAdmissionThroughScan pins the round-8 P2: on a remote store, queryRows must
// keep its admission registered for the whole read — query, scan, and Rows.Close — not just the query
// call. Otherwise Close's inFlight.Wait could return and tear the pool down while a slow scan is still
// reading rows.
func TestRemoteQueryRowsHoldsAdmissionThroughScan(t *testing.T) {
	d, _ := remoteDBFailingFirst(t, 0)

	inScan := make(chan struct{})
	release := make(chan struct{})
	qDone := make(chan error, 1)
	go func() {
		qDone <- d.queryRows(context.Background(), "SELECT 1", func(*sql.Rows) error {
			close(inScan)
			<-release // hold the scan open
			return nil
		})
	}()
	<-inScan

	// A Close arriving now must wait for the scan: its inFlight.Wait must not return yet.
	d.beginClosing()
	waitDone := make(chan struct{})
	go func() { d.inFlight.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
		t.Fatal("inFlight.Wait returned while a remote scan was still active — Close could tear the pool down mid-scan")
	case <-time.After(150 * time.Millisecond):
		// Good: the scan still holds the admission.
	}

	close(release)
	if err := <-qDone; err != nil {
		t.Fatalf("queryRows: %v", err)
	}
	<-waitDone // now the wait completes
}

// TestCloseWakesLongPollWaiters pins the round-8 follow-up: a Receive long-polling an EMPTY queue
// parks on the notifier, outside the admission gate (deliberately — Close must not wait 20s for it).
// Nothing else ever wakes that waiter, so before the fix Close() returned while the Receive slept
// out its full window — up to 20 seconds — against an engine that was already torn down (the
// reviewer's race probe reproduced 10/10). Close now closes e.closed, and the long-poll select has
// an arm for it: every parked waiter returns ErrClosed promptly.
func TestCloseWakesLongPollWaiters(t *testing.T) {
	ctx := context.Background()
	e, err := Open(ctx, Options{DB: "file:" + filepath.Join(t.TempDir(), "mq.db"), DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	mustQueue(t, e, "q", QueueConfig{})

	const waiters = 4
	done := make(chan error, waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			// A 10s long-poll on an empty queue: with the bug, this outlives Close by ~10s.
			msgs, rerr := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, WaitMs: 10_000})
			if rerr == nil && len(msgs) > 0 {
				done <- fmt.Errorf("received %d messages from an empty queue", len(msgs))
				return
			}
			done <- rerr
		}()
	}
	time.Sleep(150 * time.Millisecond) // let the waiters park on the notifier

	start := time.Now()
	if err := e.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	for i := 0; i < waiters; i++ {
		select {
		case rerr := <-done:
			// ErrClosed is the woken-by-Close path. A nil (empty result) is tolerated only if the
			// waiter returned BEFORE Close got to it — but never late.
			if rerr != nil && !errors.Is(rerr, ErrClosed) {
				t.Fatalf("waiter returned %v, want ErrClosed", rerr)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("a long-poll waiter was still parked %.1fs after Close returned — Close must wake "+
				"every waiter, not leave it to sleep out its window against a torn-down engine",
				time.Since(start).Seconds())
		}
	}
}

// Claim timestamps must refresh across remote retries as well as local writer waits.
// Each fake-driver busy result proves a failed attempt occurred; this does not depend
// on network timing or sleep-based fault injection.
func TestClaimTimeRefreshesOnRemoteRetry(t *testing.T) {
	for _, path := range []string{"plain", "attempt", "deferred"} {
		t.Run(path, func(t *testing.T) {
			d, st := remoteDBFailingFirst(t, 2)
			tick := int64(100_000)
			q := queueRow{name: "q", lifecycleState: "active", lockDurationMs: 1_000, ordering: OrderStandard}
			e := &Engine{db: d, qcache: map[string]queueRow{"q": q}, now: func() int64 {
				tick += 2_000
				return tick
			}}
			opts := ReceiveOptions{}
			if path == "attempt" {
				opts.AttemptID = "retry"
			}
			var err error
			if path == "deferred" {
				_, err = e.ReceiveDeferred(context.Background(), "q", 1)
			} else {
				_, err = e.Receive(context.Background(), "q", opts)
			}
			if err != nil {
				t.Fatal(err)
			}
			var claimArgs [][]driver.NamedValue
			for i, query := range st.queries {
				if strings.HasPrefix(strings.TrimSpace(query), "UPDATE messages") {
					claimArgs = append(claimArgs, st.args[i])
				}
			}
			if len(claimArgs) != 3 {
				t.Fatalf("claim attempts=%d, want two failures and one success: queries=%v args=%v", len(claimArgs), st.queries, st.args)
			}
			var previous int64
			for i, args := range claimArgs {
				nowIndex := len(args) - 1
				now, ok := args[nowIndex].Value.(int64)
				if !ok || now <= previous {
					t.Fatalf("attempt %d reused stale time: args=%v previous=%d", i, args, previous)
				}
				if path != "deferred" && args[0].Value != now+q.lockDurationMs {
					t.Fatalf("claim lease and eligibility use different times: %v", args)
				}
				previous = now
			}
		})
	}
}

// MQLITE-114: fresh eligibility is required for every settlement attempt, not
// just for a newly calculated renewal deadline. The driver's two BUSY responses
// prove retries occurred without depending on a real remote service's timing.
func TestSettlementTimeRefreshesOnRemoteRetry(t *testing.T) {
	for _, op := range deadlineOperations {
		for _, noEffect := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/no_effect=%t", op, noEffect), func(t *testing.T) {
				d, st := remoteDBFailingFirst(t, 2)
				st.noEffect = noEffect
				var tick int64 = 100_000
				q := queueRow{name: "q", lifecycleState: "active", lockDurationMs: 1_000}
				e := &Engine{db: d, note: newNotifier(), qcache: map[string]queueRow{"q": q}, now: func() int64 {
					tick += 2_000
					return tick
				}}
				err := callDeadlineOperation(context.Background(), e, op, "q", SettleItem{SeqNumber: 1, LockToken: "token"})
				if err != nil && !errors.Is(err, ErrLockLost) {
					t.Fatal(err)
				}
				if len(st.args) < 3 {
					t.Fatalf("fewer than two failures and a final attempt: %v", st.args)
				}
				clockIndex := map[string]int{"Complete": 3, "Abandon": 5, "Reject": 5, "Defer": 3, "Renew": 4, "RenewBatch": 1, "CompleteBatch": 0}[op]
				queueClockIndex := map[string]int{"Complete": 4, "Abandon": 6, "Reject": 6, "Defer": 4, "Renew": 5, "RenewBatch": 2, "CompleteBatch": 1}[op]
				var previous int64
				for i, args := range st.args[:3] {
					if !strings.Contains(st.queries[i], "locked_until>?") || !strings.Contains(st.queries[i], "state='locked'") {
						t.Fatalf("attempt %d omitted its live-lease predicate: %s", i, st.queries[i])
					}
					now, ok := args[clockIndex].Value.(int64)
					if !ok || now <= previous {
						t.Fatalf("attempt %d reused stale time: %v (previous=%d)", i, args, previous)
					}
					if args[queueClockIndex].Value != now {
						t.Fatalf("attempt %d used different lease and subscription clocks: %v", i, args)
					}
					if (op == "Renew" || op == "RenewBatch") && args[0].Value != now+q.lockDurationMs {
						t.Fatalf("renewal deadline and eligibility used different clocks: %v", args)
					}
					if op == "Abandon" && args[1].Value != now+500 {
						t.Fatalf("Abandon delay predates its successful attempt: %v", args)
					}
					previous = now
				}
				for i := 3; i < len(st.args); i++ {
					query, args := st.queries[i], st.args[i]
					switch {
					case strings.Contains(query, "INSERT OR REPLACE INTO settlement_receipts"):
						created := args[5].Value.(int64)
						if created <= previous || args[6].Value != created+settlementTTLMs {
							t.Fatalf("receipt creation predates its statement: %v", args)
						}
						previous = created
					case strings.Contains(query, "FROM settlement_receipts"):
						index := len(args) - 1
						if op == "CompleteBatch" {
							index = 0
						}
						now := args[index].Value.(int64)
						if now <= previous {
							t.Fatalf("receipt eligibility predates lookup: %v", args)
						}
						previous = now
					default:
						t.Fatalf("unexpected statement after the fenced write: %s", query)
					}
				}
			})
		}
	}
}

// ─── Persistent access keys (MQLITE-121) ────────────────────────────────────

func TestKeyPermissionsExhaustive(t *testing.T) {
	names := map[KeyPermissions][]string{
		KeySend: {"send"}, KeyListen: {"listen"},
		KeySend | KeyListen: {"send", "listen"}, KeyManage: {"manage"},
	}
	for p := 0; p < 256; p++ {
		got := KeyPermissions(p)
		wantNames, valid := names[got]
		if !reflect.DeepEqual(got.Names(), wantNames) {
			t.Fatalf("permissions %d names = %v, want %v", p, got.Names(), wantNames)
		}
		if valid {
			parsed, err := ParseKeyPermissions(wantNames)
			if err != nil || parsed != got {
				t.Fatalf("permission round trip: %d %v", parsed, err)
			}
		}
		for r := 0; r < 256; r++ {
			_, requiredValid := names[KeyPermissions(r)]
			if allowed := got.Allows(KeyPermissions(r)); allowed != (valid && requiredValid && p&r == r) {
				t.Fatalf("Allows(%d,%d) = %v", p, r, allowed)
			}
		}
	}
	for _, input := range [][]string{nil, {}, {""}, {"read"}, {"Send"}, {" listen"}, {"manage", "unknown"}, {"manage", ""}} {
		if _, err := ParseKeyPermissions(input); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid permission list %q accepted: %v", input, err)
		}
	}
	for _, input := range [][]string{{"send", "send", "listen"}, {"listen", "send"}} {
		if p, err := ParseKeyPermissions(input); err != nil || p != KeySend|KeyListen {
			t.Fatalf("normalization %q = %d %v", input, p, err)
		}
	}
	for _, input := range [][]string{{"manage", "send", "listen"}, {"listen", "manage"}, {"manage", "manage"}} {
		if p, err := ParseKeyPermissions(input); err != nil || p != KeyManage {
			t.Fatalf("manage normalization %q = %d %v", input, p, err)
		}
	}
}

func accessKeyOptions(n int) CreateAccessKeyOptions {
	return CreateAccessKeyOptions{ID: fmt.Sprintf("%032x", n), Name: "application", Permissions: KeySend}
}

func TestAccessKeyLifecycle(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	var issued []string
	for i, p := range []KeyPermissions{KeySend, KeyListen, KeySend | KeyListen, KeyManage} {
		opts := accessKeyOptions(i + 1)
		opts.Permissions = p
		key, token, err := e.CreateAccessKey(ctx, opts)
		if err != nil || !authkey.ValidToken(token) || key.ID != opts.ID || key.Name != opts.Name || key.Permissions != p || key.CreatedAtMs != atomic.LoadInt64(clock) || key.ExpiresAtMs != 0 || key.RevokedAtMs != 0 {
			t.Fatalf("create metadata/format: %+v err=%v", key, err)
		}
		issued = append(issued, token)
		var digest []byte
		if err := e.db.queryRowScan(ctx, []any{&digest}, `SELECT token_hash FROM access_keys WHERE id = ?`, key.ID); err != nil {
			t.Fatal(err)
		}
		want := sha256.Sum256([]byte(token))
		if !reflect.DeepEqual(digest, want[:]) {
			t.Fatal("database did not store exactly the token digest")
		}
		if got, err := e.AuthenticateAccessKey(ctx, token); err != nil || got != key {
			t.Fatalf("authenticate metadata = %+v err=%v", got, err)
		}
		if duplicate, secret, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrKeyConflict) || duplicate != (AccessKey{}) || secret != "" {
			t.Fatalf("duplicate id must return conflict without secret: err=%v", err)
		}
	}
	page, err := e.ListAccessKeys(ctx, "", 0)
	if err != nil || len(page.Keys) != 4 || page.NextAfterID != "" {
		t.Fatalf("list = %+v %v", page, err)
	}
	// The full exported metadata surface is deliberately secret-free.
	meta := reflect.TypeOf(AccessKey{})
	var fields []string
	for i := 0; i < meta.NumField(); i++ {
		fields = append(fields, meta.Field(i).Name)
	}
	if !reflect.DeepEqual(fields, []string{"ID", "Name", "Permissions", "CreatedAtMs", "ExpiresAtMs", "RevokedAtMs"}) {
		t.Fatalf("public metadata fields changed: %v", fields)
	}
	id := page.Keys[3].ID
	if err := e.RevokeAccessKey(ctx, id); err != nil {
		t.Fatal(err)
	}
	revokedAt := atomic.LoadInt64(clock)
	advance(clock, time.Second)
	if err := e.RevokeAccessKey(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthenticateAccessKey(ctx, issued[3]); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("revoked administrator authenticated: %v", err)
	}
	page, err = e.ListAccessKeys(ctx, "", 1000)
	if err != nil || len(page.Keys) != 4 || page.Keys[3].RevokedAtMs != revokedAt {
		t.Fatalf("repeated revoke changed/deleted history: %+v %v", page, err)
	}
	for _, token := range issued[:3] {
		if _, err := e.AuthenticateAccessKey(ctx, token); err != nil {
			t.Fatalf("independent key revoked with administrator: %v", err)
		}
	}
	if err := e.RevokeAccessKey(ctx, accessKeyOptions(99).ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown revoke = %v", err)
	}
	// Authentication must use the unique digest index, not a scan across all keys.
	var plan string
	if err := e.db.queryRowScan(ctx, []any{new(int), new(int), new(int), &plan}, `EXPLAIN QUERY PLAN SELECT `+accessKeyColumns+` FROM access_keys WHERE token_hash = ?`, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "SEARCH access_keys USING INDEX") || !strings.Contains(plan, "token_hash=?") {
		t.Fatalf("authentication lost indexed lookup: %s", plan)
	}
}

func TestAccessKeyValidation(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	base := accessKeyOptions(1)
	for _, id := range []string{"", "a", strings.Repeat("0", 31), strings.Repeat("0", 33), strings.Repeat("A", 32), strings.Repeat("g", 32), strings.Repeat("é", 16)} {
		opts := base
		opts.ID = id
		if _, token, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrInvalidArgument) || token != "" {
			t.Fatalf("invalid ID accepted: %v", err)
		}
		if err := e.RevokeAccessKey(ctx, id); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid revoke ID accepted: %v", err)
		}
		if id != "" {
			if _, err := e.ListAccessKeys(ctx, id, 1); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("invalid cursor accepted: %v", err)
			}
		}
	}
	for _, name := range []string{"", " ", " name", "name\n", strings.Repeat("a", 129), strings.Repeat("é", 65), "name\x00", "\xff"} {
		opts := base
		opts.Name = name
		if _, token, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrInvalidArgument) || token != "" {
			t.Fatalf("invalid name accepted: %v", err)
		}
	}
	for p := 0; p < 256; p++ {
		if p == 1 || p == 2 || p == 3 || p == 7 {
			continue
		}
		opts := base
		opts.Permissions = KeyPermissions(p)
		if _, token, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrInvalidArgument) || token != "" {
			t.Fatalf("invalid permission %d accepted: %v", p, err)
		}
	}
	for _, expiry := range []int64{-1, atomic.LoadInt64(clock) - 1, atomic.LoadInt64(clock)} {
		opts := base
		opts.ExpiresAtMs = expiry
		if _, token, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrInvalidArgument) || token != "" {
			t.Fatalf("invalid expiry accepted: %v", err)
		}
	}
	for _, limit := range []int{-1, 1001} {
		if _, err := e.ListAccessKeys(ctx, "", limit); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid limit accepted: %v", err)
		}
	}
	page, err := e.ListAccessKeys(ctx, "", 0)
	if err != nil || page.Keys == nil || len(page.Keys) != 0 || page.NextAfterID != "" {
		t.Fatalf("invalid operations changed storage or empty list is nil: %+v %v", page, err)
	}
	base.Name = strings.Repeat("é", 64) // Exactly 128 UTF-8 bytes is permitted.
	base.ExpiresAtMs = atomic.LoadInt64(clock) + 1
	key, token, err := e.CreateAccessKey(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := e.AuthenticateAccessKey(ctx, token); err != nil || got != key {
		t.Fatalf("valid until millisecond before expiry: %v", err)
	}
	advance(clock, time.Millisecond)
	if _, err := e.AuthenticateAccessKey(ctx, token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("exact expiry boundary accepted: %v", err)
	}
	for _, invalid := range []string{"", token[:len(token)-1], token + "0", "MQK_" + token[4:], strings.ToUpper(token), "mqk_" + strings.Repeat("g", 64), "mqk_" + strings.Repeat("0", 64), "legacy-static-token"} {
		if _, err := e.AuthenticateAccessKey(ctx, invalid); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("unknown/malformed token did not fail closed: %v", err)
		}
	}
}

func TestAccessKeyPagination(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	for i := 105; i > 0; i-- {
		if _, _, err := e.CreateAccessKey(ctx, accessKeyOptions(i)); err != nil {
			t.Fatal(err)
		}
	}
	first, err := e.ListAccessKeys(ctx, "", 0)
	if err != nil || len(first.Keys) != 100 || first.NextAfterID != accessKeyOptions(100).ID {
		t.Fatalf("default page = %+v %v", first, err)
	}
	var all []AccessKey
	cursor := ""
	for {
		page, err := e.ListAccessKeys(ctx, cursor, 13)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, page.Keys...)
		if page.NextAfterID == "" {
			break
		}
		if page.NextAfterID <= cursor || len(page.Keys) != 13 {
			t.Fatalf("cursor did not advance exactly one page: %+v", page)
		}
		cursor = page.NextAfterID
	}
	if len(all) != 105 {
		t.Fatalf("pagination lost/duplicated keys: %d", len(all))
	}
	for i, key := range all {
		if key.ID != accessKeyOptions(i+1).ID {
			t.Fatalf("unstable key order at %d: %+v", i, key)
		}
	}
	last, err := e.ListAccessKeys(ctx, all[len(all)-1].ID, 1)
	if err != nil || len(last.Keys) != 0 || last.Keys == nil || last.NextAfterID != "" {
		t.Fatalf("terminal page = %+v %v", last, err)
	}
}

func TestAccessKeyCreationOrderPagination(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "creation-order.db")
	e, clock := testEngineAt(t, path)
	base := atomic.LoadInt64(clock)
	var expected []AccessKey
	for i := 0; i < 61; i++ {
		id, err := authkey.GenerateID()
		if err != nil {
			t.Fatal(err)
		}
		// Multiple keys share every timestamp; their random IDs have no relation
		// to creation order and must break ties consistently in descending order.
		atomic.StoreInt64(clock, base+int64(i/3))
		opts := CreateAccessKeyOptions{ID: id, Name: "random ID", Permissions: KeySend}
		if i%2 == 0 {
			opts.ExpiresAtMs = base + 1000
		}
		key, _, err := e.CreateAccessKey(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		if i%4 == 0 {
			if err := e.RevokeAccessKey(ctx, key.ID); err != nil {
				t.Fatal(err)
			}
			key.RevokedAtMs = atomic.LoadInt64(clock)
		}
		expected = append(expected, key)
	}
	atomic.StoreInt64(clock, base+2000) // Expired and revoked rows remain in the list.
	sort.Slice(expected, func(i, j int) bool {
		if expected[i].CreatedAtMs != expected[j].CreatedAtMs {
			return expected[i].CreatedAtMs > expected[j].CreatedAtMs
		}
		return expected[i].ID > expected[j].ID
	})
	first, err := e.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, Limit: 7})
	if err != nil || !reflect.DeepEqual(first.Keys, expected[:7]) || first.NextAfterID != expected[6].ID {
		t.Fatalf("newest first page differs: %+v err=%v", first, err)
	}
	// Insert at the head between pages. Offset pagination would duplicate an old
	// row; a keyset boundary must continue the original sequence without shifts.
	inserted := make(chan error, 1)
	go func() {
		_, _, err := e.CreateAccessKey(ctx, accessKeyOptions(0))
		inserted <- err
	}()
	if err := <-inserted; err != nil {
		t.Fatal(err)
	}
	if err := e.RevokeAccessKey(ctx, first.NextAfterID); err != nil {
		t.Fatal(err)
	}
	var got []AccessKey
	got = append(got, first.Keys...)
	for cursor := first.NextAfterID; cursor != ""; {
		page, err := e.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, AfterID: cursor, Limit: 7})
		if err != nil {
			t.Fatal(err)
		}
		if page.NextAfterID == cursor || page.NextAfterID != "" && (len(page.Keys) != 7 || page.NextAfterID != page.Keys[6].ID) {
			t.Fatalf("cursor failed to progress: %+v", page)
		}
		got = append(got, page.Keys...)
		if len(got) > len(expected) {
			t.Fatal("descending pagination repeated rows or included the newer head")
		}
		cursor = page.NextAfterID
	}
	if len(got) != len(expected) {
		t.Fatalf("descending pagination omitted rows: %d != %d", len(got), len(expected))
	}
	for i := range expected {
		if got[i].ID != expected[i].ID || got[i].CreatedAtMs != expected[i].CreatedAtMs {
			t.Fatalf("global creation order differs at %d", i)
		}
	}
	last, err := e.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, AfterID: got[len(got)-1].ID, Limit: 7})
	if err != nil || len(last.Keys) != 0 || last.Keys == nil || last.NextAfterID != "" {
		t.Fatalf("descending final page = %+v %v", last, err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, AfterID: first.NextAfterID}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed cursor lookup = %v", err)
	}
	reopened, _ := testEngineAt(t, path)
	page, err := reopened.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, AfterID: first.NextAfterID, Limit: 7})
	if err != nil || !reflect.DeepEqual(page.Keys, expected[7:14]) {
		t.Fatalf("restart changed immutable boundary: %+v %v", page, err)
	}
	head, err := reopened.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, Limit: 1})
	if err != nil || len(head.Keys) != 1 || head.Keys[0].ID != accessKeyOptions(0).ID {
		t.Fatalf("new head not globally newest after restart: %+v %v", head, err)
	}
}

func TestAccessKeySortValidationAndIndex(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	if _, _, err := e.CreateAccessKey(ctx, accessKeyOptions(2)); err != nil {
		t.Fatal(err)
	}
	for _, opts := range []ListAccessKeysOptions{
		{Sort: "unknown"}, {Sort: "CREATED_DESC"}, {Sort: "created_desc "},
		{Sort: KeySortCreatedDesc, AfterID: "invalid"},
		{Sort: KeySortCreatedDesc, AfterID: accessKeyOptions(1).ID},
		{Sort: KeySortCreatedDesc, Limit: -1}, {Sort: KeySortCreatedDesc, Limit: 1001},
	} {
		if page, err := e.ListAccessKeysWithOptions(ctx, opts); !errors.Is(err, ErrInvalidArgument) || !reflect.DeepEqual(page, AccessKeyPage{}) {
			t.Fatalf("invalid sort/cursor accepted: %+v %v", opts, err)
		}
	}
	for _, order := range []string{"", KeySortIDAsc} {
		page, err := e.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: order, AfterID: accessKeyOptions(1).ID})
		if err != nil || len(page.Keys) != 1 || page.Keys[0].ID != accessKeyOptions(2).ID {
			t.Fatalf("ID predecessor recovery changed: %+v %v", page, err)
		}
	}
	for _, test := range []struct {
		query string
		args  []any
	}{
		{newestAccessKeysSQL, []any{101}},
		{olderAccessKeysSQL, []any{e.now(), accessKeyOptions(2).ID, 101}},
	} {
		var plan []string
		err := e.db.queryRows(ctx, "EXPLAIN QUERY PLAN "+test.query, func(rows *sql.Rows) error {
			for rows.Next() {
				var detail string
				if err := rows.Scan(new(int), new(int), new(int), &detail); err != nil {
					return err
				}
				plan = append(plan, detail)
			}
			return rows.Err()
		}, test.args...)
		if err != nil || len(plan) != 1 || !strings.Contains(plan[0], "USING INDEX idx_access_keys_created") || strings.Contains(plan[0], "TEMP B-TREE") {
			t.Fatalf("newest-key query lost bounded index order: %v err=%v", plan, err)
		}
		if test.query == olderAccessKeysSQL && !strings.Contains(plan[0], "SEARCH access_keys") {
			t.Fatalf("keyset cursor must seek, not rescan earlier keys: %v", plan)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := e.ListAccessKeysWithOptions(cancelled, ListAccessKeysOptions{Sort: KeySortCreatedDesc, AfterID: accessKeyOptions(2).ID}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled cursor lookup = %v", err)
	}
	if _, err := e.db.exec(ctx, `DROP TABLE access_keys`); err != nil {
		t.Fatal(err)
	}
	for _, cursor := range []string{"", accessKeyOptions(2).ID} {
		if _, err := e.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc, AfterID: cursor}); err == nil || errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("creation-order DB failure was misclassified: %v", err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := e.db.validateAccessKeySchema(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("schema catalog error was hidden: %v", err)
	}
}

func TestAccessKeyCreationIndexUpgradeAndConflicts(t *testing.T) {
	ctx := context.Background()
	t.Run("table-only upgrade", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "keys.db")
		e, _ := testEngineAt(t, path)
		key, token, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.db.exec(ctx, `DROP INDEX idx_access_keys_created`); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, _ := testEngineAt(t, path)
		if got, err := reopened.AuthenticateAccessKey(ctx, token); err != nil || got != key {
			t.Fatalf("index addition changed the existing key: %+v %v", got, err)
		}
		page, err := reopened.ListAccessKeysWithOptions(ctx, ListAccessKeysOptions{Sort: KeySortCreatedDesc})
		if err != nil || !reflect.DeepEqual(page.Keys, []AccessKey{key}) {
			t.Fatalf("table-only upgrade did not retain key metadata: %+v %v", page, err)
		}
		var ddl string
		if err := reopened.db.queryRowScan(ctx, []any{&ddl}, `SELECT sql FROM sqlite_master WHERE name='idx_access_keys_created'`); err != nil || !strings.Contains(ddl, "created_at DESC, id DESC") {
			t.Fatalf("creation-order index was not added: %s %v", ddl, err)
		}
	})
	for name, statements := range map[string][]string{
		"table name":      {`CREATE TABLE idx_access_keys_created (business TEXT) STRICT`},
		"view name":       {`CREATE VIEW IDX_ACCESS_KEYS_CREATED AS SELECT 1 AS business`},
		"wrong columns":   {accessKeySchema, `CREATE INDEX idx_access_keys_created ON access_keys(name)`},
		"wrong direction": {accessKeySchema, `CREATE INDEX idx_access_keys_created ON access_keys(created_at ASC, id DESC)`},
		"partial":         {accessKeySchema, `CREATE INDEX idx_access_keys_created ON access_keys(created_at DESC, id DESC) WHERE revoked_at=0`},
		"wrong table":     {`CREATE TABLE business(created_at INTEGER, id TEXT) STRICT`, `CREATE INDEX idx_access_keys_created ON business(created_at DESC, id DESC)`},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "conflict.db")
			d, err := openDB(ctx, path, "", "")
			if err != nil {
				t.Fatal(err)
			}
			for _, stmt := range statements {
				if _, err := d.exec(ctx, stmt); err != nil {
					t.Fatal(err)
				}
			}
			if err := d.close(); err != nil {
				t.Fatal(err)
			}
			if eng, err := Open(ctx, Options{DB: path, DisableBackground: true}); !errors.Is(err, ErrSchemaVersionMismatch) || eng != nil {
				if eng != nil {
					_ = eng.Close()
				}
				t.Fatalf("conflicting index was silently adopted: %v", err)
			}
			d, err = openDB(ctx, path, "", "")
			if err != nil {
				t.Fatal(err)
			}
			defer d.close()
			var count int
			if err := d.queryRowScan(ctx, []any{&count}, `SELECT count(*) FROM sqlite_master WHERE name = 'queues'`); err != nil || count != 0 {
				t.Fatalf("index conflict applied DDL before refusal: %d %v", count, err)
			}
		})
	}
}

func TestAccessKeySchemaAdditiveCompatibility(t *testing.T) {
	// Access-key objects remain independently additive inside schema 7.
	var oldSchema []string
	for _, stmt := range schemaStmts {
		if stmt != accessKeySchema && stmt != accessKeyCreatedIndex {
			oldSchema = append(oldSchema, stmt)
		}
	}
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(oldSchema, "\n")))); got != "2b99d1faf9b9942fd015ad7e1dc3486300a9a4ff350485632e5b4e468dbf340d" || schemaVersion != "7" {
		t.Fatalf("schema without access-key objects changed: hash=%s token=%s", got, schemaVersion)
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.db")
	d, err := openDB(ctx, path, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range oldSchema {
		if _, err := d.exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.exec(ctx, `INSERT INTO meta VALUES ('schema_version','7')`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.exec(ctx, `INSERT INTO queues(name, created_at, updated_at) VALUES ('existing', 1, 1)`); err != nil {
		t.Fatal(err)
	}
	if err := d.close(); err != nil {
		t.Fatal(err)
	}
	e, _ := testEngineAt(t, path)
	if _, err := e.Stats(ctx, "existing"); err != nil {
		t.Fatalf("existing queue was lost: %v", err)
	}
	first, token, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
	if err != nil {
		t.Fatal(err)
	}
	_, revoked, err := e.CreateAccessKey(ctx, accessKeyOptions(2))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.RevokeAccessKey(ctx, accessKeyOptions(2).ID); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := testEngineAt(t, path)
	if got, err := reopened.AuthenticateAccessKey(ctx, token); err != nil || got != first {
		t.Fatalf("reopen lost key: %+v %v", got, err)
	}
	if _, err := reopened.AuthenticateAccessKey(ctx, revoked); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("reopen reactivated revoked key: %v", err)
	}
}

func TestAccessKeySchemaConflict(t *testing.T) {
	for _, ddl := range []string{
		`CREATE TABLE access_keys (business_data TEXT) STRICT`,
		`CREATE TABLE ACCESS_KEYS (business_data TEXT) STRICT`,
		`CREATE VIEW access_keys AS SELECT 1 AS id`,
		strings.Replace(accessKeySchema, " STRICT", "", 1),
		strings.Replace(accessKeySchema, " UNIQUE", "", 1),
		strings.Replace(accessKeySchema, "CHECK (permissions IN (1,2,3,7))", "", 1),
		strings.Replace(accessKeySchema, "BLOB NOT NULL", "TEXT NOT NULL", 1),
	} {
		t.Run(fmt.Sprintf("%x", sha256.Sum256([]byte(ddl)))[:12], func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "conflict.db")
			d, err := openDB(ctx, path, "", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := d.exec(ctx, ddl); err != nil {
				t.Fatal(err)
			}
			if err := d.close(); err != nil {
				t.Fatal(err)
			}
			if e, err := Open(ctx, Options{DB: path, DisableBackground: true}); !errors.Is(err, ErrSchemaVersionMismatch) || e != nil {
				if e != nil {
					_ = e.Close()
				}
				t.Fatalf("conflicting schema accepted: %v", err)
			}
			// Reopen proves Open's failure released the lock; no queue DDL was applied.
			d, err = openDB(ctx, path, "", "")
			if err != nil {
				t.Fatal(err)
			}
			defer d.close()
			var count int
			if err := d.queryRowScan(ctx, []any{&count}, `SELECT count(*) FROM sqlite_master WHERE name = 'queues'`); err != nil || count != 0 {
				t.Fatalf("conflict mutated original database: %d %v", count, err)
			}
		})
	}
}

func TestAccessKeyStorageConstraints(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	base := []any{accessKeyOptions(1).ID, "name", make([]byte, 32), 1, 100, 0, 0}
	for _, tc := range []struct {
		field int
		value any
	}{
		{0, nil}, {0, "bad"}, {0, strings.Repeat("A", 32)},
		{1, ""}, {1, strings.Repeat("a", 129)}, {1, nil},
		{2, []byte{1}}, {2, strings.Repeat("0", 32)}, {2, nil},
		{3, 0}, {3, 4}, {3, 5}, {3, 6}, {3, 8}, {3, nil},
		{4, -1}, {4, nil}, {5, -1}, {5, 99}, {5, 100}, {6, -1},
	} {
		args := append([]any(nil), base...)
		args[tc.field] = tc.value
		if _, err := e.db.exec(ctx, `INSERT INTO access_keys VALUES (?, ?, ?, ?, ?, ?, ?)`, args...); err == nil {
			t.Fatalf("constraint accepted field %d value %v", tc.field, tc.value)
		}
	}
	if _, err := e.db.exec(ctx, `INSERT INTO access_keys VALUES (?, ?, ?, ?, ?, ?, ?)`, base...); err != nil {
		t.Fatal(err)
	}
	base[0] = accessKeyOptions(2).ID
	if _, err := e.db.exec(ctx, `INSERT INTO access_keys VALUES (?, ?, ?, ?, ?, ?, ?)`, base...); err == nil {
		t.Fatal("duplicate token digest accepted")
	}
}

func TestAccessKeyConcurrencyAndClose(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	const workers = 24
	var wg sync.WaitGroup
	var successes atomic.Int64
	var token string
	var mu sync.Mutex
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, secret, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
			if err == nil {
				successes.Add(1)
				mu.Lock()
				token = secret
				mu.Unlock()
			} else if !errors.Is(err, ErrKeyConflict) || secret != "" {
				t.Errorf("competing creation: %v", err)
			}
		}()
	}
	wg.Wait()
	if successes.Load() != 1 {
		t.Fatalf("one ID produced %d keys", successes.Load())
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.AuthenticateAccessKey(ctx, token); err != nil && !errors.Is(err, ErrUnauthenticated) {
				t.Errorf("concurrent auth: %v", err)
			}
			if err := e.RevokeAccessKey(ctx, accessKeyOptions(1).ID); err != nil {
				t.Errorf("concurrent revoke: %v", err)
			}
			if _, err := e.AuthenticateAccessKey(ctx, token); !errors.Is(err, ErrUnauthenticated) {
				t.Errorf("post-revoke request authenticated: %v", err)
			}
		}()
	}
	wg.Wait()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	for _, op := range []func() error{
		func() error { _, _, err := e.CreateAccessKey(ctx, accessKeyOptions(2)); return err },
		func() error { _, err := e.ListAccessKeys(ctx, "", 1); return err },
		func() error { return e.RevokeAccessKey(ctx, accessKeyOptions(1).ID) },
		func() error { _, err := e.AuthenticateAccessKey(ctx, token); return err },
	} {
		if err := op(); !errors.Is(err, ErrClosed) {
			t.Fatalf("post-close access key operation: %v", err)
		}
	}
}

func TestAccessKeyCancellationAndFailures(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	_, token, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	for _, op := range []func() error{
		func() error { _, _, err := e.CreateAccessKey(cancelled, accessKeyOptions(2)); return err },
		func() error { _, err := e.ListAccessKeys(cancelled, "", 1); return err },
		func() error { return e.RevokeAccessKey(cancelled, accessKeyOptions(1).ID) },
		func() error { _, err := e.AuthenticateAccessKey(cancelled, token); return err },
	} {
		if err := op(); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled operation = %v", err)
		}
	}
	if page, err := e.ListAccessKeys(ctx, "", 0); err != nil || len(page.Keys) != 1 || page.Keys[0].RevokedAtMs != 0 {
		t.Fatalf("cancelled writes changed data: %+v %v", page, err)
	}
	atomic.StoreInt64(clock, 0)
	if err := e.RevokeAccessKey(ctx, accessKeyOptions(1).ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthenticateAccessKey(ctx, token); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("epoch-zero revoke must still revoke: %v", err)
	}
	if _, err := e.db.exec(ctx, `DROP TABLE access_keys`); err != nil {
		t.Fatal(err)
	}
	for _, op := range []func() error{
		func() error { _, _, err := e.CreateAccessKey(ctx, accessKeyOptions(2)); return err },
		func() error { _, err := e.ListAccessKeys(ctx, "", 1); return err },
		func() error { return e.RevokeAccessKey(ctx, accessKeyOptions(1).ID) },
		func() error { _, err := e.AuthenticateAccessKey(ctx, token); return err },
	} {
		if err := op(); err == nil || errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrNotFound) {
			t.Fatalf("database failure was hidden: %v", err)
		}
	}
}

func TestAccessKeyRemoteRetryAndUnknownOutcome(t *testing.T) {
	ctx := context.Background()
	t.Run("stable identity across retries", func(t *testing.T) {
		d, st := remoteDBFailingFirst(t, 2)
		e := &Engine{db: d, now: func() int64 { return 1000 }}
		key, token, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
		if err != nil || len(st.args) != 3 || !authkey.ValidToken(token) {
			t.Fatalf("retried creation: attempts=%d err=%v", len(st.args), err)
		}
		digest := sha256.Sum256([]byte(token))
		for _, args := range st.args {
			if args[0].Value != key.ID || !reflect.DeepEqual(args[5].Value, digest[:]) {
				t.Fatal("retry changed the key ID or secret digest")
			}
		}
	})
	t.Run("expiry rechecked after waiting", func(t *testing.T) {
		d, st := remoteDBFailingFirst(t, 1)
		tick := int64(1000)
		e := &Engine{db: d, now: func() int64 { tick++; return tick }}
		opts := accessKeyOptions(1)
		opts.ExpiresAtMs = 1003
		if _, token, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrInvalidArgument) || token != "" || len(st.args) != 1 {
			t.Fatalf("retry created an expired key: attempts=%d err=%v", len(st.args), err)
		}
	})
	for _, op := range []string{"create", "revoke"} {
		t.Run(op+" unknown acknowledgement", func(t *testing.T) {
			d, st := remoteDBFailingFirst(t, 0)
			e := &Engine{db: d, now: func() int64 { return 1000 }}
			var err error
			if op == "create" {
				st.commitErr = io.EOF
				var token string
				var key AccessKey
				key, token, err = e.CreateAccessKey(ctx, accessKeyOptions(1))
				if token != "" || key != (AccessKey{}) {
					t.Fatal("uncertain creation returned a secret or success metadata")
				}
			} else {
				st.execErr = io.EOF
				err = e.RevokeAccessKey(ctx, accessKeyOptions(1).ID)
			}
			if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, io.EOF) || len(st.args) != 1 {
				t.Fatalf("uncertain write was retried/misclassified: attempts=%d err=%v", len(st.args), err)
			}
		})
	}
}

func TestAccessKeyCloseWaitsForAdmittedAuthentication(t *testing.T) {
	ctx := context.Background()
	e, _ := testEngine(t)
	_, token, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	// Pause after admission and acquiring the one connection, before the query.
	afterConnAcquired = func() {
		once.Do(func() { close(entered); <-release })
	}
	t.Cleanup(func() { afterConnAcquired = nil })
	authenticated := make(chan error, 1)
	go func() { _, err := e.AuthenticateAccessKey(ctx, token); authenticated <- err }()
	<-entered
	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()
	awaitClosing(t, e)
	for _, op := range []func() error{
		func() error { _, _, err := e.CreateAccessKey(ctx, accessKeyOptions(2)); return err },
		func() error { _, err := e.ListAccessKeys(ctx, "", 1); return err },
		func() error { return e.RevokeAccessKey(ctx, accessKeyOptions(1).ID) },
		func() error { _, err := e.AuthenticateAccessKey(ctx, token); return err },
	} {
		if err := op(); !errors.Is(err, ErrClosed) {
			t.Errorf("new operation during Close should fail immediately: %v", err)
		}
	}
	select {
	case err := <-closed:
		t.Errorf("Close returned before the admitted query: %v", err)
	default:
	}
	close(release)
	if err := <-authenticated; err != nil {
		t.Fatalf("admitted query was torn down by Close: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestAccessKeyWaitCancellationAndExpiry(t *testing.T) {
	ctx := context.Background()
	e, clock := testEngine(t)
	_, token, err := e.CreateAccessKey(ctx, accessKeyOptions(1))
	if err != nil {
		t.Fatal(err)
	}
	// Reserve the only writer. Every queued operation must remain cancellable.
	conn, err := e.db.sql.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, op := range []func(context.Context) error{
		func(ctx context.Context) error { _, _, err := e.CreateAccessKey(ctx, accessKeyOptions(2)); return err },
		func(ctx context.Context) error { _, err := e.ListAccessKeys(ctx, "", 1); return err },
		func(ctx context.Context) error { return e.RevokeAccessKey(ctx, accessKeyOptions(1).ID) },
		func(ctx context.Context) error { _, err := e.AuthenticateAccessKey(ctx, token); return err },
	} {
		waiting, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
		err := op(waiting)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("queued access key operation ignored deadline: %v", err)
		}
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthenticateAccessKey(ctx, token); err != nil {
		t.Fatalf("cancelled revoke was applied or connection damaged: %v", err)
	}
	// Expiry must be rechecked after admission, including the local writer wait.
	opts := accessKeyOptions(2)
	opts.ExpiresAtMs = atomic.LoadInt64(clock) + 1
	afterBeginTx = func() { advance(clock, time.Millisecond) }
	t.Cleanup(func() { afterBeginTx = nil })
	if _, secret, err := e.CreateAccessKey(ctx, opts); !errors.Is(err, ErrInvalidArgument) || secret != "" {
		t.Fatalf("expired while waiting but still created: %v", err)
	}
}

func BenchmarkAccessKeyAuthentication(b *testing.B) {
	for _, count := range []int{1, 1000} {
		b.Run(fmt.Sprintf("file/keys=%d", count), func(b *testing.B) {
			ctx := context.Background()
			e, err := Open(ctx, Options{DB: filepath.Join(b.TempDir(), "keys.db"), DisableBackground: true})
			if err != nil {
				b.Fatal(err)
			}
			defer e.Close()
			var token string
			for i := 1; i <= count; i++ {
				_, token, err = e.CreateAccessKey(ctx, accessKeyOptions(i))
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := e.AuthenticateAccessKey(ctx, token); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// ─── Unified observation contract and failure isolation (MQLITE-124) ───────────

func TestObservabilitySnapshotAndCompatibility(t *testing.T) {
	e, clock := testEngine(t)
	ctx := context.Background()
	mustQueue(t, e, "q", QueueConfig{})
	mustQueue(t, e, "empty", QueueConfig{})
	if err := e.Subscribe(ctx, "topic", "subscription", nil); err != nil {
		t.Fatal(err)
	}
	// The schema deliberately still permits completed. It must remain part of Total.
	for _, state := range []string{"active", "locked", "scheduled", "deferred", "dead_lettered", "completed"} {
		if _, err := e.db.exec(ctx, `INSERT INTO messages(queue,state,enqueued_at,body) VALUES('q',?,?,?)`, state, *clock-1000, []byte{}); err != nil {
			t.Fatal(err)
		}
	}
	before := e.db.storage.snapshot(e.db.sql.Stats())
	s := e.Observability(ctx)
	if s.Collection.State != "available" || s.Collection.LastSuccessAtMs != *clock || s.SampledAtMs != *clock || s.ServerTimeMs != *clock || s.StartedAtMs != *clock || s.Backend != "local" {
		t.Fatalf("snapshot %+v", s)
	}
	if s.QueueCount != 2 || s.SubscriptionCount != 1 || len(s.Queues) != 3 || len(s.Messages) != 3*len(MessageEventNames()) {
		t.Fatalf("inventory %+v", s)
	}
	var q QueueObservation
	for _, row := range s.Queues {
		if row.Queue == "q" {
			q = row
		}
	}
	if q.Total != 6 || q.Unexpected != 1 || q.Active != 1 || q.Locked != 1 || q.Deferred != 1 || q.Scheduled != 1 || q.DeadLettered != 1 || q.OldestMessageAgeMs != 1000 {
		t.Fatalf("queue %+v", q)
	}
	legacy, err := e.Stats(ctx, "q")
	if err != nil || !reflect.DeepEqual(legacy, q.Metrics) {
		t.Fatalf("legacy %+v %v", legacy, err)
	}
	count := func(ops []StorageOperation) uint64 {
		var n uint64
		for _, o := range ops {
			if o.Operation == "read" {
				n += o.Duration.Count
			}
		}
		return n
	}
	if delta := count(s.Storage.Operations) - count(before.Operations); delta != 2 {
		t.Fatalf("snapshot did %d reads, want fixed probe+aggregate", delta)
	}
	if !s.Runtime.ReadAvailable || s.Runtime.PingSeconds < 0 || !s.Runtime.DBSizeAvailable || s.Runtime.DBSizeBytes <= 0 || s.Runtime.SchemaVersion != schemaVersion {
		t.Fatalf("runtime %+v", s.Runtime)
	}
	// Snapshot slices are copies, and one sampling failure cannot publish fake zero queues.
	s.Storage.Operations[0].Duration.BucketCounts[0] = 99999
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	failed := e.Observability(canceled)
	if failed.Queues != nil || failed.Collection.State != "unavailable" || failed.Collection.ErrorCode != "canceled" || failed.Collection.LastSuccessAtMs != *clock || failed.Runtime.ReadAvailable {
		t.Fatalf("failed %+v", failed)
	}
	if len(failed.Messages) != len(s.Messages) {
		t.Fatal("lost known zero counters on collection failure")
	}
	for _, op := range failed.Storage.Operations {
		for _, b := range op.Duration.BucketCounts {
			if b == 99999 {
				t.Fatal("snapshot aliases storage state")
			}
		}
	}
	status, queues, subscriptions := e.RuntimeStatus(ctx)
	if queues != 2 || subscriptions != 1 {
		t.Fatal("legacy runtime inventory diverged")
	}
	if status.ServerTimeMs != *clock {
		t.Fatalf("status lifecycle clock=%d, want %d", status.ServerTimeMs, *clock)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	closed := e.Observability(ctx)
	if closed.Collection.ErrorCode != "closed" || closed.Queues != nil || closed.Runtime.ReadAvailable || len(closed.Messages) != len(s.Messages) {
		t.Fatalf("closed %+v", closed)
	}
}

func TestObservabilityTransactionRetriesAndUnknownOutcome(t *testing.T) {
	for _, tc := range []struct {
		name          string
		failures      int
		commitErr     error
		want          uint64
		outcome, code string
		retries       uint64
	}{
		{"safe replay", 2, nil, 1, "ok", "", 2},
		{"exhausted", 6, nil, 0, "error", "busy", 5},
		{"unknown", 0, io.EOF, 0, "outcome_unknown", "outcome_unknown", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, state := remoteDBFailingFirst(t, tc.failures)
			state.commitErr = tc.commitErr
			e := &Engine{db: d}
			err := e.inTx(context.Background(), func(ctx context.Context, tx *txn) error { tx.record("q", "enqueued", 1); return nil })
			if tc.want == 1 && err != nil {
				t.Fatal(err)
			}
			if tc.want == 0 && err == nil {
				t.Fatal("missing injected failure")
			}
			if got := e.observation.events[eventKey{"q", "enqueued"}]; got != tc.want {
				t.Fatalf("committed effects=%d want%d", got, tc.want)
			}
			s := d.storage.snapshot(d.sql.Stats())
			ops := nonzeroStorageOperations(s)
			if len(ops) != 1 {
				t.Fatalf("ops %+v", ops)
			}
			op := ops[0]
			if op.Operation != "transaction" || op.Outcome != tc.outcome || op.ErrorCode != tc.code || op.Retries != tc.retries || op.Duration.Count != 1 {
				t.Fatalf("op %+v", op)
			}
		})
	}
}

func TestObservabilityStorageClassificationAndHistogram(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{nil, ""}, {sql.ErrNoRows, ""}, {context.Canceled, "canceled"}, {context.DeadlineExceeded, "canceled"}, {ErrClosed, "closed"},
		{errors.New("database is locked"), "busy"}, {io.EOF, "connection"}, {ErrOutcomeUnknown, "outcome_unknown"}, {ErrLockLost, "application"},
		{errors.New("SQLITE_FULL secret must not become label"), "full"}, {errors.New("SQLITE_CORRUPT"), "corrupt"}, {errors.New("SQLITE_IOERR"), "io"}, {errors.New("private DSN"), "other"},
	} {
		if got := storageErrorCode(tc.err); got != tc.code {
			t.Fatalf("code=%q want %q", got, tc.code)
		}
	}
	var h DurationHistogram
	h.observe(500 * time.Microsecond)
	h.observe(time.Second)
	h.observe(21 * time.Second)
	if h.Count != 3 || h.SumSeconds != 22.0005 || h.BucketCounts[0] != 1 || h.BucketCounts[len(h.BucketCounts)-1] != 2 {
		t.Fatalf("hist %+v", h)
	}
	e, _ := testEngine(t)
	if err := e.inTx(context.Background(), func(context.Context, *txn) error { return ErrInvalidArgument }); !errors.Is(err, ErrInvalidArgument) {
		t.Fatal(err)
	}
	found := false
	for _, op := range e.db.storage.snapshot(e.db.sql.Stats()).Operations {
		if op.Outcome == "rejected" && op.ErrorCode == "application" && op.Duration.Count == 1 {
			found = true
		}
	}
	if !found {
		t.Fatal("application rejection was classified as storage failure")
	}
}

func TestObservabilityMaintenanceFailuresAndFilterOutcomes(t *testing.T) {
	e, clock := testEngine(t)
	ctx := context.Background()
	e.RunMaintenanceOnce(ctx)
	s := e.Observability(ctx)
	if len(s.Maintenance) != len(MaintenanceTaskNames()) {
		t.Fatalf("maintenance=%d", len(s.Maintenance))
	}
	for _, m := range s.Maintenance {
		if m.Enabled || m.Runs != 1 || m.Failures != 0 || m.LastSuccessAtMs != *clock || m.Duration.Count != 1 {
			t.Fatalf("maintenance %+v", m)
		}
	}
	if _, err := e.db.exec(ctx, "DROP TABLE messages"); err != nil {
		t.Fatal(err)
	}
	advance(clock, time.Second)
	e.RunMaintenanceOnce(ctx)
	failed := e.Observability(ctx)
	for _, m := range failed.Maintenance {
		if m.Task == "locks" || m.Task == "scheduled" || m.Task == "ttl" || m.Task == "retention" {
			if m.Failures != 1 || m.Runs != 2 || m.LastSuccessAtMs == *clock {
				t.Fatalf("failure masked %+v", m)
			}
		}
	}
	// Filter failures are bounded attempt counters, separate from normal nonmatches.
	e2, _ := testEngine(t)
	bad := target{name: "sub", entry: &filterEntry{err: errors.New("private filter error")}}
	if e2.filterAccepts(bad, OutMessage{}, 0, 0) {
		t.Fatal("compile failure matched")
	}
	prog, err := compileFilter(`subject_parts[9] == "x"`)
	if err != nil {
		t.Fatal(err)
	}
	if e2.filterAccepts(target{name: "sub", entry: &filterEntry{prog: prog}}, OutMessage{Subject: "one"}, 0, 0) {
		t.Fatal("evaluation failure matched")
	}
	filters := e2.Observability(ctx).Filters
	if filters[0].Count != 1 || filters[1].Count != 1 {
		t.Fatalf("filter counters %+v", filters)
	}
}

// A database failure after part of a maintenance statement has executed must
// roll back all its message changes. The next pass must recover the same rows.
// This exercises the three tasks seen failing in the idle remote incident;
// it does not simulate a lost remote COMMIT acknowledgement (covered above).
func TestMaintenanceDatabaseFailurePreservesMessagesAndRecovers(t *testing.T) {
	for _, tc := range []struct {
		task, before, after, event string
	}{
		{"locks", "locked", "active", "lock_expired"},
		{"scheduled", "scheduled", "active", "activated"},
		{"ttl", "active", "dead_lettered", "dead_lettered"},
	} {
		t.Run(tc.task, func(t *testing.T) {
			e, clock := testEngine(t)
			ctx := context.Background()
			deadLetterOnExpire := true
			mustQueue(t, e, "q", QueueConfig{DeadLetterOnExpire: &deadLetterOnExpire})
			seqs, err := e.Send(ctx, "q", OutMessage{Body: []byte("first")}, OutMessage{Body: []byte("second")})
			if err != nil {
				t.Fatal(err)
			}
			expires := int64(0)
			if tc.task == "ttl" {
				expires = *clock - 1
			}
			if _, err := e.db.exec(ctx, `UPDATE messages SET state=?,locked_until=?,visible_at=?,expires_at=?`, tc.before, *clock-1, *clock-1, expires); err != nil {
				t.Fatal(err)
			}
			// Reject the second row, after SQLite has visited the first row.
			trigger := fmt.Sprintf(`CREATE TRIGGER fail_maintenance BEFORE UPDATE ON messages
				WHEN OLD.id=%d BEGIN SELECT RAISE(ABORT,'injected maintenance database failure'); END`, seqs[1])
			if _, err := e.db.exec(ctx, trigger); err != nil {
				t.Fatal(err)
			}
			pass := map[string]func(context.Context){"locks": e.reapLocks, "scheduled": e.activateScheduled, "ttl": e.expireTTL}[tc.task]
			checkMessages := func(state string) {
				t.Helper()
				var got []string
				err := e.db.queryRows(ctx, `SELECT id,state,body FROM messages ORDER BY id`, func(rows *sql.Rows) error {
					for rows.Next() {
						var id int64
						var s string
						var body []byte
						if err := rows.Scan(&id, &s, &body); err != nil {
							return err
						}
						got = append(got, fmt.Sprintf("%d:%s:%s", id, s, body))
					}
					return rows.Err()
				})
				want := []string{fmt.Sprintf("%d:%s:first", seqs[0], state), fmt.Sprintf("%d:%s:second", seqs[1], state)}
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("messages=%v want=%v err=%v", got, want, err)
				}
			}
			e.runMaintenance(ctx, tc.task, pass)
			checkMessages(tc.before)
			failed := e.observation.maintenance[tc.task]
			if failed.Diagnostics == nil || failed.Diagnostics.LastOutcome != "failed" || len(failed.Diagnostics.RecentFailures) == 0 || failed.Diagnostics.RecentFailures[0].Error.Category != "constraint" {
				t.Fatalf("missing concrete SQLite cause: %+v", failed.Diagnostics)
			}
			if failed.Failures != 1 || failed.LastSuccessAtMs != 0 || e.observation.events[eventKey{"q", tc.event}] != 0 {
				t.Fatalf("failed pass reported success: %+v", failed)
			}
			if _, err := e.db.exec(ctx, `DROP TRIGGER fail_maintenance`); err != nil {
				t.Fatal(err)
			}
			advance(clock, time.Second)
			e.runMaintenance(ctx, tc.task, pass)
			checkMessages(tc.after)
			recovered := e.observation.maintenance[tc.task]
			if recovered.Runs != 2 || recovered.Failures != 1 || recovered.LastSuccessAtMs != *clock || e.observation.events[eventKey{"q", tc.event}] != 2 {
				t.Fatalf("recovery or historical failure was lost: %+v", recovered)
			}
		})
	}
}

func TestObservabilityAuthenticationReasons(t *testing.T) {
	e, clock := testEngine(t)
	ctx := context.Background()
	opts := accessKeyOptions(500)
	opts.ExpiresAtMs = *clock + 1000
	key, secret, err := e.CreateAccessKey(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	check := func(token, want string, wantErr error) {
		t.Helper()
		_, reason, err := e.AuthenticateAccessKeyWithOutcome(ctx, token)
		if reason != want || !errors.Is(err, wantErr) {
			t.Fatalf("reason=%s error=%v", reason, err)
		}
		_, legacy := e.AuthenticateAccessKey(ctx, token)
		if !errors.Is(legacy, wantErr) {
			t.Fatalf("legacy error=%v", legacy)
		}
	}
	check("invalid", "invalid", ErrUnauthenticated)
	check("mqk_"+strings.Repeat("f", 64), "invalid", ErrUnauthenticated)
	check(secret, "success", nil)
	advance(clock, time.Second)
	check(secret, "expired", ErrUnauthenticated)
	if err := e.RevokeAccessKey(ctx, key.ID); err != nil {
		t.Fatal(err)
	}
	check(secret, "revoked", ErrUnauthenticated)
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	check(secret, "backend_error", ErrClosed)
}

func TestObservabilityAgeUsesPostReadClock(t *testing.T) {
	e, clock := testEngine(t)
	ctx := context.Background()
	mustQueue(t, e, "q", QueueConfig{})
	enqueuedAt := *clock
	if _, err := e.SendOne(ctx, "q", OutMessage{}); err != nil {
		t.Fatal(err)
	}
	afterConnAcquired = func() { advance(clock, time.Second) }
	t.Cleanup(func() { afterConnAcquired = nil })
	m, err := e.Stats(ctx, "q")
	if err != nil || m.OldestMessageAgeMs != 1000 {
		t.Fatalf("age=%d err=%v", m.OldestMessageAgeMs, err)
	}
	snapshot := e.Observability(ctx)
	if snapshot.SampledAtMs != enqueuedAt+2000 || snapshot.Queues[0].OldestMessageAgeMs != snapshot.SampledAtMs-enqueuedAt || *clock != snapshot.SampledAtMs+1000 {
		t.Fatalf("sampling clock mismatch sampled=%d clock=%d age=%d", snapshot.SampledAtMs, *clock, snapshot.Queues[0].OldestMessageAgeMs)
	}
}

func TestSubscriptionInventoriesSampleClockAfterConnectionAcquisition(t *testing.T) {
	e, clock := testEngine(t)
	ctx := context.Background()
	if err := e.SubscribeWithOptions(ctx, "topic", "sub", nil, SubscribeOptions{TTLMs: 1000}); err != nil {
		t.Fatal(err)
	}
	expires := *clock + 1000
	afterConnAcquired = func() { atomic.StoreInt64(clock, expires) }
	t.Cleanup(func() { afterConnAcquired = nil })

	subscriptions, err := e.ListSubscriptions(ctx)
	if err != nil || len(subscriptions) != 0 {
		t.Fatalf("post-acquisition expiry exposed subscriptions=%+v err=%v", subscriptions, err)
	}
	queues, err := e.ListQueues(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, queue := range queues {
		if queue.Name == "sub" {
			found = true
			if queue.State != "deleting" {
				t.Fatalf("post-acquisition expiry queue state=%q, want deleting", queue.State)
			}
		}
	}
	if !found {
		t.Fatal("ListQueues omitted logically deleting subscription")
	}
}

func TestObservabilityConcurrentSnapshots(t *testing.T) {
	e, _ := testEngine(t)
	ctx := context.Background()
	mustQueue(t, e, "q", QueueConfig{})
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := e.SendOne(ctx, "q", OutMessage{}); err != nil {
					errs <- err
					return
				}
				rows, err := e.Receive(ctx, "q", ReceiveOptions{})
				if err != nil {
					errs <- err
					return
				}
				for _, m := range rows {
					if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
						errs <- err
						return
					}
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	for {
		s := e.Observability(ctx)
		if s.Collection.State != "available" {
			t.Fatal(s.Collection)
		}
		for _, op := range s.Storage.Operations {
			var previous uint64
			for _, bucket := range op.Duration.BucketCounts {
				if bucket < previous || bucket > op.Duration.Count {
					t.Fatalf("incoherent histogram %+v", op.Duration)
				}
				previous = bucket
			}
		}
		select {
		case <-done:
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			requireEvents(t, e, "q", map[string]uint64{"enqueued": 80, "delivered": 80, "completed": 80})
			return
		default:
		}
	}
}

func TestObservabilityUserTransactionRejections(t *testing.T) {
	for _, tc := range []struct {
		name          string
		callback      func(*EngineTx) error
		outcome, code string
	}{
		{"business", func(*EngineTx) error { return errors.New("business rule") }, "rejected", "application"},
		{"business wrapped transport", func(*EngineTx) error { return fmt.Errorf("external dependency: %w", io.EOF) }, "rejected", "application"},
		{"canceled", func(*EngineTx) error { return context.Canceled }, "error", "canceled"},
		{"missing business row", func(tx *EngineTx) error {
			var value int
			return tx.tx.QueryRowContext(tx.Context(), "SELECT 1 WHERE 0").Scan(&value)
		}, "rejected", "application"},
		{"statement", func(tx *EngineTx) error {
			_, err := tx.tx.ExecContext(tx.Context(), "SELECT * FROM missing_table")
			return fmt.Errorf("enqueue failed: %w", err)
		}, "error", "other"},
		{"query", func(tx *EngineTx) error {
			_, err := tx.tx.QueryContext(tx.Context(), "SELECT * FROM missing_table")
			return err
		}, "error", "other"},
		{"scan", func(tx *EngineTx) error {
			var value int
			return tx.tx.QueryRowContext(tx.Context(), "SELECT * FROM missing_table").Scan(&value)
		}, "error", "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _ := testEngine(t)
			mustQueue(t, e, "q", QueueConfig{})
			e.db.storage.mu.Lock()
			e.db.storage.operations = nil
			e.db.storage.mu.Unlock()
			err := e.Tx(context.Background(), func(tx *EngineTx) error {
				if _, err := tx.SendOne("q", OutMessage{}); err != nil {
					return err
				}
				return tc.callback(tx)
			})
			if err == nil {
				t.Fatal("missing rejection")
			}
			ops := nonzeroStorageOperations(e.db.storage.snapshot(e.db.sql.Stats()))
			if len(ops) != 1 || ops[0].Outcome != tc.outcome || ops[0].ErrorCode != tc.code || ops[0].Duration.Count != 1 {
				t.Fatalf("operations %+v", ops)
			}
			requireEvents(t, e, "q", map[string]uint64{})
		})
	}
	t.Run("callback retry cannot mask unknown commit", func(t *testing.T) {
		d, state := remoteDBFailingFirst(t, 0)
		state.commitErr = io.EOF
		e := &Engine{db: d, now: func() int64 { return 1 }}
		calls := 0
		err := e.Tx(context.Background(), func(*EngineTx) error {
			calls++
			if calls == 1 {
				return io.EOF
			}
			return nil
		})
		if !errors.Is(err, ErrOutcomeUnknown) || calls != 2 {
			t.Fatalf("calls=%d error=%v", calls, err)
		}
		ops := nonzeroStorageOperations(d.storage.snapshot(d.sql.Stats()))
		if len(ops) != 1 || ops[0].Outcome != "outcome_unknown" || ops[0].Retries != 1 {
			t.Fatalf("operations %+v", ops)
		}
	})
}

func TestObservabilityMaintenanceInterrupted(t *testing.T) {
	e, clock := testEngine(t)
	e.runMaintenance(context.Background(), "locks", func(context.Context) {})
	lastSuccess := *clock
	advance(clock, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e.runMaintenance(ctx, "locks", func(context.Context) {})
	e.runMaintenance(context.Background(), "locks", func(ctx context.Context) { markMaintenanceFailure(ctx, ErrClosed) })
	for _, m := range e.Observability(context.Background()).Maintenance {
		if m.Task == "locks" && (m.Runs != 3 || m.Interrupted != 2 || m.Failures != 0 || m.LastSuccessAtMs != lastSuccess || m.Duration.Count != 3) {
			t.Fatalf("interruption counted as successful maintenance: %+v", m)
		}
	}
}

func TestObservabilityFreshStoreHasNoStorageErrors(t *testing.T) {
	for _, dsn := range []string{":memory:", filepath.Join(t.TempDir(), "fresh.db")} {
		for attempt := 0; attempt < 2; attempt++ {
			e, err := Open(context.Background(), Options{DB: dsn, DisableBackground: true})
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range e.Observability(context.Background()).Storage.Operations {
				if op.Duration.Count > 0 && (op.Outcome != "ok" || op.ErrorCode != "") {
					t.Errorf("normal fresh/reopen operation: %+v", op)
				}
			}
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func nonzeroStorageOperations(s StorageObservation) []StorageOperation {
	var out []StorageOperation
	for _, op := range s.Operations {
		if op.Duration.Count > 0 {
			out = append(out, op)
		}
	}
	return out
}

func TestObservabilityStorageStartsAtZeroForFirstFailure(t *testing.T) {
	var d db
	before := d.storage.snapshot(sql.DBStats{})
	if len(before.Operations) != 33 {
		t.Fatalf("finite tuple count=%d", len(before.Operations))
	}
	seen := map[storageKey]bool{}
	for _, op := range before.Operations {
		key := storageKey{op.Operation, op.Outcome, op.ErrorCode}
		if seen[key] || op.Duration.Count != 0 || op.Duration.SumSeconds != 0 || op.Retries != 0 || !reflect.DeepEqual(op.Duration, newDurationHistogram()) {
			t.Fatalf("invalid initial operation %+v", op)
		}
		seen[key] = true
	}
	for _, operation := range []string{"read", "write", "transaction"} {
		for _, pair := range [][2]string{{"ok", ""}, {"rejected", "application"}, {"outcome_unknown", "outcome_unknown"}, {"error", "canceled"}, {"error", "closed"}, {"error", "busy"}, {"error", "connection"}, {"error", "full"}, {"error", "corrupt"}, {"error", "io"}, {"error", "other"}} {
			if !seen[storageKey{operation, pair[0], pair[1]}] {
				t.Fatalf("missing initial tuple %s %v", operation, pair)
			}
		}
	}
	_, attempt := startStorage(context.Background(), "transaction")
	d.finishStorage(attempt, ErrOutcomeUnknown)
	after := d.storage.snapshot(sql.DBStats{})
	if len(after.Operations) != len(before.Operations) {
		t.Fatal("first failure introduced a previously absent series")
	}
	var increments uint64
	for i, op := range after.Operations {
		prior := before.Operations[i]
		if op.Operation != prior.Operation || op.Outcome != prior.Outcome || op.ErrorCode != prior.ErrorCode {
			t.Fatal("tuple order changed")
		}
		increments += op.Duration.Count - prior.Duration.Count
		if op.Outcome == "outcome_unknown" && op.Operation == "transaction" && op.Duration.Count != 1 {
			t.Fatal("first unknown not observable from prior zero")
		}
	}
	if increments != 1 {
		t.Fatalf("increments=%d", increments)
	}
}

func TestObservabilityCollectionAggregatesBeforeInventoryJoin(t *testing.T) {
	e, _ := testEngine(t)
	for _, queue := range []*string{nil, func() *string { q := "q"; return &q }()} {
		query, args := queueSnapshotQuery(queue, 1_700_000_000_000)
		// FILTER keeps non-matching rows out of each state aggregate. Keep this
		// deterministic shape check in CI; wall-clock thresholds are too noisy
		// across its operating systems and Go versions.
		if got := strings.Count(query, "COUNT(*) FILTER (WHERE state="); got != 5 ||
			!strings.Contains(query, "MIN(enqueued_at) FILTER (WHERE state IN ('active','locked'))") {
			t.Fatalf("observation query lost selective aggregates:\n%s", query)
		}
		var plan []string
		err := e.db.queryRows(context.Background(), "EXPLAIN QUERY PLAN "+query, func(rows *sql.Rows) error {
			for rows.Next() {
				var id, parent, unused int
				var detail string
				if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
					return err
				}
				plan = append(plan, detail)
			}
			return rows.Err()
		}, args...)
		if err != nil {
			t.Fatal(err)
		}
		joined := strings.Join(plan, "\n")
		messageReads := 0
		messageRead := -1
		for _, detail := range plan {
			if strings.Contains(detail, "messages") {
				messageReads++
				if messageRead < 0 {
					messageRead = strings.Index(joined, detail)
				}
			}
		}
		if !strings.Contains(joined, "MATERIALIZE m") || messageReads != 1 || messageRead < 0 ||
			messageRead > strings.Index(joined, "LEFT-JOIN") || strings.Contains(joined, "CORRELATED") {
			t.Fatalf("messages must be scanned once and aggregated before inventory join:\n%s", joined)
		}
	}
}

func TestDiagnosticClassificationAndPrivacy(t *testing.T) {
	for _, tc := range []struct {
		err      error
		category string
		status   int
	}{
		{fmt.Errorf("remote: %w", errors.New("error code 503: private provider message https://secret.example/?token=hidden")), "provider_unavailable", 503},
		{errors.New("remote: error code 503: private provider message https://secret.example/?token=hidden"), "unclassified", 0},
		{errors.New("error code 401: token=hidden"), "provider_auth", 401},
		{errors.New("error code 429: slow down"), "provider_rate_limit", 429},
		{errors.New("error code 400: private SQL"), "provider_http", 400},
		{&net.DNSError{Err: "private lookup", Name: "secret.example"}, "dns", 0},
		{x509.UnknownAuthorityError{}, "tls", 0},
		{netTimeout{}, "timeout", 0},
		{context.DeadlineExceeded, "timeout", 0},
		{&json.SyntaxError{Offset: 12}, "protocol", 0},
		{errors.New("SQLITE_CONSTRAINT private SQL"), "constraint", 0},
		{errors.New("SQLITE_READONLY"), "readonly", 0},
		{errors.New("no such table: private_table"), "schema", 0},
		{errors.New("SQLITE_FULL"), "full", 0},
		{errors.New("unknown private explanation mqk_hidden"), "unclassified", 0},
		{errors.Join(ErrOutcomeUnknown, errors.New("error code 503: unknown commit")), "outcome_unknown", 0},
		{fmt.Errorf("%w: error code 503: unknown commit", ErrOutcomeUnknown), "outcome_unknown", 0},
		{unknownRemoteWrite(errors.New("error code 503: unknown commit")), "outcome_unknown", 503},
	} {
		t.Run(tc.category+fmt.Sprint(tc.status), func(t *testing.T) {
			detail := describeError(tc.err, 123)
			if detail.Category != tc.category || detail.HTTPStatus != tc.status || detail.AtMs != 123 || len(detail.Fingerprint) != 24 || detail.Message == "" {
				t.Fatalf("detail=%+v", detail)
			}
			if again := describeError(tc.err, 456); again.Fingerprint != detail.Fingerprint {
				t.Fatal("fingerprint changed with time")
			}
			for _, secret := range []string{"private", "secret.example", "hidden", "private_table"} {
				// The generic unclassified description intentionally names the private log.
				if secret == "private" {
					continue
				}
				if strings.Contains(detail.Message, secret) {
					t.Fatalf("public detail leaked %q", secret)
				}
			}
		})
	}
	raw := errors.New("provider overloaded\nhttps://secret.example/?token=abc auth_token=topsecret mqk_hidden \x1b[31m " + strings.Repeat("\u754c", 2000))
	private := privateDiagnosticError(raw)
	for _, secret := range []string{"secret.example", "topsecret", "mqk_hidden", "\n", "\x1b"} {
		if strings.Contains(private, secret) {
			t.Fatalf("private log retained %q", secret)
		}
	}
	if !strings.Contains(private, "provider overloaded") || len(private) > 2060 || !utf8.ValidString(private) {
		t.Fatalf("invalid bounded private log (%d bytes)", len(private))
	}
}

func TestMaintenanceDiagnosticHistoryRecoveryAndLogCorrelation(t *testing.T) {
	e, clock := testEngine(t)
	var log bytes.Buffer
	e.log = slog.New(slog.NewJSONHandler(&log, nil))
	ctx := context.Background()
	failure := errors.New("error code 503: provider temporarily overloaded token=private-credential")
	for n := 0; n < 10; n++ {
		advance(clock, time.Second)
		e.runMaintenance(ctx, "locks", func(ctx context.Context) { e.maintenanceFailure(ctx, "reclaim_locks", failure) })
	}
	var captured MaintenanceDiagnostics
	for _, row := range e.Observability(ctx).Maintenance {
		if row.Task == "locks" {
			captured = *row.Diagnostics
		}
	}
	if captured.LastOutcome != "failed" || captured.ConsecutiveFailures != 10 || len(captured.RecentFailures) != 8 || captured.RecoveredAtMs != 0 {
		t.Fatalf("failed diagnostics=%+v", captured)
	}
	fingerprint := captured.RecentFailures[0].Error.Fingerprint
	if !strings.Contains(log.String(), fingerprint) || !strings.Contains(log.String(), "provider temporarily overloaded") || strings.Contains(log.String(), "private-credential") {
		t.Fatal("operator log lost useful correlation or leaked credential")
	}
	// Graceful interruption is neither a failure nor a recovery.
	e.runMaintenance(ctx, "locks", func(ctx context.Context) { e.maintenanceFailure(ctx, "list_affected_queues", context.Canceled) })
	row := e.observation.maintenance["locks"]
	if row.Failures != 10 || row.Interrupted != 1 || row.Diagnostics.LastOutcome != "interrupted" || row.Diagnostics.ConsecutiveFailures != 10 {
		t.Fatalf("interruption=%+v", row)
	}
	advance(clock, time.Second)
	e.runMaintenance(ctx, "locks", func(context.Context) {})
	recoveredAt := *clock
	advance(clock, time.Second)
	e.runMaintenance(ctx, "locks", func(context.Context) {})
	row = e.observation.maintenance["locks"]
	if row.Diagnostics.LastOutcome != "ok" || row.Diagnostics.ConsecutiveFailures != 0 || row.Diagnostics.RecoveredAtMs != recoveredAt || row.Failures != 10 || len(row.Diagnostics.RecentFailures) != 8 {
		t.Fatalf("recovery=%+v", row.Diagnostics)
	}
	if strings.Count(log.String(), `"msg":"maintenance.recovered"`) != 1 || strings.Count(log.String(), `"msg":"maintenance.failure"`) != 10 {
		t.Fatal("duplicate recovery or interruption mislabeled failure")
	}
	captured.RecentFailures[0].Stage = "mutated"
	if row.Diagnostics.RecentFailures[0].Stage != "reclaim_locks" || captured.LastOutcome != "failed" {
		t.Fatal("snapshot aliases mutable diagnostics")
	}
}

func TestStorageLastErrorKeepsCoarseCountersAndPrivateCause(t *testing.T) {
	e, _ := testEngine(t)
	var log bytes.Buffer
	e.db.log = slog.New(slog.NewJSONHandler(&log, nil))
	for _, status := range []int{401, 503} {
		_, attempt := startStorage(context.Background(), "read")
		e.db.finishStorage(attempt, fmt.Errorf("error code %d: specific upstream explanation", status))
	}
	snapshot := e.db.storage.snapshot(e.db.sql.Stats())
	var detail *ErrorDetail
	for _, row := range snapshot.Operations {
		if row.Operation == "read" && row.ErrorCode == "connection" {
			detail = row.LastError
			if row.Duration.Count != 2 || detail == nil || detail.Category != "provider_unavailable" || detail.HTTPStatus != 503 {
				t.Fatalf("error bucket=%+v", row)
			}
		}
	}
	if detail == nil || !strings.Contains(log.String(), detail.Fingerprint) || !strings.Contains(log.String(), "specific upstream explanation") {
		t.Fatal("missing operator log detail")
	}
	detail.Message = "mutated"
	for _, row := range e.db.storage.snapshot(e.db.sql.Stats()).Operations {
		if row.LastError != nil && row.LastError.Message == "mutated" {
			t.Fatal("storage snapshot aliases error detail")
		}
	}
}
func TestOpenExpiresBeforeCrashRecovery(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "expiry-recovery.db")
	var clock int64 = 1_700_000_000_000
	open := func() *Engine {
		e, err := Open(ctx, Options{
			DB: "file:" + path, Now: func() int64 { return atomic.LoadInt64(&clock) }, DisableBackground: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := open()
	if err := e.SubscribeWithOptions(ctx, "topic", "sub", nil, SubscribeOptions{TTLMs: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.exec(ctx, `WITH RECURSIVE n(i) AS (
		SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5000
	) INSERT INTO messages(queue,state,locked_until,lock_token,delivery_count,enqueued_at,body)
	  SELECT 'sub','locked',?,printf('token-%d',i),1,?,x'01' FROM n`, clock+30_000, clock); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	atomic.AddInt64(&clock, 1)
	e = open()
	defer e.Close()
	var locked, active int
	if err := e.db.queryRowScan(ctx, []any{&locked}, `SELECT COUNT(*) FROM messages WHERE queue='sub' AND state='locked'`); err != nil {
		t.Fatal(err)
	}
	if err := e.db.queryRowScan(ctx, []any{&active}, `SELECT COUNT(*) FROM messages WHERE queue='sub' AND state='active'`); err != nil {
		t.Fatal(err)
	}
	if locked == 0 || active != 0 {
		t.Fatalf("startup revived expired locks: locked=%d active=%d", locked, active)
	}
}

// closeWithHranaCommit holds one real HTTP COMMIT inside a registered background
// worker. The protocol fixture controls acknowledgement timing; it does not model
// provider durability. Real SQLite/WAL effects are covered by the diagnostic layer.
func closeWithHranaCommit(t *testing.T) (*Engine, *hranaTerminalFixture, context.Context, <-chan error, *atomic.Int64) {
	t.Helper()
	pool, fixture := newHranaTerminalFixture(t, "COMMIT", false)
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{db: &db{sql: pool, remote: true}, closed: make(chan struct{}), bgCancel: cancel,
		now: func() int64 { return 1_700_000_000_000 }, observation: observations{background: true}}
	t.Cleanup(func() { fixture.releaseOnce.Do(func() { close(fixture.release) }); _ = e.Close() })
	done := make(chan error, 1)
	callbacks := new(atomic.Int64)
	e.bgWG.Add(1)
	go func() {
		defer e.bgWG.Done()
		e.runMaintenance(ctx, "scheduled", func(ctx context.Context) {
			err := e.inTx(ctx, func(ctx context.Context, tx *txn) error {
				callbacks.Add(1)
				_, err := tx.ExecContext(ctx, "UPDATE messages SET state='active'")
				return err
			})
			if err != nil {
				e.maintenanceFailure(ctx, "activate_scheduled", err)
			}
			done <- err
		})
	}()
	select {
	case <-fixture.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("background COMMIT did not enter HTTP")
	}
	return e, fixture, ctx, done, callbacks
}

func TestCloseAllowsAdmittedBackgroundCommitToAcknowledge(t *testing.T) {
	e, fixture, bgctx, operation, callbacks := closeWithHranaCommit(t)
	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()
	awaitClosing(t, e)
	if _, err := e.db.exec(context.Background(), "SELECT 1"); !errors.Is(err, ErrClosed) {
		t.Errorf("new remote operation during drain = %v, want ErrClosed", err)
	}
	// The one-second acknowledgement is intentionally inside the fixed five-second
	// opportunity. Close must not cancel an admitted COMMIT before this response.
	release := time.AfterFunc(time.Second, func() { fixture.releaseOnce.Do(func() { close(fixture.release) }) })
	defer release.Stop()
	select {
	case <-bgctx.Done():
		t.Error("Close canceled background COMMIT before its drain opportunity")
	case <-time.After(100 * time.Millisecond):
	}
	select {
	case err := <-operation:
		if err != nil {
			t.Errorf("acknowledged background COMMIT = %v, want success", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("acknowledged operation did not join")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not join after acknowledgement")
	}
	if bgctx.Err() == nil {
		t.Error("Close did not stop background workers after the drain")
	}
	if callbacks.Load() != 1 || fixture.count("COMMIT") != 1 {
		t.Error("commit callback or request was replayed")
	}
	m := e.observation.maintenance["scheduled"]
	if m.Failures != 0 || m.Diagnostics.ConsecutiveFailures != 0 {
		t.Errorf("healthy drained maintenance failed: %+v", m)
	}
}

func TestCloseDrainGraceStillCancelsUnacknowledgedBackgroundCommit(t *testing.T) {
	e, fixture, _, operation, callbacks := closeWithHranaCommit(t)
	started := time.Now()
	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()
	awaitClosing(t, e)
	select {
	case err := <-operation:
		if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("unacknowledged COMMIT = %v, want only ErrOutcomeUnknown", err)
		}
	case <-time.After(9 * time.Second):
		t.Fatal("stalled COMMIT did not honor background cancellation")
	}
	if elapsed := time.Since(started); elapsed < 5*time.Second {
		t.Errorf("background canceled after %v, before five-second drain grace", elapsed)
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close or its admission waiter did not join")
	}
	select {
	case <-fixture.finished:
	case <-time.After(time.Second):
		t.Error("canceled HTTP request did not join")
	}
	if callbacks.Load() != 1 || fixture.count("COMMIT") != 1 {
		t.Error("ambiguous commit was replayed")
	}
	m := e.observation.maintenance["scheduled"]
	if m.Failures != 1 || m.Interrupted != 0 || m.Diagnostics.LastOutcome != "failed" || m.Diagnostics.ConsecutiveFailures != 1 {
		t.Errorf("unconfirmed commit was hidden as a shutdown interruption: %+v", m)
	}
}

func TestCloseDrainClosesAdmissionAndWakesWaitersBeforeJoiningForeground(t *testing.T) {
	e, err := Open(context.Background(), Options{DB: "file:" + filepath.Join(t.TempDir(), "mq.db"), DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	mustQueue(t, e, "q", QueueConfig{})
	bgctx, cancel := context.WithCancel(context.Background())
	e.bgCancel = cancel
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }); _ = e.Close() })
	received := make(chan error, 1)
	go func() {
		_, err := e.Receive(context.Background(), "q", ReceiveOptions{MaxMessages: 1, WaitMs: 20000})
		received <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		e.note.mu.Lock()
		waiter := e.note.chans["q"]
		parked := waiter != nil && waiter.waiters > 0
		e.note.mu.Unlock()
		if parked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("long-poll did not subscribe")
		}
		time.Sleep(time.Millisecond)
	}
	entered := make(chan struct{})
	foreground := make(chan error, 1)
	go func() {
		foreground <- e.inTx(context.Background(), func(context.Context, *txn) error { close(entered); <-release; return nil })
	}()
	<-entered
	closed := make(chan error, 1)
	go func() { closed <- e.Close() }()
	awaitClosing(t, e)
	for _, operation := range []func() error{
		func() error {
			_, err := e.SendOne(context.Background(), "q", OutMessage{Body: []byte("refused")})
			return err
		},
		func() error {
			_, err := e.Receive(context.Background(), "q", ReceiveOptions{MaxMessages: 1})
			return err
		},
	} {
		if err := operation(); !errors.Is(err, ErrClosed) {
			t.Errorf("new operation during grace = %v", err)
		}
	}
	select {
	case err := <-received:
		if !errors.Is(err, ErrClosed) {
			t.Errorf("long-poll = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Error("long-poll slept through the drain grace")
	}
	select {
	case <-bgctx.Done():
	case <-time.After(8 * time.Second):
		t.Fatal("background grace did not expire")
	}
	select {
	case <-closed:
		t.Error("Close abandoned a still-running foreground callback at the background grace deadline")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-foreground:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("foreground did not join")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close/admission waiter did not join")
	}
}

// A before-execution SQLite rejection, unlike an arbitrary provider message.
type sqliteBusyEvidence struct{}

func (sqliteBusyEvidence) Error() string { return "database is locked" }
func (sqliteBusyEvidence) Code() int     { return 5 }

type terminalErrorRows struct{ err error }

func (terminalErrorRows) Columns() []string           { return []string{"value"} }
func (terminalErrorRows) Close() error                { return nil }
func (r terminalErrorRows) Next([]driver.Value) error { return r.err }

func TestHTTPHranaParseErrorDoesNotExposeAuthToken(t *testing.T) {
	const token = "must-not-appear-in-errors+42"
	for _, scheme := range []string{"libsql", "ws", "wss"} {
		_, err := openDB(context.Background(), scheme+"://test.invalid/%zz", token, "")
		if err == nil {
			t.Fatal("malformed remote URL unexpectedly opened")
		}
		for _, sensitive := range []string{token, url.QueryEscape(token), "authToken="} {
			if strings.Contains(err.Error(), sensitive) {
				t.Fatal("remote parse error exposed an injected credential")
			}
		}
		var parseError *url.Error
		var escapeError url.EscapeError
		if !errors.As(err, &parseError) || parseError.URL != "" || parseError.Op != "parse" || !errors.As(err, &escapeError) {
			t.Fatal("safe parse error did not retain its operation and underlying error type")
		}
	}
}

// A fragment can capture the injected token before the driver removes URL queries.
// The fake transport keeps the first-failure control entirely local.
type fragmentControlTransport struct{ calls int }

func (f *fragmentControlTransport) RoundTrip(*http.Request) (*http.Response, error) {
	f.calls++
	return nil, errors.New("synthetic connection failure")
}
func TestRemoteURLFragmentRejectedBeforeHTTP(t *testing.T) {
	oldClient := http.DefaultClient
	transport := &fragmentControlTransport{}
	http.DefaultClient = &http.Client{Transport: transport}
	defer func() { http.DefaultClient = oldClient }()
	const token = "synthetic-private-token-marker"
	for _, suffix := range []string{"#fragment", "#"} {
		_, err := openDB(context.Background(), "libsql://test.invalid/"+suffix, token, "")
		if err == nil || !strings.Contains(err.Error(), "fragment") || strings.Contains(err.Error(), token) || transport.calls != 0 {
			t.Fatal("fragment connection was not rejected before HTTP")
		}
	}
}

// A provider may preserve TEXT in storage while returning only its prefix before
// NUL. Message metadata must use the byte-preserving result path without changing
// stored data, NULLs, claim predicates, or the roster of an attempt replay.
func TestMessageMetadataTextRoundTrip(t *testing.T) {
	for _, remote := range []bool{false, true} {
		name := "local-wal"
		if remote {
			name = "truncating-hrana"
		}
		t.Run(name, func(t *testing.T) {
			dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "metadata.db"))
			if remote {
				fixture := newSQLiteHranaFixture(t)
				fixture.truncateText.Store(true)
				dsn = fixture.dsn
			}
			options := Options{DB: dsn, DisableBackground: true}
			e, err := Open(context.Background(), options)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			var absent, empty, value sql.NullString
			if err := e.db.sql.QueryRowContext(ctx, `SELECT CAST(NULL AS BLOB), CAST('' AS BLOB), CAST(? AS BLOB)`, "nul\x00\u65e5\u672c\u8a9e\"").Scan(&absent, &empty, &value); err != nil {
				t.Fatal(err)
			}
			if absent.Valid || !empty.Valid || empty.String != "" || !value.Valid || value.String != "nul\x00\u65e5\u672c\u8a9e\"" {
				t.Fatalf("BLOB projection changed NULL, empty or text bytes: %#v %#v %#v", absent, empty, value)
			}
			if err := e.CreateQueue(ctx, "metadata", QueueConfig{}); err != nil {
				t.Fatal(err)
			}
			values := []string{"", "\u65e5\u672c\u8a9e \"quoted\" \\ tail", "prefix\x00suffix", "\x00leading", "trailing\x00"}
			originals := make(map[int64]OutMessage)
			seqs := make([]int64, 0, len(values))
			for index, value := range values {
				message := OutMessage{Body: []byte{0, 1, 255}, MessageID: value, GroupID: value, CorrelationID: value, ReplyTo: value, Subject: value, ContentType: value, Properties: map[string]string{"nul": "\x00property", "quote": "\"\\\n"}}
				if index > 0 {
					message.GroupID += fmt.Sprint(index)
				}
				seq, err := e.SendOne(ctx, "metadata", message)
				if err != nil {
					t.Fatal(err)
				}
				seqs = append(seqs, seq)
				originals[seq] = message
			}
			// Reopen the same storage, so existing rows are read without any rewrite.
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			e, err = Open(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := e.Close(); err != nil {
					t.Error(err)
				}
			}()
			assertFields := func(seq int64, body []byte, group, id, correlation, reply, subject, content string, properties map[string]string) {
				t.Helper()
				want, ok := originals[seq]
				if !ok {
					t.Fatalf("unexpected sequence %d", seq)
				}
				got := OutMessage{Body: body, GroupID: group, MessageID: id, CorrelationID: correlation, ReplyTo: reply, Subject: subject, ContentType: content, Properties: properties}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("metadata changed for sequence %d: got %#v, want %#v", seq, got, want)
				}
			}
			assertMessage := func(m *Message) {
				t.Helper()
				assertFields(m.SeqNumber, m.Body, m.GroupID, m.MessageID, m.CorrelationID, m.ReplyTo, m.Subject, m.ContentType, m.Properties)
			}
			assertPeek := func(messages []*PeekedMessage) {
				t.Helper()
				if len(messages) != len(values) {
					t.Fatalf("peek count %d, want %d", len(messages), len(values))
				}
				for _, m := range messages {
					assertFields(m.SeqNumber, m.Body, m.GroupID, m.MessageID, m.CorrelationID, m.ReplyTo, m.Subject, m.ContentType, m.Properties)
				}
			}
			peeked, err := e.Peek(ctx, "metadata", PeekOptions{})
			if err != nil {
				t.Fatal(err)
			}
			assertPeek(peeked)
			deliveries, err := e.Receive(ctx, "metadata", ReceiveOptions{MaxMessages: len(values), AttemptID: "same-attempt"})
			if err != nil {
				t.Fatal(err)
			}
			if len(deliveries) != len(values) {
				t.Fatalf("receive count %d, want %d", len(deliveries), len(values))
			}
			for _, m := range deliveries {
				assertMessage(m)
			}
			replay, err := e.Receive(ctx, "metadata", ReceiveOptions{MaxMessages: 1, AttemptID: "same-attempt"})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(replay, deliveries) {
				t.Fatalf("attempt replay changed saved roster, metadata or lease: got %#v, want %#v", replay, deliveries)
			}
			for _, m := range deliveries {
				if err := e.Defer(ctx, "metadata", m.SeqNumber, m.LockToken); err != nil {
					t.Fatal(err)
				}
			}
			deferred, err := e.ReceiveDeferred(ctx, "metadata", seqs...)
			if err != nil {
				t.Fatal(err)
			}
			if len(deferred) != len(values) {
				t.Fatalf("deferred count %d, want %d", len(deferred), len(values))
			}
			for _, m := range deferred {
				assertMessage(m)
				if err := e.Reject(ctx, "metadata", m.SeqNumber, m.LockToken, "reason\x00suffix", "description\x00\u65e5\u672c\u8a9e"); err != nil {
					t.Fatal(err)
				}
			}
			dlq, err := e.Peek(ctx, "metadata", PeekOptions{State: StateDeadLettered})
			if err != nil {
				t.Fatal(err)
			}
			assertPeek(dlq)
			for _, m := range dlq {
				if m.DeadLetterReason != "reason\x00suffix" || m.DeadLetterDescription != "description\x00\u65e5\u672c\u8a9e" {
					t.Errorf("DLQ text changed: %#v", m)
				}
			}
			// Receive-and-delete stores a complete JSON response; replay must preserve it
			// after the underlying row has gone, with no lease in either response.
			message := originals[seqs[2]]
			seq, err := e.SendOne(ctx, "metadata", message)
			if err != nil {
				t.Fatal(err)
			}
			originals[seq] = message
			deleted, err := e.Receive(ctx, "metadata", ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete, AttemptID: "deleted-attempt"})
			if err != nil {
				t.Fatal(err)
			}
			if len(deleted) != 1 {
				t.Fatalf("deleted count %d", len(deleted))
			}
			assertMessage(deleted[0])
			if deleted[0].LockToken != "" || deleted[0].LockedUntilMs != 0 {
				t.Fatal("deleted response granted a lease")
			}
			replayDeleted, err := e.Receive(ctx, "metadata", ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete, AttemptID: "deleted-attempt"})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(replayDeleted, deleted) {
				t.Fatal("deleted attempt replay changed response")
			}
		})
	}
}

func TestHTTPHranaEmptyAcknowledgementDoesNotPanic(t *testing.T) {
	for _, body := range []string{`{}`, `{"results":[]}`} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			conn, err := libsqlcompat.OpenHTTP("libsql://" + strings.TrimPrefix(server.URL, "http://") + "?tls=0")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			defer func() {
				if value := recover(); value != nil {
					t.Fatalf("empty HTTP 200 acknowledgement panicked: %v", value)
				}
			}()
			_, err = conn.(driver.QueryerContext).QueryContext(context.Background(), "SELECT 1", nil)
			if err == nil {
				t.Fatal("empty HTTP 200 acknowledgement was accepted")
			}
		})
	}
}

func TestHTTPHranaCommittedMalformedAcknowledgementIsUnknown(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"malformed-json", `{`},
		{"empty-results", `{"results":[]}`},
		{"missing-statement", `{"results":[{"type":"ok","response":{"type":"execute","result":{}}}]}`},
		{"wrong-response-type", `{"results":[{"type":"ok","response":{"type":"close"}}]}`},
		{"negative-count", `{"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[],"affected_row_count":-1}}}]}`},
		{"null-row", `{"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[null],"affected_row_count":0}}}]}`},
		{"null-with-payload", `{"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[{"name":"v"}],"rows":[[{"type":"null","value":"forged payload"}]],"affected_row_count":0}}}]}`},
		{"invalid-last-insert-id", `{"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[],"rows":[],"affected_row_count":0,"last_insert_rowid":"invalid"}}}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testHTTPHranaCommittedInvalidAcknowledgement(t, tc.body)
		})
	}
}

func testHTTPHranaCommittedInvalidAcknowledgement(t *testing.T, acknowledgement string) {
	t.Helper()
	f := newSQLiteHranaFixture(t)
	var armed atomic.Bool
	var changed atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			http.Error(w, "fixture request read failed", http.StatusBadRequest)
			return
		}
		var pipeline struct {
			Requests []sqliteHranaRequest `json:"requests"`
		}
		if err := json.Unmarshal(body, &pipeline); err != nil {
			http.Error(w, "fixture request decode failed", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		recorded := httptest.NewRecorder()
		f.serveHTTP(recorded, r)
		commit := len(pipeline.Requests) == 1 && pipeline.Requests[0].Type == "execute" &&
			strings.EqualFold(strings.TrimSpace(pipeline.Requests[0].Stmt.SQL), "COMMIT")
		if commit && armed.CompareAndSwap(true, false) {
			changed.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, acknowledgement)
			return
		}
		for key, values := range recorded.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(recorded.Code)
		_, _ = w.Write(recorded.Body.Bytes())
	}))
	defer proxy.Close()
	f.dsn = "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0"
	e := f.openEngine(t, true)
	ctx := context.Background()
	if err := e.CreateQueue(ctx, "commit-ack", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot()
	armed.Store(true)
	// Use Engine.Tx so this test continues exercising an explicit interactive
	// COMMIT acknowledgement even though single-message Send now takes the 1-RTT
	// auto-commit fast path. Fast-send acknowledgement tampering is tested beside it.
	err := e.Tx(ctx, func(tx *EngineTx) error {
		_, err := tx.SendOne("commit-ack", OutMessage{Body: []byte("once")})
		return err
	})
	var rows int
	if readErr := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE queue=?`, "commit-ack").Scan(&rows); readErr != nil {
		t.Fatal(readErr)
	}
	after := f.snapshot()
	if changed.Load() != 1 || rows != 1 || after.MessageInserts-before.MessageInserts != 1 || after.Commits-before.Commits != 1 {
		t.Fatalf("committed acknowledgement control: changed=%d rows=%d inserts=%d commits=%d", changed.Load(), rows, after.MessageInserts-before.MessageInserts, after.Commits-before.Commits)
	}
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("committed malformed acknowledgement = %v; want ErrOutcomeUnknown", err)
	}
}

func TestHTTPHranaFastSendMalformedAcknowledgementIsUnknown(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	var armed atomic.Bool
	var changed atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			http.Error(w, "fixture request read failed", http.StatusBadRequest)
			return
		}
		var pipeline struct {
			Requests []sqliteHranaRequest `json:"requests"`
		}
		if err := json.Unmarshal(body, &pipeline); err != nil {
			http.Error(w, "fixture request decode failed", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		recorded := httptest.NewRecorder()
		f.serveHTTP(recorded, r)
		fastInsert := len(pipeline.Requests) == 1 && pipeline.Requests[0].Type == "execute" &&
			strings.Contains(strings.ToUpper(pipeline.Requests[0].Stmt.SQL), "INSERT INTO MESSAGES")
		if fastInsert && armed.CompareAndSwap(true, false) {
			changed.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{`)
			return
		}
		for key, values := range recorded.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(recorded.Code)
		_, _ = w.Write(recorded.Body.Bytes())
	}))
	defer proxy.Close()
	f.dsn = "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0"
	e := f.openEngine(t, true)
	ctx := context.Background()
	if err := e.CreateQueue(ctx, "fast-ack", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot()
	armed.Store(true)
	_, err := e.SendOne(ctx, "fast-ack", OutMessage{Body: []byte("once")})
	var rows int
	if readErr := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE queue=?`, "fast-ack").Scan(&rows); readErr != nil {
		t.Fatal(readErr)
	}
	after := f.snapshot()
	if changed.Load() != 1 || rows != 1 || after.MessageInserts-before.MessageInserts != 1 || after.Commits-before.Commits != 0 {
		t.Fatalf("fast send acknowledgement control: changed=%d rows=%d inserts=%d commits=%d", changed.Load(), rows, after.MessageInserts-before.MessageInserts, after.Commits-before.Commits)
	}
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("fast send malformed acknowledgement = %v; want ErrOutcomeUnknown", err)
	}
}

func TestHTTPHranaMalformedReadAcknowledgementIsNotUnknown(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		_, _ = io.Copy(io.Discard, r.Body)
		calls.Add(1)
		_, _ = io.WriteString(w, `{`)
	}))
	defer server.Close()
	d, err := openDB(context.Background(), "libsql://"+strings.TrimPrefix(server.URL, "http://")+"?tls=0", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	var value int64
	err = d.queryRowScan(context.Background(), []any{&value}, "SELECT 1")
	if err == nil || errors.Is(err, ErrOutcomeUnknown) || !libsqlcompat.IsInvalidAcknowledgement(err) || calls.Load() != 1 {
		t.Fatalf("read acknowledgement: error=%v calls=%d", err, calls.Load())
	}
}

type hranaAcknowledgementTransport func(*http.Request) (*http.Response, error)

func (f hranaAcknowledgementTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type hranaAcknowledgementReadFailure struct {
	io.ReadCloser
	err error
}

func (b hranaAcknowledgementReadFailure) Read([]byte) (int, error) { return 0, b.err }

type hranaAcknowledgementCloseNotice struct {
	io.ReadCloser
	once *sync.Once
	done chan struct{}
}

func (b hranaAcknowledgementCloseNotice) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { close(b.done) })
	return err
}

// Delegate the real HTTP request first. Only the response reader changes, after
// SQLite has performed the selected operation and returned its HTTP headers.
func failHTTPHranaAcknowledgementRead(t *testing.T, sql string, failure error) (*atomic.Int32, <-chan struct{}) {
	t.Helper()
	previous := http.DefaultClient
	client := *previous
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	var changed atomic.Int32
	var closed sync.Once
	cleanupClosed := make(chan struct{})
	client.Transport = hranaAcknowledgementTransport(func(request *http.Request) (*http.Response, error) {
		response, err := base.RoundTrip(request)
		if err != nil || request.GetBody == nil {
			return response, err
		}
		body, err := request.GetBody()
		if err != nil {
			_ = response.Body.Close()
			return nil, fmt.Errorf("test fixture could not inspect the request body: %w", err)
		}
		var pipeline struct {
			Requests []sqliteHranaRequest `json:"requests"`
		}
		decodeErr := json.NewDecoder(body).Decode(&pipeline)
		_ = body.Close()
		if decodeErr == nil && len(pipeline.Requests) == 1 && pipeline.Requests[0].Type == "close" {
			response.Body = hranaAcknowledgementCloseNotice{ReadCloser: response.Body, once: &closed, done: cleanupClosed}
		}
		matches := decodeErr == nil && len(pipeline.Requests) == 1 && pipeline.Requests[0].Type == "execute" &&
			strings.EqualFold(strings.TrimSpace(pipeline.Requests[0].Stmt.SQL), sql)
		if matches && changed.CompareAndSwap(0, 1) {
			response.Body = hranaAcknowledgementReadFailure{ReadCloser: response.Body, err: failure}
		}
		return response, nil
	})
	http.DefaultClient = &client
	t.Cleanup(func() { http.DefaultClient = previous })
	return &changed, cleanupClosed
}

func TestHTTPHranaCommittedBodyReadFailureIsUnknown(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx := context.Background()
	if err := e.CreateQueue(ctx, "commit-read-ack", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot()
	changed, cleanupClosed := failHTTPHranaAcknowledgementRead(t, "COMMIT", errors.New("fixture acknowledgement reader failed"))
	// Use Engine.Tx so this test continues exercising an explicit interactive
	// COMMIT body-read failure now that single-message Send takes the 1-RTT path.
	err := e.Tx(ctx, func(tx *EngineTx) error {
		_, err := tx.SendOne("commit-read-ack", OutMessage{Body: []byte("once")})
		return err
	})
	// The lost COMMIT baton is cleaned asynchronously. Before restoring the
	// process HTTP client, observe that worker's delegated response close.
	select {
	case <-cleanupClosed:
	case <-time.After(10 * time.Second):
		t.Fatal("detached cleanup did not finish its HTTP response")
	}
	var rows int
	if readErr := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE queue=?`, "commit-read-ack").Scan(&rows); readErr != nil {
		t.Fatal(readErr)
	}
	after := f.snapshot()
	if changed.Load() != 1 || rows != 1 || after.MessageInserts-before.MessageInserts != 1 || after.Commits-before.Commits != 1 {
		t.Fatalf("committed reader failure control: changed=%d rows=%d inserts=%d commits=%d", changed.Load(), rows, after.MessageInserts-before.MessageInserts, after.Commits-before.Commits)
	}
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("committed body read failure = %v; want ErrOutcomeUnknown", err)
	}
}

func TestHTTPHranaReadBodyFailurePreservesRetryClassification(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		failure   error
		retry     bool
	}{
		{"network", "SELECT 42", io.ErrUnexpectedEOF, true},
		{"other", "SELECT 43", errors.New("fixture acknowledgement reader failed"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSQLiteHranaFixture(t)
			e := f.openEngine(t, true)
			changed, _ := failHTTPHranaAcknowledgementRead(t, tc.sql, tc.failure)
			before := f.snapshot()
			var value int64
			err := e.db.queryRowScan(context.Background(), []any{&value}, tc.sql)
			attempts := f.snapshot().Requests - before.Requests
			if tc.retry {
				if err != nil || value != 42 || attempts != 2 {
					t.Fatalf("read network retry: error=%v value=%d attempts=%d", err, value, attempts)
				}
			} else if err == nil || !libsqlcompat.IsIncompleteAcknowledgement(err) || attempts != 1 {
				t.Fatalf("read non-network failure: error=%v attempts=%d", err, attempts)
			}
			if changed.Load() != 1 || errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("read response classification: error=%v changed=%d", err, changed.Load())
			}
		})
	}
}

func TestHTTPHranaPreResponseFailureKeepsIdentity(t *testing.T) {
	failure := errors.New("fixture transport did not receive response headers")
	previous := http.DefaultClient
	client := *previous
	var calls atomic.Int32
	client.Transport = hranaAcknowledgementTransport(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, failure
	})
	http.DefaultClient = &client
	t.Cleanup(func() { http.DefaultClient = previous })
	conn, err := libsqlcompat.OpenHTTP("libsql://fixture.invalid")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = conn.(driver.QueryerContext).QueryContext(context.Background(), "SELECT 1", nil)
	if !errors.Is(err, failure) || libsqlcompat.IsInvalidAcknowledgement(err) || calls.Load() != 1 {
		t.Fatalf("pre-response failure: error=%v calls=%d", err, calls.Load())
	}
}

func TestHTTPHranaIssuedRenewalMalformedAcknowledgementIsUnknown(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "renew", true: "renew-batch"}[batch], func(t *testing.T) {
			f := newSQLiteHranaFixture(t)
			var armed atomic.Bool
			var changed atomic.Int32
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if err != nil {
					http.Error(w, "fixture request read failed", http.StatusBadRequest)
					return
				}
				var pipeline struct {
					Requests []sqliteHranaRequest `json:"requests"`
				}
				if err := json.Unmarshal(body, &pipeline); err != nil {
					http.Error(w, "fixture request decode failed", http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				recorded := httptest.NewRecorder()
				f.serveHTTP(recorded, r)
				renewal := len(pipeline.Requests) == 1 && pipeline.Requests[0].Type == "execute" &&
					strings.HasPrefix(strings.ToUpper(strings.Join(strings.Fields(pipeline.Requests[0].Stmt.SQL), " ")), "UPDATE MESSAGES SET LOCKED_UNTIL=MAX")
				if renewal && armed.CompareAndSwap(true, false) {
					changed.Add(1)
					_, _ = io.WriteString(w, `{`)
					return
				}
				w.WriteHeader(recorded.Code)
				_, _ = w.Write(recorded.Body.Bytes())
			}))
			defer proxy.Close()
			f.dsn = "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0"
			e := f.openEngine(t, true)
			ctx := context.Background()
			if err := e.CreateQueue(ctx, "renew-ack", QueueConfig{}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "renew-ack", OutMessage{Body: []byte("once")}); err != nil {
				t.Fatal(err)
			}
			messages, err := e.Receive(ctx, "renew-ack", ReceiveOptions{})
			if err != nil || len(messages) != 1 {
				t.Fatalf("receive: %v", err)
			}
			message := messages[0]
			now := time.Now().Add(time.Second).UnixMilli()
			e.now = func() int64 { return now }
			armed.Store(true)
			if batch {
				_, err = e.RenewBatch(ctx, "renew-ack", []SettleItem{{SeqNumber: message.SeqNumber, LockToken: message.LockToken}})
			} else {
				err = e.Renew(ctx, "renew-ack", message.SeqNumber, message.LockToken)
			}
			var deadline int64
			if readErr := f.db.QueryRowContext(ctx, `SELECT locked_until FROM messages WHERE id=?`, message.SeqNumber).Scan(&deadline); readErr != nil {
				t.Fatal(readErr)
			}
			if !errors.Is(err, ErrOutcomeUnknown) || changed.Load() != 1 || deadline <= message.LockedUntilMs {
				t.Fatalf("renewal acknowledgement: error=%v changed=%d deadline=%d original=%d", err, changed.Load(), deadline, message.LockedUntilMs)
			}
		})
	}
}

// sqliteHranaFixture exercises the pinned HTTP driver against real SQLite SQL.
// It is a finite loopback protocol fixture, not a model of Turso scheduling,
// replication, durability or capacity. No credentials or external hosts are used.
type sqliteHranaFixture struct {
	db                    *sql.DB
	server                *httptest.Server
	dsn                   string
	delay                 atomic.Int64
	maxBatchResponseBytes atomic.Int64
	responseTooLargeHits  atomic.Int64
	failInsert            atomic.Bool
	truncateText          atomic.Bool
	mu                    sync.Mutex
	next                  int
	sessions              map[string]*sqliteHranaSession
	stats                 sqliteHranaStats
	insertHook            func()
}

type sqliteHranaSession struct {
	mu   sync.Mutex
	conn *sql.Conn
	inTx bool
}

type sqliteHranaStats struct {
	Requests, Statements, Begins, Commits, Rollbacks, MessageInserts, Batches, Busy int
	InteractiveBegins                                                               int
	ReadRequests, WriteRequests, ProbeRequests, MaxWriteOpsPerReq                   int
}

func sqliteHranaClassifyPipeline(reqs []sqliteHranaRequest) (isWrite, isProbe, hasInteractiveBegin bool, writeOps int) {
	classifySQL := func(sqlText string) (stmtWrite, stmtProbe, stmtBegin bool) {
		up := strings.ToUpper(strings.Join(strings.Fields(sqlText), " "))
		if up == "BEGIN" {
			return true, false, true
		}
		if strings.HasPrefix(up, "INSERT") || strings.HasPrefix(up, "UPDATE") ||
			strings.HasPrefix(up, "DELETE") || strings.HasPrefix(up, "COMMIT") ||
			strings.HasPrefix(up, "ROLLBACK") || strings.HasPrefix(up, "CREATE") ||
			strings.HasPrefix(up, "DROP") || strings.HasPrefix(up, "ALTER") ||
			strings.HasPrefix(up, "REPLACE") {
			return true, false, false
		}
		if strings.Contains(sqlText, "FROM queues q") && strings.Contains(sqlText, "m.state='active'") {
			return false, true, false
		}
		return false, false, false
	}
	for _, r := range reqs {
		switch r.Type {
		case "execute":
			w, p, b := classifySQL(r.Stmt.SQL)
			if w {
				isWrite = true
				writeOps++
			} else if p {
				isProbe = true
			}
			if b {
				hasInteractiveBegin = true
			}
		case "batch":
			batchWrite := false
			for _, st := range r.Batch.Steps {
				w, p, _ := classifySQL(st.Stmt.SQL)
				if w {
					batchWrite = true
				} else if p {
					isProbe = true
				}
			}
			if batchWrite {
				isWrite = true
				writeOps++
			}
		}
	}
	if isWrite {
		isProbe = false
	}
	return isWrite, isProbe, hasInteractiveBegin, writeOps
}

type sqliteHranaValue struct {
	Type   string  `json:"type"`
	Value  any     `json:"value,omitempty"`
	Base64 *string `json:"base64,omitempty"`
}

type sqliteHranaStatement struct {
	SQL       string             `json:"sql"`
	Args      []sqliteHranaValue `json:"args"`
	NamedArgs []struct {
		Name  string           `json:"name"`
		Value sqliteHranaValue `json:"value"`
	} `json:"named_args"`
	WantRows bool `json:"want_rows"`
}

type sqliteHranaCondition struct {
	Type  string                 `json:"type"`
	Step  int                    `json:"step"`
	Cond  *sqliteHranaCondition  `json:"cond"`
	Conds []sqliteHranaCondition `json:"conds"`
}

type sqliteHranaRequest struct {
	Type  string               `json:"type"`
	Stmt  sqliteHranaStatement `json:"stmt"`
	Batch struct {
		Steps []struct {
			Stmt      sqliteHranaStatement  `json:"stmt"`
			Condition *sqliteHranaCondition `json:"condition"`
		} `json:"steps"`
	} `json:"batch"`
}

func newSQLiteHranaFixture(t *testing.T) *sqliteHranaFixture {
	t.Helper()
	path := filepath.ToSlash(filepath.Join(t.TempDir(), "provider.db"))
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5)&_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)
	if _, err = db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	f := &sqliteHranaFixture{db: db, sessions: make(map[string]*sqliteHranaSession)}
	f.server = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	f.dsn = "libsql://" + strings.TrimPrefix(f.server.URL, "http://") + "?tls=0"
	t.Cleanup(func() {
		f.server.Close()
		f.mu.Lock()
		sessions := f.sessions
		f.sessions = make(map[string]*sqliteHranaSession)
		f.mu.Unlock()
		for _, session := range sessions {
			session.mu.Lock()
			if session.inTx {
				_, _ = session.conn.ExecContext(context.Background(), "ROLLBACK")
			}
			_ = session.conn.Close()
			session.mu.Unlock()
		}
		_ = db.Close()
	})
	return f
}

func (f *sqliteHranaFixture) openEngine(t *testing.T, disableBackground bool) *Engine {
	t.Helper()
	e, err := Open(context.Background(), Options{DB: f.dsn, DisableBackground: disableBackground,
		PreserveUnexpiredLeases: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e
}

type sqliteHranaBusyFailure struct{}

func (sqliteHranaBusyFailure) Error() string { return "database is locked (5)" }
func (sqliteHranaBusyFailure) Code() int     { return 5 }

func (f *sqliteHranaFixture) snapshot() sqliteHranaStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

func (f *sqliteHranaFixture) session(baton string) (string, *sqliteHranaSession, error) {
	f.mu.Lock()
	if baton != "" {
		session := f.sessions[baton]
		f.mu.Unlock()
		if session == nil {
			return "", nil, errors.New("unknown loopback session")
		}
		return baton, session, nil
	}
	f.next++
	baton = "fixture-" + strconv.Itoa(f.next)
	f.mu.Unlock()
	conn, err := f.db.Conn(context.Background())
	if err != nil {
		return "", nil, err
	}
	session := &sqliteHranaSession{conn: conn}
	f.mu.Lock()
	f.sessions[baton] = session
	f.mu.Unlock()
	return baton, session, nil
}

func (f *sqliteHranaFixture) retire(baton string, session *sqliteHranaSession) {
	f.mu.Lock()
	delete(f.sessions, baton)
	f.mu.Unlock()
	if session.inTx {
		_, _ = session.conn.ExecContext(context.Background(), "ROLLBACK")
		session.inTx = false
	}
	_ = session.conn.Close()
}

func (f *sqliteHranaFixture) serveHTTP(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	if r.Method != http.MethodPost || r.URL.Path != "/v2/pipeline" {
		http.NotFound(w, r)
		return
	}
	var pipeline struct {
		Baton    string               `json:"baton"`
		Requests []sqliteHranaRequest `json:"requests"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&pipeline) != nil || len(pipeline.Requests) == 0 {
		http.Error(w, "invalid loopback protocol request", http.StatusBadRequest)
		return
	}
	isWriteReq, isProbeReq, hasInteractiveBegin, writeOps := sqliteHranaClassifyPipeline(pipeline.Requests)
	f.mu.Lock()
	f.stats.Requests++
	if hasInteractiveBegin {
		f.stats.InteractiveBegins++
	}
	if isWriteReq {
		f.stats.WriteRequests++
		if writeOps > f.stats.MaxWriteOpsPerReq {
			f.stats.MaxWriteOpsPerReq = writeOps
		}
	} else {
		f.stats.ReadRequests++
		if isProbeReq {
			f.stats.ProbeRequests++
		}
	}
	f.mu.Unlock()
	if delay := time.Duration(f.delay.Load()); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}
	baton, session, err := f.session(pipeline.Baton)
	if err != nil {
		http.Error(w, "invalid loopback session", http.StatusBadRequest)
		return
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	results := make([]any, 0, len(pipeline.Requests))
	closed := false
	for _, request := range pipeline.Requests {
		switch request.Type {
		case "close":
			f.retire(baton, session)
			closed = true
			results = append(results, map[string]any{"type": "ok", "response": map[string]any{"type": "close"}})
		case "execute":
			result, err := f.execute(session, request.Stmt)
			if err != nil {
				results = append(results, map[string]any{"type": "error", "error": f.protocolError(err)})
			} else {
				maxResp := f.maxBatchResponseBytes.Load()
				tooLarge := false
				if maxResp > 0 && request.Stmt.WantRows {
					if enc, merr := json.Marshal(result); merr == nil && int64(len(enc)) > maxResp {
						tooLarge = true
					}
				}
				if tooLarge {
					f.responseTooLargeHits.Add(1)
					results = append(results, map[string]any{
						"type":  "error",
						"error": map[string]any{"message": "Response is too large", "code": "RESPONSE_TOO_LARGE"},
					})
				} else {
					results = append(results, map[string]any{"type": "ok", "response": map[string]any{"type": "execute", "result": result}})
				}
			}
		case "batch":
			f.mu.Lock()
			f.stats.Batches++
			f.mu.Unlock()
			stepResults := make([]any, len(request.Batch.Steps))
			stepErrors := make([]any, len(request.Batch.Steps))
			maxResp := f.maxBatchResponseBytes.Load()
			var batchRespBytes int64
			tooLarge := false
			for i, step := range request.Batch.Steps {
				if !sqliteHranaConditionOK(step.Condition, stepResults, stepErrors) {
					continue
				}
				result, err := f.execute(session, step.Stmt)
				if err != nil {
					stepErrors[i] = f.protocolError(err)
				} else {
					stepResults[i] = result
					if maxResp > 0 && step.Stmt.WantRows {
						if enc, merr := json.Marshal(result); merr == nil {
							batchRespBytes += int64(len(enc))
							if batchRespBytes > maxResp {
								tooLarge = true
								break
							}
						}
					}
				}
			}
			if tooLarge {
				f.responseTooLargeHits.Add(1)
				if session.inTx {
					_, _ = session.conn.ExecContext(context.Background(), "ROLLBACK")
					session.inTx = false
				}
				results = append(results, map[string]any{
					"type":  "error",
					"error": map[string]any{"message": "Response is too large", "code": "RESPONSE_TOO_LARGE"},
				})
			} else {
				results = append(results, map[string]any{"type": "ok", "response": map[string]any{"type": "batch", "result": map[string]any{"step_results": stepResults, "step_errors": stepErrors}}})
			}
		default:
			results = append(results, map[string]any{"type": "error", "error": map[string]any{"message": "unsupported loopback request", "code": "SQLITE_ERROR"}})
		}
	}
	if !closed && !session.inTx {
		f.retire(baton, session)
		closed = true
	}
	var responseBaton any
	if !closed {
		responseBaton = baton
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"baton": responseBaton, "base_url": nil, "results": results})
}

func sqliteHranaConditionOK(condition *sqliteHranaCondition, results, failures []any) bool {
	if condition == nil {
		return true
	}
	switch condition.Type {
	case "ok":
		return condition.Step >= 0 && condition.Step < len(results) && results[condition.Step] != nil
	case "error":
		return condition.Step >= 0 && condition.Step < len(failures) && failures[condition.Step] != nil
	case "not":
		return !sqliteHranaConditionOK(condition.Cond, results, failures)
	case "and":
		for i := range condition.Conds {
			if !sqliteHranaConditionOK(&condition.Conds[i], results, failures) {
				return false
			}
		}
		return true
	case "or":
		for i := range condition.Conds {
			if sqliteHranaConditionOK(&condition.Conds[i], results, failures) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (f *sqliteHranaFixture) protocolError(err error) map[string]any {
	code := "SQLITE_ERROR"
	var coded interface{ Code() int }
	if errors.As(err, &coded) {
		switch coded.Code() & 255 {
		case 5:
			code = "SQLITE_BUSY"
		case 19:
			code = "SQLITE_CONSTRAINT"
		}
	}
	if code == "SQLITE_BUSY" {
		f.mu.Lock()
		f.stats.Busy++
		f.mu.Unlock()
	}
	// SQLite messages here refer only to synthetic local test data.
	return map[string]any{"message": err.Error(), "code": code}
}

func (f *sqliteHranaFixture) execute(session *sqliteHranaSession, statement sqliteHranaStatement) (map[string]any, error) {
	args := make([]any, 0, len(statement.Args)+len(statement.NamedArgs))
	for _, value := range statement.Args {
		arg, err := sqliteHranaDecode(value)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	for _, value := range statement.NamedArgs {
		arg, err := sqliteHranaDecode(value.Value)
		if err != nil {
			return nil, err
		}
		args = append(args, sql.Named(value.Name, arg))
	}
	normalized := strings.ToUpper(strings.Join(strings.Fields(statement.SQL), " "))
	f.mu.Lock()
	f.stats.Statements++
	if normalized == "BEGIN" {
		f.stats.Begins++
	}
	if normalized == "COMMIT" {
		f.stats.Commits++
	}
	if normalized == "ROLLBACK" {
		f.stats.Rollbacks++
	}
	if strings.HasPrefix(normalized, "INSERT INTO MESSAGES ") {
		f.stats.MessageInserts++
	}
	hook := f.insertHook
	f.mu.Unlock()
	isMessageInsert := strings.HasPrefix(normalized, "INSERT INTO MESSAGES ")
	if isMessageInsert && f.failInsert.CompareAndSwap(true, false) {
		return nil, sqliteHranaBusyFailure{}
	}
	var columns []map[string]any
	values := make([][]sqliteHranaValue, 0)
	var affected int64
	var lastID int64
	if statement.WantRows {
		rows, err := session.conn.QueryContext(context.Background(), statement.SQL, args...)
		if err != nil {
			return nil, err
		}
		names, err := rows.Columns()
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		for _, name := range names {
			columns = append(columns, map[string]any{"name": name, "decltype": nil})
		}
		for rows.Next() {
			row := make([]any, len(names))
			destinations := make([]any, len(names))
			for i := range row {
				destinations[i] = &row[i]
			}
			if err := rows.Scan(destinations...); err != nil {
				_ = rows.Close()
				return nil, err
			}
			encoded := make([]sqliteHranaValue, len(row))
			for i, value := range row {
				// Model a provider that truncates ordinary TEXT results at NUL.
				// BLOB results retain their independent base64 transport.
				if text, ok := value.(string); ok && f.truncateText.Load() {
					if before, _, found := strings.Cut(text, "\x00"); found {
						value = before
					}
				}
				encoded[i], err = sqliteHranaEncode(value)
				if err != nil {
					_ = rows.Close()
					return nil, err
				}
			}
			values = append(values, encoded)
		}
		err = rows.Err()
		closeErr := rows.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
	} else {
		result, err := session.conn.ExecContext(context.Background(), statement.SQL, args...)
		if err != nil {
			return nil, err
		}
		affected, _ = result.RowsAffected()
		lastID, _ = result.LastInsertId()
	}
	if normalized == "BEGIN" {
		session.inTx = true
	}
	if normalized == "COMMIT" || normalized == "ROLLBACK" {
		session.inTx = false
	}
	if isMessageInsert && hook != nil {
		hook()
	}
	if columns == nil {
		columns = make([]map[string]any, 0)
	}
	return map[string]any{"cols": columns, "rows": values, "affected_row_count": affected, "last_insert_rowid": strconv.FormatInt(lastID, 10)}, nil
}

func sqliteHranaDecode(value sqliteHranaValue) (any, error) {
	switch value.Type {
	case "null":
		return nil, nil
	case "text":
		return value.Value, nil
	case "integer":
		s, ok := value.Value.(string)
		if !ok {
			return nil, errors.New("invalid integer fixture value")
		}
		return strconv.ParseInt(s, 10, 64)
	case "float":
		return value.Value, nil
	case "blob":
		if value.Base64 == nil {
			return nil, errors.New("missing fixture blob data")
		}
		return base64.RawStdEncoding.DecodeString(*value.Base64)
	default:
		return nil, fmt.Errorf("unsupported fixture value type %q", value.Type)
	}
}

func sqliteHranaEncode(value any) (sqliteHranaValue, error) {
	switch v := value.(type) {
	case nil:
		return sqliteHranaValue{Type: "null"}, nil
	case int64:
		return sqliteHranaValue{Type: "integer", Value: strconv.FormatInt(v, 10)}, nil
	case float64:
		return sqliteHranaValue{Type: "float", Value: v}, nil
	case string:
		return sqliteHranaValue{Type: "text", Value: v}, nil
	case []byte:
		encoded := base64.RawStdEncoding.EncodeToString(v)
		return sqliteHranaValue{Type: "blob", Base64: &encoded}, nil
	default:
		return sqliteHranaValue{}, fmt.Errorf("unsupported SQLite fixture value type %T", value)
	}
}

func TestProviderIssuedWriteKeepsOneDurableEffect(t *testing.T) {
	for _, operation := range []string{"commit", "exec", "exec-fresh", "renew-returning"} {
		for _, body := range []string{"", `{"error":"SQLITE_BUSY database is locked"}`, `{"error":{},"code":"SQLITE_BUSY","message":"database is locked"}`, `{"error":{},"code":"STREAM_EXPIRED","message":"database is locked"}`, `{"error":{},"message":"database is locked"}`, `{"error":{},"message":"gateway overload without SQL evidence"}`} {
			t.Run(fmt.Sprintf("%s/%d", operation, len(body)), func(t *testing.T) {
				f := newSQLiteHranaFixture(t)
				var armed atomic.Bool
				var injected, dispatches atomic.Int32
				proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					raw, er := io.ReadAll(r.Body)
					_ = r.Body.Close()
					if er != nil {
						t.Error(er)
						return
					}
					var p struct {
						Requests []sqliteHranaRequest `json:"requests"`
					}
					if er = json.Unmarshal(raw, &p); er != nil {
						t.Error(er)
						return
					}
					target := false
					for _, q := range p.Requests {
						text := strings.ToUpper(strings.TrimSpace(q.Stmt.SQL))
						switch operation {
						case "commit":
							target = target || text == "COMMIT"
						case "renew-returning":
							target = target || (strings.HasPrefix(text, "UPDATE MESSAGES") && strings.Contains(text, "RETURNING"))
						default:
							target = target || strings.HasPrefix(text, "UPDATE APP_COUNTER")
						}
					}
					if target {
						dispatches.Add(1)
					}
					r.Body = io.NopCloser(bytes.NewReader(raw))
					rr := httptest.NewRecorder()
					f.serveHTTP(rr, r)
					if target && armed.CompareAndSwap(true, false) {
						injected.Add(1)
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(503)
						_, _ = io.WriteString(w, body)
						return
					}
					for k, v := range rr.Header() {
						w.Header()[k] = v
					}
					w.WriteHeader(rr.Code)
					_, _ = w.Write(rr.Body.Bytes())
				}))
				defer proxy.Close()
				f.dsn = "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0"
				e := f.openEngine(t, true)
				ctx := context.Background()
				if _, er := f.db.Exec("CREATE TABLE app_counter(value INTEGER NOT NULL)"); er != nil {
					t.Fatal(er)
				}
				if _, er := f.db.Exec("INSERT INTO app_counter VALUES(0)"); er != nil {
					t.Fatal(er)
				}
				var message *Message
				if operation == "renew-returning" {
					if er := e.CreateQueue(ctx, "renew-proof", QueueConfig{}); er != nil {
						t.Fatal(er)
					}
					if _, er := e.Send(ctx, "renew-proof", OutMessage{Body: []byte("one")}); er != nil {
						t.Fatal(er)
					}
					ms, er := e.Receive(ctx, "renew-proof", ReceiveOptions{MaxMessages: 1})
					if er != nil || len(ms) != 1 {
						t.Fatalf("receive=%v err=%v", ms, er)
					}
					message = ms[0]
				}
				beforeStats := f.snapshot()
				dispatches.Store(0)
				callbacks := 0
				if body != "" {
					armed.Store(true)
				}
				var er error
				switch operation {
				case "commit":
					er = e.Tx(ctx, func(tx *EngineTx) error {
						callbacks++
						_, x := tx.SQL().ExecContext(tx.Context(), "UPDATE app_counter SET value=value+1")
						return x
					})
				case "exec":
					callbacks++
					_, er = e.db.exec(ctx, "UPDATE app_counter SET value=value+1")
				case "exec-fresh":
					_, er = e.db.execFresh(ctx, "UPDATE app_counter SET value=value+1", func() []any { callbacks++; return nil })
				case "renew-returning":
					callbacks++
					_, er = e.RenewBatch(ctx, "renew-proof", []SettleItem{{SeqNumber: message.SeqNumber, LockToken: message.LockToken}})
				}
				var effects int
				if x := f.db.QueryRow("SELECT value FROM app_counter").Scan(&effects); x != nil {
					t.Fatal(x)
				}
				if operation == "commit" && f.snapshot().Commits-beforeStats.Commits != 1 {
					t.Errorf("COMMIT count=%d, want exactly one", f.snapshot().Commits-beforeStats.Commits)
				}
				wantEffects := 1
				if operation == "renew-returning" {
					wantEffects = 0
				}
				if effects != wantEffects || dispatches.Load() != 1 || callbacks != 1 {
					t.Errorf("durable boundary: operation=%s callbacks=%d dispatches=%d effects=%d", operation, callbacks, dispatches.Load(), effects)
				}
				if body == "" {
					if er != nil || injected.Load() != 0 {
						t.Fatalf("healthy control err=%v injected=%d", er, injected.Load())
					}
				} else if !errors.Is(er, ErrOutcomeUnknown) || errors.Is(er, driver.ErrBadConn) || injected.Load() != 1 {
					t.Fatalf("issued write acknowledgement err=%v injected=%d; want Unknown without safe retry", er, injected.Load())
				}
			})
		}
	}
}

func TestProviderHTTPStatusRequiresOneExactLeaf(t *testing.T) {
	leaf := errors.New("error code 502: upstream forward failed")
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"leaf", leaf, 502},
		{"driver newline", fmt.Errorf("failed to execute SQL: UPDATE example\n%w", leaf), 502},
		{"SQL text only", errors.New("failed to execute SQL: SELECT 'error code 503: private SQL'"), 0},
		{"outer text only", fmt.Errorf("error code 503: %w", errors.New("logical SQL error")), 0},
		{"non-three-digit", errors.New("error code 5020: unrelated"), 0},
		{"joined", errors.Join(leaf, errors.New("another failure")), 0},
		{"joined singleton", errors.Join(leaf), 0},
		{"network wrapper", &net.OpError{Op: "read", Net: "tcp", Err: leaf}, 0},
		{"URL wrapper", &url.Error{Op: "Post", Err: leaf}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := remoteProviderHTTPStatus(tc.err); got != tc.status {
				t.Fatalf("status=%d, want %d", got, tc.status)
			}
			if (&db{remote: true}).retryableWrite(tc.err) {
				t.Fatal("HTTP/ambiguous explanation became safe write replay")
			}
		})
	}
	for _, status := range []int{408, 429, 499, 500, 502, 503, 599} {
		err := fmt.Errorf("failed to execute SQL:\n%w", fmt.Errorf("error code %d: SQLITE_BUSY no such table EOF", status))
		if !(&db{remote: true}).retryable(err) || (&db{remote: true}).retryableWrite(err) || isBusyErr(err) || storageErrorCode(err) != "connection" {
			t.Fatalf("HTTP %d body overrode retry boundaries", status)
		}
	}
	for _, status := range []int{400, 401, 403, 404, 409, 422} {
		err := fmt.Errorf("failed to execute SQL:\n%w", fmt.Errorf("error code %d: SQLITE_BUSY EOF", status))
		if (&db{remote: true}).retryable(err) || (&db{remote: true}).retryableWrite(err) || isConnErr(err) || isBusyErr(err) {
			t.Fatalf("nontransient HTTP %d was retried", status)
		}
	}
	unknown := unknownRemoteWrite(leaf)
	if !errors.Is(unknown, ErrOutcomeUnknown) || !errors.Is(unknown, leaf) || (&db{remote: true}).retryable(unknown) || (&db{remote: true}).retryableWrite(unknown) {
		t.Fatal("unknown outcome lost its cause or became replayable")
	}
	var statusError interface{ HTTPStatus() int }
	if !errors.As(unknown, &statusError) || statusError.HTTPStatus() != 502 {
		t.Fatal("unknown outcome lost provider HTTP status")
	}
	detail := describeError(fmt.Errorf("failed to execute SQL:\n%w", leaf), 1)
	if detail.HTTPStatus != 502 || detail.Category != "provider_unavailable" || strings.Contains(detail.Message, "upstream") {
		t.Fatalf("provider failure diagnostics=%+v", detail)
	}
	detail = describeError(unknown, 1)
	if detail.HTTPStatus != 502 || detail.Category != "outcome_unknown" {
		t.Fatalf("unknown provider diagnostics=%+v", detail)
	}
}

func TestQueryFreshWriteScanAndWaitingBoundaries(t *testing.T) {
	for _, stage := range []string{"write-scan", "write-rows", "read-scan"} {
		t.Run(stage, func(t *testing.T) {
			d, state := remoteDBFailingFirst(t, 0)
			calls := 0
			scan := func(*sql.Rows) error {
				calls++
				if calls == 1 {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			var err error
			if stage == "read-scan" {
				err = d.queryFresh(context.Background(), "SELECT value", func() []any { return nil }, scan)
			} else {
				if stage == "write-rows" {
					state.queryResultRows = terminalErrorRows{err: io.ErrUnexpectedEOF}
					scan = func(rows *sql.Rows) error {
						calls++
						for rows.Next() {
						}
						return nil
					}
				}
				err = d.queryFreshWrite(context.Background(), "UPDATE t SET x=? RETURNING x", func() []any { return []any{1} }, scan)
			}
			if stage == "read-scan" {
				if err != nil || calls != 2 || len(state.args) != 2 {
					t.Fatalf("read calls=%d queries=%d err=%v", calls, len(state.args), err)
				}
			} else if !errors.Is(err, ErrOutcomeUnknown) || calls != 1 || len(state.args) != 1 {
				t.Fatalf("write calls=%d queries=%d err=%v", calls, len(state.args), err)
			}
		})
	}
	d, state := remoteDBFailingFirst(t, 0)
	d.sql.SetMaxOpenConns(1)
	held, err := d.sql.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	built := false
	err = d.queryFreshWrite(ctx, "UPDATE t SET x=? RETURNING x", func() []any { built = true; return nil }, func(*sql.Rows) error { t.Fatal("scan ran while waiting for a pool lease"); return nil })
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) || built || len(state.args) != 0 {
		t.Fatalf("pre-dispatch err=%v built=%t queries=%d", err, built, len(state.args))
	}
}

// Cancel only after the provider actually executed the selected write. A caller
// cancellation at the pool/admission boundary is covered independently.
func TestProviderAppliedWriteCancellationIsUnknown(t *testing.T) {
	for _, operation := range []string{"exec", "exec-fresh", "renew-returning"} {
		t.Run(operation, func(t *testing.T) {
			f := newSQLiteHranaFixture(t)
			var armed atomic.Bool
			var dispatches atomic.Int32
			applied := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, er := io.ReadAll(r.Body)
				_ = r.Body.Close()
				if er != nil {
					return
				}
				var p struct {
					Requests []sqliteHranaRequest `json:"requests"`
				}
				if json.Unmarshal(raw, &p) != nil {
					return
				}
				target := false
				for _, q := range p.Requests {
					text := strings.ToUpper(strings.TrimSpace(q.Stmt.SQL))
					if operation == "renew-returning" {
						target = target || (strings.HasPrefix(text, "UPDATE MESSAGES") && strings.Contains(text, "RETURNING"))
					} else {
						target = target || strings.HasPrefix(text, "UPDATE APP_COUNTER")
					}
				}
				if target {
					dispatches.Add(1)
				}
				r.Body = io.NopCloser(bytes.NewReader(raw))
				rr := httptest.NewRecorder()
				f.serveHTTP(rr, r)
				if target && armed.CompareAndSwap(true, false) {
					close(applied)
					select {
					case <-r.Context().Done():
					case <-release:
					case <-time.After(3 * time.Second):
					}
					return
				}
				for k, v := range rr.Header() {
					w.Header()[k] = v
				}
				w.WriteHeader(rr.Code)
				_, _ = w.Write(rr.Body.Bytes())
			}))
			defer proxy.Close()
			f.dsn = "libsql://" + strings.TrimPrefix(proxy.URL, "http://") + "?tls=0"
			e := f.openEngine(t, true)
			ctx := context.Background()
			if _, er := f.db.Exec("CREATE TABLE app_counter(value INTEGER NOT NULL)"); er != nil {
				t.Fatal(er)
			}
			if _, er := f.db.Exec("INSERT INTO app_counter VALUES(0)"); er != nil {
				t.Fatal(er)
			}
			var message *Message
			if operation == "renew-returning" {
				if er := e.CreateQueue(ctx, "renew-cancel", QueueConfig{}); er != nil {
					t.Fatal(er)
				}
				if _, er := e.Send(ctx, "renew-cancel", OutMessage{Body: []byte("one")}); er != nil {
					t.Fatal(er)
				}
				ms, er := e.Receive(ctx, "renew-cancel", ReceiveOptions{MaxMessages: 1})
				if er != nil || len(ms) != 1 {
					t.Fatal(er)
				}
				message = ms[0]
			}
			dispatches.Store(0)
			armed.Store(true)
			caller, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				var er error
				switch operation {
				case "exec":
					_, er = e.db.exec(caller, "UPDATE app_counter SET value=value+1")
				case "exec-fresh":
					_, er = e.db.execFresh(caller, "UPDATE app_counter SET value=value+1", func() []any { return nil })
				case "renew-returning":
					_, er = e.RenewBatch(caller, "renew-cancel", []SettleItem{{SeqNumber: message.SeqNumber, LockToken: message.LockToken}})
				}
				done <- er
			}()
			select {
			case <-applied:
			case <-time.After(3 * time.Second):
				t.Fatal("provider did not apply")
			}
			cancel()
			select {
			case er := <-done:
				if !errors.Is(er, ErrOutcomeUnknown) || errors.Is(er, context.Canceled) || errors.Is(er, driver.ErrBadConn) {
					t.Fatalf("issued canceled write=%v", er)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("issued canceled write did not join")
			}
			var effects int
			if er := f.db.QueryRow("SELECT value FROM app_counter").Scan(&effects); er != nil {
				t.Fatal(er)
			}
			want := 1
			if operation == "renew-returning" {
				want = 0
			}
			if effects != want || dispatches.Load() != 1 {
				t.Fatalf("effects=%d requests=%d", effects, dispatches.Load())
			}
		})
	}
}

func TestConfirmedSQLBusyStillMakesProgress(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	defer e.Close()
	if _, err := f.db.Exec("CREATE TABLE app_busy(value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	owner, err := f.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Rollback()
	if _, err := owner.Exec("INSERT INTO app_busy VALUES(0)"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	released := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			if f.snapshot().Busy > 0 {
				released <- owner.Rollback()
				return
			}
			select {
			case <-ctx.Done():
				released <- ctx.Err()
				return
			case <-ticker.C:
			}
		}
	}()
	_, err = e.db.exec(ctx, "INSERT INTO app_busy VALUES(1)")
	if releaseErr := <-released; releaseErr != nil {
		t.Fatal(releaseErr)
	}
	var effects int
	if readErr := f.db.QueryRow("SELECT count(*) FROM app_busy WHERE value=1").Scan(&effects); readErr != nil {
		t.Fatal(readErr)
	}
	t.Logf("busy=%d effects=%d errorType=%T error=%v", f.snapshot().Busy, effects, err, err)
	if err != nil || effects != 1 || f.snapshot().Busy == 0 {
		t.Fatalf("confirmed pre-effect SQLite Busy lost progress: effects=%d err=%v", effects, err)
	}
}

type providerBusyWithoutText struct{}

func (providerBusyWithoutText) Error() string { return "structured statement rejection" }
func (providerBusyWithoutText) Code() int     { return 5 }

func TestTypedBusyRetriesDoNotDependOnProviderWording(t *testing.T) {
	err := fmt.Errorf("operation: %w", providerBusyWithoutText{})
	d := &db{remote: true}
	if !isBusyErr(err) || !d.retryable(err) || !d.retryableWrite(err) {
		t.Fatal("definite SQLite Busy code was lost when its message changed")
	}
	for _, cause := range []error{
		errors.Join(err, context.Canceled),
		&providerWriteOutcomeUnknown{cause: err},
	} {
		if isBusyErr(cause) || d.retryable(cause) || d.retryableWrite(cause) {
			t.Fatal("a typed Busy cause bypassed cancellation or write uncertainty")
		}
	}
}

func envN(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if x, err := strconv.Atoi(v); err == nil && x > 0 {
			return x
		}
	}
	return def
}

// TestMessageIntegrity is the no-loss + no-corruption sweep. It sends a contiguous
// sequence 1..N, each message carrying RANDOM body content plus that body's SHA-256
// in a property, then consumes concurrently with redelivery stress (some Abandons).
// It verifies two distinct guarantees:
//
//	(a) NO MESSAGE LOSS — every value 1..N is completed exactly once (no gap means
//	    nothing was dropped; >1 would mean a message was double-*completed*, which the
//	    delete-on-complete model forbids — at-least-once duplicates show up as extra
//	    *receives*, counted separately).
//	(b) NO CONTENT CORRUPTION — every received body still hashes to its property, so
//	    the body and its KV properties survived the round-trip through SQLite intact.
//
// N defaults to 10k (fast for CI under -race); set MQLITE_INTEGRITY_N=500000 for the
// large sweep the maintainer described.
func TestMessageIntegrity(t *testing.T) {
	// Default is modest so the test stays fast under CI's `-race`; set
	// MQLITE_INTEGRITY_N=500000 for the large sweep the maintainer described.
	n := envN("MQLITE_INTEGRITY_N", 1000)
	ctx := context.Background()
	e, err := Open(ctx, Options{DB: "file:" + filepath.Join(t.TempDir(), "mq.db"), DisableBackground: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	mustQueue(t, e, "q", QueueConfig{LockDurationMs: 600_000, MaxDeliveryCount: 1_000_000})

	// producer: enqueue the contiguous sequence 1..N in order, each with RANDOM body
	// content and that body's SHA-256 carried in a property.
	prng := rand.New(rand.NewSource(42))
	for i := 1; i <= n; i++ {
		body := make([]byte, 64+prng.Intn(192)) // random size 64..255
		_, _ = prng.Read(body)                  // random content (deterministic seed)
		sum := sha256.Sum256(body)
		if _, err := e.SendOne(ctx, "q", OutMessage{
			Body: body,
			Properties: map[string]string{
				"seq":    strconv.Itoa(i),
				"sha256": hex.EncodeToString(sum[:]),
			},
		}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	// drain concurrently with competing consumers + redelivery stress (some Abandons)
	const C = 4
	completedTimes := make([]int32, n+1) // [seq] -> times completed; must be exactly 1 for 1..n
	var completed, receives, corrupt int64
	var wg sync.WaitGroup
	for c := 0; c < C; c++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(seed*7919 + 1)))
			for atomic.LoadInt64(&completed) < int64(n) {
				msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 64, WaitMs: 0})
				if err != nil || len(msgs) == 0 {
					continue
				}
				for _, m := range msgs {
					atomic.AddInt64(&receives, 1)
					// (b) content integrity: the body must still hash to its property
					sum := sha256.Sum256(m.Body)
					ok := hex.EncodeToString(sum[:]) == m.Properties["sha256"]
					if !ok {
						atomic.AddInt64(&corrupt, 1)
					}
					// redelivery stress: abandon ~3% of healthy messages so they come
					// back (exercises at-least-once); always make progress otherwise.
					if ok && rng.Intn(100) < 3 {
						_ = e.Abandon(ctx, "q", m.SeqNumber, m.LockToken, 0)
						continue
					}
					seq, _ := strconv.Atoi(m.Properties["seq"])
					if e.Complete(ctx, "q", m.SeqNumber, m.LockToken) == nil && seq >= 1 && seq <= n {
						if atomic.AddInt32(&completedTimes[seq], 1) == 1 {
							atomic.AddInt64(&completed, 1)
						}
					}
				}
			}
		}(c)
	}
	wg.Wait()

	if c := atomic.LoadInt64(&corrupt); c > 0 {
		t.Fatalf("content corruption: %d message(s) whose body hash != stored property hash", c)
	}
	missing, dup := 0, 0
	for i := 1; i <= n; i++ {
		switch {
		case completedTimes[i] == 0:
			missing++
		case completedTimes[i] > 1:
			dup++
		}
	}
	if missing > 0 || dup > 0 {
		t.Fatalf("message loss: %d of %d missing, %d double-completed (total receives=%d)",
			missing, n, dup, atomic.LoadInt64(&receives))
	}
	rcv := atomic.LoadInt64(&receives)
	t.Logf("integrity OK: %d/%d delivered & content-verified, each completed exactly once; "+
		"total receives=%d (%.1f%% redelivered by at-least-once)",
		n, n, rcv, float64(rcv-int64(n))/float64(n)*100)
}

// ─── remote write admission, batching & renewal coalescing ────────────────────

func TestRemoteWriterFourTierPriorityAndFairness(t *testing.T) {
	var w remoteWriter
	ctx := context.Background()

	// Hold the initial permit so all four priority tiers queue cleanly.
	releaseHolder, err := w.acquire(ctx)
	if err != nil {
		t.Fatalf("acquire holder: %v", err)
	}

	type grant struct {
		tier string
		seq  int
	}
	order := make(chan grant, 64)
	startWaiter := func(tier string, seq int, wctx context.Context) {
		go func() {
			rel, err := w.acquire(wctx)
			if err != nil {
				t.Errorf("%s-%d acquire failed: %v", tier, seq, err)
				return
			}
			order <- grant{tier: tier, seq: seq}
			rel()
		}()
	}

	bgCtx := context.WithValue(ctx, maintenanceContextKey{}, &maintenanceAttempt{task: "test"})
	urgentCtx := leaseWriteContext(ctx)
	renewCtx := renewWriteContext(ctx)

	// Enqueue background first, then normal, then urgent, then renew — more than
	// each tier's burst cap so every tier's priority and anti-starvation cap run.
	for i := 0; i < 2; i++ {
		startWaiter("bg", i, bgCtx)
	}
	for i := 0; i < maxNormalWriteBurst+2; i++ {
		startWaiter("normal", i, ctx)
	}
	for i := 0; i < maxLeaseWriteBurst+1; i++ {
		startWaiter("urgent", i, urgentCtx)
	}
	for i := 0; i < maxLeaseWriteBurst+1; i++ {
		startWaiter("renew", i, renewCtx)
	}

	wantTotal := 2 + (maxNormalWriteBurst + 2) + (maxLeaseWriteBurst + 1) + (maxLeaseWriteBurst + 1)
	deadline := time.Now().Add(2 * time.Second)
	for {
		w.mu.Lock()
		queued := w.waiters
		w.mu.Unlock()
		if queued == wantTotal {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued waiters=%d, want %d", queued, wantTotal)
		}
		time.Sleep(time.Millisecond)
	}

	releaseHolder()

	got := make([]grant, 0, wantTotal)
	for len(got) < wantTotal {
		select {
		case g := <-order:
			got = append(got, g)
		case <-time.After(2 * time.Second):
			t.Fatalf("received only %d/%d grants", len(got), wantTotal)
		}
	}

	// First maxLeaseWriteBurst grants must be renew (bounded burst), followed by
	// an urgent grant (renew did not starve urgent).
	for i := 0; i < maxLeaseWriteBurst; i++ {
		if got[i].tier != "renew" {
			t.Fatalf("grant[%d]=%+v, want renew within burst", i, got[i])
		}
	}
	if got[maxLeaseWriteBurst].tier != "urgent" {
		t.Fatalf("grant[%d]=%+v, want urgent after renew burst cap", maxLeaseWriteBurst, got[maxLeaseWriteBurst])
	}

	// Every tier must have completed, and waiter accounting must return to 0.
	counts := map[string]int{}
	for _, g := range got {
		counts[g.tier]++
	}
	if counts["renew"] != maxLeaseWriteBurst+1 || counts["urgent"] != maxLeaseWriteBurst+1 ||
		counts["normal"] != maxNormalWriteBurst+2 || counts["bg"] != 2 {
		t.Fatalf("unexpected tier counts: %+v", counts)
	}
	w.mu.Lock()
	remaining := w.waiters
	held := w.held
	w.mu.Unlock()
	if remaining != 0 || held {
		t.Fatalf("writer state after drain: waiters=%d held=%v", remaining, held)
	}
}

func TestRemoteWriterBoundedQueueRejectsOverflow(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "q", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	// Warm qcache so overflow rejection tests remoteWriter admission directly
	// without issuing a cold route-lookup read first.
	if _, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1}); err != nil {
		t.Fatal(err)
	}
	e.db.writer.mu.Lock()
	e.db.writer.maxWaiters = 2
	e.db.writer.mu.Unlock()

	// Hold the writer permit directly inside a real transaction.
	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("q", OutMessage{Body: []byte("holder"), MessageID: "h"}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	// Queue exactly 2 non-coalesced transaction waiters to fill the bounded admission queue.
	w1Ctx, cancelW1 := context.WithCancel(ctx)
	defer cancelW1()
	w1Done := make(chan error, 1)
	w2Done := make(chan error, 1)
	go func() {
		w1Done <- e.Tx(w1Ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q", OutMessage{Body: []byte("w1"), MessageID: "w1"})
			return err
		})
	}()
	go func() {
		w2Done <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q", OutMessage{Body: []byte("w2"), MessageID: "w2"})
			return err
		})
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := e.db.writer.waiters
		e.db.writer.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("expected 2 queued waiters, got %d", n)
		}
		time.Sleep(time.Millisecond)
	}

	// Third concurrent writer must fail fast with ErrUnavailable and zero SQL.
	before := f.snapshot()
	seq, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("overflow"), MessageID: "w3"})
	after := f.snapshot()
	if seq != 0 || !errors.Is(err, ErrUnavailable) {
		close(release)
		t.Fatalf("overflow SendOne seq=%d err=%v, want ErrUnavailable", seq, err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		close(release)
		t.Fatalf("overflow rejection must not be ErrOutcomeUnknown: %v", err)
	}
	if after.Requests != before.Requests {
		close(release)
		t.Fatalf("overflow rejection issued %d remote requests, want 0", after.Requests-before.Requests)
	}

	// Cancel w1 while queued: waiter count drops to 1 and w1 leaves zero effects.
	cancelW1()
	if err := <-w1Done; !errors.Is(err, context.Canceled) {
		close(release)
		t.Fatalf("canceled queued waiter err=%v, want context.Canceled", err)
	}
	close(release)
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	if err := <-w2Done; err != nil {
		t.Fatalf("remaining queued waiter w2 failed: %v", err)
	}

	// Waiter accounting must be 0 and only holder + w2 should exist in the queue.
	e.db.writer.mu.Lock()
	left := e.db.writer.waiters
	e.db.writer.mu.Unlock()
	if left != 0 {
		t.Fatalf("waiters after drain=%d, want 0", left)
	}
	msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 10})
	if err != nil || len(msgs) != 2 {
		t.Fatalf("received %d messages (err=%v), want 2 (holder + w2)", len(msgs), err)
	}
}

func TestRemoteReadSnapshotsRemainAvailableDuringWrite(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "q", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := e.Subscribe(ctx, "topic", "sub", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("committed")}); err != nil {
		t.Fatal(err)
	}
	inserted, unblock := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(unblock) }) }
	defer release()
	f.mu.Lock()
	f.insertHook = func() { once.Do(func() { close(inserted); <-unblock }) }
	f.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		done <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q", OutMessage{Body: []byte("uncommitted")})
			return err
		})
	}()
	select {
	case <-inserted:
	case <-ctx.Done():
		t.Fatal("write did not reach message insert")
	}

	readCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	rows, err := e.Peek(readCtx, "q", PeekOptions{})
	if err != nil || len(rows) != 1 || string(rows[0].Body) != "committed" {
		t.Fatalf("Peek during held write: rows=%d err=%v", len(rows), err)
	}
	page, err := e.ListSubscriptionsWithOptions(readCtx, ListSubscriptionsOptions{})
	if err != nil || page.Total != 1 || len(page.Subscriptions) != 1 || page.Subscriptions[0].Name != "sub" {
		t.Fatalf("ListSubscriptions during held write: page=%+v err=%v", page, err)
	}

	select {
	case err := <-done:
		t.Fatalf("write completed before release: %v", err)
	default:
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRemoteBackoffJitterBounded(t *testing.T) {
	if got := remoteBackoffDelay(0); got != 0 {
		t.Fatalf("attempt 0 delay=%v, want 0", got)
	}
	for attempt := 1; attempt <= 6; attempt++ {
		wantMax := remoteBackoffBase << (attempt - 1)
		if wantMax > remoteBackoffCap {
			wantMax = remoteBackoffCap
		}
		wantMin := wantMax / 2
		for i := 0; i < 32; i++ {
			got := remoteBackoffDelay(attempt)
			if got < wantMin || got > wantMax {
				t.Fatalf("attempt %d delay=%v outside [%v, %v]", attempt, got, wantMin, wantMax)
			}
		}
	}
}

func TestRemoteDirectSendBatchSemantics(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "q", QueueConfig{DedupWindowMs: (10 * time.Minute).Milliseconds()}); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot()
	msgs := []OutMessage{
		{Body: []byte("a"), MessageID: "m1"},
		{Body: []byte("b"), MessageID: "m2"},
		{Body: []byte("a"), MessageID: "m1"},         // intra-batch duplicate -> same seq as m1
		{Body: []byte("different"), MessageID: "m2"}, // intra-batch conflict -> seq 0
		{Body: []byte("c"), MessageID: "m3"},
	}
	seqs, err := e.Send(ctx, "q", msgs...)
	if err != nil {
		t.Fatalf("batch Send failed: %v", err)
	}
	after := f.snapshot()
	if len(seqs) != 5 {
		t.Fatalf("seqs=%v, want 5 entries", seqs)
	}
	if seqs[0] <= 0 || seqs[1] <= 0 || seqs[2] != seqs[0] || seqs[3] != 0 || seqs[4] <= 0 {
		t.Fatalf("unexpected dedup/conflict batch seqs=%v", seqs)
	}
	// Legacy unbatched path would take 3*5+3=18 HTTP requests; batched path stays well below that.
	if reqs := after.Requests - before.Requests; reqs > 8 {
		t.Fatalf("batched direct send took %d HTTP requests, want <=8", reqs)
	}
	stats, err := e.Stats(ctx, "q")
	if err != nil || stats.Active != 3 {
		t.Fatalf("stats=%+v err=%v, want 3 active messages", stats, err)
	}
}

func TestRemoteRenewBatchCoalescing(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte(fmt.Sprintf("m%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 4})
	if err != nil || len(claimed) != 4 {
		t.Fatalf("receive: got %d err=%v", len(claimed), err)
	}

	// Block the writer so all 4 RenewBatch calls arrive while waiting and coalesce.
	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("q", OutMessage{Body: []byte("block")}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	before := f.snapshot()
	var wg sync.WaitGroup
	errs := make([]error, 4)
	results := make([][]SettleResult, 4)
	for i := 0; i < 4; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = e.RenewBatch(ctx, "q", []SettleItem{{
				SeqNumber: claimed[i].SeqNumber, LockToken: claimed[i].LockToken,
			}})
		}()
	}

	// Wait until all 4 callers have joined one renewalGroup.
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		members := 0
		if tail := e.db.writer.renew.Back(); tail != nil {
			if g := tail.Value.(*remoteWriteWaiter).renewal; g != nil {
				members = len(g.members)
			}
		}
		e.db.writer.mu.Unlock()
		if members == 4 {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("expected 4 coalesced renewal members, got %d", members)
		}
		time.Sleep(time.Millisecond)
	}

	close(release)
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	after := f.snapshot()

	for i := 0; i < 4; i++ {
		if errs[i] != nil || len(results[i]) != 1 || !results[i][0].Ok {
			t.Fatalf("renew[%d]: res=%+v err=%v", i, results[i], errs[i])
		}
	}
	// Holder COMMIT (1) + 1 coalesced RenewBatch statement (1) = 2 SQL statements after holding.
	if stmts := after.Statements - before.Statements; stmts > 2 {
		t.Fatalf("expected coalesced renewals to run 1 SQL statement (+1 holder COMMIT), got %d statements", stmts)
	}
}

func TestRemoteHeldWriterQueuesInsteadOfBusyExhaustion(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "holder", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := e.Subscribe(ctx, "requests", "requests.sub", nil); err != nil {
		t.Fatal(err)
	}

	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("holder", OutMessage{Body: []byte("h"), MessageID: "h1"}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	before := f.snapshot()
	// A short-deadline caller cancels while queued and must leave zero effects.
	shortCtx, stopShort := context.WithTimeout(ctx, 50*time.Millisecond)
	if seq, err := e.SendOne(shortCtx, "requests", OutMessage{Body: []byte("expired"), MessageID: "expired"}); seq != 0 || !errors.Is(err, context.DeadlineExceeded) {
		stopShort()
		close(release)
		t.Fatalf("short-deadline SendOne seq=%d err=%v, want context.DeadlineExceeded", seq, err)
	}
	stopShort()

	// A normal caller waits past the old 600ms busy-exhaustion window and succeeds.
	timer := time.AfterFunc(800*time.Millisecond, func() { close(release) })
	defer timer.Stop()
	seq, err := e.SendOne(ctx, "requests", OutMessage{Body: []byte("ok"), MessageID: "ok-1"})
	if herr := <-holderDone; herr != nil {
		t.Fatal(herr)
	}
	if err != nil || seq <= 0 {
		t.Fatalf("queued SendOne seq=%d err=%v, want success after release", seq, err)
	}
	after := f.snapshot()
	if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks {
		t.Fatalf("expected zero SQLITE_BUSY/rollbacks under serialized admission: before=%+v after=%+v", before, after)
	}
	msgs, err := e.Receive(ctx, "requests.sub", ReceiveOptions{MaxMessages: 10})
	if err != nil || len(msgs) != 1 || msgs[0].MessageID != "ok-1" {
		t.Fatalf("received %+v (err=%v), want exactly ok-1", msgs, err)
	}
}

// TestRemoteConcurrentTopicFanoutUnderRealisticRTT reproduces the Hilo multi-region
// concurrent topic fan-out pattern WITHOUT any artificial held transaction:
// 9 concurrent topic SendOne calls + concurrent Receive/Complete consumers +
// enabled background maintenance over loopback Hrana with realistic per-HTTP RTT.
func TestRemoteConcurrentTopicFanoutUnderRealisticRTT(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, false) // background maintenance enabled, matching production
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topics := []string{"fanout.order", "fanout.user", "fanout.worker"}
	regions := []string{"mahalo", "copilot", "nova"}
	for _, topic := range topics {
		for _, region := range regions {
			sub := fmt.Sprintf("%s.%s", topic, region)
			if err := e.Subscribe(ctx, topic, sub, &Filter{Expr: fmt.Sprintf(`subject == %q`, region)}); err != nil {
				t.Fatalf("subscribe %s -> %s: %v", topic, sub, err)
			}
		}
	}

	// 80ms per Hrana HTTP call overlaps multi-statement remote transactions and
	// reliably triggers busy-lock storms on unserialized pools.
	f.delay.Store(int64(80 * time.Millisecond))
	before := f.snapshot()

	// Send 9 distinct topic messages concurrently.
	var sendWG sync.WaitGroup
	sendErrs := make(chan error, 9)
	wantIDs := make(map[string]bool, 9)
	for _, topic := range topics {
		for _, region := range regions {
			id := fmt.Sprintf("req-%s-%s", topic, region)
			wantIDs[id] = true
			topic, region, id := topic, region, id
			sendWG.Add(1)
			go func() {
				defer sendWG.Done()
				seq, err := e.SendOne(ctx, topic, OutMessage{
					Body:      []byte(id),
					MessageID: id,
					Subject:   region,
				})
				if err != nil {
					sendErrs <- fmt.Errorf("%s/%s: %w", topic, region, err)
				} else if seq <= 0 {
					sendErrs <- fmt.Errorf("%s/%s: unexpected seq=%d", topic, region, seq)
				}
			}()
		}
	}
	sendWG.Wait()
	close(sendErrs)
	for err := range sendErrs {
		t.Fatalf("concurrent topic SendOne failed: %v", err)
	}

	// Receive and settle all 9 messages concurrently across all 9 subscriptions.
	var recvWG sync.WaitGroup
	var gotMu sync.Mutex
	gotIDs := make(map[string]int, 9)
	recvErrs := make(chan error, 9)
	for _, topic := range topics {
		for _, region := range regions {
			sub := fmt.Sprintf("%s.%s", topic, region)
			recvWG.Add(1)
			go func() {
				defer recvWG.Done()
				msgs, err := e.Receive(ctx, sub, ReceiveOptions{MaxMessages: 4})
				if err != nil {
					recvErrs <- fmt.Errorf("receive %s: %w", sub, err)
					return
				}
				for _, m := range msgs {
					if err := e.Complete(ctx, sub, m.SeqNumber, m.LockToken); err != nil {
						recvErrs <- fmt.Errorf("complete %s seq=%d: %w", sub, m.SeqNumber, err)
						return
					}
					gotMu.Lock()
					gotIDs[m.MessageID]++
					gotMu.Unlock()
				}
			}()
		}
	}
	recvWG.Wait()
	close(recvErrs)
	for err := range recvErrs {
		t.Fatalf("concurrent receive/complete failed: %v", err)
	}

	after := f.snapshot()
	if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks {
		t.Fatalf("concurrent fan-out saw SQLITE_BUSY/rollbacks: busy=%d rollbacks=%d",
			after.Busy-before.Busy, after.Rollbacks-before.Rollbacks)
	}
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("settled %d unique messages, want %d (got=%v)", len(gotIDs), len(wantIDs), gotIDs)
	}
	for id := range wantIDs {
		if gotIDs[id] != 1 {
			t.Fatalf("message %q settled %d times, want 1", id, gotIDs[id])
		}
	}
	for _, topic := range topics {
		for _, region := range regions {
			sub := fmt.Sprintf("%s.%s", topic, region)
			st, err := e.Stats(ctx, sub)
			if err != nil || st.Total != 0 {
				t.Fatalf("%s not drained: stats=%+v err=%v", sub, st, err)
			}
		}
	}
	var integrity string
	if err := f.db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("integrity_check=%q err=%v", integrity, err)
	}
}

func TestRemoteDirectSendBatchEdgeCases(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// GroupFIFO queue: batch missing GroupID returns ErrGroupRequired.
	if err := e.CreateQueue(ctx, "grp-batch", QueueConfig{Ordering: OrderGroupFIFO}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Send(ctx, "grp-batch",
		OutMessage{Body: []byte("a"), GroupID: "g1"},
		OutMessage{Body: []byte("b")},
	); !errors.Is(err, ErrGroupRequired) {
		t.Fatalf("missing group in batch err=%v, want ErrGroupRequired", err)
	}

	// Overflowing TTLMs in direct batch returns ErrInvalidArgument.
	if err := e.CreateQueue(ctx, "dedup-batch", QueueConfig{DedupWindowMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Send(ctx, "dedup-batch",
		OutMessage{Body: []byte("ok"), MessageID: "m1"},
		OutMessage{Body: []byte("overflow"), MessageID: "m2", TTLMs: (1 << 63) - 1},
	); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("overflow TTL batch err=%v, want ErrInvalidArgument", err)
	}

	// Invalid UTF-8 MessageID disables batching cleanly and still succeeds via fallback.
	seqs, err := e.Send(ctx, "dedup-batch",
		OutMessage{Body: []byte("u1"), MessageID: "bad-\xff-1"},
		OutMessage{Body: []byte("u2"), MessageID: "bad-\xff-2"},
	)
	if err != nil || len(seqs) != 2 || seqs[0] <= 0 || seqs[1] <= 0 {
		t.Fatalf("invalid UTF-8 fallback Send seqs=%v err=%v", seqs, err)
	}

	// Content-addressed dedup (empty MessageID) + explicit MessageID + replay + conflict.
	first, err := e.Send(ctx, "dedup-batch",
		OutMessage{Body: []byte("content-hash-body")},
		OutMessage{Body: []byte("content-hash-body")},
		OutMessage{Body: []byte("explicit-v1"), MessageID: "exp-1"},
	)
	if err != nil || len(first) != 3 || first[0] <= 0 || first[1] != first[0] || first[2] <= 0 {
		t.Fatalf("first dedup batch seqs=%v err=%v", first, err)
	}
	// Second batch hits committed dedup rows: replay + conflict (seq=0) + new message.
	second, err := e.Send(ctx, "dedup-batch",
		OutMessage{Body: []byte("explicit-v1"), MessageID: "exp-1"},
		OutMessage{Body: []byte("explicit-v2-conflict"), MessageID: "exp-1"},
		OutMessage{Body: []byte("brand-new"), MessageID: "exp-2"},
	)
	if err != nil || len(second) != 3 || second[0] != first[2] || second[1] != 0 || second[2] <= 0 {
		t.Fatalf("conflict batch seqs=%v err=%v, want [%d 0 >0]", second, err, first[2])
	}
	replay, err := e.Send(ctx, "dedup-batch",
		OutMessage{Body: []byte("explicit-v1"), MessageID: "exp-1"},
		OutMessage{Body: []byte("brand-new"), MessageID: "exp-2"},
	)
	if err != nil || len(replay) != 2 || replay[0] != first[2] || replay[1] != second[2] {
		t.Fatalf("replay batch seqs=%v err=%v", replay, err)
	}

	// Oversized single message (> remoteSendChunkBytes) forces chunk split + rawInsert path,
	// and ScheduleBatch exercises StateScheduled batch accounting.
	if err := e.CreateQueue(ctx, "chunk-batch", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	bigBody := bytes.Repeat([]byte("x"), remoteSendChunkBytes)
	bigSeqs, err := e.Send(ctx, "chunk-batch",
		OutMessage{Body: bigBody, MessageID: "big-1"},
		OutMessage{Body: []byte("small-1"), MessageID: "small-1"},
		OutMessage{Body: []byte("small-2"), MessageID: "small-2"},
	)
	if err != nil || len(bigSeqs) != 3 || bigSeqs[0] <= 0 || bigSeqs[1] <= 0 || bigSeqs[2] <= 0 {
		t.Fatalf("chunked batch Send seqs=%v err=%v", bigSeqs, err)
	}
	schedAt := time.Now().UnixMilli() + 60_000
	schedSeqs, err := e.ScheduleBatch(ctx, "chunk-batch", []OutMessage{
		{Body: []byte("s1"), MessageID: "s1"},
		{Body: []byte("s2"), MessageID: "s2"},
	}, schedAt)
	if err != nil || len(schedSeqs) != 2 || schedSeqs[0] <= 0 || schedSeqs[1] <= 0 {
		t.Fatalf("ScheduleBatch seqs=%v err=%v", schedSeqs, err)
	}

	// Direct unit coverage for boundedJSONTextBytes, prepareDirectSend cancellation, and scanInsertSets.
	if got := boundedJSONTextBytes(strings.Repeat("a", remoteSendChunkBytes/6+1)); got <= remoteSendChunkBytes {
		t.Fatalf("boundedJSONTextBytes did not saturate: %d", got)
	}
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, err := prepareDirectSend(canceledCtx, queueRow{name: "chunk-batch"}, []OutMessage{{Body: []byte("x")}}, 0, StateActive, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("prepareDirectSend canceled err=%v, want context.Canceled", err)
	}
	// Exercise scanInsertSets error paths against fake Hrana multi-statement query.
	checkScanErr := func(name, query string, n int) {
		t.Helper()
		rows, err := e.db.sql.QueryContext(ctx, query)
		if err != nil {
			t.Fatalf("%s query failed: %v", name, err)
		}
		defer rows.Close()
		if err := scanInsertSets(rows, make([]int64, n)); err == nil {
			t.Fatalf("%s: expected scanInsertSets error, got nil", name)
		}
	}
	checkScanErr("missing-set", "SELECT 1", 2)
	checkScanErr("no-row", "SELECT 1 WHERE 0", 1)
	checkScanErr("non-positive-seq", "SELECT 0", 1)
	checkScanErr("extra-set", "SELECT 1; SELECT 2", 1)
}

func TestRemoteRenewCoalescingAndWriterEdgeCases(t *testing.T) {
	// renewalMergeSize bounds.
	if _, ok := renewalMergeSize(strings.Repeat("q", maxRenewalMergeBytes/6+1), nil); ok {
		t.Fatal("oversized queue name should not be eligible for renewal merge")
	}
	if _, ok := renewalMergeSize("q", []SettleItem{{LockToken: strings.Repeat("t", maxRenewalMergeBytes/6+1)}}); ok {
		t.Fatal("oversized lock token should not be eligible for renewal merge")
	}

	// remoteWriter acquire/await cancel and close paths.
	var rw remoteWriter
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := rw.acquire(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquire err=%v, want context.Canceled", err)
	}
	rel, err := rw.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waitErr := make(chan error, 1)
	go func() {
		_, err := rw.acquire(waitCtx)
		waitErr <- err
	}()
	closeErr := make(chan error, 1)
	go func() {
		_, err := rw.acquire(context.Background())
		closeErr <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		rw.mu.Lock()
		n := rw.waiters
		rw.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 2 waiters, got %d", n)
		}
		time.Sleep(time.Millisecond)
	}
	cancelWait()
	if err := <-waitErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter err=%v, want context.Canceled", err)
	}
	rw.close()
	if err := <-closeErr; !errors.Is(err, ErrClosed) {
		t.Fatalf("closed waiter err=%v, want ErrClosed", err)
	}
	rel()
	if _, err := rw.acquire(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("acquire after close err=%v, want ErrClosed", err)
	}

	// Real Hrana fixture: renewal coalescing overflow (> maxPendingRenewalGroups),
	// canceled queued member cancelling its group, and pre-canceled / closing guards.
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	queues := []string{"rc1", "rc2", "rc3"}
	tokens := make(map[string]SettleItem, len(queues))
	for _, q := range queues {
		if err := e.CreateQueue(ctx, q, QueueConfig{LockDurationMs: 30_000}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendOne(ctx, q, OutMessage{Body: []byte(q)}); err != nil {
			t.Fatal(err)
		}
		msgs, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: 1})
		if err != nil || len(msgs) != 1 {
			t.Fatalf("receive %s msgs=%d err=%v", q, len(msgs), err)
		}
		tokens[q] = SettleItem{SeqNumber: msgs[0].SeqNumber, LockToken: msgs[0].LockToken}
	}

	// Pre-canceled coalesceRenewals returns ctx.Err(), handled=false.
	qRow := queueRow{name: "rc1", lockDurationMs: 30_000}
	if _, permit, handled, err := e.coalesceRenewals(canceledCtx, "rc1", qRow, []SettleItem{tokens["rc1"]}); handled || permit != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled coalesceRenewals handled=%v permit=%v err=%v", handled, permit, err)
	}

	// Hold the writer permit so 3 distinct queues join one cross-queue renewalGroup:
	// canceling rc1 prunes only rc1 while rc2 and rc3 pipeline together in 1 HTTP POST.
	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("rc1", OutMessage{Body: []byte("hold")}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	rc1Ctx, cancelRC1 := context.WithCancel(ctx)
	rc1Err := make(chan error, 1)
	rc2Err := make(chan error, 1)
	rc3Err := make(chan error, 1)
	go func() {
		_, err := e.RenewBatch(rc1Ctx, "rc1", []SettleItem{tokens["rc1"]})
		rc1Err <- err
	}()
	go func() {
		res, err := e.RenewBatch(ctx, "rc2", []SettleItem{tokens["rc2"]})
		if err == nil && (len(res) != 1 || !res[0].Ok) {
			err = fmt.Errorf("rc2 renew failed: %+v", res)
		}
		rc2Err <- err
	}()
	go func() {
		res, err := e.RenewBatch(ctx, "rc3", []SettleItem{tokens["rc3"]})
		if err == nil && (len(res) != 1 || !res[0].Ok) {
			err = fmt.Errorf("rc3 renew failed: %+v", res)
		}
		rc3Err <- err
	}()
	// Wait until all 3 distinct queues joined the single cross-queue renewalGroup.
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		groups := e.db.writer.renewGroups
		var members int
		if tail := e.db.writer.renew.Back(); tail != nil && tail.Value.(*remoteWriteWaiter).renewal != nil {
			members = len(tail.Value.(*remoteWriteWaiter).renewal.members)
		}
		e.db.writer.mu.Unlock()
		if groups == 1 && members == 3 {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("expected 1 cross-queue renewalGroup with 3 members, got groups=%d members=%d", groups, members)
		}
		time.Sleep(time.Millisecond)
	}
	cancelRC1()
	if err := <-rc1Err; !errors.Is(err, context.Canceled) {
		close(release)
		t.Fatalf("canceled queued RenewBatch err=%v, want context.Canceled", err)
	}
	beforeRenew := f.snapshot()
	close(release)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder failed: %v", err)
	}
	if err := <-rc2Err; err != nil {
		t.Fatalf("rc2 RenewBatch failed: %v", err)
	}
	if err := <-rc3Err; err != nil {
		t.Fatalf("rc3 pipelined RenewBatch failed: %v", err)
	}
	// Holder COMMIT + 1 pipelined POST for rc2+rc3 (<= 2 HTTP requests after release).
	afterRenew := f.snapshot()
	if delta := afterRenew.Requests - beforeRenew.Requests; delta > 2 {
		t.Fatalf("cross-queue rc2+rc3 renewals used %d HTTP requests after release, want <= 2", delta)
	}

	// Closing DB guard in coalesceRenewals returns handled=false cleanly.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, permit, handled, err := e.coalesceRenewals(ctx, "rc1", qRow, []SettleItem{tokens["rc1"]}); handled || permit != nil || err != nil {
		t.Fatalf("closing coalesceRenewals handled=%v permit=%v err=%v", handled, permit, err)
	}
}

func TestRemoteBackgroundMaintenanceIdleUsesZeroWrites(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var now atomic.Int64
	now.Store(1_700_000_000_000)
	e.now = func() int64 { return now.Load() }

	if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 1000, MaxDeliveryCount: 3}); err != nil {
		t.Fatal(err)
	}
	if err := e.SubscribeWithOptions(ctx, "topic", "topic.ephemeral", nil, SubscribeOptions{TTLMs: 5000}); err != nil {
		t.Fatal(err)
	}

	// Idle pass: nothing expired/due -> zero remote writes / transactions.
	before := f.snapshot()
	e.reapLocks(ctx)
	e.activateScheduled(ctx)
	e.expireTTL(ctx)
	changed, pending, err := e.transitionExpiredSubscriptionsPass(ctx)
	if err != nil || changed != 0 || pending {
		t.Fatalf("idle expiry transition: changed=%d pending=%v err=%v", changed, pending, err)
	}
	afterIdle := f.snapshot()
	if afterIdle.Begins != before.Begins || afterIdle.Commits != before.Commits || afterIdle.Batches != before.Batches {
		t.Fatalf("idle maintenance issued write tx: begins=%d commits=%d batches=%d",
			afterIdle.Begins-before.Begins, afterIdle.Commits-before.Commits, afterIdle.Batches-before.Batches)
	}
	// Verify write admission was never touched during the idle pass by running
	// all 4 idle maintenance passes while a transaction holds remoteWriter.
	inserted, unblock := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(unblock) }) }
	defer release()
	f.mu.Lock()
	f.insertHook = func() { once.Do(func() { close(inserted); <-unblock }) }
	f.mu.Unlock()

	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q", OutMessage{Body: []byte("hold")})
			return err
		})
	}()
	select {
	case <-inserted:
	case <-ctx.Done():
		t.Fatal("holder tx did not reach insert")
	}

	probeCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	e.reapLocks(probeCtx)
	e.activateScheduled(probeCtx)
	e.expireTTL(probeCtx)
	if changed, _, err := e.transitionExpiredSubscriptionsPass(probeCtx); err != nil || changed != 0 {
		t.Fatalf("idle maintenance blocked on held writer: changed=%d err=%v", changed, err)
	}
	release()
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()

	// Drain the held message, then create one item for every maintenance pass:
	// 1) expired lock, 2) due scheduled message, 3) TTL-expired message, 4) expired subscription.
	msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("claim held message: len=%d err=%v", len(msgs), err)
	}
	if _, err := e.Schedule(ctx, "q", OutMessage{Body: []byte("sched")}, now.Load()+2000); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("ttl"), TTLMs: 1500}); err != nil {
		t.Fatal(err)
	}

	now.Add(10_000)
	beforeWork := f.snapshot()
	e.reapLocks(ctx)
	e.activateScheduled(ctx)
	e.expireTTL(ctx)
	changed, _, err = e.transitionExpiredSubscriptionsPass(ctx)
	if err != nil || changed != 1 {
		t.Fatalf("expired subscription transition: changed=%d err=%v", changed, err)
	}
	afterWork := f.snapshot()
	// reapLocks, activateScheduled, and expireTTL use single-statement RETURNING
	// writes (0 interactive BEGINs); only transitionExpiredSubscriptionsPass uses 1 BEGIN.
	if got := afterWork.Begins - beforeWork.Begins; got != 1 {
		t.Fatalf("active maintenance interactive begins=%d, want 1", got)
	}
	st, err := e.Stats(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if st.Active != 2 || st.Locked != 0 || st.Scheduled != 0 || st.DeadLettered != 1 {
		t.Fatalf("post-maintenance queue stats=%+v, want active=2 locked=0 scheduled=0 dlq=1", st)
	}
}

func TestRemoteEmptyReceiveSkipsWriteAdmissionAndDetectsDeletedQueue(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 5000}); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "other", QueueConfig{}); err != nil {
		t.Fatal(err)
	}

	// Warm qcache for "q".
	if msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1}); err != nil || len(msgs) != 0 {
		t.Fatalf("warm empty receive: len=%d err=%v", len(msgs), err)
	}

	// Hold remoteWriter with an open transaction on "other"; an empty Receive on
	// "q" must complete immediately on the read pool without queuing for a write.
	inserted, unblock := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(unblock) }) }
	defer release()
	f.mu.Lock()
	f.insertHook = func() { once.Do(func() { close(inserted); <-unblock }) }
	f.mu.Unlock()

	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("other", OutMessage{Body: []byte("hold")})
			return err
		})
	}()
	select {
	case <-inserted:
	case <-ctx.Done():
		t.Fatal("holder tx did not reach insert")
	}

	pollCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	beforePoll := f.snapshot()
	msgs, err := e.Receive(pollCtx, "q", ReceiveOptions{MaxMessages: 1})
	afterPoll := f.snapshot()
	if err != nil || len(msgs) != 0 {
		t.Fatalf("empty receive during held write: len=%d err=%v", len(msgs), err)
	}
	if afterPoll.Requests-beforePoll.Requests != 1 {
		t.Fatalf("empty receive requests=%d, want 1 read probe", afterPoll.Requests-beforePoll.Requests)
	}
	// Managed Receiver polls pass AttemptID != ""; an empty queue with an unseen
	// AttemptID must ALSO complete on the read pool without blocking on remoteWriter.
	beforeAttemptPoll := f.snapshot()
	msgs, err = e.Receive(pollCtx, "q", ReceiveOptions{MaxMessages: 1, AttemptID: "unseen-attempt-1"})
	afterAttemptPoll := f.snapshot()
	if err != nil || len(msgs) != 0 {
		t.Fatalf("empty AttemptID receive during held write: len=%d err=%v", len(msgs), err)
	}
	if afterAttemptPoll.Requests-beforeAttemptPoll.Requests != 1 || afterAttemptPoll.Begins != beforeAttemptPoll.Begins {
		t.Fatalf("empty AttemptID receive requests=%d begins=%d, want 1/0",
			afterAttemptPoll.Requests-beforeAttemptPoll.Requests, afterAttemptPoll.Begins-beforeAttemptPoll.Begins)
	}
	release()
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()

	// Verify AttemptID replay still works when a committed receive_attempts row exists
	// even after the queue becomes empty of active messages.
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("attempt-replay")}); err != nil {
		t.Fatal(err)
	}
	firstAttempt, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, AttemptID: "seen-attempt-1"})
	if err != nil || len(firstAttempt) != 1 || string(firstAttempt[0].Body) != "attempt-replay" {
		t.Fatalf("first AttemptID receive: len=%d err=%v", len(firstAttempt), err)
	}
	replayAttempt, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, AttemptID: "seen-attempt-1"})
	if err != nil || len(replayAttempt) != 1 || replayAttempt[0].SeqNumber != firstAttempt[0].SeqNumber || replayAttempt[0].LockToken != firstAttempt[0].LockToken {
		t.Fatalf("replayed AttemptID receive mismatch: got=%+v want seq=%d", replayAttempt, firstAttempt[0].SeqNumber)
	}
	if err := e.Complete(ctx, "q", firstAttempt[0].SeqNumber, firstAttempt[0].LockToken); err != nil {
		t.Fatal(err)
	}

	// Wake-from-notify long-poll claims in 1 single HTTP write (no read probe).
	beforeLongPoll := f.snapshot()
	recvDone := make(chan []*Message, 1)
	recvErr := make(chan error, 1)
	go func() {
		ms, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1, WaitMs: 3000})
		recvErr <- err
		recvDone <- ms
	}()
	// Wait until the initial empty probe completes and the consumer is parked.
	deadline := time.Now().Add(2 * time.Second)
	for f.snapshot().Requests == beforeLongPoll.Requests && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	// Warm fast send route first on a separate message? Send directly and check
	// that total HTTP requests for Send + wake Receive is minimal.
	beforeWake := f.snapshot()
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("wake")}); err != nil {
		t.Fatal(err)
	}
	if err := <-recvErr; err != nil {
		t.Fatalf("long-poll receive failed: %v", err)
	}
	claimed := <-recvDone
	afterWake := f.snapshot()
	if len(claimed) != 1 || string(claimed[0].Body) != "wake" {
		t.Fatalf("claimed=%+v, want wake", claimed)
	}
	// SendOne on cached direct queue = 1 req, wake claimOneFastRemote = 1 req.
	if got := afterWake.Requests - beforeWake.Requests; got != 2 {
		t.Fatalf("fast send + wake fast claim requests=%d, want 2", got)
	}
	if err := e.Complete(ctx, "q", claimed[0].SeqNumber, claimed[0].LockToken); err != nil {
		t.Fatal(err)
	}

	// Drift qcache externally (change lock_duration_ms in DB): claimOneFastRemote
	// returns 0 rows and claimUpTo refreshes metadata and applies the new lease.
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("drifted")}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE queues SET lock_duration_ms=42000 WHERE name='q'`); err != nil {
		t.Fatal(err)
	}
	nowBefore := e.now()
	claimed, err = e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("receive after config drift: len=%d err=%v", len(claimed), err)
	}
	if gotLease := claimed[0].LockedUntilMs - nowBefore; gotLease < 35_000 {
		t.Fatalf("claim after external lock_duration_ms drift used stale lease=%dms", gotLease)
	}
	if err := e.Complete(ctx, "q", claimed[0].SeqNumber, claimed[0].LockToken); err != nil {
		t.Fatal(err)
	}

	// External deletion while cached in qcache must surface ErrQueueNotFound.
	if _, err := f.db.ExecContext(ctx, `UPDATE queues SET lifecycle_state='deleting' WHERE name='q'`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("receive on externally retired queue err=%v, want ErrQueueNotFound", err)
	}
}

func TestRemoteFastSendOneAndFallbackBoundaries(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var now atomic.Int64
	now.Store(1_700_000_000_000)
	e.now = func() int64 { return now.Load() }

	// 1. Direct queue 1-RTT fast path and external deletion fallback.
	if err := e.CreateQueue(ctx, "direct", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "direct", OutMessage{Body: []byte("warm")}); err != nil {
		t.Fatal(err)
	}
	before := f.snapshot()
	seq, err := e.SendOne(ctx, "direct", OutMessage{Body: []byte("fast")})
	after := f.snapshot()
	if err != nil || seq <= 0 {
		t.Fatalf("fast direct send: seq=%d err=%v", seq, err)
	}
	if after.Requests-before.Requests != 1 || after.Begins != before.Begins {
		t.Fatalf("fast direct send requests=%d begins=%d, want 1/0",
			after.Requests-before.Requests, after.Begins-before.Begins)
	}

	// External dedup enable on cached direct queue must trigger fallback & dedup.
	if _, err := f.db.ExecContext(ctx, `UPDATE queues SET dedup_window_ms=60000 WHERE name='direct'`); err != nil {
		t.Fatal(err)
	}
	s1, err := e.SendOne(ctx, "direct", OutMessage{MessageID: "dup-1", Body: []byte("same")})
	if err != nil || s1 <= 0 {
		t.Fatalf("send after dedup enabled: seq=%d err=%v", s1, err)
	}
	s2, err := e.SendOne(ctx, "direct", OutMessage{MessageID: "dup-1", Body: []byte("same")})
	if err != nil || s2 != s1 {
		t.Fatalf("dedup replay after drift: s2=%d want=%d err=%v", s2, s1, err)
	}

	// External deletion of cached direct queue must return ErrQueueNotFound.
	if err := e.CreateQueue(ctx, "ephem-q", QueueConfig{Ordering: OrderGroupFIFO}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "ephem-q", OutMessage{GroupID: "g1", Body: []byte("w")}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE queues SET lifecycle_state='deleting' WHERE name='ephem-q'`); err != nil {
		t.Fatal(err)
	}
	// Missing GroupID on deleted GroupFIFO queue must still report ErrQueueNotFound.
	if _, err := e.SendOne(ctx, "ephem-q", OutMessage{Body: []byte("missing-group")}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("deleted GroupFIFO without GroupID err=%v, want ErrQueueNotFound", err)
	}

	// 2. Topic with 3 disjoint regional subscriptions (Hilo shape): 1-RTT fast send.
	for _, r := range []string{"us", "eu", "ap"} {
		if err := e.Subscribe(ctx, "cmd", "cmd."+r, &Filter{Expr: fmt.Sprintf("subject == '%s'", r)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.SendOne(ctx, "cmd", OutMessage{Subject: "us", Body: []byte("warm")}); err != nil {
		t.Fatal(err)
	}
	before = f.snapshot()
	seq, err = e.SendOne(ctx, "cmd", OutMessage{Subject: "eu", Body: []byte("fast-eu")})
	after = f.snapshot()
	if err != nil || seq <= 0 {
		t.Fatalf("fast topic send: seq=%d err=%v", seq, err)
	}
	if after.Requests-before.Requests != 1 || after.Begins != before.Begins {
		t.Fatalf("fast topic send requests=%d begins=%d, want 1/0",
			after.Requests-before.Requests, after.Begins-before.Begins)
	}

	// External filter mutation on a NON-matched subscription (cmd.ap broadened to
	// match-all while COUNT(*) remains 3!) must trip the roster+filter fence and
	// fan out to BOTH cmd.eu and cmd.ap.
	if _, err := f.db.ExecContext(ctx, `UPDATE subscriptions SET filter_json=NULL WHERE topic='cmd' AND subscription='cmd.ap'`); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "cmd", OutMessage{Subject: "eu", Body: []byte("both-eu-and-ap")}); err != nil {
		t.Fatalf("topic send after non-matched filter drift: %v", err)
	}
	apMsgs, err := e.Receive(ctx, "cmd.ap", ReceiveOptions{MaxMessages: 4})
	if err != nil || len(apMsgs) != 1 || string(apMsgs[0].Body) != "both-eu-and-ap" {
		t.Fatalf("cmd.ap missed message after external filter change: len=%d err=%v", len(apMsgs), err)
	}
	euMsgs, err := e.Receive(ctx, "cmd.eu", ReceiveOptions{MaxMessages: 4})
	if err != nil || len(euMsgs) != 2 {
		t.Fatalf("cmd.eu count=%d, want 2 (err=%v)", len(euMsgs), err)
	}

	// 3. Time-dependent filter must skip fast path and stay exact.
	// 1_700_000_000_000 ms is 2023-11-14T22:13:20Z (Second == 20).
	if err := e.Subscribe(ctx, "time-topic", "time-topic.sub", &Filter{Expr: "enqueued_at.Second() >= 25"}); err != nil {
		t.Fatal(err)
	}
	if seq, err := e.SendOne(ctx, "time-topic", OutMessage{Body: []byte("too-early")}); err != nil || seq != 0 {
		t.Fatalf("time filter before threshold: seq=%d err=%v, want 0/nil", seq, err)
	}
	now.Store(1_700_000_005_000)
	if seq, err := e.SendOne(ctx, "time-topic", OutMessage{Body: []byte("on-time")}); err != nil || seq <= 0 {
		t.Fatalf("time filter at threshold: seq=%d err=%v, want >0/nil", seq, err)
	}
}

func TestRemoteCompleteFastPathAndIdempotentReplay(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "q", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("m1")}); err != nil {
		t.Fatal(err)
	}
	msgs, err := e.Receive(ctx, "q", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("receive: len=%d err=%v", len(msgs), err)
	}
	m := msgs[0]

	// Complete executes in 1 HTTP Hrana batch request and writes receipt atomically.
	before := f.snapshot()
	if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
		t.Fatalf("fast complete failed: %v", err)
	}
	after := f.snapshot()
	if after.Requests-before.Requests != 1 || after.Batches-before.Batches != 1 {
		t.Fatalf("fast complete requests=%d batches=%d, want 1/1",
			after.Requests-before.Requests, after.Batches-before.Batches)
	}
	if got := e.CompletedCounts()["q"]; got != 1 {
		t.Fatalf("completed count=%d, want 1", got)
	}

	// Idempotent replay with identical (queue, seq, token) succeeds without double-counting.
	if err := e.Complete(ctx, "q", m.SeqNumber, m.LockToken); err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if got := e.CompletedCounts()["q"]; got != 1 {
		t.Fatalf("completed count after replay=%d, want 1", got)
	}

	// Wrong token must return ErrLockLost and must NOT insert a spurious receipt.
	if err := e.Complete(ctx, "q", m.SeqNumber, "wrong-token"); !errors.Is(err, ErrLockLost) {
		t.Fatalf("wrong token err=%v, want ErrLockLost", err)
	}
	var receiptCount int
	if err := f.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM settlement_receipts WHERE queue='q' AND lock_token='wrong-token'`).Scan(&receiptCount); err != nil {
		t.Fatal(err)
	}
	if receiptCount != 0 {
		t.Fatalf("wrong token wrote %d spurious receipt rows, want 0", receiptCount)
	}
}

func TestRemoteWriteGroupPipelineBatchesConcurrentSends(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, false) // background maintenance enabled
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	topics := []string{"cmd-a", "cmd-b", "cmd-c"}
	regions := []string{"us", "eu", "ap"}
	for _, topic := range topics {
		for _, r := range regions {
			if err := e.Subscribe(ctx, topic, topic+"."+r, &Filter{Expr: fmt.Sprintf("subject == '%s'", r)}); err != nil {
				t.Fatal(err)
			}
		}
		// Warm route cache with 1 message and drain it.
		if _, err := e.SendOne(ctx, topic, OutMessage{Subject: "us", Body: []byte("warm")}); err != nil {
			t.Fatal(err)
		}
		if ms, err := e.Receive(ctx, topic+".us", ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil || len(ms) != 1 {
			t.Fatalf("drain warm %s.us: len=%d err=%v", topic, len(ms), err)
		}
	}
	if err := e.CreateQueue(ctx, "direct-q", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "direct-q", OutMessage{Body: []byte("warm")}); err != nil {
		t.Fatal(err)
	}
	if ms, err := e.Receive(ctx, "direct-q", ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil || len(ms) != 1 {
		t.Fatalf("drain warm direct-q: len=%d err=%v", len(ms), err)
	}

	// Simulate realistic 200ms WAN RTT to Turso.
	f.delay.Store(int64(200 * time.Millisecond))
	// Reset peak write-ops tracking right before the measured burst so we prove
	// the burst itself coalesced into multi-op pipeline POSTs.
	f.mu.Lock()
	f.stats.MaxWriteOpsPerReq = 0
	f.mu.Unlock()
	poolBefore := e.db.sql.Stats()
	before := f.snapshot()
	start := time.Now()

	const directN = 9
	const totalN = 9 + directN
	var wg sync.WaitGroup
	errs := make(chan error, totalN)
	seqs := make(chan int64, totalN)
	wantIDs := make(map[string]bool, totalN)

	// Launch 9 concurrent topic sends + 9 concurrent direct queue sends at once.
	for _, topic := range topics {
		for _, region := range regions {
			topic, region := topic, region
			id := fmt.Sprintf("topic-%s-%s", topic, region)
			wantIDs[id] = true
			wg.Add(1)
			go func() {
				defer wg.Done()
				seq, err := e.SendOne(ctx, topic, OutMessage{
					MessageID: id,
					Subject:   region,
					Body:      []byte("payload-" + id),
				})
				if err != nil {
					errs <- fmt.Errorf("%s: %w", id, err)
					return
				}
				seqs <- seq
			}()
		}
	}
	for i := 0; i < directN; i++ {
		id := fmt.Sprintf("direct-%d", i)
		wantIDs[id] = true
		wg.Add(1)
		go func() {
			defer wg.Done()
			seq, err := e.SendOne(ctx, "direct-q", OutMessage{
				MessageID: id,
				Body:      []byte("payload-" + id),
			})
			if err != nil {
				errs <- fmt.Errorf("%s: %w", id, err)
				return
			}
			seqs <- seq
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	afterSend := f.snapshot()
	poolAfter := e.db.sql.Stats()
	close(errs)
	close(seqs)

	for err := range errs {
		t.Fatalf("pipelined SendOne failed: %v", err)
	}
	seenSeqs := make(map[int64]bool, totalN)
	for seq := range seqs {
		if seq <= 0 || seenSeqs[seq] {
			t.Fatalf("invalid or duplicate seq=%d", seq)
		}
		seenSeqs[seq] = true
	}
	if len(seenSeqs) != totalN {
		t.Fatalf("got %d seqs, want %d", len(seenSeqs), totalN)
	}
	deltaReqs := afterSend.Requests - before.Requests
	deltaWriteReqs := afterSend.WriteRequests - before.WriteRequests
	deltaReadReqs := afterSend.ReadRequests - before.ReadRequests
	deltaInserts := afterSend.MessageInserts - before.MessageInserts
	deltaBegins := afterSend.Begins - before.Begins
	deltaBusy := afterSend.Busy - before.Busy
	deltaRollbacks := afterSend.Rollbacks - before.Rollbacks
	poolWaitCount := poolAfter.WaitCount - poolBefore.WaitCount
	poolWaitDur := poolAfter.WaitDuration - poolBefore.WaitDuration
	diag := fmt.Sprintf("elapsed=%v total_http=%d write_http=%d read_http=%d max_write_ops=%d inserts=%d begins=%d busy=%d rollbacks=%d pool_waits=%d pool_wait_dur=%v",
		elapsed, deltaReqs, deltaWriteReqs, deltaReadReqs, afterSend.MaxWriteOpsPerReq,
		deltaInserts, deltaBegins, deltaBusy, deltaRollbacks, poolWaitCount, poolWaitDur)

	// Caller 1 takes 1 RTT immediately; the remaining 17 coalesce into 1 pipeline
	// POST (at most 3-4 write POSTs even under scheduler jitter). Assert both
	// coalescing structure (write POST count & merged batch size) and the 1.5s
	// latency budget separately so slow-host scheduling vs regression is obvious.
	if deltaBusy != 0 || deltaRollbacks != 0 {
		t.Fatalf("pipelined burst hit contention: %s", diag)
	}
	if deltaBegins != 0 {
		t.Fatalf("warm pipelined burst opened %d interactive transactions, want 0 (%s)", deltaBegins, diag)
	}
	if deltaWriteReqs > 4 {
		t.Fatalf("18 concurrent sends issued %d write HTTP POSTs, want <= 4 (coalescing regressed; %s)", deltaWriteReqs, diag)
	}
	if afterSend.MaxWriteOpsPerReq < 2 {
		t.Fatalf("18 concurrent sends max merged write ops per POST = %d, want >= 2 (%s)", afterSend.MaxWriteOpsPerReq, diag)
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("18 concurrent sends at 200ms RTT took %v, want <= 1.5s (expected ~2 RTTs / ~400ms; %s)", elapsed, diag)
	}
	t.Logf("18 concurrent sends @200ms RTT: %s", diag)

	// Drain and verify every single message identity without artificial delay.
	f.delay.Store(0)
	gotIDs := make(map[string]int, totalN)
	for _, topic := range topics {
		for _, region := range regions {
			sub := topic + "." + region
			ms, err := e.Receive(ctx, sub, ReceiveOptions{MaxMessages: 4})
			if err != nil || len(ms) != 1 {
				t.Fatalf("receive %s: len=%d err=%v", sub, len(ms), err)
			}
			gotIDs[ms[0].MessageID]++
			if err := e.Complete(ctx, sub, ms[0].SeqNumber, ms[0].LockToken); err != nil {
				t.Fatal(err)
			}
		}
	}
	ms, err := e.Receive(ctx, "direct-q", ReceiveOptions{MaxMessages: directN + 2})
	if err != nil || len(ms) != directN {
		t.Fatalf("receive direct-q: len=%d err=%v", len(ms), err)
	}
	for _, m := range ms {
		gotIDs[m.MessageID]++
		if err := e.Complete(ctx, "direct-q", m.SeqNumber, m.LockToken); err != nil {
			t.Fatal(err)
		}
	}
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("received %d unique ids, want %d", len(gotIDs), len(wantIDs))
	}
	for id := range wantIDs {
		if gotIDs[id] != 1 {
			t.Fatalf("message %q count=%d, want 1", id, gotIDs[id])
		}
	}
}

func TestRemoteWriteGroupPipelinePartialFallbackAndErrorIsolation(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, q := range []string{"q-hold", "q-live", "q-deleted"} {
		if err := e.CreateQueue(ctx, q, QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendOne(ctx, q, OutMessage{Body: []byte("warm")}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Subscribe(ctx, "cmd", "cmd.us", &Filter{Expr: "subject == 'us'"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "cmd", OutMessage{Subject: "us", Body: []byte("warm")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Receive(ctx, "cmd.us", ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil {
		t.Fatal(err)
	}

	// Externally retire q-deleted while it remains cached as active in e.qcache/tcache,
	// before starting the holder tx (which holds SQLite's write lock on f.db).
	if _, err := f.db.ExecContext(ctx, `UPDATE queues SET lifecycle_state='deleting' WHERE name='q-deleted'`); err != nil {
		t.Fatal(err)
	}

	// Hold remoteWriter with an open transaction so 3 callers coalesce into one sendGroup.
	inserted, unblock := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(unblock) }) }
	defer release()
	f.mu.Lock()
	f.insertHook = func() { once.Do(func() { close(inserted); <-unblock }) }
	f.mu.Unlock()

	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q-hold", OutMessage{Body: []byte("hold")})
			return err
		})
	}()
	<-inserted

	type sendRes struct {
		seq int64
		err error
	}
	resA, resB, resC := make(chan sendRes, 1), make(chan sendRes, 1), make(chan sendRes, 1)
	go func() {
		seq, err := e.SendOne(ctx, "q-live", OutMessage{Body: []byte("peer-a")})
		resA <- sendRes{seq, err}
	}()
	go func() {
		seq, err := e.SendOne(ctx, "q-deleted", OutMessage{Body: []byte("peer-b-gone")})
		resB <- sendRes{seq, err}
	}()
	go func() {
		seq, err := e.SendOne(ctx, "cmd", OutMessage{Subject: "us", Body: []byte("peer-c")})
		resC <- sendRes{seq, err}
	}()

	// Wait until all 3 callers joined the pending sendGroup.
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := 0
		if tail := e.db.writer.normal.Back(); tail != nil {
			if sg := tail.Value.(*remoteWriteWaiter).send; sg != nil {
				n = len(sg.members)
			}
		}
		e.db.writer.mu.Unlock()
		if n == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/3 callers joined sendGroup", n)
		}
		time.Sleep(5 * time.Millisecond)
	}

	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()
	release()
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}

	a, b, c := <-resA, <-resB, <-resC
	if a.err != nil || a.seq <= 0 {
		t.Fatalf("peer A failed: %+v", a)
	}
	if !errors.Is(b.err, ErrQueueNotFound) {
		t.Fatalf("peer B err=%v, want ErrQueueNotFound", b.err)
	}
	if c.err != nil || c.seq <= 0 {
		t.Fatalf("peer C failed: %+v", c)
	}

	// Verify single-statement SQLITE_BUSY inside a pipeline retries ONLY the
	// rejected statement without duplicating sibling commits.
	inserted2, unblock2 := make(chan struct{}), make(chan struct{})
	var once2, releaseOnce2 sync.Once
	release2 := func() { releaseOnce2.Do(func() { close(unblock2) }) }
	defer release2()
	f.mu.Lock()
	f.insertHook = func() { once2.Do(func() { close(inserted2); <-unblock2 }) }
	f.mu.Unlock()

	holder2 := make(chan error, 1)
	go func() {
		holder2 <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q-hold", OutMessage{Body: []byte("hold-2")})
			return err
		})
	}()
	<-inserted2

	r1, r2 := make(chan sendRes, 1), make(chan sendRes, 1)
	go func() {
		seq, err := e.SendOne(ctx, "q-live", OutMessage{MessageID: "busy-peer-1", Body: []byte("b1")})
		r1 <- sendRes{seq, err}
	}()
	go func() {
		seq, err := e.SendOne(ctx, "q-live", OutMessage{MessageID: "busy-peer-2", Body: []byte("b2")})
		r2 <- sendRes{seq, err}
	}()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := 0
		if tail := e.db.writer.normal.Back(); tail != nil {
			if sg := tail.Value.(*remoteWriteWaiter).send; sg != nil {
				n = len(sg.members)
			}
		}
		e.db.writer.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/2 callers joined busy test sendGroup", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()
	// Fail ONLY the first INSERT in the coalesced pipeline with SQLITE_BUSY.
	f.failInsert.Store(true)
	release2()
	if err := <-holder2; err != nil {
		t.Fatal(err)
	}
	got1, got2 := <-r1, <-r2
	if got1.err != nil || got1.seq <= 0 || got2.err != nil || got2.seq <= 0 {
		t.Fatalf("busy retry peers failed: got1=%+v got2=%+v", got1, got2)
	}
	ms, err := e.Receive(ctx, "q-live", ReceiveOptions{MaxMessages: 10})
	if err != nil || len(ms) != 3 { // peer-a + busy-peer-1 + busy-peer-2
		t.Fatalf("q-live count=%d (err=%v), want exactly 3 (no duplicate commit)", len(ms), err)
	}
}

func TestRemoteWriteGroupPipelineCancellationAndCloseSafety(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, q := range []string{"q-hold", "q-cancel"} {
		if err := e.CreateQueue(ctx, q, QueueConfig{}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendOne(ctx, q, OutMessage{Body: []byte("warm")}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Pre-dispatch cancel: canceled caller is pruned and NEVER inserted.
	inserted, unblock := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(unblock) }) }
	defer release()
	f.mu.Lock()
	f.insertHook = func() { once.Do(func() { close(inserted); <-unblock }) }
	f.mu.Unlock()

	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q-hold", OutMessage{Body: []byte("hold")})
			return err
		})
	}()
	<-inserted

	c1Ctx, cancelC1 := context.WithCancel(ctx)
	errC1, errC2 := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := e.SendOne(c1Ctx, "q-cancel", OutMessage{Body: []byte("canceled-pre-dispatch")})
		errC1 <- err
	}()
	go func() {
		_, err := e.SendOne(ctx, "q-cancel", OutMessage{Body: []byte("live-peer")})
		errC2 <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := 0
		if tail := e.db.writer.normal.Back(); tail != nil {
			if sg := tail.Value.(*remoteWriteWaiter).send; sg != nil {
				n = len(sg.members)
			}
		}
		e.db.writer.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/2 callers joined cancel group", n)
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancelC1()
	if err := <-errC1; !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-dispatch cancel err=%v, want context.Canceled", err)
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()
	release()
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	if err := <-errC2; err != nil {
		t.Fatalf("live peer err=%v", err)
	}
	ms, err := e.Receive(ctx, "q-cancel", ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete})
	if err != nil || len(ms) != 1 || string(ms[0].Body) != "live-peer" {
		t.Fatalf("q-cancel after pre-dispatch cancel: len=%d err=%v (want only live-peer)", len(ms), err)
	}

	// 1b. All-caller pre-dispatch cancel: zero SQL inserts sent for the abandoned group.
	insAll, unbAll := make(chan struct{}), make(chan struct{})
	var onceAll, relAllOnce sync.Once
	relAll := func() { relAllOnce.Do(func() { close(unbAll) }) }
	defer relAll()
	f.mu.Lock()
	f.insertHook = func() { onceAll.Do(func() { close(insAll); <-unbAll }) }
	f.mu.Unlock()

	hAll := make(chan error, 1)
	go func() {
		hAll <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q-hold", OutMessage{Body: []byte("hold-all")})
			return err
		})
	}()
	<-insAll

	allCtx1, cancelAll1 := context.WithCancel(ctx)
	allCtx2, cancelAll2 := context.WithCancel(ctx)
	eAll1, eAll2 := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := e.SendOne(allCtx1, "q-cancel", OutMessage{Body: []byte("drop-1")})
		eAll1 <- err
	}()
	go func() {
		_, err := e.SendOne(allCtx2, "q-cancel", OutMessage{Body: []byte("drop-2")})
		eAll2 <- err
	}()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := 0
		if tail := e.db.writer.normal.Back(); tail != nil {
			if sg := tail.Value.(*remoteWriteWaiter).send; sg != nil {
				n = len(sg.members)
			}
		}
		e.db.writer.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/2 callers joined all-cancel group", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	beforeAllCancel := f.snapshot()
	cancelAll1()
	cancelAll2()
	if err := <-eAll1; !errors.Is(err, context.Canceled) {
		t.Fatalf("all-cancel caller 1 err=%v, want context.Canceled", err)
	}
	if err := <-eAll2; !errors.Is(err, context.Canceled) {
		t.Fatalf("all-cancel caller 2 err=%v, want context.Canceled", err)
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()
	relAll()
	if err := <-hAll; err != nil {
		t.Fatal(err)
	}
	afterAllCancel := f.snapshot()
	if afterAllCancel.MessageInserts != beforeAllCancel.MessageInserts {
		t.Fatalf("all-canceled sendGroup still issued %d inserts, want 0",
			afterAllCancel.MessageInserts-beforeAllCancel.MessageInserts)
	}

	// 2. Post-dispatch cancel: caller receives ErrOutcomeUnknown while live peer succeeds.
	inserted2, unblock2 := make(chan struct{}), make(chan struct{})
	var once2, releaseOnce2 sync.Once
	release2 := func() { releaseOnce2.Do(func() { close(unblock2) }) }
	defer release2()
	f.mu.Lock()
	f.insertHook = func() { once2.Do(func() { close(inserted2); <-unblock2 }) }
	f.mu.Unlock()

	holder2 := make(chan error, 1)
	go func() {
		holder2 <- e.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q-hold", OutMessage{Body: []byte("hold-2")})
			return err
		})
	}()
	<-inserted2

	cPostCtx, cancelPost := context.WithCancel(ctx)
	errPost, errPeer := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := e.SendOne(cPostCtx, "q-cancel", OutMessage{Body: []byte("post-dispatch-cancel")})
		errPost <- err
	}()
	go func() {
		_, err := e.SendOne(ctx, "q-cancel", OutMessage{Body: []byte("post-dispatch-live")})
		errPeer <- err
	}()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := 0
		if tail := e.db.writer.normal.Back(); tail != nil {
			if sg := tail.Value.(*remoteWriteWaiter).send; sg != nil {
				n = len(sg.members)
			}
		}
		e.db.writer.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/2 callers joined post-dispatch cancel group", n)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Hook the pipeline's first insert so we know HTTP is in flight, then cancel cPostCtx.
	pipeInFlight, unblockPipe := make(chan struct{}), make(chan struct{})
	var oncePipe, releasePipeOnce sync.Once
	releasePipe := func() { releasePipeOnce.Do(func() { close(unblockPipe) }) }
	defer releasePipe()
	f.mu.Lock()
	f.insertHook = func() { oncePipe.Do(func() { close(pipeInFlight); <-unblockPipe }) }
	f.mu.Unlock()
	release2()
	if err := <-holder2; err != nil {
		t.Fatal(err)
	}
	<-pipeInFlight
	cancelPost()
	if err := <-errPost; !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("post-dispatch cancel err=%v, want ErrOutcomeUnknown", err)
	}
	releasePipe()
	if err := <-errPeer; err != nil {
		t.Fatalf("live peer after sibling post-dispatch cancel err=%v", err)
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()

	// 3. Close while a sendGroup is waiting returns ErrClosed cleanly without hanging.
	e2, err := Open(ctx, Options{DB: f.dsn, DisableBackground: true, PreserveUnexpiredLeases: true,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e2.SendOne(ctx, "q-cancel", OutMessage{Body: []byte("warm-e2")}); err != nil {
		t.Fatal(err)
	}
	ins3, unb3 := make(chan struct{}), make(chan struct{})
	var once3, rel3Once sync.Once
	rel3 := func() { rel3Once.Do(func() { close(unb3) }) }
	defer rel3()
	f.mu.Lock()
	f.insertHook = func() { once3.Do(func() { close(ins3); <-unb3 }) }
	f.mu.Unlock()

	h3 := make(chan error, 1)
	go func() {
		h3 <- e2.Tx(ctx, func(tx *EngineTx) error {
			_, err := tx.SendOne("q-hold", OutMessage{Body: []byte("hold-3")})
			return err
		})
	}()
	<-ins3
	waiterErr := make(chan error, 1)
	go func() {
		_, err := e2.SendOne(ctx, "q-cancel", OutMessage{Body: []byte("close-waiter")})
		waiterErr <- err
	}()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e2.db.writer.mu.Lock()
		hasSG := e2.db.writer.sendGroups > 0
		e2.db.writer.mu.Unlock()
		if hasSG {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiter did not create sendGroup")
		}
		time.Sleep(5 * time.Millisecond)
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- e2.Close() }()
	select {
	case err := <-waiterErr:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("sendGroup waiter on Close err=%v, want ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sendGroup waiter hung on Close")
	}
	f.mu.Lock()
	f.insertHook = nil
	f.mu.Unlock()
	rel3()
	<-h3
	if err := <-closeDone; err != nil {
		t.Fatalf("e2.Close() failed: %v", err)
	}
}

func TestRemoteExhaustedPreCommitBusyMapsToUnavailable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Confirmed pre-COMMIT SQLITE_BUSY exhaustion (always fails before COMMIT)
	// wraps ErrUnavailable while keeping storageErrorCode == "busy".
	d, _ := remoteDBFailingFirst(t, maxConnAttempts+2)
	e := fakeRemoteEngine(d)
	_, err := e.SendOne(ctx, "q", OutMessage{Body: []byte("busy")})
	if !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("exhausted pre-COMMIT busy err=%v, want ErrUnavailable (not ErrOutcomeUnknown)", err)
	}
	if code := storageErrorCode(err); code != "busy" {
		t.Fatalf("storageErrorCode(err)=%q, want busy", code)
	}

	// 2. Single-statement definite SQLITE_BUSY exhaustion on HTTP Hrana also
	// returns ErrUnavailable rather than generic internal error.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"baton":    nil,
			"base_url": nil,
			"results": []any{
				map[string]any{
					"type": "error",
					"error": map[string]any{
						"message": "database is locked",
						"code":    "SQLITE_BUSY",
					},
				},
			},
		})
	}))
	defer srv.Close()

	sdb, err := openHTTPHranaDB("libsql://" + strings.TrimPrefix(srv.URL, "http://") + "?tls=0")
	if err != nil {
		t.Fatal(err)
	}
	defer sdb.Close()
	rd := &db{sql: sdb, remote: true, dsn: "libsql://" + strings.TrimPrefix(srv.URL, "http://") + "?tls=0"}
	_, execErr := rd.exec(ctx, "INSERT INTO messages(queue,enqueued_at,body) VALUES('q',1,x'')")
	if !errors.Is(execErr, ErrUnavailable) || errors.Is(execErr, ErrOutcomeUnknown) {
		t.Fatalf("exhausted single-stmt SQLITE_BUSY err=%v, want ErrUnavailable (not ErrOutcomeUnknown)", execErr)
	}
	// Cover execFresh, queryFreshWrite (retryRemoteReturning), queryFresh, query, queryRowScan,
	// and wrapExhaustedBusy pass-through/idempotency edges.
	if _, err := rd.execFresh(ctx, "INSERT INTO messages(queue,enqueued_at,body) VALUES('q',1,x'')", func() []any { return nil }); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("execFresh SQLITE_BUSY err=%v, want ErrUnavailable", err)
	}
	if err := rd.queryFreshWrite(ctx, "INSERT INTO messages(queue,enqueued_at,body) VALUES('q',1,x'') RETURNING id", func() []any { return nil }, func(*sql.Rows) error { return nil }); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("queryFreshWrite SQLITE_BUSY err=%v, want ErrUnavailable", err)
	}
	if err := rd.queryFresh(ctx, "SELECT 1", func() []any { return nil }, func(*sql.Rows) error { return nil }); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("queryFresh SQLITE_BUSY err=%v, want ErrUnavailable", err)
	}
	if rows, err := rd.query(ctx, "SELECT 1"); err == nil {
		rows.Close()
		t.Fatal("query expected ErrUnavailable")
	} else if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("query SQLITE_BUSY err=%v, want ErrUnavailable", err)
	}
	var dummy int
	if err := rd.queryRowScan(ctx, []any{&dummy}, "SELECT 1"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("queryRowScan SQLITE_BUSY err=%v, want ErrUnavailable", err)
	}
	if wrapExhaustedBusy(nil) != nil {
		t.Fatal("wrapExhaustedBusy(nil) should be nil")
	}
	if got := wrapExhaustedBusy(execErr); !errors.Is(got, ErrUnavailable) || got.Error() != execErr.Error() {
		t.Fatalf("wrapExhaustedBusy should not double-wrap ErrUnavailable: %v", got)
	}
	plainErr := errors.New("other error")
	if got := wrapExhaustedBusy(plainErr); !errors.Is(got, plainErr) || errors.Is(got, ErrUnavailable) {
		t.Fatalf("wrapExhaustedBusy should leave non-busy error untouched: %v", got)
	}
	if got := execErr.Error(); !strings.Contains(got, ErrUnavailable.Error()) {
		t.Fatalf("unavailableRemoteError.Error()=%q missing sentinel", got)
	}
}

// TestRemoteSendConcurrencySublinearScaling enforces the non-linear concurrency
// scaling requirement across all common remote SendOne workloads: within the
// bounded pipeline window (C=16 at realistic WAN RTT with background maintenance
// enabled), total wall time and write round trips must remain sub-linear rather
// than scaling as O(N * RTT). Any path that silently falls back to serialized
// interactive transactions will violate both the wall-time and HTTP-request gates.
func TestRemoteSendConcurrencySublinearScaling(t *testing.T) {
	const (
		rtt        = 80 * time.Millisecond
		conc       = 16
		maxSublin  = 900 * time.Millisecond // linear 1-RTT floor is 16*80ms = 1,280ms; old 4-RTT was 5,120ms
		maxWriteRq = 8                      // 1 lead + 1-2 coalesced pipelines (+ up to 4 bg read probes) << 16
	)

	runBurst := func(t *testing.T, f *sqliteHranaFixture, maxReqs int, wantZeroBegins bool, fn func(i int) error) (time.Duration, sqliteHranaStats, sqliteHranaStats) {
		t.Helper()
		f.delay.Store(int64(rtt))
		defer f.delay.Store(0)
		before := f.snapshot()
		start := time.Now()
		var wg sync.WaitGroup
		errs := make(chan error, conc)
		for i := 0; i < conc; i++ {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := fn(i); err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		after := f.snapshot()
		close(errs)
		for err := range errs {
			t.Fatalf("burst member failed: %v", err)
		}
		if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks {
			t.Fatalf("burst hit busy=%d rollbacks=%d", after.Busy-before.Busy, after.Rollbacks-before.Rollbacks)
		}
		if wantZeroBegins && after.Begins != before.Begins {
			t.Fatalf("burst opened %d interactive BEGINs, want 0 (escaped fast path)", after.Begins-before.Begins)
		}
		if maxReqs > 0 && after.Requests-before.Requests > maxReqs {
			t.Fatalf("burst issued %d HTTP requests for C=%d, want <= %d (linear scaling regression)",
				after.Requests-before.Requests, conc, maxReqs)
		}
		if elapsed > maxSublin {
			t.Fatalf("burst C=%d @ %v RTT took %v, want <= %v (linear floor=%v)",
				conc, rtt, elapsed, maxSublin, time.Duration(conc)*rtt)
		}
		t.Logf("sublinear C=%d @ %v RTT: wall=%v http_reqs=%d inserts=%d begins=%d batches=%d busy=%d",
			conc, rtt, elapsed.Round(time.Millisecond),
			after.Requests-before.Requests, after.MessageInserts-before.MessageInserts,
			after.Begins-before.Begins, after.Batches-before.Batches, after.Busy-before.Busy)
		return elapsed, before, after
	}

	t.Run("direct_group_fifo_with_props_and_ttl", func(t *testing.T) {
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, false)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		if err := e.CreateQueue(ctx, "orders", QueueConfig{Ordering: OrderGroupFIFO, DefaultTTLMs: 60_000}); err != nil {
			t.Fatal(err)
		}
		// Warm route once and drain.
		if _, err := e.SendOne(ctx, "orders", OutMessage{GroupID: "w", Body: []byte("warm")}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Receive(ctx, "orders", ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil {
			t.Fatal(err)
		}

		runBurst(t, f, maxWriteRq, true, func(i int) error {
			seq, err := e.SendOne(ctx, "orders", OutMessage{
				MessageID:  fmt.Sprintf("ord-%d", i),
				GroupID:    fmt.Sprintf("g-%d", i%4),
				Subject:    "order.created",
				Properties: map[string]string{"region": "eu", "slot": strconv.Itoa(i)},
				TTLMs:      30_000,
				Body:       []byte(fmt.Sprintf("payload-%d", i)),
			})
			if err != nil {
				return err
			}
			if seq <= 0 {
				return fmt.Errorf("seq=%d", seq)
			}
			return nil
		})
		st, err := e.Stats(ctx, "orders")
		if err != nil || st.Active != conc {
			t.Fatalf("orders stats=%+v err=%v, want active=%d", st, err, conc)
		}
	})

	t.Run("topic_multi_sub_broadcast_with_filters_body_json_and_ttl", func(t *testing.T) {
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, false)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		// 4 subscriptions: 3 match every burst message (all + eu + high-value JSON),
		// 1 does not match (ap). Also give sub_high a custom DefaultTTLMs + GroupFIFO.
		if err := e.Subscribe(ctx, "events", "events.all", nil); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(ctx, "events", "events.eu", &Filter{Expr: `subject == "eu"`}); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(ctx, "events", "events.high", &Filter{Expr: `body_json.amount >= 100 && properties["tier"] == "pro"`}); err != nil {
			t.Fatal(err)
		}
		if err := e.CreateQueue(ctx, "events.high", QueueConfig{Kind: "subscription", Ordering: OrderGroupFIFO, DefaultTTLMs: 15_000}); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(ctx, "events", "events.ap", &Filter{Expr: `subject == "ap"`}); err != nil {
			t.Fatal(err)
		}

		// Warm once and drain.
		if _, err := e.SendOne(ctx, "events", OutMessage{
			Subject:     "eu",
			GroupID:     "g0",
			ContentType: "application/json",
			Properties:  map[string]string{"tier": "pro"},
			Body:        []byte(`{"amount":200}`),
		}); err != nil {
			t.Fatal(err)
		}
		for _, sub := range []string{"events.all", "events.eu", "events.high"} {
			if ms, err := e.Receive(ctx, sub, ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil || len(ms) != 1 {
				t.Fatalf("drain warm %s: len=%d err=%v", sub, len(ms), err)
			}
		}

		runBurst(t, f, maxWriteRq, true, func(i int) error {
			seq, err := e.SendOne(ctx, "events", OutMessage{
				MessageID:   fmt.Sprintf("ev-%d", i),
				Subject:     "eu",
				GroupID:     fmt.Sprintf("grp-%d", i%4),
				ContentType: "application/json",
				Properties:  map[string]string{"tier": "pro"},
				Body:        []byte(fmt.Sprintf(`{"amount":%d}`, 100+i)),
			})
			if err != nil {
				return err
			}
			if seq <= 0 {
				return fmt.Errorf("seq=%d", seq)
			}
			return nil
		})
		for _, sub := range []string{"events.all", "events.eu", "events.high"} {
			st, err := e.Stats(ctx, sub)
			if err != nil || st.Active != conc {
				t.Fatalf("%s active=%d err=%v, want %d", sub, st.Active, err, conc)
			}
		}
		if st, err := e.Stats(ctx, "events.ap"); err != nil || st.Total != 0 {
			t.Fatalf("events.ap stats=%+v err=%v, want 0", st, err)
		}
	})

	t.Run("topic_zero_match_stays_off_writer_and_parallel", func(t *testing.T) {
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, false)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		if err := e.Subscribe(ctx, "alerts", "alerts.crit", &Filter{Expr: `subject == "critical"`}); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(ctx, "alerts", "alerts.warn", &Filter{Expr: `subject == "warning"`}); err != nil {
			t.Fatal(err)
		}
		// Warm cache with a 0-match publish.
		if seq, err := e.SendOne(ctx, "alerts", OutMessage{Subject: "debug", Body: []byte("warm")}); err != nil || seq != 0 {
			t.Fatalf("warm zero-match: seq=%d err=%v", seq, err)
		}

		_, before, after := runBurst(t, f, 0, true, func(i int) error {
			seq, err := e.SendOne(ctx, "alerts", OutMessage{
				Subject: "info",
				Body:    []byte(fmt.Sprintf("noop-%d", i)),
			})
			if err != nil {
				return err
			}
			if seq != 0 {
				return fmt.Errorf("zero-match returned seq=%d, want 0", seq)
			}
			return nil
		})
		if after.MessageInserts != before.MessageInserts || after.Batches != before.Batches {
			t.Fatalf("zero-match burst wrote data: inserts=%d batches=%d",
				after.MessageInserts-before.MessageInserts, after.Batches-before.Batches)
		}
	})

	t.Run("dedup_queue_distinct_and_duplicate_sublinear", func(t *testing.T) {
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, false)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		if err := e.CreateQueue(ctx, "dedup-q", QueueConfig{DedupWindowMs: 60_000}); err != nil {
			t.Fatal(err)
		}
		// Warm route once.
		if _, err := e.SendOne(ctx, "dedup-q", OutMessage{MessageID: "warm", Body: []byte("w")}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Receive(ctx, "dedup-q", ReceiveOptions{MaxMessages: 4, Mode: ReceiveAndDelete}); err != nil {
			t.Fatal(err)
		}

		// 16 distinct MessageIDs concurrently -> sublinear via pipelined transactional batches.
		distinctSeqs := make([]int64, conc)
		runBurst(t, f, maxWriteRq, false, func(i int) error {
			seq, err := e.SendOne(ctx, "dedup-q", OutMessage{
				MessageID: fmt.Sprintf("uniq-%d", i),
				Body:      []byte(fmt.Sprintf("body-%d", i)),
			})
			if err != nil {
				return err
			}
			distinctSeqs[i] = seq
			return nil
		})
		seen := make(map[int64]bool, conc)
		for _, s := range distinctSeqs {
			if s <= 0 || seen[s] {
				t.Fatalf("distinct dedup seq invalid/duplicate: %v", distinctSeqs)
			}
			seen[s] = true
		}

		// 16 identical MessageIDs concurrently -> sublinear collapse to 1 row.
		dupSeqs := make([]int64, conc)
		runBurst(t, f, maxWriteRq, false, func(i int) error {
			seq, err := e.SendOne(ctx, "dedup-q", OutMessage{
				MessageID: "same-key",
				Body:      []byte("identical-body"),
			})
			if err != nil {
				return err
			}
			dupSeqs[i] = seq
			return nil
		})
		for i := 1; i < conc; i++ {
			if dupSeqs[i] != dupSeqs[0] || dupSeqs[0] <= 0 {
				t.Fatalf("concurrent dedup did not collapse: %v", dupSeqs)
			}
		}
		// Conflicting body on same-key returns ErrDedupConflict in 1 RTT.
		if _, err := e.SendOne(ctx, "dedup-q", OutMessage{MessageID: "same-key", Body: []byte("different-body")}); !errors.Is(err, ErrDedupConflict) {
			t.Fatalf("dedup conflict err=%v, want ErrDedupConflict", err)
		}
		if st, err := e.Stats(ctx, "dedup-q"); err != nil || st.Active != conc+1 {
			t.Fatalf("dedup-q active=%d err=%v, want %d", st.Active, err, conc+1)
		}
	})

	t.Run("cold_cache_topic_burst_sublinear", func(t *testing.T) {
		f := newSQLiteHranaFixture(t)
		e := f.openEngine(t, false)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		// Subscribe without sending ANY warm-up message (tcache is completely cold).
		if err := e.Subscribe(ctx, "cold-topic", "cold.a", nil); err != nil {
			t.Fatal(err)
		}
		if err := e.Subscribe(ctx, "cold-topic", "cold.b", &Filter{Expr: `subject == "go"`}); err != nil {
			t.Fatal(err)
		}

		// Singleflight read-pool warm-up (1 RTT) + coalesced multi-sub INSERT pipeline (1-2 RTT).
		runBurst(t, f, maxWriteRq+1, true, func(i int) error {
			seq, err := e.SendOne(ctx, "cold-topic", OutMessage{
				MessageID: fmt.Sprintf("cold-%d", i),
				Subject:   "go",
				Body:      []byte(fmt.Sprintf("cold-body-%d", i)),
			})
			if err != nil {
				return err
			}
			if seq <= 0 {
				return fmt.Errorf("seq=%d", seq)
			}
			return nil
		})
		for _, sub := range []string{"cold.a", "cold.b"} {
			if st, err := e.Stats(ctx, sub); err != nil || st.Active != conc {
				t.Fatalf("cold %s active=%d err=%v, want %d", sub, st.Active, err, conc)
			}
		}
	})
}

// TestRemoteHTTPHranaSemanticParity runs the core functional, filter, ordering,
// TTL, dedup, scheduling, lifecycle, and settlement contracts on BOTH local
// SQLite and remote HTTP Hrana (exercising all 1-RTT fast paths, multi-sub
// fan-out, 0-match read fence, cold warm-up, and pipelined dedup) and verifies
// identical caller-observable semantics across backends.
func TestRemoteHTTPHranaSemanticParity(t *testing.T) {
	type backendFactory func(t *testing.T, nowFn func() int64) (*Engine, func(sqlStmt string, args ...any) error)
	backends := []struct {
		name   string
		remote bool
		open   backendFactory
	}{
		{
			name:   "local_sqlite",
			remote: false,
			open: func(t *testing.T, nowFn func() int64) (*Engine, func(string, ...any) error) {
				t.Helper()
				e, err := Open(context.Background(), Options{
					DB:                "file:" + filepath.Join(t.TempDir(), "local.db"),
					DisableBackground: true,
					Now:               nowFn,
					Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				return e, func(stmt string, args ...any) error {
					_, err := e.db.exec(context.Background(), stmt, args...)
					return err
				}
			},
		},
		{
			name:   "remote_http_hrana",
			remote: true,
			open: func(t *testing.T, nowFn func() int64) (*Engine, func(string, ...any) error) {
				t.Helper()
				f := newSQLiteHranaFixture(t)
				e, err := Open(context.Background(), Options{
					DB:                      f.dsn,
					DisableBackground:       true,
					PreserveUnexpiredLeases: true,
					Now:                     nowFn,
					Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				if !e.db.isRemoteHTTP() {
					t.Fatal("expected HTTP Hrana remote engine")
				}
				return e, func(stmt string, args ...any) error {
					_, err := f.db.ExecContext(context.Background(), stmt, args...)
					return err
				}
			},
		},
	}

	for _, b := range backends {
		b := b
		t.Run(b.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			var clock atomic.Int64
			clock.Store(1_700_000_000_000) // 2023-11-14T22:13:20Z (Second == 20)
			e, rawExec := b.open(t, clock.Load)

			// 1. All fields round-trip including embedded NULs, Unicode, empty & nil body.
			if err := e.CreateQueue(ctx, "fields", QueueConfig{}); err != nil {
				t.Fatal(err)
			}
			in := OutMessage{
				Body:          []byte("body \x00\x01 \U0001f680 \u4e2d\u6587 \xff\xfe"),
				MessageID:     "msg-123\x00tail",
				GroupID:       "grp\x00A",
				CorrelationID: "corr\x009",
				ReplyTo:       "reply\x00q",
				Subject:       "orders.eu\x00new",
				ContentType:   "application/json",
				Properties:    map[string]string{"tenant": "acme", "\u952e": "\u503c\U0001f680", "empty": ""},
			}
			if _, err := e.SendOne(ctx, "fields", in); err != nil {
				t.Fatalf("send all fields: %v", err)
			}
			if _, err := e.SendOne(ctx, "fields", OutMessage{Body: nil}); err != nil {
				t.Fatalf("send nil body: %v", err)
			}
			if _, err := e.SendOne(ctx, "fields", OutMessage{Body: []byte{}}); err != nil {
				t.Fatalf("send empty body: %v", err)
			}
			got, err := e.Receive(ctx, "fields", ReceiveOptions{MaxMessages: 1})
			if err != nil || len(got) != 1 {
				t.Fatalf("recv fields: len=%d err=%v", len(got), err)
			}
			m := got[0]
			if !bytes.Equal(m.Body, in.Body) || m.MessageID != in.MessageID || m.GroupID != in.GroupID ||
				m.CorrelationID != in.CorrelationID || m.ReplyTo != in.ReplyTo || m.Subject != in.Subject ||
				m.ContentType != in.ContentType || !reflect.DeepEqual(m.Properties, in.Properties) {
				t.Fatalf("fields mismatch:\ngot  %+v\nwant %+v", m, in)
			}
			if err := e.Complete(ctx, "fields", m.SeqNumber, m.LockToken); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				em, err := e.Receive(ctx, "fields", ReceiveOptions{MaxMessages: 1, Mode: ReceiveAndDelete})
				if err != nil || len(em) != 1 || len(em[0].Body) != 0 {
					t.Fatalf("empty/nil body %d: got=%+v err=%v", i, em, err)
				}
			}

			// 2. Multi-sub topic fan-out + complex filters (subject_parts, properties,
			//    body_json, body_text, fail-closed bad JSON, 0-match no-op, re-subscribe,
			//    external filter drift, and per-sub DefaultTTLMs).
			if err := e.Subscribe(ctx, "orders", "orders.all", nil); err != nil {
				t.Fatal(err)
			}
			if err := e.Subscribe(ctx, "orders", "orders.eu", &Filter{Expr: `len(subject_parts) >= 2 && subject_parts[1] == "eu"`}); err != nil {
				t.Fatal(err)
			}
			if err := e.Subscribe(ctx, "orders", "orders.big", &Filter{Expr: `body_json.amount > 100 && properties["vip"] == "true"`}); err != nil {
				t.Fatal(err)
			}
			if err := e.CreateQueue(ctx, "orders.big", QueueConfig{Kind: "subscription", DefaultTTLMs: 5_000}); err != nil {
				t.Fatal(err)
			}
			if err := e.Subscribe(ctx, "orders", "orders.text", &Filter{Expr: `body_text contains "URGENT"`}); err != nil {
				t.Fatal(err)
			}
			// Matches orders.all, orders.eu, orders.big (3 subs at once!)
			seqMulti, err := e.SendOne(ctx, "orders", OutMessage{
				Subject:     "order.eu.created",
				ContentType: "application/json",
				Properties:  map[string]string{"vip": "true"},
				Body:        []byte(`{"amount":250}`),
			})
			if err != nil || seqMulti <= 0 {
				t.Fatalf("multi-sub send: seq=%d err=%v", seqMulti, err)
			}
			// Verify per-sub DefaultTTLMs ceiling applied to orders.big (5s) vs unlimited on orders.all (0).
			allPeek, err := e.Peek(ctx, "orders.all", PeekOptions{Max: 5})
			if err != nil || len(allPeek) != 1 || allPeek[0].ExpiresAtMs != 0 {
				t.Fatalf("orders.all peek=%+v err=%v", allPeek, err)
			}
			bigPeek, err := e.Peek(ctx, "orders.big", PeekOptions{Max: 5})
			if err != nil || len(bigPeek) != 1 || bigPeek[0].ExpiresAtMs != clock.Load()+5_000 {
				t.Fatalf("orders.big peek=%+v want expires=%d err=%v", bigPeek, clock.Load()+5_000, err)
			}
			// SendOrder returns last matched sub's seq (sorted: orders.all < orders.big < orders.eu -> orders.eu).
			euPeek, err := e.Peek(ctx, "orders.eu", PeekOptions{Max: 5})
			if err != nil || len(euPeek) != 1 || euPeek[0].SeqNumber != seqMulti {
				t.Fatalf("orders.eu peek=%+v want seq=%d err=%v", euPeek, seqMulti, err)
			}
			// Fail-closed bad JSON body must not route to orders.big, only orders.all + orders.text.
			if _, err := e.SendOne(ctx, "orders", OutMessage{
				Subject:     "order.us.created",
				ContentType: "application/json",
				Properties:  map[string]string{"vip": "true"},
				Body:        []byte(`not-json URGENT`),
			}); err != nil {
				t.Fatal(err)
			}
			if st, err := e.Stats(ctx, "orders.text"); err != nil || st.Active != 1 {
				t.Fatalf("orders.text active=%d err=%v, want 1", st.Active, err)
			}
			if st, err := e.Stats(ctx, "orders.big"); err != nil || st.Active != 1 {
				t.Fatalf("orders.big should fail-closed on bad JSON: active=%d err=%v", st.Active, err)
			}
			// Re-subscribe orders.all with narrow filter -> 0-match publish returns (0, nil).
			if err := e.Subscribe(ctx, "orders", "orders.all", &Filter{Expr: `subject == "only-this"`}); err != nil {
				t.Fatal(err)
			}
			if seq, err := e.SendOne(ctx, "orders", OutMessage{Subject: "unmatched", Body: []byte("drop")}); err != nil || seq != 0 {
				t.Fatalf("zero-match publish: seq=%d err=%v, want 0/nil", seq, err)
			}
			// External filter drift on cached zero-match topic must be detected and routed.
			if err := rawExec(`UPDATE subscriptions SET filter_json=NULL WHERE topic='orders' AND subscription='orders.all'`); err != nil {
				t.Fatal(err)
			}
			if seq, err := e.SendOne(ctx, "orders", OutMessage{Subject: "after-drift", Body: []byte("caught")}); err != nil || seq <= 0 {
				t.Fatalf("post-drift publish: seq=%d err=%v, want >0/nil", seq, err)
			}

			// 3. Time-dependent filter (enqueued_at / visible_at) + Schedule + Cancel.
			if err := e.Subscribe(ctx, "timed", "timed.delayed", &Filter{Expr: `visible_at - enqueued_at >= minutes(5)`}); err != nil {
				t.Fatal(err)
			}
			if seq, err := e.SendOne(ctx, "timed", OutMessage{Body: []byte("immediate")}); err != nil || seq != 0 {
				t.Fatalf("immediate send against delay filter: seq=%d err=%v, want 0", seq, err)
			}
			schedAt := clock.Load() + (10 * time.Minute).Milliseconds()
			schedSeq, err := e.Schedule(ctx, "timed", OutMessage{Body: []byte("delayed"), TTLMs: 30_000}, schedAt)
			if err != nil || schedSeq <= 0 {
				t.Fatalf("scheduled send against delay filter: seq=%d err=%v", schedSeq, err)
			}
			sp, err := e.Peek(ctx, "timed.delayed", PeekOptions{State: StateScheduled})
			if err != nil || len(sp) != 1 || sp[0].VisibleAtMs != schedAt || sp[0].ExpiresAtMs != schedAt+30_000 {
				t.Fatalf("scheduled peek=%+v err=%v", sp, err)
			}
			if err := e.Cancel(ctx, "timed.delayed", schedSeq); err != nil {
				t.Fatalf("cancel scheduled: %v", err)
			}

			// 4. Ordering modes: GroupFIFO (required GroupID + per-group HOL) & StrictFIFO.
			if err := e.CreateQueue(ctx, "gfifo", QueueConfig{Ordering: OrderGroupFIFO}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "gfifo", OutMessage{Body: []byte("no-group")}); !errors.Is(err, ErrGroupRequired) {
				t.Fatalf("missing group err=%v, want ErrGroupRequired", err)
			}
			if _, err := e.SendOne(ctx, "gfifo", OutMessage{GroupID: "A", Body: []byte("a1")}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "gfifo", OutMessage{GroupID: "A", Body: []byte("a2")}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "gfifo", OutMessage{GroupID: "B", Body: []byte("b1")}); err != nil {
				t.Fatal(err)
			}
			g1, err := e.Receive(ctx, "gfifo", ReceiveOptions{MaxMessages: 1})
			if err != nil || len(g1) != 1 || string(g1[0].Body) != "a1" {
				t.Fatalf("gfifo 1st=%+v err=%v", g1, err)
			}
			// Group A is locked, so 2nd receive must skip a2 and deliver b1.
			g2, err := e.Receive(ctx, "gfifo", ReceiveOptions{MaxMessages: 1})
			if err != nil || len(g2) != 1 || string(g2[0].Body) != "b1" {
				t.Fatalf("gfifo 2nd=%+v err=%v, want b1", g2, err)
			}
			// Complete a1 -> now a2 unlocks.
			if err := e.Complete(ctx, "gfifo", g1[0].SeqNumber, g1[0].LockToken); err != nil {
				t.Fatal(err)
			}
			g3, err := e.Receive(ctx, "gfifo", ReceiveOptions{MaxMessages: 1})
			if err != nil || len(g3) != 1 || string(g3[0].Body) != "a2" {
				t.Fatalf("gfifo 3rd=%+v err=%v, want a2", g3, err)
			}

			// 5. Dedup semantics (direct + topic): replay, conflict (SendOne vs 1-msg Send),
			//    content-addressed empty MessageID, window expiry.
			if err := e.CreateQueue(ctx, "dd", QueueConfig{DedupWindowMs: 10_000}); err != nil {
				t.Fatal(err)
			}
			d1, err := e.SendOne(ctx, "dd", OutMessage{MessageID: "k1", Body: []byte("v1")})
			if err != nil || d1 <= 0 {
				t.Fatalf("dedup 1: %d %v", d1, err)
			}
			d2, err := e.SendOne(ctx, "dd", OutMessage{MessageID: "k1", Body: []byte("v1")})
			if err != nil || d2 != d1 {
				t.Fatalf("dedup replay: got=%d want=%d err=%v", d2, d1, err)
			}
			if _, err := e.SendOne(ctx, "dd", OutMessage{MessageID: "k1", Body: []byte("v2")}); !errors.Is(err, ErrDedupConflict) {
				t.Fatalf("SendOne dedup conflict=%v, want ErrDedupConflict", err)
			}
			// 1-message batch Send must return ([]int64{0}, nil) on conflict, matching local contract.
			batchSeqs, err := e.Send(ctx, "dd", OutMessage{MessageID: "k1", Body: []byte("v2")})
			if err != nil || len(batchSeqs) != 1 || batchSeqs[0] != 0 {
				t.Fatalf("Send(1-msg) dedup conflict: seqs=%v err=%v, want [0]/nil", batchSeqs, err)
			}
			// Content-addressed empty MessageID dedup.
			c1, err := e.SendOne(ctx, "dd", OutMessage{Body: []byte("same-content")})
			if err != nil || c1 <= 0 {
				t.Fatal(err)
			}
			c2, err := e.SendOne(ctx, "dd", OutMessage{Body: []byte("same-content")})
			if err != nil || c2 != c1 {
				t.Fatalf("content dedup: %d != %d err=%v", c2, c1, err)
			}
			// Dedup on a filtered topic subscription.
			if err := e.Subscribe(ctx, "dd-topic", "dd-topic.sub", &Filter{Expr: `subject == "pay"`}); err != nil {
				t.Fatal(err)
			}
			if err := e.CreateQueue(ctx, "dd-topic.sub", QueueConfig{Kind: "subscription", DedupWindowMs: 10_000}); err != nil {
				t.Fatal(err)
			}
			td1, err := e.SendOne(ctx, "dd-topic", OutMessage{Subject: "pay", MessageID: "tk1", Body: []byte("p1")})
			if err != nil || td1 <= 0 {
				t.Fatalf("topic dedup 1: %d %v", td1, err)
			}
			td2, err := e.SendOne(ctx, "dd-topic", OutMessage{Subject: "pay", MessageID: "tk1", Body: []byte("p1")})
			if err != nil || td2 != td1 {
				t.Fatalf("topic dedup replay: %d != %d err=%v", td2, td1, err)
			}
			if _, err := e.SendOne(ctx, "dd-topic", OutMessage{Subject: "pay", MessageID: "tk1", Body: []byte("p2")}); !errors.Is(err, ErrDedupConflict) {
				t.Fatalf("topic dedup conflict=%v, want ErrDedupConflict", err)
			}
			// Advance past dedup window -> same key inserts a fresh row.
			clock.Add(15_000)
			d3, err := e.SendOne(ctx, "dd", OutMessage{MessageID: "k1", Body: []byte("v2")})
			if err != nil || d3 <= d1 {
				t.Fatalf("post-window dedup send: d3=%d d1=%d err=%v", d3, d1, err)
			}

			// 6. Fixed-lifetime subscription expiry mid-flight.
			if err := e.SubscribeWithOptions(ctx, "ephem", "ephem.short", nil, SubscribeOptions{TTLMs: 5_000}); err != nil {
				t.Fatal(err)
			}
			if err := e.Subscribe(ctx, "ephem", "ephem.perm", nil); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "ephem", OutMessage{Body: []byte("before-exp")}); err != nil {
				t.Fatal(err)
			}
			clock.Add(6_000)
			if _, err := e.SendOne(ctx, "ephem", OutMessage{Body: []byte("after-exp")}); err != nil {
				t.Fatal(err)
			}
			if st, err := e.Stats(ctx, "ephem.perm"); err != nil || st.Active != 2 {
				t.Fatalf("ephem.perm active=%d err=%v, want 2", st.Active, err)
			}
			if _, err := e.Stats(ctx, "ephem.short"); !errors.Is(err, ErrQueueNotFound) {
				t.Fatalf("expired sub stats err=%v, want ErrQueueNotFound", err)
			}

			// 7. Settlement verbs + AttemptID replay + force delete race leaves 0 orphans.
			if err := e.CreateQueue(ctx, "settle", QueueConfig{MaxDeliveryCount: 3}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.SendOne(ctx, "settle", OutMessage{Body: []byte("s1")}); err != nil {
				t.Fatal(err)
			}
			r1, err := e.Receive(ctx, "settle", ReceiveOptions{MaxMessages: 1, AttemptID: "att-parity"})
			if err != nil || len(r1) != 1 {
				t.Fatalf("attempt recv: %+v %v", r1, err)
			}
			r2, err := e.Receive(ctx, "settle", ReceiveOptions{MaxMessages: 1, AttemptID: "att-parity"})
			if err != nil || len(r2) != 1 || r2[0].LockToken != r1[0].LockToken || r2[0].DeliveryCount != r1[0].DeliveryCount {
				t.Fatalf("attempt replay mismatch: %+v vs %+v (err=%v)", r2, r1, err)
			}
			if err := e.Defer(ctx, "settle", r1[0].SeqNumber, r1[0].LockToken); err != nil {
				t.Fatal(err)
			}
			def, err := e.ReceiveDeferred(ctx, "settle", r1[0].SeqNumber)
			if err != nil || len(def) != 1 {
				t.Fatalf("receive deferred: %+v %v", def, err)
			}
			if err := e.Complete(ctx, "settle", def[0].SeqNumber, def[0].LockToken); err != nil {
				t.Fatal(err)
			}
			if err := e.Complete(ctx, "settle", def[0].SeqNumber, def[0].LockToken); err != nil {
				t.Fatalf("idempotent complete replay: %v", err)
			}
		})
	}
}

func TestRemoteSendCoalescingAndFastPathEdgeCases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. sendMergeSize & pipeline row helper unit coverage.
	if _, ok := sendMergeSize(nil); ok {
		t.Fatal("sendMergeSize(nil) should be false")
	}
	if _, ok := sendMergeSize(&sendOneFastPlan{body: make([]byte, maxSendPipelineBytes)}); ok {
		t.Fatal("oversized body should exceed maxSendPipelineBytes")
	}
	if n, ok := sendMergeSize(&sendOneFastPlan{
		dedup:  true,
		roster: []fastTopicSubFence{{name: "t.a", filterJSON: `{"subject":"a"}`}},
	}); !ok || n <= 1024 {
		t.Fatalf("dedup sendMergeSize n=%d ok=%v", n, ok)
	}
	if s, ok := pipelineRowQueueName("q1"); !ok || s != "q1" {
		t.Fatalf("pipelineRowQueueName(string) = %q, %v", s, ok)
	}
	if s, ok := pipelineRowQueueName([]byte("q2")); !ok || s != "q2" {
		t.Fatalf("pipelineRowQueueName([]byte) = %q, %v", s, ok)
	}
	if _, ok := pipelineRowQueueName(42); ok {
		t.Fatal("pipelineRowQueueName(int) should fail")
	}
	if s, valid, ok := pipelineRowNullableString(nil); !ok || valid || s != "" {
		t.Fatalf("pipelineRowNullableString(nil) = %q %v %v", s, valid, ok)
	}
	if s, valid, ok := pipelineRowNullableString("h1"); !ok || !valid || s != "h1" {
		t.Fatalf("pipelineRowNullableString(string) = %q %v %v", s, valid, ok)
	}
	if s, valid, ok := pipelineRowNullableString([]byte("h2")); !ok || !valid || s != "h2" {
		t.Fatalf("pipelineRowNullableString([]byte) = %q %v %v", s, valid, ok)
	}
	if _, _, ok := pipelineRowNullableString(123); ok {
		t.Fatal("pipelineRowNullableString(int) should fail")
	}

	// 2. Local engine skips remote fast/coalesce paths cleanly.
	localEng, err := Open(ctx, Options{DB: ":memory:", DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer localEng.Close()
	if _, ok := localEng.planSendOneFastRemote(ctx, "q", OutMessage{}, 0, StateActive); ok {
		t.Fatal("local engine should not build remote fast plan")
	}
	if _, _, outcome, _, err := localEng.coalesceFastSend(ctx, &sendOneFastPlan{}); outcome != sendCoalesceSkipped || err != nil {
		t.Fatalf("local coalesceFastSend outcome=%v err=%v", outcome, err)
	}

	// Direct unit tests of applyPipelinedTopicResult & applyPipelinedDedupResult
	// for fence miss, malformed shapes, StateScheduled, dedup replay, and conflict.
	g := &sendGroup{e: localEng}
	notified := map[string]int{}
	addNotify := func(q string) { notified[q]++ }
	topicPlan := &sendOneFastPlan{
		routeName: "tp",
		fanout:    true,
		forced:    StateScheduled,
		matched:   []fastTopicMatched{{name: "tp.a"}, {name: "tp.b"}},
	}
	tm := &sendMember{plan: topicPlan}
	if r := g.applyPipelinedTopicResult(tm, libsqlcompat.PipelineStepResult{}, addNotify); r.outcome != sendCoalesceFallbackToTx || !r.invalidate {
		t.Fatalf("topic 0 rows=%+v, want fallback+invalidate", r)
	}
	if r := g.applyPipelinedTopicResult(tm, libsqlcompat.PipelineStepResult{Rows: [][]any{{int64(1), "tp.a"}}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("topic short rows=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedTopicResult(tm, libsqlcompat.PipelineStepResult{Rows: [][]any{{int64(1)}, {int64(2)}}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("topic narrow rows=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedTopicResult(tm, libsqlcompat.PipelineStepResult{Rows: [][]any{{int64(0), "tp.a"}, {int64(2), "tp.b"}}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("topic invalid seq=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedTopicResult(tm, libsqlcompat.PipelineStepResult{Rows: [][]any{{int64(1), "tp.a"}, {int64(2), "tp.other"}}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("topic missing last=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedTopicResult(tm, libsqlcompat.PipelineStepResult{Rows: [][]any{{int64(11), "tp.a"}, {int64(12), "tp.b"}}}, addNotify); r.err != nil || r.seq != 12 {
		t.Fatalf("topic scheduled ok=%+v, want seq 12", r)
	}

	dedupPlan := &sendOneFastPlan{
		routeName:   "dq",
		targetQueue: "dq",
		dedup:       true,
		dedupHash:   "hash-a",
		forced:      StateScheduled,
	}
	dm := &sendMember{plan: dedupPlan}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: make([][][]any, 3)}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("dedup wrong batch len=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(1), "extra"}}, nil, nil, nil}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("dedup bad insert width=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(0)}}, nil, nil, nil}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("dedup bad insert seq=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(21)}}, nil, nil, nil}}, addNotify); r.err != nil || r.seq != 21 {
		t.Fatalf("dedup scheduled insert=%+v, want seq 21", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: make([][][]any, 5)}, addNotify); r.outcome != sendCoalesceFallbackToTx || !r.invalidate {
		t.Fatalf("dedup fence miss=%+v, want fallback+invalidate", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, nil, {{int64(1)}}, nil}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("dedup bad lookup width=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, nil, {{int64(0), "hash-a"}}, nil}}, addNotify); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("dedup bad lookup seq=%+v, want ErrOutcomeUnknown", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, nil, {{int64(33), "hash-a"}}, nil}}, addNotify); r.err != nil || r.seq != 33 || r.conflict {
		t.Fatalf("dedup replay=%+v, want seq 33", r)
	}
	if r := g.applyPipelinedDedupResult(dm, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, nil, {{int64(33), "hash-other"}}, nil}}, addNotify); r.err != nil || !r.conflict {
		t.Fatalf("dedup conflict=%+v, want conflict=true", r)
	}

	// 3. buildNoopFenceArgs & buildDedupSteps(forceNoop=true) coverage.
	if args := (&sendOneFastPlan{targetQueue: "q", forced: StateActive}).buildNoopFenceArgs(); len(args) != 18 {
		t.Fatalf("direct noop args len=%d, want 18", len(args))
	}
	if args := (&sendOneFastPlan{fanout: true, topic: "t", forced: StateActive, matched: []fastTopicMatched{{name: "t.1"}}, roster: []fastTopicSubFence{{name: "t.1"}}}).buildNoopFenceArgs(); len(args) == 0 {
		t.Fatal("single-sub topic noop args empty")
	}
	if args := (&sendOneFastPlan{fanout: true, topic: "t", forced: StateActive, matched: []fastTopicMatched{{name: "t.1"}, {name: "t.2"}}, roster: []fastTopicSubFence{{name: "t.1"}, {name: "t.2"}}}).buildNoopFenceArgs(); len(args) == 0 {
		t.Fatal("multi-sub topic noop args empty")
	}
	if steps, ok := (&sendOneFastPlan{targetQueue: "q", dedup: true, forced: StateActive}).buildDedupSteps(0, true); !ok || len(steps) != 5 {
		t.Fatalf("direct dedup noop steps len=%d ok=%v", len(steps), ok)
	}
	if steps, ok := (&sendOneFastPlan{fanout: true, topic: "t", targetQueue: "t.1", dedup: true, forced: StateActive, roster: []fastTopicSubFence{{name: "t.1"}}}).buildDedupSteps(0, true); !ok || len(steps) != 5 {
		t.Fatalf("topic dedup noop steps len=%d ok=%v", len(steps), ok)
	}

	// 4. Real Hrana fixture: fallbacks, Schedule fast/pipelined paths, clock-expiry drift,
	// canceled coalesceFastSend, and warmRemoteRoute edge cases.
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	var clock atomic.Int64
	clock.Store(1_700_000_000_000)
	e.now = func() int64 { return clock.Load() }

	// warmRemoteRoute with pre-canceled ctx and nonexistent queue.
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	e.warmRemoteRoute(canceledCtx, "no-such-queue")
	e.warmRemoteRoute(ctx, "no-such-queue")

	// Pre-canceled coalesceFastSend returns ctx.Err().
	if _, _, outcome, _, err := e.coalesceFastSend(canceledCtx, &sendOneFastPlan{targetQueue: "q"}); outcome != sendCoalesceSkipped || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled coalesceFastSend outcome=%v err=%v", outcome, err)
	}

	// Dedup direct queue: invalid UTF-8 MessageID falls back cleanly; Schedule uses fast dedup path.
	if err := e.CreateQueue(ctx, "dd", QueueConfig{DedupWindowMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	if seq, err := e.SendOne(ctx, "dd", OutMessage{Body: []byte("badutf"), MessageID: "bad-\xff"}); err != nil || seq <= 0 {
		t.Fatalf("invalid UTF-8 dedup SendOne seq=%d err=%v", seq, err)
	}
	if seq, err := e.Schedule(ctx, "dd", OutMessage{Body: []byte("sched-dd"), MessageID: "s-dd"}, clock.Load()+60_000); err != nil || seq <= 0 {
		t.Fatalf("fast dedup Schedule seq=%d err=%v", seq, err)
	}

	// Multi-sub topic with dedup falls back cleanly to inTx and succeeds.
	if err := e.Subscribe(ctx, "mdd", "mdd.a", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "mdd.a", QueueConfig{Kind: "subscription", DedupWindowMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	if err := e.Subscribe(ctx, "mdd", "mdd.b", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "mdd.b", QueueConfig{Kind: "subscription", DedupWindowMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	if seq, err := e.SendOne(ctx, "mdd", OutMessage{Body: []byte("both"), MessageID: "mdd-1"}); err != nil || seq <= 0 {
		t.Fatalf("multi-sub dedup fallback seq=%d err=%v", seq, err)
	}

	// GroupFIFO topic missing GroupID falls back cleanly to ErrGroupRequired.
	if err := e.Subscribe(ctx, "gtopic", "gtopic.a", nil); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "gtopic.a", QueueConfig{Kind: "subscription", Ordering: OrderGroupFIFO}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "gtopic", OutMessage{Body: []byte("nogrp")}); !errors.Is(err, ErrGroupRequired) {
		t.Fatalf("GroupFIFO topic missing GroupID err=%v, want ErrGroupRequired", err)
	}

	// Topic exceeding maxFastTopicSubs (>32 subs) falls back cleanly and fans out to all 33.
	for i := 0; i < maxFastTopicSubs+1; i++ {
		sub := fmt.Sprintf("wide.s%02d", i)
		if err := e.Subscribe(ctx, "wide", sub, nil); err != nil {
			t.Fatal(err)
		}
	}
	if seq, err := e.SendOne(ctx, "wide", OutMessage{Body: []byte("fan33")}); err != nil || seq <= 0 {
		t.Fatalf("wide topic (>32 subs) SendOne seq=%d err=%v", seq, err)
	}

	// Expiring subscription: zero-match fast probe & dedup fast send expire mid-flight -> fallback cleanly.
	if err := e.SubscribeWithOptions(ctx, "exp", "exp.s1", &Filter{Expr: `subject == "yes"`}, SubscribeOptions{TTLMs: 10_000}); err != nil {
		t.Fatal(err)
	}
	// Warm route cache with zero-match send.
	if seq, err := e.SendOne(ctx, "exp", OutMessage{Body: []byte("no"), Subject: "no"}); err != nil || seq != 0 {
		t.Fatalf("warm zero-match seq=%d err=%v", seq, err)
	}
	planZero, ok := e.planSendOneFastRemote(ctx, "exp", OutMessage{Body: []byte("no"), Subject: "no"}, 0, StateActive)
	if !ok || !planZero.zeroMatch {
		t.Fatalf("expected zeroMatch plan, ok=%v plan=%+v", ok, planZero)
	}
	// Expiring dedup subscription plan: expire clock and verify tryDedupSendFastRemote drift handling.
	if err := e.SubscribeWithOptions(ctx, "expd", "expd.s1", nil, SubscribeOptions{TTLMs: 10_000}); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateQueue(ctx, "expd.s1", QueueConfig{Kind: "subscription", DedupWindowMs: 60_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "expd", OutMessage{Body: []byte("live"), MessageID: "live-1"}); err != nil {
		t.Fatal(err)
	}
	planDedupExp, ok := e.planSendOneFastRemote(ctx, "expd", OutMessage{Body: []byte("after"), MessageID: "after-1"}, 0, StateActive)
	if !ok || !planDedupExp.dedup {
		t.Fatalf("expected dedup plan, ok=%v", ok)
	}
	clock.Add(20_000) // past expiry
	if handled, err := e.tryZeroMatchTopicFastRemote(ctx, planZero); err != nil || handled {
		t.Fatalf("expired zero-match probe handled=%v err=%v, want (false, nil)", handled, err)
	}
	if _, _, handled, err := e.tryDedupSendFastRemote(ctx, planDedupExp, nil); err != nil || handled {
		t.Fatalf("expired dedup fast send handled=%v err=%v, want (false, nil)", handled, err)
	}

	// Hold writer permit while two callers join a sendGroup: one cancels before dispatch
	// and another has an expired plan (buildPipelineStmt -> !valid -> fallback), plus a third
	// runs Schedule in the pipeline (StateScheduled).
	if err := e.CreateQueue(ctx, "pipe-q", QueueConfig{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "pipe-q", OutMessage{Body: []byte("warm")}); err != nil {
		t.Fatal(err)
	}
	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("pipe-q", OutMessage{Body: []byte("hold")}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	cancelMemberCtx, cancelMember := context.WithCancel(ctx)
	cancelErr := make(chan error, 1)
	schedErr := make(chan error, 1)
	go func() {
		_, err := e.SendOne(cancelMemberCtx, "pipe-q", OutMessage{Body: []byte("cancel-me")})
		cancelErr <- err
	}()
	go func() {
		seq, err := e.Schedule(ctx, "pipe-q", OutMessage{Body: []byte("sched-pipe")}, clock.Load()+60_000)
		if err == nil && seq <= 0 {
			err = fmt.Errorf("unexpected seq=%d", seq)
		}
		schedErr <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := e.db.writer.sendGroups
		var members int
		if tail := e.db.writer.normal.Back(); tail != nil && tail.Value.(*remoteWriteWaiter).send != nil {
			members = len(tail.Value.(*remoteWriteWaiter).send.members)
		}
		e.db.writer.mu.Unlock()
		if n == 1 && members == 2 {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("expected 1 sendGroup with 2 members, got groups=%d members=%d", n, members)
		}
		time.Sleep(time.Millisecond)
	}
	cancelMember()
	if err := <-cancelErr; !errors.Is(err, context.Canceled) {
		close(release)
		t.Fatalf("canceled queued sendGroup member err=%v, want context.Canceled", err)
	}
	close(release)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder failed: %v", err)
	}
	if err := <-schedErr; err != nil {
		t.Fatalf("pipelined Schedule failed: %v", err)
	}

	// Closing DB guard in coalesceFastSend returns skipped cleanly.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, outcome, _, err := e.coalesceFastSend(ctx, &sendOneFastPlan{targetQueue: "pipe-q"}); outcome != sendCoalesceSkipped || err != nil {
		t.Fatalf("closed coalesceFastSend outcome=%v err=%v", outcome, err)
	}
}

// TestRemoteSettleAndRenewPipelineSublinearScaling enforces sublinear HTTP
// request scaling for concurrent cross-queue RenewBatch, CompleteBatch, and
// mixed single-item settlements (Complete, Abandon, Reject, Defer, Renew).
func TestRemoteSettleAndRenewPipelineSublinearScaling(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, false) // background maintenance enabled
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const numQueues = 12
	queues := make([]string, numQueues)
	batches := make([][]SettleItem, numQueues)
	for i := 0; i < numQueues; i++ {
		q := fmt.Sprintf("sp-q%02d", i)
		queues[i] = q
		if err := e.CreateQueue(ctx, q, QueueConfig{LockDurationMs: 30_000, MaxDeliveryCount: 5}); err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 4; j++ {
			if _, err := e.SendOne(ctx, q, OutMessage{Body: []byte(fmt.Sprintf("%s-%d", q, j))}); err != nil {
				t.Fatal(err)
			}
		}
		msgs, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: 4})
		if err != nil || len(msgs) != 4 {
			t.Fatalf("receive %s: len=%d err=%v", q, len(msgs), err)
		}
		items := make([]SettleItem, len(msgs))
		for j, m := range msgs {
			items[j] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
		}
		batches[i] = items
	}

	// Enable realistic WAN RTT AFTER setup so concurrent waves coalesce cleanly
	// (matching TestRemoteSendConcurrencySublinearScaling: 80ms RTT, <= 8 HTTP
	// requests including up to 4 periodic 1s background-maintenance probes, well
	// below the 12-60 serial RTT floor).
	const maxPipelineReqs = 8
	f.delay.Store(int64(80 * time.Millisecond))

	// 1. Concurrent cross-queue RenewBatch across all 12 queues (48 items total).
	before := f.snapshot()
	var wg sync.WaitGroup
	errs := make(chan error, numQueues)
	for i := 0; i < numQueues; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := e.RenewBatch(ctx, queues[i], batches[i])
			if err != nil {
				errs <- fmt.Errorf("RenewBatch %s: %w", queues[i], err)
				return
			}
			for _, r := range res {
				if !r.Ok || r.LockedUntilMs <= 0 {
					errs <- fmt.Errorf("RenewBatch %s item %+v not ok", queues[i], r)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	after := f.snapshot()
	if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks {
		t.Fatalf("cross-queue RenewBatch saw busy=%d rollbacks=%d", after.Busy-before.Busy, after.Rollbacks-before.Rollbacks)
	}
	if reqs := after.Requests - before.Requests; reqs > maxPipelineReqs {
		t.Fatalf("12-queue concurrent RenewBatch used %d HTTP requests, want <= %d (sublinear)", reqs, maxPipelineReqs)
	}

	// 2. Concurrent cross-queue CompleteBatch across all 12 queues (48 items total).
	before = f.snapshot()
	errs = make(chan error, numQueues)
	for i := 0; i < numQueues; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := e.CompleteBatch(ctx, queues[i], batches[i])
			if err != nil {
				errs <- fmt.Errorf("CompleteBatch %s: %w", queues[i], err)
				return
			}
			for _, r := range res {
				if !r.Ok {
					errs <- fmt.Errorf("CompleteBatch %s item %+v not ok", queues[i], r)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	after = f.snapshot()
	if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks {
		t.Fatalf("cross-queue CompleteBatch saw busy=%d rollbacks=%d", after.Busy-before.Busy, after.Rollbacks-before.Rollbacks)
	}
	// 12 concurrent CompleteBatch calls previously cost 60 RTTs (5 per queue).
	if reqs := after.Requests - before.Requests; reqs > maxPipelineReqs {
		t.Fatalf("12-queue concurrent CompleteBatch used %d HTTP requests, want <= %d (sublinear)", reqs, maxPipelineReqs)
	}
	for _, q := range queues {
		st, err := e.Stats(ctx, q)
		if err != nil || st.Total != 0 {
			t.Fatalf("%s not drained after CompleteBatch: stats=%+v err=%v", q, st, err)
		}
	}

	// 3. Concurrent mixed single-item settlements (Complete, Abandon immediate/delayed, Reject, Defer)
	// across 12 queues coalesce in one urgent pipeline.
	f.delay.Store(0)
	singleMsgs := make([]*Message, numQueues)
	for i, q := range queues {
		if _, err := e.SendOne(ctx, q, OutMessage{Body: []byte("mix")}); err != nil {
			t.Fatal(err)
		}
		msgs, err := e.Receive(ctx, q, ReceiveOptions{MaxMessages: 1})
		if err != nil || len(msgs) != 1 {
			t.Fatalf("receive mix %s: len=%d err=%v", q, len(msgs), err)
		}
		singleMsgs[i] = msgs[0]
	}
	f.delay.Store(int64(80 * time.Millisecond))

	before = f.snapshot()
	errs = make(chan error, numQueues)
	for i := 0; i < numQueues; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			q := queues[i]
			m := singleMsgs[i]
			var err error
			switch i % 4 {
			case 0:
				err = e.Complete(ctx, q, m.SeqNumber, m.LockToken)
			case 1:
				delay := int64(0)
				if i >= 4 {
					delay = 60_000
				}
				err = e.Abandon(ctx, q, m.SeqNumber, m.LockToken, delay)
			case 2:
				err = e.Reject(ctx, q, m.SeqNumber, m.LockToken, "bad-payload", "schema mismatch")
			case 3:
				err = e.Defer(ctx, q, m.SeqNumber, m.LockToken)
			}
			if err != nil {
				errs <- fmt.Errorf("mixed settle %s (%d): %w", q, i%4, err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	after = f.snapshot()
	if reqs := after.Requests - before.Requests; reqs > maxPipelineReqs {
		t.Fatalf("12-queue mixed single settlements used %d HTTP requests, want <= %d", reqs, maxPipelineReqs)
	}
	// Verify exact state transition for every verb.
	f.delay.Store(0)
	for i, q := range queues {
		st, err := e.Stats(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		switch i % 4 {
		case 0:
			if st.Total != 0 {
				t.Fatalf("Complete %s stats=%+v, want empty", q, st)
			}
		case 1:
			if i < 4 && st.Active != 1 {
				t.Fatalf("Abandon(0) %s stats=%+v, want Active=1", q, st)
			}
			if i >= 4 && st.Scheduled != 1 {
				t.Fatalf("Abandon(delay) %s stats=%+v, want Scheduled=1", q, st)
			}
		case 2:
			if st.DeadLettered != 1 {
				t.Fatalf("Reject %s stats=%+v, want DeadLettered=1", q, st)
			}
		case 3:
			if st.Deferred != 1 {
				t.Fatalf("Defer %s stats=%+v, want Deferred=1", q, st)
			}
		}
	}
}

func TestRemoteSettlePipelineIsolationReplayAndEdgeCases(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := e.CreateQueue(ctx, "iso", QueueConfig{LockDurationMs: 30_000, MaxDeliveryCount: 1}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		if _, err := e.SendOne(ctx, "iso", OutMessage{Body: []byte(fmt.Sprintf("m%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	msgs, err := e.Receive(ctx, "iso", ReceiveOptions{MaxMessages: 6})
	if err != nil || len(msgs) != 6 {
		t.Fatalf("receive iso: len=%d err=%v", len(msgs), err)
	}

	// Pre-complete msg[0] so we can test 1-RTT idempotent replay inside a pipelined group.
	if err := e.Complete(ctx, "iso", msgs[0].SeqNumber, msgs[0].LockToken); err != nil {
		t.Fatal(err)
	}
	// Pre-abandon msg[1] (MaxDeliveryCount=1 -> dead_lettered) and verify replay + different-delay ErrLockLost.
	if err := e.Abandon(ctx, "iso", msgs[1].SeqNumber, msgs[1].LockToken, 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Abandon(ctx, "iso", msgs[1].SeqNumber, msgs[1].LockToken, 0); err != nil {
		t.Fatalf("idempotent Abandon replay err=%v, want nil", err)
	}
	if err := e.Abandon(ctx, "iso", msgs[1].SeqNumber, msgs[1].LockToken, 5_000); !errors.Is(err, ErrLockLost) {
		t.Fatalf("Abandon with different delay err=%v, want ErrLockLost", err)
	}
	// Overflowing Abandon delay falls back cleanly to MQLITE-154 ErrInvalidArgument without losing lock.
	if err := e.Abandon(ctx, "iso", msgs[2].SeqNumber, msgs[2].LockToken, (1<<63)-1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("overflow Abandon err=%v, want ErrInvalidArgument", err)
	}

	// Hold writer permit and queue 5 concurrent settlements into one settleGroup:
	// - Replay of msg[0] Complete -> nil
	// - Wrong token on msg[2] Complete -> ErrLockLost (must NOT roll back siblings!)
	// - Valid CompleteBatch on [msg[2], msg[0] (replayed), bogus, duplicate msg[2]] -> [true, true, false, true]
	// - Valid Reject on msg[3] -> nil
	// - Canceled caller on msg[4] -> context.Canceled (zero SQL, msg[4] remains locked!)
	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("iso", OutMessage{Body: []byte("hold")}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	replayErr := make(chan error, 1)
	wrongErr := make(chan error, 1)
	batchResCh := make(chan []SettleResult, 1)
	batchErr := make(chan error, 1)
	rejectErr := make(chan error, 1)
	cancelCtx, cancelOne := context.WithCancel(ctx)
	cancelErr := make(chan error, 1)

	go func() { replayErr <- e.Complete(ctx, "iso", msgs[0].SeqNumber, msgs[0].LockToken) }()
	go func() { wrongErr <- e.Complete(ctx, "iso", msgs[2].SeqNumber, "wrong-token") }()
	go func() {
		res, err := e.CompleteBatch(ctx, "iso", []SettleItem{
			{SeqNumber: msgs[2].SeqNumber, LockToken: msgs[2].LockToken},
			{SeqNumber: msgs[0].SeqNumber, LockToken: msgs[0].LockToken},
			{SeqNumber: msgs[5].SeqNumber, LockToken: "bogus"},
			{SeqNumber: msgs[2].SeqNumber, LockToken: msgs[2].LockToken},
		})
		batchResCh <- res
		batchErr <- err
	}()
	go func() { rejectErr <- e.Reject(ctx, "iso", msgs[3].SeqNumber, msgs[3].LockToken, "", "default reason") }()
	go func() { cancelErr <- e.Defer(cancelCtx, "iso", msgs[4].SeqNumber, msgs[4].LockToken) }()

	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		groups := e.db.writer.settleGroups
		var members int
		if tail := e.db.writer.urgent.Back(); tail != nil && tail.Value.(*remoteWriteWaiter).settle != nil {
			members = len(tail.Value.(*remoteWriteWaiter).settle.members)
		}
		e.db.writer.mu.Unlock()
		if groups == 1 && members == 5 {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatalf("expected 1 settleGroup with 5 members, got groups=%d members=%d", groups, members)
		}
		time.Sleep(time.Millisecond)
	}
	cancelOne()
	if err := <-cancelErr; !errors.Is(err, context.Canceled) {
		close(release)
		t.Fatalf("canceled queued Defer err=%v, want context.Canceled", err)
	}
	close(release)
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	if err := <-replayErr; err != nil {
		t.Fatalf("pipelined Complete replay err=%v, want nil", err)
	}
	if err := <-wrongErr; !errors.Is(err, ErrLockLost) {
		t.Fatalf("pipelined wrong-token Complete err=%v, want ErrLockLost", err)
	}
	if err := <-batchErr; err != nil {
		t.Fatalf("pipelined CompleteBatch err=%v", err)
	}
	gotBatch := <-batchResCh
	wantOK := []bool{true, true, false, true}
	if len(gotBatch) != len(wantOK) {
		t.Fatalf("CompleteBatch len=%d, want %d", len(gotBatch), len(wantOK))
	}
	for i, w := range wantOK {
		if gotBatch[i].Ok != w {
			t.Fatalf("CompleteBatch[%d]=%+v, want Ok=%v", i, gotBatch[i], w)
		}
	}
	if err := <-rejectErr; err != nil {
		t.Fatalf("pipelined Reject err=%v", err)
	}
	// msg[4] must still be locked because its queued Defer was canceled before SQL.
	if err := e.Complete(ctx, "iso", msgs[4].SeqNumber, msgs[4].LockToken); err != nil {
		t.Fatalf("msg[4] should remain locked after pre-dispatch cancel: %v", err)
	}
	// Concurrent single-item Renew across the remaining locked msg[5] succeeds cleanly,
	// and wrong-token Renew returns ErrLockLost.
	if err := e.Renew(ctx, "iso", msgs[5].SeqNumber, "wrong-token"); !errors.Is(err, ErrLockLost) {
		t.Fatalf("wrong-token Renew err=%v, want ErrLockLost", err)
	}
	if err := e.Renew(ctx, "iso", msgs[5].SeqNumber, msgs[5].LockToken); err != nil {
		t.Fatalf("single-item Renew err=%v", err)
	}

	// Verify real SQLITE_BUSY recovery on idle 1-RTT settle via a brief external writer lock.
	extConn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := extConn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		extConn.Close()
		t.Fatal(err)
	}
	go func() {
		time.Sleep(70 * time.Millisecond)
		_, _ = extConn.ExecContext(context.Background(), "ROLLBACK")
		_ = extConn.Close()
	}()
	if err := e.Complete(ctx, "iso", msgs[5].SeqNumber, msgs[5].LockToken); err != nil {
		t.Fatalf("Complete after transient SQLITE_BUSY err=%v", err)
	}

	// Verify all-canceled settleGroup prunes cleanly with zero SQL and zero leak,
	// and pre-canceled coalesceFastSettle returns ctx.Err().
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, outcome, permit, err := e.coalesceFastSettle(canceledCtx, &settleFastPlan{kind: settleOpComplete, queue: "iso", seq: 1, token: "t"}); outcome != settleCoalesceSkipped || permit != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled coalesceFastSettle outcome=%v permit=%v err=%v", outcome, permit, err)
	}
	hold2 := make(chan struct{})
	rel2 := make(chan struct{})
	hold2Done := make(chan error, 1)
	go func() {
		hold2Done <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("iso", OutMessage{Body: []byte("hold2")}); err != nil {
				return err
			}
			close(hold2)
			<-rel2
			return nil
		})
	}()
	<-hold2
	allCancelCtx, cancelAll := context.WithCancel(ctx)
	allCancelErr := make(chan error, 1)
	go func() { allCancelErr <- e.Complete(allCancelCtx, "iso", msgs[0].SeqNumber, msgs[0].LockToken) }()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := e.db.writer.settleGroups
		e.db.writer.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			close(rel2)
			t.Fatal("expected 1 pending settleGroup")
		}
		time.Sleep(time.Millisecond)
	}
	cancelAll()
	if err := <-allCancelErr; !errors.Is(err, context.Canceled) {
		close(rel2)
		t.Fatalf("all-canceled settleGroup err=%v, want context.Canceled", err)
	}
	close(rel2)
	if err := <-hold2Done; err != nil {
		t.Fatal(err)
	}

	// Unit coverage for settleMergeSize & applyFastSettleResult error/shape guards.
	if _, ok := settleMergeSize(nil); ok {
		t.Fatal("settleMergeSize(nil) should be false")
	}
	if _, ok := settleMergeSize(&settleFastPlan{queue: "q", token: "bad-\xff"}); ok {
		t.Fatal("invalid UTF-8 token should not be merge-eligible")
	}
	if _, ok := settleMergeSize(&settleFastPlan{kind: settleOpCompleteBatch, queue: "q", rows: []SettleItem{{SeqNumber: 1, LockToken: "bad-\xff"}}}); ok {
		t.Fatal("invalid UTF-8 batch token should not be merge-eligible")
	}
	if _, ok := settleMergeSize(&settleFastPlan{queue: strings.Repeat("q", maxSettlePipelineBytes)}); ok {
		t.Fatal("oversized queue should not be merge-eligible")
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpComplete}, libsqlcompat.PipelineStepResult{BatchRows: make([][][]any, 3)}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("short BatchRows err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpComplete, seq: 9}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(8)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("narrow Complete row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpComplete, seq: 9}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(8), int64(0)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("mismatched Complete seq err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpCompleteBatch}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, {{int64(1)}}, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("narrow CompleteBatch delete row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpCompleteBatch}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, nil, {{int64(1)}}, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("narrow CompleteBatch receipt row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpAbandon}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(1), int64(0)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("wide Abandon row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpAbandon}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(1)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("bad Abandon state type err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpReject, seq: 5}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(4)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("narrow Reject row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpReject, seq: 5}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(4), int64(0)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("mismatched Reject seq err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpDefer, seq: 5}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(4)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("mismatched Defer seq err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpDefer, seq: 5}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, {{int64(5), int64(0)}}, nil, nil, nil}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("wide Defer row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, notifyQ, err := e.applyFastSettleResult(&settleFastPlan{kind: settleOpComplete, queue: "uncached-ordered"}, libsqlcompat.PipelineStepResult{BatchRows: [][][]any{nil, nil, nil, {{int64(1)}}, nil}}, 0); err != nil || notifyQ != "uncached-ordered" {
		t.Fatalf("receipt replay on uncached queue: notifyQ=%q err=%v", notifyQ, err)
	}

	// Contended multi-queue renewalGroup & settleGroup retry cleanly across a
	// brief external SQLITE_BUSY lock, and propagate transport failure as unknown
	// outcome without leaking writer permits.
	for _, q := range []string{"iso-r1", "iso-r2"} {
		if err := e.CreateQueue(ctx, q, QueueConfig{LockDurationMs: 30_000}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.SendOne(ctx, q, OutMessage{Body: []byte("busy-retry")}); err != nil {
			t.Fatal(err)
		}
	}
	r1, err := e.Receive(ctx, "iso-r1", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(r1) != 1 {
		t.Fatalf("recv iso-r1: len=%d err=%v", len(r1), err)
	}
	r2, err := e.Receive(ctx, "iso-r2", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(r2) != 1 {
		t.Fatalf("recv iso-r2: len=%d err=%v", len(r2), err)
	}
	holdBusy := make(chan struct{})
	relBusy := make(chan struct{})
	holdBusyDone := make(chan error, 1)
	go func() {
		holdBusyDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("iso", OutMessage{Body: []byte("hold-busy")}); err != nil {
				return err
			}
			close(holdBusy)
			<-relBusy
			return nil
		})
	}()
	<-holdBusy
	rErrs := make(chan error, 2)
	go func() { rErrs <- e.Renew(ctx, "iso-r1", r1[0].SeqNumber, r1[0].LockToken) }()
	go func() { rErrs <- e.Renew(ctx, "iso-r2", r2[0].SeqNumber, r2[0].LockToken) }()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := e.db.writer.renewGroups
		e.db.writer.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			close(relBusy)
			t.Fatal("expected pending renewalGroup")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(15 * time.Millisecond) // let both queues join the single renewalGroup
	close(relBusy)
	if err := <-holdBusyDone; err != nil {
		t.Fatal(err)
	}
	// Take an external lock briefly while a contended settleGroup awaits the writer.
	for i := 0; i < 2; i++ {
		if err := <-rErrs; err != nil {
			t.Fatalf("contended multi-queue Renew err=%v", err)
		}
	}
	holdS := make(chan struct{})
	relS := make(chan struct{})
	holdSDone := make(chan error, 1)
	go func() {
		holdSDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("iso", OutMessage{Body: []byte("hold-settle")}); err != nil {
				return err
			}
			close(holdS)
			<-relS
			return nil
		})
	}()
	<-holdS
	sErrs := make(chan error, 2)
	go func() { sErrs <- e.Complete(ctx, "iso-r1", r1[0].SeqNumber, r1[0].LockToken) }()
	go func() { sErrs <- e.Complete(ctx, "iso-r2", r2[0].SeqNumber, r2[0].LockToken) }()
	deadline = time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := e.db.writer.settleGroups
		e.db.writer.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			close(relS)
			t.Fatal("expected pending settleGroup")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(15 * time.Millisecond)
	close(relS)
	if err := <-holdSDone; err != nil {
		t.Fatal(err)
	}
	// Hold a brief external SQLITE_BUSY right around dispatch via a separate sub-test
	// that closes the HTTP endpoint mid-wait to verify transport failure handling.
	for i := 0; i < 2; i++ {
		if err := <-sErrs; err != nil {
			t.Fatalf("contended multi-queue Complete err=%v", err)
		}
	}
	// Transport drop on contended settleGroup and multi-queue renewalGroup fails closed.
	t.Run("pipeline_transport_drop", func(t *testing.T) {
		fDrop := newSQLiteHranaFixture(t)
		eDrop := fDrop.openEngine(t, true)
		for _, q := range []string{"drop-a", "drop-b"} {
			if err := eDrop.CreateQueue(ctx, q, QueueConfig{LockDurationMs: 30_000}); err != nil {
				t.Fatal(err)
			}
			if _, err := eDrop.SendOne(ctx, q, OutMessage{Body: []byte("d")}); err != nil {
				t.Fatal(err)
			}
		}
		da, err := eDrop.Receive(ctx, "drop-a", ReceiveOptions{MaxMessages: 1})
		if err != nil || len(da) != 1 {
			t.Fatal(err)
		}
		dbm, err := eDrop.Receive(ctx, "drop-b", ReceiveOptions{MaxMessages: 1})
		if err != nil || len(dbm) != 1 {
			t.Fatal(err)
		}
		h := make(chan struct{})
		rel := make(chan struct{})
		hd := make(chan error, 1)
		go func() {
			hd <- eDrop.Tx(ctx, func(tx *EngineTx) error {
				if _, err := tx.SendOne("drop-a", OutMessage{Body: []byte("h")}); err != nil {
					return err
				}
				close(h)
				<-rel
				return nil
			})
		}()
		<-h
		settleCh := make(chan error, 1)
		renewCh := make(chan error, 2)
		go func() { settleCh <- eDrop.Complete(ctx, "drop-a", da[0].SeqNumber, da[0].LockToken) }()
		go func() { renewCh <- eDrop.Renew(ctx, "drop-a", da[0].SeqNumber, da[0].LockToken) }()
		go func() { renewCh <- eDrop.Renew(ctx, "drop-b", dbm[0].SeqNumber, dbm[0].LockToken) }()
		dl := time.Now().Add(2 * time.Second)
		for {
			eDrop.db.writer.mu.Lock()
			sg := eDrop.db.writer.settleGroups
			rg := eDrop.db.writer.renewGroups
			eDrop.db.writer.mu.Unlock()
			if sg == 1 && rg == 1 {
				break
			}
			if time.Now().After(dl) {
				close(rel)
				t.Fatalf("expected settle+renew groups, got sg=%d rg=%d", sg, rg)
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(15 * time.Millisecond)
		fDrop.server.Close()
		close(rel)
		<-hd
		if err := <-settleCh; err == nil {
			t.Fatal("expected error after transport close on settleGroup")
		}
		for i := 0; i < 2; i++ {
			if err := <-renewCh; err == nil {
				t.Fatal("expected error after transport close on renewalGroup")
			}
		}
	})

	// Closing DB guard in coalesceFastSettle returns skipped cleanly.
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, outcome, permit, err := e.coalesceFastSettle(ctx, &settleFastPlan{kind: settleOpComplete, queue: "iso", seq: 1, token: "t"}); outcome != settleCoalesceSkipped || permit != nil || err != nil {
		t.Fatalf("closed coalesceFastSettle outcome=%v permit=%v err=%v", outcome, permit, err)
	}
}

// TestRemoteConsumerFullCycleSublinearScaling enforces sublinear remote HTTP
// scaling across the complete consumer lifecycle: concurrent multi-queue batch
// Receive (with and without AttemptID, across standard/group_fifo/strict_fifo),
// cross-queue RenewBatch, and cross-queue CompleteBatch.
func TestRemoteConsumerFullCycleSublinearScaling(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, false) // background maintenance enabled
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	const numQueues = 12
	queues := make([]string, numQueues)
	for i := 0; i < numQueues; i++ {
		q := fmt.Sprintf("rc-q%02d", i)
		queues[i] = q
		cfg := QueueConfig{LockDurationMs: 30_000}
		switch i {
		case 10:
			cfg.Ordering = OrderGroupFIFO
		case 11:
			cfg.Ordering = OrderStrictFIFO
		}
		if err := e.CreateQueue(ctx, q, cfg); err != nil {
			t.Fatal(err)
		}
		for j := 0; j < 6; j++ {
			m := OutMessage{
				Body:      []byte(fmt.Sprintf("%s-%d", q, j)),
				MessageID: fmt.Sprintf("id-%s-%d", q, j),
				Subject:   fmt.Sprintf("sub-%d", j),
				Properties: map[string]string{
					"k": fmt.Sprintf("v%d", j),
				},
			}
			if i == 10 {
				// 2 distinct groups (3 messages each): batch Receive must claim
				// exactly 2 heads (one per group) in 1 RTT.
				m.GroupID = fmt.Sprintf("grp-%d", j%2)
			}
			if _, err := e.SendOne(ctx, q, m); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Enable realistic WAN RTT and run concurrent 12-queue batch Receive WITH AttemptID.
	f.delay.Store(int64(80 * time.Millisecond))
	before := f.snapshot()
	gotBatches := make([][]*Message, numQueues)
	errs := make(chan error, numQueues)
	var wg sync.WaitGroup
	for i := 0; i < numQueues; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			msgs, err := e.Receive(ctx, queues[i], ReceiveOptions{
				MaxMessages: 6,
				AttemptID:   fmt.Sprintf("att-wave1-%02d", i),
			})
			if err != nil {
				errs <- fmt.Errorf("receive %s: %w", queues[i], err)
				return
			}
			gotBatches[i] = msgs
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	after := f.snapshot()
	if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks || after.Batches-before.Batches != numQueues {
		t.Fatalf("12-queue cold batch Receive saw busy=%d rollbacks=%d batches=%d (want 0/0/%d)",
			after.Busy-before.Busy, after.Rollbacks-before.Rollbacks, after.Batches-before.Batches, numQueues)
	}
	// Cold first wave: 12 inline-closed loadQueue + 12 inline-closed read probes +
	// <= 4 coalesced write POSTs (+ up to ~10 periodic 1s bg-maintenance probes;
	// vs 120+ serial RTTs previously).
	if reqs := after.Requests - before.Requests; reqs > 40 {
		t.Fatalf("12-queue cold batch Receive+AttemptID used %d HTTP requests (want <= 40, vs 120+ serial)", reqs)
	}
	// Verify exact batch counts per ordering mode.
	for i := 0; i < numQueues; i++ {
		want := 6
		switch i {
		case 10:
			want = 2 // 2 distinct GroupFIFO heads
		case 11:
			want = 1 // 1 StrictFIFO global head
		}
		if len(gotBatches[i]) != want {
			t.Fatalf("%s claimed %d messages, want %d", queues[i], len(gotBatches[i]), want)
		}
	}

	// Verify AttemptID replay returns the exact same batch (seq, token, deadline, delivery_count).
	f.delay.Store(0)
	for _, idx := range []int{0, 10, 11} {
		replay, err := e.Receive(ctx, queues[idx], ReceiveOptions{
			MaxMessages: 6,
			AttemptID:   fmt.Sprintf("att-wave1-%02d", idx),
		})
		if err != nil || len(replay) != len(gotBatches[idx]) {
			t.Fatalf("replay %s len=%d want=%d err=%v", queues[idx], len(replay), len(gotBatches[idx]), err)
		}
		for j := range replay {
			a, b := gotBatches[idx][j], replay[j]
			if a.SeqNumber != b.SeqNumber || a.LockToken != b.LockToken ||
				a.LockedUntilMs != b.LockedUntilMs || a.DeliveryCount != b.DeliveryCount ||
				string(a.Body) != string(b.Body) || a.Properties["k"] != b.Properties["k"] {
				t.Fatalf("replay mismatch %s[%d]: got=%+v want=%+v", queues[idx], j, b, a)
			}
		}
	}

	// Complete wave 1 across all 12 queues concurrently under 80ms RTT.
	f.delay.Store(int64(80 * time.Millisecond))
	before = f.snapshot()
	errs = make(chan error, numQueues)
	for i := 0; i < numQueues; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			items := make([]SettleItem, len(gotBatches[i]))
			for j, m := range gotBatches[i] {
				items[j] = SettleItem{SeqNumber: m.SeqNumber, LockToken: m.LockToken}
			}
			res, err := e.CompleteBatch(ctx, queues[i], items)
			if err != nil {
				errs <- fmt.Errorf("complete %s: %w", queues[i], err)
				return
			}
			for _, r := range res {
				if !r.Ok {
					errs <- fmt.Errorf("complete %s item %+v not ok", queues[i], r)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	after = f.snapshot()
	if reqs := after.Requests - before.Requests; reqs > 10 {
		t.Fatalf("12-queue CompleteBatch used %d HTTP requests, want <= 10 (incl. 1s bg probes)", reqs)
	}

	// Standard queues (0..9) must already be completely drained to 0!
	f.delay.Store(0)
	for i := 0; i < 10; i++ {
		st, err := e.Stats(ctx, queues[i])
		if err != nil || st.Total != 0 {
			t.Fatalf("standard queue %s not drained: stats=%+v err=%v", queues[i], st, err)
		}
	}

	// Warm wave (qcache hot on all 10 standard queues): seed 4 more messages each
	// and verify concurrent 10-queue batch Receive uses <= 20 HTTP requests total
	// (10 inline-closed read probes + <= 4 coalesced write POSTs + bg probe headroom,
	// vs 80+ serial RTTs previously).
	for i := 0; i < 10; i++ {
		for j := 0; j < 4; j++ {
			if _, err := e.SendOne(ctx, queues[i], OutMessage{Body: []byte(fmt.Sprintf("warm-%d-%d", i, j))}); err != nil {
				t.Fatal(err)
			}
		}
	}
	f.delay.Store(int64(80 * time.Millisecond))
	before = f.snapshot()
	errs = make(chan error, 10)
	for i := 0; i < 10; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			msgs, err := e.Receive(ctx, queues[i], ReceiveOptions{MaxMessages: 4})
			if err != nil || len(msgs) != 4 {
				errs <- fmt.Errorf("warm receive %s: len=%d err=%w", queues[i], len(msgs), err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	after = f.snapshot()
	if after.Busy != before.Busy || after.Rollbacks != before.Rollbacks || after.Batches-before.Batches != 10 {
		t.Fatalf("warm 10-queue batch Receive saw busy=%d rollbacks=%d batches=%d (want 0/0/10)",
			after.Busy-before.Busy, after.Rollbacks-before.Rollbacks, after.Batches-before.Batches)
	}
	if reqs := after.Requests - before.Requests; reqs > 24 {
		t.Fatalf("warm 10-queue batch Receive (40 msgs) used %d HTTP requests, want <= 24 (incl. 1s bg probes)", reqs)
	}
}

func TestRemoteReceivePipelineSameQueueCancelAndEdgeCases(t *testing.T) {
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 8 concurrent consumers claiming from the SAME standard queue via receiveGroup
	//    must claim 8 distinct messages with zero double claims.
	if err := e.CreateQueue(ctx, "same-q", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if _, err := e.SendOne(ctx, "same-q", OutMessage{Body: []byte(fmt.Sprintf("v%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	f.delay.Store(int64(25 * time.Millisecond))
	var wg sync.WaitGroup
	var mu sync.Mutex
	seenSeqs := map[int64]int{}
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			msgs, err := e.Receive(ctx, "same-q", ReceiveOptions{MaxMessages: 1})
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			for _, m := range msgs {
				seenSeqs[m.SeqNumber]++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(seenSeqs) != 8 {
		t.Fatalf("same-queue concurrent Receive claimed %d distinct seqs, want 8 (%v)", len(seenSeqs), seenSeqs)
	}
	for seq, cnt := range seenSeqs {
		if cnt != 1 {
			t.Fatalf("seq %d claimed %d times, want 1", seq, cnt)
		}
	}

	// 2. Long-poll wokeFromNotify with AttemptID != "" claims in 1 RTT.
	f.delay.Store(0)
	if err := e.CreateQueue(ctx, "wake-q", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	wakeCh := make(chan []*Message, 1)
	wakeErr := make(chan error, 1)
	go func() {
		msgs, err := e.Receive(ctx, "wake-q", ReceiveOptions{MaxMessages: 1, WaitMs: 5_000, AttemptID: "wake-att-1"})
		wakeCh <- msgs
		wakeErr <- err
	}()
	time.Sleep(50 * time.Millisecond)
	if _, err := e.SendOne(ctx, "wake-q", OutMessage{Body: []byte("wake-msg")}); err != nil {
		t.Fatal(err)
	}
	if err := <-wakeErr; err != nil {
		t.Fatalf("wokeFromNotify AttemptID Receive err=%v", err)
	}
	wokeMsgs := <-wakeCh
	if len(wokeMsgs) != 1 || string(wokeMsgs[0].Body) != "wake-msg" {
		t.Fatalf("wokeFromNotify msgs=%+v", wokeMsgs)
	}
	// Replay of wake-att-1 must return the exact same lock token.
	replayWake, err := e.Receive(ctx, "wake-q", ReceiveOptions{MaxMessages: 1, AttemptID: "wake-att-1"})
	if err != nil || len(replayWake) != 1 || replayWake[0].LockToken != wokeMsgs[0].LockToken {
		t.Fatalf("wake-att-1 replay=%+v want token=%s err=%v", replayWake, wokeMsgs[0].LockToken, err)
	}

	// 3. Pre-dispatch cancellation in receiveGroup leaves message active (0 SQL).
	if err := e.CreateQueue(ctx, "cancel-rq", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "cancel-rq", OutMessage{Body: []byte("stay-active")}); err != nil {
		t.Fatal(err)
	}
	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		holderDone <- e.Tx(ctx, func(tx *EngineTx) error {
			if _, err := tx.SendOne("wake-q", OutMessage{Body: []byte("hold")}); err != nil {
				return err
			}
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding
	cancelRCtx, cancelR := context.WithCancel(ctx)
	cancelRErr := make(chan error, 1)
	go func() {
		_, err := e.Receive(cancelRCtx, "cancel-rq", ReceiveOptions{MaxMessages: 1})
		cancelRErr <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		e.db.writer.mu.Lock()
		n := e.db.writer.receiveGroups
		e.db.writer.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("expected 1 pending receiveGroup")
		}
		time.Sleep(time.Millisecond)
	}
	cancelR()
	if err := <-cancelRErr; !errors.Is(err, context.Canceled) {
		close(release)
		t.Fatalf("canceled queued Receive err=%v, want context.Canceled", err)
	}
	close(release)
	if err := <-holderDone; err != nil {
		t.Fatal(err)
	}
	st, err := e.Stats(ctx, "cancel-rq")
	if err != nil || st.Active != 1 || st.Locked != 0 {
		t.Fatalf("cancel-rq stats=%+v err=%v, want Active=1 Locked=0", st, err)
	}

	// 4. Lowered maxResponseBytes falls back cleanly to exact per-message budget stop.
	oldBudget := maxResponseBytes
	maxResponseBytes = 4096
	defer func() { maxResponseBytes = oldBudget }()
	if err := e.CreateQueue(ctx, "budget-rq", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := e.SendOne(ctx, "budget-rq", OutMessage{Body: bytes.Repeat([]byte("b"), 2048)}); err != nil {
			t.Fatal(err)
		}
	}
	budgetMsgs, err := e.Receive(ctx, "budget-rq", ReceiveOptions{MaxMessages: 4})
	if err != nil || len(budgetMsgs) == 0 || len(budgetMsgs) >= 4 {
		t.Fatalf("lowered maxResponseBytes claimed %d msgs (err=%v), want 1..3", len(budgetMsgs), err)
	}
	maxResponseBytes = oldBudget

	// 5. Unit coverage for receiveMergeSize, decodeClaimedPipelineRow, applyFastReceiveResult,
	//    and closed/canceled coalesceFastReceive guards.
	if _, _, _, ok, _ := receiveMergeSize(nil, 1024); ok {
		t.Fatal("receiveMergeSize(nil) should be false")
	}
	if _, _, _, ok, _ := receiveMergeSize(&receiveFastPlan{queue: queueRow{name: "q"}, count: maxFastBatchClaim + 1}, 1024); ok {
		t.Fatal("over-limit batch count should not be merge-eligible")
	}
	if _, _, _, ok, _ := receiveMergeSize(&receiveFastPlan{queue: queueRow{name: "q"}, count: 1, attemptID: "bad-\xff"}, 1024); ok {
		t.Fatal("invalid UTF-8 attemptID should not be merge-eligible")
	}
	if _, _, _, valid, mergeable := receiveMergeSize(&receiveFastPlan{queue: queueRow{name: "q"}, count: 4, estRawBytes: 4 << 20}, 1024); !valid || mergeable {
		t.Fatalf("large-payload plan should remain valid for direct 1-RTT but skip coalescing: valid=%v mergeable=%v", valid, mergeable)
	}
	if _, err := decodeClaimedPipelineRow([]any{int64(1)}, "tok"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("narrow claim row err=%v, want ErrOutcomeUnknown", err)
	}
	if _, err := decodeClaimedPipelineRow([]any{int64(0), []byte("x"), int64(1), nil, nil, nil, nil, nil, nil, nil, int64(1), int64(2)}, "tok"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("non-positive seq err=%v, want ErrOutcomeUnknown", err)
	}
	if _, err := decodeClaimedPipelineRow([]any{int64(1), 12345, int64(1), nil, nil, nil, nil, nil, nil, nil, int64(1), int64(2)}, "tok"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("bad body type err=%v, want ErrOutcomeUnknown", err)
	}
	if _, err := decodeClaimedPipelineRow([]any{int64(1), nil, int64(0), nil, nil, nil, nil, nil, nil, nil, int64(1), int64(2)}, "tok"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("zero delivery_count err=%v, want ErrOutcomeUnknown", err)
	}
	if _, err := decodeClaimedPipelineRow([]any{int64(1), "str-body", int64(1), 99, nil, nil, nil, nil, nil, nil, int64(1), int64(2)}, "tok"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("bad metadata type err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastReceiveResult(&receiveFastPlan{queue: queueRow{name: "q"}, count: 1}, []string{"t"}, libsqlcompat.PipelineStepResult{Rows: [][]any{{}, {}}}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("extra single claim rows err=%v, want ErrOutcomeUnknown", err)
	}
	if _, _, err := e.applyFastReceiveResult(&receiveFastPlan{queue: queueRow{name: "q"}, count: 2}, []string{"t1", "t2"}, libsqlcompat.PipelineStepResult{BatchRows: make([][][]any, 2)}, 0); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("short batch claim steps err=%v, want ErrOutcomeUnknown", err)
	}

	// 6. Real transient SQLITE_BUSY recovery on 1-RTT batch Receive and
	//    remotePipelineRead / receiveGroup transport-drop error handling.
	if err := e.CreateQueue(ctx, "busy-rq", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := e.SendOne(ctx, "busy-rq", OutMessage{Body: []byte(fmt.Sprintf("b%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	extConn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := extConn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		extConn.Close()
		t.Fatal(err)
	}
	go func() {
		time.Sleep(70 * time.Millisecond)
		_, _ = extConn.ExecContext(context.Background(), "ROLLBACK")
		_ = extConn.Close()
	}()
	busyMsgs, err := e.Receive(ctx, "busy-rq", ReceiveOptions{MaxMessages: 2})
	if err != nil || len(busyMsgs) != 2 {
		t.Fatalf("batch Receive across transient SQLITE_BUSY: len=%d err=%v", len(busyMsgs), err)
	}
	// Invalid SQL on remotePipelineRead returns SQL error cleanly.
	if _, _, err := e.db.remotePipelineRead(ctx, func() libsqlcompat.PipelineStmt {
		return libsqlcompat.PipelineStmt{SQL: "SELECT * FROM nonexistent_table_xyz", WantRows: true}
	}); err == nil {
		t.Fatal("expected error from invalid SQL on remotePipelineRead")
	}
	t.Run("receive_pipeline_transport_drop", func(t *testing.T) {
		fDrop := newSQLiteHranaFixture(t)
		eDrop := fDrop.openEngine(t, true)
		if err := eDrop.CreateQueue(ctx, "rdrop", QueueConfig{LockDurationMs: 30_000}); err != nil {
			t.Fatal(err)
		}
		if _, err := eDrop.SendOne(ctx, "rdrop", OutMessage{Body: []byte("rd")}); err != nil {
			t.Fatal(err)
		}
		h := make(chan struct{})
		rel := make(chan struct{})
		hd := make(chan error, 1)
		go func() {
			hd <- eDrop.Tx(ctx, func(tx *EngineTx) error {
				if _, err := tx.SendOne("rdrop", OutMessage{Body: []byte("h")}); err != nil {
					return err
				}
				close(h)
				<-rel
				return nil
			})
		}()
		<-h
		recvErr := make(chan error, 1)
		go func() {
			_, err := eDrop.Receive(ctx, "rdrop", ReceiveOptions{MaxMessages: 2})
			recvErr <- err
		}()
		dl := time.Now().Add(2 * time.Second)
		for {
			eDrop.db.writer.mu.Lock()
			rg := eDrop.db.writer.receiveGroups
			eDrop.db.writer.mu.Unlock()
			if rg == 1 {
				break
			}
			if time.Now().After(dl) {
				close(rel)
				t.Fatal("expected 1 pending receiveGroup")
			}
			time.Sleep(time.Millisecond)
		}
		fDrop.server.Close()
		close(rel)
		<-hd
		if err := <-recvErr; err == nil {
			t.Fatal("expected error after transport close on receiveGroup")
		}
		if _, _, err := eDrop.db.remotePipelineRead(ctx, func() libsqlcompat.PipelineStmt {
			return libsqlcompat.PipelineStmt{SQL: "SELECT 1", WantRows: true}
		}); err == nil {
			t.Fatal("expected transport error from remotePipelineRead on closed server")
		}
	})

	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, outcome, permit, err := e.coalesceFastReceive(canceledCtx, &receiveFastPlan{queue: queueRow{name: "q"}, count: 1}); outcome != receiveCoalesceSkipped || permit != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled coalesceFastReceive outcome=%v permit=%v err=%v", outcome, permit, err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if _, outcome, permit, err := e.coalesceFastReceive(ctx, &receiveFastPlan{queue: queueRow{name: "q"}, count: 1}); outcome != receiveCoalesceSkipped || permit != nil || err != nil {
		t.Fatalf("closed coalesceFastReceive outcome=%v permit=%v err=%v", outcome, permit, err)
	}
}

// Regression test: MaxMessages=16 (the documented fast batch cap) with default
// 1 MiB MaxMessageBytes and 32 MiB maxResponseBytes must stay on the 1-RTT
// Hrana pipeline instead of falling off an integer-division budget cliff to
// 18-RTT interactive inTx.
func TestRemoteFastBatchReceiveCoversMax16(t *testing.T) {
	ctx := context.Background()
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)

	if err := e.CreateQueue(ctx, "q16", QueueConfig{LockDurationMs: 30_000}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 32; i++ {
		if _, err := e.SendOne(ctx, "q16", OutMessage{Body: []byte(fmt.Sprintf("msg-%02d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	// Warm the queue metadata cache once so we measure steady-state Receive cost.
	if _, err := e.loadQueue(ctx, "q16"); err != nil {
		t.Fatal(err)
	}

	before := f.snapshot()
	msgs1, err := e.Receive(ctx, "q16", ReceiveOptions{MaxMessages: 16})
	if err != nil {
		t.Fatal(err)
	}
	after := f.snapshot()
	if len(msgs1) != 16 {
		t.Fatalf("Receive(Max=16) returned %d messages, want 16", len(msgs1))
	}
	deltaHTTP := after.Requests - before.Requests
	deltaBatches := after.Batches - before.Batches
	if deltaHTTP > 2 || deltaBatches != 1 {
		t.Fatalf("Receive(Max=16) fell off 1-RTT fast path: http_reqs=%d batches=%d (want <=2 http_reqs, 1 Hrana batch)", deltaHTTP, deltaBatches)
	}

	// Same check with AttemptID enabled + exact replay verification.
	before = f.snapshot()
	msgs2, err := e.Receive(ctx, "q16", ReceiveOptions{MaxMessages: 16, AttemptID: "att-max16"})
	if err != nil {
		t.Fatal(err)
	}
	after = f.snapshot()
	if len(msgs2) != 16 {
		t.Fatalf("Receive(Max=16, AttemptID) returned %d messages, want 16", len(msgs2))
	}
	deltaHTTP = after.Requests - before.Requests
	deltaBatches = after.Batches - before.Batches
	if deltaHTTP > 2 || deltaBatches != 1 {
		t.Fatalf("Receive(Max=16, AttemptID) fell off 1-RTT fast path: http_reqs=%d batches=%d (want <=2 http_reqs, 1 Hrana batch)", deltaHTTP, deltaBatches)
	}
	replay, err := e.Receive(ctx, "q16", ReceiveOptions{MaxMessages: 16, AttemptID: "att-max16"})
	if err != nil || len(replay) != 16 {
		t.Fatalf("AttemptID replay: len=%d err=%v", len(replay), err)
	}
	for i := range msgs2 {
		if replay[i].SeqNumber != msgs2[i].SeqNumber || replay[i].LockToken != msgs2[i].LockToken {
			t.Fatalf("replay[%d] mismatch: got (%d,%s) want (%d,%s)",
				i, replay[i].SeqNumber, replay[i].LockToken, msgs2[i].SeqNumber, msgs2[i].LockToken)
		}
	}

	// Lowered maxResponseBytes must still fall back to exact per-row budget enforcement.
	oldBudget := maxResponseBytes
	maxResponseBytes = 4096
	defer func() { maxResponseBytes = oldBudget }()
	if got := e.maxFastBatchByBudget(); got != 0 {
		t.Fatalf("maxFastBatchByBudget with 4KiB cap = %d, want 0", got)
	}
}

// Remote 1-RTT / settleGroup settlement parity: Complete, CompleteBatch, Reject,
// and Cancel on ordered or grouped queues must wake parked long-pollers without
// waking idle waiters on ungrouped standard queues.
func TestRemoteOrderedSettlementWakesLongPoll(t *testing.T) {
	ctx := context.Background()
	f := newSQLiteHranaFixture(t)
	e := f.openEngine(t, true)

	cases := []struct {
		queue    string
		ordering OrderingMode
		groupID  string
		verb     string
	}{
		{"r-gf-comp", OrderGroupFIFO, "g1", "complete"},
		{"r-gf-batch", OrderGroupFIFO, "g1", "complete_batch"},
		{"r-gf-rej", OrderGroupFIFO, "g1", "reject"},
		{"r-sf-comp", OrderStrictFIFO, "", "complete"},
		{"r-std-grp", OrderStandard, "g1", "complete"},
		// Grouped messages on a standard queue still block their group head, so
		// every remote settlement verb must wake the parked long-poll. These
		// pin the CompleteBatch and Reject group flags read from the fused
		// pipeline rows (a dropped flag was previously undetected).
		{"r-std-grp-batch", OrderStandard, "g1", "complete_batch"},
		{"r-std-grp-rej", OrderStandard, "g1", "reject"},
		{"r-gf-can", OrderGroupFIFO, "g1", "cancel"},
	}

	for _, tc := range cases {
		t.Run(tc.queue, func(t *testing.T) {
			if err := e.CreateQueue(ctx, tc.queue, QueueConfig{LockDurationMs: 30_000, Ordering: tc.ordering}); err != nil {
				t.Fatal(err)
			}
			var headSeq int64
			var headMsg *Message
			var err error
			if tc.verb == "cancel" {
				headSeq, err = e.Schedule(ctx, tc.queue, OutMessage{Body: []byte("head"), GroupID: tc.groupID}, e.now()+60_000)
			} else {
				headSeq, err = e.SendOne(ctx, tc.queue, OutMessage{Body: []byte("head"), GroupID: tc.groupID})
			}
			if err != nil {
				t.Fatal(err)
			}
			tailSeq, err := e.SendOne(ctx, tc.queue, OutMessage{Body: []byte("tail"), GroupID: tc.groupID})
			if err != nil {
				t.Fatal(err)
			}
			if tc.verb != "cancel" {
				got, err := e.Receive(ctx, tc.queue, ReceiveOptions{MaxMessages: 1})
				if err != nil || len(got) != 1 || got[0].SeqNumber != headSeq {
					t.Fatalf("claim head: msgs=%v err=%v", got, err)
				}
				headMsg = got[0]
			}

			type recvResult struct {
				msgs []*Message
				err  error
				dur  time.Duration
			}
			beforeRecv := f.snapshot().Requests
			ch := make(chan recvResult, 1)
			go func() {
				t0 := time.Now()
				msgs, err := e.Receive(ctx, tc.queue, ReceiveOptions{MaxMessages: 1, WaitMs: 5000})
				ch <- recvResult{msgs: msgs, err: err, dur: time.Since(t0)}
			}()
			waitForQueueWaiter(t, e, tc.queue)
			// Wait until the remote Receive has completed its blocked initial probe + claim
			// round (at least 2 HTTP POSTs) and is truly parked on the notifier channel.
			parkDL := time.Now().Add(2 * time.Second)
			for f.snapshot().Requests < beforeRecv+2 {
				if time.Now().After(parkDL) {
					t.Fatalf("remote Receive on %s did not finish initial blocked claim before parking", tc.queue)
				}
				time.Sleep(time.Millisecond)
			}
			time.Sleep(15 * time.Millisecond)

			switch tc.verb {
			case "complete":
				err = e.Complete(ctx, tc.queue, headMsg.SeqNumber, headMsg.LockToken)
			case "complete_batch":
				res, berr := e.CompleteBatch(ctx, tc.queue, []SettleItem{{SeqNumber: headMsg.SeqNumber, LockToken: headMsg.LockToken}})
				if berr != nil || len(res) != 1 || !res[0].Ok {
					t.Fatalf("CompleteBatch res=%+v err=%v", res, berr)
				}
			case "reject":
				err = e.Reject(ctx, tc.queue, headMsg.SeqNumber, headMsg.LockToken, "poison", "")
			case "cancel":
				err = e.Cancel(ctx, tc.queue, headSeq)
			}
			if err != nil {
				t.Fatalf("%s: %v", tc.verb, err)
			}

			select {
			case res := <-ch:
				if res.err != nil || len(res.msgs) != 1 || res.msgs[0].SeqNumber != tailSeq {
					t.Fatalf("remote long-poll after %s: msgs=%v err=%v want seq=%d", tc.verb, res.msgs, res.err, tailSeq)
				}
				if res.dur >= time.Second {
					t.Fatalf("remote long-poll took %v after %s (expected immediate wakeup << 1s)", res.dur, tc.verb)
				}
			case <-time.After(1500 * time.Millisecond):
				t.Fatalf("remote long-poll did not wake after %s on %s", tc.verb, tc.queue)
			}
		})
	}

	// Standard ungrouped remote Complete must NOT wake idle waiters.
	if err := e.CreateQueue(ctx, "r-std-ungrouped", QueueConfig{LockDurationMs: 30_000, Ordering: OrderStandard}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.SendOne(ctx, "r-std-ungrouped", OutMessage{Body: []byte("only")}); err != nil {
		t.Fatal(err)
	}
	got, err := e.Receive(ctx, "r-std-ungrouped", ReceiveOptions{MaxMessages: 1})
	if err != nil || len(got) != 1 {
		t.Fatalf("claim standard: %v %v", got, err)
	}
	wake, release := e.note.subscribe("r-std-ungrouped")
	defer release()
	if err := e.Complete(ctx, "r-std-ungrouped", got[0].SeqNumber, got[0].LockToken); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wake:
		t.Fatal("ungrouped remote OrderStandard Complete must not spuriously wake idle waiters")
	default:
	}
}
