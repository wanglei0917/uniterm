package session

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// isDBClosedErr matches the unexported "sql: database is closed" error that
// database/sql returns for operations on a closed *sql.DB.
func isDBClosedErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "database is closed")
}

// stubFanoutOpener replaces openFanoutDB with a sqlite-backed fake so fan-out
// tests exercise the handle-table mechanics without a PostgreSQL server.
// Each database name maps to its own temp file, mirroring "one database = one
// physical handle". Returns the call counter.
func stubFanoutOpener(t *testing.T) *atomic.Int32 {
	t.Helper()
	dir := t.TempDir()
	var calls atomic.Int32
	orig := openFanoutDB
	openFanoutDB = func(config ConnectionConfig, dbName string) (*sql.DB, error) {
		calls.Add(1)
		db, err := sql.Open("sqlite", filepath.Join(dir, dbName+".db"))
		if err != nil {
			return nil, err
		}
		if err := db.Ping(); err != nil {
			db.Close()
			return nil, err
		}
		return db, nil
	}
	t.Cleanup(func() { openFanoutDB = orig })
	return &calls
}

// newFanoutTestSession builds a connected PostgreSQL-family session whose
// main handle is a local sqlite file — enough for DBFor mechanics, which only
// route *sql.DB handles and never speak the wire protocol.
func newFanoutTestSession(t *testing.T) *DatabaseSession {
	t.Helper()
	main, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "main.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := main.Ping(); err != nil {
		t.Fatal(err)
	}
	s := NewDatabaseSession("test-fanout")
	s.db = main
	s.dbType = "postgres"
	s.fanout = true
	s.config = ConnectionConfig{DBType: "postgres", DBName: "postgres", Host: "db.example"}
	s.extra = make(map[string]*dbHandle)
	s.setStatus(StatusConnected)
	// Disconnect (not just main.Close) so every lazily opened handle releases
	// its file before t.TempDir cleanup — Windows refuses to unlink open files.
	t.Cleanup(func() { s.Disconnect() })
	return s
}

func TestDatabaseSessionConnectRetainsConfig(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "app.db")
	s := NewDatabaseSession("test-sqlite")
	cfg := ConnectionConfig{DBType: "sqlite", Host: dbFile}
	if err := s.Connect(cfg); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer s.Disconnect()

	if s.config.Host != dbFile || s.config.DBType != "sqlite" {
		t.Fatalf("config not retained: %+v", s.config)
	}
	if s.fanout {
		t.Fatal("sqlite must not be a fan-out type")
	}
}

func TestDatabaseSessionDBForNonFanout(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "app.db")
	s := NewDatabaseSession("test-sqlite")
	if err := s.Connect(ConnectionConfig{DBType: "sqlite", Host: dbFile}); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer s.Disconnect()

	for _, name := range []string{"", "anything", "other.db"} {
		db, err := s.DBFor(name)
		if err != nil {
			t.Fatalf("DBFor(%q): %v", name, err)
		}
		if db != s.DB() {
			t.Fatalf("DBFor(%q) returned a non-main handle for a non-fanout type", name)
		}
	}
}

func TestDatabaseSessionDBForFanoutCaching(t *testing.T) {
	calls := stubFanoutOpener(t)
	s := newFanoutTestSession(t)

	// Empty and configured names resolve to the main handle, no dialing.
	for _, name := range []string{"", "postgres"} {
		db, err := s.DBFor(name)
		if err != nil {
			t.Fatalf("DBFor(%q): %v", name, err)
		}
		if db != s.DB() {
			t.Fatalf("DBFor(%q) should return the main handle", name)
		}
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("main-handle lookups dialed %d times", got)
	}

	a1, err := s.DBFor("alpha")
	if err != nil {
		t.Fatalf("DBFor(alpha): %v", err)
	}
	a2, err := s.DBFor("alpha")
	if err != nil {
		t.Fatalf("DBFor(alpha) again: %v", err)
	}
	if a1 != a2 {
		t.Fatal("DBFor(alpha) returned different handles on repeated calls")
	}
	b, err := s.DBFor("beta")
	if err != nil {
		t.Fatalf("DBFor(beta): %v", err)
	}
	if b == a1 {
		t.Fatal("DBFor(beta) returned alpha's handle")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("opener called %d times, want 2 (one per distinct database)", got)
	}
}

func TestDatabaseSessionDBForEvictsLRU(t *testing.T) {
	calls := stubFanoutOpener(t)
	s := newFanoutTestSession(t)
	handles := map[string]*sql.DB{}
	for _, name := range []string{"d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8"} {
		db, err := s.DBFor(name)
		if err != nil {
			t.Fatalf("DBFor(%s): %v", name, err)
		}
		handles[name] = db
	}
	if len(s.extra) != maxFanoutHandles {
		t.Fatalf("extra holds %d handles, want %d", len(s.extra), maxFanoutHandles)
	}
	// Make d1 the least-recently-used, deterministically.
	s.mu.Lock()
	s.extra["d1"].lastUsed = time.Now().Add(-time.Hour)
	s.mu.Unlock()

	if _, err := s.DBFor("d9"); err != nil {
		t.Fatalf("DBFor(d9): %v", err)
	}
	if _, ok := s.extra["d1"]; ok {
		t.Fatal("d1 should have been evicted as the LRU idle handle")
	}
	if err := handles["d1"].Ping(); !isDBClosedErr(err) {
		t.Fatalf("evicted handle Ping = %v, want database-is-closed", err)
	}
	if err := handles["d8"].Ping(); err != nil {
		t.Fatalf("non-evicted handle d8 should still work: %v", err)
	}
	if len(s.extra) != maxFanoutHandles {
		t.Fatalf("extra holds %d handles after eviction, want %d", len(s.extra), maxFanoutHandles)
	}

	// Re-accessing an evicted database transparently reopens it.
	reopened, err := s.DBFor("d1")
	if err != nil {
		t.Fatalf("DBFor(d1) after eviction: %v", err)
	}
	if reopened == handles["d1"] {
		t.Fatal("reopened handle should be a fresh *sql.DB")
	}
	if err := reopened.Ping(); err != nil {
		t.Fatalf("reopened handle Ping: %v", err)
	}
	// 8 initial + d9 + d1 reopen = 10 dials.
	if got := calls.Load(); got != 10 {
		t.Fatalf("opener called %d times, want 10", got)
	}
}

func TestDatabaseSessionDBForNeverEvictsBusy(t *testing.T) {
	stubFanoutOpener(t)
	s := newFanoutTestSession(t)

	handles := map[string]*sql.DB{}
	for _, name := range []string{"d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8"} {
		db, err := s.DBFor(name)
		if err != nil {
			t.Fatalf("DBFor(%s): %v", name, err)
		}
		handles[name] = db
	}
	// d1 is LRU but busy: hold a dedicated connection so Stats().InUse > 0.
	s.mu.Lock()
	s.extra["d1"].lastUsed = time.Now().Add(-time.Hour)
	s.mu.Unlock()
	busyConn, err := handles["d1"].Conn(context.Background())
	if err != nil {
		t.Fatalf("hold conn on d1: %v", err)
	}
	defer busyConn.Close()

	if _, err := s.DBFor("d9"); err != nil {
		t.Fatalf("DBFor(d9): %v", err)
	}
	if _, ok := s.extra["d1"]; !ok {
		t.Fatal("busy handle d1 must never be evicted")
	}
	if err := handles["d1"].Ping(); err != nil {
		t.Fatalf("busy handle d1 should still be open: %v", err)
	}
}

func TestDatabaseSessionDisconnectClosesAllHandles(t *testing.T) {
	stubFanoutOpener(t)
	s := newFanoutTestSession(t)

	extra, err := s.DBFor("alpha")
	if err != nil {
		t.Fatalf("DBFor(alpha): %v", err)
	}
	main := s.DB()

	if err := s.Disconnect(); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if err := main.Ping(); !isDBClosedErr(err) {
		t.Fatalf("main handle Ping after Disconnect = %v, want database-is-closed", err)
	}
	if err := extra.Ping(); !isDBClosedErr(err) {
		t.Fatalf("extra handle Ping after Disconnect = %v, want database-is-closed", err)
	}
	if s.extra != nil {
		t.Fatal("extra handle table should be released on Disconnect")
	}
	if _, err := s.DBFor("alpha"); err == nil {
		t.Fatal("DBFor after Disconnect should fail")
	}
}
