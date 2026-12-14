package database

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

// The PostgreSQL tree reuses the MSSQL composite-node encoding
// ("db.schema" nodes, schema-qualified table names); these tests lock the
// quoting and node-splitting behavior.

func TestPostgresQualifyTable(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"employees", `"employees"`},
		{"sales.employees", `"sales"."employees"`},
		{"my.db.sales", `"my.db"."sales"`},
	}
	p := &postgresProvider{}
	for _, tc := range cases {
		if got := p.Dialect().QualifyTable(tc.in); got != tc.want {
			t.Errorf("QualifyTable(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestPostgresQualifyWithNodeSchema(t *testing.T) {
	cases := []struct {
		dbName    string
		tableName string
		want      string
	}{
		{"shop.sales", "newtbl", "sales.newtbl"},
		{"shop.sales", "dbo.explicit", "dbo.explicit"},
		{"shop", "newtbl", "newtbl"},
		{"", "newtbl", "newtbl"},
	}
	p := &postgresProvider{}
	for _, tc := range cases {
		if got := p.qualifyWithNodeSchema(tc.dbName, tc.tableName); got != tc.want {
			t.Errorf("qualifyWithNodeSchema(%q, %q) = %q, want %q",
				tc.dbName, tc.tableName, got, tc.want)
		}
	}
}

// TestPostgresDSNParsesWithPgx locks the DSN shape the provider generates to
// what the pgx stdlib driver accepts. lib/pq was lenient about unknown URL
// query parameters; pgx treats them as runtime parameters, but a handful of
// lib/pq-era keywords are rejected outright — a regression here would break
// every postgres connection at sql.Open time.
func TestPostgresDSNParsesWithPgx(t *testing.T) {
	cases := []struct {
		name        string
		extraParams string
	}{
		{"plain", ""},
		{"sslmode override", "sslmode=require"},
		{"connect timeout", "connect_timeout=10"},
		{"runtime param", "search_path=public,app"},
		{"combined", "sslmode=verify-full&connect_timeout=5&application_name=uniterm"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dsn, err := BuildDSN("postgres", "pg.example.com", "user", "pass", "appdb", tc.extraParams, 5433)
			if err != nil {
				t.Fatalf("BuildDSN: %v", err)
			}
			cfg, err := pgx.ParseConfig(dsn)
			if err != nil {
				t.Fatalf("pgx rejected generated DSN %q: %v", dsn, err)
			}
			if cfg.Host != "pg.example.com" || cfg.Port != 5433 {
				t.Errorf("host/port mismatch: host=%q port=%d", cfg.Host, cfg.Port)
			}
		})
	}
}

// TestPostgresSchemaCacheKey verifies the cache is keyed per handle by
// "dbName.tableName", so two tables on the same handle have distinct entries
// and the same (handle, dbName, tableName) tuple maps to the same
// SchemaResult pointer.
func TestPostgresSchemaCacheKey(t *testing.T) {
	db := newCaptureDB(t)

	const dbName = "test_cache_db_key"
	const tbl1 = "users_key"
	const tbl2 = "orders_key"
	cache := pgSchemaCacheFor(db)
	cache.Delete(dbName + "." + tbl1)
	cache.Delete(dbName + "." + tbl2)

	r1 := &SchemaResult{Columns: []ColumnInfo{{Name: "id", Type: "int"}}}
	r2 := &SchemaResult{Columns: []ColumnInfo{{Name: "qty", Type: "int"}}}

	cache.Store(dbName+"."+tbl1, r1)
	cache.Store(dbName+"."+tbl2, r2)

	// Same key returns same pointer.
	if got, ok := cache.Load(dbName + "." + tbl1); !ok || got != r1 {
		t.Errorf("cache miss for %s.%s after Store", dbName, tbl1)
	}
	if got, ok := cache.Load(dbName + "." + tbl2); !ok || got != r2 {
		t.Errorf("cache miss for %s.%s after Store", dbName, tbl2)
	}

	// Different tables do not collide.
	if r1 == r2 {
		t.Fatal("r1 and r2 must be distinct pointers")
	}

	// Clean up so we don't leak across runs.
	DropSchemaCache(db)
}

// TestPostgresSchemaCacheIsolatedByHandle locks the multi-session contract:
// two handles (two sessions, or two fan-out databases) with identical
// db.table keys never see each other's cached schema, and dropping one
// handle's cache leaves the other's intact.
func TestPostgresSchemaCacheIsolatedByHandle(t *testing.T) {
	dbA := newCaptureDB(t)
	dbB := newCaptureDB(t)

	const key = "shop.users"
	a := &SchemaResult{Columns: []ColumnInfo{{Name: "id", Type: "int"}}}
	b := &SchemaResult{Columns: []ColumnInfo{{Name: "uuid", Type: "text"}}}
	pgSchemaCacheFor(dbA).Store(key, a)
	pgSchemaCacheFor(dbB).Store(key, b)

	if got, _ := pgSchemaCacheFor(dbA).Load(key); got != a {
		t.Errorf("handle A read %v, want its own entry", got)
	}
	if got, _ := pgSchemaCacheFor(dbB).Load(key); got != b {
		t.Errorf("handle B read %v, want its own entry", got)
	}

	DropSchemaCache(dbA)
	if _, ok := pgSchemaCacheFor(dbA).Load(key); ok {
		t.Error("handle A entry should be gone after DropSchemaCache")
	}
	if got, ok := pgSchemaCacheFor(dbB).Load(key); !ok || got != b {
		t.Errorf("handle B entry must survive DropSchemaCache(A): got=%v ok=%v", got, ok)
	}
	DropSchemaCache(dbB)
}

// TestPostgresSchemaCacheParallel exercises the cache under concurrent
// Store / Load from many goroutines on one handle. With -race, this catches
// any non-atomic access to the sync.Maps or any unsynchronised mutation of
// shared SchemaResult.
func TestPostgresSchemaCacheParallel(t *testing.T) {
	db := newCaptureDB(t)
	const dbName = "test_cache_db_par"
	const tbl = "users_par"
	key := dbName + "." + tbl
	cache := pgSchemaCacheFor(db)
	cache.Delete(key)

	expected := &SchemaResult{Columns: []ColumnInfo{{Name: "id", Type: "int"}}}
	cache.Store(key, expected)

	const N = 64
	var wg sync.WaitGroup
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if got, ok := cache.Load(key); !ok || got != expected {
					t.Errorf("concurrent Load returned %v ok=%v, want %v", got, ok, expected)
					return
				}
			}
		}()
	}
	wg.Wait()
	DropSchemaCache(db)
}

// TestPostgresSchemaCacheSameTableParallel verifies the design intent of
// F-115: parallel callers requesting the same (dbName, tableName) on one
// handle get the same SchemaResult pointer. We simulate the
// post-GetTableSchema cache write and confirm a parallel Load picks it up.
func TestPostgresSchemaCacheSameTableParallel(t *testing.T) {
	db := newCaptureDB(t)
	const dbName = "test_cache_db_same"
	const tbl = "users_same"
	key := dbName + "." + tbl
	cache := pgSchemaCacheFor(db)
	cache.Delete(key)

	expected := &SchemaResult{Indexes: []IndexInfo{{Name: "pk", IsPrimary: true}}}

	const N = 32
	var wg sync.WaitGroup
	wg.Add(N)

	// Half the goroutines write, half read; they must converge.
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				cache.Store(key, expected)
			} else {
				if got, ok := cache.Load(key); ok && got != expected {
					t.Errorf("got unexpected pointer %p (want %p)", got, expected)
				}
			}
		}()
	}
	wg.Wait()

	// Final value must be the one we stored.
	if got, ok := cache.Load(key); !ok || got != expected {
		t.Errorf("final cache state: got=%v ok=%v, want %v", got, ok, expected)
	}
	DropSchemaCache(db)
}

// captureDriver records statements at the driver boundary. Issue #1621 was a
// bug in the generated SQL text, not in server-side behaviour, so asserting
// on the exact statement is the only regression guard that would have caught
// it: testing QualifyTable alone does not prove the CRUD callers use it.
// No external mock dependency or live PostgreSQL server is required.
type captureDriver struct {
	mu      sync.Mutex
	queries []string
	args    [][]driver.NamedValue
}

func (d *captureDriver) Open(string) (driver.Conn, error) { return &captureConn{d: d}, nil }

func (d *captureDriver) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queries = nil
	d.args = nil
}

func (d *captureDriver) record(query string, args []driver.NamedValue) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.queries = append(d.queries, query)
	d.args = append(d.args, append([]driver.NamedValue(nil), args...))
}

func (d *captureDriver) snapshot() ([]string, [][]driver.NamedValue) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.queries...), append([][]driver.NamedValue(nil), d.args...)
}

type captureConn struct{ d *captureDriver }

func (c *captureConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("capture driver does not implement Prepare")
}
func (c *captureConn) Close() error { return nil }
func (c *captureConn) Begin() (driver.Tx, error) {
	return nil, errors.New("capture driver does not implement Begin")
}

func (c *captureConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.d.record(query, args)
	return driver.RowsAffected(1), nil
}

var crudCapture = &captureDriver{}

func init() {
	sql.Register("uniterm-pg-crud-capture", crudCapture)
}

func newCaptureDB(t *testing.T) *sql.DB {
	t.Helper()
	crudCapture.reset()
	db, err := sql.Open("uniterm-pg-crud-capture", "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestPostgresCRUDQualifiesSchemaTable locks the fix for issue #1621: the
// schema-grouped tree hands out "schema.table" names, which must be quoted as
// "schema"."table". Quoting the whole string as a single identifier produces
// DELETE FROM "public.user_log", i.e. SQLSTATE 42P01 on PostgreSQL/GaussDB.
// Bare names (the pre-1.12.4 flat tree) must keep working unchanged.
func TestPostgresCRUDQualifiesSchemaTable(t *testing.T) {
	p := &postgresProvider{}

	tables := []struct {
		name      string
		tableName string
		wantIdent string
	}{
		{"schema_qualified", "public.user_log", `"public"."user_log"`},
		{"bare_legacy", "user_log", `"user_log"`},
		{"dotted_database", "my.db.sales", `"my.db"."sales"`},
	}

	operations := []struct {
		name     string
		run      func(db *sql.DB, table string) error
		wantSQL  func(ident string) string
		wantArgs int
	}{
		{
			name: "insert",
			run: func(db *sql.DB, table string) error {
				return execCRUD(t, db, "shop", p, func(d Dialect) (string, []any, error) {
					return d.BuildInsert(db, "shop", table, map[string]any{"id": int64(7)})
				})
			},
			wantSQL: func(ident string) string {
				return `INSERT INTO ` + ident + ` ("id") VALUES ($1)`
			},
			wantArgs: 1,
		},
		{
			name: "update",
			run: func(db *sql.DB, table string) error {
				return execCRUD(t, db, "shop", p, func(d Dialect) (string, []any, error) {
					return d.BuildUpdate(db, "shop", table, map[string]any{"name": "alice"}, map[string]any{"id": int64(7)})
				})
			},
			wantSQL: func(ident string) string {
				return `UPDATE ` + ident + ` SET "name" = $1 WHERE "id" = $2`
			},
			wantArgs: 2,
		},
		{
			name: "delete",
			run: func(db *sql.DB, table string) error {
				return execCRUD(t, db, "shop", p, func(d Dialect) (string, []any, error) {
					return d.BuildDelete(db, "shop", table, map[string]any{"id": int64(7)})
				})
			},
			wantSQL: func(ident string) string {
				return `DELETE FROM ` + ident + ` WHERE "id" = $1`
			},
			wantArgs: 1,
		},
		{
			name: "drop_view",
			run: func(db *sql.DB, table string) error {
				return p.DropView(db, "shop", table)
			},
			wantSQL: func(ident string) string {
				return `DROP VIEW ` + ident
			},
			wantArgs: 0,
		},
	}

	for _, tc := range tables {
		for _, op := range operations {
			t.Run(tc.name+"/"+op.name, func(t *testing.T) {
				db := newCaptureDB(t)
				if err := op.run(db, tc.tableName); err != nil {
					t.Fatalf("%s: %v", op.name, err)
				}
				queries, args := crudCapture.snapshot()
				if len(queries) != 1 {
					t.Fatalf("got %d statements, want 1: %q", len(queries), queries)
				}
				want := op.wantSQL(tc.wantIdent)
				if queries[0] != want {
					t.Errorf("SQL = %q\nwant %q", queries[0], want)
				}
				if len(args) != 1 || len(args[0]) != op.wantArgs {
					t.Errorf("bound args = %v, want %d values", args, op.wantArgs)
				}
			})
		}
	}
}

// TestPostgresCRUDQualifiesCompositeNode locks the schema-grouped tree call
// shape: the tree passes the composite "db.schema" name as dbName with a
// bare table name. CRUD must qualify with the schema part, not the bare
// table (which resolves against search_path and fails with SQLSTATE 42P01).
func TestPostgresCRUDQualifiesCompositeNode(t *testing.T) {
	p := &postgresProvider{}
	d := p.Dialect()

	cases := []struct {
		name     string
		run      func(db *sql.DB) error
		wantSQL  string
		wantArgs int
	}{
		{
			name: "insert",
			run: func(db *sql.DB) error {
				sql, args, err := d.BuildInsert(db, "appdb.public", "ddd", map[string]any{"name": "x"})
				if err != nil {
					return err
				}
				return ExecViaDialect(db, "appdb.public", d, sql, args)
			},
			wantSQL:  `INSERT INTO "public"."ddd" ("name") VALUES ($1)`,
			wantArgs: 1,
		},
		{
			name: "insert_all_defaults",
			run: func(db *sql.DB) error {
				sql, args, err := d.BuildInsert(db, "appdb.public", "ddd", map[string]any{})
				if err != nil {
					return err
				}
				return ExecViaDialect(db, "appdb.public", d, sql, args)
			},
			wantSQL:  `INSERT INTO "public"."ddd" DEFAULT VALUES`,
			wantArgs: 0,
		},
		{
			name: "update",
			run: func(db *sql.DB) error {
				sql, args, err := d.BuildUpdate(db, "appdb.public", "ddd", map[string]any{"name": "y"}, map[string]any{"name": "x"})
				if err != nil {
					return err
				}
				return ExecViaDialect(db, "appdb.public", d, sql, args)
			},
			wantSQL:  `UPDATE "public"."ddd" SET "name" = $1 WHERE "name" = $2`,
			wantArgs: 2,
		},
		{
			name: "delete",
			run: func(db *sql.DB) error {
				sql, args, err := d.BuildDelete(db, "appdb.public", "ddd", map[string]any{"name": "x"})
				if err != nil {
					return err
				}
				return ExecViaDialect(db, "appdb.public", d, sql, args)
			},
			wantSQL:  `DELETE FROM "public"."ddd" WHERE "name" = $1`,
			wantArgs: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newCaptureDB(t)
			if err := tc.run(db); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			queries, args := crudCapture.snapshot()
			if len(queries) != 1 {
				t.Fatalf("got %d statements, want 1: %q", len(queries), queries)
			}
			if queries[0] != tc.wantSQL {
				t.Errorf("SQL = %q\nwant %q", queries[0], tc.wantSQL)
			}
			if len(args) != 1 || len(args[0]) != tc.wantArgs {
				t.Errorf("bound args = %v, want %d values", args, tc.wantArgs)
			}
		})
	}
}

// rowsDriver is a minimal query-only fake driver: every QueryContext returns
// the same fixed row set and records the SQL it was handed. Used to lock the
// shape of dictionary queries (e.g. the pg_database listing) without a live
// server.
type rowsDriver struct {
	mu      sync.Mutex
	queries []string
	cols    []string
	rows    [][]driver.Value
}

func (d *rowsDriver) Open(string) (driver.Conn, error) { return &rowsConn{d: d}, nil }

func (d *rowsDriver) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.queries...)
}

type rowsConn struct{ d *rowsDriver }

func (c *rowsConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("rows driver does not implement Prepare")
}
func (c *rowsConn) Close() error              { return nil }
func (c *rowsConn) Begin() (driver.Tx, error) { return nil, errors.New("no tx") }

func (c *rowsConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.d.mu.Lock()
	c.d.queries = append(c.d.queries, query)
	c.d.mu.Unlock()
	return &rowsRows{d: c.d, idx: -1}, nil
}

type rowsRows struct {
	d   *rowsDriver
	idx int
}

func (r *rowsRows) Columns() []string { return r.d.cols }
func (r *rowsRows) Close() error      { return nil }
func (r *rowsRows) Next(dest []driver.Value) error {
	r.idx++
	if r.idx >= len(r.d.rows) {
		return io.EOF
	}
	copy(dest, r.d.rows[r.idx])
	return nil
}

var pgDatabasesRows = &rowsDriver{
	cols: []string{"datname"},
	rows: [][]driver.Value{{"appdb"}, {"postgres"}, {"analytics"}},
}

func init() {
	sql.Register("uniterm-pg-rows", pgDatabasesRows)
}

// TestPostgresGetDatabasesListsCluster locks the multi-database browsing
// contract: the listing must come from pg_database (whole cluster), exclude
// templates and non-connectable databases, and map the datname column. The
// pre-fanout behavior (current_database() only) would fail this test.
func TestPostgresGetDatabasesListsCluster(t *testing.T) {
	db, err := sql.Open("uniterm-pg-rows", "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	p := &postgresProvider{}
	names, err := p.GetDatabases(db)
	if err != nil {
		t.Fatalf("GetDatabases: %v", err)
	}
	want := []string{"appdb", "postgres", "analytics"}
	if len(names) != len(want) {
		t.Fatalf("GetDatabases = %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("GetDatabases = %v, want %v", names, want)
		}
	}

	queries := pgDatabasesRows.snapshot()
	if len(queries) != 1 {
		t.Fatalf("got %d queries, want 1: %q", len(queries), queries)
	}
	q := queries[0]
	for _, fragment := range []string{"pg_database", "datistemplate", "datallowconn"} {
		if !strings.Contains(q, fragment) {
			t.Errorf("database listing query missing %q:\n%s", fragment, q)
		}
	}
	if strings.Contains(q, "current_database()") {
		t.Errorf("query still scoped to the connected database:\n%s", q)
	}
}

// TestFanoutMaintenanceDB locks the fan-out capability mapping: the whole
// PostgreSQL family (via postgresProvider embedding) supports per-database
// handles with "postgres" as the maintenance database; single-handle types
// and JDBC plugins must not report the capability.
func TestFanoutMaintenanceDB(t *testing.T) {
	cases := []struct {
		dbType string
		wantDB string
		wantOK bool
	}{
		{"postgres", "postgres", true},
		{"kingbase", "postgres", true},
		{"cockroachdb", "postgres", true},
		{"opengauss", "postgres", true},
		{"mysql", "", false},
		{"sqlite", "", false},
		{"sqlserver", "", false},
		{"no-such-type", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.dbType, func(t *testing.T) {
			db, ok := FanoutMaintenanceDB(tc.dbType)
			if ok != tc.wantOK || db != tc.wantDB {
				t.Errorf("FanoutMaintenanceDB(%q) = (%q, %v), want (%q, %v)",
					tc.dbType, db, ok, tc.wantDB, tc.wantOK)
			}
		})
	}
}
