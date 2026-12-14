package session

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"time"

	"github.com/ys-ll/uniterm/backend/database"
	"github.com/ys-ll/uniterm/backend/log"
)

// maxFanoutHandles bounds the lazily opened per-database handles one session
// keeps (the main handle excluded). Eviction picks the least-recently-used
// idle handle; when every handle is busy the cap is exceeded temporarily
// rather than closing a handle out from under a running query.
const maxFanoutHandles = 8

// fanoutHandleMaxOpenConns caps each per-database handle's pool. Extra
// handles serve the object tree and ad-hoc queries, not bulk workloads — a
// small pool keeps "N databases × pool size" bounded on the server.
const fanoutHandleMaxOpenConns = 3

// openFanoutDB opens and pings a physical handle for dbName on the session's
// server, reusing the connection's credentials and proxy dial hook.
// Package-level var so tests can stub network dialing.
var openFanoutDB = func(config ConnectionConfig, dbName string) (*sql.DB, error) {
	dsn, err := database.BuildDSN(config.DBType, config.Host, config.User, config.Password, dbName, config.DBParams, config.Port)
	if err != nil {
		return nil, err
	}
	db, err := database.NewDBWithDial(config.DBType, dsn, dbProxyDial(config))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(fanoutHandleMaxOpenConns)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// dbHandle is one lazily opened per-database connection pool.
type dbHandle struct {
	db       *sql.DB
	lastUsed time.Time // guarded by DatabaseSession.mu
}

type DatabaseSession struct {
	baseSession
	db     *sql.DB
	dbType string
	closed bool
	// config is retained for the session lifetime so fan-out handles can
	// rebuild a DSN targeting another database on the same server. The
	// password stays in memory either way (SSH sessions keep theirs for
	// reconnect), so retention does not widen the secret's exposure class.
	config ConnectionConfig
	// fanout reports whether this session's database type supports lazily
	// opening additional databases (PostgreSQL family; see
	// database.DatabaseFanout). When false, DBFor always returns the main
	// handle and Dialect.PrepareConn carries any database switching.
	fanout bool
	// extra holds lazily opened per-database handles, keyed by database
	// name. The main handle (config.DBName) is NOT stored here; it lives in
	// db and is never evicted.
	extra map[string]*dbHandle
}

func NewDatabaseSession(id string) *DatabaseSession {
	return &DatabaseSession{
		baseSession: baseSession{
			id:          id,
			sessionType: "database",
			status:      StatusDisconnected,
		},
	}
}

func (s *DatabaseSession) Connect(config ConnectionConfig) error {
	log.Writef("[DatabaseSession.Connect] id=%s, dbType=%s, host=%s, port=%d, user=%s, dbName=%s",
		s.id, config.DBType, config.Host, config.Port, config.User, config.DBName)

	s.setStatus(StatusConnecting)

	s.dbType = config.DBType
	// Fan-out types accept an empty database name and land on the
	// maintenance database; the full cluster then stays browsable.
	if maint, ok := database.FanoutMaintenanceDB(config.DBType); ok {
		s.fanout = true
		if config.DBName == "" {
			config.DBName = maint
		}
	}
	s.config = config
	s.extra = make(map[string]*dbHandle)

	if config.Name != "" {
		s.title = config.Name
	} else if config.DBType == "sqlite" {
		// File-backed: title the session after the database file.
		s.title = filepath.Base(config.Host)
	} else {
		s.title = fmt.Sprintf("%s:%s@%s:%d", config.DBType, config.User, config.Host, config.Port)
	}

	dsn, err := database.BuildDSN(config.DBType, config.Host, config.User, config.Password, config.DBName, config.DBParams, config.Port)
	if err != nil {
		log.Writef("[DatabaseSession.Connect] BuildDSN failed: %v", err)
		s.setStatus(StatusError)
		return err
	}
	log.Writef("[DatabaseSession.Connect] DSN built, opening database...")

	db, err := database.NewDBWithDial(config.DBType, dsn, dbProxyDial(config))
	if err != nil {
		log.Writef("[DatabaseSession.Connect] NewDB failed: %v", err)
		s.setStatus(StatusError)
		return err
	}

	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)

	log.Writef("[DatabaseSession.Connect] db opened, pinging...")

	if err := db.Ping(); err != nil {
		log.Writef("[DatabaseSession.Connect] Ping failed: %v", err)
		db.Close()
		s.setStatus(StatusError)
		return fmt.Errorf("ping %s: %w", config.DBType, err)
	}

	log.Writef("[DatabaseSession.Connect] ping OK, connected successfully")
	s.db = db
	s.setStatus(StatusConnected)
	return nil
}

func (s *DatabaseSession) Disconnect() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	extra := s.extra
	s.extra = nil
	s.mu.Unlock()

	if s.db != nil {
		database.DropSchemaCache(s.db)
		s.db.Close()
	}
	for _, h := range extra {
		database.DropSchemaCache(h.db)
		h.db.Close()
	}
	s.setStatus(StatusDisconnected)
	return nil
}

func (s *DatabaseSession) IsConnected() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status == StatusConnected && s.db != nil
}

func (s *DatabaseSession) Write(data []byte) error {
	return nil
}

func (s *DatabaseSession) Resize(cols, rows int) error {
	return nil
}

// DB returns the main database/sql handle — the one bound to the configured
// (or maintenance) database. Kept for callers that operate on the session's
// home database only; anything tree-node-addressed should use DBFor.
func (s *DatabaseSession) DB() *sql.DB {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db
}

// DBFor returns the physical handle for the given database name. For
// non-fan-out types (MySQL family and friends) it is always the main handle
// — those switch databases per connection via Dialect.PrepareConn. For
// fan-out types (PostgreSQL family), an empty name or the configured
// database returns the main handle; any other database is opened lazily,
// cached, and subject to LRU eviction once maxFanoutHandles is exceeded.
//
// dbName must be the plain database name — callers holding a composite tree
// node ("db.schema") split it first (database.SplitDBNode).
func (s *DatabaseSession) DBFor(dbName string) (*sql.DB, error) {
	s.mu.Lock()
	if s.closed || s.db == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("database session %s is not connected", s.id)
	}
	if !s.fanout || dbName == "" || dbName == s.config.DBName {
		db := s.db
		s.mu.Unlock()
		return db, nil
	}
	if h, ok := s.extra[dbName]; ok {
		h.lastUsed = time.Now()
		db := h.db
		s.mu.Unlock()
		return db, nil
	}
	config := s.config
	s.mu.Unlock()

	// Dial without holding the lock (network I/O); re-check on reacquire.
	db, err := openFanoutDB(config, dbName)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.db == nil {
		db.Close()
		return nil, fmt.Errorf("database session %s is not connected", s.id)
	}
	if h, ok := s.extra[dbName]; ok {
		// A concurrent DBFor won the open race: keep the existing handle.
		db.Close()
		h.lastUsed = time.Now()
		return h.db, nil
	}
	s.evictIdleLocked()
	s.extra[dbName] = &dbHandle{db: db, lastUsed: time.Now()}
	return db, nil
}

// evictIdleLocked enforces maxFanoutHandles by closing the least-recently-
// used idle handle. A handle with connections in use (Stats().InUse > 0) is
// never evicted; when every handle is busy the cap is exceeded until idles
// appear. Caller must hold s.mu.
func (s *DatabaseSession) evictIdleLocked() {
	for len(s.extra) >= maxFanoutHandles {
		oldest := ""
		var oldestTime time.Time
		for name, h := range s.extra {
			if h.db.Stats().InUse > 0 {
				continue
			}
			if oldest == "" || h.lastUsed.Before(oldestTime) {
				oldest, oldestTime = name, h.lastUsed
			}
		}
		if oldest == "" {
			return
		}
		log.Writef("[DatabaseSession] evicting idle handle for %s (session %s)", oldest, s.id)
		database.DropSchemaCache(s.extra[oldest].db)
		s.extra[oldest].db.Close()
		delete(s.extra, oldest)
	}
}

// CloseFanoutHandle closes and drops the lazily opened handle for dbName,
// if one exists. Called after DROP DATABASE so the dead handle never serves
// another query; the next DBFor reopens against whatever the name now
// resolves to.
func (s *DatabaseSession) CloseFanoutHandle(dbName string) {
	s.mu.Lock()
	h, ok := s.extra[dbName]
	if ok {
		delete(s.extra, dbName)
	}
	s.mu.Unlock()
	if ok {
		database.DropSchemaCache(h.db)
		h.db.Close()
	}
}

// DBType returns the database type string.
func (s *DatabaseSession) DBType() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dbType
}
