// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newWritePathPool is pgxpool.NewWithConfig, held in a package-level var
// purely as a test seam -- the same device write_observer.go's
// parseCypherFrontend uses, and for the same reason. NewWithConfig (pgx
// v5.10.0) returns an error only for a configuration puddle rejects, which
// means only MaxConns < 1, and get below always sets MaxConns itself: so
// nothing a caller can do reaches the fall-back-to-the-main-pool branch, and
// that branch is precisely the one that must not stay silent. Production
// always runs with this default value; nothing but writepool_test.go ever
// reassigns it.
var newWritePathPool = pgxpool.NewWithConfig

// writePathPoolConns and writePathPoolIdleTime size the write path's own
// pool (writePathPool): two connections -- the watermark bumps queue on one
// row lock in PostgreSQL anyway, and Apply's read-backs are serialized by
// applyMu, so a second connection is all it takes for neither to wait on
// the other -- closed after a minute idle, since an engine a caller never
// stops (every test that builds one directly) would otherwise keep them
// open for the life of the process. Never reduce it to 1: an acquire here uses
// the caller's context, and TestSaveSnapshotRefusesWhileAnEarlierBumpIsInFlight
// holds one connection on a stalled bump while a later write needs another, so
// a single connection makes that test hang to the package timeout rather than
// fail.
const (
	writePathPoolConns    = 2
	writePathPoolIdleTime = time.Minute
)

// writePathPool is the small pool the write path's own statements run on:
// the eager watermark bump (BumpWatermark) and Apply's read-back
// (readBack). Both can run while the caller holds one of the main pool's
// connections -- a bump happens at a transaction's or batch's first
// mutating call, inside its delegate; a mid-batch Commit applies, and so
// reads back, before its batch lets go of its connection -- and drawing a
// second connection from that same pool is what made writers wait on each
// other once it was saturated: with a deadline the writes failed and the
// watermark stopped being trusted; without one (a daemon's context) they
// waited for good. Statements on this pool never wait for a connection of
// the main pool, and never hold one of this pool while waiting for another
// of it, so nothing here can close that circle again.
//
// Created from the main pool's own configuration on first use, minus the
// pg driver's connection hooks (its composite-type registration, which the
// write path's plain SQL never reads, and whose release hook would destroy
// every connection made before the schema exists), and with an exec mode
// that never caches a plan in place of pgx's default (planSafeExecMode).
// Closed by
// CloseWritePool, after the shutdown save (Driver.Close); from then on get
// hands out the main pool again, which is what a write racing shutdown used
// before this pool existed.
//
// CloseWritePool is the only thing that closes it, and no point in the
// engine's own lifecycle can: Stop must leave it open for the save (above),
// and an Engine has no later event of its own. So an engine nobody closes
// keeps this pool -- and with it pgxpool's own background health-check
// goroutine -- until the process exits; the idle connections do time out
// after writePathPoolIdleTime, that goroutine does not.
//
// Production closes it on every path out of a driver, so that exposure was
// always a test's: Driver.Close runs Stop, the save and then CloseWritePool,
// and Open has no path that builds an engine and abandons it. Tests build
// Engines directly and drop them, and used to leak one pool each: one
// measured run of this package's integration suite created 69 and left 51 of
// them, and their goroutines, running. They no longer can. The pools created
// while a test runs are closed when it ends, from the fixture every test
// here that touches PostgreSQL already goes through, rather than by a
// convention each test has to remember -- graphtest.PGAvailable's hook,
// installed in write_pool_leak_guard_integration_test.go and measured by
// TestWritePathPoolDoesNotOutliveTheTestThatCreatedIt. A test whose engine
// is done before the test is should still close the pool itself, in
// Driver.Close's order (stopEngineAndCloseWritePool); closing twice is safe.
type writePathPool struct {
	mu     sync.Mutex
	pool   *pgxpool.Pool
	closed bool

	// mode is pool's connections' default exec mode (planSafeExecMode),
	// set together with pool.
	mode pgx.QueryExecMode

	// mainMode is the exec mode a statement that falls back to the main
	// pool is sent in there, read once.
	mainMode mainPoolMode

	// warned records that the Warn below has already been logged, so a
	// pool that cannot be created does not log once per write-path
	// statement for the rest of the process's life. The creation itself is
	// still retried on every get: the failure may be transient, and
	// recovering from it is worth more than a second log line.
	warned bool
}

// get returns the pool to run a write-path statement on: this one, created
// on first use, or main when it is closed or cannot be created. nil when
// main is.
//
// Falling back to main is not silent: that pool is the one the write's own
// caller may already hold a connection of, which is the hazard this type
// exists to remove, so the first failure is logged at Warn with its error
// (see warned). log may be nil, for a test that constructs this type
// directly.
//
// A statement run on this pool's connections is never planned generically
// (planSafeExecMode is their default exec mode); one run on main is, unless
// it carries that mode itself, which is what db is for.
func (w *writePathPool) get(main *pgxpool.Pool, log *slog.Logger) *pgxpool.Pool {
	return w.db(main, log).pool
}

// db is get together with the exec mode a statement has to be sent in on
// the pool get returns for PostgreSQL to plan it for its actual parameters
// every time (planSafeExecMode). On this pool that is the connections' own
// default already; on main it usually is not, so every statement sent
// through the result carries it (planSafeDB.Query) rather than main's
// configuration being changed for BloodHound's own statements. The zero
// planSafeDB, for a nil main, holds no pool.
func (w *writePathPool) db(main *pgxpool.Pool, log *slog.Logger) planSafeDB {
	if main == nil {
		return planSafeDB{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return w.mainMode.db(main)
	}
	if w.pool == nil {
		cfg := main.Config()
		cfg.MaxConns = writePathPoolConns
		cfg.MinConns = 0
		cfg.MinIdleConns = 0
		cfg.MaxConnIdleTime = writePathPoolIdleTime
		cfg.AfterConnect = nil
		cfg.AfterRelease = nil
		cfg.ConnConfig.DefaultQueryExecMode = planSafeExecMode(cfg.ConnConfig)
		pool, err := newWritePathPool(context.Background(), cfg)
		if err != nil {
			if log != nil && !w.warned {
				w.warned = true
				log.Warn("bloodtrail: the write path's own connection pool could not be created",
					slog.String("consequence", "watermark bumps and read-backs run on BloodHound's pool, where a write holding a connection can wait on another's"),
					slog.Any("error", err),
				)
			}
			return w.mainMode.db(main)
		}
		w.pool, w.mode = pool, cfg.ConnConfig.DefaultQueryExecMode
	}
	return planSafeDB{pool: w.pool, mode: w.mode}
}

// mainPoolDB is main with the exec mode a plan-safe statement needs there
// (planSafeExecMode): where the write path's statements (db) and the
// serving path's (serveReadPool.get) go when their own pool is closed or
// cannot be created. It reads main's configuration, which pgxpool copies
// whole on every call; those two read it through a mainPoolMode instead.
func mainPoolDB(main *pgxpool.Pool) planSafeDB {
	return planSafeDB{pool: main, mode: planSafeExecMode(main.Config().ConnConfig)}
}

// mainPoolMode remembers mainPoolDB's exec mode for the last main pool it
// was asked about. A pool's configuration does not change once the pool is
// created, so the mode is read once per main pool rather than once per
// statement that falls back to it. Not safe for concurrent use: its owner's
// mutex guards it.
type mainPoolMode struct {
	pool *pgxpool.Pool
	mode pgx.QueryExecMode
}

// db is mainPoolDB(main), its mode read from main only when main is not the
// pool it was last read for.
func (m *mainPoolMode) db(main *pgxpool.Pool) planSafeDB {
	if m.pool != main {
		m.pool, m.mode = main, mainPoolDB(main).mode
	}
	return planSafeDB{pool: main, mode: m.mode}
}

// planSafeDB is a pool and the exec mode every statement this package runs
// on it is sent in, so that PostgreSQL plans each for its actual parameters
// every time (planSafeExecMode): the write path's own pool or the main pool
// it falls back to (writePathPool.db), and likewise the serving path's
// (serveReadPool.get). The zero planSafeDB holds no pool.
//
// A planSafeDB with conn set runs every statement on that one connection
// instead of the pool: the serving pool's connection a served read holds
// for the transaction that reads inside its View's snapshot
// (readInViewSnapshot).
type planSafeDB struct {
	pool *pgxpool.Pool
	mode pgx.QueryExecMode
	conn *pgx.Conn
}

// Query is pool.Query, or conn.Query, in db's exec mode.
func (db planSafeDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if db.conn != nil {
		return db.conn.Query(ctx, sql, append([]any{db.mode}, args...)...)
	}
	return db.pool.Query(ctx, sql, append([]any{db.mode}, args...)...)
}

// QueryRow is pool.QueryRow, or conn.QueryRow, in db's exec mode.
func (db planSafeDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if db.conn != nil {
		return db.conn.QueryRow(ctx, sql, append([]any{db.mode}, args...)...)
	}
	return db.pool.QueryRow(ctx, sql, append([]any{db.mode}, args...)...)
}

// planSafeExecMode returns the exec mode a write-path or serving-path
// statement runs in on a connection configured by cc: cc's own default,
// unless that default is pgx's QueryExecModeCacheStatement, which is
// replaced.
//
// QueryExecModeCacheStatement prepares each statement under a name and keeps
// it for the life of the connection. Once PostgreSQL has planned a named
// statement five times for its actual parameters, it also makes a generic
// plan, for no parameter values in particular, and uses that from then on
// whenever its estimated cost is below the custom plans' average. The
// generic plan is costed for the table as it was when it was made, and is
// not costed again as the table grows, only replaced when something
// invalidates it (an ANALYZE of the table, say). This pool's two long-lived
// connections run a statement for the sixth time early in an ingest, while
// the edge table is smallest, and the cheapest plan for a small table is a
// hash join that reads the whole partition: kept while the ingest grows the
// table, it read 2.4 M edges for every 500-triple read-back batch, 1.3 s
// against about 1 ms for the index lookup a fresh plan makes. The serving
// path's pool (serveReadPool) is as small and as long-lived, and a served
// answer's hydration runs the same edge-batch statement and two lookups by
// id, so its statements run in this mode too.
//
// The replacement sends every statement as the unnamed statement, which
// PostgreSQL plans afresh for its parameters on each execution:
// QueryExecModeCacheDescribe, which caches only a statement's parameter and
// result types and so stays one round trip, or QueryExecModeDescribeExec, a
// round trip more, when cc disables the description cache that mode needs.
// Both decode results exactly as QueryExecModeCacheStatement does. Parsing
// the statement on every execution costs about half a millisecond more on a
// 500-triple batch than executing a prepared one.
//
// Any other configured mode is kept: none of them names a statement, and a
// deployment chose it (QueryExecModeSimpleProtocol for a connection pooler,
// say). A server-side plan_cache_mode would also do, but as a connection
// parameter it fails the connection on a pooler that refuses unknown
// startup parameters, and it cannot be given to BloodHound's own pool, which
// these statements fall back to, without changing every statement there.
func planSafeExecMode(cc *pgx.ConnConfig) pgx.QueryExecMode {
	if cc.DefaultQueryExecMode != pgx.QueryExecModeCacheStatement {
		return cc.DefaultQueryExecMode
	}
	if cc.DescriptionCacheCapacity > 0 {
		return pgx.QueryExecModeCacheDescribe
	}
	return pgx.QueryExecModeDescribeExec
}

// close closes the pool, without waiting for a statement still running on
// it, and makes get hand out the main pool from here on. Idempotent.
func (w *writePathPool) close() {
	w.mu.Lock()
	pool := w.pool
	w.pool, w.closed = nil, true
	w.mu.Unlock()

	if pool != nil {
		go pool.Close()
	}
}
