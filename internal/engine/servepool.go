// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
)

// newServeReadPool is pgxpool.NewWithConfig, held in a package-level var
// purely as a test seam, exactly as writepool.go's newWritePathPool is: the
// fixture every PostgreSQL test in this package goes through closes the
// pools created through it when the test ends
// (serve_pool_leak_guard_integration_test.go). Production always runs with
// this default value.
var newServeReadPool = pgxpool.NewWithConfig

// serveReadPoolConns and serveReadPoolIdleTime size the serving path's own
// pool (serveReadPool). Four connections: what runs on it is short and
// bounded -- a hydration's node, edge and edge-property queries, and a kind
// table lookup -- but every served read that completes its answer from
// PostgreSQL takes one in turn, and a pathfinding burst is the shape that
// produces many at once. Never fewer than one is required for progress;
// more only shortens the queue. Closed after a minute idle, as the write
// path's pool is, since an engine a caller never closes would otherwise
// keep them open for the life of the process.
const (
	serveReadPoolConns    = 4
	serveReadPoolIdleTime = time.Minute
)

// serveReadPool is the small pool the serving path's own PostgreSQL reads
// run on: the rows that complete a served answer (hydratePaths,
// hydrateEdgePropsByID) and the kind-table lookups for a kind the serving
// View does not name (kindNamesByID, kindIDByName). Every one of them runs
// inside a served read, and a served read's caller may already hold a
// connection of BloodHound's pool: a ReadTransaction keeps the connection
// its first PostgreSQL call took until it ends. Drawing a second connection
// from that same pool is what made served reads wait on each other once it
// was saturated -- each holding one connection and waiting for another,
// none able to finish until its context ended, which BloodHound's API does
// not set by default. The stock driver runs the same reads on the
// connection it holds.
//
// Nothing that runs on this pool ever waits for a connection of
// BloodHound's pool, or for anything else, while it holds one of this
// pool's: each statement takes a connection, reads its rows and gives it
// back before the next one runs -- or, for a read inside a clean point's
// snapshot (readInViewSnapshot), the read's statements run one after another
// on the one connection it holds for its transaction -- and the one thing
// that can reach PostgreSQL after a hydration's queries (naming kinds the
// View lacks) runs only once they have returned their connection. A served
// read holds at most one of this pool's connections at a time. It can hold
// a connection of BloodHound's pool while it waits here, and never the
// other way round, so the two pools cannot form a wait cycle. The write
// path has a pool of its own (writePathPool), so served reads and writes
// never queue for each other's connections either.
//
// Created from the main pool's own configuration on first use. Unlike the
// write path's pool it keeps dawgs' connection setup
// (pg.AfterPooledConnectionEstablished): under dawgs v1.0 that installs the
// JSON codec that decodes jsonb into int64 or float64 exactly as the stock
// driver's own reads do, and a hydrated property map has to come back typed
// as the PostgreSQL answer it stands in for. The release and close hooks
// are dropped: the release hook would destroy a connection made before the
// schema existed, and dawgs v1.0's close hook belongs to the main pool's own
// connection bookkeeping. Like the write path's pool, its connections send
// every statement unnamed (planSafeExecMode), and a statement that falls
// back to the main pool carries that mode itself (planSafeDB): its four
// connections live as long, and a hydration runs read-back's edge-batch
// statement and two lookups by id, which a plan PostgreSQL cached while the
// graph was small would turn into scans of the whole partition.
//
// Closed by CloseServeReadPool (Driver.Close); from then on get hands out
// the main pool again, which is what a served read racing shutdown used
// before this pool existed. An engine nobody closes keeps it, and pgxpool's
// background goroutine, until the process exits; tests are covered by the
// fixture that closes every pool created through newServeReadPool.
type serveReadPool struct {
	mu     sync.Mutex
	pool   *pgxpool.Pool
	closed bool

	// mode is pool's connections' default exec mode (planSafeExecMode),
	// set together with pool.
	mode pgx.QueryExecMode

	// mainMode is the exec mode a statement that falls back to the main
	// pool is sent in there, read once.
	mainMode mainPoolMode

	// warned records that the creation failure below has been logged once,
	// so a pool that cannot be created does not log on every served read.
	// Creation is still retried on every get.
	warned bool
}

// get returns the pool a serving-path read runs on, with the exec mode its
// statements are sent in there (planSafeDB): this pool, created on first
// use, or main when it is closed or cannot be created. It holds no pool when
// main is nil. The first creation failure is logged at Warn: falling back to
// main restores the wait this type exists to remove.
func (p *serveReadPool) get(main *pgxpool.Pool, log *slog.Logger) planSafeDB {
	if main == nil {
		return planSafeDB{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return p.mainMode.db(main)
	}
	if p.pool == nil {
		cfg := main.Config()
		cfg.MaxConns = serveReadPoolConns
		cfg.MinConns = 0
		cfg.MinIdleConns = 0
		cfg.MaxConnIdleTime = serveReadPoolIdleTime
		cfg.AfterConnect = pg.AfterPooledConnectionEstablished
		cfg.AfterRelease = nil
		cfg.BeforeClose = nil
		cfg.ConnConfig.DefaultQueryExecMode = planSafeExecMode(cfg.ConnConfig)
		pool, err := newServeReadPool(context.Background(), cfg)
		if err != nil {
			if log != nil && !p.warned {
				p.warned = true
				log.Warn("bloodtrail: the serving path's own connection pool could not be created",
					slog.String("consequence", "served reads complete their answers on BloodHound's pool, where a read holding a connection can wait on another's"),
					slog.Any("error", err),
				)
			}
			return p.mainMode.db(main)
		}
		p.pool, p.mode = pool, cfg.ConnConfig.DefaultQueryExecMode
	}
	return planSafeDB{pool: p.pool, mode: p.mode}
}

// close closes the pool, without waiting for a statement still running on
// it, and makes get hand out the main pool from here on. Idempotent.
func (p *serveReadPool) close() {
	p.mu.Lock()
	pool := p.pool
	p.pool, p.closed = nil, true
	p.mu.Unlock()

	if pool != nil {
		go pool.Close()
	}
}

// servePool returns the pool the serving path's own PostgreSQL reads run on
// (serveReadPool), with the exec mode they are sent in there: no pool only
// for an engine with no pool at all.
func (e *Engine) servePool() planSafeDB {
	return e.readPool.get(e.pool, e.cfg.Log)
}

// CloseServeReadPool closes the serving path's own pool (serveReadPool),
// without waiting for a statement still running on it: a served read that
// races the shutdown past this point completes its answer on the main pool,
// and one already reading on this pool can fail and decline, which hands it
// to PostgreSQL. It closes the clean point's exporter first
// (closeSnapshotExporter), so no snapshot is held past it and no later
// Apply makes one. Driver.Close calls it once the engine is stopped.
// Idempotent.
func (e *Engine) CloseServeReadPool() {
	e.closeSnapshotExporter()
	e.readPool.close()
}

// readKindTable runs one kind-table lookup on db for the serving path --
// sql selects (id, name) rows filtered by arg -- and returns the rows it
// found both ways round. A name or id the table holds no row for is simply
// absent; a failed query is an error. Read-back's own lookups
// (pgKindCatalog) run the same two statements on the write path's pool.
func readKindTable(ctx context.Context, db planSafeDB, sql string, arg any) (map[int16]string, map[string]int16, error) {
	rows, err := db.Query(ctx, sql, arg)
	if err != nil {
		return nil, nil, fmt.Errorf("query the kind table: %w", err)
	}
	defer rows.Close()

	byID, byName := map[int16]string{}, map[string]int16{}
	for rows.Next() {
		var (
			id   int16
			name string
		)
		if err := rows.Scan(&id, &name); err != nil {
			return nil, nil, fmt.Errorf("scan a kind row: %w", err)
		}
		byID[id], byName[name] = name, id
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("read the kind table: %w", err)
	}
	return byID, byName, nil
}
