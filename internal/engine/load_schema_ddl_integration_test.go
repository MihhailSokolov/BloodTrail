// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestSnapshotLoadDoesNotDeadlockWithSchemaDDL pins the lock order of the
// snapshot load against dawgs' schema DDL (AssertSchema), run by a second
// driver while the load is in flight -- what BloodHound's tool API, a
// second BloodHound process or an old graph's migration can do to a running
// BloodTrail.
//
// dawgs v1.0's schema_up.sql runs in one transaction and takes ACCESS
// EXCLUSIVE on graph (its create_graph_traversal_epoch trigger) and then on
// node. The load's REPEATABLE READ transaction once read kind, node and edge
// and only then graph (its multi-graph probe): it held node while waiting for
// graph, the DDL held graph while waiting for node, and PostgreSQL aborted
// one of them with a deadlock. Which one depends on timing: the load got
// 40P01, or AssertSchema got 25P02, because dawgs v1.0.2 drops the 40P01 of
// its multi-statement schema exec and returns the next statement's error.
//
// The interleaving is made deterministic, not left to luck:
//
//  1. a holder session takes ACCESS EXCLUSIVE on edge, so the load parks on
//     its edge scan, holding everything it read before it;
//  2. AssertSchema starts and runs until it waits on a lock the load holds;
//  3. the holder lets go, and the load and the DDL must both finish.
//
// With graph read first, the DDL waits on graph behind the load and runs once
// the load commits. dawgs v0.x takes no strong lock on graph, so there it
// waits on node, behind the load, either way.
func TestSnapshotLoadDoesNotDeadlockWithSchemaDDL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pgDriver, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	graphtest.LoadDataset(t, pgDriver, traversalShapesPath)
	wantNodes, wantEdges := fixtureCounts(t)

	// Each session is told apart in pg_locks by its application_name, made
	// unique per run so a backend another run left behind cannot match.
	run := time.Now().UnixNano()
	loadApp := fmt.Sprintf("bt-ddl-test-load-%d", run)
	ddlApp := fmt.Sprintf("bt-ddl-test-ddl-%d", run)
	loadPool := appNamedPool(t, ctx, dsn, loadApp)
	ddlDriver := pg.NewDriver(size.Gibibyte, appNamedPool(t, ctx, dsn, ddlApp))
	schema := graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}

	monitor := connectPG(t, ctx, dsn)
	holder := connectPG(t, ctx, dsn)

	holdTx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatalf("holder: begin: %v", err)
	}
	if _, err := holdTx.Exec(ctx, "LOCK TABLE edge IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatalf("holder: lock edge: %v", err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			_ = holdTx.Rollback(context.Background())
		}
	}
	defer release()

	load := startAsync(func() (*loadCounts, error) {
		snap, err := engine.LoadSnapshot(ctx, pgDriver, loadPool)
		if err != nil {
			return nil, err
		}
		return &loadCounts{nodes: snap.NodeCount(), edges: snap.EdgeCount()}, nil
	})

	rel, mode := waitForLockWait(t, ctx, monitor, loadApp, load)
	if rel != "edge" {
		t.Fatalf("the load waits for %s on %s, want a wait on edge behind the holder", mode, rel)
	}
	t.Logf("load parked: waits for %s on %s", mode, rel)

	ddl := startAsync(func() (*loadCounts, error) {
		return nil, ddlDriver.AssertSchema(ctx, schema)
	})

	rel, mode = waitForLockWait(t, ctx, monitor, ddlApp, ddl)
	t.Logf("AssertSchema parked: waits for %s on %s", mode, rel)

	release()

	for _, side := range []struct {
		name string
		res  *asyncResult
	}{{"LoadSnapshot", load}, {"AssertSchema", ddl}} {
		select {
		case <-side.res.done:
		case <-ctx.Done():
			t.Fatalf("%s did not finish within 30s of the start (load finished: %v, AssertSchema finished: %v)",
				side.name, isClosed(load.done), isClosed(ddl.done))
		}
		if err := side.res.err; err != nil {
			t.Errorf("%s: %v (40P01 is a deadlock; 25P02 is how dawgs v1.0.2's AssertSchema reports one)", side.name, err)
		}
	}
	if t.Failed() {
		return
	}

	if got := load.value; got.nodes != wantNodes || got.edges != wantEdges {
		t.Fatalf("the load read %d nodes and %d edges, want %d and %d", got.nodes, got.edges, wantNodes, wantEdges)
	}
}

type loadCounts struct {
	nodes, edges int
}

// asyncResult is one goroutine's outcome; value and err are set before done
// is closed, so they may be read once done is.
type asyncResult struct {
	done  chan struct{}
	value *loadCounts
	err   error
}

func startAsync(fn func() (*loadCounts, error)) *asyncResult {
	res := &asyncResult{done: make(chan struct{})}
	go func() {
		defer close(res.done)
		res.value, res.err = fn()
	}()
	return res
}

func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// appNamedPool opens a dawgs pool on dsn whose sessions carry appName as
// their application_name, connected before it returns so that connecting is
// not part of any interleaving the caller sets up. t.Cleanup closes it.
func appNamedPool(t *testing.T, ctx context.Context, dsn, appName string) *pgxpool.Pool {
	t.Helper()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = appName

	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("new pool %s: %v", appName, err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping pool %s: %v", appName, err)
	}
	return pool
}

func connectPG(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// waitForLockWait polls pg_locks until a session named appName waits for a
// lock, and returns the relation and mode it waits for. It fails the test if
// work finishes first -- it succeeded, or failed, without ever waiting, so the
// interleaving under test never happened -- or if ctx expires.
func waitForLockWait(t *testing.T, ctx context.Context, monitor *pgx.Conn, appName string, work *asyncResult) (relation, mode string) {
	t.Helper()

	const waitingLockSQL = `
SELECT coalesce(c.relname, l.locktype), l.mode
FROM pg_locks l
JOIN pg_stat_activity a ON a.pid = l.pid
LEFT JOIN pg_class c ON c.oid = l.relation
WHERE a.application_name = $1 AND NOT l.granted
LIMIT 1`

	for {
		err := monitor.QueryRow(ctx, waitingLockSQL, appName).Scan(&relation, &mode)
		if err == nil {
			return relation, mode
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("poll pg_locks for %s: %v", appName, err)
		}
		select {
		case <-work.done:
			t.Fatalf("%s finished without ever waiting for a lock (error: %v); the interleaving under test never happened", appName, work.err)
		case <-ctx.Done():
			t.Fatalf("%s never waited for a lock within 30s", appName)
		case <-time.After(5 * time.Millisecond):
		}
	}
}
