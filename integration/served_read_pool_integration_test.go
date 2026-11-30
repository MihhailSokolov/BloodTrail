// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// The tests in this file pin that a read the engine serves never needs a
// second connection from the pool its caller's own read transaction may
// already hold one of. Once any call in a ReadTransaction has gone to
// PostgreSQL, the transaction keeps that connection until it ends; BloodHound's
// pathfinding does exactly that (it fetches both endpoint nodes through the
// transaction, which BloodTrail always delegates, and then calls
// FetchAllShortestPaths, which the engine serves). Whatever the engine then
// reads from PostgreSQL -- the rows that complete a path or a Cypher answer,
// or a kind the replica has not seen -- must not wait on BloodHound's pool:
// with as many such reads in flight as the pool has connections, each would
// hold one and wait for another, and none could finish until its context
// ended. The stock PostgreSQL driver runs those reads on the connection it
// holds, so the same load runs through it untouched.

var (
	servedReadPoolNodeKind = graph.StringKind("ServedReadPoolNode")
	servedReadPoolEdgeKind = graph.StringKind("ServedReadPoolEdge")
)

// servedReadPoolReaders is how many readers each test runs at once: exactly
// as many as the pool has connections, so every connection is held by a
// reader's own transaction when the readers make their served calls.
const servedReadPoolReaders = 2

// servedReadPoolFixture is a three-node chain a -> b -> c, written through a
// plain pg driver, and the dsn it lives in.
type servedReadPoolFixture struct {
	dsn     string
	a, b, c graph.ID
}

func openServedReadPoolFixture(t *testing.T, ctx context.Context) servedReadPoolFixture {
	t.Helper()
	dsn := graphtest.PGAvailable(t)

	pgDriver, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{servedReadPoolNodeKind, servedReadPoolEdgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}

	f := servedReadPoolFixture{dsn: dsn}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var ids [3]graph.ID
		for i := range ids {
			n, err := tx.CreateNode(graph.AsProperties(map[string]any{"objectid": fmt.Sprintf("served-read-pool-%d", i)}), servedReadPoolNodeKind)
			if err != nil {
				return err
			}
			ids[i] = n.ID
		}
		f.a, f.b, f.c = ids[0], ids[1], ids[2]
		if _, err := tx.CreateRelationshipByIDs(f.a, f.b, servedReadPoolEdgeKind, graph.AsProperties(map[string]any{"hop": 1})); err != nil {
			return err
		}
		_, err := tx.CreateRelationshipByIDs(f.b, f.c, servedReadPoolEdgeKind, graph.AsProperties(map[string]any{"hop": 2}))
		return err
	}); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	return f
}

// openServedReadPoolDriver opens a bloodtrail driver on a pool of exactly
// servedReadPoolReaders connections, built with dawgs' own connection hooks
// (dawgs v0.x's pg.NewPool would overwrite MaxConns with 50), and waits for
// its boot load.
func openServedReadPoolDriver(t *testing.T, ctx context.Context, dsn string) *bloodtrail.Driver {
	t.Helper()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MaxConns = servedReadPoolReaders
	cfg.MinConns = 0
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["dawgs.traversal_state_limit"] = "9000000000000000000"
	cfg.ConnConfig.RuntimeParams["dawgs.traversal_byte_limit"] = "9000000000000000000"
	cfg.AfterConnect = pg.AfterPooledConnectionEstablished
	cfg.AfterRelease = pg.AfterPooledConnectionRelease
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	db, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	if err := db.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	d := db.(*bloodtrail.Driver)
	waitForBootLoad(t, d)
	return d
}

// runBoundReaders runs servedReadPoolReaders read transactions at once. Each
// first makes a call BloodTrail delegates (a node lookup by objectid, as
// BloodHound's pathfinding does), which binds the transaction to a pooled
// connection; once every reader holds its connection, each makes served.
func runBoundReaders(ctx context.Context, d *bloodtrail.Driver, served func(tx graph.Transaction) error) (time.Duration, []error) {
	const readerDeadline = 10 * time.Second

	var (
		wg      sync.WaitGroup
		holding sync.WaitGroup
		errs    = make([]error, servedReadPoolReaders)
	)
	holding.Add(servedReadPoolReaders)
	start := time.Now()
	for i := 0; i < servedReadPoolReaders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rctx, cancel := context.WithTimeout(ctx, readerDeadline)
			defer cancel()
			errs[i] = d.ReadTransaction(rctx, func(tx graph.Transaction) error {
				_, err := tx.Nodes().Filter(query.Equals(query.NodeProperty("objectid"), "served-read-pool-0")).First()
				holding.Done()
				if err != nil {
					return err
				}
				holding.Wait() // every reader holds its pooled connection now
				return served(tx)
			})
		}(i)
	}
	wg.Wait()
	return time.Since(start), errs
}

// requireReadersFinished fails unless every reader succeeded, well inside
// its deadline, and the engine served every reader's call (served counts the
// served-marker lines the readers added to buf): a read the engine declined
// runs on the connection its transaction holds, and would pass without
// proving anything.
func requireReadersFinished(t *testing.T, elapsed time.Duration, errs []error, buf *lockedBuffer, marker string, before int) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("concurrent served reads on a saturated pool failed after %v: %v", elapsed.Round(time.Millisecond), err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("concurrent served reads on a saturated pool took %v, want them not to wait on each other", elapsed.Round(time.Millisecond))
	}
	if served := markerCount(buf, marker) - before; served != servedReadPoolReaders {
		t.Fatalf("%q logged %d times by %d readers, want every reader's call served\n%s", marker, served, servedReadPoolReaders, buf.String())
	}
}

// TestServedPathfindingDoesNotWaitForASecondConnection is BloodHound's
// pathfinding shape: the shortest-path answer is completed by reading its
// nodes and edges from PostgreSQL.
func TestServedPathfindingDoesNotWaitForASecondConnection(t *testing.T) {
	ctx := context.Background()
	f := openServedReadPoolFixture(t, ctx)
	buf := installLogCapture(t)
	d := openServedReadPoolDriver(t, ctx, f.dsn)

	before := markerCount(buf, "path engine served")
	elapsed, errs := runBoundReaders(ctx, d, func(tx graph.Transaction) error {
		paths := 0
		err := tx.Relationships().Filter(query.And(
			query.Equals(query.StartID(), f.a),
			query.Equals(query.EndID(), f.c),
		)).FetchAllShortestPaths(func(cursor graph.Cursor[graph.Path]) error {
			for range cursor.Chan() {
				paths++
			}
			return cursor.Error()
		})
		if err == nil && paths != 1 {
			err = fmt.Errorf("got %d paths, want 1", paths)
		}
		return err
	})
	requireReadersFinished(t, elapsed, errs, buf, "path engine served", before)
}

// TestServedCypherEdgeHydrationDoesNotWaitForASecondConnection is the Cypher
// shape: a served answer holding an edge reads the edge's properties from
// PostgreSQL.
func TestServedCypherEdgeHydrationDoesNotWaitForASecondConnection(t *testing.T) {
	ctx := context.Background()
	f := openServedReadPoolFixture(t, ctx)
	buf := installLogCapture(t)
	d := openServedReadPoolDriver(t, ctx, f.dsn)

	before := markerCount(buf, "cypher engine served")
	elapsed, errs := runBoundReaders(ctx, d, func(tx graph.Transaction) error {
		result := tx.Query("MATCH p = (:ServedReadPoolNode)-[:ServedReadPoolEdge]->(:ServedReadPoolNode) RETURN p", nil)
		defer result.Close()
		rows := 0
		for result.Next() {
			rows++
		}
		if err := result.Error(); err != nil {
			return err
		}
		if rows != 2 {
			return fmt.Errorf("got %d rows, want 2", rows)
		}
		return nil
	})
	requireReadersFinished(t, elapsed, errs, buf, "cypher engine served", before)
}

// TestServedBuilderReadOfANewKindDoesNotWaitForASecondConnection is a kind
// the replica has not seen: another driver instance registered it after the
// engine loaded, so neither the engine's view nor its pg driver's kind cache
// holds it, and resolving it reads PostgreSQL's kind table. A dawgs kind
// mapper does that through a connection of BloodHound's pool.
func TestServedBuilderReadOfANewKindDoesNotWaitForASecondConnection(t *testing.T) {
	ctx := context.Background()
	f := openServedReadPoolFixture(t, ctx)
	buf := installLogCapture(t)
	d := openServedReadPoolDriver(t, ctx, f.dsn)

	// A fresh name per run: the kind table keeps every kind ever asserted,
	// and a kind left over from an earlier run would already be in the view.
	newKind := graph.StringKind(fmt.Sprintf("ServedReadPoolLate%d", time.Now().UnixNano()))
	other, _ := graphtest.OpenPG(t, f.dsn)
	if _, err := other.AssertKinds(ctx, graph.Kinds{newKind}); err != nil {
		t.Fatalf("assert %s through another driver: %v", newKind, err)
	}

	before := markerCount(buf, "builder engine served")
	elapsed, errs := runBoundReaders(ctx, d, func(tx graph.Transaction) error {
		count, err := tx.Nodes().Filter(query.KindIn(query.Node(), newKind)).Count()
		if err == nil && count != 0 {
			err = fmt.Errorf("counted %d nodes of a kind no node carries, want 0", count)
		}
		return err
	})
	requireReadersFinished(t, elapsed, errs, buf, "builder engine served", before)
}
