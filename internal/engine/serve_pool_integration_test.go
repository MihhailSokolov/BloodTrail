// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// heldPoolTx is the transaction the served reads below are made under. It
// reports only what the serving paths read off a transaction (its memory
// limit, and, by not reporting otherwise, a stable read); every connection of
// the engine's pool is held by the test itself.
type heldPoolTx struct{ graph.Transaction }

func (heldPoolTx) GraphQueryMemoryLimit() size.Size { return size.Gibibyte }

// TestServedReadsNeverWaitOnTheMainPool pins the serving path's whole
// contract with BloodHound's pool: with every one of its connections held --
// as served reads' own transactions hold them under a burst -- every served
// read that reaches PostgreSQL still completes. That covers the rows that
// complete a shortest-path answer and a Cypher answer holding edges, and the
// kind-table lookups for a kind the view does not name, in both directions
// and on both the builder and the path pipeline. Any of them waiting for a
// connection of the main pool would run into the deadline instead.
func TestServedReadsNeverWaitOnTheMainPool(t *testing.T) {
	ctx := context.Background()
	dsn := graphtest.PGAvailable(t)
	nodeKind := graph.StringKind("ServePoolNode")
	edgeKind := graph.StringKind("ServePoolEdge")

	other, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, other)
	if _, err := other.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	var a, c graph.ID
	if err := other.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var ids [3]graph.ID
		for i := range ids {
			n, err := tx.CreateNode(graph.AsProperties(map[string]any{"name": fmt.Sprintf("n%d", i)}), nodeKind)
			if err != nil {
				return err
			}
			ids[i] = n.ID
		}
		a, c = ids[0], ids[2]
		if _, err := tx.CreateRelationshipByIDs(ids[0], ids[1], edgeKind, graph.AsProperties(map[string]any{"hop": 1})); err != nil {
			return err
		}
		_, err := tx.CreateRelationshipByIDs(ids[1], ids[2], edgeKind, graph.AsProperties(map[string]any{"hop": 2}))
		return err
	}); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	// The engine's own pool: two connections, with dawgs' connection hooks
	// (dawgs v0.x's pg.NewPool would overwrite MaxConns with 50).
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MaxConns = 2
	cfg.MinConns = 0
	cfg.AfterConnect = pg.AfterPooledConnectionEstablished
	cfg.AfterRelease = pg.AfterPooledConnectionRelease
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	own := pg.NewDriver(size.Gibibyte, pool)
	if err := own.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	eng := New(own, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() {
		stopEngineAndCloseWritePool(eng)
		eng.CloseServeReadPool()
	})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// A kind registered through another driver after the load: neither the
	// view nor the engine's driver knows it. A fresh name per run, since the
	// kind table keeps every kind ever asserted.
	lateKind := graph.StringKind(fmt.Sprintf("ServePoolLate%d", time.Now().UnixNano()))
	lateIDs, err := other.AssertKinds(ctx, graph.Kinds{lateKind})
	if err != nil {
		t.Fatalf("assert %s: %v", lateKind, err)
	}
	lateID := lateIDs[0]
	if _, named := eng.snap.Load().Kinds().Name(lateID); named {
		t.Fatalf("the view already names %s; the test would be vacuous", lateKind)
	}

	// Hold every connection of the engine's main pool.
	for i := int32(0); i < cfg.MaxConns; i++ {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("hold connection %d: %v", i, err)
		}
		defer conn.Release()
	}

	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx := heldPoolTx{}
	pathQuery := recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{a}},
		End:       recognize.Endpoint{IDs: []graph.ID{c}},
		EdgeKinds: graph.Kinds{edgeKind, lateKind},
		Mode:      recognize.ModeAll,
	}

	t.Run("shortest-path hydration", func(t *testing.T) {
		paths, served := eng.TryAllShortestPaths(rctx, tx, pathQuery)
		if !served || len(paths) != 1 || len(paths[0].Edges) != 2 {
			t.Fatalf("TryAllShortestPaths = (%d paths, served %v), want one two-hop path served", len(paths), served)
		}
		if hop, _ := paths[0].Edges[1].Properties.Get("hop").Int(); hop != 2 {
			t.Fatalf("second edge's hop = %v, want 2", paths[0].Edges[1].Properties.Get("hop").Any())
		}
	})

	t.Run("cypher edge hydration", func(t *testing.T) {
		result, served := eng.TryCypher(rctx, tx, "MATCH p = (:ServePoolNode)-[:ServePoolEdge]->(:ServePoolNode) RETURN p", nil)
		if !served {
			t.Fatal("TryCypher declined")
		}
		defer result.Close()
		rows := 0
		for result.Next() {
			rows++
		}
		if rows != 2 {
			t.Fatalf("TryCypher served %d rows, want 2", rows)
		}
	})

	t.Run("kind id the view lacks", func(t *testing.T) {
		names, err := eng.kindNamesByID(rctx, []snapshot.KindID{lateID})
		if err != nil || len(names) != 1 || names[0].String() != lateKind.String() {
			t.Fatalf("kindNamesByID(%d) = (%v, %v), want [%s]", lateID, names, err, lateKind)
		}
	})

	t.Run("kind name the view lacks", func(t *testing.T) {
		count, served := eng.TryNodeCount(rctx, recognize.NodeSpec{Constraints: []recognize.KindConstraint{{Kinds: graph.Kinds{lateKind}}}})
		if !served || count != 0 {
			t.Fatalf("TryNodeCount(%s) = (%d, %v), want (0, true)", lateKind, count, served)
		}
	})

	// The serving path's own pool stays within its bound under a burst of
	// concurrent served reads, every one of which takes a connection of it.
	t.Run("serving pool bound", func(t *testing.T) {
		const readers = 16
		var (
			wg      sync.WaitGroup
			peak    atomic.Int32
			stop    = make(chan struct{})
			sampled = make(chan struct{})
			failed  atomic.Int32
		)
		readPool := eng.servePool().pool
		if readPool == pool {
			t.Fatal("served reads run on the main pool")
		}
		if got := readPool.Config().MaxConns; got != serveReadPoolConns {
			t.Fatalf("serving pool MaxConns = %d, want %d", got, serveReadPoolConns)
		}
		go func() {
			defer close(sampled)
			for {
				if n := readPool.Stat().TotalConns(); n > peak.Load() {
					peak.Store(n)
				}
				select {
				case <-stop:
					return
				default:
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()
		for i := 0; i < readers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if paths, served := eng.TryAllShortestPaths(rctx, tx, pathQuery); !served || len(paths) != 1 {
					failed.Add(1)
				}
			}()
		}
		wg.Wait()
		close(stop)
		<-sampled
		if n := failed.Load(); n != 0 {
			t.Fatalf("%d of %d concurrent served reads were not served", n, readers)
		}
		if p := peak.Load(); p > serveReadPoolConns {
			t.Fatalf("serving pool peaked at %d connections, want at most %d", p, serveReadPoolConns)
		}
		if got := pool.Stat().TotalConns(); got != cfg.MaxConns {
			t.Fatalf("main pool holds %d connections, want its %d held ones only", got, cfg.MaxConns)
		}
	})
}
