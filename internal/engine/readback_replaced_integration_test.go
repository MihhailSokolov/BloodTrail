// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"slices"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestReadBackAsksAboutReplacedRows: a write named one new row, and the View
// still holds older ones under its identity. The writes that replaced those
// have not been applied; the one Apply must leave the View as PostgreSQL is.
func TestReadBackAsksAboutReplacedRows(t *testing.T) {
	ctx := context.Background()
	kind, edgeKind := graph.StringKind("ReplacedRowNode"), graph.StringKind("ReplacedRowEdge")
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{kind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	exec := func(t *testing.T, sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	node := func(t *testing.T, objectID string) (id graph.ID) {
		t.Helper()
		if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
			n, err := tx.CreateNode(graph.NewProperties().Set("objectid", objectID), kind)
			if err == nil {
				id = n.ID
			}
			return err
		}); err != nil {
			t.Fatalf("create node %s: %v", objectID, err)
		}
		return id
	}
	edge := func(t *testing.T, start, end graph.ID) (id graph.ID) {
		t.Helper()
		if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
			r, err := tx.CreateRelationshipByIDs(start, end, edgeKind, graph.NewProperties())
			if err == nil {
				id = r.ID
			}
			return err
		}); err != nil {
			t.Fatalf("create relationship: %v", err)
		}
		return id
	}
	engineOver := func(t *testing.T) *Engine {
		t.Helper()
		eng, _ := newLogCapturingEngine(pgDriver, pool, "")
		t.Cleanup(func() { stopEngineAndCloseWritePool(eng) })
		if err := eng.RebuildNow(ctx, "manual"); err != nil {
			t.Fatalf("RebuildNow: %v", err)
		}
		return eng
	}
	apply := func(t *testing.T, eng *Engine, record func(cs *ChangeSet)) *snapshot.View {
		t.Helper()
		scope := NewWriteScope()
		record(scope.Changes())
		eng.Apply(ctx, scope)
		view, serving := eng.serveState()
		if !serving {
			t.Fatal("the engine left serving")
		}
		return view
	}
	requireNodes := func(t *testing.T, view *snapshot.View, objectID string, want ...graph.ID) {
		t.Helper()
		dense, _ := view.NodesByObjectID(objectID)
		var got []graph.ID
		for _, n := range dense {
			got = append(got, graph.ID(view.GraphID(n)))
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("nodes under objectid %s: %v, want %v", objectID, got, want)
		}
	}

	t.Run("a chain of re-keyed nodes", func(t *testing.T) {
		graphtest.WipeGraph(t, pgDriver)
		first, second := node(t, "first"), node(t, "second")
		eng := engineOver(t)
		exec(t, `delete from node where id = $1`, second.Int64())
		exec(t, `update node set properties = '{"objectid": "second"}' where id = $1`, first.Int64())
		third := node(t, "first")

		view := apply(t, eng, func(cs *ChangeSet) { cs.RecordNodeID(third) })
		requireNodes(t, view, "first", third)
		requireNodes(t, view, "second", first)
	})

	t.Run("two nodes PostgreSQL does hold under one objectid", func(t *testing.T) {
		graphtest.WipeGraph(t, pgDriver)
		first := node(t, "shared")
		eng := engineOver(t)
		// The test schema declares no objectid constraint.
		second := node(t, "shared")
		requireNodes(t, apply(t, eng, func(cs *ChangeSet) { cs.RecordNodeID(second) }), "shared", first, second)
	})

	t.Run("a relationship whose endpoint the View does not know yet", func(t *testing.T) {
		graphtest.WipeGraph(t, pgDriver)
		end := node(t, "end")
		eng := engineOver(t)
		start := node(t, "start")
		old := edge(t, start, end)
		apply(t, eng, func(cs *ChangeSet) { cs.RecordEdgeID(old) })
		exec(t, `delete from edge where id = $1`, old.Int64())
		current := edge(t, start, end)
		apply(t, eng, func(cs *ChangeSet) { cs.RecordEdgeTriple(start, end, edgeKind) })

		view := apply(t, eng, func(cs *ChangeSet) { cs.RecordNodeID(start) })
		dense, ok := view.Dense(uint64(start))
		if !ok {
			t.Fatal("the view does not know the start node")
		}
		var got []uint64
		view.OutEdges(dense, func(_ snapshot.NodeID, _ snapshot.KindID, id uint64) bool {
			got = append(got, id)
			return true
		})
		if !slices.Equal(got, []uint64{uint64(current)}) {
			t.Errorf("relationships of the start node: %v, want only %d (%d is deleted)", got, current, old)
		}
	})

	t.Run("a replaced node with too many relationships to stage", func(t *testing.T) {
		graphtest.WipeGraph(t, pgDriver)
		hub := node(t, "hub")
		exec(t, `insert into node (graph_id, kind_ids, properties) select graph_id, kind_ids, jsonb_build_object('objectid', 'leaf-' || i)
			from node, generate_series(1, $2::int) i where id = $1`, hub.Int64(), candidateStagingFloor)
		exec(t, `insert into edge (graph_id, start_id, end_id, kind_id, properties) select n.graph_id, $1, n.id, k.id, '{}'
			from node n, kind k where n.id <> $1 and k.name = $2`, hub.Int64(), edgeKind.String())
		eng := engineOver(t)
		exec(t, `delete from edge where start_id = $1`, hub.Int64())
		exec(t, `delete from node where id = $1`, hub.Int64())
		current := node(t, "hub")
		scope := NewWriteScope()
		scope.Changes().RecordNodeID(current)
		eng.Apply(ctx, scope)
		if fallback, reasons := scope.Changes().HasFallback(); !fallback {
			t.Errorf("the write was staged (%q), want the fallback %q", reasons, candidateStagingFallback)
		}
		waitForServing(t, eng)
		view, _ := eng.serveState()
		requireNodes(t, view, "hub", current)
	})
}
