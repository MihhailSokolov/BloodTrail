// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// A served answer that needs rows from PostgreSQL takes the rest from the
// View it captured: a Cypher row's nodes come from the View and its edges'
// properties from PostgreSQL; a shortest path's topology comes from the View
// and its nodes and edges from PostgreSQL. A write that commits in between
// without being in that View made a served row mix two states of the graph
// -- a.v = 1 from the View with r.v = 2 from PostgreSQL, where PostgreSQL only
// ever held (1, 1) or (2, 2). Such answers now decline, and PostgreSQL
// answers them.

// tornReadFixture is a -[r]-> b -[s]-> c with a.v = r.v = 1, loaded into an
// engine, and the write that sets both to 2.
type tornReadFixture struct {
	pgDriver *pg.Driver
	eng      *Engine
	a        *graph.Node
	r        *graph.Relationship
	c        graph.ID
}

func openTornReadFixture(t *testing.T, ctx context.Context) *tornReadFixture {
	t.Helper()
	dsn := graphtest.PGAvailable(t)

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	nk, ek := graph.StringKind("TornReadNode"), graph.StringKind("TornReadEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{nk, ek}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	f := &tornReadFixture{pgDriver: pgDriver}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var err error
		if f.a, err = tx.CreateNode(graph.AsProperties(map[string]any{"name": "a", "v": 1}), nk); err != nil {
			return err
		}
		b, err := tx.CreateNode(graph.AsProperties(map[string]any{"name": "b"}), nk)
		if err != nil {
			return err
		}
		c, err := tx.CreateNode(graph.AsProperties(map[string]any{"name": "c"}), nk)
		if err != nil {
			return err
		}
		f.c = c.ID
		if f.r, err = tx.CreateRelationshipByIDs(f.a.ID, b.ID, ek, graph.AsProperties(map[string]any{"v": 1})); err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(b.ID, c.ID, ek, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	f.eng = New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() {
		stopEngineAndCloseWritePool(f.eng)
		f.eng.CloseServeReadPool()
	})
	resetWatermarkTable(t, ctx, f.eng)
	if err := f.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return f
}

// openWrite begins a write the way the driver's write path does -- the
// watermark bump before its first statement -- and returns its scope.
func (f *tornReadFixture) openWrite(t *testing.T, ctx context.Context) *WriteScope {
	t.Helper()
	scope := NewWriteScope()
	counter, err := f.eng.BumpWatermark(ctx)
	if err != nil {
		t.Fatalf("BumpWatermark: %v", err)
	}
	scope.SetWatermark(counter)
	return scope
}

// commitWrite commits a.v = r.v = 2 in PostgreSQL under scope, without
// applying it.
func (f *tornReadFixture) commitWrite(t *testing.T, ctx context.Context, scope *WriteScope, v int) {
	t.Helper()
	scope.Changes().RecordNodeID(f.a.ID)
	scope.Changes().RecordEdgeID(f.r.ID)
	if err := f.pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		f.a.Properties.Set("v", v)
		if err := tx.UpdateNode(f.a); err != nil {
			return err
		}
		f.r.Properties.Set("v", v)
		return tx.UpdateRelationship(f.r)
	}); err != nil {
		t.Fatalf("commit write: %v", err)
	}
}

// serveRow runs the Cypher query and returns whether it was served and, if
// so, the row's a.v and r.v.
func (f *tornReadFixture) serveRow(t *testing.T, ctx context.Context) (served bool, nodeV, relV any) {
	t.Helper()
	result, served := f.eng.TryCypher(ctx, nil, "MATCH (a:TornReadNode {name: 'a'})-[r:TornReadEdge]->(b) RETURN a, r", nil)
	if !served {
		return false, nil, nil
	}
	defer result.Close()
	if !result.Next() {
		t.Fatal("served no row")
	}
	values := result.Values()
	node, _ := values[0].(*graph.Node)
	rel, _ := values[1].(*graph.Relationship)
	if node == nil || rel == nil {
		t.Fatalf("unexpected row %#v", values)
	}
	return true, node.Properties.Get("v").Any(), rel.Properties.Get("v").Any()
}

// withWriteAfterExecute runs during, after the interpreter has executed the
// query against its View and before edge properties are read.
func withWriteAfterExecute(t *testing.T, during func()) {
	t.Helper()
	orig := executeCypher
	t.Cleanup(func() { executeCypher = orig })
	ran := false
	executeCypher = func(env *interpret.Env, q *interpret.Query, b interpret.Budgets) (*interpret.ResultSet, error) {
		rs, err := orig(env, q, b)
		if err == nil && !ran {
			ran = true
			during()
		}
		return rs, err
	}
}

// TestTryCypherDeclinesEdgeHydrationAcrossAnUnappliedWrite is the reported
// torn row: a write commits between execution and hydration, its Apply still
// to come.
func TestTryCypherDeclinesEdgeHydrationAcrossAnUnappliedWrite(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	var scope *WriteScope
	withWriteAfterExecute(t, func() {
		scope = f.openWrite(t, ctx)
		f.commitWrite(t, ctx, scope, 2)
	})
	if served, nodeV, relV := f.serveRow(t, ctx); served {
		t.Fatalf("served a row with a.v = %v and r.v = %v across a write committed outside the view, want a decline", nodeV, relV)
	}

	// Once applied, the write is in the view, and the row is served whole.
	f.eng.Apply(ctx, scope)
	served, nodeV, relV := f.serveRow(t, ctx)
	if !served {
		t.Fatal("declined once the write was applied, want served")
	}
	if toFloat(nodeV) != 2 || toFloat(relV) != 2 {
		t.Fatalf("served a.v = %v, r.v = %v after the write, want 2 and 2", nodeV, relV)
	}
}

// TestTryCypherDeclinesEdgeHydrationWhileAWriteIsOpen is a write already
// open when the view is captured, which commits before the edge properties
// are read.
func TestTryCypherDeclinesEdgeHydrationWhileAWriteIsOpen(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	scope := f.openWrite(t, ctx)
	withWriteAfterExecute(t, func() { f.commitWrite(t, ctx, scope, 2) })
	if served, nodeV, relV := f.serveRow(t, ctx); served {
		t.Fatalf("served a row with a.v = %v and r.v = %v while a write was open, want a decline", nodeV, relV)
	}
	f.eng.Apply(ctx, scope)
}

// TestTryCypherDeclinesEdgeHydrationAcrossAnAppliedWrite is a write that
// opens, commits and is applied in full between capture and hydration: the
// captured view lacks it, PostgreSQL holds it.
func TestTryCypherDeclinesEdgeHydrationAcrossAnAppliedWrite(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	withWriteAfterExecute(t, func() {
		scope := f.openWrite(t, ctx)
		f.commitWrite(t, ctx, scope, 2)
		f.eng.Apply(ctx, scope)
	})
	if served, nodeV, relV := f.serveRow(t, ctx); served {
		t.Fatalf("served a row with a.v = %v and r.v = %v across a write applied after the view was captured, want a decline", nodeV, relV)
	}
}

// TestTryCypherServesEdgeHydrationWithNoWrite is the control: with no write
// anywhere near it, the row is served, from one state of the graph.
func TestTryCypherServesEdgeHydrationWithNoWrite(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	served, nodeV, relV := f.serveRow(t, ctx)
	if !served {
		t.Fatal("declined with no write in flight, want served")
	}
	if toFloat(nodeV) != 1 || toFloat(relV) != 1 {
		t.Fatalf("served a.v = %v, r.v = %v, want 1 and 1", nodeV, relV)
	}
}

// TestTryAllShortestPathsDeclinesHydrationAcrossAnUnappliedWrite is the
// pathfinding shape: the path is found on the view, then a write commits
// before its nodes and edges are read from PostgreSQL.
func TestTryAllShortestPathsDeclinesHydrationAcrossAnUnappliedWrite(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	pq := recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{f.a.ID}},
		End:       recognize.Endpoint{IDs: []graph.ID{f.c}},
		EdgeKinds: graph.Kinds{graph.StringKind("TornReadEdge")},
		Mode:      recognize.ModeAll,
	}

	// The edge kinds are mapped after the view is captured and before the
	// hydration: the write lands there.
	var scope *WriteScope
	mapKind := f.eng.mapKind
	f.eng.mapKind = func(ctx context.Context, kind graph.Kind) (int16, error) {
		if scope == nil {
			scope = f.openWrite(t, ctx)
			f.commitWrite(t, ctx, scope, 2)
		}
		return mapKind(ctx, kind)
	}
	if paths, served := f.eng.TryAllShortestPaths(ctx, heldPoolTx{}, pq); served {
		t.Fatalf("served %d paths across a write committed outside the view, want a decline", len(paths))
	}

	f.eng.mapKind = mapKind
	f.eng.Apply(ctx, scope)
	paths, served := f.eng.TryAllShortestPaths(ctx, heldPoolTx{}, pq)
	if !served || len(paths) != 1 {
		t.Fatalf("TryAllShortestPaths = (%d paths, served %v) once the write was applied, want one path served", len(paths), served)
	}
	if v := toFloat(paths[0].Nodes[0].Properties.Get("v").Any()); v != 2 {
		t.Fatalf("served a.v = %v after the write, want 2", v)
	}
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	}
	return -1
}

// TestWriteOpenAtCaptureDeclinesBeforeRunning pins the pre-checks: while a
// write is open, an answer that would be completed from PostgreSQL --
// a Cypher query returning an edge or a path, any shortest-path search --
// declines before the interpreter or the search runs, where it used to run
// in full only for the guard after the round trip to decline it. A Cypher
// answer that needs no PostgreSQL row is still executed and served.
func TestWriteOpenAtCaptureDeclinesBeforeRunning(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	scope := f.openWrite(t, ctx)
	t.Cleanup(func() { f.eng.Apply(ctx, scope) })

	executions := 0
	orig := executeCypher
	t.Cleanup(func() { executeCypher = orig })
	executeCypher = func(env *interpret.Env, q *interpret.Query, b interpret.Budgets) (*interpret.ResultSet, error) {
		executions++
		return orig(env, q, b)
	}

	for _, text := range []string{
		"MATCH (a:TornReadNode)-[r:TornReadEdge]->(b) RETURN a, r",
		"MATCH p = (a:TornReadNode)-[:TornReadEdge]->(b) RETURN p",
	} {
		if _, served := f.eng.TryCypher(ctx, nil, text, nil); served {
			t.Fatalf("served %q while a write was open", text)
		}
	}
	if executions != 0 {
		t.Fatalf("executed %d edge-returning queries while a write was open, want 0", executions)
	}

	result, served := f.eng.TryCypher(ctx, nil, "MATCH (a:TornReadNode) RETURN a", nil)
	if !served {
		t.Fatal("declined a node-only answer, which needs no PostgreSQL row")
	}
	result.Close()
	if executions != 1 {
		t.Fatalf("executions = %d after the node-only query, want 1", executions)
	}

	mapped := 0
	mapKind := f.eng.mapKind
	f.eng.mapKind = func(ctx context.Context, kind graph.Kind) (int16, error) {
		mapped++
		return mapKind(ctx, kind)
	}
	t.Cleanup(func() { f.eng.mapKind = mapKind })
	pq := recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{f.a.ID}},
		End:       recognize.Endpoint{IDs: []graph.ID{f.c}},
		EdgeKinds: graph.Kinds{graph.StringKind("TornReadEdge")},
		Mode:      recognize.ModeAll,
	}
	if _, served := f.eng.TryAllShortestPaths(ctx, heldPoolTx{}, pq); served {
		t.Fatal("served a shortest path while a write was open")
	}
	if mapped != 0 {
		t.Fatalf("resolved %d edge kinds for a search that should not have started", mapped)
	}
}
