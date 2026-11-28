// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// This file exercises every serving path directly against a genuine overlay
// View (Overlay() == true): a base snapshot with one delta Segment layered
// on top, built by hand via the snapshot package's own exported
// constructors. No production code path ever builds an overlay View today
// (WithSegment is unreachable from any Engine method), so these are the
// first tests in the repository to run a real executor against one. Every
// test here is self-contained (its own base + segment), unit-only (no
// PostgreSQL), and asserts exact rows rather than merely "did not panic".

// newOverlayTestEngine wires an *Engine for this file's tests: enabled, snap
// set directly to view (which may or may not be an overlay View), with
// mapKind/mapKindNames faked via byName/names -- mirroring
// newNodeSpecEngine/newRelSpecEngine (serve_builder_test.go), generalized to
// accept an arbitrary View instead of always wrapping a bare base Snapshot.
// Freshness is never checked by TryNodeCount/TryNodeFetchIDs/TryRelFetchTriples
// (serveGate's own doc), so there is no generation/marks setup to do here.
func newOverlayTestEngine(t *testing.T, view *snapshot.View, byName map[string]snapshot.KindID, names map[snapshot.KindID]graph.Kind) *Engine {
	t.Helper()

	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect()})
	e.mapKind = fakeKindMapper(byName)
	e.mapKindNames = fakeResolver(t, names)
	e.snap.Store(view)
	return e
}

// mustPlanAndExecute parses, plans, and executes query against snap directly
// through the interpret package's own entry points -- interpret.Plan/
// interpret.Execute never touch PostgreSQL at all (see interpret.Env's own
// doc), so this is the pg-free way to exercise exec.go/expand.go's
// executors, bypassing engine.TryCypher's translateGateOK/hydration
// machinery entirely (irrelevant to this file's concern: whether the
// executors themselves handle an overlay View correctly).
func mustPlanAndExecute(t *testing.T, snap *snapshot.View, query string, b interpret.Budgets) *interpret.ResultSet {
	t.Helper()

	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", query, err)
	}
	q, ok := interpret.Plan(rq, snap, graphtest.TestDialect())
	if !ok {
		t.Fatalf("Plan(%q): not served", query)
	}
	rs, err := interpret.Execute(&interpret.Env{Snap: snap, Dialect: graphtest.TestDialect()}, q, b)
	if err != nil {
		t.Fatalf("Execute(%q): %v", query, err)
	}
	return rs
}

// overlayBudget is generous enough to never trip for this file's small
// fixtures.
var overlayBudget = interpret.Budgets{MaxRows: 10_000, MaxWork: 10_000_000}

// --- builder Count/FetchIDs over a kind with added+tombstoned nodes -------

// TestOverlayNodeCountAndFetchIDs builds buildNodeSpecSnapshot's five-node
// base fixture, then layers a segment that tombstones User node 1 and adds a
// brand-new virtual User node 6. TryNodeCount/TryNodeFetchIDs read purely
// through NodesOfKind/Dense/GraphID, which are already overlay-correct on
// their own -- this pins that TryNodeCount/TryNodeFetchIDs still agree once
// a real segment is layered on, with no executor-level dual path needed for
// this specific pair (unlike every other test in this file).
func TestOverlayNodeCountAndFetchIDs(t *testing.T) {
	base := buildNodeSpecSnapshot(t)
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	sb.TombstoneNode(1)
	if err := sb.AddNodeState(6, []snapshot.KindID{kindUser}, nil); err != nil {
		t.Fatalf("AddNodeState(6): %v", err)
	}
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	e := newOverlayTestEngine(t, view, nodeSpecKindByName(), nodeSpecKindNames())
	ctx := context.Background()
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok {
		t.Fatal("TryNodeCount: declined, want served")
	}
	if count != 3 {
		t.Fatalf("TryNodeCount = %d, want 3 (users 2, 5, 6 -- 1 tombstoned)", count)
	}

	cursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatal("TryNodeFetchIDs: declined, want served")
	}
	assertIDs(t, drainIDs(t, cursor), []graph.ID{2, 5, 6})
}

// --- relationship triple fetch crossing a delta edge -----------------------

// TestOverlayRelFetchTriples builds buildRelSpecSnapshot's seven-edge base
// fixture, then layers a segment that:
//   - tombstones node 5 (Group), which must cascade-remove base edges 101
//     (1->5) and 102 (2->5) even though neither edge itself carries a
//     tombstone -- View.OutEdges/InEdges' own dead-endpoint filtering, per
//     its doc comment;
//   - adds a brand-new virtual node 6 (Group);
//   - adds a delta edge (201) between two existing, still-alive base nodes
//     (3->4);
//   - adds a delta edge (202) from an existing base node to the new virtual
//     one (1->6).
//
// A fully unconstrained RelSpec{} forces relScanIter's full-scan strategy
// (no start/end anchor), the branch newRelScanIter's default case builds --
// exercising the dual-path rewrite of relScanIter.next/advanceNear directly,
// not just the anchored-scan branches. Before this dual path existed,
// relScanIter read Base()'s raw CSR arrays unconditionally: it would not
// panic against an overlay View (only View.Out/In do that), but would
// silently miss both delta edges, still include the two edges that should
// have been tombstone-cascaded away, and never notice node 6 exists at all.
func TestOverlayRelFetchTriples(t *testing.T) {
	base := buildRelSpecSnapshot(t)
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	sb.TombstoneNode(5)
	if err := sb.AddNodeState(6, []snapshot.KindID{kindGroup}, nil); err != nil {
		t.Fatalf("AddNodeState(6): %v", err)
	}
	sb.AddEdgeState(201, 3, 4, kindHasSession)
	sb.AddEdgeState(202, 1, 6, kindMemberOf)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	e := newOverlayTestEngine(t, view, relSpecKindByName(), relSpecKindNames())
	ctx := context.Background()

	cursor, ok := e.TryRelFetchTriples(ctx, recognize.RelSpec{})
	if !ok {
		t.Fatal("TryRelFetchTriples: declined, want served")
	}
	got := drainTriples(t, cursor)
	want := []graph.RelationshipTripleResult{
		{ID: 103, StartID: 1, EndID: 3},
		{ID: 104, StartID: 2, EndID: 4},
		{ID: 105, StartID: 3, EndID: 1},
		{ID: 106, StartID: 4, EndID: 2},
		{ID: 107, StartID: 1, EndID: 4},
		{ID: 201, StartID: 3, EndID: 4},
		{ID: 202, StartID: 1, EndID: 6},
	}
	assertTriples(t, got, want)
}

// --- interpret chain query: base -> delta edge -> virtual node ------------

// overlayChainKinds names the two kinds this section's fixture uses: node
// kind "N" (id 1) and edge kind "E" (id 5).
var overlayChainKinds = map[snapshot.KindID]string{1: "N", 5: "E"}

// buildOverlayChainFixture builds a base snapshot of three "N" nodes (10,
// 20, and 40, the last one never referenced by any edge -- a deliberately
// isolated node this section's Query C tombstones), one base edge
// 1001 (10->20, E), then layers a segment tombstoning node 40 and adding a
// virtual "N" node 30 plus a delta edge 1002 (20->30, E).
func buildOverlayChainFixture(t *testing.T) *snapshot.View {
	t.Helper()

	b := snapshot.NewBuilder(1)
	b.SetKinds(overlayChainKinds)
	for _, id := range []uint64{10, 20, 40} {
		if err := b.AddNode(id, []snapshot.KindID{1}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", id, err)
		}
	}
	b.AddEdge(1001, 10, 20, 5)
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	sb.TombstoneNode(40)
	if err := sb.AddNodeState(30, []snapshot.KindID{1}, nil); err != nil {
		t.Fatalf("AddNodeState(30): %v", err)
	}
	sb.AddEdgeState(1002, 20, 30, 5)

	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}
	return view
}

// TestOverlayInterpretChainQuery drives buildOverlayChainFixture's View
// through three interpret.Execute queries, pinning three distinct executor
// concerns at once:
//
// Query A is a fixed two-hop chain, (a)-[r1]->(b)-[r2]->(c), whose only
// match walks straight through the delta edge into the virtual node: this
// exercises exec.go's adjacency() (visitOut, both hops) and its EdgeRef
// construction under Overlay() -- r1 (a base-CSR edge, reached because the
// bound node's OWN adjacency is walked through OutEdges once Overlay() is
// true, regardless of whether that specific edge itself came from base or
// delta) and r2 (a genuine delta edge, with no forward-CSR slot to name at
// all) both round-trip correctly through id()/type(), which is what forces
// eval.go's EdgeRef.DatabaseID/Kind helpers to resolve correctly too.
//
// Query B counts distinct relationships across the same fixture
// (COUNT(DISTINCT r)), which must count edges 1001 and 1002 as two distinct
// relationships despite one carrying an EdgeRef.Fwd and the other an
// EdgeRef.EdgeID -- pinning pipeline.go's countAggregate dedup key, the
// production code most directly at risk of silently UNDER-counting distinct
// edges if the two representations were ever conflated or one were ignored.
//
// Query C counts every node with no kind constraint at all (a full
// 0..NodeCount() scan, scanAnchorVisit's default branch): the tombstoned
// node 40 must not be counted. This is the one query in this file that
// exercises scanAnchorVisit's own Alive-skip directly, independent of any
// adjacency walk.
func TestOverlayInterpretChainQuery(t *testing.T) {
	view := buildOverlayChainFixture(t)

	t.Run("chain through delta edge into virtual node", func(t *testing.T) {
		rs := mustPlanAndExecute(t, view,
			`MATCH (a:N)-[r1:E]->(b:N)-[r2:E]->(c:N) RETURN a, b, c, id(r1) AS rid1, id(r2) AS rid2, type(r2) AS rtype2`,
			overlayBudget)
		if len(rs.Rows) != 1 {
			t.Fatalf("rows = %d, want 1 (got %+v)", len(rs.Rows), rs.Rows)
		}
		row := rs.Rows[0]
		if got := view.GraphID(row[0].Node); got != 10 {
			t.Fatalf("a = %d, want 10", got)
		}
		if got := view.GraphID(row[1].Node); got != 20 {
			t.Fatalf("b = %d, want 20", got)
		}
		if got := view.GraphID(row[2].Node); got != 30 {
			t.Fatalf("c = %d, want 30 (the virtual node)", got)
		}
		if got := row[3].Scalar; got != float64(1001) {
			t.Fatalf("id(r1) = %v, want 1001", got)
		}
		if got := row[4].Scalar; got != float64(1002) {
			t.Fatalf("id(r2) = %v, want 1002", got)
		}
		if got := row[5].Scalar; got != "E" {
			t.Fatalf("type(r2) = %v, want E", got)
		}
	})

	t.Run("COUNT DISTINCT r across base and delta edges", func(t *testing.T) {
		rs := mustPlanAndExecute(t, view,
			`MATCH (x)-[r:E]->(y) WITH count(DISTINCT r) AS c RETURN c`,
			overlayBudget)
		if len(rs.Rows) != 1 {
			t.Fatalf("rows = %d, want 1", len(rs.Rows))
		}
		if got := rs.Rows[0][0].Scalar; got != float64(2) {
			t.Fatalf("count(DISTINCT r) = %v, want 2", got)
		}
	})

	t.Run("unconstrained node count excludes tombstoned node", func(t *testing.T) {
		rs := mustPlanAndExecute(t, view,
			`MATCH (x) WITH count(x) AS c RETURN c`,
			overlayBudget)
		if len(rs.Rows) != 1 {
			t.Fatalf("rows = %d, want 1", len(rs.Rows))
		}
		if got := rs.Rows[0][0].Scalar; got != float64(3) {
			t.Fatalf("count(x) = %v, want 3 (10, 20, 30 -- 40 is tombstoned)", got)
		}
	})
}

// --- shortestPath whose only path uses delta edges -------------------------

// TestOverlayShortestPathUsesOnlyDeltaEdges builds a base snapshot with an
// "S" node (10) and a "T" node (30) and NO edge between them at all -- the
// base graph alone has no path from s to t. A segment then adds a virtual
// "M" node (20) plus two delta edges, 1001 (10->20) and 1002 (20->30): the
// only path from s to t exists entirely through the overlay. This exercises
// traverse.go/bfs.go's dual-pathed adjacency loops (via
// expand.go's expandShortestPathComponent -> traverse.AllShortestPaths) and,
// by materializing the resulting PathVal via materializePath (serve_cypher.go,
// pg-free since edgeProps may be nil -- see edgePropsFor's own doc), also
// pins materializeEdge's overlay-aware EdgeStateByID resolution end to end.
func TestOverlayShortestPathUsesOnlyDeltaEdges(t *testing.T) {
	kinds := map[snapshot.KindID]string{1: "S", 2: "M", 3: "T", 5: "R"}

	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	if err := b.AddNode(10, []snapshot.KindID{1}, nil); err != nil {
		t.Fatalf("AddNode(10): %v", err)
	}
	if err := b.AddNode(30, []snapshot.KindID{3}, nil); err != nil {
		t.Fatalf("AddNode(30): %v", err)
	}
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	if err := sb.AddNodeState(20, []snapshot.KindID{2}, nil); err != nil {
		t.Fatalf("AddNodeState(20): %v", err)
	}
	sb.AddEdgeState(1001, 10, 20, 5)
	sb.AddEdgeState(1002, 20, 30, 5)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	rs := mustPlanAndExecute(t, view,
		`MATCH p = shortestPath((s:S)-[:R*1..5]->(t:T)) WHERE s<>t RETURN p`,
		overlayBudget)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (got %+v)", len(rs.Rows), rs.Rows)
	}

	pv := rs.Rows[0][0].Path
	if pv == nil {
		t.Fatal("Path = nil, want a *PathVal")
	}
	path := materializePath(view, pv, nil)

	if len(path.Nodes) != 3 {
		t.Fatalf("path.Nodes = %d, want 3", len(path.Nodes))
	}
	if got := uint64(path.Nodes[0].ID); got != 10 {
		t.Fatalf("path.Nodes[0].ID = %d, want 10", got)
	}
	if got := uint64(path.Nodes[1].ID); got != 20 {
		t.Fatalf("path.Nodes[1].ID = %d, want 20 (the virtual node)", got)
	}
	if got := uint64(path.Nodes[2].ID); got != 30 {
		t.Fatalf("path.Nodes[2].ID = %d, want 30", got)
	}

	if len(path.Edges) != 2 {
		t.Fatalf("path.Edges = %d, want 2", len(path.Edges))
	}
	e0, e1 := path.Edges[0], path.Edges[1]
	if got := uint64(e0.ID); got != 1001 {
		t.Fatalf("path.Edges[0].ID = %d, want 1001", got)
	}
	if got, want := uint64(e0.StartID), uint64(10); got != want {
		t.Fatalf("path.Edges[0].StartID = %d, want %d", got, want)
	}
	if got, want := uint64(e0.EndID), uint64(20); got != want {
		t.Fatalf("path.Edges[0].EndID = %d, want %d", got, want)
	}
	if got := uint64(e1.ID); got != 1002 {
		t.Fatalf("path.Edges[1].ID = %d, want 1002", got)
	}
	if got, want := uint64(e1.StartID), uint64(20); got != want {
		t.Fatalf("path.Edges[1].StartID = %d, want %d", got, want)
	}
	if got, want := uint64(e1.EndID), uint64(30); got != want {
		t.Fatalf("path.Edges[1].EndID = %d, want %d", got, want)
	}
	if e0.Kind == nil || e0.Kind.String() != "R" {
		t.Fatalf("path.Edges[0].Kind = %v, want R", e0.Kind)
	}
}

// --- var-length trail blocked by an edge tombstone --------------------------

// TestOverlayVarLengthTrailBlockedByEdgeTombstone builds a three-node base
// chain (10 -[1001]-> 20 -[1002]-> 30, kinds S/N/N over edge kind R), then
// layers a segment that tombstones edge 1002 -- and nothing else. A
// `*1..5` variable-length pattern rooted at 10 must still reach 20 (one hop,
// via the still-live 1001) but must NOT reach 30 (the only edge into it is
// gone). Before this dual path existed, expand.go's adjacency-driving loops
// read Out/In directly and would panic the instant this query ran against
// an overlay View.
func TestOverlayVarLengthTrailBlockedByEdgeTombstone(t *testing.T) {
	kinds := map[snapshot.KindID]string{1: "S", 2: "N", 5: "R"}

	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	if err := b.AddNode(10, []snapshot.KindID{1}, nil); err != nil {
		t.Fatalf("AddNode(10): %v", err)
	}
	if err := b.AddNode(20, []snapshot.KindID{2}, nil); err != nil {
		t.Fatalf("AddNode(20): %v", err)
	}
	if err := b.AddNode(30, []snapshot.KindID{2}, nil); err != nil {
		t.Fatalf("AddNode(30): %v", err)
	}
	b.AddEdge(1001, 10, 20, 5)
	b.AddEdge(1002, 20, 30, 5)
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	sb.TombstoneEdge(1002)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	rs := mustPlanAndExecute(t, view, `MATCH (a:S)-[:R*1..5]->(b) RETURN b`, overlayBudget)

	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (got %+v)", len(rs.Rows), rs.Rows)
	}
	if got := view.GraphID(rs.Rows[0][0].Node); got != 20 {
		t.Fatalf("b = %d, want 20 (30 must be unreachable: edge 1002 is tombstoned)", got)
	}
}

// --- WHERE bare pattern predicate under overlay -----------------------------

// TestOverlayWherePatternPredicate reuses buildOverlayChainFixture's View
// (base -> delta edge -> virtual node, one base node tombstoned) to drive a
// bare WHERE-clause relationship pattern predicate, `(a)-[:E]->(b)`, with
// both endpoints independently bound by a comma-separated MATCH --
// `(a:N),(b:N)`, a Cartesian product, not a single traversed pattern -- so
// no relationship in the MATCH clause itself resolves the pair; the WHERE
// predicate is the only place an edge is ever looked up. That lookup runs
// through eval.go's hasAdjacentEdge: before its own Overlay() guard existed,
// it called env.Snap.Out(src) unconditionally, which panics outright once
// Overlay() is true (View.Out's own doc) -- so this exact query would have
// panicked the whole process, not merely produced a wrong row, against the
// pre-fix code.
func TestOverlayWherePatternPredicate(t *testing.T) {
	view := buildOverlayChainFixture(t)

	rs := mustPlanAndExecute(t, view,
		`MATCH (a:N),(b:N) WHERE (a)-[:E]->(b) RETURN a, b`,
		overlayBudget)

	if len(rs.Rows) != 2 {
		t.Fatalf("rows = %d, want 2 (got %+v)", len(rs.Rows), rs.Rows)
	}
	if got := view.GraphID(rs.Rows[0][0].Node); got != 10 {
		t.Fatalf("row0 a = %d, want 10", got)
	}
	if got := view.GraphID(rs.Rows[0][1].Node); got != 20 {
		t.Fatalf("row0 b = %d, want 20", got)
	}
	if got := view.GraphID(rs.Rows[1][0].Node); got != 20 {
		t.Fatalf("row1 a = %d, want 20", got)
	}
	if got := view.GraphID(rs.Rows[1][1].Node); got != 30 {
		t.Fatalf("row1 b = %d, want 30 (the virtual node, reached via the delta edge)", got)
	}
}

// --- untyped shortestPath (no relationship kind) whose only path uses delta edges ---

// TestOverlayUntypedShortestPathUsesOnlyDeltaEdges is
// TestOverlayShortestPathUsesOnlyDeltaEdges with the `:R` relationship-kind
// restriction dropped from the pattern -- an untyped shortestPath() step,
// q.Kinds == nil ("every kind allowed", Query.Kinds' own doc). Before
// AllShortestPaths stopped building a
// snapshot.NewKindMask(s.Base().MaxKindID)+SetAll() fallback for this case,
// that fallback's own ceiling excluded kind 5 ("R") entirely: R is
// registered only by the delta segment below, above the base snapshot's own
// MaxKindID (3, from node kinds S/M/T alone -- this fixture's base graph has
// no edges at all), so every candidate edge failed the mask check and this
// query returned zero rows instead of the one real path.
func TestOverlayUntypedShortestPathUsesOnlyDeltaEdges(t *testing.T) {
	kinds := map[snapshot.KindID]string{1: "S", 2: "M", 3: "T", 5: "R"}

	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	if err := b.AddNode(10, []snapshot.KindID{1}, nil); err != nil {
		t.Fatalf("AddNode(10): %v", err)
	}
	if err := b.AddNode(30, []snapshot.KindID{3}, nil); err != nil {
		t.Fatalf("AddNode(30): %v", err)
	}
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if base.MaxKindID != 3 {
		t.Fatalf("precondition: base.MaxKindID = %d, want 3 (kind 5 must be introduced only by the delta below)", base.MaxKindID)
	}
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	if err := sb.AddNodeState(20, []snapshot.KindID{2}, nil); err != nil {
		t.Fatalf("AddNodeState(20): %v", err)
	}
	sb.AddEdgeState(1001, 10, 20, 5)
	sb.AddEdgeState(1002, 20, 30, 5)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	rs := mustPlanAndExecute(t, view,
		`MATCH p = shortestPath((s:S)-[*1..5]->(t:T)) WHERE s<>t RETURN p`,
		overlayBudget)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (got %+v)", len(rs.Rows), rs.Rows)
	}

	pv := rs.Rows[0][0].Path
	if pv == nil {
		t.Fatal("Path = nil, want a *PathVal")
	}
	path := materializePath(view, pv, nil)

	if len(path.Nodes) != 3 {
		t.Fatalf("path.Nodes = %d, want 3", len(path.Nodes))
	}
	if got := uint64(path.Nodes[0].ID); got != 10 {
		t.Fatalf("path.Nodes[0].ID = %d, want 10", got)
	}
	if got := uint64(path.Nodes[1].ID); got != 20 {
		t.Fatalf("path.Nodes[1].ID = %d, want 20 (the virtual node)", got)
	}
	if got := uint64(path.Nodes[2].ID); got != 30 {
		t.Fatalf("path.Nodes[2].ID = %d, want 30", got)
	}

	if len(path.Edges) != 2 {
		t.Fatalf("path.Edges = %d, want 2", len(path.Edges))
	}
	if got := uint64(path.Edges[0].ID); got != 1001 {
		t.Fatalf("path.Edges[0].ID = %d, want 1001", got)
	}
	if got := uint64(path.Edges[1].ID); got != 1002 {
		t.Fatalf("path.Edges[1].ID = %d, want 1002", got)
	}
}

// --- rel query whose kind filter includes a delta-introduced kind id -------

// TestOverlayRelKindFilterIncludesDeltaIntroducedKind builds
// buildRelSpecSnapshot's five-node, seven-edge fixture (base MaxKindID == 6,
// the highest of kindUser/kindComputer/kindGroup/kindMemberOf/kindAdminTo/
// kindHasSession), then layers a segment that registers a brand-new kind,
// "Owns" (id 7, strictly above base MaxKindID), and adds one delta edge of
// that kind. TryRelFetchKinds is asked for exactly that one kind.
//
// Before View.MaxKindID existed, buildKindMaskSeam sized its mask to
// snap.Base().MaxKindID (6): mask.Set(7) silently no-op'd (KindMask.Set's
// own ceiling guard), so kindMask.Has(7) came back false and the delta edge
// was dropped from the scan entirely -- not merely mis-named. serve_builder.
// go's selectKindIDs(plan.snap.Base().MaxKindID, ...) call (TryRelFetchKinds'
// own kind-name resolution) had the identical ceiling gap independently: even
// if the edge itself HAD survived the mask, kindNames[7] would have no
// entry, so the row's Kind field would come back as a zero-value graph.Kind
// rather than "Owns". This test's assertions catch either failure mode.
func TestOverlayRelKindFilterIncludesDeltaIntroducedKind(t *testing.T) {
	base := buildRelSpecSnapshot(t)
	if base.MaxKindID != 6 {
		t.Fatalf("precondition: base.MaxKindID = %d, want 6 (kind 7 must be introduced only by the delta below)", base.MaxKindID)
	}
	v0 := snapshot.NewView(base)

	const kindOwns snapshot.KindID = 7

	sb := &snapshot.SegmentBuilder{}
	sb.AddKind(kindOwns, "Owns")
	sb.AddEdgeState(301, 1, 3, kindOwns)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	byName := relSpecKindByName()
	byName["Owns"] = kindOwns
	names := relSpecKindNames()
	names[kindOwns] = graph.StringKind("Owns")

	e := newOverlayTestEngine(t, view, byName, names)
	ctx := context.Background()

	cursor, ok := e.TryRelFetchKinds(ctx, recognize.RelSpec{EdgeKinds: edgeKinds("Owns")})
	if !ok {
		t.Fatal("TryRelFetchKinds: declined, want served")
	}
	got := drainRelKinds(t, cursor)
	if len(got) != 1 {
		t.Fatalf("rows = %d, want 1 (got %+v)", len(got), got)
	}
	row := got[0]
	if uint64(row.ID) != 301 || uint64(row.StartID) != 1 || uint64(row.EndID) != 3 {
		t.Fatalf("triple = %+v, want {ID:301 StartID:1 EndID:3}", row.RelationshipTripleResult)
	}
	if row.Kind == nil || row.Kind.String() != "Owns" {
		t.Fatalf("Kind = %v, want Owns", row.Kind)
	}
}

// --- unconstrained endpoint reaching Endpoint.Iterate's default branch -----

// TestOverlayShortestPathUnconstrainedNearSideSkipsTombstone builds a base
// graph with a bare (unlabeled) node 10, a "Target"-kind node 20, an edge
// 1001 (10->20, kind E), and an isolated bare node 30 -- then layers a
// segment that tombstones node 30 alone (nothing else). The pattern
// `shortestPath((s)-[:E*1..5]->(t:Target))` leaves s (the root) completely
// unconstrained -- no ids, no kind, no predicate (interpret/expand.go's
// resolveEndpoint doc: this exact shape gives s &NodeConstraint{}) -- and t
// constrained to the small "Target" bitmap, so traverse.AllShortestPaths'
// strategy B dispatches smallIsRoots=false: mergeSmallTerminals
// (traverse.go) walks q.Roots.Iterate over the ENTIRE unconstrained root
// side, which is exactly traverse.Endpoint.Iterate's default branch. Node
// 30's dense id sits inside that scan's [0, NodeCount()) range; its own
// Alive-skip is what keeps a tombstoned id from ever being handed to
// mergeSmallTerminals' callback as a root candidate at all.
func TestOverlayShortestPathUnconstrainedNearSideSkipsTombstone(t *testing.T) {
	kinds := map[snapshot.KindID]string{2: "Target", 5: "E"}

	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	if err := b.AddNode(10, nil, nil); err != nil {
		t.Fatalf("AddNode(10): %v", err)
	}
	if err := b.AddNode(20, []snapshot.KindID{2}, nil); err != nil {
		t.Fatalf("AddNode(20): %v", err)
	}
	if err := b.AddNode(30, nil, nil); err != nil {
		t.Fatalf("AddNode(30): %v", err)
	}
	b.AddEdge(1001, 10, 20, 5)
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	sb.TombstoneNode(30)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	rs := mustPlanAndExecute(t, view,
		`MATCH p = shortestPath((s)-[:E*1..5]->(t:Target)) WHERE s<>t RETURN p`,
		overlayBudget)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (got %+v)", len(rs.Rows), rs.Rows)
	}

	pv := rs.Rows[0][0].Path
	if pv == nil {
		t.Fatal("Path = nil, want a *PathVal")
	}
	path := materializePath(view, pv, nil)
	if len(path.Nodes) != 2 {
		t.Fatalf("path.Nodes = %d, want 2", len(path.Nodes))
	}
	if got := uint64(path.Nodes[0].ID); got != 10 {
		t.Fatalf("path.Nodes[0].ID = %d, want 10", got)
	}
	if got := uint64(path.Nodes[1].ID); got != 20 {
		t.Fatalf("path.Nodes[1].ID = %d, want 20", got)
	}
}

// --- multi-hop var-length trail crossing a delta edge then a base edge ----

// TestOverlayVarLengthTrailMixesDeltaThenBaseEdge builds a base graph where
// node "B" (pg id 1, the smallest, hence dense id 0) has exactly one
// outgoing edge -- 1001, to "C" (pg id 2) -- which necessarily lands at
// global forward-CSR slot 0 (Snapshot.OutOffsets[0] is always 0, and B is
// the first node). A segment then adds node "A" (pg id 3, kind S) plus a
// delta edge, 9001, from A to B. The fixed-length trail
// `(a:S)-[:R*2..2]->(c)` walks exactly two hops: A->B (a genuine delta edge,
// with no forward-CSR slot at all) then B->C (the base edge whose own slot
// index happens to be exactly 0).
//
// Both hops populate their adjCandidate/EdgeRef via .edgeID under Overlay()
// (exec.go's adjacency() doc), never .fwd -- so expand.go's containsFwd,
// deciding whether hop 2's candidate repeats an edge hop 1 already used,
// compares real edge ids (9001 vs 1001) and correctly finds no repeat. A
// regression that compared adjCandidate.fwd here instead (both zero: hop
// 1's delta candidate never sets fwd at all, hop 2's real slot index happens
// to be 0) would falsely dedup the two hops as "the same edge" and drop
// this trail's only path entirely.
func TestOverlayVarLengthTrailMixesDeltaThenBaseEdge(t *testing.T) {
	kinds := map[snapshot.KindID]string{1: "S", 5: "R"}

	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	if err := b.AddNode(1, nil, nil); err != nil { // B
		t.Fatalf("AddNode(1): %v", err)
	}
	if err := b.AddNode(2, nil, nil); err != nil { // C
		t.Fatalf("AddNode(2): %v", err)
	}
	if err := b.AddNode(3, []snapshot.KindID{1}, nil); err != nil { // A, kind S
		t.Fatalf("AddNode(3): %v", err)
	}
	b.AddEdge(1001, 1, 2, 5) // B -> C
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if base.GraphIDs[0] != 1 {
		t.Fatalf("precondition: dense id 0's pg id = %d, want 1 (B must be the first node, so its only edge is global forward-CSR slot 0)", base.GraphIDs[0])
	}

	v0 := snapshot.NewView(base)
	sb := &snapshot.SegmentBuilder{}
	sb.AddEdgeState(9001, 3, 1, 5) // A -> B (delta)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	rs := mustPlanAndExecute(t, view, `MATCH p = (a:S)-[:R*2..2]->(c) RETURN p`, overlayBudget)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1 (got %+v)", len(rs.Rows), rs.Rows)
	}

	pv := rs.Rows[0][0].Path
	if pv == nil {
		t.Fatal("Path = nil, want a *PathVal")
	}
	path := materializePath(view, pv, nil)

	if len(path.Nodes) != 3 {
		t.Fatalf("path.Nodes = %d, want 3", len(path.Nodes))
	}
	if got := uint64(path.Nodes[0].ID); got != 3 {
		t.Fatalf("path.Nodes[0].ID = %d, want 3 (A)", got)
	}
	if got := uint64(path.Nodes[1].ID); got != 1 {
		t.Fatalf("path.Nodes[1].ID = %d, want 1 (B)", got)
	}
	if got := uint64(path.Nodes[2].ID); got != 2 {
		t.Fatalf("path.Nodes[2].ID = %d, want 2 (C)", got)
	}

	if len(path.Edges) != 2 {
		t.Fatalf("path.Edges = %d, want 2", len(path.Edges))
	}
	if got := uint64(path.Edges[0].ID); got != 9001 {
		t.Fatalf("path.Edges[0].ID = %d, want 9001 (the delta edge, A->B)", got)
	}
	if got := uint64(path.Edges[1].ID); got != 1001 {
		t.Fatalf("path.Edges[1].ID = %d, want 1001 (the base edge, B->C)", got)
	}
}

// --- reverse-direction relationship scan under overlay ---------------------

// TestOverlayRelScanReverseDirection builds buildRelSpecSnapshot's base
// fixture, layers a segment adding one more delta edge into node 5 (Group),
// then queries with only EndIDs set (no StartIDs) -- resolveRelSpec's doc:
// this is the "only endAnchor non-nil" case, which newRelScanIter dispatches
// to forward == false, the reverse/In-CSR scan. Before relScanIter's dual
// path existed, advanceNear/next read Base().InTargets/InOffsets/InEdgeIdx
// directly regardless of Overlay(); the delta edge, having no reverse-CSR
// slot at all, would have been silently missed from a reverse-anchored scan
// specifically -- a different code path from TestOverlayRelFetchTriples's
// full/forward scan, which never exercises relScanIter's forward==false
// branch at all.
func TestOverlayRelScanReverseDirection(t *testing.T) {
	base := buildRelSpecSnapshot(t)
	v0 := snapshot.NewView(base)

	sb := &snapshot.SegmentBuilder{}
	sb.AddEdgeState(203, 3, 5, kindMemberOf)
	view := v0.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}

	e := newOverlayTestEngine(t, view, relSpecKindByName(), relSpecKindNames())
	ctx := context.Background()

	cursor, ok := e.TryRelFetchTriples(ctx, recognize.RelSpec{EndIDs: []graph.ID{5}})
	if !ok {
		t.Fatal("TryRelFetchTriples: declined, want served")
	}
	got := drainTriples(t, cursor)
	want := []graph.RelationshipTripleResult{
		{ID: 101, StartID: 1, EndID: 5},
		{ID: 102, StartID: 2, EndID: 5},
		{ID: 203, StartID: 3, EndID: 5},
	}
	assertTriples(t, got, want)
}

// TestOverlayPropertyLookupSeesDeltaOnlyPropertyName is a regression test
// for a silent wrong answer that write-through makes reachable in ordinary
// use: a written-through update can add a property name the base snapshot's
// PropStore never interned (nobody carried that key when the snapshot was
// loaded). Reading such a property through the PropIDByName+PropValue pair
// misses -- there is no base PropID for a segment-only name -- and the query
// returns null for a value PostgreSQL plainly holds. evalPropertyLookup
// therefore resolves by NAME (View.PropValueByName), which answers from the
// node's effective segment state.
//
// Both halves matter, so both are asserted: the brand-new name must be
// readable, and a name the base already interned must keep reading the
// delta's value rather than the stale base one.
func TestOverlayPropertyLookupSeesDeltaOnlyPropertyName(t *testing.T) {
	b := snapshot.NewBuilder(1)
	b.SetKinds(overlayChainKinds)
	if err := b.AddNode(10, []snapshot.KindID{1}, []byte(`{"known":"base"}`)); err != nil {
		t.Fatalf("AddNode(10): %v", err)
	}
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if _, interned := base.Props.IDByName("novel"); interned {
		t.Fatalf("fixture precondition failed: the base snapshot already interned the delta-only property name")
	}

	sb := &snapshot.SegmentBuilder{}
	if err := sb.AddNodeState(10, []snapshot.KindID{1}, []byte(`{"known":"delta","novel":"added"}`)); err != nil {
		t.Fatalf("AddNodeState(10): %v", err)
	}
	view := snapshot.NewView(base).WithSegment(sb.Build())

	rs := mustPlanAndExecute(t, view, `MATCH (n:N) RETURN n.novel AS novel, n.known AS known`, overlayBudget)
	if len(rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rs.Rows))
	}
	if got := rs.Rows[0][0].Scalar; got != "added" {
		t.Fatalf("n.novel = %#v, want \"added\" -- a property name only the delta knows must still resolve", got)
	}
	if got := rs.Rows[0][1].Scalar; got != "delta" {
		t.Fatalf("n.known = %#v, want \"delta\" (the delta's value, not the base's)", got)
	}
}
