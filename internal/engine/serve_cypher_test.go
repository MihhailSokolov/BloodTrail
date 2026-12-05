// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestCypherBudgetConstants pins the exact values of maxCypherRows/
// maxCypherWork/edgePropsBatchSize -- serve_cypher.go's own doc comments
// explain what each bounds; this test exists purely to catch an accidental
// change to one of the pinned numbers (and, incidentally, gives
// edgePropsBatchSize -- not yet consumed by any pipeline code, since that is
// the hydration wiring's job -- a reference, so it is not flagged as dead
// code before that wiring lands).
func TestCypherBudgetConstants(t *testing.T) {
	if maxCypherRows != 100_000 {
		t.Fatalf("maxCypherRows = %d, want 100_000", maxCypherRows)
	}
	if maxCypherWork != 1<<28 {
		t.Fatalf("maxCypherWork = %d, want 1<<28", maxCypherWork)
	}
	if edgePropsBatchSize != 10_000 {
		t.Fatalf("edgePropsBatchSize = %d, want 10_000", edgePropsBatchSize)
	}
}

// --- test snapshot builder ------------------------------------------------

type cypherTestNode struct {
	id    uint64
	kinds []snapshot.KindID
	props map[string]any
}

type cypherTestEdge struct {
	id         uint64
	start, end uint64
	kind       snapshot.KindID
}

// buildCypherTestSnapshot builds a hand-crafted snapshot for one test
// scenario, mirroring interpret/exec_test.go's identical buildExecSnapshot
// helper (duplicated here rather than exported from interpret, since this
// package's tests have no other reason to depend on interpret's test-only
// code).
func buildCypherTestSnapshot(t *testing.T, kindTable map[snapshot.KindID]string, nodes []cypherTestNode, edges []cypherTestEdge) *snapshot.Snapshot {
	t.Helper()

	b := snapshot.NewBuilder(1)
	b.SetKinds(kindTable)

	for _, n := range nodes {
		propsJSON, err := json.Marshal(n.props)
		if err != nil {
			t.Fatalf("marshal props for node %d: %v", n.id, err)
		}
		if err := b.AddNode(n.id, n.kinds, propsJSON); err != nil {
			t.Fatalf("AddNode(%d): %v", n.id, err)
		}
	}
	for _, e := range edges {
		b.AddEdge(e.id, e.start, e.end, e.kind)
	}

	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snap
}

// --- materializeNode -------------------------------------------------------

func TestMaterializeNode(t *testing.T) {
	const (
		kindUser  snapshot.KindID = 1
		kindAdmin snapshot.KindID = 2
	)
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{kindUser: "User", kindAdmin: "Admin"},
		[]cypherTestNode{
			{id: 100, kinds: []snapshot.KindID{kindUser, kindAdmin}, props: map[string]any{
				"name": "Alice",
				"note": nil, // present JSON null
			}},
		},
		nil,
	)

	got := materializeNode(snapshot.NewView(snap), 0)

	want := graph.NewNode(
		graph.ID(100),
		graph.AsProperties(map[string]any{"name": "Alice", "note": nil}),
		graph.StringKind("User"), graph.StringKind("Admin"),
	)

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("materializeNode = %#v, want %#v", got, want)
	}
	// Kind order must match the node's own kind_ids array order (User before
	// Admin, as staged), not e.g. alphabetical.
	if len(got.Kinds) != 2 || got.Kinds[0].String() != "User" || got.Kinds[1].String() != "Admin" {
		t.Fatalf("materializeNode kinds order = %v, want [User Admin]", got.Kinds)
	}
	if v, ok := got.Properties.Map["note"]; !ok || v != nil {
		t.Fatalf("materializeNode Properties.Map[note] = (%v, %v), want (nil, true)", v, ok)
	}
}

// --- materializeEdge --------------------------------------------------------

// TestMaterializeEdgeForwardAndReverseDiscovered builds a tiny 3-node graph
// with a gap node (zero out-degree) in the middle of the CSR to exercise
// edgeSource's binary search across a non-trivial OutOffsets shape, and
// asserts materializeEdge produces the same (id, start, end, kind) triple
// regardless of whether the caller's EdgeRef was the "natural" forward slot
// (as if discovered by walking Out(a)) or a reverse-discovered one (as if
// discovered by walking In(b) and translated via InEdgeIdx, per EdgeRef's
// own doc comment) -- both cases resolve to the identical forward index, so
// this also pins down that materializeEdge itself has no notion of "which
// direction discovered this edge".
func TestMaterializeEdgeForwardAndReverseDiscovered(t *testing.T) {
	const kindKnows snapshot.KindID = 1

	// a(10) --e777--> c(30); b(20) has no edges at all, so its OutOffsets
	// segment is empty and sits between a's and c's non-empty segments.
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{kindKnows: "Knows"},
		[]cypherTestNode{
			{id: 10, kinds: nil, props: nil},
			{id: 20, kinds: nil, props: nil},
			{id: 30, kinds: nil, props: nil},
		},
		[]cypherTestEdge{
			{id: 777, start: 10, end: 30, kind: kindKnows},
		},
	)

	// Sanity: the single edge lives at forward index 0, under node a (dense
	// 0)'s segment, with b (dense 1) contributing an empty segment.
	if got, want := snap.OutOffsets, []uint64{0, 1, 1, 1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("OutOffsets = %v, want %v (test fixture assumption violated)", got, want)
	}

	fwdRef := interpret.EdgeRef{Fwd: 0}

	// The reverse CSR discovers the same edge via In(c) (dense 2); its
	// InEdgeIdx entry names the identical forward index. There is exactly
	// one reverse slot in this fixture.
	if len(snap.InEdgeIdx) != 1 {
		t.Fatalf("InEdgeIdx = %v, want exactly one entry", snap.InEdgeIdx)
	}
	reverseDiscoveredRef := interpret.EdgeRef{Fwd: uint64(snap.InEdgeIdx[0])}

	for name, ref := range map[string]interpret.EdgeRef{
		"forward-natural":    fwdRef,
		"reverse-discovered": reverseDiscoveredRef,
	} {
		t.Run(name, func(t *testing.T) {
			props := graph.NewProperties()
			got := materializeEdge(snapshot.NewView(snap), ref, props)

			want := graph.NewRelationship(graph.ID(777), graph.ID(10), graph.ID(30), props, graph.StringKind("Knows"))
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("materializeEdge(%+v) = %#v, want %#v", ref, got, want)
			}
		})
	}
}

// --- materializePath ---------------------------------------------------

func TestMaterializePathOrder(t *testing.T) {
	const kindKnows snapshot.KindID = 1
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{kindKnows: "Knows"},
		[]cypherTestNode{
			{id: 10, props: map[string]any{"n": "a"}},
			{id: 20, props: map[string]any{"n": "b"}},
			{id: 30, props: map[string]any{"n": "c"}},
		},
		[]cypherTestEdge{
			{id: 100, start: 10, end: 20, kind: kindKnows},
			{id: 200, start: 20, end: 30, kind: kindKnows},
		},
	)

	// a(0) --100--> b(1) --200--> c(2)
	pv := &interpret.PathVal{
		Nodes: []snapshot.NodeID{0, 1, 2},
		Edges: []interpret.EdgeRef{{Fwd: 0}, {Fwd: 1}},
	}

	edgeProps := map[uint64]*graph.Properties{
		100: graph.AsProperties(map[string]any{"since": "2020"}),
	}

	got := materializePath(snapshot.NewView(snap), pv, edgeProps)

	if len(got.Nodes) != 3 || len(got.Edges) != 2 {
		t.Fatalf("materializePath shape = %d nodes, %d edges, want 3 nodes, 2 edges", len(got.Nodes), len(got.Edges))
	}

	wantNodeIDs := []graph.ID{10, 20, 30}
	for i, n := range got.Nodes {
		if n.ID != wantNodeIDs[i] {
			t.Fatalf("Nodes[%d].ID = %d, want %d (path order)", i, n.ID, wantNodeIDs[i])
		}
	}

	if got.Edges[0].ID != 100 || got.Edges[0].StartID != 10 || got.Edges[0].EndID != 20 {
		t.Fatalf("Edges[0] = %+v, want id=100 start=10 end=20", got.Edges[0])
	}
	if got.Edges[0].Properties.Map["since"] != "2020" {
		t.Fatalf("Edges[0].Properties = %+v, want hydrated {since: 2020}", got.Edges[0].Properties)
	}

	if got.Edges[1].ID != 200 || got.Edges[1].StartID != 20 || got.Edges[1].EndID != 30 {
		t.Fatalf("Edges[1] = %+v, want id=200 start=20 end=30", got.Edges[1])
	}
	// No edgeProps entry for edge 200: materializePath must fall back to an
	// empty, non-nil Properties rather than erroring or leaving it nil.
	if got.Edges[1].Properties == nil {
		t.Fatalf("Edges[1].Properties = nil, want empty non-nil Properties for an unhydrated edge")
	}
	if len(got.Edges[1].Properties.Map) != 0 {
		t.Fatalf("Edges[1].Properties.Map = %v, want empty", got.Edges[1].Properties.Map)
	}
}

func TestMaterializePathNilIsZeroPath(t *testing.T) {
	snap := buildCypherTestSnapshot(t, nil, nil, nil)
	got := materializePath(snapshot.NewView(snap), nil, nil)
	if len(got.Nodes) != 0 || len(got.Edges) != 0 {
		t.Fatalf("materializePath(nil) = %+v, want zero graph.Path", got)
	}
}

// --- scalar double-decode ------------------------------------------------

func TestDecodeScalarString(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  any
	}{
		{"object", `{"a":1}`, map[string]any{"a": float64(1)}},
		{"array", `[1]`, []any{float64(1)}},
		{"quoted string", `"x"`, "x"},
		{"plain string unchanged", "plain", "plain"},
		{"malformed object unchanged", "{oops", "{oops"},
		{"empty string unchanged", "", ""},
		{"leading/trailing space trimmed for detection", "  {\"a\":1}  ", map[string]any{"a": float64(1)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := decodeScalarString(tc.input)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("decodeScalarString(%q) = %#v, want %#v", tc.input, got, tc.want)
			}
		})
	}
}

// --- projectionValueKinds --------------------------------------------------

// variable is a small helper constructing a bare *cypher.Variable
// ProjectionOutput.Expr for a RETURN item, e.g. `RETURN u`.
func variable(sym string) cypher.Expression {
	return &cypher.Variable{Symbol: sym}
}

func TestProjectionValueKindsBareCallKinds(t *testing.T) {
	q := &interpret.Query{
		Returning: interpret.Projection{
			Items: []interpret.ProjectionOutput{
				{Alias: "u", Expr: variable("u")}, // node/edge/path/scalar carry-over: default
				{Alias: "idx", Expr: variable("_"), BareCallKind: "id"},
				{Alias: "sz", Expr: variable("_"), BareCallKind: "size"},
				{Alias: "n.prop", Expr: &cypher.PropertyLookup{Atom: variable("n"), Symbol: "prop"}},
			},
		},
	}

	got := projectionValueKinds(q)
	want := []valueKind{valueDefault, valueInt64, valueInt32, valueDefault}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("projectionValueKinds = %v, want %v", got, want)
	}
}

// TestProjectionValueKindsCountAlias exercises the amendment's WITH-count-
// alias gap directly: a RETURN item that bares-references a WITH COUNT(...)
// alias (with no BareCallKind of its own, since planReturn never sets one
// for a bare Variable) must still resolve to valueInt64, and a RETURN item
// unrelated to that alias (even in the very same query) must not.
func TestProjectionValueKindsCountAlias(t *testing.T) {
	q := &interpret.Query{
		Parts: []interpret.Part{
			{With: &interpret.WithClause{
				GroupKeys:  []string{"u"},
				Aggregates: []interpret.WithAggregate{{Alias: "adminCount", Count: &interpret.CountAgg{Sym: "c"}}},
			}},
			{},
		},
		Returning: interpret.Projection{
			Items: []interpret.ProjectionOutput{
				{Alias: "u", Expr: variable("u")},
				{Alias: "adminCount", Expr: variable("adminCount")},
			},
		},
	}

	got := projectionValueKinds(q)
	want := []valueKind{valueDefault, valueInt64}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("projectionValueKinds = %v, want %v", got, want)
	}
}

// TestProjectionValueKindsCountAliasNotProjected is the "WITH-count-alias-
// ordered query" shape: the alias is declared by WITH and used only in
// ORDER BY (not modeled in Query here, since OrderKey resolution is
// entirely the executor's concern), never re-projected in RETURN. The
// resolver must not spuriously flag the one RETURN item ("u") just because
// some count alias exists somewhere in the query.
func TestProjectionValueKindsCountAliasNotProjected(t *testing.T) {
	q := &interpret.Query{
		Parts: []interpret.Part{
			{With: &interpret.WithClause{
				GroupKeys:  []string{"u"},
				Aggregates: []interpret.WithAggregate{{Alias: "adminCount", Count: &interpret.CountAgg{Sym: "c"}}},
			}},
			{},
		},
		Returning: interpret.Projection{
			Items: []interpret.ProjectionOutput{
				{Alias: "u", Expr: variable("u")},
			},
		},
		Order: []interpret.OrderKey{{Symbol: "adminCount", Descending: true}},
	}

	got := projectionValueKinds(q)
	want := []valueKind{valueDefault}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("projectionValueKinds = %v, want %v", got, want)
	}
}

// TestProjectionValueKindsEndToEndCount plans and executes a real query
// through a WITH COUNT(...) boundary, confirming the resolved valueInt64
// kind actually converts the interpreter's float64 count into an int64 once
// routed through materializeScalar -- not just that the resolver's *label*
// is right, but that the conversion it drives produces the pinned pg-parity
// type end to end.
func TestProjectionValueKindsEndToEndCount(t *testing.T) {
	const (
		kindUser   snapshot.KindID = 1
		kindAdmin  snapshot.KindID = 2
		kindAdmin2 snapshot.KindID = 3 // relationship kind: "AdminTo"
	)
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{kindUser: "User", kindAdmin: "Admin", kindAdmin2: "AdminTo"},
		[]cypherTestNode{
			{id: 1, kinds: []snapshot.KindID{kindUser}},
			{id: 2, kinds: []snapshot.KindID{kindAdmin}},
			{id: 3, kinds: []snapshot.KindID{kindAdmin}},
		},
		[]cypherTestEdge{
			{id: 1001, start: 1, end: 2, kind: kindAdmin2},
			{id: 1002, start: 1, end: 3, kind: kindAdmin2},
		},
	)

	q := planAndExec(t, snap, `MATCH (u:User)-[:AdminTo]->(c:Admin) WITH u, COUNT(c) AS adminCount RETURN adminCount`)
	kinds := projectionValueKinds(q.query)

	if len(q.rs.Rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(q.rs.Rows))
	}
	row := q.rs.Rows[0]
	if len(row) != 1 || row[0].Kind != interpret.OutScalar {
		t.Fatalf("row = %+v, want a single OutScalar column", row)
	}
	if f, ok := row[0].Scalar.(float64); !ok || f != 2 {
		t.Fatalf("raw interpreter scalar = %#v, want float64(2)", row[0].Scalar)
	}

	got := materializeScalar(row[0].Scalar, kinds[0])
	if got != int64(2) {
		t.Fatalf("materializeScalar(count) = %#v (%T), want int64(2)", got, got)
	}
}

// TestProjectionValueKindsReturnCount: a RETURN-position COUNT is desugared
// into Query.ReturnGroup (interpret's desugarReturnAggregates), not a
// Part's WithClause, and must come out int64 exactly like the WITH form --
// pg types count() as int8. Both executor routes are covered: the kind
// bitmap shortcut (runKindCount) and the general grouping path.
func TestProjectionValueKindsReturnCount(t *testing.T) {
	const (
		kindUser    snapshot.KindID = 1
		kindAdmin   snapshot.KindID = 2
		kindAdminTo snapshot.KindID = 3
	)
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{kindUser: "User", kindAdmin: "Admin", kindAdminTo: "AdminTo"},
		[]cypherTestNode{
			{id: 1, kinds: []snapshot.KindID{kindUser}, props: map[string]any{"name": "Alice"}},
			{id: 2, kinds: []snapshot.KindID{kindAdmin}},
			{id: 3, kinds: []snapshot.KindID{kindAdmin}},
		},
		[]cypherTestEdge{
			{id: 1001, start: 1, end: 2, kind: kindAdminTo},
			{id: 1002, start: 1, end: 3, kind: kindAdminTo},
		},
	)

	for _, tc := range []struct {
		query string
		col   int
		want  int64
	}{
		{`MATCH (a:Admin) RETURN count(a)`, 0, 2},
		{`MATCH (a:Admin) RETURN count(*)`, 0, 2},
		{`MATCH (u:User)-[:AdminTo]->(c:Admin) RETURN u.name, count(c) AS n`, 1, 2},
		{`MATCH (u:User)-[:AdminTo]->(c:Admin) RETURN u, count(DISTINCT c)`, 1, 2},
	} {
		q := planAndExec(t, snap, tc.query)
		kinds := projectionValueKinds(q.query)
		if len(q.rs.Rows) != 1 {
			t.Fatalf("%s: rows = %d, want 1", tc.query, len(q.rs.Rows))
		}
		got := materializeScalar(q.rs.Rows[0][tc.col].Scalar, kinds[tc.col])
		if got != tc.want {
			t.Errorf("%s: count materialized as %#v (%T), want int64(%d)", tc.query, got, got, tc.want)
		}
		for i := range kinds {
			if i != tc.col && kinds[i] == valueInt64 {
				t.Errorf("%s: non-count column %d flagged valueInt64", tc.query, i)
			}
		}
	}
}

// TestServedTextColumnsAreNotDecoded: dawgs' pg driver decodes only jsonb and
// json columns (decodeJSONValues), so a column PostgreSQL types text comes
// back exactly as stored, even when its text looks like JSON. type(r) is
// `kind_name(..)::text`, and a string constant carried through WITH stays
// text however it is projected or renamed (`select '[1]' as i0`). Each query
// here would return a decoded list, object or unquoted string if the served
// result double-decoded the column.
func TestServedTextColumnsAreNotDecoded(t *testing.T) {
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{1: "User", 2: `"RevQuoted"`, 3: `[7]`, 4: `{"rev":1}`},
		[]cypherTestNode{
			{id: 1, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "a"}},
			{id: 2, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "b"}},
		},
		[]cypherTestEdge{
			{id: 101, start: 1, end: 2, kind: 2},
			{id: 102, start: 1, end: 2, kind: 3},
			{id: 103, start: 1, end: 2, kind: 4},
		},
	)
	view := snapshot.NewView(snap)

	for _, tc := range []struct {
		query string
		want  []any // every row, in engine order
	}{
		{`MATCH (a:User)-[r]->(b:User) RETURN type(r) AS t`, []any{`"RevQuoted"`, `[7]`, `{"rev":1}`}},
		{`MATCH (a:User)-[r]->(b:User) WITH r, a RETURN type(r) AS t, a.name`, []any{`"RevQuoted"`, "a", `[7]`, "a", `{"rev":1}`, "a"}},
		{`WITH '[1]' AS s MATCH (m:User) RETURN s`, []any{`[1]`, `[1]`}},
		{`WITH '"q"' AS s MATCH (m:User) RETURN s, m.name`, []any{`"q"`, "a", `"q"`, "b"}},
		{`MATCH (n:User) WITH n, '{"a":1}' AS s RETURN n.name, s`, []any{"a", `{"a":1}`, "b", `{"a":1}`}},
		{`MATCH (n:User) WITH n, '[1,2]' AS s RETURN s AS t`, []any{`[1,2]`, `[1,2]`}},
		{`MATCH (n:User) WITH n, ' {"a":1}' AS s RETURN (s)`, []any{` {"a":1}`, ` {"a":1}`}},
		{`MATCH (n:User) WITH n, '[1,2]' AS s RETURN DISTINCT s`, []any{`[1,2]`}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
			if err != nil {
				t.Fatalf("ParseCypher: %v", err)
			}
			q, ok := interpret.Plan(rq, view, graphtest.TestDialect())
			if !ok {
				t.Fatalf("Plan declined a shape this test serves")
			}
			rs, err := interpret.Execute(&interpret.Env{Snap: view, Dialect: graphtest.TestDialect()}, q, interpret.Budgets{MaxRows: maxCypherRows, MaxWork: maxCypherWork})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}

			result, err := newCypherRowsResult(view, rs, projectionValueKinds(q), nil, graphtest.TestDialect())
			if err != nil {
				t.Fatalf("newCypherRowsResult: %v", err)
			}
			var (
				got     []any
				gotRows []string
				width   int
			)
			for result.Next() {
				values := result.Values()
				width = len(values)
				got = append(got, values...)
				gotRows = append(gotRows, fmt.Sprint(values))
			}
			sortServedValues(got)
			want := append([]any(nil), tc.want...)
			sortServedValues(want)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("served %#v, want %#v", got, want)
			}
			requireServedRowPairing(t, gotRows, tc.want, width)
		})
	}
}

// sortServedValues orders a flat list of string values so a comparison does
// not depend on the engine's row order.
func sortServedValues(values []any) {
	sort.Slice(values, func(i, j int) bool { return fmt.Sprint(values[i]) < fmt.Sprint(values[j]) })
}

// requireServedRowPairing checks that the engine put each value in the column
// and row the expectation pairs it with -- which the sortServedValues
// comparison above cannot see, since it pours every value of every row into
// one flat list: a result that served `("a", "q")` where `("q", "a")` was
// expected compares equal there, and so would one that served `("q", "q")`
// and `("a", "b")` for `("q", "a")` and `("q", "b")`.
//
// Decoding is what that flat comparison is for, and it is right for it (this
// test's subject is whether a text column comes back decoded); the pairing is
// a separate claim, asserted here. want is every row's values in engine order,
// so grouping it by the width the result actually served reconstructs the rows
// it stands for. Both sides are then compared as whole rows, SORTED -- row
// order stays exactly as unpinned as it was, only the pairing within a row is
// added.
func requireServedRowPairing(t *testing.T, gotRows []string, want []any, width int) {
	t.Helper()

	if width <= 0 {
		if len(want) != 0 {
			t.Fatalf("served no rows at all, want %d value(s) %#v", len(want), want)
		}
		return
	}
	if len(want)%width != 0 {
		t.Fatalf("served rows %d column(s) wide, which does not divide the %d expected values %#v; the expectation and the result disagree about the shape, not just the values",
			width, len(want), want)
	}

	wantRows := make([]string, 0, len(want)/width)
	for i := 0; i < len(want); i += width {
		wantRows = append(wantRows, fmt.Sprint(want[i:i+width]))
	}
	got := append([]string(nil), gotRows...)
	sort.Strings(got)
	sort.Strings(wantRows)
	if !reflect.DeepEqual(got, wantRows) {
		t.Fatalf("served rows %v, want %v: the right values, paired into the wrong rows or columns", got, wantRows)
	}
}

// TestProjectionValueKindsCoalesceInt8: dawgs casts a coalesce() with an
// integer default to int8 (`coalesce((properties ->> 'x')::int8, 0)::int8`),
// so the column is an int64 in pg, not the float64 this package computes
// with -- and a string property holding a number's text is cast, not kept.
// That is dawgs v0.x, so this runs under dialect.Legacy in every build; v1.0
// keeps coalesce() jsonb (TestMaterializeSizeAndCoalesceV1).
func TestProjectionValueKindsCoalesceInt8(t *testing.T) {
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{1: "User"},
		[]cypherTestNode{
			{id: 1, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "a", "x": "5"}},
		}, nil,
	)
	for _, tc := range []struct {
		query string
		want  any
	}{
		{`MATCH (u:User) RETURN coalesce(u.x, 0) AS c`, int64(5)},
		{`MATCH (u:User) RETURN coalesce(u.missing, 0) AS c`, int64(0)},
		{`MATCH (u:User) RETURN coalesce(u.x, '') AS c`, "5"},
	} {
		q := planAndExecAs(t, snap, tc.query, dialect.Legacy)
		kinds := projectionValueKinds(q.query)
		got := materializeScalar(q.rs.Rows[0][0].Scalar, kinds[0])
		if got != tc.want {
			t.Errorf("%s: materialized %#v (%T), want %#v (%T)", tc.query, got, got, tc.want, tc.want)
		}
	}
}

// TestProjectionValueKindsPropertyStaysDefault confirms a plain property
// projection is never mistaken for a bare amendment call: its interpreter
// value passes through materializeScalar unconverted (float64 stays
// float64, string stays string).
func TestProjectionValueKindsPropertyStaysDefault(t *testing.T) {
	snap := buildCypherTestSnapshot(t, nil,
		[]cypherTestNode{
			{id: 1, props: map[string]any{"age": float64(30), "name": "Alice"}},
		}, nil,
	)

	q := planAndExec(t, snap, `MATCH (n) RETURN n.age, n.name`)
	kinds := projectionValueKinds(q.query)
	if !reflect.DeepEqual(kinds, []valueKind{valueDefault, valueDefault}) {
		t.Fatalf("kinds = %v, want all default", kinds)
	}

	row := q.rs.Rows[0]
	if got := materializeScalar(row[0].Scalar, kinds[0]); got != float64(30) {
		t.Fatalf("age = %#v, want float64(30)", got)
	}
	if got := materializeScalar(row[1].Scalar, kinds[1]); got != "Alice" {
		t.Fatalf("name = %#v, want \"Alice\"", got)
	}
}

// TestProjectionValueKindsKeysOrder confirms Keys() preserves RETURN order
// and mirrors the pg driver's own behavior exactly (pinned live by
// TestTryCypherKeysMatchOracle): nil before the first Next() call, the
// pg-named columns afterwards -- an UNALIASED property lookup is pg's
// `?column?` placeholder under dawgs v0.x (dawgs emits it with no SQL
// alias) and its own text under v1.0, a bare variable keeps its symbol --
// and the names persist past exhaustion.
func TestProjectionValueKindsKeysOrder(t *testing.T) {
	snap := buildCypherTestSnapshot(t, nil,
		[]cypherTestNode{{id: 1, props: map[string]any{"age": float64(30), "name": "Alice"}}}, nil,
	)
	for _, tc := range []struct {
		d    dialect.Dialect
		want []string
	}{
		{dialect.Legacy, []string{"?column?", "?column?", "n"}},
		{dialect.V1, []string{"n.name", "n.age", "n"}},
	} {
		q := planAndExecAs(t, snap, `MATCH (n) RETURN n.name, n.age, n`, tc.d)

		result, err := newCypherRowsResult(snapshot.NewView(snap), q.rs, projectionValueKindsAs(q.query, tc.d), nil, tc.d)
		if err != nil {
			t.Fatalf("%s: newCypherRowsResult: %v", tc.d, err)
		}
		if got := result.Keys(); got != nil {
			t.Fatalf("%s: Keys() before the first Next() = %v, want nil (pg driver populates keys in Next)", tc.d, got)
		}
		if !result.Next() {
			t.Fatalf("%s: Next() = false, want a row", tc.d)
		}
		if got := result.Keys(); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: Keys() = %v, want %v", tc.d, got, tc.want)
		}
		for result.Next() {
		}
		if got := result.Keys(); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: Keys() after exhaustion = %v, want %v (names persist once a row was read)", tc.d, got, tc.want)
		}
	}
}

// --- planAndExec test helper ---------------------------------------------

type plannedQuery struct {
	query *interpret.Query
	rs    *interpret.ResultSet
}

// planAndExec parses, plans, and executes query against snap, failing the
// test on any error -- the engine-package counterpart to interpret/
// exec_test.go's mustExec, needed here because plan/exec details
// (interpret.Query, interpret.ResultSet) are what projectionValueKinds and
// cypherRowsResult actually consume. It runs under the build's dialect.
func planAndExec(t *testing.T, snap *snapshot.Snapshot, text string) plannedQuery {
	t.Helper()
	return planAndExecAs(t, snap, text, graphtest.TestDialect())
}

// planAndExecAs is planAndExec under dialect d.
func planAndExecAs(t *testing.T, snap *snapshot.Snapshot, text string, d dialect.Dialect) plannedQuery {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", text, err)
	}
	view := snapshot.NewView(snap)
	q, ok := interpret.Plan(rq, view, d)
	if !ok {
		t.Fatalf("Plan(%q): not served", text)
	}
	rs, err := interpret.Execute(&interpret.Env{Snap: view, Dialect: d}, q, interpret.Budgets{MaxRows: maxCypherRows, MaxWork: maxCypherWork})
	if err != nil {
		t.Fatalf("Execute(%q): %v", text, err)
	}
	return plannedQuery{query: q, rs: rs}
}

// --- cypherRowsResult / Mapper ---------------------------------------------

func TestCypherRowsResultMapperDeclinesForeignTargets(t *testing.T) {
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{1: "User"},
		[]cypherTestNode{{id: 1, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "Alice"}}},
		nil,
	)
	view := snapshot.NewView(snap)
	node := materializeNode(view, 0)

	result, err := newCypherRowsResult(view, &interpret.ResultSet{
		Keys: []string{"n"},
		Rows: [][]interpret.OutVal{{{Kind: interpret.OutNode, Node: 0}}},
	}, []valueKind{valueDefault}, nil, graphtest.TestDialect())
	if err != nil {
		t.Fatalf("newCypherRowsResult: %v", err)
	}

	if !result.Next() {
		t.Fatalf("Next() = false, want true")
	}
	values := result.Values()
	if len(values) != 1 {
		t.Fatalf("Values() = %v, want one column", values)
	}

	mapper := result.Mapper()

	var kinds graph.Kinds
	if mapper.Map(values[0], &kinds) {
		t.Fatalf("mapper unexpectedly mapped a node value into *graph.Kinds: %v", kinds)
	}

	var gotNode graph.Node
	if !mapper.Map(values[0], &gotNode) {
		t.Fatalf("mapper failed to map a node value into *graph.Node")
	}
	if !reflect.DeepEqual(&gotNode, node) {
		t.Fatalf("mapped node = %#v, want %#v", &gotNode, node)
	}

	if result.Next() {
		t.Fatalf("Next() after last row = true, want false")
	}
	if v := result.Values(); v != nil {
		t.Fatalf("Values() after exhausted = %v, want nil", v)
	}
}

// TestCypherRowsResultMapperMapsJSONObjectsLikeDawgs pins the served mapper
// to dawgs' own pg mapper for map[string]any column values, the decoded JSON
// objects a property lookup yields. dawgs hands any such map to
// pathComposite.TryMap for a *graph.Path target, and that accepts a map
// whose "nodes"/"edges" keys (if present) are empty lists -- so
// ops.FetchByQuery files a plain object column under Paths, not Literals --
// while a non-list value, or a list of composites, is left as a literal.
// Under Legacy a composite needs integer ids no decoded JSON number can
// supply. Under V1 a decoded integer is an int64, so a node composite with
// an empty kind_ids list maps (into *graph.Node, and as a path's node); the
// int64 corpus runs only there, where the served mapper can meet it. Every
// value is run through both mappers for the three targets FetchByQuery
// tries.
func TestCypherRowsResultMapperMapsJSONObjectsLikeDawgs(t *testing.T) {
	dawgsMapper := pg.NewValueMapper(context.Background(), emptyKindsMapper{})
	served, err := newCypherRowsResult(nil, &interpret.ResultSet{}, nil, nil, graphtest.TestDialect())
	if err != nil {
		t.Fatalf("newCypherRowsResult: %v", err)
	}
	servedMapper := served.Mapper()

	values := jsonObjectMapperCorpus(float64(1), float64(2))
	if graphtest.TestDialect() == dialect.V1 {
		values = append(values, jsonObjectMapperCorpus(int64(1), int64(2))...)
		values = append(values,
			map[string]any{"id": int64(3), "kind_ids": []any{}, "properties": map[string]any{"a": int64(1), "l": []any{1.5}}, "extra": "x"},
			map[string]any{"id": int64(3), "kind_ids": []any{int64(1)}, "properties": map[string]any{}},
			map[string]any{"id": int64(3), "kind_ids": []any{}, "properties": nil},
			map[string]any{"id": int64(3), "kind_ids": nil, "properties": map[string]any{}},
			map[string]any{"nodes": []any{map[string]any{"id": int64(3), "kind_ids": []any{}, "properties": map[string]any{}}, float64(1)}},
			map[string]any{"nodes": []any{map[string]any{"id": int64(3), "kind_ids": []any{}, "properties": map[string]any{}}}, "edges": nil},
		)
	}

	targets := []struct {
		name string
		new  func() any
	}{
		{"*graph.Relationship", func() any { return &graph.Relationship{} }},
		{"*graph.Node", func() any { return &graph.Node{} }},
		{"*graph.Path", func() any { return &graph.Path{} }},
	}

	// mapWith reports the mapper's verdict and the populated target. dawgs'
	// mapper reaches for its kind mapper only when it accepts a node or edge
	// composite; a panic either mapper raises is a reported difference.
	mapWith := func(mapper graph.ValueMapper, value any, target any) (mapped bool, panicked any) {
		defer func() { panicked = recover() }()
		return mapper.Map(value, target), nil
	}

	for _, value := range values {
		for _, tc := range targets {
			t.Run(fmt.Sprintf("%#v into %s", value, tc.name), func(t *testing.T) {
				wantTarget, gotTarget := tc.new(), tc.new()
				want, wantPanic := mapWith(dawgsMapper, value, wantTarget)
				got, gotPanic := mapWith(servedMapper, value, gotTarget)
				if wantPanic != nil || gotPanic != nil {
					t.Fatalf("mapper panicked: dawgs %v, served %v (dawgs accepted a composite from decoded JSON?)", wantPanic, gotPanic)
				}
				if got != want {
					t.Fatalf("served mapper returned %v, dawgs' returns %v", got, want)
				}
				if !reflect.DeepEqual(gotTarget, wantTarget) {
					t.Fatalf("served mapper filled %#v, dawgs' fills %#v", gotTarget, wantTarget)
				}
			})
		}
	}
}

// jsonObjectMapperCorpus is TestCypherRowsResultMapperMapsJSONObjectsLikeDawgs'
// values, with one and two standing in for the numbers 1 and 2: float64s, as
// every dialect decodes a decimal spelling (and Legacy any spelling), or
// int64s, as V1 decodes an integer spelling.
func jsonObjectMapperCorpus(one, two any) []any {
	nodeComposite := map[string]any{"id": one, "kind_ids": []any{}, "properties": map[string]any{}}
	edgeComposite := map[string]any{"id": one, "start_id": one, "end_id": two, "kind_id": one, "properties": map[string]any{}}

	return []any{
		map[string]any{},
		map[string]any{"a": one},
		map[string]any{"nodes": []any{}},
		map[string]any{"edges": []any{}},
		map[string]any{"nodes": []any{}, "edges": []any{}},
		map[string]any{"nodes": []any{}, "edges": []any{}, "extra": "x"},
		map[string]any{"nodes": "x"},
		map[string]any{"nodes": nil},
		map[string]any{"nodes": map[string]any{}},
		map[string]any{"nodes": []any{}, "edges": "x"},
		map[string]any{"nodes": []any{one}},
		map[string]any{"nodes": []any{nodeComposite}},
		map[string]any{"edges": []any{edgeComposite}},
		map[string]any{"nodes": []any{}, "edges": []any{edgeComposite}},
		nodeComposite,
		edgeComposite,
		[]any{},
		[]any{map[string]any{}},
		"text",
		one,
		true,
		nil,
	}
}

// emptyKindsMapper is a pg.KindMapper that knows no kinds. MapKindIDs answers
// an empty list as dawgs' own kind mappers do, with an empty graph.Kinds, and
// fails on any id; an empty list is all a node composite decoded from JSON
// can ask for, since its kind_ids must be int16s and no decoded JSON number
// is one.
type emptyKindsMapper struct{}

var errNoKinds = errors.New("emptyKindsMapper: no kinds")

func (emptyKindsMapper) MapKindID(context.Context, int16) (graph.Kind, error) {
	return nil, errNoKinds
}

func (emptyKindsMapper) MapKindIDs(_ context.Context, ids []int16) (graph.Kinds, error) {
	if len(ids) > 0 {
		return nil, errNoKinds
	}
	return make(graph.Kinds, 0), nil
}

func (emptyKindsMapper) MapKind(context.Context, graph.Kind) (int16, error) {
	return 0, errNoKinds
}

func (emptyKindsMapper) MapKinds(context.Context, graph.Kinds) ([]int16, error) {
	return nil, errNoKinds
}

func (emptyKindsMapper) AssertKinds(context.Context, graph.Kinds) ([]int16, error) {
	return nil, errNoKinds
}

func TestCypherRowsResultErrorAndClose(t *testing.T) {
	result, err := newCypherRowsResult(nil, &interpret.ResultSet{}, nil, nil, graphtest.TestDialect())
	if err != nil {
		t.Fatalf("newCypherRowsResult: %v", err)
	}
	if err := result.Error(); err != nil {
		t.Fatalf("Error() = %v, want nil", err)
	}
	result.Close() // must not panic
}

// --- panic backstops ---------------------------------------------------------

// TestSafeExecuteCypherRecoversPanic is a regression test for the
// execution side: safeExecuteCypher must convert a panic anywhere
// inside interpret.Execute into an ordinary error (wrapping errCypherPanic,
// which cypherExecReason then maps to reasonPanic) rather than letting it
// propagate to its own caller -- TryCypher, and beyond it, whatever
// goroutine is holding TryCypher's own caller. Since it is not otherwise
// known how to reliably provoke a genuine panic from outside the interpret
// package, this substitutes executeCypher (the package-level indirection
// safeExecuteCypher calls through for exactly this purpose) with a function
// that panics deliberately.
func TestSafeExecuteCypherRecoversPanic(t *testing.T) {
	orig := executeCypher
	t.Cleanup(func() { executeCypher = orig })
	executeCypher = func(*interpret.Env, *interpret.Query, interpret.Budgets) (*interpret.ResultSet, error) {
		panic("injected panic for the panic-backstop regression test")
	}

	rs, err := safeExecuteCypher(&interpret.Env{}, &interpret.Query{}, interpret.Budgets{})
	if rs != nil {
		t.Fatalf("safeExecuteCypher: rs = %v, want nil", rs)
	}
	if !errors.Is(err, errCypherPanic) {
		t.Fatalf("safeExecuteCypher: err = %v, want errCypherPanic", err)
	}
	if got := cypherExecReason(err); got != reasonPanic {
		t.Fatalf("cypherExecReason(err) = %q, want %q", got, reasonPanic)
	}
}

// TestBuildCypherRowsResultRecoversPanic is a regression test for the
// materialization side: buildCypherRowsResult must recover a panic during
// newCypherRowsResult's eager row materialization and report ok == false,
// rather than letting it escape to TryCypher's own caller. Unlike the
// execution-side test above, this reaches a REAL panic via a crafted
// poison value: an OutNode column whose NodeID is out of range for the
// snapshot it is materialized against, which materializeNode's own
// snap.KindOffsets[n] indexing panics on (index out of range) -- exactly
// the kind of bug this backstop exists to guard against, not merely a
// synthetic stand-in for one. interpret.Execute itself is expected to
// never actually produce such a row, but this backstop's whole point is to
// stay safe even if it someday did.
func TestBuildCypherRowsResultRecoversPanic(t *testing.T) {
	snap := buildCypherTestSnapshot(t,
		map[snapshot.KindID]string{1: "User"},
		[]cypherTestNode{{id: 1, kinds: []snapshot.KindID{1}, props: nil}},
		nil,
	)

	rs := &interpret.ResultSet{
		Keys: []string{"n"},
		Rows: [][]interpret.OutVal{
			{{Kind: interpret.OutNode, Node: 9999}}, // out of range: snap has one node
		},
	}

	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		result, err := buildCypherRowsResult(context.Background(), snapshot.NewView(snap), rs, []valueKind{valueDefault}, nil, d)
		if !errors.Is(err, errCypherPanic) {
			t.Fatalf("buildCypherRowsResult(%s): err = %v, want errCypherPanic (poison NodeID should panic and be recovered)", d, err)
		}
		if got := cypherExecReason(err); got != reasonPanic {
			t.Fatalf("cypherExecReason(err) = %q, want %q", got, reasonPanic)
		}
		if result != nil {
			t.Fatalf("buildCypherRowsResult(%s): result = %v, want nil", d, result)
		}
	}
}
