// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// pathParityNode and pathParityEdge describe a small named fixture: every node
// carries its name as the "name" property, so both sides of a comparison can
// be rendered by name instead of by database id, and any other properties in
// props.
type pathParityNode struct {
	name  string
	kinds []string
	props map[string]any
}

type pathParityEdge struct {
	from, to, kind string
}

// pathParityFixture is one fixture's nodes and edges.
type pathParityFixture struct {
	nodes []pathParityNode
	edges []pathParityEdge
}

// pathParityGraph is one seeded fixture with the plain pg driver (the oracle)
// and an engine serving a snapshot rebuilt from exactly that data.
type pathParityGraph struct {
	pg    *pg.Driver
	eng   *Engine
	ids   map[string]graph.ID
	names map[graph.ID]string
}

// seedPathParityGraph wipes the graph, writes the fixture through the plain
// pg driver and rebuilds an engine snapshot from it.
func seedPathParityGraph(t *testing.T, fixture pathParityFixture) *pathParityGraph {
	t.Helper()
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	ids := map[string]graph.ID{}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, n := range fixture.nodes {
			var kinds graph.Kinds
			for _, k := range n.kinds {
				kinds = append(kinds, graph.StringKind(k))
			}
			props := graph.NewProperties().Set("name", n.name)
			for key, value := range n.props {
				props.Set(key, value)
			}
			created, err := tx.CreateNode(props, kinds...)
			if err != nil {
				return err
			}
			ids[n.name] = created.ID
		}
		for _, e := range fixture.edges {
			if _, err := tx.CreateRelationshipByIDs(ids[e.from], ids[e.to], graph.StringKind(e.kind), graph.NewProperties()); err != nil {
				return fmt.Errorf("edge %s-%s->%s: %w", e.from, e.kind, e.to, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	names := make(map[graph.ID]string, len(ids))
	for name, id := range ids {
		names[id] = name
	}
	return &pathParityGraph{pg: pgDriver, eng: eng, ids: ids, names: names}
}

// engineRows asks the engine to serve query, reporting whether it did and,
// if so, its rendered rows.
func (g *pathParityGraph) engineRows(t *testing.T, query string) (served bool, rows []string) {
	t.Helper()
	ctx := context.Background()
	var renderErr error
	if err := g.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result, ok := g.eng.TryCypher(ctx, tx, query, nil)
		if !ok {
			return nil
		}
		served = true
		rows, renderErr = g.render(result)
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction (engine): %v", err)
	}
	if renderErr != nil {
		t.Fatalf("served result failed: %v\nquery: %s", renderErr, query)
	}
	return served, rows
}

// oracleRows runs query through the plain pg driver.
func (g *pathParityGraph) oracleRows(t *testing.T, query string) (rows []string, oracleErr error) {
	t.Helper()
	ctx := context.Background()
	if err := g.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
		rows, oracleErr = g.render(tx.Query(query, map[string]any{}))
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction (oracle): %v", err)
	}
	return rows, oracleErr
}

// render drains result into sorted rows, one column per value joined by " | ".
func (g *pathParityGraph) render(result graph.Result) ([]string, error) {
	defer result.Close()
	var rows []string
	for result.Next() {
		var cols []string
		for _, v := range result.Values() {
			cols = append(cols, g.renderValue(result.Mapper(), v))
		}
		rows = append(rows, strings.Join(cols, " | "))
	}
	if err := result.Error(); err != nil {
		return nil, err
	}
	sort.Strings(rows)
	return rows, nil
}

// renderValue renders a path as its node names and edge kinds in order (a
// path with no nodes at all renders as a bare "path:"), a node by name, a
// relationship by its ends' names and its kind, and anything else with its Go
// type.
func (g *pathParityGraph) renderValue(mapper graph.ValueMapper, v any) string {
	switch typed := v.(type) {
	case nil:
		return "null"
	case graph.Path:
		return g.renderPath(typed)
	case *graph.Path:
		if typed != nil {
			return g.renderPath(*typed)
		}
	case string, bool, int, int32, int64, float64:
		return fmt.Sprintf("%T:%v", v, v)
	}
	var path graph.Path
	if mapper.Map(v, &path) && len(path.Nodes) > 0 {
		return g.renderPath(path)
	}
	var node graph.Node
	if mapper.Map(v, &node) && node.ID != 0 {
		return "node:" + g.names[node.ID]
	}
	var rel graph.Relationship
	if mapper.Map(v, &rel) && rel.Kind != nil {
		return "edge:" + g.names[rel.StartID] + "-" + rel.Kind.String() + "->" + g.names[rel.EndID]
	}
	return fmt.Sprintf("%T:%v", v, v)
}

func (g *pathParityGraph) renderPath(p graph.Path) string {
	var b strings.Builder
	b.WriteString("path:")
	for i, n := range p.Nodes {
		if i > 0 {
			kind := "?"
			if i-1 < len(p.Edges) && p.Edges[i-1] != nil && p.Edges[i-1].Kind != nil {
				kind = p.Edges[i-1].Kind.String()
			}
			b.WriteString("-" + kind + "->")
		}
		if n != nil {
			b.WriteString(g.names[n.ID])
		}
	}
	return b.String()
}

// assertNeverWrong holds the engine to its contract for query: it may decline,
// but whatever it serves must equal PostgreSQL's rows, and it must not serve at
// all where PostgreSQL raises an error.
func (g *pathParityGraph) assertNeverWrong(t *testing.T, query string) {
	t.Helper()
	served, got := g.engineRows(t, query)
	if !served {
		return
	}
	want, oracleErr := g.oracleRows(t, query)
	if oracleErr != nil {
		t.Errorf("engine served %v where PostgreSQL raises %v\nquery: %s", got, oracleErr, query)
		return
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("engine served %v, PostgreSQL returns %v\nquery: %s", got, want, query)
	}
}

// assertServesOracle requires the engine to serve query, with PostgreSQL's
// exact rows.
func (g *pathParityGraph) assertServesOracle(t *testing.T, query string) {
	t.Helper()
	served, got := g.engineRows(t, query)
	if !served {
		t.Errorf("engine declined a shape it must serve\nquery: %s", query)
		return
	}
	want, oracleErr := g.oracleRows(t, query)
	if oracleErr != nil {
		t.Errorf("PostgreSQL raises %v; the fixture no longer shows this case\nquery: %s", oracleErr, query)
		return
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("engine served %v, PostgreSQL returns %v\nquery: %s", got, want, query)
	}
}

// assertAlwaysDeclines requires the engine to decline query outright, with no
// reference to what PostgreSQL does with it.
//
// It is for the shapes whose contract is the decline itself, where the oracle
// cannot say so reliably: a guard PostgreSQL raises only under some plans
// makes assertNeverWrong (which lets a decline pass, and only compares where
// the engine serves) a test that happens to catch a wrong serve on the runs
// where the plan raises -- and passes on the runs where it does not. The
// engine's own contract has no such conditional in it, so that is what gets
// asserted here. Every such row also keeps its unit-level pin, which fixes
// the plan out of the question entirely.
func (g *pathParityGraph) assertAlwaysDeclines(t *testing.T, query string) {
	t.Helper()
	if served, rows := g.engineRows(t, query); served {
		t.Errorf("engine served %v for a shape it must always decline\nquery: %s", rows, query)
	}
}

// pathParityVarLengthCycleFixture is a 3-cycle with a node that carries
// both endpoint kinds, a parallel edge of another kind and a tail:
//
//	a(ZA) -ZE-> b(ZB) -ZE-> c(ZA,ZB) -ZE-> a
//	a -ZF-> b
//	c -ZE-> d(ZB)
func pathParityVarLengthCycleFixture() pathParityFixture {
	return pathParityFixture{
		nodes: []pathParityNode{
			{name: "a", kinds: []string{"ZA"}},
			{name: "b", kinds: []string{"ZB"}},
			{name: "c", kinds: []string{"ZA", "ZB"}},
			{name: "d", kinds: []string{"ZB"}},
		},
		edges: []pathParityEdge{
			{"a", "b", "ZE"}, {"b", "c", "ZE"}, {"c", "a", "ZE"},
			{"a", "b", "ZF"},
			{"c", "d", "ZE"},
		},
	}
}

// TestVarLengthZeroLengthPathMatchesOracle: a `*0..` row bound to a path
// variable is the one-node path of its start node in PostgreSQL (dawgs'
// zero-length arm hands ordered_edges_to_path the root and no edges), not an
// empty path. Every shape must serve, forward and inbound, alone and with a
// deeper upper bound.
func TestVarLengthZeroLengthPathMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityVarLengthCycleFixture())
	for _, query := range []string{
		`MATCH p = (x:ZA)-[:ZE*0..1]->(y) RETURN p`,
		`MATCH p = (y:ZB)<-[:ZE*0..1]-(x:ZA) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*0..]->(y:ZB) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*0..2]->(y:ZA) RETURN p`,
		`MATCH p = (x)-[:ZE*0..]->(y:ZA) WHERE y.name = 'a' RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*0..1]->(m)-[:ZE]->(z) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE]->(m)-[:ZE*0..1]->(z) RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertServesOracle(t, query) })
	}
}

// TestVarLengthZeroUpperBoundMatchesOracle: an explicit upper bound of zero
// (`*..0`, `*1..0`, `*0..0`) does not stop dawgs' primer, which emits every
// depth-1 row regardless of the bound, while the shortest-path harness loop
// never runs at all. The engine may decline these shapes but must never serve
// an answer PostgreSQL does not give.
func TestVarLengthZeroUpperBoundMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityVarLengthCycleFixture())
	for _, query := range []string{
		`MATCH p = (x:ZA)-[:ZE*1..0]->(y) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*..0]->(y) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*0..0]->(y) RETURN p`,
		`MATCH (x:ZA)-[:ZE*0..0]->(y) RETURN x, y`,
		`MATCH p = shortestPath((x:ZA)-[:ZE*1..0]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
		`MATCH p = allShortestPaths((x:ZA)-[:ZE*1..0]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
		`MATCH p = shortestPath((x:ZA)-[:ZE*..0]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
	}
}

// TestVarLengthExactlyZeroHopsMatchesOracle: dawgs v1.0 reads `*0` as
// exactly zero hops, the same range as `*0..0`, and gives its primer a
// `false` condition for an upper bound of zero, so PostgreSQL answers only
// from the zero-length arm: one row per root that also satisfies the
// terminal's constraints. The engine serves these shapes under dialect.V1.
// dawgs v0.x reads `*0` as `*0..` (15 hops) and still lets its primer emit
// the one-hop rows under `*0..0`, so under dialect.Legacy `*0` is an ordinary
// open range and `*0..0` declines.
func TestVarLengthExactlyZeroHopsMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityVarLengthCycleFixture())
	v1 := graphtest.TestDialect() == dialect.V1
	exact := []string{
		`MATCH p = (x:ZA)-[:ZE*0]->(y) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*0..0]->(y) RETURN p`,
		`MATCH p = (y:ZB)<-[:ZE*0]-(x:ZA) RETURN p`,
		`MATCH (x:ZA)-[:ZE*0]->(y:ZB) RETURN x, y`,
		`MATCH (x:ZA)-[:ZE*0]->(y) RETURN count(y)`,
		`MATCH (x)-[:ZE*0]->(y:ZA) WHERE y.name = 'a' RETURN x`,
		`MATCH (x:ZB)-[:ZF*0]->(y) RETURN y`,
		`MATCH p = (x:ZA)-[:ZE]->(m)-[:ZE*0]->(z) RETURN p`,
		`MATCH p = (x:ZA)-[:ZE*0]->(m)-[:ZE]->(z) RETURN p`,
		`MATCH (x:ZA)-[:ZE*0]->(m)-[:ZE*1..2]->(z:ZB) RETURN x, z`,
	}
	for _, query := range exact {
		t.Run(query, func(t *testing.T) {
			switch {
			case v1:
				g.assertServesOracle(t, query)
			case strings.Contains(query, "*0..0"):
				g.assertAlwaysDeclines(t, query)
			default:
				g.assertNeverWrong(t, query)
			}
		})
	}
	if v1 {
		// Both answers empty would pass the comparison: pin one by hand. The
		// ZA nodes are a and c, and each is its own zero-hop path.
		if _, got := g.engineRows(t, exact[0]); strings.Join(got, ",") != "path:a,path:c" {
			t.Errorf("%s: rows %v, want [path:a path:c]", exact[0], got)
		}
	}
	// Shapes with an endpoint bound beforehand: whatever the engine serves
	// must be PostgreSQL's answer.
	for _, query := range []string{
		`MATCH (x:ZA), (y:ZB) MATCH (x)-[:ZE*0]->(y) RETURN x, y`,
		`MATCH (x:ZA)-[:ZE]->(y) MATCH (y)-[:ZE*0]->(z:ZA) RETURN x, z`,
		`MATCH (x:ZA)-[:ZE*0]->(y) WITH y MATCH (y)-[:ZE]->(z) RETURN z`,
		`MATCH (x:ZA)-[:ZE*1..0]->(y) RETURN y`,
		`MATCH (x:ZB) OPTIONAL MATCH (x)-[:ZE*0]->(y:ZA) RETURN x, y`,
		`MATCH (x)-[:ZE*0]->(y) RETURN DISTINCT y`,
		`MATCH (x:ZA) WHERE (x)-[:ZE*0]->(:ZB) RETURN x`,
		`MATCH p = (x:ZA)-[:ZE*0]->(y)-[:ZE*0]->(z) RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
	}
}

// TestVarLengthExactlyZeroHopsMatchesDawgsCorpus runs the zero-hop variants of
// dawgs v1.0's own exact-length corpus family (DAWGS-020,
// integration/testdata/templates/exact_expansion_length_shapes.json) on the
// part of its fixture they reach. dawgs pins each answer to n0 alone: the
// root, whatever ExactStep edges leave it. Under dialect.V1 the engine must
// serve each with that answer, which is PostgreSQL's.
func TestVarLengthExactlyZeroHopsMatchesDawgsCorpus(t *testing.T) {
	if graphtest.TestDialect() != dialect.V1 {
		t.Skip("dawgs v1.0's corpus family: `*0` means exactly zero hops only there")
	}
	eligible := map[string]any{"eligible": true}
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "n0", kinds: []string{"ExactNode", "ExactRoot"}, props: eligible},
			{name: "n1", kinds: []string{"ExactNode"}, props: eligible},
			{name: "n2", kinds: []string{"ExactNode"}, props: eligible},
			{name: "wrong-prop", kinds: []string{"ExactNode"}, props: map[string]any{"eligible": false}},
			{name: "wrong-root", kinds: []string{"ExactRoot", "ExactNode"}, props: eligible},
		},
		edges: []pathParityEdge{
			{"n0", "n1", "ExactStep"}, {"n1", "n2", "ExactStep"}, {"n1", "wrong-prop", "ExactStep"},
			{"wrong-root", "n1", "ExactStep"},
		},
	})
	for query, want := range map[string]string{
		`MATCH (a:ExactRoot {name:'n0'})-[:ExactStep*0]->(b:ExactNode {eligible:true}) RETURN b`:    "node:n0",
		`MATCH (a:ExactRoot {name:'n0'})-[:ExactStep*0..0]->(b:ExactNode {eligible:true}) RETURN b`: "node:n0",
		`MATCH p = (a:ExactRoot {name:'n0'})-[:ExactStep*0]->(b) RETURN p`:                          "path:n0",
	} {
		t.Run(query, func(t *testing.T) {
			g.assertServesOracle(t, query)
			if _, got := g.engineRows(t, query); strings.Join(got, ",") != want {
				t.Errorf("rows %v, dawgs' corpus pins [%s]", got, want)
			}
		})
	}
}

// TestVarLengthExactlyZeroHopsDeclinesOnSelfLoops: a self-loop of an
// admitted kind makes every variable-length route decline, an exactly
// zero-hop one included.
func TestVarLengthExactlyZeroHopsDeclinesOnSelfLoops(t *testing.T) {
	fixture := pathParityVarLengthCycleFixture()
	fixture.edges = append(fixture.edges, pathParityEdge{"b", "b", "ZE"})
	g := seedPathParityGraph(t, fixture)
	for _, query := range []string{
		`MATCH p = (x:ZA)-[:ZE*0]->(y) RETURN p`,
		`MATCH (x:ZB)-[:ZE*0..0]->(y) RETURN y`,
	} {
		t.Run(query, func(t *testing.T) { g.assertAlwaysDeclines(t, query) })
	}
}

// pathParityShortestPathLevelFixture puts four roots at three distances
// from one terminal; no root has an incoming edge of the traversed kind:
//
//	r0 -> i1 -> i2 -> t9   (3 hops)
//	r4 -> i5 -> t9         (2 hops)
//	r6 -> t9               (1 hop)
//	r7 -> t9               (1 hop)
//
// Every node is a ZNode; the r* nodes are also ZRoot and t9 is ZTerm.
func pathParityShortestPathLevelFixture() pathParityFixture {
	var f pathParityFixture
	for _, name := range []string{"r0", "i1", "i2", "r4", "i5", "r6", "r7", "t9"} {
		kinds := []string{"ZNode"}
		switch name[0] {
		case 'r':
			kinds = append(kinds, "ZRoot")
		case 't':
			kinds = append(kinds, "ZTerm")
		}
		f.nodes = append(f.nodes, pathParityNode{name: name, kinds: kinds})
	}
	f.edges = []pathParityEdge{
		{"r0", "i1", "ZEdge"}, {"i1", "i2", "ZEdge"}, {"i2", "t9", "ZEdge"},
		{"r4", "i5", "ZEdge"}, {"i5", "t9", "ZEdge"},
		{"r6", "t9", "ZEdge"},
		{"r7", "t9", "ZEdge"},
	}
	return f
}

// TestShortestPathUnconstrainedSecondEndpointMatchesOracle: when the
// pattern's second-written endpoint carries no constraint, dawgs' harness
// has no terminal filter and marks a hop satisfied by a continuation test on
// the seed instead -- `exists (select 1 from edge where end_id =
// e0.start_id)` for a forward pattern, `start_id = e0.end_id` for a backward
// one. At depth 1 that asks whether the SEED has an incoming (resp.
// outgoing) edge of any kind, so pg drops the one-hop paths of a seed
// without one and reports the next level instead. Here only r6 has an
// incoming edge (x0 -ZOther-> r6), and t9 has no outgoing edge at all.
//
// When the FIRST-written endpoint is the unconstrained one, dawgs seeds from
// the other side and the same test degenerates to always-true, so those
// spellings must keep serving -- except allShortestPaths with `s <> e`,
// where an unconstrained endpoint overlaps the other side, which the
// overall-shortest answer declines for a reason of its own
// (TestAllShortestPathsSharedEndpointInequalityMatchesOracle).
func TestShortestPathUnconstrainedSecondEndpointMatchesOracle(t *testing.T) {
	fixture := pathParityShortestPathLevelFixture()
	fixture.nodes = append(fixture.nodes, pathParityNode{name: "x0", kinds: []string{"ZNode"}})
	fixture.edges = append(fixture.edges, pathParityEdge{"x0", "r6", "ZOther"})
	g := seedPathParityGraph(t, fixture)

	for _, query := range []string{
		`MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(e)) WHERE s <> e RETURN p`,
		`MATCH p = allShortestPaths((s:ZRoot)-[:ZEdge*1..]->(e)) WHERE s <> e RETURN p`,
		`MATCH p = shortestPath((s:ZNode)-[:ZEdge*1..]->(e)) WHERE s.name = 'r4' AND s <> e RETURN p`,
		fmt.Sprintf(`MATCH p = shortestPath((s)-[:ZEdge*1..]->(e)) WHERE id(s) = %d AND s <> e RETURN p`, g.ids["r4"]),
		`MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(e)) WHERE s <> e RETURN p LIMIT 2`,
		`MATCH p = shortestPath((e:ZTerm)<-[:ZEdge*1..]-(s)) WHERE s <> e RETURN p`,
		`MATCH p = allShortestPaths((e:ZTerm)<-[:ZEdge*1..]-(s)) WHERE s <> e RETURN p`,
		`MATCH p = allShortestPaths((e)<-[:ZEdge*1..]-(s:ZRoot)) WHERE s <> e RETURN p`,
		`MATCH p = allShortestPaths((s)-[:ZEdge*1..]->(e:ZTerm)) WHERE s <> e RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
	}

	for _, query := range []string{
		`MATCH p = shortestPath((e)<-[:ZEdge*1..]-(s:ZRoot)) WHERE s <> e RETURN p`,
		`MATCH p = shortestPath((s)-[:ZEdge*1..]->(e:ZTerm)) WHERE s <> e RETURN p`,
		`MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(e:ZNode)) WHERE s <> e RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertServesOracle(t, query) })
	}
}

// pathParitySelfCycleFixture puts group g1 on a 2-cycle (g1 -> u -> g1)
// while the only other group, g2, is three hops away:
//
//	g1 -> u -> g1
//	g1 -> x -> y -> g2
func pathParitySelfCycleFixture() pathParityFixture {
	return pathParityFixture{
		nodes: []pathParityNode{
			{name: "g1", kinds: []string{"ZG"}},
			{name: "u", kinds: []string{"ZU"}},
			{name: "x", kinds: []string{"ZU"}},
			{name: "y", kinds: []string{"ZU"}},
			{name: "g2", kinds: []string{"ZG"}},
		},
		edges: []pathParityEdge{
			{"g1", "u", "ZEdge"}, {"u", "g1", "ZEdge"},
			{"g1", "x", "ZEdge"}, {"x", "y", "ZEdge"}, {"y", "g2", "ZEdge"},
		},
	}
}

// TestAllShortestPathsSharedEndpointInequalityMatchesOracle: in the
// overall-shortest answer (unidirectional_asp_harness) PostgreSQL picks the
// first depth at which ANY root reaches ANY terminal, and a cycle back to a
// root that is also a terminal counts -- the harness has no visited set and
// the endpoint inequality is only applied afterwards. So with g1 on a
// 2-cycle, depth 2 wins, the inequality then drops g1's own paths and pg
// returns nothing, while excluding the self pair before choosing the length
// served g1 -> x -> y -> g2. The per-pair answer (both endpoints carrying a
// property filter) and shortestPath are unaffected and must keep serving.
func TestAllShortestPathsSharedEndpointInequalityMatchesOracle(t *testing.T) {
	t.Run("two-cycle", func(t *testing.T) {
		g := seedPathParityGraph(t, pathParitySelfCycleFixture())
		for _, query := range []string{
			`MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b RETURN p`,
			`MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE id(a) <> id(b) RETURN p`,
			`MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b AND a.name = 'g1' RETURN p`,
			`MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b)) WHERE a <> b AND b.name IN ['g1', 'g2'] RETURN p`,
		} {
			t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
		}
		for _, query := range []string{
			`MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b AND a.name IN ['g1', 'g2'] AND b.name IN ['g1', 'g2'] RETURN p`,
			`MATCH p = shortestPath((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b RETURN p`,
			`MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b:ZU)) WHERE a <> b RETURN p`,
		} {
			t.Run(query, func(t *testing.T) { g.assertServesOracle(t, query) })
		}
	})

	t.Run("self-loop", func(t *testing.T) {
		g := seedPathParityGraph(t, pathParityFixture{
			nodes: []pathParityNode{
				{name: "g1", kinds: []string{"ZG"}},
				{name: "x", kinds: []string{"ZU"}},
				{name: "g2", kinds: []string{"ZG"}},
			},
			edges: []pathParityEdge{{"g1", "g1", "ZEdge"}, {"g1", "x", "ZEdge"}, {"x", "g2", "ZEdge"}},
		})
		g.assertNeverWrong(t, `MATCH p = allShortestPaths((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b RETURN p`)
		g.assertServesOracle(t, `MATCH p = shortestPath((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b RETURN p`)
	})

	// A node carrying both endpoint kinds: a is a User and a Group on a
	// 2-cycle; the only other pair, c -> b, is three hops long.
	t.Run("node with both endpoint kinds", func(t *testing.T) {
		g := seedPathParityGraph(t, pathParityFixture{
			nodes: []pathParityNode{
				{name: "a", kinds: []string{"ZNode", "ZUser", "ZGroup"}},
				{name: "m", kinds: []string{"ZNode"}},
				{name: "c", kinds: []string{"ZNode", "ZUser"}},
				{name: "m2", kinds: []string{"ZNode"}},
				{name: "m3", kinds: []string{"ZNode"}},
				{name: "b", kinds: []string{"ZNode", "ZGroup"}},
			},
			edges: []pathParityEdge{
				{"a", "m", "ZEdge"}, {"m", "a", "ZEdge"},
				{"c", "m2", "ZEdge"}, {"m2", "m3", "ZEdge"}, {"m3", "b", "ZEdge"},
			},
		})
		g.assertNeverWrong(t, `MATCH p = allShortestPaths((s:ZUser)-[:ZEdge*1..]->(e:ZGroup)) WHERE s <> e RETURN p`)
		g.assertNeverWrong(t, `MATCH p = allShortestPaths((s:ZUser)-[:ZEdge*1..]->(e:ZGroup)) WHERE s.name = 'a' AND s <> e RETURN p`)
	})
}

// TestShortestPathPairFilterLimitOverSharedEndpointMatchesOracle: when both
// endpoints carry a property or id condition, dawgs searches pair by pair
// (bidirectional_sp_harness with a pair filter) and pushes a bare LIMIT into
// that search. The pair filter is the plain product of the two endpoint sets,
// so it includes (g1, g1); the harness resolves that pair around g1's cycle
// and counts it toward the LIMIT, and `a <> b` drops it only afterwards --
// PostgreSQL returns fewer rows than LIMIT. Without the LIMIT, with kind-only
// endpoints (the unidirectional harness never revisits a root) or with
// DISTINCT (no pushdown), the answers agree and must keep serving.
func TestShortestPathPairFilterLimitOverSharedEndpointMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParitySelfCycleFixture())
	for _, query := range []string{
		`MATCH p = shortestPath((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a.name IN ['g1', 'g2'] AND b.name IN ['g1', 'g2'] AND a <> b RETURN p LIMIT 1`,
		`MATCH p = shortestPath((a)-[:ZEdge*1..]->(b)) WHERE a.name = 'g1' AND b.name IN ['g1', 'g2'] AND a <> b RETURN p LIMIT 1`,
	} {
		t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
	}
	for _, query := range []string{
		`MATCH p = shortestPath((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a.name IN ['g1', 'g2'] AND b.name IN ['g1', 'g2'] AND a <> b RETURN p`,
		`MATCH p = shortestPath((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a.name IN ['g1', 'g2'] AND b.name IN ['g1', 'g2'] AND a <> b RETURN DISTINCT p LIMIT 1`,
		`MATCH p = shortestPath((a:ZG)-[:ZEdge*1..]->(b:ZG)) WHERE a <> b RETURN p LIMIT 1`,
	} {
		t.Run(query, func(t *testing.T) { g.assertServesOracle(t, query) })
	}
}

// TestShortestPathAfterEarlierBindingMatchesOracle: dawgs compiles a
// shortestPath/allShortestPaths pattern into a harness call whose frame
// projects every earlier frame's bindings but joins an earlier frame only in
// two cases, and whose endpoint filters run as SQL text inside plpgsql
// EXECUTE, where no outer CTE is visible. So an earlier pattern in the same
// query part -- a separate MATCH clause or a comma-separated pattern, bound
// to the endpoints or not -- or an endpoint carried through a WITH is 42P01
// ("missing FROM-clause entry" / "relation does not exist"). After a WITH
// the harness frame joins the carried frame only when a condition on it
// lands on the side dawgs' selectivity model picks as the seed, so pg
// answers some spellings and rejects near-identical ones (all below). dawgs
// v1.0.3 evaluates the ids of a single earlier-bound endpoint outside the
// harness, so pg answers those spellings too; the engine declines them all.
func TestShortestPathAfterEarlierBindingMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityShortestPathLevelFixture())

	for _, query := range []string{
		// An earlier pattern in the same query part.
		`MATCH (x:ZTerm) MATCH p = shortestPath((a:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) RETURN p, x`,
		`MATCH (a:ZRoot) WHERE a.name = 'r0' MATCH p = shortestPath((a)-[:ZEdge*1..]->(b:ZTerm)) RETURN p`,
		`MATCH (a:ZRoot), (b:ZTerm) MATCH p = shortestPath((a)-[:ZEdge*1..]->(b)) RETURN p`,
		`MATCH (a:ZRoot), (b:ZTerm) MATCH p = allShortestPaths((a)-[:ZEdge*1..]->(b)) RETURN p`,
		`MATCH (a:ZRoot) MATCH p = allShortestPaths((a)-[:ZEdge*1..]->(b:ZTerm)) RETURN p`,
		`MATCH (s:ZRoot), p = shortestPath((s)-[:ZEdge*1..]->(t:ZTerm)) RETURN p`,
		`MATCH (a:ZRoot)-[:ZEdge]->(b), p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(t:ZTerm)) WHERE s <> t RETURN a`,
		// After a WITH.
		`MATCH (x:ZRoot) WITH x MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) RETURN p`,
		`MATCH (x:ZRoot) WITH count(x) AS c MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) RETURN p`,
		`WITH 1 AS one MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) RETURN p`,
		`MATCH (x:ZRoot) WHERE x.name = 'r0' WITH x MATCH p = shortestPath((x)-[:ZEdge*1..]->(b:ZTerm)) RETURN p`,
		`MATCH (x:ZRoot) WITH x MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) WHERE b <> x RETURN p`,
		`MATCH (x:ZRoot) WITH x MATCH p = shortestPath((b:ZTerm)<-[:ZEdge*1..]-(s:ZRoot)) WHERE s <> x RETURN p`,
		`MATCH (x:ZRoot) WITH x MATCH p = allShortestPaths((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) WHERE s.name = x.name AND b.name = 't9' RETURN p`,
		`MATCH (x:ZRoot) WITH x MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) WHERE s <> x AND (s.foo = 1 OR s.bar = 2) RETURN p`,
		// ...and spellings pg happens to answer, declined with the rest.
		`MATCH (x:ZRoot) WITH x MATCH p = shortestPath((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) WHERE s.name = x.name RETURN p`,
		`MATCH (a:ZRoot) WHERE a.name IN ['r0', 'r4'] WITH a MATCH p = allShortestPaths((s:ZRoot)-[:ZEdge*1..]->(b:ZTerm)) WHERE s.name = a.name RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
	}

	g.assertServesOracle(t, `MATCH p = shortestPath((s:ZRoot {name: 'r0'})-[:ZEdge*1..]->(b:ZTerm)) RETURN p`)
}

// TestShortestPathLaterPatternMatchesOracle: dawgs hands a shortest-path
// harness only the conditions of the pattern's own MATCH clause, and applies
// a later clause's WHERE, labels and inline map after the harness has picked
// its paths; a later pattern re-mentioning an endpoint is a further cross
// join. The engine pooled every clause's WHERE into the endpoint
// constraints, so a later `t.name = 'far'` let allShortestPaths skip the
// one-hop pair (pg: the harness answers at depth 1, the filter then leaves
// nothing), a later `s <> t` hid pg's 22023, and a later unrelated filter is
// itself 42P01 in pg. The same condition in the pattern's own clause must
// keep serving (with `s <> t`: without it, `both` -- ZA and ZB, with an
// incoming edge -- could trip pg's primer self-endpoint guard, so that
// spelling declines).
//
//	a1 -ZR-> near(ZB)            (1 hop)
//	a1 -ZR-> mid -ZR-> far(ZB,ZT) (2 hops)
//	both(ZA,ZB) -ZQ-> far -ZQ-> both
func TestShortestPathLaterPatternMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "a1", kinds: []string{"ZA"}},
			{name: "near", kinds: []string{"ZB"}},
			{name: "mid", kinds: []string{"ZM"}},
			{name: "far", kinds: []string{"ZB", "ZT"}},
			{name: "x", kinds: []string{"ZX"}},
			{name: "both", kinds: []string{"ZA", "ZB"}},
		},
		edges: []pathParityEdge{
			{"a1", "near", "ZR"}, {"a1", "mid", "ZR"}, {"mid", "far", "ZR"},
			{"both", "far", "ZQ"}, {"far", "both", "ZQ"},
		},
	})

	for _, query := range []string{
		`MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)) MATCH (x:ZX) WHERE t.name = 'far' RETURN p`,
		`MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)) MATCH (x:ZX) WHERE x.name = 'x' AND t.name = 'far' RETURN p`,
		`MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)) MATCH (t:ZT) RETURN p`,
		`MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)) MATCH (t {name: 'far'}) RETURN p`,
		`MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)), (t:ZT) RETURN p`,
		`MATCH p = shortestPath((s:ZA)-[:ZR*1..]->(t:ZB)), (s {name: 'a1'}) RETURN p`,
		`MATCH p = shortestPath((s:ZA)-[:ZQ*1..]->(t:ZB)) MATCH (x:ZX) WHERE s <> t RETURN p`,
		`MATCH p = shortestPath((s:ZA)-[:ZR*1..]->(t:ZB)) MATCH (x:ZX) WHERE x.name = 'x' RETURN p, x`,
		`MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)) WHERE t.name = 'far' RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertNeverWrong(t, query) })
	}

	g.assertServesOracle(t, `MATCH p = allShortestPaths((s:ZA)-[:ZR*1..]->(t:ZB)) WHERE t.name = 'far' AND s <> t RETURN p`)
}

// TestShortestPathKindLevelSelfEndpointMatchesOracle: without an endpoint
// inequality, dawgs' harness primer carries a self-endpoint guard -- a seed
// edge whose start is also a terminal raises SQLSTATE 22023 -- beside the
// seed's own conditions, and PostgreSQL may evaluate it first. Here c
// carries both endpoint kinds and has outgoing edges, so the narrowed roots
// ({a}) do not keep pg from raising: on these small tables it can evaluate
// the guard over every ZE edge before joining the seed at all, and name b, a
// terminal whose edge the seed never walks. The engine's check saw only the
// narrowed roots and served. With `x <> y` the guard is not emitted and both
// answer.
//
// Which of the two the server does is a PLAN choice, not a contract: whether
// the guard is evaluated ahead of the seed join decides whether pg raises
// 22023 or answers normally, and on a fixture this small that is the
// planner's to vary -- by row estimates, by server version, by run.
//
// That is why the guarded rows below assert the DECLINE rather than go through
// assertNeverWrong. assertNeverWrong lets a decline pass and only compares
// where the engine SERVES, so against an engine missing the kind-level check
// -- which serves these -- it catches the wrong serve only on a run whose plan
// happens to raise. Measured against exactly that engine: 1 pass in 3 as
// originally reported, and 3 passes in 3 on PostgreSQL 14, where the plan did
// not raise at all. As a regression test for this shape it is worth nothing on
// the second server and a coin toss on the first.
//
// The engine's contract carries no such conditional: whenever a node
// matching the seed side's kinds lies in the other side's set and has an edge
// the seed would walk, and no endpoint inequality excludes it, the engine
// declines and lets PostgreSQL decide the query's fate -- on every run, under
// every plan. That is what the rows below assert now.
// TestShortestPathKindLevelSelfEndpointDeclines (interpret/expand_test.go)
// remains the pin for the same rule over an in-memory snapshot, where no plan
// is involved at all; this test's job is to prove that decline reaches the
// serving path against a real database. The inequality row keeps its oracle
// comparison: there pg emits no guard, so there is nothing plan-dependent
// left to compare against.
func TestShortestPathKindLevelSelfEndpointMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityVarLengthCycleFixture())
	for _, query := range []string{
		`MATCH p = shortestPath((x:ZA)-[:ZE*1..1]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
		`MATCH p = shortestPath((x:ZA)-[:ZE*1..2]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
		`MATCH p = shortestPath((x:ZA)-[:ZE*]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
		`MATCH p = allShortestPaths((x:ZA)-[:ZE*]->(y:ZB)) WHERE x.name = 'a' RETURN p`,
	} {
		t.Run(query, func(t *testing.T) { g.assertAlwaysDeclines(t, query) })
	}
	g.assertServesOracle(t, `MATCH p = shortestPath((x:ZA)-[:ZE*]->(y:ZB)) WHERE x.name = 'a' AND x <> y RETURN p`)
}

// assertLimitWithinOracle holds the engine to its contract for an unordered
// LIMIT query: whatever it serves must be min(limit, |full|) rows, each one a
// row of PostgreSQL's answer to full, the same query without the LIMIT. Which
// rows survive an unordered LIMIT is not determined, so the rows are compared
// by membership, not equality.
func (g *pathParityGraph) assertLimitWithinOracle(t *testing.T, limited, full string, limit int) {
	t.Helper()
	served, got := g.engineRows(t, limited)
	if !served {
		t.Errorf("engine declined a shape it must serve\nquery: %s", limited)
		return
	}
	want, oracleErr := g.oracleRows(t, full)
	if oracleErr != nil {
		t.Fatalf("PostgreSQL raises %v\nquery: %s", oracleErr, full)
	}
	pool := map[string]int{}
	for _, r := range want {
		pool[r]++
	}
	for _, r := range got {
		if pool[r] == 0 {
			t.Errorf("engine served row %q, not in PostgreSQL's unlimited answer %v\nquery: %s", r, want, limited)
		}
		pool[r]--
	}
	if wantN := min(limit, len(want)); len(got) != wantN {
		t.Errorf("engine served %d rows %v, want %d of PostgreSQL's unlimited answer %v\nquery: %s",
			len(got), got, wantN, want, limited)
	}
}

// TestVarLengthReverseLimitWithSiblingPatternMatchesOracle: under dawgs v1.0
// the comma-separated patterns of one MATCH keep their relationships
// distinct, so the sibling pattern's one edge (H->G) rules out every trail
// through it -- the 20 trails of H's subtree and H's own. A reverse walk from
// G that stopped at the query's LIMIT met that subtree first and served no
// rows; PostgreSQL returns LIMIT of v1..v3. Under dawgs v0.x nothing is
// ruled out and the same rows must serve.
func TestVarLengthReverseLimitWithSiblingPatternMatchesOracle(t *testing.T) {
	fx := pathParityFixture{}
	fx.nodes = append(fx.nodes, pathParityNode{name: "G", kinds: []string{"Group"}})
	for i := 1; i <= 3; i++ {
		fx.nodes = append(fx.nodes, pathParityNode{name: fmt.Sprintf("v%d", i), kinds: []string{"User"}})
		fx.edges = append(fx.edges, pathParityEdge{fmt.Sprintf("v%d", i), "G", "MemberOf"})
	}
	fx.nodes = append(fx.nodes, pathParityNode{name: "H", kinds: []string{"Group", "Special"}})
	fx.edges = append(fx.edges, pathParityEdge{"H", "G", "MemberOf"})
	for i := 1; i <= 20; i++ {
		fx.nodes = append(fx.nodes, pathParityNode{name: fmt.Sprintf("u%d", i), kinds: []string{"User"}})
		fx.edges = append(fx.edges, pathParityEdge{fmt.Sprintf("u%d", i), "H", "MemberOf"})
	}
	g := seedPathParityGraph(t, fx)

	for _, base := range []string{
		`MATCH (a:Special)-[:MemberOf]->(b), (t:Group {name: 'G'})<-[:MemberOf*1..]-(u) RETURN u`,
		`MATCH (a:Special)-[:MemberOf]->(b), p = (t:Group {name: 'G'})<-[:MemberOf*1..]-(u) RETURN p`,
	} {
		t.Run(base, func(t *testing.T) { g.assertServesOracle(t, base) })
		for _, limit := range []int{1, 2, 3} {
			query := fmt.Sprintf("%s LIMIT %d", base, limit)
			t.Run(query, func(t *testing.T) { g.assertLimitWithinOracle(t, query, base, limit) })
		}
	}
}

// TestShortestPathWithoutInequalityServesWhereTheV0GuardFails pins the answer
// the engine serves for a shortestPath without `s <> t` whose end kind has an
// outgoing edge of the pattern's kinds, where dawgs v0.x makes PostgreSQL
// fail instead.
//
// v0.x's harness primer guards against a start that is also an end with a
// test that reads only the seed edge (is its start an end node?), placed
// beside the join to the starts. A plan that scans the pattern's edges
// before that join -- the one PostgreSQL picks on these small tables, every
// run -- evaluates the guard on g0 -> g1 and raises SQLSTATE 22023 naming
// g0, which is no start at all.
//
// Under v0.x the engine answers with what v0.x's own search gives on a plan
// that does not trip the guard: v0.x's semantics, so allShortestPaths keeps
// the overall-shortest answer (two rows here) and nothing goes past 15 hops.
// The hand-computed rows below pin that. dawgs v1.0 also requires the
// edge's start to be a seed, so it answers; for a shortestPath within 15
// hops its answer is the same, and it is the independent reference for that
// case, as WHITEPAPER §19 records. So the engine must serve these rows under
// every dialect; on a release whose PostgreSQL answers, the answers must
// agree, and one that fails may fail only with 22023, and only under v0.x.
func TestShortestPathWithoutInequalityServesWhereTheV0GuardFails(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u0", kinds: []string{"ZRU"}},
			{name: "u1", kinds: []string{"ZRU"}},
			{name: "u2", kinds: []string{"ZRU"}},
			{name: "g0", kinds: []string{"ZRG"}},
			{name: "g1", kinds: []string{"ZRG"}},
			{name: "c0", kinds: []string{"ZRC"}},
		},
		edges: []pathParityEdge{
			{"u0", "g0", "ZRM"}, {"u1", "g0", "ZRM"}, {"g0", "g1", "ZRM"},
			{"u2", "c0", "ZRA"}, {"u0", "c0", "ZRA"},
		},
	})
	v1 := graphtest.TestDialect() == dialect.V1

	allShortest := []string{"node:u0 | node:g0", "node:u1 | node:g0"}
	if v1 {
		// Every allShortestPaths the engine serves under v1.0 is per pair.
		allShortest = []string{"node:u0 | node:g0", "node:u0 | node:g1", "node:u1 | node:g0", "node:u1 | node:g1"}
	}
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{`MATCH p = shortestPath((a:ZRU)-[:ZRM*1..]->(b:ZRG)) RETURN p`,
			[]string{"path:u0-ZRM->g0", "path:u0-ZRM->g0-ZRM->g1", "path:u1-ZRM->g0", "path:u1-ZRM->g0-ZRM->g1"}},
		{`MATCH p = shortestPath((a:ZRU)-[:ZRM*1..]->(b:ZRG)) RETURN a, b`,
			[]string{"node:u0 | node:g0", "node:u0 | node:g1", "node:u1 | node:g0", "node:u1 | node:g1"}},
		{`MATCH p = shortestPath((a:ZRU {name: 'u0'})-[:ZRM*1..]->(b:ZRG)) RETURN p`,
			[]string{"path:u0-ZRM->g0", "path:u0-ZRM->g0-ZRM->g1"}},
		{`MATCH p = shortestPath((a:ZRU)-[:ZRM*1..]->(b:ZRG)) RETURN count(b)`, []string{"int64:4"}},
		{`MATCH p = allShortestPaths((a:ZRU)-[:ZRM*1..]->(b:ZRG)) RETURN a, b`, allShortest},
	} {
		t.Run(tc.query, func(t *testing.T) {
			served, got := g.engineRows(t, tc.query)
			if !served {
				t.Fatalf("engine declined; it must serve\nquery: %s", tc.query)
			}
			if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
				t.Errorf("engine served %v, want %v\nquery: %s", got, tc.want, tc.query)
			}
			pgRows, oracleErr := g.oracleRows(t, tc.query)
			switch {
			case oracleErr == nil:
				if strings.Join(pgRows, "\n") != strings.Join(got, "\n") {
					t.Errorf("engine served %v, PostgreSQL returns %v\nquery: %s", got, pgRows, tc.query)
				}
			case v1 || !strings.Contains(oracleErr.Error(), "22023"):
				t.Errorf("PostgreSQL raises %v; only dawgs v0.x's self-endpoint guard may fail here\nquery: %s", oracleErr, tc.query)
			default:
				t.Logf("PostgreSQL raises the v0.x guard's error: %v", oracleErr)
			}
		})
	}
}
