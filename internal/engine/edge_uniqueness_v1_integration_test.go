// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"log/slog"
	"reflect"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// dawgs v1.0 changed two rules about which edges a pattern may match:
//
//   - Relationship uniqueness spans every relationship of one MATCH clause:
//     its comma-separated patterns, connected or not, and two
//     variable-length steps, which v0.x let share an edge. v0.x enforces it
//     only within one comma-separated pattern, and never between two
//     variable-length steps. Separate MATCH clauses, an OPTIONAL MATCH and
//     the clauses after a WITH stay independent under both.
//   - An undirected step between two variables matches a self-loop x->x
//     once, as (x, x). v0.x requires the two ends to differ.
//
// Each case below is served and must equal PostgreSQL's answer, under
// whichever dialect the build links; the expected rows were read from
// PostgreSQL under dawgs v0.9.3 and v1.0.2.

// edgeUniquenessNode and edgeUniquenessEdge describe a fixture graph: a
// node's kinds and name, and an edge between two of the nodes by index.
type edgeUniquenessNode struct {
	name  string
	kinds []string
}

type edgeUniquenessEdge struct {
	from, to int
	kind     string
}

// openEdgeUniquenessGraph loads nodes and edges into a wiped PostgreSQL graph
// and builds an engine over it, logging into the fixture's buffer so
// servedAndPostgres can count the served line.
func openEdgeUniquenessGraph(t *testing.T, ctx context.Context, nodes []edgeUniquenessNode, edges []edgeUniquenessEdge) depthCapFixture {
	t.Helper()

	dsn := graphtest.PGAvailable(t)
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	f := depthCapFixture{pg: pgDriver, logs: &lockedBuffer{}}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, n := range nodes {
			var kinds graph.Kinds
			for _, k := range n.kinds {
				kinds = append(kinds, graph.StringKind(k))
			}
			created, err := tx.CreateNode(graph.NewProperties().Set("name", n.name), kinds...)
			if err != nil {
				return err
			}
			f.ids = append(f.ids, created.ID)
		}
		for _, e := range edges {
			if _, err := tx.CreateRelationshipByIDs(f.ids[e.from], f.ids[e.to], graph.StringKind(e.kind), graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	f.eng = New(pgDriver, pool, Config{
		Enabled: true,
		Dialect: graphtest.TestDialect(),
		Log:     slog.New(slog.NewTextHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	t.Cleanup(func() { stopEngineAndCloseWritePool(f.eng) })
	if err := f.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return f
}

// edgeUniquenessCase is one query and the rows, sorted and without the keys
// line, it must return under each dialect.
type edgeUniquenessCase struct {
	query      string
	legacy, v1 []string
}

func (f depthCapFixture) assertEdgeUniquenessCases(t *testing.T, ctx context.Context, cases []edgeUniquenessCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			rows := f.servedAndPostgres(t, ctx, tc.query, true)
			want := byDialect(tc.legacy, tc.v1)
			if want == nil {
				want = []string{}
			}
			if got := rows[1:]; !reflect.DeepEqual(got, want) {
				t.Fatalf("rows = %v, want %v", got, want)
			}
		})
	}
}

// TestUndirectedSelfLoopFollowsTheDialect: over edges x->x and x->y, an
// undirected step returns (x, x) once under V1 and never under Legacy. A
// closing undirected step between two variables bound to the same node is
// the same rule, and within one MATCH clause it also meets the uniqueness
// rule: its only candidate edges are the ones the first pattern used.
func TestUndirectedSelfLoopFollowsTheDialect(t *testing.T) {
	ctx := context.Background()
	f := openEdgeUniquenessGraph(t, ctx,
		[]edgeUniquenessNode{{"x", []string{"User"}}, {"y", []string{"User"}}},
		[]edgeUniquenessEdge{{0, 0, "MemberOf"}, {0, 1, "MemberOf"}})

	f.assertEdgeUniquenessCases(t, ctx, []edgeUniquenessCase{
		{
			query:  `MATCH (n:User)-[:MemberOf]-(g:User) RETURN n.name, g.name`,
			legacy: []string{"string:x|string:y|", "string:y|string:x|"},
			v1:     []string{"string:x|string:x|", "string:x|string:y|", "string:y|string:x|"},
		},
		{
			query:  `MATCH (a:User)-[:MemberOf]->(b:User) MATCH (a)-[:MemberOf]-(b) RETURN a.name, b.name`,
			legacy: []string{"string:x|string:y|"},
			v1:     []string{"string:x|string:x|", "string:x|string:y|"},
		},
		{
			query:  `MATCH (a:User)-[:MemberOf]->(b:User), (a)-[:MemberOf]-(b) RETURN a.name, b.name`,
			legacy: []string{"string:x|string:y|"},
			v1:     nil,
		},
	})
}

// TestEdgeUniquenessAcrossPatternsFollowsTheDialect: one node x labelled A and
// C with a single edge x->b. Two comma-separated patterns of one MATCH clause
// may both use that edge under Legacy and may not under V1, whether they
// share a variable or not. In separate clauses -- two MATCH clauses, an
// OPTIONAL MATCH, a MATCH after a WITH -- both dialects let them.
func TestEdgeUniquenessAcrossPatternsFollowsTheDialect(t *testing.T) {
	ctx := context.Background()
	f := openEdgeUniquenessGraph(t, ctx,
		[]edgeUniquenessNode{{"x", []string{"A", "C"}}, {"b", nil}},
		[]edgeUniquenessEdge{{0, 1, "E"}})

	f.assertEdgeUniquenessCases(t, ctx, []edgeUniquenessCase{
		{
			query:  `MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(b) RETURN a, b, c`,
			legacy: []string{"node:x|node:b|node:x|"},
			v1:     nil,
		},
		{
			query:  `MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(d) RETURN a, b, c, d`,
			legacy: []string{"node:x|node:b|node:x|node:b|"},
			v1:     nil,
		},
		{
			query:  `MATCH (a:A)-[:E]->(b) MATCH (c:C)-[:E]->(b) RETURN a, b, c`,
			legacy: []string{"node:x|node:b|node:x|"},
			v1:     []string{"node:x|node:b|node:x|"},
		},
		{
			query:  `MATCH (a:A)-[:E]->(b) OPTIONAL MATCH (c:C)-[:E]->(b) RETURN a, b, c`,
			legacy: []string{"node:x|node:b|node:x|"},
			v1:     []string{"node:x|node:b|node:x|"},
		},
		{
			query:  `MATCH (a:A)-[:E]->(b) MATCH (c:C)-[:E]->(d) RETURN a, b, c, d`,
			legacy: []string{"node:x|node:b|node:x|node:b|"},
			v1:     []string{"node:x|node:b|node:x|node:b|"},
		},
		{
			query:  `MATCH (a:A)-[:E]->(b) WITH a MATCH (c:C)-[:E]->(d) RETURN a, c, d`,
			legacy: []string{"node:x|node:x|node:b|"},
			v1:     []string{"node:x|node:x|node:b|"},
		},
	})
}

// TestEdgeUniquenessBetweenVariableLengthStepsFollowsTheDialect: over a->b,
// b->c and c->b, two variable-length steps may share an edge under Legacy and
// may not under V1. From a there are 4 such trail pairs under Legacy and 3
// under V1; from every node, 12 and 5. Written as two patterns of one clause
// the rule is the same, and as two MATCH clauses it never applies.
func TestEdgeUniquenessBetweenVariableLengthStepsFollowsTheDialect(t *testing.T) {
	ctx := context.Background()
	f := openEdgeUniquenessGraph(t, ctx,
		[]edgeUniquenessNode{{"a", []string{"User"}}, {"b", nil}, {"c", nil}},
		[]edgeUniquenessEdge{{0, 1, "E"}, {1, 2, "E"}, {2, 1, "E"}})

	f.assertEdgeUniquenessCases(t, ctx, []edgeUniquenessCase{
		{
			query:  `MATCH (a:User)-[:E*1..2]->(y)-[:E*1..2]->(z) RETURN count(*)`,
			legacy: []string{"int64:4|"},
			v1:     []string{"int64:3|"},
		},
		{
			query:  `MATCH (a)-[:E*1..2]->(y)-[:E*1..2]->(z) RETURN count(*)`,
			legacy: []string{"int64:12|"},
			v1:     []string{"int64:5|"},
		},
		{
			query:  `MATCH (a:User)-[:E*1..2]->(y), (y)-[:E*1..2]->(z) RETURN count(*)`,
			legacy: []string{"int64:4|"},
			v1:     []string{"int64:3|"},
		},
		{
			query:  `MATCH (a:User)-[:E*1..2]->(y) MATCH (y)-[:E*1..2]->(z) RETURN count(*)`,
			legacy: []string{"int64:4|"},
			v1:     []string{"int64:4|"},
		},
	})
}
