// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

const (
	depthCapUser     snapshot.KindID = 1
	depthCapMemberOf snapshot.KindID = 2
)

// depthCapKinds is the kind table of the depth-cap fixtures.
var depthCapKinds = map[snapshot.KindID]string{depthCapUser: "User", depthCapMemberOf: "MemberOf"}

// buildDepthCapChain is a MemberOf chain of User nodes named n0 to
// n<nodes-1>, each linked to the next.
func buildDepthCapChain(t *testing.T, nodes int) *snapshot.View {
	t.Helper()
	var (
		specs []execNodeSpec
		edges []execEdgeSpec
	)
	for i := 0; i < nodes; i++ {
		specs = append(specs, execNodeSpec{uint64(i + 1), []snapshot.KindID{depthCapUser}, map[string]any{"name": fmt.Sprintf("n%d", i)}})
		if i > 0 {
			edges = append(edges, execEdgeSpec{uint64(1000 + i), uint64(i), uint64(i + 1), depthCapMemberOf})
		}
	}
	return buildExecSnapshot(t, depthCapKinds, specs, edges)
}

// planUnder plans query under d, failing the test if it is not served.
func planUnder(t *testing.T, snap *snapshot.View, d dialect.Dialect, query string) *Query {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", query, err)
	}
	q, ok := Plan(rq, snap, d)
	if !ok {
		t.Fatalf("Plan(%q, %v): not served", query, d)
	}
	return q
}

// engineBudgets mirrors the budgets the engine serves Cypher with
// (internal/engine's maxCypherRows, maxCypherWork and maxCypherLiveRows).
var engineBudgets = Budgets{MaxRows: 100_000, MaxWork: 1 << 28, MaxLiveRows: 2_000_000}

// TestExpansionDepthCapFollowsTheDialect pins the hop bound an unbounded
// variable-length pattern resolves to: dawgs v0.x's 15 under Legacy, none
// under V1. An explicit upper bound wins under both.
func TestExpansionDepthCapFollowsTheDialect(t *testing.T) {
	snap := buildDepthCapChain(t, 18)

	for _, tc := range []struct {
		d       dialect.Dialect
		query   string
		max     int
		reached int
	}{
		{dialect.Legacy, `MATCH (a:User {name:'n0'})-[:MemberOf*1..]->(b) RETURN b`, 15, 15},
		{dialect.V1, `MATCH (a:User {name:'n0'})-[:MemberOf*1..]->(b) RETURN b`, math.MaxInt32, 17},
		{dialect.Legacy, `MATCH (a:User {name:'n0'})-[:MemberOf*]->(b) RETURN b`, 15, 15},
		{dialect.V1, `MATCH (a:User {name:'n0'})-[:MemberOf*0..]->(b) RETURN b`, math.MaxInt32, 18},
		{dialect.Legacy, `MATCH (a:User {name:'n0'})-[:MemberOf*1..20]->(b) RETURN b`, 20, 17},
		{dialect.V1, `MATCH (a:User {name:'n0'})-[:MemberOf*1..5]->(b) RETURN b`, 5, 5},
	} {
		t.Run(fmt.Sprintf("%v %s", tc.d, tc.query), func(t *testing.T) {
			q := planUnder(t, snap, tc.d, tc.query)
			step := q.Parts[0].Chains[0]
			if step.Range == nil || step.Range.Max != tc.max {
				t.Fatalf("Range = %+v, want Max %d", step.Range, tc.max)
			}
			rs, err := Execute(&Env{Dialect: tc.d, Snap: snap}, q, engineBudgets)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(rs.Rows) != tc.reached {
				t.Fatalf("got %d rows, want %d", len(rs.Rows), tc.reached)
			}
		})
	}
}

// TestShortestPathDepthCapFollowsTheDialect: a shortestPath over the same
// 17-hop chain finds nothing under Legacy, where dawgs v0.x stops at 15 hops,
// and the 17-hop path under V1.
func TestShortestPathDepthCapFollowsTheDialect(t *testing.T) {
	snap := buildDepthCapChain(t, 18)
	const query = `MATCH p = shortestPath((a:User {name:'n0'})-[:MemberOf*1..]->(b:User {name:'n17'})) RETURN p`

	for _, tc := range []struct {
		d    dialect.Dialect
		rows int
	}{{dialect.Legacy, 0}, {dialect.V1, 1}} {
		t.Run(tc.d.String(), func(t *testing.T) {
			rs, err := Execute(&Env{Dialect: tc.d, Snap: snap}, planUnder(t, snap, tc.d, query), engineBudgets)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(rs.Rows) != tc.rows {
				t.Fatalf("got %d rows, want %d", len(rs.Rows), tc.rows)
			}
			if tc.rows == 1 && len(rs.Rows[0][0].Path.Edges) != 17 {
				t.Fatalf("got a %d-hop path, want 17", len(rs.Rows[0][0].Path.Edges))
			}
		})
	}
}

// buildClique is a complete MemberOf digraph over nodes User nodes named c0 to
// c<nodes-1>: an edge from every node to every other one.
func buildClique(t *testing.T, nodes int) *snapshot.View {
	t.Helper()
	b := snapshot.NewBuilder(1)
	b.SetKinds(depthCapKinds)
	for i := 0; i < nodes; i++ {
		if err := b.AddNode(uint64(i+1), []snapshot.KindID{depthCapUser}, []byte(fmt.Sprintf(`{"name":"c%d"}`, i))); err != nil {
			t.Fatalf("AddNode: %v", err)
		}
	}
	id := uint64(nodes + 1)
	for i := 0; i < nodes; i++ {
		for j := 0; j < nodes; j++ {
			if i != j {
				b.AddEdge(id, uint64(i+1), uint64(j+1), depthCapMemberOf)
				id++
			}
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snapshot.NewView(snap)
}

// heapCeiling is how far the heap may grow while an uncapped walk is refused.
// The walk's own state is bounded at a few tens of megabytes (the live-row
// budget at one row per deep frame); the rest is garbage the collector has
// not reached yet.
const heapCeiling = 1 << 30

// cliqueBudgets are engineBudgets with a tenth of the live-row budget: the walk
// below is refused the same way, at a tenth of the depth, which keeps the test
// quick under the race detector. The engine's own
// TestUncappedExpansionOverACliqueDeclinesWithBudget runs it at the engine's
// budgets on a dawgs v1.0 build.
var cliqueBudgets = Budgets{MaxRows: engineBudgets.MaxRows, MaxWork: engineBudgets.MaxWork, MaxLiveRows: engineBudgets.MaxLiveRows / 10}

// TestUncappedTrailWalkStaysWithinBudgets runs `*1..` over a 2,000-node
// clique under V1, from one node and, seeded from the constrained side, to
// one node. With no hop cap the trail walk goes deep, and the work it does
// grows with the depth of every frame, so the budgets must refuse it
// (ErrBudget, which the engine delegates to PostgreSQL) before its stack
// holds more than they allow: the heap must not grow past heapCeiling. The
// walk runs under graphtest.HeapGrowthUnder, so budgets that failed to stop
// it would end in a cancelled context, not an exhausted machine.
func TestUncappedTrailWalkStaysWithinBudgets(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a 4-million-edge clique")
	}
	snap := buildClique(t, 2000)

	for _, query := range []string{
		`MATCH (a:User {name:'c0'})-[:MemberOf*1..]->(b) RETURN count(b)`,
		`MATCH (a)-[:MemberOf*1..]->(b:User {name:'c0'}) RETURN count(a)`,
	} {
		t.Run(query, func(t *testing.T) {
			q := planUnder(t, snap, dialect.V1, query)
			var err error
			peak := graphtest.HeapGrowthUnder(heapCeiling, func(ctx context.Context) {
				_, err = Execute(&Env{Dialect: dialect.V1, Snap: snap, Ctx: ctx}, q, cliqueBudgets)
			})
			if !errors.Is(err, ErrBudget) {
				t.Fatalf("Execute error = %v, want ErrBudget (heap grew %d MiB)", err, peak>>20)
			}
			if peak > heapCeiling {
				t.Fatalf("heap grew %d MiB before the refusal, want at most %d MiB", peak>>20, heapCeiling>>20)
			}
			t.Logf("refused with the heap %d MiB above its start", peak>>20)
		})
	}
}

// TestNonPositiveDepthCapDeclines: a hop bound that is not positive -- the cap
// dialect.Unknown reports, which Plan and Execute already refuse before
// either site is reached -- declines where it is read, rather than reading as
// "no bound" or as traverse's default of 15.
func TestNonPositiveDepthCapDeclines(t *testing.T) {
	snap := buildDepthCapChain(t, 18)

	t.Run("buildStep", func(t *testing.T) {
		for _, tc := range []struct {
			query    string
			depthCap int
			served   bool
		}{
			{`MATCH (a:User {name:'n0'})-[:MemberOf*1..]->(b) RETURN b`, 0, false},
			{`MATCH (a:User {name:'n0'})-[:MemberOf*]->(b) RETURN b`, -1, false},
			{`MATCH p = shortestPath((a:User {name:'n0'})-[:MemberOf*1..]->(b:User {name:'n17'})) RETURN p`, 0, false},
			// A written upper bound does not read the cap.
			{`MATCH (a:User {name:'n0'})-[:MemberOf*1..3]->(b) RETURN b`, 0, true},
		} {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
			if err != nil {
				t.Fatalf("ParseCypher(%q): %v", tc.query, err)
			}
			seq := 0
			reading := rq.SingleQuery.SinglePartQuery.ReadingClauses
			if _, _, ok := planPart(snap, map[string]*regexp.Regexp{}, &seq, nil, nil, nil, nil, nil, reading, tc.depthCap, dialect.Legacy); ok != tc.served {
				t.Errorf("planPart(%q, depthCap %d) ok = %v, want %v", tc.query, tc.depthCap, ok, tc.served)
			}
		}
	})

	t.Run("expandShortestPathComponent", func(t *testing.T) {
		const query = `MATCH p = shortestPath((a:User {name:'n0'})-[:MemberOf*1..]->(b:User {name:'n17'})) RETURN p`

		// The step's own bound is zero.
		q := planUnder(t, snap, dialect.V1, query)
		part := &q.Parts[0]
		step := part.Chains[0]
		zero := *step.Range
		zero.Max = 0
		step.Range = &zero
		if _, err := expandShortestPathComponent(&Env{Dialect: dialect.V1, Snap: snap}, &workMeter{budget: engineBudgets}, part, &step); !errors.Is(err, errUnsupportedStep) {
			t.Errorf("Range.Max 0: err = %v, want errUnsupportedStep", err)
		}

		// No range on the step, and a dialect whose cap is zero.
		step.Range = nil
		if _, err := expandShortestPathComponent(&Env{Dialect: dialect.Unknown, Snap: snap}, &workMeter{budget: engineBudgets}, part, &step); !errors.Is(err, errUnsupportedStep) {
			t.Errorf("no range under dialect.Unknown: err = %v, want errUnsupportedStep", err)
		}

		// The same step with its own bound is served.
		step = part.Chains[0]
		rows, err := expandShortestPathComponent(&Env{Dialect: dialect.V1, Snap: snap}, &workMeter{budget: engineBudgets}, part, &step)
		if err != nil || len(rows) != 1 {
			t.Fatalf("unchanged step: %d rows, err %v; want the one path", len(rows), err)
		}
	})
}
