// SPDX-License-Identifier: Apache-2.0
package interpret

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/traverse"
)

// levelsFixture is a small BloodHound-shaped graph for the three shipped
// prebuilts that used to decline on large graphs ("Shortest paths to Tier
// Zero / High Value targets", both variants, and "Shortest paths to systems
// trusted for unconstrained delegation"): every node a candidate start, and
// more targets than strategy B's default side budget of 16 -- 24 tier-zero
// groups and 24 unconstrained-delegation computers. Users join groups,
// groups nest (cycles included) and administer computers, so pairs sit at
// several depths, some tied, and tier-zero groups reach one another.
func levelsFixture(t *testing.T) *snapshot.View {
	t.Helper()
	const (
		kUser snapshot.KindID = iota + 1
		kComputer
		kGroup
		kTier0
		kMemberOf
		kAdminTo
		kGenericAll
		kHasSession
	)
	kinds := map[snapshot.KindID]string{
		kUser: "User", kComputer: "Computer", kGroup: "Group", kTier0: "Tag_Tier_Zero",
		kMemberOf: "MemberOf", kAdminTo: "AdminTo", kGenericAll: "GenericAll", kHasSession: "HasSession",
	}
	rng := rand.New(rand.NewSource(1202))
	var nodes []execNodeSpec
	var edges []execEdgeSpec
	id := uint64(1)
	add := func(kinds []snapshot.KindID, props map[string]any) uint64 {
		nodes = append(nodes, execNodeSpec{id: id, kinds: kinds, props: props})
		id++
		return id - 1
	}
	var users, groups, tier0, computers []uint64
	for i := 0; i < 60; i++ {
		users = append(users, add([]snapshot.KindID{kUser}, map[string]any{"name": fmt.Sprintf("U%d", i)}))
	}
	for i := 0; i < 20; i++ {
		groups = append(groups, add([]snapshot.KindID{kGroup}, map[string]any{"name": fmt.Sprintf("G%d", i)}))
	}
	for i := 0; i < 24; i++ {
		tier0 = append(tier0, add([]snapshot.KindID{kGroup, kTier0}, map[string]any{"name": fmt.Sprintf("T%d", i), "system_tags": "admin_tier_0"}))
	}
	for i := 0; i < 34; i++ {
		computers = append(computers, add([]snapshot.KindID{kComputer}, map[string]any{"name": fmt.Sprintf("C%d", i), "unconstraineddelegation": i < 24}))
	}
	// Isolated filler: starts that reach nothing. They make a whole-graph
	// search cost enough that the work budget strategyBudgetOverrides cannot
	// lift strategy B with (16 whole-graph runs) still covers every answer
	// here in full.
	for i := 0; i < 10000; i++ {
		add([]snapshot.KindID{kUser}, nil)
	}
	edge := func(a, b uint64, k snapshot.KindID) {
		edges = append(edges, execEdgeSpec{id: 10000 + uint64(len(edges)), start: a, end: b, kind: k})
	}
	pick := func(set []uint64) uint64 { return set[rng.Intn(len(set))] }
	for _, u := range users {
		edge(u, pick(groups), kMemberOf)
		if rng.Intn(3) == 0 {
			edge(u, pick(groups), kMemberOf)
		}
		if rng.Intn(5) == 0 {
			edge(u, pick(users), kGenericAll)
		}
	}
	for i, g := range groups {
		edge(g, pick(groups), kMemberOf)
		if i%2 == 0 {
			edge(g, pick(tier0), kMemberOf)
		}
		edge(g, pick(computers), kAdminTo)
	}
	for i, t0 := range tier0 {
		if i%3 == 0 {
			edge(t0, pick(tier0), kMemberOf)
		}
		edge(t0, pick(computers), kAdminTo)
	}
	for _, c := range computers {
		edge(c, pick(users), kHasSession)
	}
	return buildExecSnapshot(t, kinds, nodes, edges)
}

var levelsShapes = []struct{ name, query string }{
	{"tier zero, agi", `MATCH p=shortestPath((s)-[:MemberOf|AdminTo|GenericAll|HasSession*1..]->(t)) WHERE COALESCE(t.system_tags, '') CONTAINS 'admin_tier_0' AND s<>t RETURN p`},
	{"tier zero, agt", `MATCH p=shortestPath((s)-[:MemberOf|AdminTo|GenericAll|HasSession*1..]->(t:Tag_Tier_Zero)) WHERE s<>t RETURN p`},
	{"unconstrained delegation", `MATCH p=shortestPath((s)-[:MemberOf|AdminTo|GenericAll|HasSession*1..]->(t:Computer)) WHERE t.unconstraineddelegation = true AND s<>t RETURN p`},
}

func execIn(t *testing.T, d dialect.Dialect, snap *snapshot.View, query string, b Budgets) (*ResultSet, error) {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", query, err)
	}
	q, ok := Plan(rq, snap, d)
	if !ok {
		t.Fatalf("Plan(%q) under %s: not served", query, d)
	}
	return Execute(&Env{Dialect: d, Snap: snap, CaseMapping: CaseMappingUnicode}, q, b)
}

// pairOf returns a path signature's (start, end) database ids and hop count.
func pairOf(snap *snapshot.View, pv *PathVal) (string, int) {
	return fmt.Sprintf("%d->%d", snap.GraphID(pv.Nodes[0]), snap.GraphID(pv.Nodes[len(pv.Nodes)-1])), len(pv.Edges)
}

// TestShortestPathLevelsServeTheTierZeroShapes: with a work budget too tight
// for strategyBudgetOverrides to lift strategy B past its 16 targets, these
// shapes used to decline (ErrBudget). Strategy D now serves them under both
// dialects: the full answer without a LIMIT, and under a LIMIT exactly that
// many rows, every pair shorter than the cut's depth among them, each with
// the very path the generous budget's strategy B gives that pair.
func TestShortestPathLevelsServeTheTierZeroShapes(t *testing.T) {
	snap := levelsFixture(t)
	perRun := int64(snap.NodeCount() + snap.EdgeCount())
	// strategyBudgetOverrides only lifts a budget it can afford more than 16
	// whole-graph runs of; this one affords exactly 16.
	tight := Budgets{MaxRows: 100000, MaxWork: 16 * perRun, MaxLiveRows: 2_000_000}
	if side, _ := strategyBudgetOverrides(&workMeter{budget: tight}, snap); side != 0 {
		t.Fatalf("fixture: the tight budget lifts the side budget to %d", side)
	}

	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, shape := range levelsShapes {
			t.Run(fmt.Sprintf("%s/%s", d, shape.name), func(t *testing.T) {
				full, err := execIn(t, d, snap, shape.query, generousBudget)
				if err != nil {
					t.Fatalf("generous budget (strategy B): %v", err)
				}
				if full.ShortestPathStrategy != traverse.StrategySmallSide {
					t.Fatalf("generous budget ran strategy %q, want %q", full.ShortestPathStrategy, traverse.StrategySmallSide)
				}
				want := map[string]string{}
				depth := map[string]int{}
				var depths []int
				for _, row := range full.Rows {
					pair, hops := pairOf(snap, row[0].Path)
					want[pair], depth[pair] = pathSig(snap, row[0].Path), hops
					depths = append(depths, hops)
				}
				sort.Ints(depths)
				if len(want) < 40 || depths[0] == depths[len(depths)-1] {
					t.Fatalf("fixture: %d pairs at depths %v, want many pairs at several depths", len(want), depths)
				}

				limits := []int{0, 1, 7, len(want) - 1, len(want), len(want) + 1}
				for i := 1; i < len(depths); i++ {
					if depths[i] != depths[i-1] {
						limits = append(limits, i, i+1) // exactly one level, and one past it
					}
				}
				for _, limit := range limits {
					query := shape.query
					if limit > 0 {
						query = fmt.Sprintf("%s LIMIT %d", shape.query, limit)
					}
					rs, err := execIn(t, d, snap, query, tight)
					if err != nil {
						t.Fatalf("LIMIT %d under the tight budget: %v", limit, err)
					}
					if rs.ShortestPathStrategy != traverse.StrategyLevels {
						t.Fatalf("LIMIT %d under the tight budget ran strategy %q, want %q", limit, rs.ShortestPathStrategy, traverse.StrategyLevels)
					}
					wantRows := len(want)
					if limit > 0 && limit < wantRows {
						wantRows = limit
					}
					if len(rs.Rows) != wantRows {
						t.Fatalf("LIMIT %d: %d rows, want %d", limit, len(rs.Rows), wantRows)
					}
					cut := depths[wantRows-1]
					got := map[string]bool{}
					for _, row := range rs.Rows {
						pair, hops := pairOf(snap, row[0].Path)
						if got[pair] {
							t.Fatalf("LIMIT %d: pair %s twice", limit, pair)
						}
						got[pair] = true
						if sig := pathSig(snap, row[0].Path); sig != want[pair] {
							t.Fatalf("LIMIT %d: pair %s got %s, strategy B gives %s", limit, pair, sig, want[pair])
						}
						if hops > cut {
							t.Fatalf("LIMIT %d: pair %s at depth %d is past the cut at %d", limit, pair, hops, cut)
						}
					}
					for pair, hops := range depth {
						if hops < cut && !got[pair] {
							t.Fatalf("LIMIT %d: pair %s at depth %d missing below the cut at %d", limit, pair, hops, cut)
						}
					}
				}
			})
		}
	}
}

// TestShortestPathLevelsDeclineAtTheRowCap: without a LIMIT, an answer
// larger than the live-row budget still declines, and does so on the pairs
// found rather than after building their paths. (The live-row budget is
// large enough for strategy D's one scratch buffer, which its memory limit
// derives from: 976 and 2,071 pairs here.)
func TestShortestPathLevelsDeclineAtTheRowCap(t *testing.T) {
	snap := levelsFixture(t)
	perRun := int64(snap.NodeCount() + snap.EdgeCount())
	capped := Budgets{MaxRows: 100000, MaxWork: 16 * perRun, MaxLiveRows: 500}
	for _, shape := range levelsShapes {
		if _, err := execIn(t, dialect.V1, snap, shape.query, capped); !errors.Is(err, ErrBudget) {
			t.Fatalf("%s: err = %v, want ErrBudget", shape.name, err)
		}
		// A LIMIT the live-row budget covers is served.
		rs, err := execIn(t, dialect.V1, snap, shape.query+" LIMIT 5", capped)
		if err != nil {
			t.Fatalf("%s LIMIT 5: %v", shape.name, err)
		}
		if rs.ShortestPathStrategy != traverse.StrategyLevels {
			t.Fatalf("%s LIMIT 5 ran strategy %q, want %q", shape.name, rs.ShortestPathStrategy, traverse.StrategyLevels)
		}
		if len(rs.Rows) != 5 {
			t.Fatalf("%s LIMIT 5: %d rows, want 5", shape.name, len(rs.Rows))
		}
	}
}

// TestShortestPathLevelsWorkIsCharged: strategy D's search is charged to the
// query's work budget like every other strategy's. On a fixture whose search
// cost is known -- twenty targets, each at the end of its own three-hop
// chain, every node a start -- the query costs at least what strategy D
// reports for that search run on its own (traverse.AllShortestPathsReported
// with the same endpoints), which is several times the rows' own charge; and
// a budget one unit short of that search alone declines.
func TestShortestPathLevelsWorkIsCharged(t *testing.T) {
	const (
		kTarget snapshot.KindID = 1
		kE      snapshot.KindID = 2
		targets                 = 20
		hops                    = 3
	)
	var nodes []execNodeSpec
	var edges []execEdgeSpec
	id := uint64(1)
	for i := 0; i < targets; i++ {
		target := id
		nodes = append(nodes, execNodeSpec{id: target, kinds: []snapshot.KindID{kTarget}})
		id++
		next := target
		for h := 0; h < hops; h++ {
			nodes = append(nodes, execNodeSpec{id: id})
			edges = append(edges, execEdgeSpec{id: 100000 + id, start: id, end: next, kind: kE})
			next = id
			id++
		}
	}
	// Filler, so the budget of sixteen whole-graph searches below covers
	// the whole query.
	for i := 0; i < 2000; i++ {
		nodes = append(nodes, execNodeSpec{id: id})
		id++
	}
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{kTarget: "Target", kE: "E"}, nodes, edges)
	const query = `MATCH p = shortestPath((s)-[:E*1..]->(t:Target)) WHERE s<>t RETURN p`

	tid, _ := snap.Kinds().ID("Target")
	eid, _ := snap.Kinds().ID("E")
	mask := snapshot.NewKindMask(snap.MaxKindID())
	mask.Set(eid)
	_, alone, err := traverse.AllShortestPathsReported(snap, traverse.Query{
		Terminals:   traverse.Endpoint{Bits: snap.NodesOfKind(tid)},
		Kinds:       mask,
		Mode:        traverse.ModeOne,
		ExcludeSelf: true,
		MaxDepth:    traverse.MaxDepth,
		PairBudget:  1,
		SideBudget:  1,
		WorkLimit:   1 << 30,
	})
	if err != nil || alone.Strategy != traverse.StrategyLevels {
		t.Fatalf("the search on its own: strategy %q, err %v", alone.Strategy, err)
	}
	rows := int64(targets * hops)
	if alone.Work < 4*rows {
		t.Fatalf("fixture: the search costs %d, want several times the %d rows", alone.Work, rows)
	}

	// Sixteen whole-graph searches' worth: strategyBudgetOverrides lifts
	// nothing, so neither strategy A nor B takes the query.
	perRun := int64(snap.NodeCount() + snap.EdgeCount())
	meter := &workMeter{budget: Budgets{MaxRows: 100000, MaxWork: 16 * perRun, MaxLiveRows: 2_000_000}}
	rs, err := runQuery(&Env{Dialect: dialect.Legacy, Snap: snap}, planQuery(t, snap, query), meter)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(rs.Rows)) != rows {
		t.Fatalf("%d rows, want %d", len(rs.Rows), rows)
	}
	if meter.ShortestPathStrategy() != traverse.StrategyLevels {
		t.Fatalf("strategy %q, want %q", meter.ShortestPathStrategy(), traverse.StrategyLevels)
	}
	if meter.work < alone.Work+rows {
		t.Fatalf("the query was charged %d, less than its search (%d) plus its %d rows", meter.work, alone.Work, rows)
	}

	if _, err := execIn(t, dialect.Legacy, snap, query, Budgets{MaxRows: 100000, MaxWork: alone.Work - 1, MaxLiveRows: 2_000_000}); !errors.Is(err, ErrBudget) {
		t.Fatalf("a budget one short of the search alone: err = %v, want ErrBudget", err)
	}
}
