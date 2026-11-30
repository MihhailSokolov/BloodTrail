// SPDX-License-Identifier: Apache-2.0
package traverse

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// buildStarFixture builds a hub (dense 0) with an edge of kind 1 to each of
// n leaves (dense 1..n).
func buildStarFixture(t *testing.T, n int) *snapshot.View {
	t.Helper()
	b := snapshot.NewBuilder(1)
	for i := 0; i <= n; i++ {
		if err := b.AddNode(uint64(i), []snapshot.KindID{1}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", i, err)
		}
	}
	for i := 1; i <= n; i++ {
		b.AddEdge(uint64(1000+i), 0, uint64(i), 1)
	}
	s, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snapshot.NewView(s)
}

// TestBFSChargesNodesAndSlots pins the unit: one per node a BFS expands plus
// one per adjacency slot it inspects there. Forward from the hub of a star
// of n leaves, that is the hub and its n slots, then n leaves with none:
// 2n+1. Backward from a leaf it is the leaf and its one slot, then the hub
// with none: 3.
func TestBFSChargesNodesAndSlots(t *testing.T) {
	const n = 50
	s := buildStarFixture(t, n)
	sc := newScratch(s.NodeCount())

	work := &searchWork{}
	bfsFrom(s, 0, true, nil, MaxDepth, sc, work)
	if got := work.total(); got != 2*n+1 {
		t.Errorf("forward BFS from the hub charged %d, want %d", got, 2*n+1)
	}

	work = &searchWork{}
	bfsFrom(s, 7, false, nil, MaxDepth, sc, work)
	if got := work.total(); got != 3 {
		t.Errorf("backward BFS from a leaf charged %d, want 3", got)
	}
}

// TestBFSStopsAtTheLevelThatPassesTheLimit: a BFS stops at the end of the
// level whose charge passes the limit, so it never goes on to the next one,
// and reports the limit through err.
func TestBFSStopsAtTheLevelThatPassesTheLimit(t *testing.T) {
	s := chainView(t, 40)
	sc := newScratch(s.NodeCount())

	// Each level of a chain expands one node with one slot: 2 units. A limit
	// of 5 is passed by the third level.
	work := &searchWork{limit: 5}
	deepest := bfsFrom(s, 0, true, nil, MaxDepth, sc, work)
	if deepest != 3 {
		t.Errorf("BFS reached depth %d, want it stopped after level 3", deepest)
	}
	if !errors.Is(work.err(), ErrWorkLimit) {
		t.Errorf("work.err() = %v, want ErrWorkLimit", work.err())
	}
	if got := work.total(); got != 6 {
		t.Errorf("charged %d, want 6 (three levels of 2)", got)
	}
}

// TestWorkLimitIsExactAtTheBoundary: whatever the strategy and mode, a limit
// equal to the work a search reports serves exactly the answer an unlimited
// search gives, and one unit less declines with ErrWorkLimit -- which is
// ErrTooLarge to a caller -- and returns no paths. So the limit refuses only
// work that is really done, and a result found by running past it is never
// returned.
func TestWorkLimitIsExactAtTheBoundary(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	// ids draws n distinct dense ids, ascending as Endpoint.IDs must be.
	ids := func(n, total int) []snapshot.NodeID {
		perm := rng.Perm(total)[:n]
		sort.Ints(perm)
		out := make([]snapshot.NodeID, n)
		for i, p := range perm {
			out[i] = snapshot.NodeID(p)
		}
		return out
	}

	for g := 0; g < 12; g++ {
		const nodes = 60
		s := buildRandomGraph(t, rng, nodes, 180, 3)
		kinds := randomKindMask(rng, 3)
		shapes := map[string]Query{
			"pairs":          {Roots: Endpoint{IDs: ids(4, nodes)}, Terminals: Endpoint{IDs: ids(5, nodes)}},
			"small roots":    {Roots: Endpoint{IDs: ids(3, nodes)}},
			"small terminal": {Terminals: Endpoint{IDs: ids(3, nodes)}},
		}
		for name, shape := range shapes {
			for _, mode := range []Mode{ModeOne, ModeAll, ModeAllPerPair} {
				for _, limit := range []int{0, 3} {
					q := shape
					q.Kinds, q.Mode, q.Limit, q.ExcludeSelf, q.MaxDepth = kinds, mode, limit, true, MaxDepth
					label := fmt.Sprintf("graph %d, %s, mode %d, limit %d", g, name, mode, limit)

					want, work, err := AllShortestPathsCounted(s, q)
					if err != nil {
						t.Fatalf("%s: unlimited: %v", label, err)
					}
					if work <= 0 {
						t.Fatalf("%s: unlimited search reported %d work", label, work)
					}

					q.WorkLimit = work
					got, gotWork, err := AllShortestPathsCounted(s, q)
					if err != nil {
						t.Fatalf("%s: limit %d (the work reported): %v", label, work, err)
					}
					if gotWork != work {
						t.Errorf("%s: limited search reported %d work, unlimited %d", label, gotWork, work)
					}
					if fmt.Sprint(pathKeys(got)) != fmt.Sprint(pathKeys(want)) {
						t.Errorf("%s: limit %d served %v, unlimited %v", label, work, pathKeys(got), pathKeys(want))
					}

					q.WorkLimit = work - 1
					got, _, err = AllShortestPathsCounted(s, q)
					if work > 1 {
						if !errors.Is(err, ErrWorkLimit) || !errors.Is(err, ErrTooLarge) {
							t.Errorf("%s: limit %d: err = %v, want ErrWorkLimit (an ErrTooLarge)", label, work-1, err)
						}
						if got != nil {
							t.Errorf("%s: limit %d: returned %d paths alongside the error", label, work-1, len(got))
						}
					}
				}
			}
		}
	}
}

// pathKeys renders paths in order, for comparing two answers exactly.
func pathKeys(paths []Path) []string {
	out := make([]string, len(paths))
	for i, p := range paths {
		out[i] = pathKey(p)
	}
	return out
}

// buildUnreachablePairsFixture: roots 0..63 all point at hubR, which points
// at k middles, each pointing at one sink; terminals are fed by hubT, which k
// other middles point at, all fed by one source. No root reaches a
// terminal, so every pair's search explores both closures before it can say
// so: about 3k slots a pair.
func buildUnreachablePairsFixture(t *testing.T, k int) (s *snapshot.View, roots, terminals []snapshot.NodeID) {
	t.Helper()
	b := snapshot.NewBuilder(1)
	var next uint64
	node := func() uint64 {
		if err := b.AddNode(next, []snapshot.KindID{1}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", next, err)
		}
		next++
		return next - 1
	}
	var eid uint64
	edge := func(a, c uint64) { eid++; b.AddEdge(eid, a, c, 1) }

	hubR, hubT, sink, src := node(), node(), node(), node()
	for i := 0; i < 64; i++ {
		r := node()
		edge(r, hubR)
		roots = append(roots, snapshot.NodeID(r))
	}
	for i := 0; i < 64; i++ {
		tm := node()
		edge(hubT, tm)
		terminals = append(terminals, snapshot.NodeID(tm))
	}
	for i := 0; i < k; i++ {
		a := node()
		edge(hubR, a)
		edge(a, sink)
		c := node()
		edge(c, hubT)
		edge(src, c)
	}
	built, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snapshot.NewView(built), roots, terminals
}

// TestWorkLimitStopsTheStrategiesEarly: a search past its limit stops at its
// next check instead of finishing the work and declining afterwards.
// Strategy A over 4096 unreachable pairs, and strategy B's parallel BFS
// runs, each stop within a few searches of the limit.
func TestWorkLimitStopsTheStrategiesEarly(t *testing.T) {
	const k = 2000
	s, roots, terminals := buildUnreachablePairsFixture(t, k)
	perPair := int64(3 * k)

	pairs := Query{Roots: Endpoint{IDs: roots}, Terminals: Endpoint{IDs: terminals}, Mode: ModeOne, MaxDepth: MaxDepth}
	_, full, err := AllShortestPathsCounted(s, pairs)
	if err != nil {
		t.Fatalf("strategy A, unlimited: %v", err)
	}
	if full < 4096*perPair {
		t.Fatalf("strategy A, unlimited: %d work, want at least %d -- the fixture is not exercising the pairs", full, 4096*perPair)
	}
	pairs.WorkLimit = 10 * perPair
	_, work, err := AllShortestPathsCounted(s, pairs)
	if !errors.Is(err, ErrWorkLimit) {
		t.Fatalf("strategy A at a limit of ten pairs: err = %v, want ErrWorkLimit", err)
	}
	if work > pairs.WorkLimit+2*perPair {
		t.Errorf("strategy A stopped after %d work, want within a pair's %d of the limit %d (unlimited: %d)",
			work, perPair, pairs.WorkLimit, full)
	}

	// Strategy B: every node is a root, the 16 terminals the small side;
	// each backward BFS from a terminal reaches hubT and its k feeders and
	// their source: about 2k slots.
	smallSide := Query{Terminals: Endpoint{IDs: terminals[:16]}, Mode: ModeOne, MaxDepth: MaxDepth}
	_, full, err = AllShortestPathsCounted(s, smallSide)
	if err != nil {
		t.Fatalf("strategy B, unlimited: %v", err)
	}
	perBFS := int64(2 * k)
	smallSide.WorkLimit = 3 * perBFS
	_, work, err = AllShortestPathsCounted(s, smallSide)
	if !errors.Is(err, ErrWorkLimit) {
		t.Fatalf("strategy B at a limit of three BFS runs: err = %v, want ErrWorkLimit", err)
	}
	if work >= full {
		t.Errorf("strategy B stopped after %d work, the unlimited search %d: it did not stop early", work, full)
	}
}
