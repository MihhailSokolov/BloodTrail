// SPDX-License-Identifier: Apache-2.0
package traverse

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// levelsQuery is q with everything set that sends a ModeOne query past
// strategies A and B to strategy D (strategyLevels): budgets of one, which
// neither a pair count nor a side of two or more fits, and a work limit,
// without which D is never tried.
func levelsQuery(q Query) Query {
	q.Mode = ModeOne
	q.PairBudget = 1
	q.SideBudget = 1
	if q.WorkLimit == 0 {
		q.WorkLimit = math.MaxInt64 / 2
	}
	return q
}

// runLevels runs q, which must be dispatched to strategy D, and returns its
// paths and error; it fails the test if the search reports any other
// strategy.
func runLevels(t *testing.T, s *snapshot.View, q Query) ([]Path, error) {
	t.Helper()
	paths, report, err := AllShortestPathsReported(s, q)
	if report.Strategy != StrategyLevels {
		t.Fatalf("strategy %q, want %q", report.Strategy, StrategyLevels)
	}
	return paths, err
}

type levelPair struct{ root, terminal snapshot.NodeID }

// referencePairs is the answer a per-pair search gives, computed the slow
// way: one reverse BFS per terminal over the view's own overlay-aware
// InEdges, the shortest distance of every (root, terminal) pair whose root is
// not the terminal itself, up to maxDepth hops.
func referencePairs(s *snapshot.View, roots, terminals Endpoint, kinds *snapshot.KindMask, maxDepth int) map[levelPair]int {
	out := map[levelPair]int{}
	terminals.Iterate(s, func(t snapshot.NodeID) bool {
		dist := map[snapshot.NodeID]int{t: 0}
		frontier := []snapshot.NodeID{t}
		for d := 1; d <= maxDepth && len(frontier) > 0; d++ {
			var next []snapshot.NodeID
			for _, u := range frontier {
				s.InEdges(u, func(w snapshot.NodeID, k snapshot.KindID, _ uint64) bool {
					if kinds != nil && !kinds.Has(k) {
						return true
					}
					if _, seen := dist[w]; !seen {
						dist[w] = d
						next = append(next, w)
					}
					return true
				})
			}
			frontier = next
		}
		for r, d := range dist {
			if r != t && s.Alive(r) && roots.Has(r) {
				out[levelPair{r, t}] = d
			}
		}
		return true
	})
	return out
}

// hasEdge reports whether the view holds an edge u->w of kind k, through the
// overlay-aware OutEdges.
func hasEdge(s *snapshot.View, u, w snapshot.NodeID, k snapshot.KindID) bool {
	found := false
	s.OutEdges(u, func(target snapshot.NodeID, kind snapshot.KindID, _ uint64) bool {
		if target == w && kind == k {
			found = true
			return false
		}
		return true
	})
	return found
}

// checkLevelsAnswer checks got against the reference under the per-pair
// contract: one path per pair, each a real path of allowed kinds whose length
// is its pair's shortest distance; and, when limit cuts the answer, exactly
// limit rows holding every pair shorter than the depth the cut falls in --
// the part of the answer dawgs v0.x fixes when it pushes the LIMIT into its
// level-by-level harness.
func checkLevelsAnswer(t *testing.T, s *snapshot.View, got []Path, ref map[levelPair]int, kinds *snapshot.KindMask, limit int) {
	t.Helper()
	seen := map[levelPair]bool{}
	for _, p := range got {
		if len(p.Nodes) < 2 || len(p.Kinds) != len(p.Nodes)-1 {
			t.Fatalf("malformed path %+v", p)
		}
		pair := levelPair{p.Nodes[0], p.Nodes[len(p.Nodes)-1]}
		want, ok := ref[pair]
		if !ok {
			t.Fatalf("path %+v is for a pair the reference does not connect", p)
		}
		if seen[pair] {
			t.Fatalf("pair %v returned twice", pair)
		}
		seen[pair] = true
		if hops := len(p.Kinds); hops != want {
			t.Fatalf("path %+v has %d hops, the pair's shortest is %d", p, hops, want)
		}
		for i, k := range p.Kinds {
			if kinds != nil && !kinds.Has(k) {
				t.Fatalf("path %+v uses kind %d outside the mask", p, k)
			}
			if !hasEdge(s, p.Nodes[i], p.Nodes[i+1], k) {
				t.Fatalf("path %+v: no edge %d -[%d]-> %d", p, p.Nodes[i], k, p.Nodes[i+1])
			}
		}
	}

	if limit <= 0 || limit >= len(ref) {
		if len(got) != len(ref) {
			t.Fatalf("got %d pairs, the reference has %d", len(got), len(ref))
		}
		return
	}
	if len(got) != limit {
		t.Fatalf("got %d paths under LIMIT %d, want exactly %d (the reference has %d pairs)", len(got), limit, limit, len(ref))
	}
	depths := make([]int, 0, len(ref))
	for _, d := range ref {
		depths = append(depths, d)
	}
	sort.Ints(depths)
	cut := depths[limit-1]
	for pair, d := range ref {
		if d < cut && !seen[pair] {
			t.Fatalf("pair %v at depth %d is missing although the cut falls at depth %d", pair, d, cut)
		}
	}
	for pair := range seen {
		if ref[pair] > cut {
			t.Fatalf("pair %v at depth %d is past the cut at depth %d", pair, ref[pair], cut)
		}
	}
}

// randomEndpoint picks a random endpoint over n nodes: unconstrained, an id
// list, or a bitset, of about frac of the nodes.
func randomEndpoint(rng *rand.Rand, n int, frac float64, allowUnconstrained bool) Endpoint {
	choice := rng.Intn(3)
	if choice == 0 && allowUnconstrained {
		return Endpoint{}
	}
	var ids []snapshot.NodeID
	for i := 0; i < n; i++ {
		if rng.Float64() < frac {
			ids = append(ids, snapshot.NodeID(i))
		}
	}
	if len(ids) < 2 {
		ids = []snapshot.NodeID{0, snapshot.NodeID(n - 1)}
	}
	if choice == 1 {
		return Endpoint{IDs: ids}
	}
	return Endpoint{Bits: bitsOf(n, ids...)}
}

// randomOverlay layers a delta segment over base, a random graph built by
// buildRandomGraph (database ids 0..n-1): new nodes with edges to and from
// the base, extra base-to-base edges, edges of kind 5, which the base never
// holds, tombstoned nodes and tombstoned edges. The overlay is the steady
// state of a live replica, so the strategy's reads must hold over it.
func randomOverlay(t *testing.T, rng *rand.Rand, base *snapshot.View, n, baseEdges int) *snapshot.View {
	t.Helper()
	var sb snapshot.SegmentBuilder
	for k := snapshot.KindID(1); k <= 5; k++ {
		sb.AddKind(k, fmt.Sprintf("K%d", k))
	}
	edgeID := uint64(1_000_000)
	edge := func(a, b uint64) {
		edgeID++
		sb.AddEdgeState(edgeID, a, b, snapshot.KindID(1+rng.Intn(5)))
	}
	added := 2 + rng.Intn(n/8+1)
	for i := 0; i < added; i++ {
		id := uint64(n + i)
		if err := sb.AddNodeState(id, []snapshot.KindID{1}, nil); err != nil {
			t.Fatal(err)
		}
		edge(id, uint64(rng.Intn(n)))
		edge(uint64(rng.Intn(n)), id)
	}
	for i := 0; i < n/3; i++ {
		edge(uint64(rng.Intn(n+added)), uint64(rng.Intn(n+added)))
	}
	for i := 0; i < 1+rng.Intn(4); i++ {
		sb.TombstoneNode(uint64(rng.Intn(n)))
	}
	for i := 0; i < 1+baseEdges/20; i++ {
		sb.TombstoneEdge(uint64(rng.Intn(baseEdges)))
	}
	view := base.WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("random overlay is not an overlay")
	}
	return view
}

// TestStrategyLevelsMatchesTheReference runs strategy D against the slow
// reference on random graphs with self-loops, parallel edges and cycles,
// half of them under a random delta segment, with every endpoint form,
// three depth bounds and a range of LIMITs. A third of the iterations give
// the roots a handful of ids against a large terminal side, so the strategy
// seeds from the roots and walks forward, and those are cut by LIMITs too.
func TestStrategyLevelsMatchesTheReference(t *testing.T) {
	rng := rand.New(rand.NewSource(20261202))
	seededFromRoots := 0
	for iter := 0; iter < 180; iter++ {
		n := 40 + rng.Intn(80)
		edges := n + rng.Intn(3*n)
		s := buildRandomGraph(t, rng, n, edges, 4)
		if iter%2 == 1 {
			s = randomOverlay(t, rng, s, n, edges)
		}
		total := s.NodeCount()
		var kinds *snapshot.KindMask
		switch rng.Intn(3) {
		case 1:
			kinds = randomKindMask(rng, 4)
		case 2:
			kinds = maskOf(s.MaxKindID(), snapshot.KindID(1+rng.Intn(4)), 5)
		}
		roots := randomEndpoint(rng, total, 0.6, true)
		terminals := randomEndpoint(rng, total, 0.25, false)
		if iter%3 == 2 {
			// A few roots against most of the graph: the roots are the
			// smaller constrained side, so the search seeds from them.
			ids := map[snapshot.NodeID]bool{}
			for len(ids) < 2+rng.Intn(4) {
				ids[snapshot.NodeID(rng.Intn(total))] = true
			}
			roots = Endpoint{IDs: sortedIDs(ids)}
			if rng.Intn(2) == 0 {
				terminals = Endpoint{Bits: bitsOf(total, allNodes(total)...)}
			} else {
				terminals = randomEndpoint(rng, total, 0.8, false)
			}
		}
		// The direction allShortestPaths dispatches strategy D in: from
		// the roots when they are the smaller constrained side.
		if !roots.Unconstrained() && (terminals.Unconstrained() || roots.Count(total) <= terminals.Count(total)) {
			seededFromRoots++
		}
		maxDepth := []int{15, 3, math.MaxInt32}[rng.Intn(3)]
		refDepth := maxDepth
		if refDepth > MaxRepresentableDepth {
			refDepth = MaxRepresentableDepth
		}
		ref := referencePairs(s, roots, terminals, kinds, refDepth)

		limits := []int{0, 1, 2, 5, len(ref) - 1, len(ref), len(ref) + 1}
		if len(ref) > 2 {
			limits = append(limits, 1+rng.Intn(len(ref)-1))
		}
		for _, limit := range limits {
			if limit < 0 {
				continue
			}
			name := fmt.Sprintf("iter%d/limit%d", iter, limit)
			q := levelsQuery(Query{Roots: roots, Terminals: terminals, Kinds: kinds, ExcludeSelf: true, MaxDepth: maxDepth, Limit: limit})
			got, err := runLevels(t, s, q)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			checkLevelsAnswer(t, s, got, ref, kinds, limit)
		}
	}
	if seededFromRoots < 50 {
		t.Fatalf("only %d iterations seeded from the roots", seededFromRoots)
	}
}

func sortedIDs(set map[snapshot.NodeID]bool) []snapshot.NodeID {
	ids := make([]snapshot.NodeID, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// TestStrategyLevelsPicksStrategyBsPathForEveryPair: strategy D chooses each
// pair's path with the same enumeration over the same distances as strategy
// B, so wherever both answer in full, they return the same path for every
// pair, tied or not. That keeps every answer the engine serves today
// unchanged by which of the two strategies runs.
func TestStrategyLevelsPicksStrategyBsPathForEveryPair(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < 60; iter++ {
		n := 30 + rng.Intn(60)
		s := buildRandomGraph(t, rng, n, 2*n+rng.Intn(2*n), 3)
		kinds := randomKindMask(rng, 3)
		terminals := randomEndpoint(rng, n, 0.2, false)
		roots := randomEndpoint(rng, n, 0.7, true)
		smallIsRoots := false
		if iter%3 == 0 {
			// Seed from the roots: two ids against every node.
			roots = Endpoint{IDs: []snapshot.NodeID{snapshot.NodeID(rng.Intn(n - 1)), snapshot.NodeID(n - 1)}}
			terminals = Endpoint{Bits: bitsOf(n, allNodes(n)...)}
			smallIsRoots = true
		}

		viaB := Query{Roots: roots, Terminals: terminals, Kinds: kinds, Mode: ModeOne, ExcludeSelf: true, MaxDepth: MaxDepth}
		small := terminals
		if smallIsRoots {
			small = roots
		}
		viaB.SideBudget = small.Count(n)
		viaB.PairBudget = 1
		want, report, err := AllShortestPathsReported(s, viaB)
		if err != nil {
			t.Fatalf("iter %d: strategy B: %v", iter, err)
		}
		if report.Strategy != StrategySmallSide {
			t.Fatalf("iter %d: reference ran strategy %q, want %q", iter, report.Strategy, StrategySmallSide)
		}
		got, err := runLevels(t, s, levelsQuery(Query{Roots: roots, Terminals: terminals, Kinds: kinds, ExcludeSelf: true, MaxDepth: MaxDepth}))
		if err != nil {
			t.Fatalf("iter %d: strategy D: %v", iter, err)
		}
		byPair := func(paths []Path) map[levelPair]string {
			m := map[levelPair]string{}
			for _, p := range paths {
				m[levelPair{p.Nodes[0], p.Nodes[len(p.Nodes)-1]}] = pathKey(p)
			}
			return m
		}
		w, g := byPair(want), byPair(got)
		if len(w) != len(want) || len(g) != len(got) || len(w) != len(g) {
			t.Fatalf("iter %d: B returned %d paths over %d pairs, D %d over %d", iter, len(want), len(w), len(got), len(g))
		}
		for pair, key := range w {
			if g[pair] != key {
				t.Fatalf("iter %d: pair %v: B chose %s, D chose %s", iter, pair, key, g[pair])
			}
		}
	}
}

func allNodes(n int) []snapshot.NodeID {
	ids := make([]snapshot.NodeID, n)
	for i := range ids {
		ids[i] = snapshot.NodeID(i)
	}
	return ids
}

// TestStrategyLevelsDispatch pins when strategy D runs: only for a ModeOne
// query that neither strategy A nor B accepts, that has a work limit, and
// that constrains at least one side. Every other such query still declines.
func TestStrategyLevelsDispatch(t *testing.T) {
	s := buildFixture(t)
	terms := Endpoint{IDs: []snapshot.NodeID{3, 6, 9}}

	if _, err := runLevels(t, s, levelsQuery(Query{Terminals: terms, ExcludeSelf: true, MaxDepth: MaxDepth})); err != nil {
		t.Fatalf("ModeOne with a work limit: %v, want an answer", err)
	}

	// Strategies A and B still come first, and say so.
	for _, tc := range []struct {
		name string
		q    Query
		want Strategy
	}{
		{"pairs", Query{Roots: Endpoint{IDs: []snapshot.NodeID{0}}, Terminals: terms, Mode: ModeOne, MaxDepth: MaxDepth, WorkLimit: 1 << 30}, StrategyPairs},
		{"small side", Query{Terminals: terms, Mode: ModeOne, MaxDepth: MaxDepth, WorkLimit: 1 << 30}, StrategySmallSide},
	} {
		if _, report, err := AllShortestPathsReported(s, tc.q); err != nil || report.Strategy != tc.want {
			t.Fatalf("%s: strategy %q, err %v; want %q", tc.name, report.Strategy, err, tc.want)
		}
	}

	noWork := levelsQuery(Query{Terminals: terms, ExcludeSelf: true, MaxDepth: MaxDepth})
	noWork.WorkLimit = 0
	if _, err := AllShortestPaths(s, noWork); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("no work limit: err = %v, want ErrTooLarge", err)
	}

	for _, mode := range []Mode{ModeAll, ModeAllPerPair} {
		q := levelsQuery(Query{Terminals: terms, ExcludeSelf: true, MaxDepth: MaxDepth})
		q.Mode = mode
		if _, err := AllShortestPaths(s, q); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("mode %d: err = %v, want ErrTooLarge", mode, err)
		}
	}

	if _, err := AllShortestPaths(s, levelsQuery(Query{ExcludeSelf: true, MaxDepth: MaxDepth})); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("both sides unconstrained: err = %v, want ErrTooLarge", err)
	}
}

// TestStrategyLevelsOverlay: the strategy reads adjacency through the view,
// so an edge only a delta segment holds (of a kind only the delta knows) is
// walked, and a node the delta tombstones is neither walked through nor
// returned as an endpoint.
func TestStrategyLevelsOverlay(t *testing.T) {
	const (
		kNode  snapshot.KindID = 1
		kE     snapshot.KindID = 2
		kDelta snapshot.KindID = 3
	)
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{kNode: "N", kE: "E"})
	for i := uint64(1); i <= 8; i++ {
		if err := b.AddNode(i, []snapshot.KindID{kNode}, nil); err != nil {
			t.Fatal(err)
		}
	}
	// 1 -> 2 -> 7 and 3 -> 4 -> 7; 5 -> 8; 6 isolated.
	b.AddEdge(1, 1, 2, kE)
	b.AddEdge(2, 2, 7, kE)
	b.AddEdge(3, 3, 4, kE)
	b.AddEdge(4, 4, 7, kE)
	b.AddEdge(5, 5, 8, kE)
	base, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}

	var sb snapshot.SegmentBuilder
	sb.AddKind(kNode, "N")
	sb.AddKind(kE, "E")
	sb.AddKind(kDelta, "D")
	sb.TombstoneNode(4)                // 3 can no longer reach 7
	sb.AddEdgeState(100, 6, 8, kDelta) // 6 reaches 8 only through the delta
	sb.AddEdgeState(101, 8, 7, kDelta) // and 8 now reaches 7
	view := snapshot.NewView(base).WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("fixture is not an overlay")
	}

	seven, _ := view.Dense(7)
	eight, _ := view.Dense(8)
	terms := Endpoint{IDs: []snapshot.NodeID{seven, eight}}
	if terms.IDs[0] > terms.IDs[1] {
		terms.IDs[0], terms.IDs[1] = terms.IDs[1], terms.IDs[0]
	}
	kinds := maskOf(view.MaxKindID(), kE, kDelta)
	ref := referencePairs(view, Endpoint{}, terms, kinds, MaxDepth)
	got, err := runLevels(t, view, levelsQuery(Query{Terminals: terms, Kinds: kinds, ExcludeSelf: true, MaxDepth: MaxDepth}))
	if err != nil {
		t.Fatal(err)
	}
	checkLevelsAnswer(t, view, got, ref, kinds, 0)

	four, _ := view.Dense(4)
	three, _ := view.Dense(3)
	six, _ := view.Dense(6)
	for _, p := range got {
		for _, node := range p.Nodes {
			if node == four {
				t.Fatalf("path %+v passes through the tombstoned node", p)
			}
		}
		if p.Nodes[0] == three {
			t.Fatalf("path %+v starts at a node whose only route was tombstoned", p)
		}
	}
	if _, ok := ref[levelPair{six, seven}]; !ok {
		t.Fatal("reference lost the delta-only route; fixture is wrong")
	}
}

// TestStrategyLevelsDepthBeyondTheDistanceBuffer: as in the other
// strategies, a search the bound lets run past MaxRepresentableDepth is
// declined unless it ends first. Reaching the LIMIT before that depth ends
// it: those rows are exact whatever lies deeper.
func TestStrategyLevelsDepthBeyondTheDistanceBuffer(t *testing.T) {
	s := chainView(t, 130)
	end, _ := s.Dense(131)
	near, _ := s.Dense(2)
	terms := Endpoint{IDs: []snapshot.NodeID{near, end}}

	q := levelsQuery(Query{Terminals: terms, ExcludeSelf: true, MaxDepth: math.MaxInt32})
	if _, err := runLevels(t, s, q); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("unbounded search past depth 127: err = %v, want ErrTooLarge", err)
	}

	q.Limit = 2
	got, err := runLevels(t, s, q)
	if err != nil {
		t.Fatalf("LIMIT 2, met at depth 1: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d paths, want 2", len(got))
	}

	q = levelsQuery(Query{Terminals: terms, ExcludeSelf: true, MaxDepth: 15})
	got, err = runLevels(t, s, q)
	if err != nil {
		t.Fatalf("bound 15: %v", err)
	}
	checkLevelsAnswer(t, s, got, referencePairs(s, Endpoint{}, terms, nil, 15), nil, 0)
}

// TestStrategyLevelsLimits: the work limit, the memory limit and the
// request's context stop the strategy like any other, with no partial
// answer; and a Limit that is the caller's own budget cut-off (LimitIsCap)
// fails as soon as the pairs found reach it, before their paths are built.
func TestStrategyLevelsLimits(t *testing.T) {
	s := buildRequestContextFixture(t, 40)
	terms := make([]snapshot.NodeID, 0, 40)
	for i := 1; i <= 40; i++ {
		id, _ := s.Dense(uint64(i))
		terms = append(terms, id)
	}
	sort.Slice(terms, func(i, j int) bool { return terms[i] < terms[j] })
	base := Query{Terminals: Endpoint{IDs: terms}, ExcludeSelf: true, MaxDepth: MaxDepth}

	t.Run("work limit", func(t *testing.T) {
		q := levelsQuery(base)
		q.WorkLimit = 10
		paths, _, err := AllShortestPathsCounted(s, q)
		if !errors.Is(err, ErrWorkLimit) || paths != nil {
			t.Fatalf("got %d paths, err %v; want none and ErrWorkLimit", len(paths), err)
		}
	})

	t.Run("memory limit", func(t *testing.T) {
		q := levelsQuery(base)
		q.MemoryLimit = scratchBytes(s.NodeCount()) + 100
		if _, err := runLevels(t, s, q); !errors.Is(err, ErrMemoryLimit) {
			t.Fatalf("err = %v, want ErrMemoryLimit", err)
		}
	})

	t.Run("scratch does not fit", func(t *testing.T) {
		q := levelsQuery(base)
		q.MemoryLimit = 10
		if _, err := runLevels(t, s, q); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("err = %v, want ErrTooLarge", err)
		}
	})

	t.Run("cancelled while running", func(t *testing.T) {
		q := levelsQuery(base)
		q.Ctx = &traverseCancelAfter{Context: context.Background(), live: 3}
		if _, err := runLevels(t, s, q); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	// Seeded from the roots {0, 1}: node 0's one level holds all 40 pairs.
	zero, _ := s.Dense(0)
	one, _ := s.Dense(1)
	hub := Query{Roots: Endpoint{IDs: []snapshot.NodeID{zero, one}}, ExcludeSelf: true, MaxDepth: MaxDepth}

	t.Run("cap reached", func(t *testing.T) {
		q := levelsQuery(hub)
		q.Limit, q.LimitIsCap = 10, true
		paths, work, err := AllShortestPathsCounted(s, q)
		if !errors.Is(err, ErrTooLarge) || paths != nil {
			t.Fatalf("got %d paths, err %v; want none and ErrTooLarge", len(paths), err)
		}
		// The BFS from node 0 (41 units) and one lookup per pair found (40):
		// enumerating the 40 paths would add three units each.
		if work >= 100 {
			t.Fatalf("work %d: the cap should fail before enumerating", work)
		}
	})

	t.Run("cap not reached", func(t *testing.T) {
		q := levelsQuery(hub)
		q.Limit, q.LimitIsCap = 41, true
		paths, err := runLevels(t, s, q)
		if err != nil || len(paths) != 40 {
			t.Fatalf("got %d paths, err %v; want all 40", len(paths), err)
		}
	})
}

// TestStrategyLevelsIsDeterministic: the same query over the same view
// returns the same rows in the same order.
func TestStrategyLevelsIsDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	s := buildRandomGraph(t, rng, 200, 700, 3)
	terms := randomEndpoint(rng, 200, 0.2, false)
	q := levelsQuery(Query{Terminals: terms, ExcludeSelf: true, MaxDepth: MaxDepth, Limit: 37})
	first, err := runLevels(t, s, q)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		again, err := runLevels(t, s, q)
		if err != nil {
			t.Fatal(err)
		}
		if len(again) != len(first) {
			t.Fatalf("run %d: %d paths, first run %d", i, len(again), len(first))
		}
		for j := range first {
			if pathKey(first[j]) != pathKey(again[j]) {
				t.Fatalf("run %d row %d: %s, first run %s", i, j, pathKey(again[j]), pathKey(first[j]))
			}
		}
	}
}
