// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"math/rand"
	"runtime"
	"sync"
	"testing"
)

// memoWideFixture builds n nodes with a "wide" relationship kind carried by
// every node but the last (node i -> node i+1, kind 1), plus `extra` rare
// kinds 10..10+extra-1, each carried by exactly one edge. A relationship
// alternation naming the wide kind and any two rare ones therefore has an
// endpoint union of about n ids, and every pair of rare kinds is a DIFFERENT
// alternation: the shape a client cycling through `[:MemberOf|K_i|K_j]` with
// a fresh (K_i, K_j) per query produces.
func memoWideFixture(t *testing.T, n, extra int) *Snapshot {
	t.Helper()
	b := NewBuilder(1)
	kinds := map[KindID]string{1: "Wide", 2: "Base"}
	for k := 0; k < extra; k++ {
		kinds[KindID(10+k)] = "Rare"
	}
	b.SetKinds(kinds)
	for i := 0; i < n; i++ {
		if err := b.AddNode(uint64(i+1), []KindID{2}, nil); err != nil {
			t.Fatal(err)
		}
	}
	var eid uint64
	for i := 1; i < n; i++ {
		eid++
		b.AddEdge(eid, uint64(i), uint64(i+1), 1)
	}
	for k := 0; k < extra; k++ {
		eid++
		b.AddEdge(eid, uint64(k+1), uint64(n), KindID(10+k))
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func retainedHeap() int64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return int64(ms.HeapAlloc)
}

// alternations lists every [Wide|Rare_i|Rare_j] kind set, i < j.
func alternations(extra int) [][]KindID {
	var out [][]KindID
	for i := 0; i < extra; i++ {
		for j := i + 1; j < extra; j++ {
			out = append(out, []KindID{1, KindID(10 + i), KindID(10 + j)})
		}
	}
	return out
}

// TestEdgeKindEndpointMemoRetainsABoundedTotal pins the endpoint-union memo's
// memory to a fixed total, however many distinct relationship alternations
// are asked about.
//
// Each alternation's union is memoized because the planner and the router
// ask for it several times per query. A memo that never evicts turns that
// into a resource-cap defeat: any user allowed to run Cypher can name a fresh
// alternation per query, and each one pinned an endpoint slice about the size
// of the graph's node count -- tens of megabytes on a large graph -- until
// the base snapshot was replaced, which on an idle deployment is never. A
// few hundred queries were enough to exhaust the process's memory.
//
// Run on a base-only View and on an overlay, whose merged results are
// memoized too. Phase one fills the memo past its bound; phase two must then
// hold retained memory flat, and the total must stay within the bound.
func TestEdgeKindEndpointMemoRetainsABoundedTotal(t *testing.T) {
	const (
		n     = 50_000
		extra = 40 // 780 distinct alternations, each a union of ~n ids
	)
	alts := alternations(extra)
	phaseOne := alts[:400]
	phaseTwo := alts[400:]

	for _, tc := range []struct {
		name    string
		overlay bool
	}{
		{"base", false},
		{"overlay", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := memoWideFixture(t, n, extra)
			v := NewView(snap)
			if tc.overlay {
				// One delta edge of the wide kind gives every alternation a
				// delta half, so every one is merged and memoized per View.
				var sb SegmentBuilder
				sb.AddEdgeState(1<<40, 1, 3, 1)
				v = v.WithSegment(sb.Build())
			}
			// Build the edge-kind index and the overlay projections before
			// measuring, so only the memo is left to grow.
			snap.Warm()
			v.Warm()
			if _, ok := v.EdgeKindEndpoints([]KindID{1}, true); !ok {
				t.Fatal("not answered")
			}

			ask := func(sets [][]KindID) {
				for _, kinds := range sets {
					ids, ok := v.EdgeKindEndpoints(kinds, true)
					if !ok {
						t.Fatalf("%v: not answered", kinds)
					}
					// Every node but the last has an outgoing Wide edge.
					if len(ids) != n-1 {
						t.Fatalf("%v: %d endpoints, want %d", kinds, len(ids), n-1)
					}
				}
			}

			start := retainedHeap()
			ask(phaseOne)
			mid := retainedHeap()
			ask(phaseTwo)
			end := retainedHeap()

			total, flat := end-start, end-mid
			t.Logf("%d alternations over %d nodes: retained %.1f MiB in all, %.1f MiB during the last %d",
				len(alts), n, float64(total)/(1<<20), float64(flat)/(1<<20), len(phaseTwo))
			if limit := endpointCacheBytes(n) + 8<<20; total > limit {
				t.Errorf("the endpoint memo retained %d bytes after %d distinct alternations; want at most %d",
					total, len(alts), limit)
			}
			if flat > 8<<20 {
				t.Errorf("retained memory grew by %d bytes over %d alternations asked after the memo was full; want it flat",
					flat, len(phaseTwo))
			}
			runtime.KeepAlive(v)
		})
	}
}

// TestUnionSortedIDs checks both union strategies -- the bitset over a dense
// id range and the k-way merge for a sparse one -- against a brute-force
// union: the result must be ascending and duplicate-free, because its callers
// binary-search it, and must hold exactly the ids of the inputs.
func TestUnionSortedIDs(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 2000; trial++ {
		universe := 1 + rng.Intn(5000)
		lists := make([][]NodeID, rng.Intn(8))
		want := map[NodeID]bool{}
		for i := range lists {
			// Sparse lists in some trials, dense ones in others, so both
			// strategies run.
			density := []float64{0.001, 0.01, 0.3, 0.9}[rng.Intn(4)]
			for id := 0; id < universe; id++ {
				if rng.Float64() < density {
					lists[i] = append(lists[i], NodeID(id))
					want[NodeID(id)] = true
				}
			}
		}
		got := unionSortedIDs(lists)
		for i := 1; i < len(got); i++ {
			if got[i] <= got[i-1] {
				t.Fatalf("trial %d: result not strictly ascending at %d: %v", trial, i, got)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("trial %d: %d ids, want %d", trial, len(got), len(want))
		}
		for _, id := range got {
			if !want[id] {
				t.Fatalf("trial %d: %d is in no input", trial, id)
			}
		}
		if len(want) == 0 && got != nil {
			t.Fatalf("trial %d: empty union returned %v, want nil", trial, got)
		}
	}
}

// TestEndpointCacheEvictsLeastRecentlyUsed pins the memo's bookkeeping: what
// it charges never exceeds its bound, the least recently used entry goes
// first, a set too large for the bound is handed back unstored, and a second
// put of a key returns the slice the first one stored.
func TestEndpointCacheEvictsLeastRecentlyUsed(t *testing.T) {
	ids := func(n int) []NodeID {
		out := make([]NodeID, n)
		for i := range out {
			out[i] = NodeID(i)
		}
		return out
	}
	key := func(s string) endpointCacheKey { return endpointCacheKey{set: s} }
	entry := endpointCacheCost(1000, 1)
	c := newEndpointCache(6 * entry) // three entries per half; only base keys here

	a, b, d := ids(1000), ids(1000), ids(1000)
	c.put(key("a"), a)
	c.put(key("b"), b)
	c.put(key("c"), ids(1000))
	if got := c.retained(); got != 3*entry {
		t.Fatalf("retained %d, want %d", got, 3*entry)
	}
	// Touch a, so b is now the least recently used.
	if _, ok := c.get(key("a")); !ok {
		t.Fatal("a missing")
	}
	c.put(key("d"), d)
	if _, ok := c.get(key("b")); ok {
		t.Error("b survived; it was the least recently used")
	}
	for _, k := range []string{"a", "c", "d"} {
		if _, ok := c.get(key(k)); !ok {
			t.Errorf("%s was evicted", k)
		}
	}
	if got := c.retained(); got > 3*entry {
		t.Fatalf("retained %d, past the bound %d", got, 3*entry)
	}

	if got := c.put(key("a"), ids(1000)); &got[0] != &a[0] {
		t.Error("a second put of a key did not return the stored slice")
	}

	huge := ids(4000)
	if got := c.put(key("huge"), huge); len(got) != len(huge) {
		t.Fatalf("an oversized set came back with %d ids", len(got))
	}
	if _, ok := c.get(key("huge")); ok {
		t.Error("a set larger than the whole bound was stored")
	}

	// Spare capacity is not retained: the stored copy is exact.
	slack := make([]NodeID, 10, 1000)
	if got := c.put(key("slack"), slack); cap(got) != len(got) {
		t.Errorf("stored a slice with capacity %d for %d ids", cap(got), len(got))
	}
}

// bruteEndpoints is EdgeKindEndpoints' answer computed the slow way: every
// node with an edge of an admitted kind on the requested side, walked
// through the View's own adjacency.
func bruteEndpoints(v *View, kinds []KindID, outgoing bool) map[NodeID]bool {
	admit := map[KindID]bool{}
	for _, k := range kinds {
		admit[k] = true
	}
	out := map[NodeID]bool{}
	for n := 0; n < v.NodeCount(); n++ {
		walk := v.OutEdges
		if !outgoing {
			walk = v.InEdges
		}
		walk(NodeID(n), func(_ NodeID, k KindID, _ uint64) bool {
			if admit[k] {
				out[NodeID(n)] = true
				return false
			}
			return true
		})
	}
	return out
}

// TestEdgeKindEndpointsStayCorrectUnderEviction runs random alternations,
// repeated and reordered, against a memo small enough to evict constantly:
// every answer must stay ascending and duplicate-free, equal the brute-force
// set on a base-only View, and contain it on an overlay (where the result is
// a documented superset).
func TestEdgeKindEndpointsStayCorrectUnderEviction(t *testing.T) {
	for seed := int64(0); seed < 30; seed++ {
		rng := rand.New(rand.NewSource(seed))
		const nodes, kinds = 120, 6
		b := NewBuilder(1)
		b.SetKinds(map[KindID]string{1: "N", 10: "K0", 11: "K1", 12: "K2", 13: "K3", 14: "K4", 15: "K5"})
		for i := 0; i < nodes; i++ {
			if err := b.AddNode(uint64(i+1), []KindID{1}, nil); err != nil {
				t.Fatal(err)
			}
		}
		for e := 0; e < 300; e++ {
			b.AddEdge(uint64(e+1), uint64(rng.Intn(nodes)+1), uint64(rng.Intn(nodes)+1), KindID(10+rng.Intn(kinds)))
		}
		snap, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		snap.ensureEdgeKindIndex().unions = newEndpointCache(2000)

		var sb SegmentBuilder
		for e := 0; e < 20; e++ {
			// Some delta edges reach delta-only nodes, which get virtual ids.
			end := uint64(rng.Intn(nodes+5) + 1)
			if end > nodes {
				if err := sb.AddNodeState(end, []KindID{1}, nil); err != nil {
					t.Fatal(err)
				}
			}
			sb.AddEdgeState(uint64(1000+e), uint64(rng.Intn(nodes)+1), end, KindID(10+rng.Intn(kinds)))
		}
		for e := 0; e < 5; e++ {
			sb.TombstoneEdge(uint64(rng.Intn(300) + 1))
		}
		views := []*View{NewView(snap), NewView(snap).WithSegment(sb.Build())}

		for q := 0; q < 200; q++ {
			v := views[rng.Intn(2)]
			set := make([]KindID, 1+rng.Intn(4))
			for i := range set {
				set[i] = KindID(10 + rng.Intn(kinds))
			}
			outgoing := rng.Intn(2) == 0
			got, ok := v.EdgeKindEndpoints(set, outgoing)
			if !ok {
				t.Fatalf("seed %d: %v not answered", seed, set)
			}
			for i := 1; i < len(got); i++ {
				if got[i] <= got[i-1] {
					t.Fatalf("seed %d: %v outgoing=%v: not strictly ascending: %v", seed, set, outgoing, got)
				}
			}
			gotSet := map[NodeID]bool{}
			for _, id := range got {
				gotSet[id] = true
			}
			want := bruteEndpoints(v, set, outgoing)
			for id := range want {
				if !gotSet[id] {
					t.Fatalf("seed %d: %v outgoing=%v overlay=%v: missing endpoint %d", seed, set, outgoing, v.Overlay(), id)
				}
			}
			if !v.Overlay() && len(gotSet) != len(want) {
				t.Fatalf("seed %d: %v outgoing=%v: %d endpoints, want exactly %d", seed, set, outgoing, len(gotSet), len(want))
			}
			if n := snap.ensureEdgeKindIndex().unions.retained(); n > 2000 {
				t.Fatalf("seed %d: memo retains %d bytes, past its bound", seed, n)
			}
		}
	}
}

// TestEdgeKindEndpointsConcurrentEviction drives many readers through a
// memo small enough that they evict each other's entries constantly, on a
// base-only View and two overlays sharing its base. Run with -race.
func TestEdgeKindEndpointsConcurrentEviction(t *testing.T) {
	snap := memoWideFixture(t, 2000, 12)
	snap.ensureEdgeKindIndex().unions = newEndpointCache(40_000)
	base := NewView(snap)
	var sb1, sb2 SegmentBuilder
	sb1.AddEdgeState(1<<40, 2000, 1, 1)
	sb2.AddEdgeState(1<<41, 1, 2000, 10)
	views := []*View{base, base.WithSegment(sb1.Build()), base.WithSegment(sb2.Build())}
	alts := alternations(12)

	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for q := 0; q < 300; q++ {
				v := views[(g+q)%len(views)]
				kinds := alts[(g*7+q)%len(alts)]
				ids, ok := v.EdgeKindEndpoints(kinds, q%2 == 0)
				if !ok {
					t.Errorf("%v: not answered", kinds)
					return
				}
				for i := 1; i < len(ids); i++ {
					if ids[i] <= ids[i-1] {
						t.Errorf("%v: not strictly ascending", kinds)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	if n := snap.ensureEdgeKindIndex().unions.retained(); n > 40_000 {
		t.Fatalf("memo retains %d bytes, past its bound", n)
	}
}

// dropEntry removes key's entry from c, as an eviction would.
func dropEntry(c *endpointCache, key endpointCacheKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return false
	}
	h := &c.halves[key.half()]
	h.order.Remove(el)
	h.used -= el.Value.(*endpointCacheEntry).bytes
	delete(c.entries, key)
	return true
}

func hasEntry(c *endpointCache, key endpointCacheKey) bool {
	_, ok := peekEntry(c, key)
	return ok
}

// peekEntry returns key's memoized set without marking it used.
func peekEntry(c *endpointCache, key endpointCacheKey) ([]NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	return el.Value.(*endpointCacheEntry).ids, true
}

// TestEdgeKindEndpointsViewHitSkipsTheBaseUnion: on an overlay, the answer
// is the View's merged set, so a query whose merged set is memoized must be
// answered from it alone. Fetching the base union first -- as this once did
// -- refreshed it in the memo on every call and rebuilt it whenever it had
// been evicted, so each wide alternation kept two near-full-size entries
// resident (the base union and the merged copy) per direction, and the
// shipped prebuilt alternations no longer fitted at all on a large graph.
func TestEdgeKindEndpointsViewHitSkipsTheBaseUnion(t *testing.T) {
	snap := memoWideFixture(t, 2000, 4)
	var sb SegmentBuilder
	sb.AddEdgeState(1<<40, 2000, 1, 1) // a delta Wide edge: every Wide alternation has a delta half
	v := NewView(snap).WithSegment(sb.Build())
	kinds := []KindID{1, 10, 11}

	first, ok := v.EdgeKindEndpoints(kinds, true)
	if !ok {
		t.Fatal("not answered")
	}
	cache := snap.ensureEdgeKindIndex().unions
	set := unionKey(kindSet(kinds), true)
	baseKey := endpointCacheKey{set: set}
	viewKey := endpointCacheKey{view: v.id, set: set}
	if !hasEntry(cache, viewKey) {
		t.Fatal("the merged set was not memoized for the View")
	}
	if !dropEntry(cache, baseKey) {
		t.Fatal("the base union was not memoized")
	}

	again, ok := v.EdgeKindEndpoints(kinds, true)
	if !ok || len(again) != len(first) {
		t.Fatalf("second answer has %d ids, ok=%v; first had %d", len(again), ok, len(first))
	}
	if hasEntry(cache, baseKey) {
		t.Error("a View-keyed hit rebuilt the base union; it must be answered from the View's entry alone")
	}

	// A View that misses still builds from the base union, and memoizes it.
	v2 := NewView(snap).WithSegment(sb.Build())
	if got, ok := v2.EdgeKindEndpoints(kinds, true); !ok || len(got) != len(first) {
		t.Fatalf("a fresh View answered %d ids, ok=%v; want %d", len(got), ok, len(first))
	}
	if !hasEntry(cache, baseKey) {
		t.Error("a View miss did not memoize the base union it merged from")
	}
}

// TestEndpointCacheViewEntriesNeverEvictBaseUnions pins the split between the
// memo's two halves. Every write publishes a new View, whose first query per
// alternation adds a merged entry; in one shared LRU those entries made room
// by evicting the base unions -- older than the previous View's entries,
// since a View hit no longer touches them -- so every write rebuilt every
// base union. View entries must only ever evict View entries.
func TestEndpointCacheViewEntriesNeverEvictBaseUnions(t *testing.T) {
	ids := make([]NodeID, 1000)
	entry := endpointCacheCost(len(ids), 1)
	c := newEndpointCache(6 * entry)
	for _, s := range []string{"a", "b", "c"} {
		c.put(endpointCacheKey{set: s}, ids)
	}
	for view := uint64(1); view <= 20; view++ {
		for _, s := range []string{"a", "b"} {
			c.put(endpointCacheKey{view: view, set: s}, ids)
		}
	}
	for _, s := range []string{"a", "b", "c"} {
		if !hasEntry(c, endpointCacheKey{set: s}) {
			t.Errorf("base union %q was evicted by View entries", s)
		}
	}
	// The newest View's entries are the ones kept; the oldest went first.
	if !hasEntry(c, endpointCacheKey{view: 20, set: "a"}) || !hasEntry(c, endpointCacheKey{view: 20, set: "b"}) {
		t.Error("the newest View's entries were evicted")
	}
	if hasEntry(c, endpointCacheKey{view: 1, set: "a"}) {
		t.Error("the oldest View's entry survived while newer ones were added")
	}
	if got := c.retained(); got > 6*entry {
		t.Errorf("retained %d, past the bound %d", got, 6*entry)
	}
}

// TestEndpointCacheBytesKeepsThePrebuiltAlternationsResident checks the
// memo's sizing at the benchmark graph's scale: each half must hold the four
// unions the shipped prebuilt queries repeat -- the 67-kind AD and 42-kind
// Azure pathfinding lists, out and in -- even if every one of them spanned
// every node. A fixed 64 MiB held three.
func TestEndpointCacheBytesKeepsThePrebuiltAlternationsResident(t *testing.T) {
	const n = 4_760_000
	adKey := 1 + 67*len(":32767") // the longest a 67-kind key can be
	half := endpointCacheBytes(n) / 2
	if need := 4 * endpointCacheCost(n, adKey); need > half {
		t.Errorf("four full-size prebuilt unions need %d bytes; each half of the memo holds %d", need, half)
	}
	if fixed := int64(64 << 20); 4*endpointCacheCost(n, adKey) <= fixed {
		t.Fatal("the fixture no longer exercises the large-graph case")
	}
	if got := endpointCacheBytes(1000); got != endpointCacheMinBytes {
		t.Errorf("a small graph's memo is %d bytes, want the %d floor", got, int64(endpointCacheMinBytes))
	}
	t.Logf("at %d nodes the memo is bounded at %.0f MiB (%.0f MiB per half)", n, float64(endpointCacheBytes(n))/(1<<20), float64(half)/(1<<20))
}

// TestEdgeKindEndpointsPrebuiltWorkingSetSurvivesWrites runs the steady state
// of a live deployment at a scale where the memo is sized by the graph: two
// wide alternations (standing in for the AD and Azure pathfinding lists)
// whose unions span every node, each asked in both directions, while writes
// keep publishing new Views. The base unions must be built once and stay,
// and each View must keep its own four merged sets, however many Views come
// and go -- a rebuild per write, or per query, is the latency regression
// this sizing exists to rule out.
func TestEdgeKindEndpointsPrebuiltWorkingSetSurvivesWrites(t *testing.T) {
	const n = 100_000
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "Fwd", 2: "Back", 3: "Base", 10: "R1", 11: "R2"})
	for i := 0; i < n; i++ {
		if err := b.AddNode(uint64(i+1), []KindID{3}, nil); err != nil {
			t.Fatal(err)
		}
	}
	var eid uint64
	for i := 1; i <= n; i++ {
		next := uint64(i%n + 1)
		eid++
		b.AddEdge(eid, uint64(i), next, 1)
		eid++
		b.AddEdge(eid, next, uint64(i), 2)
	}
	b.AddEdge(eid+1, 1, 2, 10)
	b.AddEdge(eid+2, 2, 1, 11)
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	// The memo as endpointCacheBytes sizes it for a graph past the floor.
	cache := newEndpointCache(endpointCacheFullUnions * endpointCacheCost(n, endpointCacheKeyAllowance))
	snap.ensureEdgeKindIndex().unions = cache

	alts := [][]KindID{{1, 10}, {2, 11}}
	baseKeys := func() []endpointCacheKey {
		var keys []endpointCacheKey
		for _, a := range alts {
			for _, out := range []bool{true, false} {
				keys = append(keys, endpointCacheKey{set: unionKey(kindSet(a), out)})
			}
		}
		return keys
	}()

	v := NewView(snap)
	var firstBase [][]NodeID
	for write := 0; write < 6; write++ {
		var sb SegmentBuilder
		sb.AddEdgeState(uint64(1<<40+write), 3, 5, 1)
		sb.AddEdgeState(uint64(1<<41+write), 5, 3, 2)
		v = v.WithSegment(sb.Build())
		for q := 0; q < 5; q++ {
			for _, a := range alts {
				for _, out := range []bool{true, false} {
					if ids, ok := v.EdgeKindEndpoints(a, out); !ok || len(ids) != n {
						t.Fatalf("write %d: %v out=%v answered %d ids, ok=%v; want %d", write, a, out, len(ids), ok, n)
					}
				}
			}
		}
		for i, key := range baseKeys {
			ids, ok := peekEntry(cache, key)
			if !ok {
				t.Fatalf("after write %d the base union %q was evicted", write, key.set)
			}
			if write == 0 {
				firstBase = append(firstBase, ids)
			} else if &ids[0] != &firstBase[i][0] {
				t.Fatalf("after write %d the base union %q was rebuilt", write, key.set)
			}
			if !hasEntry(cache, endpointCacheKey{view: v.id, set: key.set}) {
				t.Fatalf("after write %d the current View's merged %q is not memoized", write, key.set)
			}
		}
	}
}
