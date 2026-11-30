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
			if limit := int64(endpointCacheBytes) + 8<<20; total > limit {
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
	entry := int64(1000*bytesPerNodeID + 1 + endpointCacheEntryOverhead)
	c := newEndpointCache(3 * entry)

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
