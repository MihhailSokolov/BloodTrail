// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
)

// rareKindBase builds n nodes, the first special of which carry three kinds
// each: three of their own with distinct set, the same three otherwise. Every
// other node carries kind 1. The two graphs hold exactly the same number of
// kind labels, so what differs between them is the cost of a kind.
func rareKindBase(t *testing.T, n, special int, distinct bool) *Snapshot {
	t.Helper()
	b := NewBuilder(1)
	for i := 0; i < n; i++ {
		kinds := []KindID{1}
		switch {
		case i < special && distinct:
			kinds = []KindID{KindID(10 + 3*i), KindID(11 + 3*i), KindID(12 + 3*i)}
		case i < special:
			kinds = []KindID{2, 3, 4}
		}
		if err := b.AddNode(uint64(i+1), kinds, nil); err != nil {
			t.Fatal(err)
		}
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestRareNodeKindsCostTheirMembers: a node kind costs memory in proportion
// to the nodes carrying it, not to the graph. Every kind once had a bitset
// as wide as the graph, so a few thousand nodes naming kinds of their own --
// one OpenGraph upload -- multiplied the replica: 9,000 such kinds on a
// million nodes took 1.1 GB per base, two bases at a time while a compaction
// ran, and again for every kind a query asked an overlay about.
//
// The bitsets' allocations are measured as well as what they leave behind:
// building them full width and shrinking them afterwards would need the same
// memory for a moment.
func TestRareNodeKindsCostTheirMembers(t *testing.T) {
	const n, special = 200_000, 2_000
	const kinds = 3 * special
	// A generous figure for one kind with a single member. Full width would
	// be n/8 = 25,000 bytes.
	const perKind = 400

	measure := func(distinct bool) (s *Snapshot, retained int64, allocated uint64) {
		s = rareKindBase(t, n, special, distinct)
		s.kindBitmaps = nil
		before := retainedHeap()
		var start, end runtime.MemStats
		runtime.ReadMemStats(&start)
		finalizeDerived(s)
		runtime.ReadMemStats(&end)
		return s, retainedHeap() - before, end.TotalAlloc - start.TotalAlloc
	}
	shared, sharedKept, sharedAlloc := measure(false)
	own, ownKept, ownAlloc := measure(true)
	t.Logf("%d nodes, %d kinds of one node each: %d bytes kept and %d allocated, against %d and %d with 3 kinds for the same nodes",
		n, kinds, ownKept, ownAlloc, sharedKept, sharedAlloc)
	if got := ownKept - sharedKept; got > kinds*perKind {
		t.Errorf("%d kinds of one node each keep %d bytes, want at most %d each", kinds, got, perKind)
	}
	if got := int64(ownAlloc) - int64(sharedAlloc); got > kinds*perKind {
		t.Errorf("building %d kinds of one node each allocates %d bytes, want at most %d each", kinds, got, perKind)
	}

	// The estimate the memory limit is checked against follows.
	estimate := int64(own.ApproxBytes()) - int64(shared.ApproxBytes())
	if estimate < 0 || estimate > kinds*perKind {
		t.Errorf("ApproxBytes charges %d bytes for %d kinds of one node each, want at most %d each", estimate, kinds, perKind)
	}
	if actual := ownKept - sharedKept; estimate*2 < actual || estimate > 2*actual {
		t.Errorf("ApproxBytes charges %d bytes for the kinds, which keep %d; want within a factor of two", estimate, actual)
	}
	runtime.KeepAlive(shared)

	// An overlay memoizes a set of its own per kind asked about.
	var sb SegmentBuilder
	if err := sb.AddNodeState(n+1, []KindID{1}, nil); err != nil {
		t.Fatal(err)
	}
	v := NewView(own).WithSegment(sb.Build())
	v.Warm()
	before := retainedHeap()
	chargedBefore := v.ApproxBytes()
	for k := 0; k < kinds; k++ {
		if got := v.NodesOfKind(KindID(10 + k)).Count(); got != 1 {
			t.Fatalf("kind %d: %d members, want 1", 10+k, got)
		}
	}
	grown := retainedHeap() - before
	charged := int64(v.ApproxBytes() - chargedBefore)
	t.Logf("%d of them asked on an overlay: %d bytes kept, %d charged", kinds, grown, charged)
	if grown > kinds*perKind {
		t.Errorf("asking an overlay about %d rare kinds keeps %d bytes, want at most %d each", kinds, grown, perKind)
	}
	if charged*2 < grown || charged > 2*grown {
		t.Errorf("View.ApproxBytes charges %d bytes for kind sets that keep %d; want within a factor of two", charged, grown)
	}
	runtime.KeepAlive(v)
}

// kindSetGraph is a graph in which each kind k of sizes is carried by
// sizes[k] randomly chosen nodes of n. A node repeats a kind now and then:
// kind_ids is a plain array, and nothing keeps PostgreSQL from holding one
// twice.
func kindSetGraph(r *rand.Rand, n int, sizes map[KindID]int) [][]KindID {
	kinds := make([][]KindID, n)
	for k, size := range sizes {
		for _, i := range r.Perm(n)[:size] {
			kinds[i] = append(kinds[i], k)
			if r.Intn(4) == 0 {
				kinds[i] = append(kinds[i], k)
			}
		}
	}
	return kinds
}

// checkKindSets compares NodesOfKind with the members want lists for every
// kind, through every operation a caller has.
func checkKindSets(t *testing.T, what string, v *View, want map[KindID][]NodeID) {
	t.Helper()
	for k, members := range want {
		bm := v.NodesOfKind(k)
		if bm.Count() != len(members) {
			t.Fatalf("%s: kind %d: Count() = %d, want %d", what, k, bm.Count(), len(members))
		}
		var got []NodeID
		bm.Iterate(func(id NodeID) bool { got = append(got, id); return true })
		if !slices.Equal(got, members) {
			t.Fatalf("%s: kind %d: Iterate yields %v, want %v", what, k, got, members)
		}
		in := make(map[NodeID]bool, len(members))
		for _, id := range members {
			in[id] = true
		}
		for i := 0; i < v.NodeCount()+200; i++ {
			if bm.Has(NodeID(i)) != in[NodeID(i)] {
				t.Fatalf("%s: kind %d: Has(%d) = %v, want %v", what, k, i, !in[NodeID(i)], in[NodeID(i)])
			}
		}
		if bm.Has(^NodeID(0)) {
			t.Fatalf("%s: kind %d: the largest node id is reported as a member", what, k)
		}
		visited := 0
		bm.Iterate(func(NodeID) bool { visited++; return visited < 2 })
		if visited != min(2, len(members)) {
			t.Fatalf("%s: kind %d: Iterate visited %d nodes after being told to stop at 2", what, k, visited)
		}
	}
}

// membersOf lists every kind's members, ascending, given each dense node's
// kinds. Kinds asked about and absent stay in the result, empty.
func membersOf(nodes [][]KindID, asked []KindID) map[KindID][]NodeID {
	want := make(map[KindID][]NodeID)
	for _, k := range asked {
		want[k] = nil
	}
	for i, kinds := range nodes {
		for _, k := range kinds {
			if m := want[k]; len(m) == 0 || m[len(m)-1] != NodeID(i) {
				want[k] = append(m, NodeID(i))
			}
		}
	}
	return want
}

// TestKindSetsAgreeInBothForms: how a kind's set is stored depends on how
// many nodes carry it, and nothing a caller can ask may show which form
// answered. The sizes sit on either side of the boundary between the two,
// and the kinds are asked of a base, of the same base reloaded from a file,
// of an overlay that moves kinds across the boundary, and of its fold.
func TestKindSetsAgreeInBothForms(t *testing.T) {
	const n = 64 * 40
	edge := n / 128 // the most members a sparse set has
	sizes := map[KindID]int{
		1: n, 2: n / 2, 3: edge + 1, 4: edge, 5: edge - 1, 6: 3, 7: 1, 32767: 1,
	}
	const absent, deltaOnly = KindID(8), KindID(9)
	asked := []KindID{absent, deltaOnly}
	for k := range sizes {
		asked = append(asked, k)
	}

	for seed := int64(0); seed < 5; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			nodes := kindSetGraph(r, n, sizes)
			b := NewBuilder(1)
			// Database ids leave gaps, so a delta can add nodes between
			// existing ones.
			dbID := func(i int) uint64 { return uint64(10 * (i + 1)) }
			for i, kinds := range nodes {
				if err := b.AddNode(dbID(i), kinds, nil); err != nil {
					t.Fatal(err)
				}
			}
			base, err := b.Build()
			if err != nil {
				t.Fatal(err)
			}
			if base.NodesOfKind(3).words == nil || base.NodesOfKind(4).words != nil {
				t.Fatalf("kinds of %d and %d members are not on either side of the boundary between the forms", edge+1, edge)
			}
			checkKindSets(t, "base", NewView(base), membersOf(nodes, asked))

			path := filepath.Join(t.TempDir(), "snapshot")
			base.WatermarkLineage = Lineage{1}
			if err := WriteSnapshotFile(path, base, Stamp{Watermark: 1}); err != nil {
				t.Fatal(err)
			}
			reloaded, _, err := ReadSnapshotFile(path)
			if err != nil {
				t.Fatal(err)
			}
			checkKindSets(t, "reloaded", NewView(reloaded), membersOf(nodes, asked))

			// The delta deletes nodes, strips and adds kinds, and adds nodes
			// whose database ids fall among the base's.
			type state struct {
				id    uint64
				kinds []KindID
			}
			var sb SegmentBuilder
			after := slices.Clone(nodes)
			dead := make([]bool, n)
			for _, i := range r.Perm(n)[:n/4] {
				if r.Intn(3) == 0 {
					sb.TombstoneNode(dbID(i))
					after[i], dead[i] = nil, true
					continue
				}
				kinds := []KindID{asked[r.Intn(len(asked))]}
				if kinds[0] == absent {
					kinds = nil
				}
				if err := sb.AddNodeState(dbID(i), kinds, nil); err != nil {
					t.Fatal(err)
				}
				after[i] = kinds
			}
			var added []state
			for _, i := range r.Perm(n)[:20] {
				st := state{id: dbID(i) + 5, kinds: []KindID{deltaOnly, 7, 1}[:1+r.Intn(3)]}
				if err := sb.AddNodeState(st.id, st.kinds, nil); err != nil {
					t.Fatal(err)
				}
				added = append(added, st)
			}
			// Added nodes take the dense ids after the base's, in database-id
			// order.
			slices.SortFunc(added, func(a, b state) int { return int(a.id) - int(b.id) })
			for _, st := range added {
				after = append(after, st.kinds)
			}
			seg := sb.Build()
			checkKindSets(t, "overlay", NewView(base).WithSegment(seg), membersOf(after, asked))

			folded, err := Fold(base, []*Segment{seg})
			if err != nil {
				t.Fatal(err)
			}
			var live []state
			for i := range nodes {
				if !dead[i] {
					live = append(live, state{id: dbID(i), kinds: after[i]})
				}
			}
			live = append(live, added...)
			slices.SortFunc(live, func(a, b state) int { return int(a.id) - int(b.id) })
			final := make([][]KindID, len(live))
			for i, st := range live {
				final[i] = st.kinds
			}
			checkKindSets(t, "folded", NewView(folded), membersOf(final, asked))
		})
	}
}

// TestKindSetsServeConcurrentReaders: both forms of a kind's set are read
// from many queries at once, and an overlay builds its own on first use.
func TestKindSetsServeConcurrentReaders(t *testing.T) {
	const n = 64 * 40
	r := rand.New(rand.NewSource(1))
	nodes := kindSetGraph(r, n, map[KindID]int{1: n, 2: 3, 3: 1})
	b := NewBuilder(1)
	for i, kinds := range nodes {
		if err := b.AddNode(uint64(i+1), kinds, nil); err != nil {
			t.Fatal(err)
		}
	}
	base, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	var sb SegmentBuilder
	if err := sb.AddNodeState(n+1, []KindID{2, 4}, nil); err != nil {
		t.Fatal(err)
	}
	after := append(slices.Clone(nodes), []KindID{2, 4})
	overlay := NewView(base).WithSegment(sb.Build())
	asked := []KindID{1, 2, 3, 4}

	var wg sync.WaitGroup
	errs := make(chan string, 16)
	for g := 0; g < 8; g++ {
		for _, tc := range []struct {
			v     *View
			nodes [][]KindID
		}{{NewView(base), nodes}, {overlay, after}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k, members := range membersOf(tc.nodes, asked) {
					var got []NodeID
					bm := tc.v.NodesOfKind(k)
					bm.Iterate(func(id NodeID) bool { got = append(got, id); return bm.Has(id) })
					if !slices.Equal(got, members) || bm.Count() != len(members) {
						errs <- fmt.Sprintf("kind %d: %d members, want %d", k, bm.Count(), len(members))
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}
