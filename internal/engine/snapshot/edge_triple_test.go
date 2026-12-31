// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"math/rand"
	"slices"
	"testing"
)

// TestEdgeIDsOfTripleMatchesAScan compares EdgeIDsOfTriple with a scan of
// every edge record, on random views whose segments add, replace and remove
// edges and nodes, and name nodes the view does not know.
func TestEdgeIDsOfTripleMatchesAScan(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	const nodes, kinds = 8, 3
	for round := 0; round < 300; round++ {
		b := NewBuilder(1)
		b.SetKinds(map[KindID]string{1: "K1", 2: "K2", 3: "K3"})
		for id := uint64(1); id <= nodes; id++ {
			if err := b.AddNode(id, []KindID{1}, []byte(`{}`)); err != nil {
				t.Fatalf("AddNode: %v", err)
			}
		}
		edge := func() (start, end uint64, kind KindID) {
			// Node nodes+1 is added by some segments, and unknown otherwise.
			return uint64(1 + rng.Intn(nodes+1)), uint64(1 + rng.Intn(nodes+1)), KindID(1 + rng.Intn(kinds))
		}
		next := uint64(100)
		for i := 0; i < 60; i++ {
			if start, end, kind := edge(); start <= nodes && end <= nodes {
				b.AddEdge(next, start, end, kind)
				next++
			}
		}
		snap, err := b.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		view := NewView(snap)
		for segments := rng.Intn(4); segments > 0; segments-- {
			var sb SegmentBuilder
			if rng.Intn(2) == 0 {
				if err := sb.AddNodeState(nodes+1, []KindID{1}, []byte(`{}`)); err != nil {
					t.Fatalf("AddNodeState: %v", err)
				}
			}
			for i := 0; i < 20; i++ {
				start, end, kind := edge()
				sb.AddEdgeState(next, start, end, kind)
				next++
				sb.TombstoneEdge(100 + uint64(rng.Intn(int(next-100))))
			}
			view = view.WithSegment(sb.Build())
		}

		want := make(map[edgeIdentity][]uint64)
		decided := make(map[uint64]bool)
		stack := view.Segments()
		for i := len(stack) - 1; i >= 0; i-- {
			stack[i].IterEdges(func(id uint64, st EdgeSegState) bool {
				if !decided[id] && !st.Tombstoned {
					triple := edgeIdentity{st.StartID, st.EndID, st.Kind}
					want[triple] = append(want[triple], id)
				}
				decided[id] = true
				return true
			})
		}
		for n := 0; n < snap.NodeCount(); n++ {
			for i := snap.OutOffsets[n]; i < snap.OutOffsets[n+1]; i++ {
				if id := snap.OutEdgeIDs[i]; !decided[id] {
					triple := edgeIdentity{snap.GraphIDs[n], snap.GraphIDs[snap.OutTargets[i]], snap.OutKinds[i]}
					want[triple] = append(want[triple], id)
				}
			}
		}
		for start := uint64(1); start <= nodes+2; start++ {
			for end := uint64(1); end <= nodes+2; end++ {
				for kind := KindID(1); kind <= kinds+1; kind++ {
					got := view.EdgeIDsOfTriple(start, end, kind)
					slices.Sort(got)
					expected := want[edgeIdentity{start, end, kind}]
					slices.Sort(expected)
					if !slices.Equal(got, expected) {
						t.Fatalf("round %d: EdgeIDsOfTriple(%d, %d, %d) = %v, want %v", round, start, end, kind, got, expected)
					}
				}
			}
		}
	}
}
