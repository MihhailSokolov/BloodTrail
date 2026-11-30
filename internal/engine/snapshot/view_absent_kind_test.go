// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"runtime"
	"testing"
)

// TestOverlayNodesOfKindDoesNotMemoizeAbsentKinds: on an overlay View,
// NodesOfKind memoizes a merged bitmap per kind, sized to the node count. It
// did so for every kind it was asked about, including kinds no node carries
// -- any name in the kind table, relationship kinds included, is a valid
// label in `MATCH (n:K)` -- so asking for each of the kind table's entries
// pinned one full-width bitmap apiece for the View's lifetime: 131 KB per
// kind at a million nodes, against a table OpenGraph lets grow to 32,767
// kinds. A kind no base node and no live delta node carries now answers with
// a shared empty bitset and memoizes nothing, as the base snapshot already
// does.
func TestOverlayNodesOfKindDoesNotMemoizeAbsentKinds(t *testing.T) {
	const n = 1_000_000
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "User", 10: "MemberOf"})
	for i := 0; i < n; i++ {
		if err := b.AddNode(uint64(i+1), []KindID{1}, nil); err != nil {
			t.Fatal(err)
		}
	}
	b.AddEdge(1, 1, 2, 10)
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	var sb SegmentBuilder
	sb.AddEdgeState(1<<40, 2, 3, 10)
	v := NewView(snap).WithSegment(sb.Build())
	v.Warm()

	before := retainedHeap()
	const absent = 100
	for k := 0; k < absent; k++ {
		bm := v.NodesOfKind(KindID(1000 + k))
		if bm.Count() != 0 {
			t.Fatalf("kind %d: %d members, want none", 1000+k, bm.Count())
		}
		if bm.Has(0) || bm.Has(n-1) {
			t.Fatalf("kind %d: a member is reported", 1000+k)
		}
	}
	grown := retainedHeap() - before

	v.kindBitmapMu.Lock()
	memoized := len(v.kindBitmaps)
	v.kindBitmapMu.Unlock()
	t.Logf("%d absent kinds asked on a %d-node overlay: %d bitmaps memoized, %d bytes retained", absent, n, memoized, grown)
	if memoized != 0 {
		t.Errorf("memoized %d bitmaps for kinds no node carries", memoized)
	}
	if grown > 1<<20 {
		t.Errorf("asking about %d absent kinds retained %d bytes", absent, grown)
	}
	runtime.KeepAlive(v)
}

// TestOverlayNodesOfKindStaysExact pins NodesOfKind's answer for every way a
// kind can be present or absent on an overlay: carried only by the base,
// only by the delta (on a base node or a delta-added one), by base nodes the
// delta rewrote without it, or by nothing at all -- including a kind only a
// TOMBSTONED delta node's earlier write carried.
func TestOverlayNodesOfKindStaysExact(t *testing.T) {
	const (
		kUser    KindID = 1 // base nodes 1..4
		kGroup   KindID = 2 // base node 5 only, which the delta rewrites without it
		kDelta   KindID = 3 // only delta writes carry it
		kTomb    KindID = 4 // carried only by a node a later segment tombstones
		kNowhere KindID = 5
	)
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{kUser: "User", kGroup: "Group", kDelta: "Delta", kTomb: "Tomb", kNowhere: "Nowhere"})
	for i := 1; i <= 4; i++ {
		if err := b.AddNode(uint64(i), []KindID{kUser}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.AddNode(5, []KindID{kGroup}, nil); err != nil {
		t.Fatal(err)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}

	var s1 SegmentBuilder
	mustAddNodeState(t, &s1, 5, []KindID{kUser}, `{}`)         // loses Group
	mustAddNodeState(t, &s1, 2, []KindID{kUser, kDelta}, `{}`) // base node gains Delta
	mustAddNodeState(t, &s1, 100, []KindID{kDelta}, `{}`)      // delta-added, Delta
	mustAddNodeState(t, &s1, 200, []KindID{kTomb}, `{}`)       // delta-added, then tombstoned
	var s2 SegmentBuilder
	s2.TombstoneNode(200)
	v := NewView(snap).WithSegment(s1.Build()).WithSegment(s2.Build())

	dense := func(id uint64) NodeID {
		d, ok := v.Dense(id)
		if !ok {
			t.Fatalf("Dense(%d) missing", id)
		}
		return d
	}
	for _, tc := range []struct {
		kind KindID
		want []uint64
	}{
		{kUser, []uint64{1, 2, 3, 4, 5}},
		{kGroup, nil},
		{kDelta, []uint64{2, 100}},
		{kTomb, nil},
		{kNowhere, nil},
	} {
		bm := v.NodesOfKind(tc.kind)
		if bm.Count() != len(tc.want) {
			t.Errorf("kind %d: %d members, want %d", tc.kind, bm.Count(), len(tc.want))
		}
		for _, id := range tc.want {
			if !bm.Has(dense(id)) {
				t.Errorf("kind %d: node %d missing", tc.kind, id)
			}
		}
		// Asked twice, the answer is the same.
		if again := v.NodesOfKind(tc.kind); again.Count() != bm.Count() {
			t.Errorf("kind %d: second answer has %d members, first %d", tc.kind, again.Count(), bm.Count())
		}
	}
}
