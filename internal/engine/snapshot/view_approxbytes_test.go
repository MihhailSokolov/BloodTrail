// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"runtime"
	"testing"
)

// approxChainBase builds n nodes linked both ways by kind 10 edges: node i
// -> i+1 with edge id i, and i+1 -> i with edge id n+i.
func approxChainBase(t *testing.T, n int) *Snapshot {
	t.Helper()
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "Base", 10: "MemberOf"})
	for i := 0; i < n; i++ {
		if err := b.AddNode(uint64(i+1), []KindID{1}, nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i < n; i++ {
		b.AddEdge(uint64(i), uint64(i), uint64(i+1), 10)
		b.AddEdge(uint64(n+i), uint64(i+1), uint64(i), 10)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

// TestViewApproxBytesCountsTheWarmedOverlay compares what View.ApproxBytes
// charges for an overlay's own projections with what building them actually
// retains. ApproxBytes is the figure BLOODTRAIL_MEMORY_LIMIT is checked
// against on every applied write, right after Warm.
//
// Most of those projections are sized by the BASE, not by the delta: the
// merged adjacency's per-node row arrays (4 bytes per node, each side) and
// the liveness, override, dirty and delta-adjacency bitsets (a bit per node
// each). ApproxBytes counted none of them -- 36 bytes charged against 8.7 MB
// retained for a one-node, one-edge delta over a million nodes -- while
// charging the edge-tombstone set, a bit per BASE edge, at 8 bytes per
// delta edge record.
func TestViewApproxBytesCountsTheWarmedOverlay(t *testing.T) {
	const n = 1_000_000
	snap := approxChainBase(t, n)
	snap.Warm()

	for _, tc := range []struct {
		name  string
		delta func(*SegmentBuilder)
	}{
		{"one node and one edge", func(sb *SegmentBuilder) {
			if err := sb.AddNodeState(1, []KindID{1}, []byte(`{"name":"x"}`)); err != nil {
				t.Fatal(err)
			}
			sb.AddEdgeState(1<<40, 1, 3, 10)
		}},
		{"many base edges tombstoned", func(sb *SegmentBuilder) {
			for i := 1; i < n; i += 10 {
				sb.TombstoneEdge(uint64(i))
			}
		}},
		{"many nodes tombstoned", func(sb *SegmentBuilder) {
			for i := 1; i < n; i += 100 {
				sb.TombstoneNode(uint64(i))
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sb SegmentBuilder
			tc.delta(&sb)
			seg := sb.Build()
			before := retainedHeap()
			v := NewView(snap).WithSegment(seg)
			v.Warm()
			actual := retainedHeap() - before
			charged := int64(v.ApproxBytes()) - int64(snap.ApproxBytes()) - int64(seg.ApproxBytes())
			t.Logf("overlay projections retain %d bytes; ApproxBytes charges %d (%.0f%%)",
				actual, charged, 100*float64(charged)/float64(actual))
			if charged*2 < actual || charged > 2*actual {
				t.Errorf("ApproxBytes charges %d bytes for overlay projections that retain %d; want within a factor of two",
					charged, actual)
			}
			runtime.KeepAlive(v)
		})
	}
}

// TestViewApproxBytesIndependentOfWarm: the estimate must not depend on
// which accessors happened to run first. The engine warms a View before
// checking it against the memory limit on every applied write, but boot's
// replay path checks a View nothing has warmed.
func TestViewApproxBytesIndependentOfWarm(t *testing.T) {
	snap := approxChainBase(t, 10_000)
	build := func() *View {
		var sb SegmentBuilder
		if err := sb.AddNodeState(1, []KindID{1}, []byte(`{"name":"x"}`)); err != nil {
			t.Fatal(err)
		}
		sb.AddEdgeState(1<<40, 1, 3, 10)
		sb.TombstoneEdge(5)
		return NewView(snap).WithSegment(sb.Build())
	}
	cold := build().ApproxBytes()
	warmed := build()
	warmed.Warm()
	if got := warmed.ApproxBytes(); got != cold {
		t.Errorf("ApproxBytes = %d on a warmed View, %d on a cold one", got, cold)
	}
}
