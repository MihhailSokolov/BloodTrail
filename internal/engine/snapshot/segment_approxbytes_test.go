// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"fmt"
	"runtime"
	"testing"
)

// segmentHeapFactor is how far a segment's estimate may be from the heap it
// was measured to hold, either way. The estimate is made of fixed per-entry
// constants, and Go sizes a map's tables in powers of two, so the same
// constant is above the truth for one entry count and below it for another.
const segmentHeapFactor = 1.6

// collectedUserBag is a property bag of the size a directory collector
// writes for one user.
func collectedUserBag(i int) string {
	return fmt.Sprintf(`{"objectid":"S-1-5-21-1004336348-1177238915-682003330-%[1]d",`+
		`"name":"USER%[1]d@CORP.LOCAL","domain":"CORP.LOCAL",`+
		`"domainsid":"S-1-5-21-1004336348-1177238915-682003330",`+
		`"distinguishedname":"CN=USER%[1]d,CN=USERS,DC=CORP,DC=LOCAL","samaccountname":"user%[1]d",`+
		`"enabled":true,"pwdneverexpires":false,"passwordnotreqd":false,`+
		`"unconstraineddelegation":false,"trustedtoauth":false,"sensitive":false,`+
		`"dontreqpreauth":false,"hasspn":false,"admincount":false,"isaclprotected":false,`+
		`"smartcardrequired":false,"lockedout":false,"passwordexpired":false,`+
		`"usedeskeyonly":false,"logonscriptenabled":false,"pwdlastset":1700000000,`+
		`"lastlogon":1700000000,"lastlogontimestamp":1700000000,"whencreated":1500000000,`+
		`"lastseen":"2026-01-02T10:00:00Z","description":null,"title":null,"email":null,`+
		`"homedirectory":null,"serviceprincipalnames":[],"sidhistory":[]}`, i)
}

// requireEstimateNearHeap fails the test when estimate is more than
// segmentHeapFactor away from held, the heap the same thing was measured to
// retain.
func requireEstimateNearHeap(t *testing.T, estimate uint64, held int64) {
	t.Helper()
	ratio := float64(estimate) / float64(held)
	t.Logf("heap held %d, ApproxBytes %d (%.2fx)", held, estimate, ratio)
	if ratio < 1/segmentHeapFactor || ratio > segmentHeapFactor {
		t.Errorf("ApproxBytes = %d for %d bytes of heap held; want within a factor of %.1f", estimate, held, segmentHeapFactor)
	}
}

// TestSegmentApproxBytesTracksTheHeapASegmentHolds compares ApproxBytes with
// what building the segment actually retains, for the shapes a write
// produces. BLOODTRAIL_COMPACT_BYTES and BLOODTRAIL_MEMORY_LIMIT are both
// compared with sums of this figure.
func TestSegmentApproxBytesTracksTheHeapASegmentHolds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stage func(*testing.T, *SegmentBuilder, int)
	}{
		{"collected users", func(t *testing.T, b *SegmentBuilder, i int) {
			mustAddNodeState(t, b, uint64(i+1), []KindID{1, 2}, collectedUserBag(i))
		}},
		{"nodes with two properties", func(t *testing.T, b *SegmentBuilder, i int) {
			mustAddNodeState(t, b, uint64(i+1), []KindID{1, 2}, fmt.Sprintf(`{"objectid":"S-1-5-21-%d","name":"USER%d"}`, i, i))
		}},
		{"node tombstones", func(_ *testing.T, b *SegmentBuilder, i int) { b.TombstoneNode(uint64(i + 1)) }},
		{"edges", func(_ *testing.T, b *SegmentBuilder, i int) {
			b.AddEdgeState(uint64(i+1), uint64(i), uint64(i+7), 10)
		}},
	} {
		for _, n := range []int{8_000, 13_000} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, n), func(t *testing.T) {
				before := retainedHeap()
				seg := func() *Segment {
					b := &SegmentBuilder{}
					for i := 0; i < n; i++ {
						tc.stage(t, b, i)
					}
					return b.Build()
				}()
				requireEstimateNearHeap(t, seg.ApproxBytes(), retainedHeap()-before)
				runtime.KeepAlive(seg)
			})
		}
	}
}

// TestSegmentApproxBytesTracksTheHeapOfSingleEntityWrites is the same
// comparison at the other end: segments of one entity each, where the struct
// and its maps' smallest tables outweigh the entity itself. A merged segment
// can pin one of these for every entry it holds.
func TestSegmentApproxBytesTracksTheHeapOfSingleEntityWrites(t *testing.T) {
	const n = 1_500
	for _, tc := range []struct {
		name  string
		stage func(*testing.T, *SegmentBuilder, int)
	}{
		{"collected user", func(t *testing.T, b *SegmentBuilder, i int) {
			mustAddNodeState(t, b, uint64(i+1), []KindID{1, 2}, collectedUserBag(i))
		}},
		{"node with two properties", func(t *testing.T, b *SegmentBuilder, i int) {
			mustAddNodeState(t, b, uint64(i+1), []KindID{1, 2}, fmt.Sprintf(`{"objectid":"S-1-5-21-%d","name":"USER%d"}`, i, i))
		}},
		{"node tombstone", func(_ *testing.T, b *SegmentBuilder, i int) { b.TombstoneNode(uint64(i + 1)) }},
		{"edge", func(_ *testing.T, b *SegmentBuilder, i int) { b.AddEdgeState(uint64(i+1), 1, 2, 10) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segs := make([]*Segment, 0, n)
			before := retainedHeap()
			for i := 0; i < n; i++ {
				b := &SegmentBuilder{}
				tc.stage(t, b, i)
				segs = append(segs, b.Build())
			}
			held := retainedHeap() - before
			var estimate uint64
			for _, seg := range segs {
				estimate += seg.ApproxBytes()
			}
			requireEstimateNearHeap(t, estimate, held)
			runtime.KeepAlive(segs)
		})
	}
}

// rewrittenStack returns n segments, each rewriting the same hot nodes and
// adding one node no other segment names.
func rewrittenStack(t *testing.T, n, hot int) []*Segment {
	t.Helper()
	segs := make([]*Segment, 0, n)
	for w := 0; w < n; w++ {
		b := &SegmentBuilder{}
		for i := 0; i < hot; i++ {
			mustAddNodeState(t, b, uint64(i+1), []KindID{1}, collectedUserBag(i))
		}
		mustAddNodeState(t, b, uint64(1_000_000+w), []KindID{1}, `{"objectid":"only-here"}`)
		segs = append(segs, b.Build())
	}
	return segs
}

// TestMergedSegmentApproxBytesCountsWhatItPins: one surviving node state
// keeps the whole segment that wrote it alive, superseded property bags
// included, so a merged segment's estimate has to cover its sources although
// it owns none of their bytes itself.
func TestMergedSegmentApproxBytesCountsWhatItPins(t *testing.T) {
	before := retainedHeap()
	merged := MergeSegments(rewrittenStack(t, 33, 300))
	requireEstimateNearHeap(t, merged.ApproxBytes(), retainedHeap()-before)
	runtime.KeepAlive(merged)
}

// TestMergedSegmentRetainsExactlyItsLiveSources pins which sources a merged
// segment's estimate covers: each segment a surviving node state still reads
// from, once, however many merges lie between them, and no other.
func TestMergedSegmentRetainsExactlyItsLiveSources(t *testing.T) {
	build := func(stage func(*SegmentBuilder)) *Segment {
		b := &SegmentBuilder{}
		stage(b)
		return b.Build()
	}
	node := func(b *SegmentBuilder, ids ...uint64) {
		for _, id := range ids {
			mustAddNodeState(t, b, id, []KindID{1}, fmt.Sprintf(`{"objectid":"n-%d","name":"a value of node %d"}`, id, id))
		}
	}
	first := build(func(b *SegmentBuilder) { node(b, 1, 2, 3) })
	second := build(func(b *SegmentBuilder) { node(b, 2, 3) })
	third := build(func(b *SegmentBuilder) { node(b, 1) })
	tombstones := build(func(b *SegmentBuilder) { b.TombstoneNode(2); b.TombstoneNode(3) })
	edges := build(func(b *SegmentBuilder) { b.AddEdgeState(9, 1, 2, 10) })

	want := func(merged *Segment, sources ...*Segment) {
		t.Helper()
		var retained uint64
		for _, s := range sources {
			retained += s.ApproxBytes()
		}
		if got := merged.ApproxBytes() - computeSegmentApproxBytes(merged); got != retained {
			t.Errorf("retained estimate = %d, want %d (%d live source(s))", got, retained, len(sources))
		}
	}

	oneMerge := MergeSegments([]*Segment{first, second})
	want(oneMerge, first, second)

	// Merged again: its states read from first and second, never from
	// oneMerge itself, and third takes the last node first still held.
	twoMerges := MergeSegments([]*Segment{oneMerge, third})
	want(twoMerges, second, third)

	// A tombstone's record reads nothing but still points at its segment.
	want(MergeSegments([]*Segment{twoMerges, tombstones}), third, tombstones)

	// Edge states are copied whole and point nowhere.
	want(MergeSegments([]*Segment{twoMerges, edges}), second, third)
	want(MergeSegments([]*Segment{edges}))
}

// TestViewApproxBytesCountsPinnedSourcesOnce: a View over a merged stack
// holds the same sources as a View over the stack itself, plus the merged
// segment's own tables, and must be charged for exactly that.
func TestViewApproxBytesCountsPinnedSourcesOnce(t *testing.T) {
	base := approxChainBase(t, 100)
	segs := rewrittenStack(t, 5, 40)
	stack := NewView(base)
	for _, seg := range segs {
		stack = stack.WithSegment(seg)
	}
	merged := MergeSegments(segs)
	collapsed := NewView(base).WithSegment(merged)

	if got, want := collapsed.ApproxBytes()-stack.ApproxBytes(), computeSegmentApproxBytes(merged); got != want {
		t.Errorf("a View over the merged stack is charged %d bytes more than one over the stack; want the merged segment's own %d", got, want)
	}
}
