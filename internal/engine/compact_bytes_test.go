// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestCompactBytesBoundsTheDeltaAcrossCollapses: BLOODTRAIL_COMPACT_BYTES
// has to hold over any number of writes, each of them small. Every
// maxSegments+1 writes the segment stack collapses into one merged segment
// that owns no property bytes itself but keeps the segments it was merged
// from alive, so a bound that saw only what a segment owns would start again
// from almost nothing at each collapse and never be reached.
//
// Both ways a delta grows are covered: nodes written once each, whose bags
// are all still current, and the same nodes written over and over, whose
// superseded bags stay in memory because each write also holds one node
// nothing rewrites.
func TestCompactBytesBoundsTheDeltaAcrossCollapses(t *testing.T) {
	const (
		writes       = 200
		compactBytes = 256 * size.Kibibyte
	)
	pad := strings.Repeat("x", 500)
	for _, tc := range []struct {
		name string
		ids  func(write int) []uint64
	}{
		{"nodes written once", func(w int) []uint64 {
			ids := make([]uint64, 5)
			for i := range ids {
				ids[i] = uint64(1_000_000 + w*len(ids) + i)
			}
			return ids
		}},
		{"the same nodes rewritten", func(w int) []uint64 {
			return []uint64{1_000_000, 1_000_001, 1_000_002, 1_000_003, uint64(2_000_000 + w)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			e := New(nil, nil, Config{
				Enabled:        true,
				Dialect:        graphtest.TestDialect(),
				CompactEntries: DefaultCompactEntries, // far above this test's writes
				CompactBytes:   compactBytes,
				Log:            quietCompactTestLogger(),
			})
			t.Cleanup(e.Stop)
			e.snap.Store(buildApplyView(t))

			var largest uint64
			for w := 0; w < writes; w++ {
				var b snapshot.SegmentBuilder
				for _, id := range tc.ids(w) {
					bag := fmt.Sprintf(`{"objectid":"bytes-%d","write":%d,"description":%q}`, id, w, pad)
					if err := b.AddNodeState(id, []snapshot.KindID{applyKindUser}, []byte(bag)); err != nil {
						t.Fatalf("AddNodeState(%d): %v", id, err)
					}
				}
				seg := b.Build()
				largest = max(largest, seg.ApproxBytes())
				publishAppend(ctx, e, seg)
				if err := waitCompactionSettled(e); err != nil {
					t.Fatal(err)
				}
				// Whatever this write left behind is at the bound at most: a
				// write that passes it starts the compaction that empties it.
				if held := deltaBytes(e.snap.Load().Segments()); held > uint64(compactBytes) {
					t.Fatalf("after write %d the delta holds %d bytes, past the bound of %d, and no compaction cleared it", w, held, uint64(compactBytes))
				}
			}

			compactions := e.CompactionCount()
			t.Logf("%d writes of about %d bytes, bound %d: %d compactions", writes, largest, uint64(compactBytes), compactions)
			if compactions == 0 {
				t.Fatalf("%d writes of %d bytes each never reached the bound of %d bytes", writes, largest, uint64(compactBytes))
			}
			// Each compaction empties the delta, so the next one is a whole
			// bound's worth of writes away, not one write.
			if most := writes * largest * 2 / uint64(compactBytes); compactions > most {
				t.Fatalf("%d compactions for %d writes, want at most %d", compactions, writes, most)
			}
		})
	}
}
