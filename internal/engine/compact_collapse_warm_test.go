// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestCollapsedSegmentStackIsPublishedWarm: Apply warms every View it
// publishes (newView.Warm) so no query pays for the overlay projections. The
// collapse past maxSegments publishes a NEW View over the same base, and has
// to warm that View too: warming only its base, which was warm already, left
// the merged delta and adjacency for whichever query came first after every
// 33rd write.
//
// Measured by allocation, not time: Warm on a View whose projections are
// built allocates nothing, and building them for this stack allocates
// megabytes.
func TestCollapsedSegmentStackIsPublishedWarm(t *testing.T) {
	ctx := context.Background()
	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	e.snap.Store(buildApplyView(t))

	const perSegment = 4000
	for s := 0; s <= maxSegments; s++ {
		var b snapshot.SegmentBuilder
		for i := 0; i < perSegment; i++ {
			id := uint64(1_000_000 + s*perSegment + i)
			if err := b.AddNodeState(id, []snapshot.KindID{applyKindUser}, []byte(fmt.Sprintf(`{"objectid":"collapse-warm-%d"}`, id))); err != nil {
				t.Fatal(err)
			}
		}
		e.applyMu.Lock()
		v := e.snap.Load().WithSegment(b.Build())
		v.Warm() // as Apply does
		e.snap.Store(v)
		e.maintainAfterPublish(ctx, v)
		e.applyMu.Unlock()
	}

	published := e.snap.Load()
	if published.SegmentCount() != 1 {
		t.Fatalf("the stack was not collapsed: %d segments", published.SegmentCount())
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	published.Warm()
	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
		t.Fatalf("warming the published collapsed View allocated %d bytes: it was published without its overlay projections, which the first query then builds", allocated)
	}
}
