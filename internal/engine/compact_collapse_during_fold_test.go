// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestCompactionIsAdoptedHoweverManyWritesArriveDuringTheFold: on a large
// graph a fold takes long enough for the segment stack to be collapsed under
// it, several times over when writes keep coming. The collapse must leave the
// segments being folded alone: replacing them discards the fold, and the next
// one meets the same fate, so the delta would grow for as long as the writes
// last.
func TestCompactionIsAdoptedHoweverManyWritesArriveDuringTheFold(t *testing.T) {
	ctx := context.Background()
	baseView := buildApplyView(t)
	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	e.snap.Store(baseView)

	reference := baseView
	id := uint64(1000)
	write := func() {
		t.Helper()
		seg := newNodeSegment(t, id)
		id++
		reference = reference.WithSegment(seg)
		publishAppend(ctx, e, seg)
	}
	for range 5 {
		write()
	}

	// The fold is started as maybeStartCompaction starts it, and finished
	// only after the writes below.
	e.applyMu.Lock()
	captured := e.snap.Load()
	if !e.claimCompaction(captured.Segments()) {
		t.Fatal("a compaction is already running")
	}
	e.applyMu.Unlock()
	most := 0
	for range 3*maxSegments + 1 {
		write()
		most = max(most, e.snap.Load().SegmentCount())
	}
	if limit := captured.SegmentCount() + maxSegments; most > limit {
		t.Errorf("the stack grew to %d segments during the fold, want at most %d", most, limit)
	}
	if err := snapshot.CheckViewsEquivalent(e.snap.Load(), reference); err != nil {
		t.Errorf("the view collapsed during the fold diverges: %v", err)
	}
	e.runCompaction(captured.Base(), captured.Segments())

	if got := e.CompactionCount(); got != 1 {
		t.Fatalf("%d compactions adopted, want the one that ran", got)
	}
	if err := snapshot.CheckViewsEquivalent(e.snap.Load(), reference); err != nil {
		t.Errorf("the compacted view diverges: %v", err)
	}

	// With no fold running, the whole stack collapses again.
	for range 2 * maxSegments {
		write()
		if got := e.snap.Load().SegmentCount(); got > maxSegments {
			t.Fatalf("%d segments with no fold running, want at most %d", got, maxSegments)
		}
	}
	if e.folding.Load() != nil {
		t.Error("a finished compaction still holds the segments it folded")
	}
}
