// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"runtime"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestFileBootPublishesTheReplayedViewWarm: a snapshot-file boot that replays
// buffered writes publishes an overlay View, and must warm it as Apply warms
// every View it publishes, so the first query after the boot does not build
// its overlay projections. It used to be warmed only as a side effect of the
// memory limit's estimate, so with no limit set it went out cold.
//
// Measured by allocation: Warm on a View whose projections are built
// allocates nothing, and building them for this replay made 37 allocations.
// The few allowed leave room for a background goroutine of the pool
// allocating inside the window.
func TestFileBootPublishesTheReplayedViewWarm(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	dir := t.TempDir()
	seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)

	eng, buf := newLogCapturingEngine(pgDriver, pool, dir)
	defer stopEngineAndCloseWritePool(eng)
	if eng.cfg.MemoryLimit != 0 {
		t.Fatalf("the engine has a memory limit (%d), whose estimate would warm the View for it", eng.cfg.MemoryLimit)
	}
	eng.captureStartState(ctx)
	eng.bootGap.activate()
	bootGapWrite(t, ctx, eng, "replay-warm-1")
	bootGapWrite(t, ctx, eng, "replay-warm-2")

	if !eng.tryLoadSnapshotFile(ctx) {
		t.Fatalf("the snapshot file was not adopted:\n%s", buf.String())
	}
	published := eng.snap.Load()
	if !published.Overlay() {
		t.Fatal("the replay published no overlay, so this shows nothing")
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	published.Warm()
	runtime.ReadMemStats(&after)
	if mallocs := after.Mallocs - before.Mallocs; mallocs > 8 {
		t.Fatalf("warming the published View made %d allocations (%d bytes): it was published without its overlay projections",
			mallocs, after.TotalAlloc-before.TotalAlloc)
	}
}
