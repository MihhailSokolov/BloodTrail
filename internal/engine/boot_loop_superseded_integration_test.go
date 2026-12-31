// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// newBootLoopEngine is an engine over a real driver whose default graph is
// set (the boot loop waits for one), its dialect confirmed and loadSnapshotFn
// replaced by load, so the boot loop can run without loading anything from
// PostgreSQL.
func newBootLoopEngine(t *testing.T, load func(context.Context) (*snapshot.Snapshot, loadedWatermark, error)) *Engine {
	t.Helper()
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))

	previousLoad := loadSnapshotFn
	t.Cleanup(func() { loadSnapshotFn = previousLoad })
	loadSnapshotFn = func(ctx context.Context, _ *pg.Driver, _ *pgxpool.Pool, _, _ bool, _ uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		return load(ctx)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() { stopEngineAndCloseWritePool(eng) })
	markDialectConfirmed(eng)
	return eng
}

// TestBootLoopEndsWithoutLoadingOnceAnotherAdoptionServes: a boot loop that
// finds a view already adopted by someone else -- a manual RebuildNow while it
// waited for the default graph -- ends at its first check, without loading
// the whole graph again.
func TestBootLoopEndsWithoutLoadingOnceAnotherAdoptionServes(t *testing.T) {
	var loopLoads atomic.Int64
	eng := newBootLoopEngine(t, func(ctx context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		if !isManualLoad(ctx) {
			loopLoads.Add(1)
		}
		return buildApplyView(t).Base(), loadedWatermark{}, nil
	})

	if adopted, err := eng.rebuildOnce(manualLoadContext(), "manual"); err != nil || !adopted {
		t.Fatalf("manual rebuildOnce = (%v, %v), want it adopted", adopted, err)
	}
	if !eng.claimRebuildLoop() {
		t.Fatal("could not claim the rebuild loop")
	}
	go eng.runBootLoad(eng.bgCtx)
	waitForLoopExit(t, eng, "a boot loop with a view already adopted")

	if n := loopLoads.Load(); n != 0 {
		t.Fatalf("the boot loop loaded %d time(s), want none: another adoption had already done its job", n)
	}
}

// TestBootLoopEndsAfterAFailedLoadOnceAnotherAdoptionServes: a boot loop
// whose load fails after another adoption has done its job ends at once,
// rather than waiting out its retry delay -- ten minutes after a load that
// panicked -- before noticing.
func TestBootLoopEndsAfterAFailedLoadOnceAnotherAdoptionServes(t *testing.T) {
	loopStarted := make(chan struct{})
	release := make(chan struct{})
	var loopLoads atomic.Int64
	eng := newBootLoopEngine(t, func(ctx context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		if isManualLoad(ctx) {
			return buildApplyView(t).Base(), loadedWatermark{}, nil
		}
		if loopLoads.Add(1) == 1 {
			close(loopStarted)
			<-release
		}
		return nil, loadedWatermark{}, panicLoadError("staging nodes", "injected by the test")
	})

	if !eng.claimRebuildLoop() {
		t.Fatal("could not claim the rebuild loop")
	}
	go eng.runBootLoad(eng.bgCtx)
	<-loopStarted

	if adopted, err := eng.rebuildOnce(manualLoadContext(), "manual"); err != nil || !adopted {
		t.Fatalf("manual rebuildOnce = (%v, %v), want it adopted", adopted, err)
	}
	close(release)
	waitForLoopExit(t, eng, "a boot loop whose load failed after another adoption")

	if n := loopLoads.Load(); n != 1 {
		t.Fatalf("the boot loop loaded %d time(s), want only the one already in flight", n)
	}
}

// TestBootLoopWaitsOutAPause: writes can go over the memory limit twice while
// the boot loop still waits for the default graph, on the views manual rebuilds
// published. The boot loop holds the gate then, so it is the one that waits;
// it ends when its caller's context does.
func TestBootLoopWaitsOutAPause(t *testing.T) {
	var loopLoads atomic.Int64
	eng := newBootLoopEngine(t, func(ctx context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		if !isManualLoad(ctx) {
			loopLoads.Add(1)
		}
		return buildApplyView(t).Base(), loadedWatermark{}, nil
	})
	if !eng.claimRebuildLoop() {
		t.Fatal("could not claim the rebuild loop")
	}
	for range 2 {
		if adopted, err := eng.rebuildOnce(manualLoadContext(), "manual"); err != nil || !adopted {
			t.Fatalf("manual rebuildOnce = (%v, %v), want it adopted", adopted, err)
		}
		tripLimit(eng)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.runBootLoad(ctx)
	wantPaused(t, eng, &loopLoads, 0, "in the boot loop")
	cancel()
	waitForLoopExit(t, eng, "a boot loop whose context ended")
	if n := loopLoads.Load(); n != 0 {
		t.Fatalf("the boot loop loaded %d time(s), want none", n)
	}
}
