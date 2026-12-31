// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// manualLoadKey marks the context of a test's own RebuildNow, so a load hook
// can tell it from the rebuild loop's loads, which run on the engine's
// background context.
type manualLoadKey struct{}

func manualLoadContext() context.Context {
	return context.WithValue(context.Background(), manualLoadKey{}, true)
}

func isManualLoad(ctx context.Context) bool {
	manual, _ := ctx.Value(manualLoadKey{}).(bool)
	return manual
}

// newLoopTestEngine is an enabled engine with no database, serving view, its
// dialect confirmed, and loadSnapshotFn replaced by load for the test.
func newLoopTestEngine(t *testing.T, view *snapshot.View, load func(context.Context) (*snapshot.Snapshot, loadedWatermark, error)) *Engine {
	t.Helper()
	previousLoad := loadSnapshotFn
	t.Cleanup(func() { loadSnapshotFn = previousLoad })
	loadSnapshotFn = func(ctx context.Context, _ *pg.Driver, _ *pgxpool.Pool, _, _ bool, _ uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		return load(ctx)
	}

	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	t.Cleanup(e.Stop)
	markDialectConfirmed(e)
	if view != nil {
		e.snap.Store(view)
	}
	return e
}

// waitForLoopExit waits, up to a generous deadline, until no rebuild loop
// holds the gate.
func waitForLoopExit(t *testing.T, e *Engine, why string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for e.fallbackRebuilding.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: the rebuild loop was still running after 10s", why)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestALoopsLoadIsNotAdoptedOnceAnotherAdoptionEndedTheFallback: a recovery
// loop whose load is in flight when some other rebuild (a manual RebuildNow)
// is adopted must not adopt its own load afterwards. Nothing needs it -- the
// engine serves again, from a replica loaded after the write that tripped
// the fallback -- and adopting it would replace the View a query has just
// captured.
func TestALoopsLoadIsNotAdoptedOnceAnotherAdoptionEndedTheFallback(t *testing.T) {
	loopBase, manualBase := buildApplyView(t).Base(), buildApplyView(t).Base()
	loopStarted := make(chan struct{})
	release := make(chan struct{})
	var loopLoads atomic.Int64

	e := newLoopTestEngine(t, buildApplyView(t), func(ctx context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		if isManualLoad(ctx) {
			return manualBase, loadedWatermark{}, nil
		}
		if loopLoads.Add(1) == 1 {
			close(loopStarted)
			<-release
		}
		return loopBase, loadedWatermark{}, nil
	})

	e.applyMu.Lock()
	e.enterFallback(context.Background(), "a write the replica cannot replay")
	e.applyMu.Unlock()
	<-loopStarted

	if err := e.RebuildNow(manualLoadContext(), "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	if e.state.Load() != stateServing || e.snap.Load().Base() != manualBase {
		t.Fatal("the manual rebuild did not end the fallback with its own load")
	}

	close(release)
	waitForLoopExit(t, e, "after the manual adoption")

	if e.snap.Load().Base() != manualBase {
		t.Fatal("the loop adopted its own load after another adoption had already ended the fallback")
	}
	if n := loopLoads.Load(); n != 1 {
		t.Fatalf("the loop loaded %d times, want only the one already in flight", n)
	}
}

// TestALoopRefusedByWritesStopsOnceAnotherAdoptionEndedTheFallback: under a
// sustained stream of writes every load the recovery loop makes is refused
// (each write's Apply moves applyEpoch), so before the fix the loop kept
// reloading the whole graph on its backoff for as long as writes continued,
// even after another adoption had ended the fallback.
func TestALoopRefusedByWritesStopsOnceAnotherAdoptionEndedTheFallback(t *testing.T) {
	manualBase := buildApplyView(t).Base()
	var loopLoads atomic.Int64

	var e *Engine
	e = newLoopTestEngine(t, buildApplyView(t), func(ctx context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		if isManualLoad(ctx) {
			return manualBase, loadedWatermark{}, nil
		}
		loopLoads.Add(1)
		e.applyEpoch.Add(1) // a write applied while this loaded
		return buildApplyView(t).Base(), loadedWatermark{}, nil
	})

	e.applyMu.Lock()
	e.enterFallback(context.Background(), "a write the replica cannot replay")
	e.applyMu.Unlock()

	deadline := time.Now().Add(10 * time.Second)
	for loopLoads.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the recovery loop did not retry its refused load")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := e.RebuildNow(manualLoadContext(), "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	if e.state.Load() != stateServing {
		t.Fatal("the manual rebuild did not end the fallback")
	}

	waitForLoopExit(t, e, "after the manual adoption")
	settled := loopLoads.Load()
	// Longer than the loop's backoff had reached (100 ms, then 200, 400).
	time.Sleep(time.Second)
	if n := loopLoads.Load(); n != settled {
		t.Fatalf("the loop loaded %d more times after another adoption had ended the fallback", n-settled)
	}
	if e.snap.Load().Base() != manualBase {
		t.Fatal("the manual rebuild's view was replaced")
	}
}

// TestALoopTriggeredRebuildIsRefusedOnceNothingNeedsIt: a rebuild run by
// either loop (boot load or fallback recovery) is not adopted when nothing
// needs it any more -- a view is published, the engine serves, the watermark
// trust generations agree and every request for a load has been served by
// an adoption that began after it. A manual rebuild is adopted regardless.
func TestALoopTriggeredRebuildIsRefusedOnceNothingNeedsIt(t *testing.T) {
	current := buildApplyView(t)
	loaded := buildApplyView(t).Base()
	e := newLoopTestEngine(t, current, func(context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		return loaded, loadedWatermark{}, nil
	})

	for _, trigger := range []string{triggerStartup, triggerFallback} {
		adopted, err := e.rebuildOnce(context.Background(), trigger)
		if err != nil || adopted {
			t.Fatalf("rebuildOnce(%s) = (%v, %v), want a load nothing needs to be refused", trigger, adopted, err)
		}
		if e.snap.Load() != current {
			t.Fatalf("rebuildOnce(%s) replaced the view nothing needed replaced", trigger)
		}
	}

	adopted, err := e.rebuildOnce(context.Background(), "manual")
	if err != nil || !adopted {
		t.Fatalf("rebuildOnce(manual) = (%v, %v), want it adopted", adopted, err)
	}
	if e.snap.Load().Base() != loaded {
		t.Fatal("the manual rebuild was not adopted")
	}
}

// TestARebuildRequestedWhileServingStillLoads: the snapshot-file save asks
// for a rebuild while the engine serves and its trust generations agree
// (saveSnapshotProbe's unaccounted counter, noteSkippedCompactionSave's
// unresolvable delta). No serving state records that request, so the loop
// it starts must still load and adopt, not exit as superseded.
func TestARebuildRequestedWhileServingStillLoads(t *testing.T) {
	current := buildApplyView(t)
	loaded := buildApplyView(t).Base()
	var loads atomic.Int64
	e := newLoopTestEngine(t, current, func(context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		loads.Add(1)
		return loaded, loadedWatermark{}, nil
	})

	e.requestTrustRebuild()
	waitForLoopExit(t, e, "after a requested rebuild")

	if loads.Load() != 1 || e.snap.Load().Base() != loaded {
		t.Fatalf("a rebuild requested while serving loaded %d times and adopted=%v, want one adopted load",
			loads.Load(), e.snap.Load().Base() == loaded)
	}
}

// TestALoopStillAdoptsWhenAnotherAdoptionLeftATrustGenerationUnresolved: an
// adoption whose load began before a watermark failure settled does not
// resolve it, so the loop that failure started is still needed and adopts.
func TestALoopStillAdoptsWhenAnotherAdoptionLeftATrustGenerationUnresolved(t *testing.T) {
	loaded := buildApplyView(t).Base()
	e := newLoopTestEngine(t, buildApplyView(t), func(context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		return loaded, loadedWatermark{}, nil
	})
	e.settledDirtyGen.Store(1) // a bump failure settled; nothing has resolved it

	// Another adoption, of a load that began before the failure settled.
	if !e.adoptRebuiltView(context.Background(), buildApplyView(t), e.applyEpoch.Load(), 0) {
		t.Fatal("the other adoption was refused")
	}

	adopted, err := e.rebuildOnce(context.Background(), triggerFallback)
	if err != nil || !adopted {
		t.Fatalf("rebuildOnce = (%v, %v), want the loop's load adopted to resolve the trust generation", adopted, err)
	}
	if e.resolvedDirtyGen.Load() != 1 {
		t.Fatalf("resolvedDirtyGen = %d, want 1", e.resolvedDirtyGen.Load())
	}
}

// TestASupersededLoopRelaunchesForARequestThatRacedItsExit: a request that
// arrives after a superseded loop decided to exit, but before it released
// the gate, lost its claim to that loop. The exit must notice and relaunch,
// as finishFallbackRebuild does for a fallback that races an adoption.
func TestASupersededLoopRelaunchesForARequestThatRacedItsExit(t *testing.T) {
	loaded := buildApplyView(t).Base()
	e := newLoopTestEngine(t, buildApplyView(t), func(context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		return loaded, loadedWatermark{}, nil
	})

	if !e.claimRebuildLoop() {
		t.Fatal("could not claim the rebuild loop")
	}
	if e.rebuildLoopNeeded() {
		t.Fatal("a serving engine with nothing requested still needs a rebuild loop")
	}
	// The racing request: it counts itself and loses the claim.
	e.startFallbackRebuild()
	starts := e.rebuildLoopStarts.Load()

	e.endSupersededLoop()

	if e.rebuildLoopStarts.Load() != starts+1 {
		t.Fatal("the superseded loop's exit did not relaunch for the request that raced it")
	}
	waitForLoopExit(t, e, "after the relaunch")
	if e.snap.Load().Base() != loaded {
		t.Fatal("the relaunched loop did not adopt a load for the request")
	}
}

// TestViewGraphMatches: no view matches any graph; a published view matches
// only the graph it was loaded from; a nil engine matches.
func TestViewGraphMatches(t *testing.T) {
	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	if !e.ViewGraphMatches(7) {
		t.Fatal("an engine with no view does not match")
	}
	e.snap.Store(snapshot.NewView(&snapshot.Snapshot{GraphID: 7}))
	if !e.ViewGraphMatches(7) || e.ViewGraphMatches(8) {
		t.Fatal("a view of graph 7 must match 7 and only 7")
	}
	var none *Engine
	if !none.ViewGraphMatches(7) {
		t.Fatal("a nil engine does not match")
	}
}
