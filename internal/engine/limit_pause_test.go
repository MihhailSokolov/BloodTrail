// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// quietFor is how long a test watches for a load that must not come: longer
// than the first steps of the loop's own backoff.
const quietFor = 400 * time.Millisecond

// newPauseTestEngine is an engine without a database that serves a view and
// has a memory limit, with a counter of the loads its rebuild loops make.
func newPauseTestEngine(t *testing.T) (*Engine, *atomic.Int64) {
	t.Helper()
	var loopLoads atomic.Int64
	base := buildApplyView(t).Base()
	e := newLoopTestEngine(t, buildApplyView(t), func(ctx context.Context) (*snapshot.Snapshot, loadedWatermark, error) {
		if !isManualLoad(ctx) {
			loopLoads.Add(1)
		}
		return base, loadedWatermark{}, nil
	})
	e.cfg.MemoryLimit = 1 << 30 // the loads fit; the writes are said not to
	return e, &loopLoads
}

// tripLimit is Apply's step for a write whose view is over the limit.
func tripLimit(e *Engine) {
	e.applyMu.Lock()
	defer e.applyMu.Unlock()
	e.enterFallbackOverLimit(context.Background(), 2<<30)
}

// waitServing waits until the engine serves and its loop has ended.
func waitServing(t *testing.T, e *Engine, why string) {
	t.Helper()
	waitForLoopExit(t, e, why)
	if e.state.Load() != stateServing {
		t.Fatalf("%s: the loop ended without the engine serving", why)
	}
}

// wantPaused fails unless the engine stays in fallback, with a loop waiting,
// and makes no load beyond loads.
func wantPaused(t *testing.T, e *Engine, loopLoads *atomic.Int64, loads int64, why string) {
	t.Helper()
	time.Sleep(quietFor)
	if n := loopLoads.Load(); n != loads || e.state.Load() != stateFallback || !e.fallbackRebuilding.Load() {
		t.Fatalf("%s: %d loads (want %d), state %d, loop running %v; want it waiting in fallback", why, n, loads, e.state.Load(), e.fallbackRebuilding.Load())
	}
}

// pausedEngine is a newPauseTestEngine whose second trip is being waited out.
func pausedEngine(t *testing.T) (*Engine, *atomic.Int64) {
	t.Helper()
	e, loopLoads := newPauseTestEngine(t)
	tripLimit(e)
	waitServing(t, e, "after the first trip")
	if n := loopLoads.Load(); n != 1 {
		t.Fatalf("the first trip caused %d loads, want 1 at once", n)
	}
	tripLimit(e)
	wantPaused(t, e, loopLoads, 1, "after the second trip")
	return e, loopLoads
}

// TestTheSecondTripOfTheMemoryLimitWaits: the first trip loads at once, the
// next one waits, and nothing that merely asks again for a load -- a write
// that finds the engine in fallback, a trust rebuild -- shortens the wait.
func TestTheSecondTripOfTheMemoryLimitWaits(t *testing.T) {
	e, loopLoads := pausedEngine(t)
	e.startFallbackRebuild()
	e.settledDirtyGen.Add(1)
	e.requestTrustRebuild()
	wantPaused(t, e, loopLoads, 1, "after further requests for a load")
}

// TestThePauseEndsByItself: once the interval since the last load is over the
// waiting load begins, and the next trip is measured from that load.
func TestThePauseEndsByItself(t *testing.T) {
	e, loopLoads := newPauseTestEngine(t)
	tripLimit(e)
	waitServing(t, e, "after the first trip")

	const left = 300 * time.Millisecond
	e.limitPause.lastLoad = time.Now().Add(left - fallbackBudgetRetryInterval)
	start := time.Now()
	tripLimit(e)
	waitServing(t, e, "after the pause")
	if waited := time.Since(start); loopLoads.Load() != 2 || waited < left-50*time.Millisecond {
		t.Fatalf("%d loads after %v, want the second one after %v", loopLoads.Load(), waited, left)
	}

	tripLimit(e)
	wantPaused(t, e, loopLoads, 2, "after the next trip")

	// A trip that comes later than the interval is a first one again.
	e, loopLoads = newPauseTestEngine(t)
	e.limitPause.lastLoad = time.Now().Add(-fallbackBudgetRetryInterval)
	tripLimit(e)
	waitServing(t, e, "after a trip an interval later")
	if n := loopLoads.Load(); n != 1 {
		t.Fatalf("a trip an interval after the last load caused %d loads, want 1 at once", n)
	}
}

// TestAnotherFallbackReasonEndsThePause: every reason but the limit keeps its
// immediate load, also while a load for the limit is being waited for; and the
// trip after it waits again.
func TestAnotherFallbackReasonEndsThePause(t *testing.T) {
	e, loopLoads := pausedEngine(t)
	e.applyMu.Lock()
	e.enterFallback(context.Background(), "a write the replica cannot replay")
	e.applyMu.Unlock()
	waitServing(t, e, "after the other reason")
	if n := loopLoads.Load(); n != 2 {
		t.Fatalf("%d loads, want the second at once", n)
	}

	tripLimit(e)
	wantPaused(t, e, loopLoads, 2, "after another trip")
}

// TestAManualRebuildEndsThePause: it does what the waiting loop was to do, so
// the loop ends without a load and frees its gate for whoever asks next.
func TestAManualRebuildEndsThePause(t *testing.T) {
	e, loopLoads := pausedEngine(t)
	if err := e.RebuildNow(manualLoadContext(), "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	waitServing(t, e, "after the manual rebuild")
	if n := loopLoads.Load(); n != 1 {
		t.Fatalf("the waiting loop loaded %d times more", n-1)
	}
}

// TestStopEndsThePause: neither loop outlives the engine by the rest of a
// pause, and neither loads on its way out.
func TestStopEndsThePause(t *testing.T) {
	e, loopLoads := pausedEngine(t)
	e.Stop()
	waitForLoopExit(t, e, "after Stop")
	if n := loopLoads.Load(); n != 1 {
		t.Fatalf("%d loads, want none after Stop", n)
	}
}

// TestALoopThatIsAlreadyRunningKeepsToThePause: a trip that comes between an
// adoption and the end of the loop that made it finds that loop's gate taken,
// and the loop relaunches itself; that must not go around the pause.
func TestALoopThatIsAlreadyRunningKeepsToThePause(t *testing.T) {
	e, loopLoads := newPauseTestEngine(t)
	tripLimit(e)
	waitServing(t, e, "after the first trip")

	if !e.claimRebuildLoop() {
		t.Fatal("the gate is taken")
	}
	tripLimit(e)
	e.finishFallbackRebuild()
	wantPaused(t, e, loopLoads, 1, "after the relaunch")
}

// TestThePauseIsAnnouncedOnce: the operator is told what to set when a pause
// begins, and not again for every pause within the interval.
func TestThePauseIsAnnouncedOnce(t *testing.T) {
	e, _ := newPauseTestEngine(t)
	var log bytes.Buffer
	e.cfg.Log = slog.New(slog.NewTextHandler(&log, nil))
	// No loop: the log is only this goroutine's, and every trip is a pause's.
	e.fallbackRebuilding.Store(true)
	tripLimit(e)
	if strings.Contains(log.String(), "BLOODTRAIL_MEMORY_LIMIT") {
		t.Errorf("the first trip, which loads at once, asks for a change; log:\n%s", log.String())
	}
	for range 3 {
		e.state.Store(stateServing)
		e.limitPause.end()
		tripLimit(e)
	}
	if told := strings.Count(log.String(), "BLOODTRAIL_MEMORY_LIMIT"); told != 1 {
		t.Errorf("three pauses were announced %d times, want once; log:\n%s", told, log.String())
	}
	for _, want := range []string{"needed=2147483648", "limit=1073741824", "next_load_in="} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("the line lacks %s; log:\n%s", want, log.String())
		}
	}
}

// TestLimitPauseUnderConcurrentUse has everything that touches a pause do so
// at once, for the race detector.
func TestLimitPauseUnderConcurrentUse(t *testing.T) {
	e, _ := newPauseTestEngine(t)
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Go(func() {
			for range 200 {
				switch i % 3 {
				case 0:
					tripLimit(e)
				case 1:
					e.applyMu.Lock()
					e.enterFallback(context.Background(), "a write the replica cannot replay")
					e.applyMu.Unlock()
				case 2:
					_ = e.RebuildNow(manualLoadContext(), "manual")
				}
			}
		})
	}
	wg.Wait()
	e.applyMu.Lock()
	e.enterFallback(context.Background(), "the last write")
	e.applyMu.Unlock()
	waitServing(t, e, "after everything")
}
