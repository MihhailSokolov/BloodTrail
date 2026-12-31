// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// manyNamesSegment builds a segment of one node carrying 40,000 properties
// whose names start with prefix. One such segment is within the 65,536
// distinct names a snapshot or a segment can index; two with different
// prefixes cannot be folded into one base.
func manyNamesSegment(t *testing.T, id uint64, prefix string) *snapshot.Segment {
	t.Helper()
	var bag strings.Builder
	bag.WriteString(`{"objectid":"many-names"`)
	for i := 0; i < 40_000; i++ {
		bag.WriteString(`,"` + prefix + strconv.Itoa(i) + `":true`)
	}
	bag.WriteString("}")
	var b snapshot.SegmentBuilder
	if err := b.AddNodeState(id, []snapshot.KindID{applyKindUser}, []byte(bag.String())); err != nil {
		t.Fatalf("AddNodeState(%d): %v", id, err)
	}
	return b.Build()
}

// TestFoldErrorEntersFallback: a fold that returns an error returns it for
// the same base and delta every time, so an engine that went on serving would
// start another doomed fold at every write while the delta grew without
// bound. It must take the engine out of serving instead, as a panic in the
// fold does: the rebuild drops the delta, and with it whatever only
// superseded states still held.
//
// Where the rebuild fails for the same reason, it is retried on the recovery
// loop's doubling backoff, and no compaction runs meanwhile.
func TestFoldErrorEntersFallback(t *testing.T) {
	// The load fails twice, as it does while PostgreSQL itself still holds
	// too many names, and then succeeds.
	reloaded := buildApplyView(t).Base()
	const loadFailure = "too many distinct property names, says the test"
	var (
		mu    sync.Mutex
		loads []time.Time
	)
	previousLoad := loadSnapshotFn
	t.Cleanup(func() { loadSnapshotFn = previousLoad })
	loadSnapshotFn = func(context.Context, *pg.Driver, *pgxpool.Pool, bool, bool, uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		mu.Lock()
		defer mu.Unlock()
		loads = append(loads, time.Now())
		if len(loads) <= 2 {
			return nil, loadedWatermark{}, loadError(loadFailure)
		}
		return reloaded, loadedWatermark{}, nil
	}

	logs := &invalidationLogRecorder{}
	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), CompactEntries: 1, Log: slog.New(logs)})
	t.Cleanup(e.Stop)
	markDialectConfirmed(e)
	e.snap.Store(buildApplyView(t))

	ctx := context.Background()
	publishAppend(ctx, e, manyNamesSegment(t, 100, "first_"))
	publishAppend(ctx, e, manyNamesSegment(t, 101, "second_")) // passes CompactEntries
	if err := waitCompactionSettled(e); err != nil {
		t.Fatal(err)
	}

	failed := logs.find("bloodtrail: compaction failed")
	if len(failed) != 1 || failed[0].level != slog.LevelWarn {
		t.Fatalf("\"compaction failed\" logged %+v, want one Warn", failed)
	}
	entered := logs.find("bloodtrail: fallback entered")
	if len(entered) != 1 {
		t.Fatalf("\"fallback entered\" logged %d times after a fold error, want 1", len(entered))
	}
	if reason := entered[0].attrs["reason"]; !strings.HasPrefix(reason, "compaction failed: ") || !strings.Contains(reason, "distinct property names") {
		t.Errorf("fallback reason = %q, want it to name the failed compaction and its error", reason)
	}
	requireApplyMuFree(t, e)

	// Writes go on while the engine recovers, and none starts a fold.
	for i := uint64(0); i < 5; i++ {
		publishAppend(ctx, e, newNodeSegment(t, 200+i))
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, serving := e.serveState(); serving {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the engine did not return to serving once the load succeeded")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if started := logs.find("bloodtrail: compaction started"); len(started) != 1 {
		t.Errorf("%d compactions started, want only the one that failed", len(started))
	}
	if view := e.snap.Load(); view.Base() != reloaded || view.SegmentCount() != 0 {
		t.Errorf("the rebuild left %d segment(s) of the delta that cannot be folded", view.SegmentCount())
	}
	rebuildFailures := logs.find("bloodtrail: fallback rebuild failed")
	if len(rebuildFailures) != 2 || !strings.Contains(rebuildFailures[0].attrs["error"], loadFailure) {
		t.Errorf("\"fallback rebuild failed\" logged %+v, want the two failed loads", rebuildFailures)
	}

	// A sleep never returns early, so these hold however slow the machine is.
	mu.Lock()
	defer mu.Unlock()
	if first, second := loads[1].Sub(loads[0]), loads[2].Sub(loads[1]); first < fallbackRetryInterval || second < 2*fallbackRetryInterval {
		t.Errorf("failed loads were retried after %v and then %v, want at least %v and %v", first, second, fallbackRetryInterval, 2*fallbackRetryInterval)
	}
}

type loadError string

func (e loadError) Error() string { return string(e) }

// TestFoldErrorOfADiscardedFoldKeepsServing: a fold that failed over a base
// the engine no longer serves from, or while it is stopping, says nothing
// about the replica it has now. It is dropped, as a finished fold would be.
func TestFoldErrorOfADiscardedFoldKeepsServing(t *testing.T) {
	segs := []*snapshot.Segment{manyNamesSegment(t, 100, "first_"), manyNamesSegment(t, 101, "second_")}

	for _, tc := range []struct {
		name   string
		reason string
		arrive func(e *Engine)
	}{
		{"base replaced", "base or segment stack changed while folding", func(e *Engine) {
			e.snap.Store(buildApplyView(t)) // a rebuild adopted another base meanwhile
		}},
		{"engine stopping", "engine stopping", func(e *Engine) { e.Stop() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := &invalidationLogRecorder{}
			e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: slog.New(logs)})
			t.Cleanup(e.Stop)
			captured := buildApplyView(t).Base()
			e.snap.Store(snapshot.NewView(captured))
			loopsBefore := e.rebuildLoopStarts.Load()

			_, _, foldErr := snapshot.FoldWithPendingEdges(captured, segs)
			if foldErr == nil {
				t.Fatal("the fixture's fold succeeded; it is meant to hold too many property names")
			}
			tc.arrive(e)
			e.foldFailed(captured, foldErr)

			if _, serving := e.serveState(); !serving {
				t.Fatal("a discarded fold's error took the engine out of serving")
			}
			if e.rebuildLoopStarts.Load() != loopsBefore {
				t.Fatal("a discarded fold's error started a rebuild")
			}
			discarded := logs.find("bloodtrail: compaction discarded")
			if len(discarded) != 1 || discarded[0].attrs["reason"] != tc.reason {
				t.Fatalf("\"compaction discarded\" logged %+v, want once with reason %q", discarded, tc.reason)
			}
			requireApplyMuFree(t, e)
		})
	}
}
