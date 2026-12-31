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

// watchWarmNewBase replaces warmNewBase for the test with one that records
// each base it warms and reports, through t, a warm made while eng's applyMu
// is held -- every write's Apply waits on that lock, and warming a large base
// takes seconds.
func watchWarmNewBase(t *testing.T, eng *Engine) *atomic.Pointer[snapshot.Snapshot] {
	t.Helper()
	var warmed atomic.Pointer[snapshot.Snapshot]
	original := warmNewBase
	t.Cleanup(func() { warmNewBase = original })
	warmNewBase = func(s *snapshot.Snapshot) {
		if !eng.applyMu.TryLock() {
			t.Error("a new base was warmed while applyMu was held")
		} else {
			eng.applyMu.Unlock()
		}
		original(s)
		warmed.Store(s)
	}
	return &warmed
}

// TestRebuildWarmsItsBaseOutsideApplyMu: the base a rebuild loads is warmed
// before its adoption takes applyMu, and it is that base which is adopted.
func TestRebuildWarmsItsBaseOutsideApplyMu(t *testing.T) {
	eng := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	eng.dialectState.Store(dialectConfirmed)
	loaded := buildApplyView(t).Base()

	previousLoad := loadSnapshotFn
	t.Cleanup(func() { loadSnapshotFn = previousLoad })
	loadSnapshotFn = func(context.Context, *pg.Driver, *pgxpool.Pool, bool, bool, uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		return loaded, loadedWatermark{}, nil
	}
	warmed := watchWarmNewBase(t, eng)

	adopted, err := eng.rebuildOnce(context.Background(), "manual")
	if err != nil || !adopted {
		t.Fatalf("rebuildOnce = (%v, %v), want an adopted load", adopted, err)
	}
	if warmed.Load() != loaded {
		t.Fatal("the rebuild did not warm the base it loaded before adopting it")
	}
	if eng.snap.Load().Base() != loaded {
		t.Fatal("the rebuild adopted some other base")
	}
}

// TestCompactionWarmsItsFoldOutsideApplyMu: the base a compaction folds is
// warmed before its adoption takes applyMu, and it is that base which is
// adopted.
func TestCompactionWarmsItsFoldOutsideApplyMu(t *testing.T) {
	eng := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	base := buildApplyView(t)
	var b snapshot.SegmentBuilder
	if err := b.AddNodeState(4, []snapshot.KindID{applyKindUser}, nil); err != nil {
		t.Fatalf("AddNodeState: %v", err)
	}
	view := base.WithSegment(b.Build())
	eng.snap.Store(view)
	warmed := watchWarmNewBase(t, eng)

	folded, _, adopted := eng.foldAndAdoptCompaction(base.Base(), view.Segments(), time.Now())
	if !adopted {
		t.Fatal("the compaction was not adopted")
	}
	if warmed.Load() == nil || warmed.Load() != folded {
		t.Fatal("the compaction did not warm the base it folded before adopting it")
	}
	if eng.snap.Load().Base() != folded {
		t.Fatal("the compaction adopted some other base")
	}
}

// TestRebuildSkipsTheWarmWhenAWriteLandedDuringItsLoad: a load an Apply
// overtook is discarded by the adoption's epoch check, so warming it first
// -- seconds on a large graph -- would be work thrown away. The epoch is
// re-checked before the warm, and neither the warm nor the adoption happens.
func TestRebuildSkipsTheWarmWhenAWriteLandedDuringItsLoad(t *testing.T) {
	eng := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	eng.dialectState.Store(dialectConfirmed)
	loaded := buildApplyView(t).Base()

	previousLoad := loadSnapshotFn
	t.Cleanup(func() { loadSnapshotFn = previousLoad })
	loadSnapshotFn = func(context.Context, *pg.Driver, *pgxpool.Pool, bool, bool, uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		eng.applyEpoch.Add(1) // an Apply ran while this loaded
		return loaded, loadedWatermark{}, nil
	}
	warmed := watchWarmNewBase(t, eng)

	adopted, err := eng.rebuildOnce(context.Background(), "manual")
	if err != nil || adopted {
		t.Fatalf("rebuildOnce = (%v, %v), want a load that is not adopted", adopted, err)
	}
	if warmed.Load() != nil {
		t.Fatal("the rebuild warmed a base its adoption was bound to discard")
	}
	if eng.snap.Load() != nil {
		t.Fatal("the overtaken load was adopted")
	}
}

// TestCompactionSkipsTheWarmWhenItsBaseWasReplaced: likewise for a fold whose
// base a rebuild replaced while it folded.
func TestCompactionSkipsTheWarmWhenItsBaseWasReplaced(t *testing.T) {
	eng := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: quietCompactTestLogger()})
	base := buildApplyView(t)
	var b snapshot.SegmentBuilder
	if err := b.AddNodeState(4, []snapshot.KindID{applyKindUser}, nil); err != nil {
		t.Fatalf("AddNodeState: %v", err)
	}
	captured := base.WithSegment(b.Build())
	eng.snap.Store(buildApplyView(t)) // a rebuild adopted another base meanwhile
	warmed := watchWarmNewBase(t, eng)

	if _, _, adopted := eng.foldAndAdoptCompaction(base.Base(), captured.Segments(), time.Now()); adopted {
		t.Fatal("a fold of a replaced base was adopted")
	}
	if warmed.Load() != nil {
		t.Fatal("the compaction warmed a fold its adoption was bound to discard")
	}
}
