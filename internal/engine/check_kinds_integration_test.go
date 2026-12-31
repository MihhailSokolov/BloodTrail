// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// CheckKinds is what Driver.RefreshKinds adds to the stock driver's own. The
// root package compares the answers around it with the stock driver's
// (refresh_kinds_integration_test.go); these tests pin how it reads
// PostgreSQL and what a load or an apply under way at that moment comes to.

const (
	checkKindsBefore = "CheckKindsBefore"
	checkKindsAfter  = "CheckKindsAfter"
)

// openCheckKindsEngine is an engine serving a view that names
// checkKindsBefore, its log and its two-connection pool.
func openCheckKindsEngine(t *testing.T, ctx context.Context) (*Engine, *pgxpool.Pool, *lockedBuffer) {
	t.Helper()
	eng, pool, _, _ := openKindResolutionEngine(t, ctx, checkKindsBefore, checkKindsAfter)
	logs := &lockedBuffer{}
	eng.cfg.Log = slog.New(slog.NewTextHandler(logs, nil))
	insertKindOutsideTheDriver(t, ctx, pool, checkKindsBefore)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	requireViewNamesKind(t, eng, checkKindsBefore, true)
	return eng, pool, logs
}

func renameCheckedKind(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, "UPDATE kind SET name = $2 WHERE name = $1", checkKindsBefore, checkKindsAfter); err != nil {
		t.Fatalf("rename the kind: %v", err)
	}
}

func requireViewNamesKind(t *testing.T, eng *Engine, name string, want bool) {
	t.Helper()
	view, serving := eng.serveState()
	if !serving {
		t.Fatal("the engine is not serving")
	}
	if _, named := view.Kinds().ID(name); named != want {
		t.Fatalf("the serving view names %s: %v, want %v", name, named, want)
	}
}

// TestCheckKindsNeedsNoConnectionOfTheMainPool: an ingest batch registers its
// kinds, and so calls RefreshKinds, while it holds a connection of the main
// pool. With every one of them held, the comparison still runs and finds the
// rename.
func TestCheckKindsNeedsNoConnectionOfTheMainPool(t *testing.T) {
	ctx := context.Background()
	eng, pool, logs := openCheckKindsEngine(t, ctx)
	renameCheckedKind(t, ctx, pool)

	var held []*pgxpool.Conn
	for range kindResolutionMainPoolConns {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}
		held = append(held, conn)
	}
	eng.CheckKinds(ctx)
	_, serving := eng.serveState()
	for _, conn := range held {
		conn.Release()
	}

	if serving {
		t.Fatal("the engine still serves a view naming a renamed kind")
	}
	if !strings.Contains(logs.String(), "renamed or deleted in PostgreSQL (1): "+checkKindsBefore) {
		t.Fatalf("the fallback does not name the kind; log:\n%s", logs)
	}
	waitForServing(t, eng)
	requireViewNamesKind(t, eng, checkKindsAfter, true)
}

// TestCheckKindsThatCannotReadTheTableFallsBack: with no answer from
// PostgreSQL nothing vouches for the view's names, so it stops being served,
// as after a read-back that failed.
func TestCheckKindsThatCannotReadTheTableFallsBack(t *testing.T) {
	ctx := context.Background()
	eng, _, logs := openCheckKindsEngine(t, ctx)

	eng.readBackTimeout = time.Nanosecond
	eng.CheckKinds(ctx)
	eng.readBackTimeout = kindResolutionApplyTimeout

	if !strings.Contains(logs.String(), "could not compare the replica's kinds with PostgreSQL's") {
		t.Fatalf("a comparison that timed out entered no fallback; log:\n%s", logs)
	}
	waitForServing(t, eng)
}

// TestCheckKindsRefusesALoadThatReadTheOldNames: a load that read the kind
// table before the rename and finishes after the check must not be adopted,
// or it would bring the old name back.
func TestCheckKindsRefusesALoadThatReadTheOldNames(t *testing.T) {
	ctx := context.Background()
	eng, pool, _ := openCheckKindsEngine(t, ctx)

	load := loadSnapshotFn
	t.Cleanup(func() { loadSnapshotFn = load })
	loaded, finish := make(chan struct{}), make(chan struct{})
	first := make(chan struct{}, 1)
	first <- struct{}{}
	loadSnapshotFn = func(ctx context.Context, pgDriver *pg.Driver, pool *pgxpool.Pool, withCounter, withLineage bool, limit uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		snap, watermark, err := load(ctx, pgDriver, pool, withCounter, withLineage, limit)
		select {
		case <-first:
			close(loaded)
			<-finish
		default:
		}
		return snap, watermark, err
	}
	rebuilt := make(chan error, 1)
	go func() { rebuilt <- eng.RebuildNow(ctx, "manual") }()
	<-loaded

	renameCheckedKind(t, ctx, pool)
	eng.CheckKinds(ctx)
	waitForServing(t, eng)
	close(finish)
	if err := <-rebuilt; err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	requireViewNamesKind(t, eng, checkKindsBefore, false)
	requireViewNamesKind(t, eng, checkKindsAfter, true)
}

// TestCheckKindsBehindALoadWithNothingServed: the engine is in fallback, its
// recovery load has read the kind table, and only then is the kind renamed.
// CheckKinds has no serving view to compare, so the load itself has to notice
// once it is adopted.
func TestCheckKindsBehindALoadWithNothingServed(t *testing.T) {
	ctx := context.Background()
	eng, pool, logs := openCheckKindsEngine(t, ctx)

	load := loadSnapshotFn
	loaded, finish := make(chan struct{}), make(chan struct{})
	first := make(chan struct{}, 1)
	first <- struct{}{}
	loadSnapshotFn = func(ctx context.Context, pgDriver *pg.Driver, pool *pgxpool.Pool, withCounter, withLineage bool, limit uint64) (*snapshot.Snapshot, loadedWatermark, error) {
		snap, watermark, err := load(ctx, pgDriver, pool, withCounter, withLineage, limit)
		select {
		case <-first:
			close(loaded)
			<-finish
		default:
		}
		return snap, watermark, err
	}
	// Stopped first, so that no load still reads the variable put back.
	t.Cleanup(func() { eng.Stop(); loadSnapshotFn = load })

	scope := NewWriteScope()
	scope.Changes().RecordFallback("a write that cannot be followed")
	eng.Apply(ctx, scope)
	<-loaded
	renameCheckedKind(t, ctx, pool)
	eng.CheckKinds(ctx)
	if _, serving := eng.serveState(); serving {
		t.Fatal("the engine is serving; the test needs the load to run while nothing is")
	}
	close(finish)

	deadline := time.Now().Add(10 * time.Second)
	for {
		if view, serving := eng.serveState(); serving {
			if _, named := view.Kinds().ID(checkKindsAfter); named {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the adopted load kept the old name; log:\n%s", logs)
		}
		time.Sleep(5 * time.Millisecond)
	}
	requireViewNamesKind(t, eng, checkKindsBefore, false)
	if got := strings.Count(logs.String(), "fallback entered"); got != 2 {
		t.Fatalf("%d fallbacks, want the write's and one for the renamed kind; log:\n%s", got, logs)
	}
}

// TestCheckKindsComparesAnApplyUnderWay: an apply that read a new kind's name
// before the rename, and publishes it after RefreshKinds was called, is
// waited for and compared.
func TestCheckKindsComparesAnApplyUnderWay(t *testing.T) {
	ctx := context.Background()
	eng, pool, logs := openCheckKindsEngine(t, ctx)
	view, _ := eng.serveState()
	id, _ := view.Kinds().ID(checkKindsBefore)
	if _, err := pool.Exec(ctx, "DELETE FROM kind WHERE name = $1", checkKindsBefore); err != nil {
		t.Fatal(err)
	}
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	requireViewNamesKind(t, eng, checkKindsBefore, false)

	// The lock is an Apply's, held from its read-back to its publish.
	eng.applyMu.Lock()
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		eng.CheckKinds(ctx)
	}()
	select {
	case <-checked:
		t.Error("CheckKinds did not wait for the apply under way")
	case <-time.After(50 * time.Millisecond):
	}
	current := eng.snap.Load()
	segment := &snapshot.SegmentBuilder{}
	segment.AddKind(id, checkKindsBefore)
	eng.snap.Store(current.WithSegment(segment.Build()))
	eng.applyMu.Unlock()
	<-checked

	if !strings.Contains(logs.String(), "renamed or deleted in PostgreSQL (1): "+checkKindsBefore) {
		t.Fatalf("the kind the apply published was not compared; log:\n%s", logs)
	}
	waitForServing(t, eng)
	requireViewNamesKind(t, eng, checkKindsBefore, false)
}
