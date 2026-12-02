// SPDX-License-Identifier: Apache-2.0

//go:build integration

// This file exists because every snapshot-file boot test before it
// (internal/engine/file_boot_integration_test.go) proved the FEATURE works
// while silently assuming an ordering production can never produce.
//
// # The ordering that matters
//
// internal/graphtest.OpenPG asserts the schema on its pg.Driver (graphtest.go)
// BEFORE any engine is constructed over that driver, so by the time those
// tests call Start, pgDriver.DefaultGraph() already answers -- and
// snapshotFilePath (internal/engine/boot.go) can name the file to read.
//
// Production is the other way round, and cannot be anything else:
//
//	dawgs.Open(ctx, bloodtrail.DriverName, cfg)   // Open -> eng.Start(...)
//	db.AssertSchema(ctx, schema)                  // ... only possible AFTER Open returns
//
// pg.NewDriverWithOptions does no database I/O at all, so a freshly opened
// pg.Driver's SchemaManager has hasDefaultGraph == false (dawgs
// drivers/pg/manager.go); only SetDefaultGraph/AssertDefaultGraph -- i.e.
// only a caller's own AssertSchema -- ever sets it. bloodtrail.Open calls
// eng.Start before it returns the driver the caller needs in order to call
// AssertSchema at all, so the boot-load goroutine necessarily starts while
// the default graph is still unresolved.
//
// This file pins the consequence: the snapshot-file attempt must still
// happen, once the default graph resolves, rather than being spent (and
// lost) on the one instant at which it is guaranteed to be impossible.
//
// # The other half of the same mistake: the shutdown context
//
// The save side had an exactly analogous defect, and for the same reason --
// every test of it handed Close a context production can never hand it. See
// TestCloseSavesSnapshotFileWithAnAlreadyCancelledShutdownContext below for
// the full account; in short, upstream defers Graph.Close(ctx) with the SAME
// context whose cancellation is what began the shutdown, so the save's own
// pg watermark round trip ran on an already-cancelled context and could
// never converge. Both halves are the same class of bug: a feature proven
// against a lifecycle only a test can produce.
//
// Lives in package bloodtrail (not bloodtrail_test) for the same two reasons
// apply_integration_test.go does: only the root package can drive the real
// Open path, and only an in-package test can read Driver's unexported engine
// field for RebuildCount.

package integration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// The engine's own snapshot-file log markers, as an outside observer (an
// operator grepping logs, or this test) sees them -- see
// internal/engine/boot.go's tryLoadSnapshotFile for each one's meaning.
const (
	snapshotFileLoadedMarker     = "bloodtrail: snapshot file loaded"
	snapshotFileRejectedMarker   = "bloodtrail: snapshot file rejected"
	noSnapshotFileMarker         = "bloodtrail: no snapshot file"
	snapshotFileWrittenMarker    = "bloodtrail: snapshot file written"
	snapshotFileNotWrittenMarker = "bloodtrail: snapshot file not written"
)

// fileBootWiringKind is this file's own fixture kind, named distinctly from
// every other integration test's in this shared, long-lived database (see
// stalenessNodeKindA's doc for why that matters).
var fileBootWiringKind = graph.StringKind("FileBootWiringNode")

// newBenchPool opens a pgxpool the way BloodHound's own bootstrap does --
// one pool per driver -- closed by t.Cleanup.
//
// Each phase below needs its OWN pool because pg.Driver.Close closes the
// pool it was given (dawgs drivers/pg/driver.go), so the seeding driver's
// Close -- the very call that writes the snapshot file -- also takes its
// pool with it. pgxpool.Pool.Close is itself idempotent, so a t.Cleanup
// close after that is harmless.
func newFileBootPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	t.Cleanup(pool.Close)

	return pool
}

// openProductionOrdered opens the BloodTrail driver exactly the way
// production does -- dawgs.Open FIRST, AssertSchema AFTER -- and returns it
// without waiting for boot load, so a caller can observe boot load's own
// behavior across that ordering.
func openProductionOrdered(t *testing.T, ctx context.Context, dsn string, pool *pgxpool.Pool) (*bloodtrail.Driver, graph.Database) {
	t.Helper()

	bt, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}

	d, ok := bt.(*bloodtrail.Driver)
	if !ok {
		t.Fatalf("expected *bloodtrail.Driver, got %T", bt)
	}

	// Only now -- Open has returned, which is the earliest instant any
	// caller could possibly reach this call.
	if err := bt.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}

	return d, bt
}

// waitForFileAttemptOutcome blocks until the boot's one-shot snapshot-file
// attempt has ANNOUNCED its outcome -- the loaded or rejected marker moving
// past its pre-open count -- as a companion to waitForBootLoad's Fresh()
// poll, not a replacement. The two waits observe different instants:
// Fresh() flips true inside the adoption's own applyMu critical section,
// while the marker this file's tests go on to COUNT is printed by
// tryLoadSnapshotFile only after that adoption returns. A test that
// asserts marker counts the moment Fresh() flips can therefore observe a
// served engine and a still-zero count in the same breath -- CI measured
// exactly that once (a 0-count "never became reachable" failure for a file
// that was genuinely adopted, with the loaded line simply not yet
// printed). Waiting for the announcement itself is what makes the counts
// assertable.
func waitForFileAttemptOutcome(t *testing.T, buf *lockedBuffer, loadedBefore, rejectedBefore int) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if markerCount(buf, snapshotFileLoadedMarker) > loadedBefore || markerCount(buf, snapshotFileRejectedMarker) > rejectedBefore {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the boot's snapshot-file attempt announced no outcome (neither %q nor %q) within 5s", snapshotFileLoadedMarker, snapshotFileRejectedMarker)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// seedSnapshotFileThroughRealClose drives one full production-shaped
// lifecycle -- open, assert schema, write a node, Close -- so that Close's
// own SaveSnapshot leaves behind a real snapshot file stamped with
// PostgreSQL's current watermark counter. Nothing writes after it returns,
// so that file's watermark still equals PostgreSQL's -- the empty-gap case
// of the coverage condition adoptSnapshotFileView requires (bootGapCovered,
// internal/engine/bootgap.go).
//
// Returns the written file's path, having already failed the test if no file
// was produced: a seeding failure must never be mistaken for the boot-side
// defect this file is about.
func seedSnapshotFileThroughRealClose(t *testing.T, ctx context.Context, dsn, dir string) string {
	t.Helper()

	pool := newFileBootPool(t, dsn)
	pgDriver := pg.NewDriver(size.Gibibyte, pool)
	if err := pgDriver.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("seed: assert schema: %v", err)
	}
	graphtest.WipeGraph(t, pgDriver)

	d, bt := openProductionOrdered(t, ctx, dsn, pool)
	waitForBootLoad(t, d)

	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties().Set("objectid", "FILE-BOOT-WIRING-1"), fileBootWiringKind)
		return err
	}); err != nil {
		t.Fatalf("seed: write node: %v", err)
	}

	// Close stops the engine and then saves -- the production path that
	// produces a snapshot file at all (driver.go's Close).
	if err := bt.Close(ctx); err != nil {
		t.Fatalf("seed: close: %v", err)
	}

	matches, err := filepath.Glob(filepath.Join(dir, "*.btsnap"))
	if err != nil {
		t.Fatalf("seed: glob %s: %v", dir, err)
	}
	if len(matches) != 1 {
		entries, _ := os.ReadDir(dir)
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("seed: want exactly one .btsnap file in %s, found %d (%v) -- the seeding half failed, before anything this test is actually about", dir, len(matches), names)
	}

	return matches[0]
}

// TestOpenLoadsSnapshotFileWithProductionAssertSchemaOrdering is this file's
// crux, and the regression test for the defect described at the top: with a
// valid, matching-watermark snapshot file present, a driver opened the way
// production opens one -- dawgs.Open first, AssertSchema after -- must
// actually load that file, and must therefore never spend a full PostgreSQL
// rebuild (RebuildCount() == 0).
//
// Before the fix this failed on both counts at once: the one-shot file
// attempt ran inside Start's goroutine while the default graph was still
// unresolved, so snapshotFilePath returned ("", false) and
// tryLoadSnapshotFile returned false without reading -- or even logging
// anything about -- the file, and boot load then rebuilt from PostgreSQL
// while a perfectly good file sat unread on disk.
func TestOpenLoadsSnapshotFileWithProductionAssertSchemaOrdering(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	dir := t.TempDir()
	t.Setenv(bloodtrail.EnvSnapshotDir, dir)

	buf := installLogCapture(t)

	path := seedSnapshotFileThroughRealClose(t, ctx, dsn, dir)

	// Everything above was setup; the measurement window starts here.
	loadedBefore := markerCount(buf, snapshotFileLoadedMarker)
	rejectedBefore := markerCount(buf, snapshotFileRejectedMarker)

	pool := newFileBootPool(t, dsn)
	d, _ := openProductionOrdered(t, ctx, dsn, pool)
	t.Cleanup(func() { _ = d.Close(ctx) })

	waitForBootLoad(t, d)
	waitForFileAttemptOutcome(t, buf, loadedBefore, rejectedBefore)

	if got := markerCount(buf, snapshotFileLoadedMarker) - loadedBefore; got != 1 {
		t.Fatalf("%q fired %d time(s) booting with a valid matching-watermark file at %s, want exactly 1 -- the file attempt never became reachable through the production Open/AssertSchema ordering\ncaptured log:\n%s",
			snapshotFileLoadedMarker, got, path, buf.String())
	}
	if got := markerCount(buf, snapshotFileRejectedMarker) - rejectedBefore; got != 0 {
		t.Fatalf("%q fired %d time(s) for a valid matching-watermark file, want 0\ncaptured log:\n%s", snapshotFileRejectedMarker, got, buf.String())
	}
	if got := bloodtrail.TestingEngine(d).RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount = %d after booting from a valid matching-watermark snapshot file, want 0 -- a full PostgreSQL rebuild was spent while the file sat unread", got)
	}

	view, serving := bloodtrail.TestingEngine(d).Fresh()
	if !serving {
		t.Fatalf("engine not serving after a file boot")
	}
	if view.NodeCount() == 0 {
		t.Fatalf("the loaded snapshot is empty, want the node the seeding driver wrote through and saved")
	}
}

// openMigrationsDisabled opens the BloodTrail driver the way BloodHound
// starts with its migrations disabled: dawgs.Open, then SetDefaultGraph for
// the graph a previous run created, and no AssertSchema at all (upstream
// cmd/api/src/services/entrypoint.go). Like openProductionOrdered, it does
// not wait for boot load.
func openMigrationsDisabled(t *testing.T, ctx context.Context, dsn string, pool *pgxpool.Pool) (*bloodtrail.Driver, graph.Database) {
	t.Helper()

	bt, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	d, ok := bt.(*bloodtrail.Driver)
	if !ok {
		t.Fatalf("expected *bloodtrail.Driver, got %T", bt)
	}
	if err := bt.SetDefaultGraph(ctx, graph.Graph{Name: graphtest.GraphName}); err != nil {
		t.Fatalf("set default graph: %v", err)
	}
	return d, bt
}

// TestOpenWithMigrationsDisabledLoadsSnapshotFile: BloodHound with its
// migrations disabled names its default graph with SetDefaultGraph instead
// of asserting the schema. That call writes nothing and, the first time,
// sets a default graph no replica can have been loaded from yet, so it must
// not cost the snapshot file: before the fix it recorded a fallback, which
// poisoned the boot write buffer, rejected the file and entered FALLBACK on
// every such start, paying a full PostgreSQL rebuild instead.
func TestOpenWithMigrationsDisabledLoadsSnapshotFile(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	dir := t.TempDir()
	t.Setenv(bloodtrail.EnvSnapshotDir, dir)

	buf := installLogCapture(t)

	path := seedSnapshotFileThroughRealClose(t, ctx, dsn, dir)

	loadedBefore := markerCount(buf, snapshotFileLoadedMarker)
	rejectedBefore := markerCount(buf, snapshotFileRejectedMarker)
	fallbackBefore := markerCount(buf, fallbackEnteredMarker)

	pool := newFileBootPool(t, dsn)
	d, bt := openMigrationsDisabled(t, ctx, dsn, pool)
	t.Cleanup(func() { _ = d.Close(ctx) })

	// A keyed write racing the boot's file attempt: the boot write buffer
	// replays it onto the adopted file.
	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties().Set("objectid", "FILE-BOOT-WIRING-2"), fileBootWiringKind)
		return err
	}); err != nil {
		t.Fatalf("write during boot: %v", err)
	}

	waitForBootLoad(t, d)
	waitForFileAttemptOutcome(t, buf, loadedBefore, rejectedBefore)

	if got := markerCount(buf, snapshotFileLoadedMarker) - loadedBefore; got != 1 {
		t.Fatalf("%q fired %d time(s) booting with migrations disabled and a valid file at %s, want exactly 1\ncaptured log:\n%s",
			snapshotFileLoadedMarker, got, path, buf.String())
	}
	if got := markerCount(buf, fallbackEnteredMarker) - fallbackBefore; got != 0 {
		t.Fatalf("%q fired %d time(s) booting with migrations disabled, want 0\ncaptured log:\n%s", fallbackEnteredMarker, got, buf.String())
	}
	if got := bloodtrail.TestingEngine(d).RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount = %d after booting with migrations disabled from a valid file, want 0", got)
	}

	var n int64
	if err := bt.ReadTransaction(ctx, func(tx graph.Transaction) (err error) {
		n, err = tx.Nodes().Filter(query.Kind(query.Node(), fileBootWiringKind)).Count()
		return err
	}); err != nil || n != 2 {
		t.Fatalf("count of the seeded and the boot-time node = (%d, %v), want (2, nil)", n, err)
	}
	if view, serving := bloodtrail.TestingEngine(d).Fresh(); !serving || view.NodeCount() < 2 {
		t.Fatalf("engine serving=%v with a view missing the boot-time write", serving)
	}
}

// TestOpenWithNoSnapshotFileStillRebuildsThroughProductionOrdering is the
// negative half of the same wiring: making the file attempt survive the
// production ordering must not make a missing file survive it too. With the
// feature enabled but the directory empty, the same production-ordered open
// must log the quiet "no snapshot file" miss ONCE (proving the attempt was
// genuinely reached and genuinely answered, rather than skipped as it was
// before the fix) and then fall through to a real PostgreSQL rebuild.
func TestOpenWithNoSnapshotFileStillRebuildsThroughProductionOrdering(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	dir := t.TempDir() // real directory, deliberately left empty
	t.Setenv(bloodtrail.EnvSnapshotDir, dir)

	buf := installLogCapture(t)

	setupPool := newFileBootPool(t, dsn)
	setupDriver := pg.NewDriver(size.Gibibyte, setupPool)
	if err := setupDriver.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("setup: assert schema: %v", err)
	}
	graphtest.WipeGraph(t, setupDriver)

	missBefore := markerCount(buf, noSnapshotFileMarker)

	pool := newFileBootPool(t, dsn)
	d, _ := openProductionOrdered(t, ctx, dsn, pool)
	t.Cleanup(func() { _ = d.Close(ctx) })

	waitForBootLoad(t, d)

	if got := markerCount(buf, noSnapshotFileMarker) - missBefore; got != 1 {
		t.Fatalf("%q fired %d time(s) booting against an empty snapshot directory, want exactly 1 (reached once, answered once -- never retried after a definitive answer)\ncaptured log:\n%s",
			noSnapshotFileMarker, got, buf.String())
	}
	if got := markerCount(buf, snapshotFileLoadedMarker); got != 0 {
		t.Fatalf("%q fired with no file ever present\ncaptured log:\n%s", snapshotFileLoadedMarker, buf.String())
	}
	waitForBootRebuildCounted(t, d, "with no snapshot file to load")
	if strings.Contains(buf.String(), "bloodtrail: boot load failed") {
		t.Fatalf("boot load logged a failure while merely waiting for the default graph to resolve -- that is an ordinary startup wait, not an error\ncaptured log:\n%s", buf.String())
	}
}

// TestCloseSavesSnapshotFileWithAnAlreadyCancelledShutdownContext is the
// save-side counterpart to this file's boot-side crux above, and the
// regression test for a defect that made the graceful-shutdown save
// unreachable in EVERY real deployment while every test of it passed.
//
// # The context production actually hands Close
//
// Upstream's bootstrap.Initializer.Launch (cmd/api/src/bootstrap/
// initializer.go) builds one daemon context, defers the graph database's
// Close against it, and then blocks on that same context:
//
//	ctx = NewDaemonContext(parentCtx)   // cancelled by SIGTERM/SIGINT
//	defer databaseConnections.Graph.Close(ctx)
//	...
//	<-ctx.Done()                        // the signal arrives -> shutdown
//
// So the ONLY way that deferred Close is ever reached on a signal-driven
// shutdown is by ctx being cancelled first: cancellation is the trigger,
// not an edge case. Close therefore always runs with an already-cancelled
// context -- there is no signal-driven shutdown in which it does not.
//
// # Why that silently disabled the save
//
// Driver.Close passes that context straight into engine.SaveSnapshot, whose
// probe (internal/engine/persist.go's saveSnapshotProbe) runs a live
// PostgreSQL watermark round trip -- ReadWatermark -- to learn the counter
// it must stamp the file with and whether the engine has converged on it. A
// cancelled context fails that query unconditionally, before it can reach
// the database at all, and watermarkConverged answers (0, false) for any
// read error. converged=false fails saveSnapshotPreconditionsFor, so the
// save declined every single time, logging only a Debug-level
// "snapshot file not written" with converged=false. Nothing errored,
// nothing warned, and BLOODTRAIL_SNAPSHOT_DIR quietly never produced a file
// on shutdown in production -- while the tests, which all closed with a
// live context, kept passing.
//
// The fix (driver.go's Close) detaches the save's context from the
// shutdown's cancellation, bounded by its own timeout so a save can still
// never outlast the container stop grace period it runs inside.
//
// This test reproduces production's ordering exactly -- cancel first, then
// Close -- and requires a real file on disk plus the positive log marker.
// Before the fix it failed on both, with snapshotFileNotWrittenMarker in
// the captured log instead.
func TestCloseSavesSnapshotFileWithAnAlreadyCancelledShutdownContext(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	dir := t.TempDir()
	t.Setenv(bloodtrail.EnvSnapshotDir, dir)

	buf := installLogCapture(t)

	pool := newFileBootPool(t, dsn)
	pgDriver := pg.NewDriver(size.Gibibyte, pool)
	if err := pgDriver.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	graphtest.WipeGraph(t, pgDriver)

	d, bt := openProductionOrdered(t, ctx, dsn, pool)
	waitForBootLoad(t, d)

	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties().Set("objectid", "SHUTDOWN-CTX-1"), fileBootWiringKind)
		return err
	}); err != nil {
		t.Fatalf("write node: %v", err)
	}

	// Everything above was setup; the measurement window starts here.
	writtenBefore := markerCount(buf, snapshotFileWrittenMarker)
	notWrittenBefore := markerCount(buf, snapshotFileNotWrittenMarker)

	// Production's own shutdown ordering: the context is cancelled FIRST --
	// that cancellation is what releases Launch's `<-ctx.Done()` and so what
	// reaches the deferred Close at all -- and Close then runs against it.
	shutdownCtx, cancel := context.WithCancel(ctx)
	cancel()

	if err := bt.Close(shutdownCtx); err != nil {
		t.Fatalf("Close with an already-cancelled shutdown context: %v", err)
	}

	matches, err := filepath.Glob(filepath.Join(dir, "*.btsnap"))
	if err != nil {
		t.Fatalf("glob %s: %v", dir, err)
	}
	if len(matches) != 1 {
		t.Fatalf("want exactly one .btsnap file in %s after a graceful shutdown, found %d (%v) -- the save did not run against the only context production ever hands Close\ncaptured log:\n%s",
			dir, len(matches), matches, buf.String())
	}

	if got := markerCount(buf, snapshotFileWrittenMarker) - writtenBefore; got != 1 {
		t.Fatalf("%q fired %d time(s) closing with a cancelled shutdown context, want exactly 1\ncaptured log:\n%s", snapshotFileWrittenMarker, got, buf.String())
	}
	// A delta, like the assertion above, not a whole-buffer
	// strings.Contains: snapshotFileNotWrittenMarker's text is also emitted
	// by the epoch-mismatch Warn (internal/engine/persist.go's
	// saveSnapshotCommit) and by any compaction-driven save, so a
	// whole-buffer check risks a false failure from an occurrence outside
	// this measurement window rather than from anything this shutdown save
	// actually did.
	if got := markerCount(buf, snapshotFileNotWrittenMarker) - notWrittenBefore; got != 0 {
		t.Fatalf("%q fired %d time(s) for a shutdown save that should have succeeded -- the cancelled context still reached the save's watermark probe\ncaptured log:\n%s",
			snapshotFileNotWrittenMarker, got, buf.String())
	}

	// The file must also be usable, not merely present: a save that stamped
	// a watermark the next boot rejects would be no better than no file.
	snapshotDir := dir
	pool2 := newFileBootPool(t, dsn)
	loadedBefore := markerCount(buf, snapshotFileLoadedMarker)
	rejectedBefore := markerCount(buf, snapshotFileRejectedMarker)
	d2, _ := openProductionOrdered(t, ctx, dsn, pool2)
	t.Cleanup(func() { _ = d2.Close(ctx) })
	waitForBootLoad(t, d2)
	waitForFileAttemptOutcome(t, buf, loadedBefore, rejectedBefore)

	if got := markerCount(buf, snapshotFileLoadedMarker) - loadedBefore; got != 1 {
		t.Fatalf("%q fired %d time(s) booting against the file the cancelled-context shutdown wrote to %s, want exactly 1\ncaptured log:\n%s",
			snapshotFileLoadedMarker, got, snapshotDir, buf.String())
	}
	if got := markerCount(buf, snapshotFileRejectedMarker) - rejectedBefore; got != 0 {
		t.Fatalf("%q fired %d time(s) for the file the shutdown save wrote, want 0\ncaptured log:\n%s", snapshotFileRejectedMarker, got, buf.String())
	}
	if got := bloodtrail.TestingEngine(d2).RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount = %d booting from the shutdown-written file, want 0", got)
	}
}
