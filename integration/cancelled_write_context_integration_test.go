// SPDX-License-Identifier: Apache-2.0

//go:build integration

// A caller context cancelled while a write is in progress. The write's
// outcome is known in both shapes below, so the cancellation must not cost
// the engine a fallback, a full rebuild or its snapshot file.

package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// TestCancelledBatchAfterAFlushIsAppliedWithoutARebuild mirrors BloodHound's
// FilteredRelationshipSink.Abort (packages/go/analysis/post/sink.go): the
// sink's context is cancelled, the batch delegate returns ctx.Err(), and the
// chunks flushed before that are durable. BloodTrail's BatchOperation then
// applies with the caller's cancelled context. Read-back must not run on
// it: its first query would fail, and the engine would enter FALLBACK and
// reload the whole replica, although nothing about the write's outcome is
// unknown.
func TestCancelledBatchAfterAFlushIsAppliedWithoutARebuild(t *testing.T) {
	d, bt, oracle, _, buf, ctx := openWritePathDriver(t)
	kind := graph.StringKind("CancelledBatchNode")

	seedWritePathAnchor(t, ctx, bt, kind)
	requireMarkerDelta(t, buf, builderServedMarker, 1, "baseline: the anchor serves",
		func() int64 { return nodeCountByKind(t, ctx, bt, kind) }, 1)

	rebuildsBefore := bloodtrail.TestingEngine(d).RebuildCount()
	fallbacksBefore := markerCount(buf, fallbackEnteredMarker)

	batchCtx, cancel := context.WithCancel(ctx)
	err := bt.BatchOperation(batchCtx, func(b graph.Batch) error {
		if err := b.CreateNode(graph.PrepareNode(graph.NewProperties().Set("objectid", "CANCELLED-BATCH-A"), kind)); err != nil {
			return err
		}
		// Overflows the batch size of 1: A flushes, durably.
		if err := b.CreateNode(graph.PrepareNode(graph.NewProperties().Set("objectid", "CANCELLED-BATCH-B"), kind)); err != nil {
			return err
		}
		cancel() // the sink is aborted
		return batchCtx.Err()
	}, graph.WithBatchSize(1))
	cancel()
	if err == nil {
		t.Fatalf("the batch reported success")
	}

	pgCount := nodeCountByKind(t, ctx, oracle, kind)
	t.Logf("postgresql holds %d node(s) of the kind after the aborted batch", pgCount)

	fallbacks := markerCount(buf, fallbackEnteredMarker) - fallbacksBefore
	waitForBootLoad(t, d)
	rebuilds := bloodtrail.TestingEngine(d).RebuildCount() - rebuildsBefore
	if fallbacks != 0 || rebuilds != 0 {
		t.Fatalf("an aborted batch whose flushed chunks are known durable cost %d fallback(s) and %d full rebuild(s)\ncaptured log tail:\n%s",
			fallbacks, rebuilds, logTail(buf.String(), 1500))
	}
	// And the replica serves what the aborted batch landed.
	requireMarkerDelta(t, buf, builderServedMarker, 1, "after the aborted batch",
		func() int64 { return nodeCountByKind(t, ctx, bt, kind) }, pgCount)
}

// TestWriteCancelledBeforeItsFirstStatementKeepsTheSnapshotFile covers a
// write transaction whose caller goes away between a read and the first
// write (an API request whose client disconnects, or BloodHound shutting
// down mid-analysis). The bump must not run on the cancelled context: its
// UPDATE would never be sent, and the failure would count as a genuine bump
// failure -- the snapshot file deleted, a trust generation opened and a
// rebuild started -- although the same cancelled context guarantees the
// write itself cannot land.
func TestWriteCancelledBeforeItsFirstStatementKeepsTheSnapshotFile(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	buf := installLogCapture(t)
	ctx := context.Background()

	oracle, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, oracle)
	kind := graph.StringKind("CancelledBumpNode")

	dir := t.TempDir()
	t.Setenv("BLOODTRAIL_SNAPSHOT_DIR", dir)

	bt, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = bt.Close(ctx) })
	d := bt.(*bloodtrail.Driver)
	if err := bt.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	waitForBootLoad(t, d)
	seedWritePathAnchor(t, ctx, bt, kind)

	eng := bloodtrail.TestingEngine(d)
	if err := eng.SaveSnapshot(ctx); err != nil {
		t.Fatalf("save: %v", err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "graph-*.btsnap"))
	if len(files) != 1 {
		t.Fatalf("expected one snapshot file after the save, found %v\nlog:\n%s", files, logTail(buf.String(), 1500))
	}
	if !eng.WatermarkTrusted(ctx) {
		t.Fatalf("baseline: watermark not trusted")
	}
	rebuildsBefore := eng.RebuildCount()

	txCtx, cancel := context.WithCancel(ctx)
	werr := bt.WriteTransaction(txCtx, func(tx graph.Transaction) error {
		cancel() // the caller goes away before the first write
		_, err := tx.CreateNode(graph.NewProperties().Set("objectid", "CANCELLED-BUMP"), kind)
		return err
	})
	cancel()
	if werr == nil {
		t.Fatalf("the write succeeded on a cancelled context")
	}
	if got := nodeCountByKind(t, ctx, oracle, kind); got != 1 {
		t.Fatalf("postgresql holds %d node(s), want 1: the cancelled write landed", got)
	}

	_, statErr := os.Stat(files[0])
	deleted := os.IsNotExist(statErr)
	waitForBootLoad(t, d)
	time.Sleep(200 * time.Millisecond) // let a requested trust rebuild run and be counted
	rebuilds := eng.RebuildCount() - rebuildsBefore
	if deleted || rebuilds != 0 {
		t.Fatalf("a write that provably reached nothing (cancelled before its first statement): snapshot file deleted=%v, "+
			"full rebuilds triggered=%d\nlog tail:\n%s", deleted, rebuilds, logTail(buf.String(), 1500))
	}
}

// logTail is the last n bytes of s.
func logTail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}
