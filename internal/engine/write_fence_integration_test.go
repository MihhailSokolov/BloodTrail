// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// These tests stand in for a write call whose connection was lost: a
// statement of a session of their own writes the graph and is still running
// when Apply is handed the scope of the write, marked as the driver marks one
// whose outcome it could not learn.

// lateWriterKey is the advisory lock a lateWriter's statement waits for.
const lateWriterKey = 7215534

// lateWriter is one statement that copies a node under a new objectid and
// then, still running and uncommitted, waits until commit.
type lateWriter struct {
	lock *pgxpool.Conn
	done chan error
}

// startLateWriter returns once the statement is running and has written its
// row.
func startLateWriter(t *testing.T, pool *pgxpool.Pool, copyOf graph.ID, objectID string) *lateWriter {
	t.Helper()
	ctx := context.Background()
	lock, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if _, err := lock.Exec(ctx, `select pg_advisory_lock($1)`, lateWriterKey); err != nil {
		t.Fatalf("take the writer's lock: %v", err)
	}
	w := &lateWriter{lock: lock, done: make(chan error, 1)}
	go func() {
		_, err := pool.Exec(ctx, `with written as (
			insert into node (graph_id, kind_ids, properties)
			select graph_id, kind_ids, jsonb_build_object('objectid', $2::text) from node where id = $1 returning id
		) select pg_advisory_xact_lock_shared($3), id from written`, copyOf.Int64(), objectID, lateWriterKey)
		w.done <- err
	}()
	t.Cleanup(func() { w.commit(t) })
	deadline := time.Now().Add(20 * time.Second)
	for {
		var waiting bool
		if err := pool.QueryRow(ctx, `select exists (select from pg_locks where locktype = 'advisory' and objid = $1 and not granted
			and database = (select oid from pg_database where datname = current_database()))`, lateWriterKey).Scan(&waiting); err != nil {
			t.Fatalf("read the writer's state: %v", err)
		}
		if waiting {
			return w
		}
		if time.Now().After(deadline) {
			t.Fatal("the writer's statement did not start within 20s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// commit lets the statement finish, and returns once it has committed.
func (w *lateWriter) commit(t *testing.T) {
	t.Helper()
	if w.lock == nil {
		return
	}
	if _, err := w.lock.Exec(context.Background(), `select pg_advisory_unlock($1)`, lateWriterKey); err != nil {
		t.Errorf("release the writer's lock: %v", err)
	}
	w.lock.Release()
	w.lock = nil
	if err := <-w.done; err != nil {
		t.Errorf("the writer's statement failed: %v", err)
	}
}

// openFenceEngine seeds one node in an otherwise empty graph and returns an
// engine serving it, saving its snapshot files to dir. The late writer needs
// two connections of the pool for as long as it runs.
func openFenceEngine(t *testing.T, dir string) (*Engine, *lockedBuffer, *pg.Driver, *pgxpool.Pool, graph.ID) {
	t.Helper()
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	graphtest.WipeGraph(t, pgDriver)
	var seeded graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		n, err := tx.CreateNode(graph.NewProperties().Set("objectid", "seeded"), graph.StringKind("WriteFenceNode"))
		if err == nil {
			seeded = n.ID
		}
		return err
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	eng, logged := newLogCapturingEngine(pgDriver, pool, dir)
	resetWatermarkTable(t, ctx, eng)
	t.Cleanup(func() { stopEngineAndCloseWritePool(eng) })
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return eng, logged, pgDriver, pool, seeded
}

// unknownOutcomeScope is what the driver hands Apply after an upsert of
// objectID whose connection was lost.
func unknownOutcomeScope(t *testing.T, eng *Engine, objectID string) *WriteScope {
	t.Helper()
	scope := NewWriteScope()
	counter, err := eng.BumpWatermark(context.Background())
	if err != nil {
		t.Fatalf("BumpWatermark: %v", err)
	}
	scope.SetWatermark(counter)
	scope.Changes().RecordNodeObjectID(objectID)
	scope.NoteOutcomeUnknown()
	return scope
}

// servesObjectID reports whether the engine is serving, and serves a node
// under objectID.
func servesObjectID(eng *Engine, objectID string) (serving, held bool) {
	view, serving := eng.serveState()
	if !serving {
		return false, false
	}
	nodes, _ := view.NodesByObjectID(objectID)
	return true, len(nodes) == 1
}

// TestApplyWaitsForAWriteWhoseOutcomeIsUnknown: Apply reads the write's keys
// back only after the statement has committed, and then serves its row
// without having left serving or rebuilt anything.
func TestApplyWaitsForAWriteWhoseOutcomeIsUnknown(t *testing.T) {
	eng, logged, _, pool, seeded := openFenceEngine(t, "")
	rebuilds := eng.RebuildCount()
	scope := unknownOutcomeScope(t, eng, "late")
	writer := startLateWriter(t, pool, seeded, "late")

	applied := make(chan struct{})
	go func() { eng.Apply(context.Background(), scope); close(applied) }()
	select {
	case <-applied:
		t.Fatalf("Apply returned while the statement was still running:\n%s", logged.String())
	case <-time.After(2 * writeFenceSettle):
	}
	writer.commit(t)
	select {
	case <-applied:
	case <-time.After(5 * time.Second):
		t.Fatalf("Apply did not return within 5s of the commit:\n%s", logged.String())
	}
	if serving, held := servesObjectID(eng, "late"); !serving || !held {
		t.Fatalf("serving %v, holds the late row %v, want both:\n%s", serving, held, logged.String())
	}
	if got := eng.RebuildCount(); got != rebuilds {
		t.Fatalf("RebuildCount went from %d to %d, want no rebuild", rebuilds, got)
	}
	if _, converged := eng.WatermarkConverged(context.Background()); !converged {
		t.Fatal("the write is still counted as open")
	}
}

// TestUnconfirmedWriteStopsServingUntilItsTransactionEnds: past the fence's
// bound the caller gets its goroutine back and the engine stops serving. As
// long as the statement can still commit, no load is adopted, no file saved
// and the watermark not converged; once it has, the engine recovers by
// itself, with the row.
func TestUnconfirmedWriteStopsServingUntilItsTransactionEnds(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng, logged, _, pool, seeded := openFenceEngine(t, dir)
	eng.fences.bound = 2 * writeFenceSettle
	scope := unknownOutcomeScope(t, eng, "late")
	writer := startLateWriter(t, pool, seeded, "late")

	// A cancelled caller waits as long as any other.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	eng.Apply(cancelled, scope)
	if _, serving := eng.serveState(); serving {
		t.Fatalf("the engine serves although the statement can still commit:\n%s", logged.String())
	}

	attempts := eng.RebuildCount()
	loadCtx, cancelLoad := context.WithTimeout(ctx, time.Second)
	defer cancelLoad()
	if err := eng.RebuildNow(loadCtx, "manual"); err == nil {
		t.Error("a load ran to its end while the statement could still commit")
	}
	if got := eng.RebuildCount(); got != attempts {
		t.Errorf("RebuildCount went from %d to %d: a load began while the statement could still commit", attempts, got)
	}
	if _, serving := eng.serveState(); serving {
		t.Error("a load ended the fallback while the statement could still commit")
	}
	if _, converged := eng.WatermarkConverged(ctx); converged {
		t.Error("the watermark converged while the write was open")
	}
	_ = eng.SaveSnapshot(ctx)
	if files, err := os.ReadDir(dir); err != nil || len(files) > 0 {
		t.Errorf("snapshot files while the write was open: %v (error %v), want none", files, err)
	}

	writer.commit(t)
	waitForServing(t, eng)
	if _, held := servesObjectID(eng, "late"); !held {
		t.Fatalf("the recovered replica misses the row that committed late:\n%s", logged.String())
	}
	if _, converged := eng.WatermarkConverged(ctx); !converged {
		t.Error("the write is still counted as open after the recovery")
	}
	if err := eng.SaveSnapshot(ctx); err != nil {
		t.Errorf("SaveSnapshot: %v", err)
	}
	if files, _ := os.ReadDir(dir); len(files) != 1 {
		t.Errorf("snapshot files after the recovery: %v, want one", files)
	}
}

// TestLoadAdoptedDuringTheFenceStillGetsTheWrite: a load that runs while the
// fence holds a write back misses it. The write's own Apply, which comes
// after, brings it into whatever that load left.
func TestLoadAdoptedDuringTheFenceStillGetsTheWrite(t *testing.T) {
	ctx := context.Background()
	eng, logged, _, pool, seeded := openFenceEngine(t, "")
	scope := unknownOutcomeScope(t, eng, "late")
	writer := startLateWriter(t, pool, seeded, "late")
	applied := make(chan struct{})
	go func() { eng.Apply(ctx, scope); close(applied) }()
	time.Sleep(writeFenceSettle / 2)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	if _, held := servesObjectID(eng, "late"); held {
		t.Fatal("the load already holds the row; the test would be vacuous")
	}
	writer.commit(t)
	<-applied
	if serving, held := servesObjectID(eng, "late"); !serving || !held {
		t.Fatalf("serving %v, holds the late row %v, want both:\n%s", serving, held, logged.String())
	}
}

// TestDeferredWritesAreAllAppliedByOneGoroutine: more writes can be deferred
// while the first is waited for, and each of them has to be applied before
// the engine serves again.
func TestDeferredWritesAreAllAppliedByOneGoroutine(t *testing.T) {
	ctx := context.Background()
	eng, logged, _, pool, seeded := openFenceEngine(t, "")
	eng.fences.bound = 2 * writeFenceSettle
	// A write never waits for a statement that had been running before it
	// began, so the writes come first.
	var scopes []*WriteScope
	for i := 0; i < 3; i++ {
		scopes = append(scopes, unknownOutcomeScope(t, eng, "late"))
	}
	writer := startLateWriter(t, pool, seeded, "late")
	for _, scope := range scopes {
		eng.Apply(ctx, scope)
	}
	if n := goroutinesRunning("confirmDeferredWrites"); n != 1 {
		t.Errorf("%d goroutines confirm deferred writes, want 1", n)
	}
	if got := eng.inflightBumps.Load(); got != 3 {
		t.Errorf("%d writes are open, want 3", got)
	}
	writer.commit(t)
	waitForServing(t, eng)
	if _, held := servesObjectID(eng, "late"); !held {
		t.Fatalf("the recovered replica misses the row that committed late:\n%s", logged.String())
	}
	if _, converged := eng.WatermarkConverged(ctx); !converged {
		t.Error("a deferred write is still counted as open after the recovery")
	}
	waitForNoGoroutine(t, "confirmDeferredWrites")
}

// goroutinesRunning counts the goroutines with function on their stack.
func goroutinesRunning(function string) (n int) {
	buf := make([]byte, 1<<22)
	for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(stack, function+"(") {
			n++
		}
	}
	return n
}

func waitForNoGoroutine(t *testing.T, function string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for goroutinesRunning(function) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s is still running after 5s", function)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestStopEndsAFencedWrite: a shutdown cuts the fence short, ends its
// goroutine, and saves no file for a replica that may miss the write.
func TestStopEndsAFencedWrite(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// deferred stops the engine after the fence gave up rather than while
		// it holds the caller.
		deferred bool
	}{{"while the caller waits", false}, {"after the write was deferred", true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			eng, logged, _, pool, seeded := openFenceEngine(t, dir)
			if tc.deferred {
				eng.fences.bound = 2 * writeFenceSettle
			} else {
				eng.fences.bound = time.Minute
			}
			startLateWriter(t, pool, seeded, "late")
			applied := make(chan struct{})
			scope := unknownOutcomeScope(t, eng, "late")
			go func() { eng.Apply(ctx, scope); close(applied) }()
			if tc.deferred {
				<-applied
			} else {
				time.Sleep(2 * writeFenceSettle)
			}

			eng.Stop()
			stopped := time.Now()
			eng.AwaitOpenWrites(ctx)
			if waited := time.Since(stopped); waited > writeFenceShutdownGrace+time.Second {
				t.Errorf("the shutdown waited %v for the write, want about %v at most", waited, writeFenceShutdownGrace)
			}
			_ = eng.SaveSnapshot(ctx)
			select {
			case <-applied:
			case <-time.After(5 * time.Second):
				t.Fatalf("Apply still held its caller 5s after the shutdown:\n%s", logged.String())
			}
			waitForNoGoroutine(t, "confirmDeferredWrites")
			if _, serving := eng.serveState(); serving {
				t.Error("the engine serves although the statement can still commit")
			}
			if files, err := os.ReadDir(dir); err != nil || len(files) > 0 {
				t.Errorf("snapshot files: %v (error %v), want none", files, err)
			}
		})
	}
}

// TestShutdownSaveWaitsForACancelledWrite: a shutdown cancels the write that
// is running, whose outcome is settled a moment later. The save waits for it
// and writes the file.
func TestShutdownSaveWaitsForACancelledWrite(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng, logged, _, pool, seeded := openFenceEngine(t, dir)
	scope := unknownOutcomeScope(t, eng, "late")
	writer := startLateWriter(t, pool, seeded, "late")
	go eng.Apply(ctx, scope)

	eng.Stop()
	time.AfterFunc(2*writeFenceSettle, func() { writer.commit(t) })
	eng.AwaitOpenWrites(ctx)
	if err := eng.SaveSnapshot(ctx); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if files, _ := os.ReadDir(dir); len(files) != 1 {
		t.Fatalf("snapshot files: %v, want one:\n%s", files, logged.String())
	}
	if serving, held := servesObjectID(eng, "late"); !serving || !held {
		t.Fatalf("serving %v, holds the late row %v, want both", serving, held)
	}
}

// TestWriteFenceIsNotHeldUpByOtherSessions: the fence waits for transactions
// that can be the abandoned one, and for no other: a writer whose own
// transaction is open but idle (the caller may hold one), a statement that
// only reads, one that was already writing before the failed write began, and
// writers that never leave the database quiet.
func TestWriteFenceIsNotHeldUpByOtherSessions(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// open starts the other session and returns what ends it.
		open func(t *testing.T, pgDriver *pg.Driver, pool *pgxpool.Pool, seeded graph.ID) (end func())
	}{
		{"an idle transaction that wrote", func(t *testing.T, _ *pg.Driver, pool *pgxpool.Pool, seeded graph.ID) func() {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(ctx, `update node set properties = properties || '{"x": 1}' where id = $1`, seeded.Int64()); err != nil {
				t.Fatalf("update: %v", err)
			}
			return func() { _ = tx.Rollback(ctx) }
		}},
		{"a statement that reads the graph", func(t *testing.T, _ *pg.Driver, pool *pgxpool.Pool, _ graph.ID) func() {
			readCtx, stop := context.WithCancel(ctx)
			go func() { _, _ = pool.Exec(readCtx, `select pg_sleep(30) from node limit 1`) }()
			return stop
		}},
		{"a statement that was already writing", func(t *testing.T, _ *pg.Driver, pool *pgxpool.Pool, seeded graph.ID) func() {
			writer := startLateWriter(t, pool, seeded, "earlier")
			time.Sleep(writeFenceClockSlack + 200*time.Millisecond)
			return func() { writer.commit(t) }
		}},
		{"other writers, one after the other", func(t *testing.T, pgDriver *pg.Driver, _ *pgxpool.Pool, seeded graph.ID) func() {
			writeCtx, stop := context.WithCancel(ctx)
			for i := 0; i < 4; i++ {
				go func() {
					for writeCtx.Err() == nil {
						_ = pgDriver.WriteTransaction(writeCtx, func(tx graph.Transaction) error {
							for j := 0; j < 20; j++ {
								if err := tx.Nodes().Filter(query.Equals(query.NodeID(), seeded)).Update(graph.NewProperties().Set("x", j)); err != nil {
									return err
								}
							}
							return nil
						})
					}
				}()
			}
			return stop
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, logged, pgDriver, pool, seeded := openFenceEngine(t, "")
			rebuilds := eng.RebuildCount()
			end := tc.open(t, pgDriver, pool, seeded)
			defer end()
			time.Sleep(50 * time.Millisecond)

			began := time.Now()
			eng.Apply(ctx, unknownOutcomeScope(t, eng, "seeded"))
			took := time.Since(began)
			if _, serving := eng.serveState(); !serving || eng.RebuildCount() != rebuilds {
				t.Fatalf("the fence was held up by another session: serving %v, %d rebuilds, after %v:\n%s", serving, eng.RebuildCount()-rebuilds, took, logged.String())
			}
			t.Logf("the fence took %v", took)
		})
	}
}

// TestOrdinaryApplyTakesNoFenceLook: a write whose outcome is known pays
// nothing for the fence.
func TestOrdinaryApplyTakesNoFenceLook(t *testing.T) {
	eng, _, _, _, _ := openFenceEngine(t, "")
	looks := eng.fences.looks.Load()
	bootGapWrite(t, context.Background(), eng, "ordinary")
	if serving, held := servesObjectID(eng, "ordinary"); !serving || !held {
		t.Fatalf("serving %v, holds the row %v, want both", serving, held)
	}
	if got := eng.fences.looks.Load(); got != looks {
		t.Fatalf("an ordinary write looked at the server's transactions %d times, want none", got-looks)
	}
}

// TestFirstLoadWaitsForAnOrphanedWrite: a process that died left a statement
// running. The next process's first load must hold what it commits: nothing
// of this process will ever read it back.
func TestFirstLoadWaitsForAnOrphanedWrite(t *testing.T) {
	_, _, pgDriver, pool, seeded := openFenceEngine(t, "")
	writer := startLateWriter(t, pool, seeded, "late")

	next, logged := newLogCapturingEngine(pgDriver, pool, "")
	next.Start(context.Background())
	defer stopEngineAndCloseWritePool(next)
	time.Sleep(500 * time.Millisecond)
	if _, serving := next.serveState(); serving {
		t.Fatalf("the first load did not wait for the statement that was still writing:\n%s", logged.String())
	}
	if want := "the first load waits for a write PostgreSQL is still running"; !strings.Contains(logged.String(), want) {
		t.Fatalf("the log does not say why nothing is served yet, want %q:\n%s", want, logged.String())
	}
	writer.commit(t)
	waitForServing(t, next)
	if _, held := servesObjectID(next, "late"); !held {
		t.Fatalf("the first load misses the row that committed late:\n%s", logged.String())
	}
}

// TestFirstLoadDoesNotWaitForAnIdleTransaction: a transaction that wrote and
// is idle has a client that will end it, so it is no orphan, and it can stay
// open for as long as that client likes.
func TestFirstLoadDoesNotWaitForAnIdleTransaction(t *testing.T) {
	ctx := context.Background()
	_, _, pgDriver, pool, seeded := openFenceEngine(t, "")
	idle, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = idle.Rollback(ctx) }()
	if _, err := idle.Exec(ctx, `update node set properties = properties || '{"x": 1}' where id = $1`, seeded.Int64()); err != nil {
		t.Fatalf("update: %v", err)
	}

	next, _ := newLogCapturingEngine(pgDriver, pool, "")
	next.Start(ctx)
	defer stopEngineAndCloseWritePool(next)
	waitForServing(t, next)
}

// TestFirstLoadGoesOnWhenTheCatalogIsRefused: on a server that refuses the
// fence's catalog query, the replica still loads. The refusal is staged with
// a view that shadows pg_locks.
func TestFirstLoadGoesOnWhenTheCatalogIsRefused(t *testing.T) {
	ctx := context.Background()
	_, _, pgDriver, pool, _ := openFenceEngine(t, "")
	const drop = `drop schema if exists write_fence_test cascade`
	for _, sql := range []string{drop, `create schema write_fence_test`,
		`create view write_fence_test.pg_locks as select l.* from pg_catalog.pg_locks l where 1 / (l.pid - l.pid) = 0`} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	defer func() { _, _ = pool.Exec(ctx, drop) }()
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = "write_fence_test, pg_catalog, public"
	shadowed, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer shadowed.Close()

	eng, logged := newLogCapturingEngine(pgDriver, shadowed, "")
	defer stopEngineAndCloseWritePool(eng)
	if _, err := shadowed.Exec(ctx, `select from pg_locks`); err == nil {
		t.Fatal("the shadowed catalog answers; the test would be vacuous")
	}
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v\n%s", err, logged.String())
	}
	if serving, held := servesObjectID(eng, "seeded"); !serving || !held {
		t.Fatalf("serving %v, holds the seeded row %v, want both", serving, held)
	}
}

// TestFileBootReplaysAWriteThatCommitsLate: a write of the boot window fails
// with its outcome unknown while the snapshot file is being loaded. The file
// attempt waits for its fence as for any open write, and adopts the file with
// the row that committed late.
func TestFileBootReplaysAWriteThatCommitsLate(t *testing.T) {
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	graphtest.WipeGraph(t, pgDriver)
	dir := t.TempDir()
	saved := seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)

	eng, logged := newLogCapturingEngine(pgDriver, pool, dir)
	defer stopEngineAndCloseWritePool(eng)
	eng.captureStartState(ctx)
	eng.bootGap.activate()
	scope := unknownOutcomeScope(t, eng, "late")
	writer := startLateWriter(t, pool, saved, "late")
	go eng.Apply(ctx, scope)
	time.AfterFunc(3*writeFenceSettle, func() { writer.commit(t) })

	if !eng.tryLoadSnapshotFile(ctx) {
		t.Fatalf("the snapshot file was rejected:\n%s", logged.String())
	}
	if serving, held := servesObjectID(eng, "late"); !serving || !held {
		t.Fatalf("serving %v, holds the late row %v, want both:\n%s", serving, held, logged.String())
	}
	if got := eng.RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount = %d, want 0", got)
	}
}

// TestFileBootRefusesTheFileWhileAWriteIsDeferred: the same write, not
// settled within the fence's bound, costs the file, and the load that
// replaces it waits for the write.
func TestFileBootRefusesTheFileWhileAWriteIsDeferred(t *testing.T) {
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	graphtest.WipeGraph(t, pgDriver)
	dir := t.TempDir()
	saved := seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)

	eng, logged := newLogCapturingEngine(pgDriver, pool, dir)
	defer stopEngineAndCloseWritePool(eng)
	eng.fences.bound = 2 * writeFenceSettle
	eng.captureStartState(ctx)
	eng.bootGap.activate()
	scope := unknownOutcomeScope(t, eng, "late")
	writer := startLateWriter(t, pool, saved, "late")
	eng.Apply(ctx, scope)
	if eng.tryLoadSnapshotFile(ctx) {
		t.Fatalf("the snapshot file was adopted while a write could still commit:\n%s", logged.String())
	}
	writer.commit(t)
	waitForServing(t, eng)
	if _, held := servesObjectID(eng, "late"); !held {
		t.Fatalf("the replica misses the row that committed late:\n%s", logged.String())
	}
}
