// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// These tests pin the clean point (cleanpoint.go): at the end of an Apply
// that leaves no write open, the engine exports a PostgreSQL snapshot that
// holds exactly the state its View does, and a served answer captured on that
// View reads the rows that complete it inside that snapshot. While a later
// write is open, such an answer is served with the state from before the
// write -- a.v = r.v = 1 -- where it used to decline; it never mixes the
// View's a.v = 1 with PostgreSQL's r.v = 2.

// pathQuery is the shortest path a -[r]-> b -[s]-> c of the torn-read
// fixture.
func (f *tornReadFixture) pathQuery() recognize.PathQuery {
	return recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{f.a.ID}},
		End:       recognize.Endpoint{IDs: []graph.ID{f.c}},
		EdgeKinds: graph.Kinds{graph.StringKind("TornReadEdge")},
		Mode:      recognize.ModeAll,
	}
}

// servePath runs the fixture's shortest-path query and returns whether it
// was served and, if so, the path's a.v and r.v.
func (f *tornReadFixture) servePath(t *testing.T, ctx context.Context) (served bool, nodeV, relV any) {
	t.Helper()
	paths, served := f.eng.TryAllShortestPaths(ctx, heldPoolTx{}, f.pathQuery())
	if !served {
		return false, nil, nil
	}
	if len(paths) != 1 || len(paths[0].Nodes) != 3 || len(paths[0].Edges) != 2 {
		t.Fatalf("served %d paths (%v), want the one path a -> b -> c", len(paths), paths)
	}
	return true, paths[0].Nodes[0].Properties.Get("v").Any(), paths[0].Edges[0].Properties.Get("v").Any()
}

// applyNothing runs an Apply of a write that touched nothing: the end of an
// Apply with no write open, where a clean point is made.
func (f *tornReadFixture) applyNothing(ctx context.Context) {
	f.eng.Apply(ctx, NewWriteScope())
}

// wantServed fails t unless served is true with a.v and r.v both want.
func wantServed(t *testing.T, what string, served bool, nodeV, relV any, want float64) {
	t.Helper()
	if !served {
		t.Fatalf("%s: declined, want served with a.v = r.v = %v", what, want)
	}
	if toFloat(nodeV) != want || toFloat(relV) != want {
		t.Fatalf("%s: served a.v = %v, r.v = %v, want both %v", what, nodeV, relV, want)
	}
}

// wantNotTorn fails t if a served row mixes two states, and reports whether
// it was served.
func wantNotTorn(t *testing.T, what string, served bool, nodeV, relV any) bool {
	t.Helper()
	if served && toFloat(nodeV) != toFloat(relV) {
		t.Fatalf("%s: served a.v = %v with r.v = %v, a state PostgreSQL never held", what, nodeV, relV)
	}
	return served
}

// pairedNow reports whether the engine's current View has a clean point.
func pairedNow(e *Engine) bool {
	return e.cleanPointFor(e.snap.Load()) != nil
}

// exporterState reads the exporter's connection's backend pid and whether
// it holds an exported transaction.
func exporterState(e *Engine) (pid uint32, inTx bool) {
	x := &e.exporter
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.conn == nil {
		return 0, false
	}
	return x.conn.PgConn().PID(), x.inTx
}

// TestCleanPointServesThePreWriteStateWhileAWriteIsOpen is the point of the
// clean point: with a write committed in PostgreSQL and not yet applied,
// answers that need PostgreSQL's rows are served, whole, with the state the
// View holds.
func TestCleanPointServesThePreWriteStateWhileAWriteIsOpen(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	scope := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, scope, 2)

	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row while the write is open", served, nodeV, relV, 1)
	served, nodeV, relV = f.servePath(t, ctx)
	wantServed(t, "shortest path while the write is open", served, nodeV, relV, 1)

	f.eng.Apply(ctx, scope)
	served, nodeV, relV = f.serveRow(t, ctx)
	wantServed(t, "Cypher row once the write is applied", served, nodeV, relV, 2)
	served, nodeV, relV = f.servePath(t, ctx)
	wantServed(t, "shortest path once the write is applied", served, nodeV, relV, 2)

	if got := f.eng.CleanPointStats(); got.Made < 2 || got.SnapshotReads < 4 {
		t.Fatalf("CleanPointStats = %+v, want at least 2 made and 4 snapshot reads", got)
	}
}

// TestCleanPointServesAcrossAWriteCommittedDuringExecution places the write
// where the torn row came from: between the interpreter's run over the View
// and the read of the edge properties.
func TestCleanPointServesAcrossAWriteCommittedDuringExecution(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	var scope *WriteScope
	withWriteAfterExecute(t, func() {
		scope = f.openWrite(t, ctx)
		f.commitWrite(t, ctx, scope, 2)
	})
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row across a write committed during execution", served, nodeV, relV, 1)
	f.eng.Apply(ctx, scope)
}

// TestCleanPointReplacedUnderAReaderDeclines is a write that opens, commits
// and is applied between capture and the rows: the Apply's own clean point
// ends the transaction holding the reader's snapshot, the import is refused,
// and writeQuiet's path sees the Apply and declines. Never a torn row.
func TestCleanPointReplacedUnderAReaderDeclines(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	withWriteAfterExecute(t, func() {
		scope := f.openWrite(t, ctx)
		f.commitWrite(t, ctx, scope, 2)
		f.eng.Apply(ctx, scope)
	})
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row across an applied write", served, nodeV, relV) {
		t.Fatal("served a row whose clean point was replaced before its rows were read, want a decline")
	}
	if got := f.eng.CleanPointStats().ImportRefused; got != 1 {
		t.Fatalf("ImportRefused = %d, want 1", got)
	}
}

// TestCleanPointIsNotMadeWhenAWriteCommitsBeforeTheExport is the case the
// check after the export exists for: a write that opens and commits after
// Apply's first look at the write path and before the export is in the
// snapshot and not in the View. It is still counted open, so no clean point
// is made, and the reader declines rather than pairing a.v = 1 with r.v = 2.
func TestCleanPointIsNotMadeWhenAWriteCommitsBeforeTheExport(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	var scope *WriteScope
	f.eng.beforeSnapshotExport = func() {
		f.eng.beforeSnapshotExport = nil
		scope = f.openWrite(t, ctx)
		f.commitWrite(t, ctx, scope, 2)
	}
	f.applyNothing(ctx)
	if pairedNow(f.eng) {
		t.Fatal("made a clean point whose snapshot holds a write the View lacks")
	}
	if got := f.eng.CleanPointStats().Unclean; got != 1 {
		t.Fatalf("Unclean = %d, want 1", got)
	}
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row", served, nodeV, relV) {
		t.Fatal("served while the write is open with no clean point, want a decline")
	}
	if served, _, _ := f.servePath(t, ctx); served {
		t.Fatal("served a shortest path while the write is open with no clean point, want a decline")
	}

	f.eng.Apply(ctx, scope)
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row once the write is applied", served, nodeV, relV, 2)
}

// TestCleanPointIsNotMadeWhenAWriteOpensAfterTheExport is a write that opens
// between the export and the check: it is not in the snapshot yet, but the
// check cannot tell, so no clean point is made either.
func TestCleanPointIsNotMadeWhenAWriteOpensAfterTheExport(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	var scope *WriteScope
	f.eng.afterSnapshotExport = func() {
		f.eng.afterSnapshotExport = nil
		scope = f.openWrite(t, ctx)
	}
	f.applyNothing(ctx)
	if pairedNow(f.eng) {
		t.Fatal("made a clean point while a write opened after the export")
	}
	if _, inTx := exporterState(f.eng); inTx {
		t.Fatal("the discarded snapshot is still held")
	}
	f.commitWrite(t, ctx, scope, 2)
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row", served, nodeV, relV) {
		t.Fatal("served while the write is open with no clean point, want a decline")
	}
	f.eng.Apply(ctx, scope)
}

// TestCleanPointAWriteAbandonedBeforeTheCheckDoesNotBlockIt is a write that
// opens before the export and is abandoned before the check: it committed
// nothing (ResolveAbandonedWrite's contract), so the clean point stands.
func TestCleanPointAWriteAbandonedBeforeTheCheckDoesNotBlockIt(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	var scope *WriteScope
	f.eng.beforeSnapshotExport = func() {
		f.eng.beforeSnapshotExport = nil
		scope = f.openWrite(t, ctx)
	}
	f.eng.afterSnapshotExport = func() {
		f.eng.afterSnapshotExport = nil
		f.eng.ResolveAbandonedWrite(ctx, scope)
	}
	f.applyNothing(ctx)
	if !pairedNow(f.eng) {
		t.Fatal("no clean point, want one: the only write open committed nothing")
	}
}

// TestCleanPointApplyWithAWriteOpen covers an Apply that ends with another
// write open: it makes no clean point; a clean point for a View it replaced
// is withdrawn and its snapshot released; one for the View it left current
// (it published nothing) stays, and serves.
func TestCleanPointApplyWithAWriteOpen(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	open := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, open, 2)

	// Published nothing: the clean point stays.
	f.applyNothing(ctx)
	if !pairedNow(f.eng) {
		t.Fatal("an Apply that published nothing withdrew the current View's clean point")
	}
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row with the clean point kept", served, nodeV, relV, 1)

	// Published a new View with the write still open: no clean point.
	other := f.openWrite(t, ctx)
	other.Changes().RecordNodeID(f.c)
	f.eng.Apply(ctx, other)
	if pairedNow(f.eng) {
		t.Fatal("made a clean point while a write was open")
	}
	if _, inTx := exporterState(f.eng); inTx {
		t.Fatal("the replaced View's snapshot is still held")
	}
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row", served, nodeV, relV) {
		t.Fatal("served with a write open and no clean point, want a decline")
	}

	f.eng.Apply(ctx, open)
	served, nodeV, relV = f.serveRow(t, ctx)
	wantServed(t, "Cypher row once the write is applied", served, nodeV, relV, 2)
}

// TestCleanPointFallsBackWhenTheExportFails: a connection or export refused
// (by PostgreSQL or a pooler) makes no clean point, so answers take
// writeQuiet's path; and no export is tried again for cleanPointRetryAfter.
func TestCleanPointFallsBackWhenTheExportFails(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	var attempts atomic.Int32
	orig := connectSnapshotExporter
	t.Cleanup(func() { connectSnapshotExporter = orig })
	connectSnapshotExporter = func(ctx context.Context, cc *pgx.ConnConfig) (*pgx.Conn, error) {
		attempts.Add(1)
		return nil, errors.New("refused by the test")
	}

	f.applyNothing(ctx)
	if pairedNow(f.eng) {
		t.Fatal("made a clean point although the export failed")
	}
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row with no write open", served, nodeV, relV, 1)

	scope := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, scope, 2)
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row", served, nodeV, relV) {
		t.Fatal("served with a write open and no clean point, want a decline")
	}
	f.eng.Apply(ctx, scope)
	f.applyNothing(ctx)
	if got := attempts.Load(); got != 1 {
		t.Fatalf("connection attempts = %d over three Applies, want 1 (no retry within cleanPointRetryAfter)", got)
	}
	if got := f.eng.CleanPointStats().ExportFailed; got != 1 {
		t.Fatalf("ExportFailed = %d, want 1", got)
	}
}

// TestCleanPointConnectsThroughThePoolsBeforeConnect: the exporter's
// connection is opened outside a pool, and must still run the pool's
// BeforeConnect. BloodHound sets one under enable_rds_iam_auth to put a fresh
// token into every new connection's config; the password in the pool's own
// config is the one it started with. A hook that fails makes no clean point.
func TestCleanPointConnectsThroughThePoolsBeforeConnect(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx) // creates the schema and the kinds

	cfg, err := pgxpool.ParseConfig(graphtest.PGAvailable(t))
	if err != nil {
		t.Fatal(err)
	}
	fresh := cfg.ConnConfig.Password
	cfg.ConnConfig.Password = "expired"
	var hookErr atomic.Pointer[error]
	cfg.BeforeConnect = func(_ context.Context, cc *pgx.ConnConfig) error {
		if err := hookErr.Load(); err != nil {
			return *err
		}
		cc.Password = fresh
		return nil
	}
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	open := func() *Engine {
		eng := New(f.pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
		t.Cleanup(func() {
			stopEngineAndCloseWritePool(eng)
			eng.CloseServeReadPool()
		})
		if err := eng.RebuildNow(ctx, "manual"); err != nil {
			t.Fatalf("RebuildNow: %v", err)
		}
		return eng
	}

	eng := open()
	eng.Apply(ctx, NewWriteScope())
	if !pairedNow(eng) {
		t.Fatalf("no clean point through a pool whose BeforeConnect supplies the password: %+v", eng.CleanPointStats())
	}

	refused := open()
	failure := errors.New("no token")
	hookErr.Store(&failure)
	refused.Apply(ctx, NewWriteScope())
	if st := refused.CleanPointStats(); pairedNow(refused) || st.ExportFailed != 1 {
		t.Fatalf("with a failing BeforeConnect: paired %v, %+v, want no pair and one failure", pairedNow(refused), st)
	}
}

// TestCleanPointFallsBackWhenTheImportIsRefused: a snapshot PostgreSQL will
// not import -- its exporter's backend gone (an idle-in-transaction timeout,
// a pooler dropping the session), or an import that reached another server
// -- sends the read down writeQuiet's path, and the next Apply makes a new
// clean point on a fresh connection.
func TestCleanPointFallsBackWhenTheImportIsRefused(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	pid, inTx := exporterState(f.eng)
	if pid == 0 || !inTx {
		t.Fatalf("exporter pid %d in transaction %v, want a held snapshot", pid, inTx)
	}
	killExporter(t, ctx, f.eng)

	// No write open: refused, then served on writeQuiet's path.
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row after the exporter died", served, nodeV, relV, 1)
	if got := f.eng.CleanPointStats(); got.ImportRefused != 1 || got.Released != 1 {
		t.Fatalf("CleanPointStats = %+v, want 1 import refused and 1 release: the snapshot is gone", got)
	}
	if pairedNow(f.eng) {
		t.Fatal("a clean point whose import was refused was not withdrawn")
	}
	// The release finds the dead connection and drops it.
	waitFor(t, 3*time.Second, "the dead exporter's connection dropped", func() bool {
		pid, _ := exporterState(f.eng)
		return pid == 0
	})

	// The refused pair's release finds the connection dead and drops it, or
	// the next Apply's export does; then an Apply connects afresh, before
	// it takes applyMu, and makes a clean point again.
	waitFor(t, 3*time.Second, "a clean point on a fresh connection", func() bool {
		f.applyNothing(ctx)
		return pairedNow(f.eng)
	})
	if newPID, _ := exporterState(f.eng); newPID == pid {
		t.Fatal("the exporter kept its dead connection")
	}

	// A snapshot identifier no backend exports, as an import routed to
	// another server sees it.
	f.eng.cleanPair.Store(&cleanPoint{view: f.eng.snap.Load(), id: "00000000-00000000-1"})
	scope := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, scope, 2)
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row", served, nodeV, relV) {
		t.Fatal("served with a write open and an unimportable snapshot, want a decline")
	}
	if served, _, _ := f.servePath(t, ctx); served {
		t.Fatal("served a shortest path with a write open and an unimportable snapshot, want a decline")
	}
	f.eng.Apply(ctx, scope)
	served, nodeV, relV = f.serveRow(t, ctx)
	wantServed(t, "Cypher row once the write is applied", served, nodeV, relV, 2)
}

// waitFor polls cond every 20 ms until it holds or within passes.
func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not within %v", what, within)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// backendState reads pid's state from pg_stat_activity ("" if none).
func backendState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pid uint32) string {
	t.Helper()
	var state string
	err := pool.QueryRow(ctx, "select coalesce(state, '') from pg_stat_activity where pid = $1", int32(pid)).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return ""
	}
	if err != nil {
		t.Fatalf("pg_stat_activity: %v", err)
	}
	return state
}

// TestCleanPointIdleClose: a snapshot held with no write open and no Apply
// running is released after the idle bound, and PostgreSQL stops holding it.
func TestCleanPointIdleClose(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.eng.cleanPointIdleClose = 200 * time.Millisecond
	f.eng.cleanPointHardCap = time.Minute
	f.applyNothing(ctx)

	pid, _ := exporterState(f.eng)
	if got := backendState(t, ctx, f.eng.pool, pid); got != "idle in transaction" {
		t.Fatalf("exporter backend state %q, want idle in transaction", got)
	}
	waitFor(t, 3*time.Second, "idle close", func() bool { _, inTx := exporterState(f.eng); return !inTx })
	if pairedNow(f.eng) {
		t.Fatal("clean point still paired after its snapshot was released")
	}
	if got := backendState(t, ctx, f.eng.pool, pid); got != "idle" {
		t.Fatalf("exporter backend state %q after the idle close, want idle", got)
	}
	if got := f.eng.CleanPointStats(); got.IdleClosed != 1 || got.HardCapped != 0 {
		t.Fatalf("CleanPointStats = %+v, want one idle close", got)
	}
}

// TestCleanPointIsHeldWhileAnApplyRuns: an Apply running is not idle -- its
// read-back is when the snapshot serves most -- so the idle close waits.
func TestCleanPointIsHeldWhileAnApplyRuns(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.eng.cleanPointIdleClose = 100 * time.Millisecond
	f.eng.cleanPointHardCap = time.Minute
	f.applyNothing(ctx)

	f.eng.applyMu.Lock()
	time.Sleep(400 * time.Millisecond)
	if _, inTx := exporterState(f.eng); !inTx {
		f.eng.applyMu.Unlock()
		t.Fatal("released the snapshot while an Apply held applyMu")
	}
	f.eng.applyMu.Unlock()
	waitFor(t, 3*time.Second, "idle close after the Apply", func() bool { _, inTx := exporterState(f.eng); return !inTx })
}

// TestCleanPointHardCap: while a write stays open the snapshot is what
// serves, so the idle close does not end it; the hard cap does.
func TestCleanPointHardCap(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.eng.cleanPointIdleClose = 100 * time.Millisecond
	f.eng.cleanPointHardCap = 800 * time.Millisecond
	f.applyNothing(ctx)

	scope := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, scope, 2)
	time.Sleep(400 * time.Millisecond)
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row past the idle bound with a write open", served, nodeV, relV, 1)

	waitFor(t, 3*time.Second, "hard cap", func() bool { _, inTx := exporterState(f.eng); return !inTx })
	if got := f.eng.CleanPointStats(); got.HardCapped != 1 {
		t.Fatalf("CleanPointStats = %+v, want one hard cap", got)
	}
	if served, nodeV, relV := f.serveRow(t, ctx); wantNotTorn(t, "Cypher row", served, nodeV, relV) {
		t.Fatal("served with a write open after the hard cap, want a decline")
	}
	f.eng.Apply(ctx, scope)
}

// TestCleanPointConnections pins the clean point's connection accounting:
// the exporter is a connection of its own, so with every connection of
// BloodHound's pool held an Apply still makes a clean point and reads inside
// it are served; and those reads run on the serving pool, never more than
// its four connections, each read holding one and waiting for nothing else.
func TestCleanPointConnections(t *testing.T) {
	ctx := context.Background()
	dsn := graphtest.PGAvailable(t)
	nodeKind, edgeKind := graph.StringKind("CleanPointNode"), graph.StringKind("CleanPointEdge")

	other, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, other)
	if _, err := other.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	var a, b, c *graph.Node
	var r *graph.Relationship
	if err := other.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var err error
		if a, err = tx.CreateNode(graph.AsProperties(map[string]any{"name": "a", "v": 1}), nodeKind); err != nil {
			return err
		}
		if b, err = tx.CreateNode(graph.AsProperties(map[string]any{"name": "b"}), nodeKind); err != nil {
			return err
		}
		if c, err = tx.CreateNode(graph.AsProperties(map[string]any{"name": "c"}), nodeKind); err != nil {
			return err
		}
		if r, err = tx.CreateRelationshipByIDs(a.ID, b.ID, edgeKind, graph.AsProperties(map[string]any{"v": 1})); err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(b.ID, c.ID, edgeKind, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MaxConns, cfg.MinConns = 2, 0
	cfg.AfterConnect = pg.AfterPooledConnectionEstablished
	cfg.AfterRelease = pg.AfterPooledConnectionRelease
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	own := pg.NewDriver(size.Gibibyte, pool)
	if err := own.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	eng := New(own, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() {
		stopEngineAndCloseWritePool(eng)
		eng.CloseServeReadPool()
	})
	resetWatermarkTable(t, ctx, eng)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// Hold every connection of the engine's main pool from here on.
	acquiresBefore := pool.Stat().AcquireCount()
	for i := int32(0); i < cfg.MaxConns; i++ {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("hold connection %d: %v", i, err)
		}
		defer conn.Release()
	}
	acquiresHeld := pool.Stat().AcquireCount()
	if acquiresHeld != acquiresBefore+int64(cfg.MaxConns) {
		t.Fatalf("AcquireCount %d after holding %d, want %d", acquiresHeld, cfg.MaxConns, acquiresBefore+int64(cfg.MaxConns))
	}

	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	eng.Apply(rctx, NewWriteScope())
	if !pairedNow(eng) {
		t.Fatal("no clean point with BloodHound's pool saturated: the exporter must not need it")
	}

	// A write committed through the other driver, open and unapplied.
	scope := NewWriteScope()
	counter, err := eng.BumpWatermark(ctx)
	if err != nil {
		t.Fatalf("BumpWatermark: %v", err)
	}
	scope.SetWatermark(counter)
	scope.Changes().RecordNodeID(a.ID)
	scope.Changes().RecordEdgeID(r.ID)
	if err := other.WriteTransaction(ctx, func(tx graph.Transaction) error {
		a.Properties.Set("v", 2)
		if err := tx.UpdateNode(a); err != nil {
			return err
		}
		r.Properties.Set("v", 2)
		return tx.UpdateRelationship(r)
	}); err != nil {
		t.Fatalf("commit write: %v", err)
	}

	pq := recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{a.ID}},
		End:       recognize.Endpoint{IDs: []graph.ID{c.ID}},
		EdgeKinds: graph.Kinds{edgeKind},
		Mode:      recognize.ModeAll,
	}
	const readers = 16
	var wg sync.WaitGroup
	failures := make(chan string, 2*readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, served := eng.TryCypher(rctx, nil, "MATCH (a:CleanPointNode {name: 'a'})-[r:CleanPointEdge]->(b) RETURN a, r", nil)
			if !served {
				failures <- "Cypher row declined"
				return
			}
			defer result.Close()
			if !result.Next() {
				failures <- "Cypher served no row"
				return
			}
			values := result.Values()
			node, _ := values[0].(*graph.Node)
			rel, _ := values[1].(*graph.Relationship)
			if node == nil || rel == nil || toFloat(node.Properties.Get("v").Any()) != 1 || toFloat(rel.Properties.Get("v").Any()) != 1 {
				failures <- fmt.Sprintf("Cypher row %#v, want a.v = r.v = 1", values)
			}
			paths, served := eng.TryAllShortestPaths(rctx, heldPoolTx{}, pq)
			if !served || len(paths) != 1 {
				failures <- fmt.Sprintf("shortest path (%d paths, served %v), want one served", len(paths), served)
				return
			}
			if toFloat(paths[0].Nodes[0].Properties.Get("v").Any()) != 1 || toFloat(paths[0].Edges[0].Properties.Get("v").Any()) != 1 {
				failures <- "shortest path's a.v and r.v are not both 1"
			}
		}()
	}
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}

	eng.Apply(rctx, scope)
	if got := pool.Stat().AcquireCount(); got != acquiresHeld {
		t.Fatalf("BloodHound's pool was acquired %d more times by the clean point, its reads and an Apply, want 0", got-acquiresHeld)
	}
	eng.readPool.mu.Lock()
	servePool := eng.readPool.pool
	eng.readPool.mu.Unlock()
	if servePool == nil {
		t.Fatal("the serving pool was never created")
	}
	if got := servePool.Stat(); got.MaxConns() != serveReadPoolConns || got.TotalConns() > serveReadPoolConns {
		t.Fatalf("serving pool max %d total %d, want max %d and no more in use", got.MaxConns(), got.TotalConns(), serveReadPoolConns)
	}
	if !pairedNow(eng) {
		t.Fatal("no clean point after the write was applied")
	}
}

// TestCleanPointPanicLeavesNoPair: a panic while a clean point is being made
// is Apply's panic (fallBackOnApplyPanic): the engine falls back, the panic
// does not reach the writer, and no clean point is left behind.
func TestCleanPointPanicLeavesNoPair(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)
	if !pairedNow(f.eng) {
		t.Fatal("no clean point to start from")
	}
	f.eng.fallbackRebuilding.Store(true) // no recovery load: nothing here could run one

	f.eng.beforeSnapshotExport = func() { panic("while making a clean point") }
	var escaped any
	func() {
		defer func() { escaped = recover() }()
		f.applyNothing(ctx)
	}()
	if escaped != nil {
		t.Fatalf("the panic reached Apply's caller: %v", escaped)
	}
	if _, serving := f.eng.serveState(); serving {
		t.Fatal("engine still serving after Apply panicked")
	}
	if f.eng.cleanPair.Load() != nil {
		t.Fatal("a clean point survived the panic")
	}
}

// TestCleanPointServesExactlyWhatPostgreSQLReturns: an answer completed
// inside a clean point's snapshot is PostgreSQL's own answer -- rows, values,
// Go types, column names -- exactly as one completed outside it. With no
// write open the snapshot holds what PostgreSQL holds now, so the stock
// driver's answer to the same query is the oracle.
func TestCleanPointServesExactlyWhatPostgreSQLReturns(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)
	before := f.eng.CleanPointStats().SnapshotReads

	for _, q := range []string{
		"MATCH (a:TornReadNode {name: 'a'})-[r:TornReadEdge]->(b) RETURN a, r, b",
		"MATCH p = (a:TornReadNode {name: 'a'})-[:TornReadEdge*1..2]->(c) RETURN p",
	} {
		var served, oracle []string
		if err := f.pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			result, ok := f.eng.TryCypher(ctx, tx, q, nil)
			if !ok {
				return errors.New("declined")
			}
			var err error
			if served, err = renderMappedRows(result); err != nil {
				return err
			}
			oracle, err = renderMappedRows(tx.Query(q, map[string]any{}))
			return err
		}); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if fmt.Sprint(served) != fmt.Sprint(oracle) {
			t.Fatalf("%s\nserved: %v\noracle: %v", q, served, oracle)
		}
	}

	paths, ok := f.eng.TryAllShortestPaths(ctx, heldPoolTx{}, f.pathQuery())
	if !ok || len(paths) != 1 {
		t.Fatalf("TryAllShortestPaths = (%d paths, served %v), want one served", len(paths), ok)
	}
	oracle := oraclePathsByPair(t, ctx, f.pgDriver, []graph.ID{f.a.ID}, []graph.ID{f.c}, graph.Kinds{graph.StringKind("TornReadEdge")}, false)[[2]graph.ID{f.a.ID, f.c}]
	if len(oracle) != 1 {
		t.Fatalf("oracle has %d paths, want 1", len(oracle))
	}
	got, want := paths[0], oracle[0]
	for i := range want.Nodes {
		g, w := got.Nodes[i], want.Nodes[i]
		if g.ID != w.ID || fmt.Sprint(g.Kinds) != fmt.Sprint(w.Kinds) || typedProperties(g.Properties) != typedProperties(w.Properties) {
			t.Fatalf("node %d: served %d %v %s, PostgreSQL %d %v %s", i, g.ID, g.Kinds, typedProperties(g.Properties), w.ID, w.Kinds, typedProperties(w.Properties))
		}
	}
	for i := range want.Edges {
		g, w := got.Edges[i], want.Edges[i]
		if g.ID != w.ID || g.StartID != w.StartID || g.EndID != w.EndID || g.Kind != w.Kind || typedProperties(g.Properties) != typedProperties(w.Properties) {
			t.Fatalf("edge %d: served %d %v %s, PostgreSQL %d %v %s", i, g.ID, g.Kind, typedProperties(g.Properties), w.ID, w.Kind, typedProperties(w.Properties))
		}
	}

	if got := f.eng.CleanPointStats().SnapshotReads - before; got != 3 {
		t.Fatalf("%d answers read inside the snapshot, want all 3", got)
	}
}

// typedProperties renders properties as sorted key=type:value pairs, so an
// int64 and a float64 of the same value differ.
func typedProperties(properties *graph.Properties) string {
	if properties == nil {
		return "{}"
	}
	keys := make([]string, 0, len(properties.Map))
	for key := range properties.Map {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := "{"
	for _, key := range keys {
		out += fmt.Sprintf("%s=%T:%v ", key, properties.Map[key], properties.Map[key])
	}
	return out + "}"
}

// renderMappedRows renders each row of result the way a caller reads it,
// through its Mapper: column names, then every node (id, kinds, properties
// with their Go types), relationship (id, endpoints, kind, properties) and
// path, in order. Rows are sorted.
func renderMappedRows(result graph.Result) ([]string, error) {
	defer result.Close()
	var rows []string
	for result.Next() {
		row := fmt.Sprint(result.Keys())
		for _, v := range result.Values() {
			var (
				path graph.Path
				rel  graph.Relationship
				node graph.Node
			)
			switch {
			case result.Mapper().Map(v, &path) && len(path.Nodes) > 0:
				row += "|path"
				for _, n := range path.Nodes {
					row += fmt.Sprintf(" node %d %v %s", n.ID, n.Kinds, typedProperties(n.Properties))
				}
				for _, e := range path.Edges {
					row += fmt.Sprintf(" edge %d %d->%d %v %s", e.ID, e.StartID, e.EndID, e.Kind, typedProperties(e.Properties))
				}
			case result.Mapper().Map(v, &rel) && rel.StartID != rel.EndID:
				row += fmt.Sprintf("|edge %d %d->%d %v %s", rel.ID, rel.StartID, rel.EndID, rel.Kind, typedProperties(rel.Properties))
			case result.Mapper().Map(v, &node):
				row += fmt.Sprintf("|node %d %v %s", node.ID, node.Kinds, typedProperties(node.Properties))
			default:
				row += fmt.Sprintf("|%T %v", v, v)
			}
		}
		rows = append(rows, row)
	}
	if err := result.Error(); err != nil {
		return nil, err
	}
	sort.Strings(rows)
	return rows, nil
}

// TestCleanPointACancelledReadKeepsThePair: a read whose own request is
// cancelled before its snapshot import fails for its own reason, not the
// snapshot's, so it leaves the clean point for every other read.
func TestCleanPointACancelledReadKeepsThePair(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	rctx, cancel := context.WithCancel(ctx)
	withWriteAfterExecute(t, cancel)
	if _, served := f.eng.TryCypher(rctx, nil, "MATCH (a:TornReadNode {name: 'a'})-[r:TornReadEdge]->(b) RETURN a, r", nil); served {
		t.Fatal("served a request cancelled before its rows were read")
	}
	if !pairedNow(f.eng) {
		t.Fatal("a cancelled request withdrew the clean point")
	}
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row after the cancelled one", served, nodeV, relV, 1)
}

// panicOnNextQuery is a pgx tracer that, once armed, panics in the next
// query any connection made from its configuration starts.
type panicOnNextQuery struct{ armed atomic.Bool }

func (p *panicOnNextQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	if p.armed.CompareAndSwap(true, false) {
		panic("query interrupted by the test")
	}
	return ctx
}

func (*panicOnNextQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestCleanPointIsNeverMadeOnAPanickingApply pins why markCleanPoint is
// called only on Apply's normal returns. An Apply that panics in its
// read-back has already retired its write -- committed, never applied -- so
// the write path reads as quiet while the current View lacks that write: a
// snapshot exported then would pair the View with a state it does not hold
// (a.v = 1 from the View, r.v = 2 from PostgreSQL). Run from Apply's panic
// path -- deferred, say -- markCleanPoint would export exactly that; this
// test fails if it runs there at all.
func TestCleanPointIsNeverMadeOnAPanickingApply(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	// An engine over a pool whose connections -- and so the write path's,
	// made from its configuration -- carry the tracer.
	dsn := graphtest.PGAvailable(t)
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	tracer := &panicOnNextQuery{}
	cfg.ConnConfig.Tracer = tracer
	cfg.AfterConnect = pg.AfterPooledConnectionEstablished
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	own := pg.NewDriver(size.Gibibyte, pool)
	if err := own.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	eng := New(own, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() {
		stopEngineAndCloseWritePool(eng)
		eng.CloseServeReadPool()
	})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	eng.Apply(ctx, NewWriteScope())
	if eng.cleanPointFor(eng.snap.Load()) == nil {
		t.Fatal("no clean point to start from")
	}
	eng.fallbackRebuilding.Store(true) // no recovery load: nothing here should run one

	// The write: counted, committed, then applied by an Apply that panics
	// in its read-back.
	scope := NewWriteScope()
	counter, err := eng.BumpWatermark(ctx)
	if err != nil {
		t.Fatalf("BumpWatermark: %v", err)
	}
	scope.SetWatermark(counter)
	f.commitWrite(t, ctx, scope, 2)

	made := eng.CleanPointStats().Made
	exported := false
	eng.beforeSnapshotExport = func() { exported = true }
	tracer.armed.Store(true)
	var escaped any
	func() {
		defer func() { escaped = recover() }()
		eng.Apply(ctx, scope)
	}()
	tracer.armed.Store(false)

	if escaped != nil {
		t.Fatalf("Apply's panic reached its caller: %v", escaped)
	}
	if _, serving := eng.serveState(); serving {
		t.Fatal("engine still serving after its Apply panicked in read-back")
	}
	if exported {
		t.Fatal("a snapshot was exported on Apply's panic path, where the write path reads as quiet while the View lacks the write")
	}
	if got := eng.CleanPointStats().Made; got != made {
		t.Fatalf("clean points made %d -> %d across a panicking Apply, want none", made, got)
	}
	if eng.cleanPair.Load() != nil {
		t.Fatal("a clean point is still paired after Apply panicked into fallback")
	}
}

// TestCleanPointConnectsOutsideApplyMu: the exporter's connection is made
// before Apply takes applyMu, so a slow connect holds up only the write that
// needed it, never every other write; and the clean point that write's
// Apply makes uses it.
func TestCleanPointConnectsOutsideApplyMu(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	connecting, release := make(chan struct{}), make(chan struct{})
	orig := connectSnapshotExporter
	t.Cleanup(func() { connectSnapshotExporter = orig })
	connectSnapshotExporter = func(ctx context.Context, cc *pgx.ConnConfig) (*pgx.Conn, error) {
		close(connecting)
		<-release
		return orig(ctx, cc)
	}

	applied := make(chan struct{})
	go func() {
		defer close(applied)
		f.applyNothing(ctx)
	}()
	<-connecting
	if !f.eng.applyMu.TryLock() {
		close(release)
		<-applied
		t.Fatal("applyMu is held while the exporter connects: a slow connect stalls every write")
	}
	f.eng.applyMu.Unlock()
	close(release)
	<-applied
	if !pairedNow(f.eng) {
		t.Fatal("no clean point on the connection made before the Apply took applyMu")
	}
}

// TestCleanPointExportIsOneRoundTrip: ending the previous snapshot,
// beginning the next transaction and exporting its snapshot go to
// PostgreSQL as one query, which is what the exporter's backend last ran.
func TestCleanPointExportIsOneRoundTrip(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)
	f.applyNothing(ctx) // a rotation: the previous snapshot is ended too

	pid, _ := exporterState(f.eng)
	var query string
	if err := f.eng.pool.QueryRow(ctx, "select query from pg_stat_activity where pid = $1", int32(pid)).Scan(&query); err != nil {
		t.Fatalf("pg_stat_activity: %v", err)
	}
	if want := "COMMIT; BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT pg_export_snapshot()"; query != want {
		t.Fatalf("the exporter's last query was %q, want the one-round-trip rotation %q", query, want)
	}
}

// TestCleanPointRetriesAfterARotationForTheSameView: an Apply that publishes
// nothing replaces the clean point, ending its snapshot, after a read took
// it; the read is refused, and retries once on the clean point that replaced
// it, which is paired with the same View and so holds the same state. Here
// a write commits after that rotation, so writeQuiet's path would decline.
func TestCleanPointRetriesAfterARotationForTheSameView(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	var scope *WriteScope
	withWriteAfterExecute(t, func() {
		f.applyNothing(ctx) // rotation, same View
		scope = f.openWrite(t, ctx)
		f.commitWrite(t, ctx, scope, 2)
	})
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row across a rotation", served, nodeV, relV, 1)
	if got := f.eng.CleanPointStats(); got.ImportRefused != 0 || got.WriteOpenReads != 1 {
		t.Fatalf("CleanPointStats = %+v, want no import refused in the end and one read with a write open", got)
	}
	f.eng.Apply(ctx, scope)
}

// TestCleanPointWithdrawnWhenARebuildIsAdopted: a publication other than
// Apply's own withdraws the clean point and releases its snapshot.
func TestCleanPointWithdrawnWhenARebuildIsAdopted(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)
	if !pairedNow(f.eng) {
		t.Fatal("no clean point to start from")
	}
	if err := f.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	if f.eng.cleanPair.Load() != nil {
		t.Fatal("a rebuild's adoption left the clean point paired")
	}
	waitFor(t, 3*time.Second, "the withdrawn snapshot's release", func() bool {
		_, inTx := exporterState(f.eng)
		return !inTx
	})
}

// TestCleanPointAReadersOwnRefusalLeavesOthersTheSnapshot: a refusal that is
// one read's own -- here a failure before its import, as a connection of the
// serving pool that has failed gives -- stops new reads using the clean point
// but does not end its snapshot under another read that took the same clean
// point and has yet to import it.
func TestCleanPointAReadersOwnRefusalLeavesOthersTheSnapshot(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)
	scope := f.openWrite(t, ctx) // open throughout: writeQuiet's path declines
	f.commitWrite(t, ctx, scope, 2)

	// Reader B executes over the View, then waits before its rows are read.
	inB, proceed := make(chan struct{}), make(chan struct{})
	var executions atomic.Int32
	orig := executeCypher
	t.Cleanup(func() { executeCypher = orig })
	executeCypher = func(env *interpret.Env, q *interpret.Query, b interpret.Budgets) (*interpret.ResultSet, error) {
		rs, err := orig(env, q, b)
		if executions.Add(1) == 1 {
			close(inB)
			<-proceed
		}
		return rs, err
	}
	// The first import, reader A's, fails for A's own reason.
	var imports atomic.Int32
	f.eng.beforeSnapshotImport = func() error {
		if imports.Add(1) == 1 {
			return errors.New("this read's connection failed")
		}
		return nil
	}

	type row struct {
		served     bool
		nodeV, rel any
	}
	readerB := make(chan row, 1)
	go func() {
		result, served := f.eng.TryCypher(ctx, nil, "MATCH (a:TornReadNode {name: 'a'})-[r:TornReadEdge]->(b) RETURN a, r", nil)
		if !served {
			readerB <- row{}
			return
		}
		defer result.Close()
		var out row
		if result.Next() {
			values := result.Values()
			node, _ := values[0].(*graph.Node)
			rel, _ := values[1].(*graph.Relationship)
			if node != nil && rel != nil {
				out = row{true, node.Properties.Get("v").Any(), rel.Properties.Get("v").Any()}
			}
		}
		readerB <- out
	}()
	<-inB

	if served, _, _ := f.serveRow(t, ctx); served {
		t.Fatal("reader A was served although its import failed and a write is open")
	}
	if pairedNow(f.eng) {
		t.Fatal("reader A's refusal left the clean point to new reads")
	}
	time.Sleep(200 * time.Millisecond) // a release, had one started, ends the snapshot meanwhile
	if _, inTx := exporterState(f.eng); !inTx {
		close(proceed)
		<-readerB
		t.Fatal("reader A's own refusal ended the snapshot under reader B")
	}
	if got := f.eng.CleanPointStats().Released; got != 0 {
		t.Fatalf("Released = %d, want 0", got)
	}

	close(proceed)
	b := <-readerB
	wantServed(t, "reader B, holding the same clean point", b.served, b.nodeV, b.rel, 1)
	f.eng.Apply(ctx, scope)
}

// levelRecorder records every log record a handler is given.
type levelRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (r *levelRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *levelRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec)
	return nil
}
func (r *levelRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *levelRecorder) WithGroup(string) slog.Handler      { return r }

// count is how many records at level carried message.
func (r *levelRecorder) count(level slog.Level, message string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, rec := range r.records {
		if rec.Level == level && rec.Message == message {
			n++
		}
	}
	return n
}

// killExporter terminates the exporter's backend, as an idle-in-transaction
// timeout or a pooler dropping the session does, and returns once it has
// exited: pg_terminate_backend only signals the backend unless given a
// timeout to wait for it (PostgreSQL 14 and later), and an Apply that ran
// before it died could still export on it.
func killExporter(t *testing.T, ctx context.Context, e *Engine) {
	t.Helper()
	pid, _ := exporterState(e)
	if pid == 0 {
		t.Fatal("no exporter connection to kill")
	}
	var terminated bool
	if err := e.pool.QueryRow(ctx, "select pg_terminate_backend($1, 5000)", int32(pid)).Scan(&terminated); err != nil {
		t.Fatalf("terminate the exporter: %v", err)
	}
	if !terminated {
		t.Fatalf("the exporter's backend %d did not exit within 5 s", pid)
	}
}

// TestCleanPointExportFailureWarnsAtMostEvery30Seconds: an exporter whose
// connection keeps being closed under it (an idle-in-transaction timeout,
// say) fails an export on every Apply that finds it dead, with successful
// exports on fresh connections in between; that says so at Warn once per
// 30 s, not once per failure.
func TestCleanPointExportFailureWarnsAtMostEvery30Seconds(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	logs := &levelRecorder{}
	f.eng.cfg.Log = slog.New(logs)
	f.applyNothing(ctx)

	for round := 0; round < 2; round++ {
		killExporter(t, ctx, f.eng)
		f.applyNothing(ctx) // finds the connection dead: no clean point, a failure logged
		if pairedNow(f.eng) {
			t.Fatalf("round %d: a clean point on a dead connection", round)
		}
		f.applyNothing(ctx) // connects afresh before taking applyMu, and exports
		if !pairedNow(f.eng) {
			t.Fatalf("round %d: no clean point on the fresh connection", round)
		}
	}
	const warn, debug = "bloodtrail: could not export a PostgreSQL snapshot for served reads", "bloodtrail: clean point export failed"
	if w, d := logs.count(slog.LevelWarn, warn), logs.count(slog.LevelDebug, debug); w != 1 || d != 1 {
		t.Fatalf("two failures 30 s apart at most logged %d Warn and %d Debug lines, want 1 and 1", w, d)
	}
}

// TestCleanPointCollapseInsideApplyReleasesNothingEarly: an Apply that
// collapses the segment stack publishes the collapsed View and then makes
// its clean point for it; the collapse itself withdraws nothing, so no
// release races markCleanPoint for the exporter under applyMu.
func TestCleanPointCollapseInsideApplyReleasesNothingEarly(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)
	f.applyNothing(ctx)

	released := f.eng.CleanPointStats().Released
	for i := 0; i <= maxSegments; i++ {
		scope := f.openWrite(t, ctx)
		scope.Changes().RecordNodeID(f.c)
		f.eng.Apply(ctx, scope)
	}
	if got := f.eng.snap.Load().SegmentCount(); got > maxSegments {
		t.Fatalf("%d segments after %d published Applies: no collapse ran", got, maxSegments+1)
	}
	if !pairedNow(f.eng) {
		t.Fatal("no clean point for the collapsed View")
	}
	if got := f.eng.CleanPointStats().Released - released; got != 0 {
		t.Fatalf("%d clean points released early across the collapse, want 0", got)
	}
	scope := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, scope, 2)
	served, nodeV, relV := f.serveRow(t, ctx)
	wantServed(t, "Cypher row on the collapsed View with a write open", served, nodeV, relV, 1)
	f.eng.Apply(ctx, scope)
}

// connCapture is a pgx tracer that keeps every statement sent on the
// connections it is configured on, with the backend pid that ran it.
type connCapture struct {
	mu   sync.Mutex
	sent []capturedStatement
}

type capturedStatement struct {
	pid uint32
	sql string
}

func (c *connCapture) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, capturedStatement{pid: conn.PgConn().PID(), sql: data.SQL})
	return ctx
}

func (c *connCapture) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// take returns the statements captured since the last call, and forgets them.
func (c *connCapture) take() []capturedStatement {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.sent
	c.sent = nil
	return out
}

// TestCleanPointPathRowsUseTheEdgeLookupInsideTheSnapshot: a shortest path
// served from a clean point reads its rows inside the snapshot
// (readInViewSnapshot), and its edges there with the lookup by triple every
// other hydration uses -- the probe on the default graph's own edge partition
// (edgeTripleSQL) -- on the snapshot's connection. How to look them up is
// settled before that connection is taken: the layout's catalog read, not
// cached yet here, runs on a connection of its own, never inside the
// snapshot's transaction, which must wait for nothing while it holds its
// connection. A write is committed and still open, so the answer is servable
// only from the snapshot, and must show the state from before it.
func TestCleanPointPathRowsUseTheEdgeLookupInsideTheSnapshot(t *testing.T) {
	ctx := context.Background()
	f := openTornReadFixture(t, ctx)

	// The fixture's data, served by an engine whose pools -- the write
	// path's, the serving path's and the exporter's, all made from its
	// configuration -- report every statement with the backend that ran it.
	dsn := graphtest.PGAvailable(t)
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	capture := &connCapture{}
	cfg.ConnConfig.Tracer = capture
	cfg.AfterConnect = pg.AfterPooledConnectionEstablished
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	own := pg.NewDriver(size.Gibibyte, pool)
	if err := own.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	graphModel, ok := own.DefaultGraph()
	if !ok {
		t.Fatal("no default graph")
	}
	f.eng = New(own, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() {
		stopEngineAndCloseWritePool(f.eng)
		f.eng.CloseServeReadPool()
	})
	if err := f.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	f.applyNothing(ctx)
	if !pairedNow(f.eng) {
		t.Fatal("no clean point to start from")
	}
	if layout := f.eng.edgeKeys.layout.Load(); layout != nil {
		t.Fatalf("the edge key layout is cached (%v) before any lookup: the catalog read cannot be observed", *layout)
	}

	scope := f.openWrite(t, ctx)
	f.commitWrite(t, ctx, scope, 2)
	reads := f.eng.CleanPointStats().SnapshotReads
	capture.take()
	served, nodeV, relV := f.servePath(t, ctx)
	sent := capture.take()
	wantServed(t, "shortest path while the write is open", served, nodeV, relV, 1)
	if got := f.eng.CleanPointStats().SnapshotReads; got != reads+1 {
		t.Fatalf("snapshot reads went from %d to %d, want one more", reads, got)
	}

	// Each statement in the order sent, with whether its backend was inside
	// the snapshot's transaction then: from the statement importing the
	// snapshot to that backend's COMMIT or ROLLBACK. A pool hands the same
	// backend out again, so the backend alone does not say.
	partition := " FROM " + pgx.Identifier{graphModel.Partitions.Edge.Name}.Sanitize() + " p WHERE "
	inSnapshot := map[uint32]bool{}
	var imports, triples, catalog int
	for _, s := range sent {
		switch {
		case strings.Contains(s.sql, "SET TRANSACTION SNAPSHOT"):
			imports++
			inSnapshot[s.pid] = true
		case s.sql == "COMMIT" || s.sql == "ROLLBACK":
			inSnapshot[s.pid] = false
		case strings.HasPrefix(s.sql, edgeTripleStatementPrefix):
			triples++
			if !strings.Contains(s.sql, partition) {
				t.Errorf("the snapshot read looked edges up with\n%s\nwant it to read the partition %s", s.sql, graphModel.Partitions.Edge.Name)
			}
			if !inSnapshot[s.pid] {
				t.Errorf("an edge lookup by triple ran on backend %d outside the snapshot's transaction", s.pid)
			}
		case s.sql == edgeIndexCatalogQuery:
			catalog++
			if inSnapshot[s.pid] {
				t.Errorf("the edge key layout was read on backend %d inside the snapshot's transaction, which must wait for nothing while it holds its connection", s.pid)
			}
		}
	}
	if imports != 1 {
		t.Fatalf("%d statements imported the clean point's snapshot, want 1", imports)
	}
	if triples == 0 || catalog != 1 {
		t.Fatalf("the served path sent %d edge lookups by triple and %d layout reads, want at least one and exactly one", triples, catalog)
	}
	if layout := f.eng.edgeKeys.layout.Load(); layout == nil || !layout.known() {
		t.Fatalf("the layout read cached %v, want the unique key's", layout)
	}

	f.eng.Apply(ctx, scope)
}
