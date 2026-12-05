// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// otherDialect is the vetted dialect d is not.
func otherDialect(t *testing.T, d dialect.Dialect) dialect.Dialect {
	t.Helper()
	switch d {
	case dialect.Legacy:
		return dialect.V1
	case dialect.V1:
		return dialect.Legacy
	default:
		t.Fatalf("the test binary's dawgs maps to dialect %s: nothing to confirm", d)
		return dialect.Unknown
	}
}

// TestCheckDialectConfirmsLinked: every probe agrees with the dialect the version table picked for
// the dawgs this test binary links, so the self-check passes and the engine stays on.
func TestCheckDialectConfirmsLinked(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)

	linked := graphtest.TestDialect()
	otherDialect(t, linked)
	version, _ := dialect.LinkedDawgsVersion()
	for _, o := range observeDialect(ctx, pgDriver, linked) {
		t.Logf("dawgs %s: %s: observed %s -> %s", version, o.probe, o.observed, o.verdict)
	}

	if mismatches := CheckDialect(ctx, pgDriver, linked); len(mismatches) != 0 {
		t.Fatalf("CheckDialect(%s) under dawgs %s = %d mismatches, want none:\n%s",
			linked, version, len(mismatches), strings.Join(mismatches, "\n"))
	}
}

// TestCheckDialectCatchesWrongTable: a version table that maps the linked dawgs to the other
// dialect is caught by several independent probes, each naming what it observed.
func TestCheckDialectCatchesWrongTable(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)

	wrong := otherDialect(t, graphtest.TestDialect())
	mismatches := CheckDialect(ctx, pgDriver, wrong)
	t.Logf("CheckDialect(%s):\n%s", wrong, strings.Join(mismatches, "\n"))
	if len(mismatches) < 2 {
		t.Fatalf("CheckDialect(%s) = %d mismatches, want at least 2:\n%s",
			wrong, len(mismatches), strings.Join(mismatches, "\n"))
	}
	for _, m := range mismatches {
		if !strings.Contains(m, "observed") {
			t.Errorf("mismatch %q does not name the observed value", m)
		}
	}
}

// TestCheckDialectFailsClosedWithoutPostgreSQL: a self-check that cannot reach PostgreSQL cannot
// confirm the dialect, so the value probes report mismatches rather than passing silently.
func TestCheckDialectFailsClosedWithoutPostgreSQL(t *testing.T) {
	mismatches := CheckDialect(context.Background(), pg.NewDriver(size.Gibibyte, unreachableEnginePool(t)), graphtest.TestDialect())
	if len(mismatches) < 2 {
		t.Fatalf("CheckDialect against an unreachable PostgreSQL = %d mismatches, want at least 2 (the value probes):\n%s",
			len(mismatches), strings.Join(mismatches, "\n"))
	}
}

// TestDialectValueProbesSeeTheCypherDecodePath pins the value probes to the decode path a served
// answer is compared against. The probes read constants through tx.Raw; a cypher property read
// through tx.Query must decode to exactly the same Go values. Both go through the pooled
// connection's JSON codecs (dawgs v1.0 installs number-preserving ones) and dawgs' queryResult
// (dawgs v0.x re-decodes a JSON string that looks like JSON), and the two dialects disagree on
// both.
func TestDialectValueProbesSeeTheCypherDecodePath(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	integer, text, err := probeJSONValues(ctx, pgDriver)
	if err != nil {
		t.Fatalf("probeJSONValues: %v", err)
	}

	var wantInteger, wantText any
	switch graphtest.TestDialect() {
	case dialect.Legacy:
		wantInteger, wantText = float64(5), []any{float64(1)}
	case dialect.V1:
		wantInteger, wantText = int64(5), "[1]"
	default:
		t.Fatalf("unvetted dialect %s", graphtest.TestDialect())
	}
	if !reflect.DeepEqual(integer, wantInteger) || !reflect.DeepEqual(text, wantText) {
		t.Fatalf("probe values = (%T %v, %T %v), want (%T %v, %T %v)",
			integer, integer, text, text, wantInteger, wantInteger, wantText, wantText)
	}

	kind := graph.StringKind("DialectProbeNode")
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.AsProperties(map[string]any{"x": 5, "s": "[1]"}), kind)
		return err
	}); err != nil {
		t.Fatalf("create node: %v", err)
	}

	var cypherInteger, cypherText any
	if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(`MATCH (n:DialectProbeNode) RETURN n.x, n.s`, nil)
		defer result.Close()
		if !result.Next() {
			if err := result.Error(); err != nil {
				return err
			}
			return fmt.Errorf("no row")
		}
		values := result.Values()
		if len(values) != 2 {
			return fmt.Errorf("%d columns, want 2", len(values))
		}
		cypherInteger, cypherText = values[0], values[1]
		return result.Error()
	}); err != nil {
		t.Fatalf("cypher read: %v", err)
	}
	if !reflect.DeepEqual(cypherInteger, integer) || !reflect.DeepEqual(cypherText, text) {
		t.Fatalf("cypher read = (%T %v, %T %v), want the probe's (%T %v, %T %v)",
			cypherInteger, cypherInteger, cypherText, cypherText, integer, integer, text, text)
	}
}

// dialectMismatchMessage is the Error rejectDialect logs.
const dialectMismatchMessage = "bloodtrail: dawgs behaviour does not match the expected rules, engine disabled"

// newDialectCheckEngine builds an engine with dialect d over pgDriver and pool, logging at Debug
// into the returned buffer.
func newDialectCheckEngine(pgDriver *pg.Driver, pool *pgxpool.Pool, d dialect.Dialect, dir string) (*Engine, *lockedBuffer) {
	buf := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return New(pgDriver, pool, Config{Enabled: true, Dialect: d, SnapshotDir: dir, Log: logger}), buf
}

// dialectRetryMessage is what each run of the self-check that a probe could not finish logs.
const dialectRetryMessage = "bloodtrail: dawgs self-check could not run, will retry"

// refusingDialectPool is a pool on dsn whose new connections are refused while refusing holds,
// with a pg driver whose default graph resolved before refusing was set. It returns with refusing
// set and no connection left open, so a probe on it fails the way it does while PostgreSQL
// restarts, until the caller clears refusing.
func refusingDialectPool(t *testing.T, ctx context.Context, dsn string, refusing *atomic.Bool) (*pg.Driver, *pgxpool.Pool) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MinConns, cfg.MinIdleConns = 0, 0
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if refusing.Load() {
			return nil, errors.New("connection refused (injected by the test)")
		}
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, addr)
	}
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	pgDriver := pg.NewDriver(size.Gibibyte, pool)
	if err := pgDriver.SetDefaultGraph(ctx, graph.Graph{Name: graphtest.GraphName}); err != nil {
		t.Fatalf("set default graph: %v", err)
	}
	// Refuse first, then close what is open: a connection the pool opens on its own in between
	// would otherwise serve the probes.
	refusing.Store(true)
	deadline := time.Now().Add(10 * time.Second)
	for pool.Reset(); pool.Stat().TotalConns() > 0; pool.Reset() {
		if time.Now().After(deadline) {
			t.Fatalf("the pool still holds %d connection(s) after a reset", pool.Stat().TotalConns())
		}
		time.Sleep(10 * time.Millisecond)
	}
	return pgDriver, pool
}

// TestBootLoadRejectsTheDialectWhenProbesKeepErroring: once the default graph exists, a probe
// that cannot reach PostgreSQL is no verdict, so the boot load runs the check again on its backoff
// -- but only a bounded number of times. When every run errors, the last one rejects the dialect,
// logs it once, and the boot load stops: no load, and the rebuild-loop claim is released.
func TestBootLoadRejectsTheDialectWhenProbesKeepErroring(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	graphtest.OpenPG(t, dsn)

	var refusing atomic.Bool
	pgDriver, pool := refusingDialectPool(t, ctx, dsn, &refusing)

	const attempts = 3
	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	eng.dialectCheckAttemptsOverride = attempts
	eng.Start(ctx)
	defer stopEngineAndCloseWritePool(eng)

	requireBootLoadRejection(t, eng, buf, attempts-1)
}

// TestBootLoadRejectsTheDialectAtOnceWhenAProbeErrorCannotClear: a probe error no later run can
// get past -- here the pool is closed, which it stays -- is a verdict like any mismatch. The boot
// load rejects on the first run, without retrying.
func TestBootLoadRejectsTheDialectAtOnceWhenAProbeErrorCannotClear(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	graphtest.OpenPG(t, dsn)

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	pgDriver := pg.NewDriver(size.Gibibyte, pool)
	if err := pgDriver.SetDefaultGraph(ctx, graph.Graph{Name: graphtest.GraphName}); err != nil {
		t.Fatalf("set default graph: %v", err)
	}
	// The driver keeps its resolved default graph; every statement now fails, for good.
	pool.Close()

	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	eng.Start(ctx)
	defer stopEngineAndCloseWritePool(eng)

	requireBootLoadRejection(t, eng, buf, 0)
}

// requireBootLoadRejection waits for eng's boot load to reject its dialect and checks it got there
// after exactly retries runs logged as retried, with one rejection naming a probe error, no load,
// and its rebuild-loop claim released.
func requireBootLoadRejection(t *testing.T, eng *Engine, buf *lockedBuffer, retries int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !eng.dialectOff() {
		if time.Now().After(deadline) {
			t.Fatalf("the dialect was not rejected within 30s\nlog:\n%s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Ten of the boot load's shortest retry intervals: another run would have shown by now.
	time.Sleep(10 * fallbackRetryInterval)

	logged := buf.String()
	if n := strings.Count(logged, dialectRetryMessage); n != retries {
		t.Fatalf("want %d run(s) logged as retried before the rejection, got %d:\n%s", retries, n, logged)
	}
	if n := strings.Count(logged, dialectMismatchMessage); n != 1 || !strings.Contains(logged, "observed an error (") {
		t.Fatalf("want exactly one rejection naming the probe error, got %d:\n%s", n, logged)
	}
	if strings.Contains(logged, "boot load failed") || eng.RebuildCount() != 0 {
		t.Fatalf("the boot load went on to load (RebuildCount %d):\n%s", eng.RebuildCount(), logged)
	}
	if eng.fallbackRebuilding.Load() {
		t.Fatal("the boot load kept its claim on fallbackRebuilding after the rejection")
	}
	if view, _ := eng.Fresh(); view != nil {
		t.Fatal("a replica was published after the rejection")
	}
}

// TestBootLoadRetriesTheDialectCheckAfterAProbeError: a probe that cannot run because PostgreSQL
// refuses connections for a moment -- a reset, a restart -- must not turn the engine off. The
// boot load runs the check again, and once PostgreSQL answers it confirms the dialect and loads.
func TestBootLoadRetriesTheDialectCheckAfterAProbeError(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	graphtest.OpenPG(t, dsn)

	var refusing atomic.Bool
	pgDriver, pool := refusingDialectPool(t, ctx, dsn, &refusing)

	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	eng.Start(ctx)
	defer stopEngineAndCloseWritePool(eng)

	deadline := time.Now().Add(30 * time.Second)
	for !strings.Contains(buf.String(), dialectRetryMessage) {
		if time.Now().After(deadline) {
			t.Fatalf("the check never ran into the refused connection within 30s\nlog:\n%s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if eng.dialectOff() {
		t.Fatalf("one refused connection rejected the dialect:\n%s", buf.String())
	}
	refusing.Store(false)

	for eng.dialectState.Load() != dialectConfirmed || eng.snap.Load() == nil {
		if eng.dialectOff() || time.Now().After(deadline) {
			t.Fatalf("the dialect was not confirmed and loaded once PostgreSQL answered (state %d)\nlog:\n%s", eng.dialectState.Load(), buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Contains(buf.String(), dialectMismatchMessage) {
		t.Fatalf("a rejection was logged:\n%s", buf.String())
	}
}

// TestRebuildNowRunsTheDialectCheck: confirmation belongs to the engine, not to the boot load. A
// never-booted engine runs the self-check on its first RebuildNow, so a wrong dialect loads
// nothing; the linked dialect, over the same database, loads.
func TestRebuildNowRunsTheDialectCheck(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	linked := graphtest.TestDialect()
	control, _ := newDialectCheckEngine(pgDriver, pool, linked, "")
	defer stopEngineAndCloseWritePool(control)
	if err := control.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("control RebuildNow under %s: %v", linked, err)
	}
	if control.dialectState.Load() != dialectConfirmed || control.RebuildCount() != 1 || control.snap.Load() == nil {
		t.Fatalf("control: state %d, RebuildCount %d; want confirmed and one adopted load", control.dialectState.Load(), control.RebuildCount())
	}

	wrong := otherDialect(t, linked)
	eng, buf := newDialectCheckEngine(pgDriver, pool, wrong, "")
	defer stopEngineAndCloseWritePool(eng)
	if err := eng.RebuildNow(ctx, "manual"); !errors.Is(err, errDialectRejected) {
		t.Fatalf("RebuildNow under %s = %v, want errDialectRejected", wrong, err)
	}
	if eng.RebuildCount() != 0 || eng.snap.Load() != nil {
		t.Fatalf("RebuildCount %d, snapshot %v after a rejected dialect; want 0, nil", eng.RebuildCount(), eng.snap.Load())
	}
	if logged := buf.String(); strings.Count(logged, dialectMismatchMessage) != 1 || strings.Count(logged, "observed") < 2 {
		t.Fatalf("want one rejection with its mismatches:\n%s", logged)
	}
	if err := eng.RebuildNow(ctx, "manual"); !errors.Is(err, errDialectRejected) || strings.Count(buf.String(), dialectMismatchMessage) != 1 {
		t.Fatalf("a second RebuildNow = %v and re-ran the check:\n%s", err, buf.String())
	}
}

// TestSnapshotFileLoadRunsTheDialectCheck: the snapshot-file path is a load path too. A
// never-booted engine with a wrong dialect refuses a good file without publishing it; an engine
// with the linked dialect then adopts the same file.
func TestSnapshotFileLoadRunsTheDialectCheck(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	dir := t.TempDir()
	seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)

	wrong, buf := newDialectCheckEngine(pgDriver, pool, otherDialect(t, graphtest.TestDialect()), dir)
	defer stopEngineAndCloseWritePool(wrong)
	wrong.captureStartState(ctx)
	if wrong.tryLoadSnapshotFile(ctx) || wrong.snap.Load() != nil {
		t.Fatalf("a wrong dialect loaded the snapshot file:\n%s", buf.String())
	}
	if !wrong.dialectOff() || !strings.Contains(buf.String(), dialectMismatchMessage) {
		t.Fatalf("the file load did not run the self-check:\n%s", buf.String())
	}

	linked, linkedLog := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), dir)
	defer stopEngineAndCloseWritePool(linked)
	linked.captureStartState(ctx)
	if !linked.tryLoadSnapshotFile(ctx) {
		t.Fatalf("the linked dialect did not adopt the file, so the refusal above shows nothing:\n%s", linkedLog.String())
	}
}

// TestConfirmDialectCancelledLeavesItPending: a check cut short by its context decides nothing,
// so the next load runs it again.
func TestConfirmDialectCancelledLeavesItPending(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	pgDriver, pool := graphtest.OpenPG(t, dsn)

	eng, buf := newDialectCheckEngine(pgDriver, pool, graphtest.TestDialect(), "")
	defer stopEngineAndCloseWritePool(eng)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if eng.confirmDialect(cancelled) {
		t.Fatal("confirmDialect confirmed with a cancelled context")
	}
	if state := eng.dialectState.Load(); state != dialectPending || strings.Contains(buf.String(), dialectMismatchMessage) {
		t.Fatalf("state %d after a cancelled check, want pending with no rejection logged:\n%s", state, buf.String())
	}
	if !eng.confirmDialect(context.Background()) || eng.dialectState.Load() != dialectConfirmed {
		t.Fatalf("the next check did not confirm the linked dialect (state %d):\n%s", eng.dialectState.Load(), buf.String())
	}
}
