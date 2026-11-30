// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// offlineMainPool returns a pool that stands in for BloodHound's own: valid
// configuration, a host nothing answers on, and MinConns 0, so it is created
// without a connection ever being made. get only reads its configuration.
func offlineMainPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	cfg, err := pgxpool.ParseConfig("postgres://bloodtrail@127.0.0.1:1/bloodtrail?sslmode=disable")
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	cfg.MinConns, cfg.MinIdleConns = 0, 0

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// TestWritePathPoolLogsOnceWhenItFallsBackToTheMainPool pins that a write
// path that cannot get a pool of its own says so. The fallback is correct --
// a bump or read-back still has to run somewhere -- but it silently restores
// the hazard this pool exists to remove: those statements then draw a second
// connection from the pool their own caller may be holding one of, which is
// what made writers wait on each other at saturation. It is logged once, not
// once per statement, while the creation itself keeps being retried.
func TestWritePathPoolLogsOnceWhenItFallsBackToTheMainPool(t *testing.T) {
	main := offlineMainPool(t)

	createErr := errors.New("MaxSize must be >= 1")
	calls := 0
	original := newWritePathPool
	t.Cleanup(func() { newWritePathPool = original })
	newWritePathPool = func(context.Context, *pgxpool.Config) (*pgxpool.Pool, error) {
		calls++
		return nil, createErr
	}

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	var w writePathPool
	if got := w.get(main, log); got != main {
		t.Fatalf("get after a failed creation = %v, want the main pool", got)
	}
	if got := strings.Count(buf.String(), "the write path's own connection pool could not be created"); got != 1 {
		t.Fatalf("the failure was logged %d times, want 1:\n%s", got, buf.String())
	}
	if !strings.Contains(buf.String(), createErr.Error()) {
		t.Fatalf("the log line does not carry the error:\n%s", buf.String())
	}

	if got := w.get(main, log); got != main {
		t.Fatalf("second get after a failed creation = %v, want the main pool", got)
	}
	if got := strings.Count(buf.String(), "the write path's own connection pool could not be created"); got != 1 {
		t.Fatalf("the failure was logged %d times across two calls, want 1:\n%s", got, buf.String())
	}
	if calls != 2 {
		t.Fatalf("creation was attempted %d times, want one per call: a failure may be transient", calls)
	}
}

// TestWritePathPoolGetTolerance covers the two inputs get must survive with
// no pool of its own and nothing to log through: no main pool at all (a unit
// test's engine), and no logger.
func TestWritePathPoolGetTolerance(t *testing.T) {
	var w writePathPool
	if got := w.get(nil, slog.Default()); got != nil {
		t.Fatalf("get(nil main) = %v, want nil", got)
	}

	original := newWritePathPool
	t.Cleanup(func() { newWritePathPool = original })
	newWritePathPool = func(context.Context, *pgxpool.Config) (*pgxpool.Pool, error) {
		return nil, errors.New("boom")
	}

	main := offlineMainPool(t)
	if got := w.get(main, nil); got != main {
		t.Fatalf("get with a nil logger = %v, want the main pool", got)
	}
}

// TestPlanSafeExecMode pins the one replacement planSafeExecMode makes: pgx's
// default, which names every statement and so lets PostgreSQL settle on a
// generic plan, becomes a mode that sends the unnamed statement, and every
// mode a deployment chose instead is kept.
func TestPlanSafeExecMode(t *testing.T) {
	cases := []struct {
		mode         pgx.QueryExecMode
		descriptions int
		want         pgx.QueryExecMode
	}{
		{pgx.QueryExecModeCacheStatement, 512, pgx.QueryExecModeCacheDescribe},
		{pgx.QueryExecModeCacheStatement, 0, pgx.QueryExecModeDescribeExec},
		{pgx.QueryExecModeCacheDescribe, 512, pgx.QueryExecModeCacheDescribe},
		{pgx.QueryExecModeDescribeExec, 512, pgx.QueryExecModeDescribeExec},
		{pgx.QueryExecModeExec, 512, pgx.QueryExecModeExec},
		{pgx.QueryExecModeSimpleProtocol, 0, pgx.QueryExecModeSimpleProtocol},
	}
	for _, tc := range cases {
		cc := &pgx.ConnConfig{DefaultQueryExecMode: tc.mode, DescriptionCacheCapacity: tc.descriptions}
		if got := planSafeExecMode(cc); got != tc.want {
			t.Errorf("planSafeExecMode(%v, description cache %d) = %v, want %v", tc.mode, tc.descriptions, got, tc.want)
		}
	}
}

// TestWritePathPoolNeverNamesItsStatements pins that both pools a write-path
// statement can run on send it in a plan-safe mode: the pool get creates,
// through its connections' default, and the main pool it falls back to,
// through the mode db hands every statement -- without the main pool's own
// configuration changing.
func TestWritePathPoolNeverNamesItsStatements(t *testing.T) {
	main := offlineMainPool(t)
	if mode := main.Config().ConnConfig.DefaultQueryExecMode; mode != pgx.QueryExecModeCacheStatement {
		t.Fatalf("the main pool's default exec mode is %v, want pgx's default for this test to mean anything", mode)
	}

	var w writePathPool
	t.Cleanup(w.close)
	db := w.db(main, nil)
	if db.pool == main {
		t.Fatal("db fell back to the main pool")
	}
	if got := db.pool.Config().ConnConfig.DefaultQueryExecMode; got != pgx.QueryExecModeCacheDescribe || db.mode != got {
		t.Fatalf("own pool: default mode %v, db mode %v, want both %v", got, db.mode, pgx.QueryExecModeCacheDescribe)
	}

	w.close()
	db = w.db(main, nil)
	if db.pool != main || db.mode != pgx.QueryExecModeCacheDescribe {
		t.Fatalf("after close: pool is main = %v, mode %v; want main and %v", db.pool == main, db.mode, pgx.QueryExecModeCacheDescribe)
	}
	if mode := main.Config().ConnConfig.DefaultQueryExecMode; mode != pgx.QueryExecModeCacheStatement {
		t.Fatalf("the main pool's own default exec mode changed to %v", mode)
	}
}

// TestMainPoolFallbackReadsItsConfigurationOnce pins that a statement falling
// back to the main pool does not pay for its exec mode: pgxpool's Config
// deep-copies the pool's configuration, and the write path's and the serving
// path's fallbacks used to call it for every statement. The mode is read
// once per main pool, and is the one planSafeExecMode gives.
func TestMainPoolFallbackReadsItsConfigurationOnce(t *testing.T) {
	main := offlineMainPool(t)

	var w writePathPool
	w.close()
	var s serveReadPool
	s.close()
	for name, db := range map[string]func() planSafeDB{
		"write path": func() planSafeDB { return w.db(main, nil) },
		"serving":    func() planSafeDB { return s.get(main, nil) },
	} {
		got := db()
		if got.pool != main || got.mode != pgx.QueryExecModeCacheDescribe {
			t.Fatalf("%s fallback: pool is main = %v, mode %v; want main and %v", name, got.pool == main, got.mode, pgx.QueryExecModeCacheDescribe)
		}
		if allocs := testing.AllocsPerRun(100, func() { _ = db() }); allocs != 0 {
			t.Errorf("%s fallback: %v allocations per statement, want 0", name, allocs)
		}
	}
}
