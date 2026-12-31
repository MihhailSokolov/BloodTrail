// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// The tests in this file pin what happens when bloodtrail_watermark, or its
// one row, disappears under a running engine: the first write whose bump
// finds it gone has it made again before the load it causes, in a lineage of
// its own.

// watermarkLosses are the two ways the row can go.
var watermarkLosses = []struct{ name, sql string }{
	{"row deleted", "delete from bloodtrail_watermark"},
	{"table dropped", "drop table bloodtrail_watermark"},
}

// giveWatermarkBack restores the table for the tests after this one, however
// the caller leaves it.
func giveWatermarkBack(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	t.Cleanup(func() {
		New(nil, pool, Config{Log: testEngineLogger()}).ensureWatermarkTable(context.Background())
	})
}

// failBumpAndSettle is a write whose bump finds the row gone, as
// write_observer.go's ensureBumped and the driver's error branch handle one
// that then commits nothing: it opens a trust generation and settles it.
func failBumpAndSettle(t *testing.T, ctx context.Context, eng *Engine) {
	t.Helper()
	_, err := eng.BumpWatermark(ctx)
	if err == nil {
		t.Fatalf("setup: the bump found a row")
	}
	scope := NewWriteScope()
	eng.NoteWatermarkBumpFailure(ctx, scope, err)
	eng.settleWatermarkFailure(scope)
}

// watermarkRows reads every row of the table: how many there are, and the
// counter and lineage of the last.
func watermarkRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool) (rows int, counter uint64, lineage snapshot.Lineage) {
	t.Helper()
	r, err := pool.Query(ctx, "select counter, lineage from bloodtrail_watermark")
	if err != nil {
		t.Fatalf("read the watermark rows: %v", err)
	}
	defer r.Close()
	for r.Next() {
		var raw [16]byte
		if err := r.Scan(&counter, &raw); err != nil {
			t.Fatalf("scan a watermark row: %v", err)
		}
		lineage = snapshot.Lineage(raw)
		rows++
	}
	if err := r.Err(); err != nil {
		t.Fatalf("read the watermark rows: %v", err)
	}
	return rows, counter, lineage
}

// TestLostWatermarkIsRecreatedBeforeTheRecoveryLoad: one loss costs one
// rebuild. The rebuild makes the row again, in a new lineage and past every
// counter value drawn before, so the engine can prove itself converged, save
// again, and refuse the file saved before the loss.
func TestLostWatermarkIsRecreatedBeforeTheRecoveryLoad(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)

	for _, loss := range watermarkLosses {
		t.Run(loss.name, func(t *testing.T) {
			graphtest.WipeGraph(t, pgDriver)
			giveWatermarkBack(t, pool)
			dir := t.TempDir()
			seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)
			path := snapshotFilePathFor(t, pgDriver, dir)
			oldFile, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read the file saved before the loss: %v", err)
			}
			_, oldCounter, oldLineage := watermarkRows(t, ctx, pool)

			eng, buf := newLogCapturingEngine(pgDriver, pool, dir)
			defer eng.CloseWritePool()
			parkRebuildLoop(eng)
			adoptOneRebuild(t, ctx, eng)

			if _, err := pool.Exec(ctx, loss.sql); err != nil {
				t.Fatalf("%s: %v", loss.sql, err)
			}
			failBumpAndSettle(t, ctx, eng)
			adoptOneRebuild(t, ctx, eng)

			rows, counter, lineage := watermarkRows(t, ctx, pool)
			if rows != 1 {
				t.Fatalf("%d watermark rows, want 1", rows)
			}
			if lineage == oldLineage || lineage.IsZero() {
				t.Errorf("the recreated row is in lineage %s, the lost one was in %s; want a new one", lineage, oldLineage)
			}
			if counter <= oldCounter {
				t.Errorf("the recreated counter stands at %d, not past the %d handed out before", counter, oldCounter)
			}
			if got := eng.snap.Load().Base().WatermarkLineage; got != lineage {
				t.Errorf("the recovery load read lineage %s, want the new row's %s: the row must exist before the load", got, lineage)
			}
			if !eng.WatermarkTrusted(ctx) {
				t.Errorf("the rebuild did not restore trust in the counter:\n%s", buf.String())
			}

			// The next write bumps, resolves and can be vouched for.
			id := bootGapWrite(t, ctx, eng, "after-the-loss")
			if err := eng.SaveSnapshot(ctx); err != nil {
				t.Fatalf("SaveSnapshot after the loss: %v", err)
			}
			boot := func() (*Engine, string) {
				e, log := newLogCapturingEngine(pgDriver, pool, dir)
				e.captureStartState(ctx) // what Start does, in its order
				e.bootGap.activate()
				e.tryLoadSnapshotFile(ctx)
				return e, log.String()
			}
			fromNew, logged := boot()
			if view, serving := fromNew.Fresh(); !serving {
				t.Errorf("the file saved after the loss was not adopted:\n%s", logged)
			} else if _, ok := view.Dense(uint64(id)); !ok {
				t.Errorf("the file saved after the loss lacks the write made after it")
			}
			if err := os.WriteFile(path, oldFile, 0o600); err != nil {
				t.Fatalf("put the old file back: %v", err)
			}
			fromOld, logged := boot()
			if _, serving := fromOld.Fresh(); serving || !strings.Contains(logged, reasonLineageChanged) {
				t.Errorf("the file saved before the loss was not refused for its lineage:\n%s", logged)
			}
		})
	}
}

// TestRestoredWatermarkRowEndsTheOldLineage: the row is back by the time the
// rebuild looks, with the lineage and the counter it had some time ago -- put
// back from a dump, say. A file of that lineage must not become acceptable
// again.
func TestRestoredWatermarkRowEndsTheOldLineage(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	giveWatermarkBack(t, pool)
	dir := t.TempDir()
	seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)

	eng, _ := newLogCapturingEngine(pgDriver, pool, dir)
	defer eng.CloseWritePool()
	parkRebuildLoop(eng)
	adoptOneRebuild(t, ctx, eng)
	_, oldCounter, oldLineage := watermarkRows(t, ctx, pool)

	if _, err := pool.Exec(ctx, "delete from bloodtrail_watermark"); err != nil {
		t.Fatalf("delete the row: %v", err)
	}
	failBumpAndSettle(t, ctx, eng)
	if _, err := pool.Exec(ctx, "insert into bloodtrail_watermark (id, counter, lineage) values (1, 0, $1)", [16]byte(oldLineage)); err != nil {
		t.Fatalf("put the old row back: %v", err)
	}
	adoptOneRebuild(t, ctx, eng)

	rows, counter, lineage := watermarkRows(t, ctx, pool)
	if rows != 1 || lineage == oldLineage || counter <= oldCounter {
		t.Errorf("after the rebuild: %d rows, counter %d, lineage %s; want one row, past %d, in another lineage than %s", rows, counter, lineage, oldCounter, oldLineage)
	}
	if !eng.WatermarkTrusted(ctx) {
		t.Errorf("the rebuild did not restore trust in the counter")
	}
}

// TestTwoServersRecreateOneLostWatermark: every server of a database notices
// the loss on its own. However their rebuilds interleave, one row must come
// out of it, and neither may end the lineage the other has just started: a
// base loaded in it could then never be saved.
func TestTwoServersRecreateOneLostWatermark(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	giveWatermarkBack(t, pool)

	for _, loss := range watermarkLosses {
		t.Run(loss.name, func(t *testing.T) {
			for round := range 12 {
				New(nil, pool, Config{Log: testEngineLogger()}).ensureWatermarkTable(ctx)
				var servers [2]*Engine
				for i := range servers {
					servers[i], _ = newLogCapturingEngine(pgDriver, pool, t.TempDir())
					defer servers[i].CloseWritePool()
					parkRebuildLoop(servers[i])
					adoptOneRebuild(t, ctx, servers[i])
				}
				if _, err := pool.Exec(ctx, loss.sql); err != nil {
					t.Fatalf("%s: %v", loss.sql, err)
				}
				for _, s := range servers {
					failBumpAndSettle(t, ctx, s)
				}

				var wg sync.WaitGroup
				for _, s := range servers {
					wg.Go(func() {
						if err := s.RebuildNow(ctx, "manual"); err != nil {
							t.Errorf("round %d: RebuildNow: %v", round, err)
						}
					})
				}
				wg.Wait()

				rows, _, lineage := watermarkRows(t, ctx, pool)
				if rows != 1 {
					t.Fatalf("round %d: %d watermark rows, want 1", round, rows)
				}
				for i, s := range servers {
					if got := s.snap.Load().Base().WatermarkLineage; got != lineage {
						t.Fatalf("round %d: server %d loaded lineage %s, but the row is in %s", round, i, got, lineage)
					}
				}
			}
		})
	}
}

// creationRace makes the first statement that creates bloodtrail_watermark fail
// as it can when another server creates the table at the same moment. The row
// type of a table is created with it, and PostgreSQL looks for the table first
// and for the type after that. If the other server commits in between, the
// error is that the type exists. An enum of that name does the same without the
// timing, and is gone by the second attempt.
type creationRace struct {
	pool *pgxpool.Pool // not the traced one
	errs []error       // what each attempt ended in
}

type creationAttempt struct{}

func (r *creationRace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.Contains(data.SQL, "create table if not exists bloodtrail_watermark") {
		return ctx
	}
	return context.WithValue(ctx, creationAttempt{}, true)
}

func (r *creationRace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if ctx.Value(creationAttempt{}) == nil {
		return
	}
	if r.errs = append(r.errs, data.Err); len(r.errs) == 1 {
		_, _ = r.pool.Exec(ctx, "drop type bloodtrail_watermark")
	}
}

// TestCreatingTheWatermarkTableBesideAnotherServer: a server that loses the
// race for the table tries again, at start and when the table is lost while it
// runs. Giving up would leave a row nobody has checked, and a base in no
// lineage, which is never saved.
func TestCreatingTheWatermarkTableBesideAnotherServer(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	giveWatermarkBack(t, pool)

	for name, create := range map[string]func(*Engine){
		"at start": func(eng *Engine) { eng.ensureWatermarkTable(ctx) },
		"while it runs": func(eng *Engine) {
			failBumpAndSettle(t, ctx, eng)
			if err := eng.RebuildNow(ctx, "manual"); err != nil {
				t.Fatalf("RebuildNow: %v", err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, sql := range []string{"drop table if exists bloodtrail_watermark", "create type bloodtrail_watermark as enum ()"} {
				if _, err := pool.Exec(ctx, sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			race := &creationRace{pool: pool}
			cfg := pool.Config()
			cfg.ConnConfig.Tracer = race
			traced, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatalf("NewWithConfig: %v", err)
			}
			defer traced.Close()
			eng, buf := newLogCapturingEngine(pgDriver, traced, t.TempDir())
			defer stopEngineAndCloseWritePool(eng)
			parkRebuildLoop(eng)

			create(eng)

			var pgErr *pgconn.PgError
			if len(race.errs) == 0 || !errors.As(race.errs[0], &pgErr) || pgErr.Code != "42710" {
				t.Fatalf("setup: the attempts ended in %v, want the first in 42710", race.errs)
			}
			if len(race.errs) != 2 || race.errs[1] != nil {
				t.Fatalf("the attempts ended in %v, want a second that succeeds; log:\n%s", race.errs, buf.String())
			}
			if rows, _, lineage := watermarkRows(t, ctx, pool); rows != 1 || lineage.IsZero() {
				t.Errorf("%d watermark rows, the last in lineage %s; want one, in a lineage", rows, lineage)
			}
		})
	}
}

// TestLostWatermarkIsLeftAloneWhereTheEngineIsOff: an engine that is switched
// off, or whose dialect is not confirmed, loads nothing, and so has nothing to
// make the row for.
func TestLostWatermarkIsLeftAloneWhereTheEngineIsOff(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	giveWatermarkBack(t, pool)

	wrong := dialect.Legacy
	if graphtest.TestDialect() == dialect.Legacy {
		wrong = dialect.V1
	}
	for name, cfg := range map[string]Config{
		"engine off":        {Enabled: false, Dialect: graphtest.TestDialect()},
		"dialect refuted":   {Enabled: true, Dialect: wrong},
		"dialect not known": {Enabled: true, Dialect: dialect.Unknown},
	} {
		t.Run(name, func(t *testing.T) {
			cfg.Log = testEngineLogger()
			eng := New(pgDriver, pool, cfg)
			defer stopEngineAndCloseWritePool(eng)
			eng.ensureWatermarkTable(ctx)
			parkRebuildLoop(eng)
			if _, err := pool.Exec(ctx, "drop table bloodtrail_watermark"); err != nil {
				t.Fatalf("drop the table: %v", err)
			}
			failBumpAndSettle(t, ctx, eng)
			_ = eng.RebuildNow(ctx, "manual")

			var exists bool
			if err := pool.QueryRow(ctx, "select to_regclass('bloodtrail_watermark') is not null").Scan(&exists); err != nil {
				t.Fatalf("look for the table: %v", err)
			}
			if exists {
				t.Errorf("the table was created again")
			}
		})
	}
}

// TestLostWatermarkIsRecreatedOnlyOnce: a bump that failed on the missing row
// can be noted after another write's rebuild has made it again. The row must
// then stay as it is.
func TestLostWatermarkIsRecreatedOnlyOnce(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	giveWatermarkBack(t, pool)

	eng, buf := newLogCapturingEngine(pgDriver, pool, t.TempDir())
	defer eng.CloseWritePool()
	resetWatermarkTable(t, ctx, eng)
	parkRebuildLoop(eng)
	adoptOneRebuild(t, ctx, eng)
	if _, err := pool.Exec(ctx, "delete from bloodtrail_watermark"); err != nil {
		t.Fatalf("delete the row: %v", err)
	}
	failBumpAndSettle(t, ctx, eng)
	late := eng.watermarkLost.Load() // as another write's bump notes it
	failBumpAndSettle(t, ctx, eng)
	adoptOneRebuild(t, ctx, eng)
	_, counter, lineage := watermarkRows(t, ctx, pool)

	bootGapWrite(t, ctx, eng, "between")
	eng.watermarkLost.Store(late)
	adoptOneRebuild(t, ctx, eng)
	if rows, after, stays := watermarkRows(t, ctx, pool); rows != 1 || after != counter+1 || stays != lineage {
		t.Errorf("a later rebuild left %d rows, counter %d, lineage %s; want 1, %d, %s", rows, after, stays, counter+1, lineage)
	}
	if n := strings.Count(buf.String(), watermarkRecreatedMessage); n != 1 {
		t.Errorf("the recreation was logged %d times, want once:\n%s", n, buf.String())
	}
}
