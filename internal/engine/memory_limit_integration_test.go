// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// seedLimitGraph fills an empty default graph with nodes nodes, one edge from
// each to the first, and an edge in ten more that names a node which does not
// exist.
func seedLimitGraph(t *testing.T, ctx context.Context, nodes int) (*pg.Driver, *pgxpool.Pool) {
	t.Helper()
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	graphtest.WipeGraph(t, pgDriver)
	edgeKind := graph.StringKind("LimitEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{fileBootKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	defaultGraph, _ := pgDriver.DefaultGraph()
	if _, err := pool.Exec(ctx, `insert into node (graph_id, kind_ids, properties)
		select $1, array[$2::smallint], jsonb_build_object('objectid', 'LIMIT-' || g, 'name', 'NODE' || g) from generate_series(1, $3) g`,
		defaultGraph.ID, kindIDByName(t, pool, fileBootKind.String()), nodes); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	if _, err := pool.Exec(ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, n.id, m.lo + d.missing, $2::smallint, '{}'::jsonb
		from node n, (select min(id) lo from node where graph_id = $1) m, (values (0), (1000000000)) d(missing)
		where n.graph_id = $1 and (d.missing = 0 or n.id % 10 = 0)`,
		defaultGraph.ID, kindIDByName(t, pool, edgeKind.String())); err != nil {
		t.Fatalf("seed edges: %v", err)
	}
	t.Cleanup(func() { graphtest.WipeGraph(t, pgDriver) })
	return pgDriver, pool
}

// newLimitedEngine is an Engine with a memory limit and a captured log.
func newLimitedEngine(pgDriver *pg.Driver, pool *pgxpool.Pool, dir string, limit uint64) (*Engine, *lockedBuffer) {
	buf := &lockedBuffer{}
	return New(pgDriver, pool, Config{
		Enabled: true, Dialect: graphtest.TestDialect(), SnapshotDir: dir, MemoryLimit: size.Size(limit),
		Log: slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}), buf
}

// loggedInt is the value of the integer attribute name in the one log line
// that has it, or -1.
func loggedInt(t *testing.T, log, name string) int {
	t.Helper()
	m := regexp.MustCompile(`\b` + name + `=(\d+)`).FindStringSubmatch(log)
	if m == nil {
		return -1
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestRebuildUnderAMemoryLimit: a load whose snapshot leaves room for a write
// under the limit is adopted, down to the byte, and one that does not is
// refused; when it is far over, before all of it has been read. Every refusal
// waits the long interval.
func TestRebuildUnderAMemoryLimit(t *testing.T) {
	ctx := context.Background()
	const nodes = 5000
	pgDriver, pool := seedLimitGraph(t, ctx, nodes)
	snap, err := LoadSnapshot(ctx, pgDriver, pool)
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if snap.EdgeCount() != nodes || snap.DroppedEdges != nodes/10 {
		t.Fatalf("the seeded graph has %d edges and %d dropped ones, want %d and %d", snap.EdgeCount(), snap.DroppedEdges, nodes, nodes/10)
	}
	need := snap.NeededBytes()

	for _, tc := range []struct {
		name  string
		limit uint64
		adopt bool
		early bool // refused before every node was read
	}{
		{"exactly what it needs", need, true, false},
		{"a byte less", need - 1, false, false},
		{"room for the base alone", snap.ApproxBytes(), false, false},
		{"a quarter", need / 4, false, true},
		{"next to nothing", 1, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng, buf := newLimitedEngine(pgDriver, pool, "", tc.limit)
			resetWatermarkTable(t, ctx, eng)
			defer stopEngineAndCloseWritePool(eng)

			adopted, err := eng.rebuildOnce(ctx, "manual")
			if err != nil || adopted != tc.adopt || eng.overBudget.Load() == tc.adopt {
				t.Fatalf("limit %d, need %d: adopted=%v err=%v overBudget=%v, want adopted=%v; log:\n%s", tc.limit, need, adopted, err, eng.overBudget.Load(), tc.adopt, buf.String())
			}
			if tc.adopt {
				return
			}
			if wait, _ := eng.loadRetryDelayAfter(err, fallbackRetryInterval); wait != fallbackBudgetRetryInterval {
				t.Errorf("the next load comes after %v, want %v", wait, fallbackBudgetRetryInterval)
			}
			if !strings.Contains(buf.String(), "bloodtrail: snapshot rebuild refused: exceeds memory limit") {
				t.Errorf("the refusal was not logged; log:\n%s", buf.String())
			}
			if read := loggedInt(t, buf.String(), "nodes"); read < 0 || tc.early != (read < nodes) {
				t.Errorf("refused after %d of %d nodes, want early=%v", read, nodes, tc.early)
			}
			if needed := loggedInt(t, buf.String(), "needed"); needed <= int(tc.limit) || needed > int(need) {
				t.Errorf("the refusal says the limit has to be at least %d; it is %d and the graph needs %d", needed, tc.limit, need)
			}
		})
	}
}

// TestFileBootUnderAMemoryLimit is the same for a snapshot file: refused from
// its size, without reading it, when that is enough to tell.
func TestFileBootUnderAMemoryLimit(t *testing.T) {
	ctx := context.Background()
	pgDriver, pool := seedLimitGraph(t, ctx, 5000)
	dir := t.TempDir()
	seedFileBootSnapshot(t, ctx, pgDriver, pool, dir)
	saved, _, err := snapshot.ReadSnapshotFile(snapshotFilePathFor(t, pgDriver, dir))
	if err != nil {
		t.Fatalf("ReadSnapshotFile: %v", err)
	}
	need := saved.NeededBytes()

	reads := 0
	readFile := readSnapshotFile
	readSnapshotFile = func(path string) (*snapshot.Snapshot, snapshot.Stamp, error) {
		reads++
		return readFile(path)
	}
	t.Cleanup(func() { readSnapshotFile = readFile })

	for _, tc := range []struct {
		name  string
		limit uint64
		adopt bool
		reads int
	}{
		{"exactly what it needs", need, true, 1},
		{"a byte less", need - 1, false, 1},
		{"a quarter", need / 4, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads = 0
			eng, buf := newLimitedEngine(pgDriver, pool, dir, tc.limit)
			defer stopEngineAndCloseWritePool(eng)
			eng.captureStartState(ctx)
			if adopted := eng.tryLoadSnapshotFile(ctx); adopted != tc.adopt || reads != tc.reads {
				t.Errorf("limit %d, need %d: adopted=%v after %d reads of the file, want %v after %d; log:\n%s", tc.limit, need, adopted, reads, tc.adopt, tc.reads, buf.String())
			}
			if !tc.adopt && !strings.Contains(buf.String(), "exceeds memory limit") {
				t.Errorf("the refusal does not name the limit; log:\n%s", buf.String())
			}
		})
	}
}

// TestWritesThatTripTheMemoryLimitDoNotEachCostALoad: the limit leaves room
// for the smallest write but not for an ordinary one, so every write that
// reaches a serving replica trips it. The first trip loads at once, as folding
// the write into the base may make it fit; the ones after it wait, and the
// operator is told once what to set.
func TestWritesThatTripTheMemoryLimitDoNotEachCostALoad(t *testing.T) {
	ctx := context.Background()
	pgDriver, pool := seedLimitGraph(t, ctx, 5000)
	snap, err := LoadSnapshot(ctx, pgDriver, pool)
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	eng, buf := newLimitedEngine(pgDriver, pool, "", snap.NeededBytes()+64)
	resetWatermarkTable(t, ctx, eng)
	defer stopEngineAndCloseWritePool(eng)
	adoptOneRebuild(t, ctx, eng)
	before := eng.RebuildCount()

	const writes = 10
	for i := range writes {
		counter, err := eng.BumpWatermark(ctx)
		if err != nil {
			t.Fatalf("BumpWatermark: %v", err)
		}
		// The new name is as long as the old one: the base stays as large.
		id := graph.ID(snap.GraphIDs[i])
		if _, err := pool.Exec(ctx, `update node set properties = jsonb_set(properties, '{name}', to_jsonb(reverse(properties->>'name'))) where id = $1`, id); err != nil {
			t.Fatalf("update: %v", err)
		}
		scope := NewWriteScope()
		scope.SetWatermark(counter)
		scope.Changes().RecordNodeID(id)
		eng.Apply(ctx, scope)

		// Until the load that this write started has been adopted, or waits. A
		// write that came during a load would have it repeated, which is not
		// what is counted here.
		for deadline := time.Now().Add(time.Minute); ; time.Sleep(5 * time.Millisecond) {
			if _, serving := eng.Fresh(); serving {
				break
			}
			if left, _ := eng.limitPause.remaining(); left > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("a minute after write %d the engine neither serves nor waits; log:\n%s", i+1, buf.String())
			}
		}
	}
	// The time for a load that did not wait to begin and be counted.
	time.Sleep(300 * time.Millisecond)

	log := buf.String()
	if trips := strings.Count(log, "applied view exceeds memory limit"); trips == 0 {
		t.Fatalf("no write tripped the limit; log:\n%s", log)
	}
	if loads := eng.RebuildCount() - before; loads != 1 {
		t.Errorf("%d writes cost %d loads of the whole graph, want 1", writes, loads)
	}
	if _, serving := eng.Fresh(); serving {
		t.Error("the engine serves from a replica the writes did not reach")
	}
	if told := strings.Count(log, "BLOODTRAIL_MEMORY_LIMIT"); told != 1 {
		t.Errorf("the log names BLOODTRAIL_MEMORY_LIMIT %d times, want once; log:\n%s", told, log)
	}
}
