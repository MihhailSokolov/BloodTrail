// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestKindDeleteOfMostOfTheGraphFallsBackInsteadOfStagingIt is BloodHound's
// "delete collected data" (datapipe/delete.go: DeleteNodesByKinds([Base],
// [MigrationData])) on a graph it removes nearly all of.
//
// Read-back re-reads every View node of the kind, every one comes back
// absent, and each is tombstoned with its whole edge cascade, so the segment
// holds one record per deleted node and per incident edge. Staged, that is
// about ten times the replica's own heap, allocated in one Apply under
// applyMu before BLOODTRAIL_MEMORY_LIMIT is ever consulted: at production
// scale, an out-of-memory kill after the delete has committed. Past the
// staging bound the write is a fallback instead, and the rebuild loads the
// little PostgreSQL still holds.
func TestKindDeleteOfMostOfTheGraphFallsBackInsteadOfStagingIt(t *testing.T) {
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	graphtest.WipeGraph(t, pgDriver)

	const nodes, fanout = 20_000, 25 // 500,000 edges
	doomed := graph.StringKind("StagingBoundDoomed")
	keep := graph.StringKind("StagingBoundKeep")
	edgeKind := graph.StringKind("StagingBoundEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{doomed, keep, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	graphModel, _ := pgDriver.DefaultGraph()
	var kDoomed, kKeep, kEdge int16
	if err := pool.QueryRow(ctx, `select (select id from kind where name=$1), (select id from kind where name=$2), (select id from kind where name=$3)`,
		doomed.String(), keep.String(), edgeKind.String()).Scan(&kDoomed, &kKeep, &kEdge); err != nil {
		t.Fatalf("kind ids: %v", err)
	}
	// One kept node; every other node is doomed.
	if _, err := pool.Exec(ctx, `insert into node (graph_id, kind_ids, properties)
		select $1, case when g = 1 then array[$3]::int2[] else array[$2]::int2[] end,
		       jsonb_build_object('objectid', 'staging-bound-' || g, 'name', 'N' || g)
		from generate_series(1, $4::int) g`, graphModel.ID, kDoomed, kKeep, nodes); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	if _, err := pool.Exec(ctx, `with b as (select min(id) lo from node where graph_id = $1)
		insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, b.lo + (g % $3::int), b.lo + ((g::bigint * 7919 + g / $3::int) % $3::int), $2, '{}'::jsonb
		from generate_series(0, $3::int * $4::int - 1) g, b on conflict do nothing`, graphModel.ID, kEdge, nodes, fanout); err != nil {
		t.Fatalf("seed edges: %v", err)
	}

	eng, buf := newLogCapturingEngine(pgDriver, pool, "")
	defer stopEngineAndCloseWritePool(eng)

	runtime.GC()
	var m0 runtime.MemStats
	runtime.ReadMemStats(&m0)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	view, _ := eng.serveState()
	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)
	replicaHeap := m1.HeapAlloc - m0.HeapAlloc
	t.Logf("replica: %d nodes, %d edges, ApproxBytes %.1f MiB, live heap %.1f MiB",
		view.NodeCount(), view.EdgeCount(), mebibytes(view.ApproxBytes()), mebibytes(replicaHeap))

	if err := pgDriver.DeleteNodesByKinds(ctx, graph.Kinds{doomed}, nil); err != nil {
		t.Fatalf("delete: %v", err)
	}
	scope := NewWriteScope()
	scope.Changes().RecordDeleteNodesByKinds(graph.Kinds{doomed}, nil)

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	before := ms.HeapAlloc

	var peak atomic.Uint64
	peak.Store(before)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var m runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			runtime.ReadMemStats(&m)
			if m.HeapAlloc > peak.Load() {
				peak.Store(m.HeapAlloc)
			}
		}
	}()
	eng.Apply(ctx, scope)
	close(stop)
	wg.Wait()
	_, serving := eng.serveState()
	growth := peak.Load() - before

	t.Logf("transient heap growth during Apply: %.1f MiB (%.2fx the replica's live heap); serving=%v",
		mebibytes(growth), float64(growth)/float64(replicaHeap), serving)
	if serving {
		after, _ := eng.serveState()
		t.Errorf("the delete of %d of %d nodes was staged as a delta (%d segment(s)) instead of falling back", nodes-1, nodes, after.SegmentCount())
	}
	if growth > replicaHeap/2 {
		t.Errorf("one Apply grew the heap by %.1f MiB, %.2fx the replica's own %.1f MiB", mebibytes(growth), float64(growth)/float64(replicaHeap), mebibytes(replicaHeap))
	}
	if logged := buf.String(); !strings.Contains(logged, candidateStagingFallback) {
		t.Errorf("the fallback does not name the staging bound:\n%s", logged)
	}

	// The rebuild loads what PostgreSQL still holds: the one kept node, and
	// the edges between kept nodes (its self-loop).
	var pgNodes, pgEdges int
	if err := pool.QueryRow(ctx, "select (select count(*) from node where graph_id = $1), (select count(*) from edge where graph_id = $1)",
		graphModel.ID).Scan(&pgNodes, &pgEdges); err != nil {
		t.Fatalf("count what PostgreSQL holds: %v", err)
	}
	waitForServing(t, eng)
	after, _ := eng.serveState()
	if after.Overlay() || after.NodeCount() != pgNodes || after.EdgeCount() != pgEdges || pgNodes != 1 {
		t.Fatalf("after the rebuild the replica holds %d nodes and %d edges (overlay %v), want PostgreSQL's %d and %d",
			after.NodeCount(), after.EdgeCount(), after.Overlay(), pgNodes, pgEdges)
	}
}

// waitForServing waits for eng's fallback rebuild to adopt a view.
func waitForServing(t *testing.T, eng *Engine) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, serving := eng.serveState(); serving {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the engine did not return to serving within 30s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func mebibytes(b uint64) float64 { return float64(b) / (1 << 20) }
