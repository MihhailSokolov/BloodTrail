// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// stressChain is a -[r]-> b -[s]-> c, every one of the five carrying the
// same v whenever its writer has no write open.
type stressChain struct {
	a, b, c graph.ID
	r, s    graph.ID
}

var (
	stressNodeKind = graph.StringKind("CleanPointStressNode")
	stressEdgeKind = graph.StringKind("CleanPointStressEdge")
)

// openStressChains writes n chains with v = 0 and loads them into an engine.
func openStressChains(t *testing.T, ctx context.Context, n int) (*pg.Driver, *Engine, []stressChain) {
	t.Helper()
	dsn := graphtest.PGAvailable(t)
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{stressNodeKind, stressEdgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	chains := make([]stressChain, n)
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := range chains {
			var ids [3]graph.ID
			for j, name := range []string{"a", "b", "c"} {
				node, err := tx.CreateNode(graph.AsProperties(map[string]any{"name": fmt.Sprintf("%s%d", name, i), "chain": i, "v": 0}), stressNodeKind)
				if err != nil {
					return err
				}
				ids[j] = node.ID
			}
			r, err := tx.CreateRelationshipByIDs(ids[0], ids[1], stressEdgeKind, graph.AsProperties(map[string]any{"v": 0}))
			if err != nil {
				return err
			}
			s, err := tx.CreateRelationshipByIDs(ids[1], ids[2], stressEdgeKind, graph.AsProperties(map[string]any{"v": 0}))
			if err != nil {
				return err
			}
			chains[i] = stressChain{a: ids[0], b: ids[1], c: ids[2], r: r.ID, s: s.ID}
		}
		return nil
	}); err != nil {
		t.Fatalf("write chains: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() {
		stopEngineAndCloseWritePool(eng)
		eng.CloseServeReadPool()
	})
	resetWatermarkTable(t, ctx, eng)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return pgDriver, eng, chains
}

// setV writes v onto one of ch's entities (index 0..4: a, r, b, s, c) in tx.
func (ch stressChain) setV(tx graph.Transaction, index, v int) error {
	props := graph.NewProperties()
	props.Set("v", v)
	switch index {
	case 0:
		return tx.UpdateNode(graph.NewNode(ch.a, props, stressNodeKind))
	case 1:
		return tx.UpdateRelationship(graph.NewRelationship(ch.r, ch.a, ch.b, props, stressEdgeKind))
	case 2:
		return tx.UpdateNode(graph.NewNode(ch.b, props, stressNodeKind))
	case 3:
		return tx.UpdateRelationship(graph.NewRelationship(ch.s, ch.b, ch.c, props, stressEdgeKind))
	default:
		return tx.UpdateNode(graph.NewNode(ch.c, props, stressNodeKind))
	}
}

// openScope opens a write on eng as the driver's write path does, its
// watermark bumped before its first statement, recording ch's keys.
func openScope(eng *Engine, ctx context.Context, ch stressChain) (*WriteScope, error) {
	scope := NewWriteScope()
	counter, err := eng.BumpWatermark(ctx)
	if err != nil {
		return nil, err
	}
	scope.SetWatermark(counter)
	for _, id := range []graph.ID{ch.a, ch.b, ch.c} {
		scope.Changes().RecordNodeID(id)
	}
	scope.Changes().RecordEdgeID(ch.r)
	scope.Changes().RecordEdgeID(ch.s)
	return scope, nil
}

var errStressRollback = errors.New("rolled back by the test")

// TestCleanPointStressServedRowsNeverMixStates runs writers and served
// readers concurrently, the shape of an upload with someone using the UI:
//
//   - chain 0's writer sets all five of its v in one transaction;
//   - chain 1's writer sets them one autocommitted statement at a time, as
//     a batch's flushes land, so PostgreSQL itself holds chain 1 half
//     written while that write is open;
//   - a third writer opens writes on chain 0 that roll back, retired as
//     abandoned.
//
// Three writers whose writes overlap need not leave any instant with none
// open, and a clean point is made only at one. On a CI runner under -race
// almost none came once the writers had started (2-4 clean points in a run),
// and the run passed only if the few reads they served happened to make the
// guard below. So every 5-20 ms a quieter waits for the writes in flight to
// finish, holds new ones back (gate), and ends an empty write there, as a
// writer's own Apply ends a quiet instant during an upload: markCleanPoint
// makes a clean point for the current View, and the writes that follow
// overlap the reads it serves. A reader whose round was declined sleeps 1-3
// ms before the next one: a declined round does no I/O, and four readers
// spinning on it starved the writers and the quieter of processor time
// wherever cores were short (GOMAXPROCS=1 reproduces it), so the quieter got
// a handful of turns in a run.
//
// Every served Cypher row takes a and b from the View and r from PostgreSQL,
// and every served path takes all five from PostgreSQL. Each must show one
// v throughout: a value from the View and a different one from PostgreSQL is
// the torn read, and a path half way through chain 1's write is a state no
// clean point may show. Some of them must be served while a write is open,
// or the test proves nothing.
func TestCleanPointStressServedRowsNeverMixStates(t *testing.T) {
	ctx := context.Background()
	pgDriver, eng, chains := openStressChains(t, ctx, 2)
	eng.Apply(ctx, NewWriteScope())

	const runFor = 3 * time.Second
	stop := make(chan struct{})
	var writers, readers sync.WaitGroup
	// Each writer holds gate's read side from opening a write until it is
	// retired; the quieter takes the write side.
	var gate sync.RWMutex
	errs := make(chan error, 64)
	report := func(err error) {
		select {
		case errs <- err:
		default:
		}
	}
	pause := func() { time.Sleep(time.Duration(rand.IntN(4000)) * time.Microsecond) }
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}

	// Chain 0: one transaction per write.
	writers.Add(1)
	go func() {
		defer writers.Done()
		for v := 1; !stopped(); v++ {
			gate.RLock()
			scope, err := openScope(eng, ctx, chains[0])
			if err != nil {
				gate.RUnlock()
				report(err)
				return
			}
			err = pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
				for i := 0; i < 5; i++ {
					if err := chains[0].setV(tx, i, v); err != nil {
						return err
					}
				}
				return nil
			})
			eng.Apply(ctx, scope)
			gate.RUnlock()
			if err != nil {
				report(fmt.Errorf("chain 0 write: %w", err))
				return
			}
			pause()
		}
	}()

	// Chain 1: one autocommitted statement per entity, as batch flushes.
	writers.Add(1)
	go func() {
		defer writers.Done()
		for v := 1; !stopped(); v++ {
			gate.RLock()
			scope, err := openScope(eng, ctx, chains[1])
			if err != nil {
				gate.RUnlock()
				report(err)
				return
			}
			for i := 0; i < 5; i++ {
				if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error { return chains[1].setV(tx, i, v) }); err != nil {
					report(fmt.Errorf("chain 1 write: %w", err))
				}
				time.Sleep(200 * time.Microsecond)
			}
			eng.Apply(ctx, scope)
			gate.RUnlock()
			pause()
		}
	}()

	// Writes that roll back.
	writers.Add(1)
	go func() {
		defer writers.Done()
		for !stopped() {
			gate.RLock()
			scope, err := openScope(eng, ctx, chains[0])
			if err != nil {
				gate.RUnlock()
				report(err)
				return
			}
			err = pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
				if err := chains[0].setV(tx, 0, -1); err != nil {
					return err
				}
				return errStressRollback
			})
			if !errors.Is(err, errStressRollback) {
				report(fmt.Errorf("rolled-back write: %w", err))
			}
			eng.ResolveAbandonedWrite(ctx, scope)
			gate.RUnlock()
			pause()
		}
	}()

	// The quieter: a quiet instant every 5-20 ms, whatever the writers'
	// timing (see the doc above).
	writers.Add(1)
	go func() {
		defer writers.Done()
		for !stopped() {
			time.Sleep(time.Duration(5000+rand.IntN(15000)) * time.Microsecond)
			gate.Lock()
			eng.Apply(ctx, NewWriteScope())
			gate.Unlock()
		}
	}()

	var served, servedWriteOpen, declined atomic.Int64
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for !stopped() {
				writeOpen := !eng.writesQuiet()
				ok, err := stressReadCypher(ctx, eng)
				if err != nil {
					report(err)
					return
				}
				for _, ch := range chains {
					pathOK, err := stressReadPath(ctx, eng, ch)
					if err != nil {
						report(err)
						return
					}
					ok = ok && pathOK
				}
				if ok {
					served.Add(1)
					if writeOpen {
						servedWriteOpen.Add(1)
					}
				} else {
					declined.Add(1)
					// Not spinning on declines (see the doc above).
					time.Sleep(time.Duration(1000+rand.IntN(2000)) * time.Microsecond)
				}
			}
		}()
	}

	time.Sleep(runFor)
	close(stop)
	readers.Wait()
	writers.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	stats := eng.CleanPointStats()
	t.Logf("rounds served %d (with a write open %d), declined %d; %+v", served.Load(), servedWriteOpen.Load(), declined.Load(), stats)
	if servedWriteOpen.Load() == 0 || stats.WriteOpenReads == 0 {
		t.Fatalf("nothing was served while a write was open (rounds %d, snapshot reads with a write open %d): the test would prove nothing", servedWriteOpen.Load(), stats.WriteOpenReads)
	}
}

// stressReadCypher serves the Cypher rows of every chain and checks each
// shows one v: a and b from the View, r from PostgreSQL. It reports whether
// the answer was served.
func stressReadCypher(ctx context.Context, eng *Engine) (bool, error) {
	result, served := eng.TryCypher(ctx, nil, "MATCH (a:CleanPointStressNode)-[r:CleanPointStressEdge]->(b) RETURN a, r, b", nil)
	if !served {
		return false, nil
	}
	defer result.Close()
	rows := 0
	for result.Next() {
		rows++
		values := result.Values()
		a, _ := values[0].(*graph.Node)
		r, _ := values[1].(*graph.Relationship)
		b, _ := values[2].(*graph.Node)
		if a == nil || r == nil || b == nil {
			return true, fmt.Errorf("served row %#v", values)
		}
		av, rv, bv := toFloat(a.Properties.Get("v").Any()), toFloat(r.Properties.Get("v").Any()), toFloat(b.Properties.Get("v").Any())
		if av != rv || rv != bv {
			return true, fmt.Errorf("served a.v = %v (view), r.v = %v (PostgreSQL), b.v = %v (view) for edge %d: two states in one row", av, rv, bv, r.ID)
		}
	}
	if rows != 4 {
		return true, fmt.Errorf("served %d rows, want 4", rows)
	}
	return true, nil
}

// stressReadPath serves ch's shortest path a -> c and checks its five
// entities show one v. It reports whether the answer was served.
func stressReadPath(ctx context.Context, eng *Engine, ch stressChain) (bool, error) {
	paths, served := eng.TryAllShortestPaths(ctx, heldPoolTx{}, recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{ch.a}},
		End:       recognize.Endpoint{IDs: []graph.ID{ch.c}},
		EdgeKinds: graph.Kinds{stressEdgeKind},
		Mode:      recognize.ModeAll,
	})
	if !served {
		return false, nil
	}
	if len(paths) != 1 || len(paths[0].Nodes) != 3 || len(paths[0].Edges) != 2 {
		return true, fmt.Errorf("served %d paths for chain a %d, want one a -> b -> c", len(paths), ch.a)
	}
	p := paths[0]
	want := toFloat(p.Nodes[0].Properties.Get("v").Any())
	for i, props := range []*graph.Properties{p.Edges[0].Properties, p.Nodes[1].Properties, p.Edges[1].Properties, p.Nodes[2].Properties} {
		if got := toFloat(props.Get("v").Any()); got != want {
			return true, fmt.Errorf("served path from %d with a.v = %v and entity %d at v = %v: two states in one path", ch.a, want, i+1, got)
		}
	}
	return true, nil
}
