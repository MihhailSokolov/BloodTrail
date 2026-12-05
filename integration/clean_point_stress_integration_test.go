// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

var (
	cpsNodeKind = graph.StringKind("CleanPointDriverNode")
	cpsEdgeKind = graph.StringKind("CleanPointDriverEdge")
)

// cpsTx is the transaction a shortest-path request reaches the engine with.
type cpsTx struct{ graph.Transaction }

func (cpsTx) GraphQueryMemoryLimit() size.Size { return size.Gibibyte }

// cpsChain is a -[r]-> b -[s]-> c, its five v equal whenever no write to it
// is open.
type cpsChain struct {
	oid     [3]string
	a, b, c graph.ID
	r, s    graph.ID
}

// TestCleanPointDriverStressServedRowsNeverMixStates is the engine-level
// stress test (internal/engine) driven through the real driver: writes go
// through BloodTrail's write path -- BatchOperation upserts keyed by
// objectid, as BloodHound's ingest makes them, and WriteTransaction updates
// by id -- so every write is counted, recorded and applied exactly as in
// production, and dawgs' batch autocommits its buffers as it goes (each
// round's 2,100 filler upserts cross its 2,000-entry flush mid-delegate,
// leaving chain 0's nodes written and its edges not, in PostgreSQL itself,
// for the rest of the round). Readers ask the engine directly, so every
// answer checked is one it served: a Cypher row's a and b from the View and
// r from PostgreSQL, a path's five from PostgreSQL, each showing one v.
func TestCleanPointDriverStressServedRowsNeverMixStates(t *testing.T) {
	d, bt, _, pool, _, ctx := openWritePathDriver(t)
	eng := bloodtrail.TestingEngine(d)
	// dawgs' upserts need the identity property's unique index, as
	// BloodHound's own schema declares it; asserted through a fresh driver,
	// whose schema cache is empty.
	if err := pg.NewDriver(size.Gibibyte, pool).AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{
		Name:            graphtest.GraphName,
		NodeConstraints: []graph.Constraint{{Field: "objectid", Type: graph.BTreeIndex}},
	}}); err != nil {
		t.Fatalf("assert schema with the objectid constraint: %v", err)
	}

	run := time.Now().UnixNano()
	chains := make([]cpsChain, 3)
	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := range chains {
			ch := &chains[i]
			var ids [3]graph.ID
			for j, name := range []string{"a", "b", "c"} {
				ch.oid[j] = fmt.Sprintf("CPS-%d-%d-%s", run, i, name)
				node, err := tx.CreateNode(graph.AsProperties(map[string]any{"objectid": ch.oid[j], "v": 0}), cpsNodeKind)
				if err != nil {
					return err
				}
				ids[j] = node.ID
			}
			ch.a, ch.b, ch.c = ids[0], ids[1], ids[2]
			r, err := tx.CreateRelationshipByIDs(ch.a, ch.b, cpsEdgeKind, graph.AsProperties(map[string]any{"v": 0}))
			if err != nil {
				return err
			}
			s, err := tx.CreateRelationshipByIDs(ch.b, ch.c, cpsEdgeKind, graph.AsProperties(map[string]any{"v": 0}))
			if err != nil {
				return err
			}
			ch.r, ch.s = r.ID, s.ID
		}
		return nil
	}); err != nil {
		t.Fatalf("write chains: %v", err)
	}
	before := eng.CleanPointStats()

	stop := make(chan struct{})
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}
	errs := make(chan error, 64)
	report := func(err error) {
		select {
		case errs <- err:
		default:
		}
	}
	var writers, readers sync.WaitGroup

	// Writer one: rounds of one BatchOperation over chains 0 and 1 -- nodes
	// and edges upserted by objectid, chain 0's node upserts flushed
	// mid-delegate by the filler behind them -- each followed by a
	// WriteTransaction over chain 2, by id.
	writers.Add(1)
	go func() {
		defer writers.Done()
		for v := 1; !stopped(); v++ {
			err := bt.BatchOperation(ctx, func(batch graph.Batch) error {
				if err := cpsUpsertNodes(batch, chains[0], v); err != nil {
					return err
				}
				for f := 0; f < 2100; f++ {
					filler := graph.AsProperties(map[string]any{"objectid": fmt.Sprintf("CPS-%d-filler-%d", run, f), "v": v})
					if err := batch.UpdateNodeBy(graph.NodeUpdate{Node: graph.PrepareNode(filler, cpsNodeKind), IdentityKind: cpsNodeKind, IdentityProperties: []string{"objectid"}}); err != nil {
						return err
					}
				}
				if err := cpsUpsertEdges(batch, chains[0], v); err != nil {
					return err
				}
				if err := cpsUpsertNodes(batch, chains[1], v); err != nil {
					return err
				}
				return cpsUpsertEdges(batch, chains[1], v)
			})
			if err != nil {
				report(fmt.Errorf("batch round %d: %w", v, err))
				return
			}
			if err := cpsWriteChain(ctx, bt, chains[2], v); err != nil {
				report(fmt.Errorf("transaction %d: %w", v, err))
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Writer two: now and then, a WriteTransaction over chain 2 concurrent
	// with whatever writer one is doing.
	writers.Add(1)
	go func() {
		defer writers.Done()
		for v := -1; !stopped(); v-- {
			time.Sleep(150 * time.Millisecond)
			if err := cpsWriteChain(ctx, bt, chains[2], v); err != nil {
				report(fmt.Errorf("concurrent transaction %d: %w", v, err))
				return
			}
		}
	}()

	var servedRows, servedPaths atomic.Int64
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for !stopped() {
				n, err := cpsReadCypher(ctx, eng)
				if err != nil {
					report(err)
					return
				}
				servedRows.Add(int64(n))
				for _, ch := range chains {
					served, err := cpsReadPath(ctx, eng, ch)
					if err != nil {
						report(err)
						return
					}
					if served {
						servedPaths.Add(1)
					}
				}
			}
		}()
	}

	time.Sleep(3 * time.Second)
	close(stop)
	readers.Wait()
	writers.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	after := eng.CleanPointStats()
	t.Logf("served %d Cypher rows and %d paths; clean points %d made, %d unclean; %d snapshot reads (%d with a write open), %d refused",
		servedRows.Load(), servedPaths.Load(), after.Made-before.Made, after.Unclean-before.Unclean,
		after.SnapshotReads-before.SnapshotReads, after.WriteOpenReads-before.WriteOpenReads,
		after.ImportRefused-before.ImportRefused)
	if after.WriteOpenReads == before.WriteOpenReads {
		t.Fatal("no served answer was read inside a clean point's snapshot while a write was open: the test would prove nothing")
	}
}

// cpsWriteChain sets all five of ch's v in one WriteTransaction, by id.
func cpsWriteChain(ctx context.Context, bt graph.Database, ch cpsChain, v int) error {
	return bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, id := range []graph.ID{ch.a, ch.b, ch.c} {
			props := graph.NewProperties()
			props.Set("v", v)
			if err := tx.UpdateNode(graph.NewNode(id, props, cpsNodeKind)); err != nil {
				return err
			}
		}
		for _, rel := range [][3]graph.ID{{ch.r, ch.a, ch.b}, {ch.s, ch.b, ch.c}} {
			props := graph.NewProperties()
			props.Set("v", v)
			if err := tx.UpdateRelationship(graph.NewRelationship(rel[0], rel[1], rel[2], props, cpsEdgeKind)); err != nil {
				return err
			}
		}
		return nil
	})
}

// cpsUpsertNodes upserts ch's three nodes with v, keyed by objectid.
func cpsUpsertNodes(batch graph.Batch, ch cpsChain, v int) error {
	for _, oid := range ch.oid {
		props := graph.AsProperties(map[string]any{"objectid": oid, "v": v})
		if err := batch.UpdateNodeBy(graph.NodeUpdate{Node: graph.PrepareNode(props, cpsNodeKind), IdentityKind: cpsNodeKind, IdentityProperties: []string{"objectid"}}); err != nil {
			return err
		}
	}
	return nil
}

// cpsUpsertEdges upserts ch's two edges with v, endpoints keyed by objectid.
func cpsUpsertEdges(batch graph.Batch, ch cpsChain, v int) error {
	for _, pair := range [][2]string{{ch.oid[0], ch.oid[1]}, {ch.oid[1], ch.oid[2]}} {
		if err := batch.UpdateRelationshipBy(graph.RelationshipUpdate{
			Relationship:            graph.PrepareRelationship(graph.AsProperties(map[string]any{"v": v}), cpsEdgeKind),
			Start:                   graph.PrepareNode(graph.AsProperties(map[string]any{"objectid": pair[0]}), cpsNodeKind),
			StartIdentityKind:       cpsNodeKind,
			StartIdentityProperties: []string{"objectid"},
			End:                     graph.PrepareNode(graph.AsProperties(map[string]any{"objectid": pair[1]}), cpsNodeKind),
			EndIdentityKind:         cpsNodeKind,
			EndIdentityProperties:   []string{"objectid"},
		}); err != nil {
			return err
		}
	}
	return nil
}

// cpsReadCypher serves every chain edge as a Cypher row and checks each row
// shows one v. It returns how many rows were served (0 on a decline).
func cpsReadCypher(ctx context.Context, eng interface {
	TryCypher(context.Context, graph.Transaction, string, map[string]any) (graph.Result, bool)
}) (int, error) {
	result, served := eng.TryCypher(ctx, nil, "MATCH (a:CleanPointDriverNode)-[r:CleanPointDriverEdge]->(b) RETURN a, r, b", nil)
	if !served {
		return 0, nil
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
			return rows, fmt.Errorf("served row %#v", values)
		}
		av, rv, bv := a.Properties.Get("v").Any(), r.Properties.Get("v").Any(), b.Properties.Get("v").Any()
		if fmt.Sprint(av) != fmt.Sprint(rv) || fmt.Sprint(rv) != fmt.Sprint(bv) {
			return rows, fmt.Errorf("served a.v = %v (view), r.v = %v (PostgreSQL), b.v = %v (view) for edge %d: two states in one row", av, rv, bv, r.ID)
		}
	}
	if rows != 6 {
		return rows, fmt.Errorf("served %d rows, want 6", rows)
	}
	return rows, result.Error()
}

// cpsReadPath serves ch's shortest path and checks its five show one v.
func cpsReadPath(ctx context.Context, eng interface {
	TryAllShortestPaths(context.Context, graph.Transaction, recognize.PathQuery) (graph.PathSet, bool)
}, ch cpsChain) (bool, error) {
	paths, served := eng.TryAllShortestPaths(ctx, cpsTx{}, recognize.PathQuery{
		Start:     recognize.Endpoint{IDs: []graph.ID{ch.a}},
		End:       recognize.Endpoint{IDs: []graph.ID{ch.c}},
		EdgeKinds: graph.Kinds{cpsEdgeKind},
		Mode:      recognize.ModeAll,
	})
	if !served {
		return false, nil
	}
	if len(paths) != 1 || len(paths[0].Nodes) != 3 || len(paths[0].Edges) != 2 {
		return true, fmt.Errorf("served %d paths from %d, want one a -> b -> c", len(paths), ch.a)
	}
	p := paths[0]
	want := fmt.Sprint(p.Nodes[0].Properties.Get("v").Any())
	for i, props := range []*graph.Properties{p.Edges[0].Properties, p.Nodes[1].Properties, p.Edges[1].Properties, p.Nodes[2].Properties} {
		if got := fmt.Sprint(props.Get("v").Any()); got != want {
			return true, fmt.Errorf("served path from %d with a.v = %s and entity %d at v = %s: two states in one path", ch.a, want, i+1, got)
		}
	}
	return true, nil
}
