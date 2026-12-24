// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"fmt"
	"sync"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// TestKindDeleteTransactionKeepsEdgeCommittedWhileItWasOpen: a transaction
// deletes every relationship of a kind and stays open; meanwhile an ordinary
// writer creates an edge of that kind, commits, and is applied. PostgreSQL's
// DELETE never saw that edge, so it survives the deleting transaction's
// commit -- and the replica must still serve it once that transaction's own
// Apply has run.
func TestKindDeleteTransactionKeepsEdgeCommittedWhileItWasOpen(t *testing.T) {
	_, bt, buf, ctx := openApplyDriver(t)
	pgDriver, _ := graphtest.OpenPG(t, graphtest.PGAvailable(t))

	nodeKind := graph.StringKind("KindDelTxNode")
	edgeKind := graph.StringKind("KindDelTxEdge")

	var a, b, c *graph.Node
	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var err error
		if a, err = tx.CreateNode(graph.NewProperties().Set("name", "a"), nodeKind); err != nil {
			return err
		}
		if b, err = tx.CreateNode(graph.NewProperties().Set("name", "b"), nodeKind); err != nil {
			return err
		}
		if c, err = tx.CreateNode(graph.NewProperties().Set("name", "c"), nodeKind); err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(a.ID, b.ID, edgeKind, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	deleted := make(chan struct{})
	proceed := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
			if err := tx.Relationships().Filter(query.Kind(query.Relationship(), edgeKind)).Delete(); err != nil {
				return err
			}
			close(deleted)
			<-proceed
			return nil
		})
	}()
	<-deleted

	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateRelationshipByIDs(b.ID, c.ID, edgeKind, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("concurrent create: %v", err)
	}

	close(proceed)
	if err := <-done; err != nil {
		t.Fatalf("deleting transaction: %v", err)
	}

	pgCount := relCountByKind(t, ctx, pgDriver, edgeKind)
	if pgCount != 1 {
		t.Fatalf("PostgreSQL holds %d %s edges, want the 1 created while the delete was open", pgCount, edgeKind)
	}
	requireMarkerDelta(t, buf, builderServedMarker, 1, "served relationship count equals PostgreSQL's",
		func() int64 { return relCountByKind(t, ctx, bt, edgeKind) }, pgCount)
	assertNoFallback(t, buf)
}

// TestDeleteRelationshipsByKindsRacingWritersServesPostgreSQLCount is the
// same property with no staging at all: writers keep creating edges of a
// kind while Driver.DeleteRelationshipsByKinds deletes that kind. Edges that
// commit after the DELETE's snapshot survive in PostgreSQL, and some of them
// are applied before the delete's own Apply; after every round the served
// count must equal PostgreSQL's.
func TestDeleteRelationshipsByKindsRacingWritersServesPostgreSQLCount(t *testing.T) {
	d, bt, buf, ctx := openApplyDriver(t)
	pgDriver, _ := graphtest.OpenPG(t, graphtest.PGAvailable(t))

	const writers, perWriter, rounds = 4, 30, 8
	nodeKind := graph.StringKind("KindDelRaceNode")

	var sources, targets []graph.ID
	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := 0; i < writers+perWriter; i++ {
			n, err := tx.CreateNode(graph.NewProperties().Set("name", fmt.Sprintf("n%d", i)), nodeKind)
			if err != nil {
				return err
			}
			if i < writers {
				sources = append(sources, n.ID)
			} else {
				targets = append(targets, n.ID)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	for round := 0; round < rounds; round++ {
		edgeKind := graph.StringKind(fmt.Sprintf("KindDelRaceEdge%d", round))
		if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
			_, err := tx.CreateRelationshipByIDs(targets[0], targets[1], edgeKind, graph.NewProperties())
			return err
		}); err != nil {
			t.Fatalf("round %d: seed edge: %v", round, err)
		}

		var wg sync.WaitGroup
		started := make(chan struct{})
		var startOnce sync.Once
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < perWriter; i++ {
					if i == perWriter/6 {
						startOnce.Do(func() { close(started) })
					}
					if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
						_, err := tx.CreateRelationshipByIDs(sources[w], targets[i], edgeKind, graph.NewProperties())
						return err
					}); err != nil {
						t.Errorf("round %d: writer %d: %v", round, w, err)
						return
					}
				}
			}(w)
		}
		<-started
		if err := d.DeleteRelationshipsByKinds(ctx, graph.Kinds{edgeKind}); err != nil {
			t.Fatalf("round %d: delete: %v", round, err)
		}
		wg.Wait()

		pgCount := relCountByKind(t, ctx, pgDriver, edgeKind)
		requireMarkerDelta(t, buf, builderServedMarker, 1, fmt.Sprintf("round %d: served relationship count equals PostgreSQL's", round),
			func() int64 { return relCountByKind(t, ctx, bt, edgeKind) }, pgCount)
	}
	assertNoFallback(t, buf)
}

// TestKindDeleteBetweenAnUpsertAndItsApplyWithTheObjectIDRecreated: a batch
// gives a node a second kind and stays open; a kind-scoped delete removes the
// node by that kind, which the replica does not know the node by yet; and
// another batch creates a node under the same objectid. The first batch's own
// Apply is what has to find the deleted node gone, although the objectid it
// names is on the new row by then.
func TestKindDeleteBetweenAnUpsertAndItsApplyWithTheObjectIDRecreated(t *testing.T) {
	d, bt, _, ctx := openApplyDriver(t)
	pgDriver, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	// The upserts' unique index, asserted through a driver whose schema cache
	// is empty (runCorpusWriteThroughPreamble's doc).
	if err := pg.NewDriver(size.Gibibyte, pool).AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{
		Name:            graphtest.GraphName,
		NodeConstraints: []graph.Constraint{{Field: "objectid", Type: graph.BTreeIndex}},
	}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}

	const objectID = "KIND-DEL-RECREATED"
	oldKind := graph.StringKind("KindDelRecreatedOld")
	newKind := graph.StringKind("KindDelRecreatedNew")
	upsert := func(batch graph.Batch, objectID string, kind graph.Kind) error {
		return batch.UpdateNodeBy(graph.NodeUpdate{
			Node:               graph.PrepareNode(graph.AsProperties(map[string]any{"objectid": objectID}), kind),
			IdentityKind:       kind,
			IdentityProperties: []string{"objectid"},
		})
	}
	upsertOld := func(what string) {
		t.Helper()
		if err := bt.BatchOperation(ctx, func(batch graph.Batch) error { return upsert(batch, objectID, oldKind) }); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	upsertOld("seed")
	rebuilds := bloodtrail.TestingEngine(d).RebuildCount()

	flushed, proceed, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	go func() {
		done <- bt.BatchOperation(ctx, func(batch graph.Batch) error {
			defer close(flushed)
			// With a batch size of 1, the second upsert flushes them both.
			if err := upsert(batch, objectID, newKind); err != nil {
				return err
			}
			if err := upsert(batch, objectID+"-OTHER", newKind); err != nil {
				return err
			}
			flushed <- struct{}{}
			<-proceed
			return nil
		}, graph.WithBatchSize(1))
	}()
	<-flushed

	if err := d.DeleteNodesByKinds(ctx, graph.Kinds{newKind}, nil); err != nil {
		t.Fatalf("delete by kind: %v", err)
	}
	upsertOld("recreate")
	release()
	if err := <-done; err != nil {
		t.Fatalf("the open batch: %v", err)
	}

	want := nodeCountByKind(t, ctx, pgDriver, oldKind)
	if want != 1 {
		t.Fatalf("PostgreSQL holds %d nodes of the old kind, want only the recreated one", want)
	}
	view, fresh := bloodtrail.TestingEngine(d).Fresh()
	if !fresh || bloodtrail.TestingEngine(d).RebuildCount() != rebuilds {
		t.Fatalf("fresh = %v after %d rebuilds, want the writes applied without one", fresh, bloodtrail.TestingEngine(d).RebuildCount()-rebuilds)
	}
	if held, _ := view.NodesByObjectID(objectID); len(held) != 1 {
		t.Errorf("the replica holds %d nodes under the objectid, want 1", len(held))
	}
	if got := nodeCountByKind(t, ctx, bt, oldKind); got != want {
		t.Errorf("the driver counts %d nodes of the old kind, PostgreSQL %d", got, want)
	}
}
