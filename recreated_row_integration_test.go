// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestRowRecreatedWhileItsDeletingBatchIsOpenIsServedOnce: a batch's flush
// has deleted a row, and the replica is told so only when the whole batch
// ends. Until then another write can create a row under the same identity, an
// objectid or a relationship's endpoints and kind, and is applied first. The
// replica must not serve both rows: PostgreSQL's unique keys never hold two.
func TestRowRecreatedWhileItsDeletingBatchIsOpenIsServedOnce(t *testing.T) {
	ctx := context.Background()
	dsn := graphtest.PGAvailable(t)
	check, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer check.Close()

	inTx := func(d *Driver, write func(tx graph.Transaction) error) error { return d.WriteTransaction(ctx, write) }
	inBatch := func(d *Driver, write func(batch graph.Batch) error) error { return d.BatchOperation(ctx, write) }
	node := func() *graph.Node {
		return graph.PrepareNode(graph.NewProperties().Set("objectid", "seed-0"), lazyReadKind)
	}
	// rekeyed is seeded node ids[4], given the objectid of the deleted one.
	rekeyed := func(id graph.ID) *graph.Node {
		properties := graph.NewProperties()
		properties.Set("objectid", "seed-0")
		return graph.NewNode(id, properties, lazyReadKind)
	}
	identity := []string{"objectid"}
	upsertEdge := func(end string) graph.RelationshipUpdate {
		return graph.RelationshipUpdate{
			Relationship: graph.PrepareRelationship(graph.NewProperties(), lateCommitEdge),
			Start:        node(), StartIdentityKind: lazyReadKind, StartIdentityProperties: identity,
			End:             graph.PrepareNode(graph.NewProperties().Set("objectid", end), lazyReadKind),
			EndIdentityKind: lazyReadKind, EndIdentityProperties: identity,
		}
	}

	// ids[0] and ids[1] are the ends of the one seeded relationship.
	for _, tc := range []struct {
		name     string
		edge     bool // the relationship is deleted and re-created, not the node ids[0]
		recreate func(d *Driver, ids []graph.ID) error
	}{
		{"node: transaction create", false, func(d *Driver, _ []graph.ID) error {
			return inTx(d, func(tx graph.Transaction) error {
				_, err := tx.CreateNode(node().Properties, lazyReadKind)
				return err
			})
		}},
		{"node: transaction re-key", false, func(d *Driver, ids []graph.ID) error {
			return inTx(d, func(tx graph.Transaction) error { return tx.UpdateNode(rekeyed(ids[4])) })
		}},
		{"node: batch create", false, func(d *Driver, _ []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error { return batch.CreateNode(node()) })
		}},
		{"node: batch create with an id", false, func(d *Driver, ids []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error {
				n := node()
				n.ID = ids[4] + 1000
				return batch.CreateNode(n)
			})
		}},
		{"node: batch bulk create", false, func(d *Driver, _ []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error {
				_, err := batch.(graph.NodeBatchCreator).CreateNodes([]*graph.Node{node()})
				return err
			})
		}},
		{"node: batch re-key", false, func(d *Driver, ids []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error { return batch.UpdateNodes([]*graph.Node{rekeyed(ids[4])}) })
		}},
		{"node: batch upsert", false, func(d *Driver, _ []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error {
				return batch.UpdateNodeBy(graph.NodeUpdate{Node: node(), IdentityKind: lazyReadKind, IdentityProperties: identity})
			})
		}},
		{"node: endpoint of a batch relationship upsert", false, func(d *Driver, _ []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error { return batch.UpdateRelationshipBy(upsertEdge("seed-3")) })
		}},
		{"relationship: transaction create", true, func(d *Driver, ids []graph.ID) error {
			return inTx(d, func(tx graph.Transaction) error {
				_, err := tx.CreateRelationshipByIDs(ids[0], ids[1], lateCommitEdge, graph.NewProperties())
				return err
			})
		}},
		{"relationship: batch create", true, func(d *Driver, ids []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error {
				return batch.CreateRelationship(&graph.Relationship{StartID: ids[0], EndID: ids[1], Kind: lateCommitEdge, Properties: graph.NewProperties()})
			})
		}},
		{"relationship: batch create by ids", true, func(d *Driver, ids []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error {
				return batch.CreateRelationshipByIDs(ids[0], ids[1], lateCommitEdge, graph.NewProperties()) //nolint:staticcheck // SA1019: the deprecated call is what is under test.
			})
		}},
		{"relationship: batch upsert", true, func(d *Driver, _ []graph.ID) error {
			return inBatch(d, func(batch graph.Batch) error { return batch.UpdateRelationshipBy(upsertEdge("seed-1")) })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, ids := openLateCommitDriver(t, dsn)
			var edge graph.ID
			if err := check.QueryRow(ctx, `select id from edge`).Scan(&edge); err != nil {
				t.Fatalf("read the relationship's id: %v", err)
			}
			compare := func(when string) {
				t.Helper()
				wantNodes, wantEdges := tableCounts(t, check)
				if nodes, edges := servedCounts(t, d); nodes != wantNodes || edges != wantEdges {
					t.Errorf("%s the replica serves %d nodes and %d relationships, PostgreSQL has %d and %d", when, nodes, edges, wantNodes, wantEdges)
				}
			}
			compare("before the deleting batch")
			rebuilds := d.engine.RebuildCount()
			if err := d.BatchOperation(ctx, func(batch graph.Batch) error {
				// The two ids of no row make the batch flush the first.
				for _, offset := range []graph.ID{0, 1_000_000, 1_000_001} {
					var err error
					if tc.edge {
						err = batch.DeleteRelationship(edge + offset)
					} else {
						err = batch.DeleteNode(ids[0] + offset)
					}
					if err != nil {
						return err
					}
				}
				if nodes, edges := tableCounts(t, check); edges != 0 || (!tc.edge && nodes != lateCommitNodes-1) {
					t.Fatalf("PostgreSQL still has %d nodes and %d relationships; the deletion was not flushed", nodes, edges)
				}
				if err := tc.recreate(d, ids); err != nil {
					return err
				}
				compare("with the deleting batch open")
				return nil
			}, graph.WithBatchSize(1)); err != nil {
				t.Fatalf("the deleting batch: %v", err)
			}
			compare("after the deleting batch")
			if got := d.engine.RebuildCount(); got != rebuilds {
				t.Errorf("RebuildCount went from %d to %d, want no rebuild", rebuilds, got)
			}
		})
	}
}
