// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// What the write observers record has to cover every row PostgreSQL holds
// once the write is done. These tests make writes through BloodTrail and
// compare the counts it serves afterwards with the stock driver's.

// undecodableProperties holds a number dawgs cannot decode from the row its
// INSERT returns: the create fails in the client, after PostgreSQL ran it.
func undecodableProperties() *graph.Properties {
	return graph.NewProperties().Set("big", json.Number("1e400"))
}

// dropUndecodableProperties takes that number out of every row through the
// stock driver, since no load can decode it either, and rebuilds the replica.
func dropUndecodableProperties(t *testing.T, d *Driver) {
	t.Helper()
	ctx := context.Background()
	if err := d.Driver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, table := range []string{"node", "edge"} {
			result := tx.Raw(fmt.Sprintf("update %s set properties = properties - 'big' where properties ? 'big'", table), nil)
			result.Close()
			if err := result.Error(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("drop the undecodable properties: %v", err)
	}
	if err := d.engine.RebuildNow(ctx, "write_recording_test"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	if _, serving := d.engine.Fresh(); !serving {
		t.Fatal("the engine is not serving after a rebuild")
	}
}

func nodeCountText(tx graph.Transaction) (string, error) {
	n, err := lazyReadCount(tx)
	return fmt.Sprint(n), err
}

func edgeCountText(kind graph.Kind) func(tx graph.Transaction) (string, error) {
	return func(tx graph.Transaction) (string, error) {
		n, err := tx.Relationships().Filter(query.Kind(query.Relationship(), kind)).Count()
		return fmt.Sprint(n), err
	}
}

// lazyReadIDs are the ids of the nodes openLazyReadDriver seeds, in id order,
// as the stock driver reads them.
func lazyReadIDs(t *testing.T, d *Driver) []graph.ID {
	t.Helper()
	var ids []graph.ID
	if err := d.Driver.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		return tx.Nodes().Filter(query.Kind(query.Node(), lazyReadKind)).OrderBy(query.Order(query.NodeID(), query.Ascending())).FetchIDs(func(c graph.Cursor[graph.ID]) error {
			for id := range c.Chan() {
				ids = append(ids, id)
			}
			return c.Error()
		})
	}); err != nil {
		t.Fatalf("ids: %v", err)
	}
	return ids
}

// TestCreateThatFailedAfterItsInsertReachesTheReplica: a create whose INSERT
// ran and whose returned row dawgs could not decode reports an error, and a
// delegate that carries on commits the row. The replica must decline until a
// rebuild holds it.
func TestCreateThatFailedAfterItsInsertReachesTheReplica(t *testing.T) {
	edgeKind := graph.StringKind("BuilderReuseEdge")
	d := openBuilderReuseDriver(t, edgeKind)
	ctx := context.Background()
	ids := lazyReadIDs(t, d)

	for _, tc := range []struct {
		name   string
		create func(tx graph.Transaction) error
		count  func(tx graph.Transaction) (string, error)
	}{
		{"node", func(tx graph.Transaction) error {
			_, err := tx.CreateNode(undecodableProperties(), lazyReadKind)
			return err
		}, nodeCountText},
		{"relationship", func(tx graph.Transaction) error {
			_, err := tx.CreateRelationshipByIDs(ids[0], ids[0], edgeKind, undecodableProperties())
			return err
		}, edgeCountText(edgeKind)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, serving := d.engine.Fresh(); !serving {
				t.Fatal("the engine is not serving before the write; the test would be vacuous")
			}
			var createErr error
			if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
				createErr = tc.create(tx)
				return nil
			}); err != nil {
				t.Fatalf("write: %v", err)
			}
			if createErr == nil {
				t.Fatal("the create reported success; the test would be vacuous")
			}
			sameOnBothDrivers(t, d, tc.count)
			dropUndecodableProperties(t, d)
			sameOnBothDrivers(t, d, tc.count)
		})
	}
}

// TestFailedCreateThatRolledBackCostsNoRebuild: the same failed creates, by a
// delegate that returns the error, leave nothing in PostgreSQL, so the
// replica keeps serving the view it had.
func TestFailedCreateThatRolledBackCostsNoRebuild(t *testing.T) {
	edgeKind := graph.StringKind("BuilderReuseEdge")
	d := openBuilderReuseDriver(t, edgeKind)
	ctx := context.Background()
	ids := lazyReadIDs(t, d)

	view, serving := d.engine.Fresh()
	if !serving {
		t.Fatal("the engine is not serving before the writes")
	}
	rebuilds := d.engine.RebuildCount()
	for name, create := range map[string]func(tx graph.Transaction) error{
		"node": func(tx graph.Transaction) error {
			_, err := tx.CreateNode(undecodableProperties(), lazyReadKind)
			return err
		},
		"relationship": func(tx graph.Transaction) error {
			_, err := tx.CreateRelationshipByIDs(ids[0], ids[0], edgeKind, undecodableProperties())
			return err
		},
	} {
		var createErr error
		err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
			createErr = create(tx)
			return createErr
		})
		if createErr == nil || !errors.Is(err, createErr) {
			t.Fatalf("%s: the create returned %v and the transaction %v, want one error from both", name, createErr, err)
		}
		if now, serving := d.engine.Fresh(); !serving || now != view || d.engine.RebuildCount() != rebuilds {
			t.Fatalf("%s: a create that rolled back cost the replica (serving %v, same view %v, rebuilds %d, before %d)", name, serving, now == view, d.engine.RebuildCount(), rebuilds)
		}
		if _, converged := d.engine.WatermarkConverged(ctx); !converged {
			t.Fatalf("%s: the write that rolled back is still counted as open", name)
		}
	}
	sameOnBothDrivers(t, d, nodeCountText)
	sameOnBothDrivers(t, d, edgeCountText(edgeKind))
}

// TestBuilderDeleteRecordsTheCriteriaPostgreSQLRan: dawgs calls a Filterf
// provider once and copies a Filter criteria at the call, so what a second
// provider call would return, or what the caller changes in the criteria
// afterwards, is not what PostgreSQL deletes by.
func TestBuilderDeleteRecordsTheCriteriaPostgreSQLRan(t *testing.T) {
	d, _ := openLazyReadDriver(t, graphtest.PGAvailable(t))
	ctx := context.Background()
	ids := lazyReadIDs(t, d)

	t.Run("a provider answering differently each time", func(t *testing.T) {
		next := ids[:2]
		if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
			return tx.Nodes().Filterf(func() graph.Criteria {
				id := next[0]
				next = next[1:]
				return query.InIDs(query.NodeID(), id)
			}).Delete()
		}); err != nil {
			t.Fatalf("write: %v", err)
		}
		sameOnBothDrivers(t, d, nodeCountText)
	})

	t.Run("a criteria changed after Filter", func(t *testing.T) {
		if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
			criteria := query.InIDs(query.NodeID(), ids[2])
			q := tx.Nodes().Filter(criteria)
			criteria.Partials[0].Right = query.Parameter([]graph.ID{ids[3]})
			return q.Delete()
		}); err != nil {
			t.Fatalf("write: %v", err)
		}
		sameOnBothDrivers(t, d, nodeCountText)
	})
}

// TestBuilderRelationshipDeleteRecordsTheCriteriaPostgreSQLRan is the same for
// the relationship builder, whose Delete is recorded as the kinds its filter
// names.
func TestBuilderRelationshipDeleteRecordsTheCriteriaPostgreSQLRan(t *testing.T) {
	chain, second, third := graph.StringKind("BuilderReuseEdge"), graph.StringKind("WriteRecordingEdge2"), graph.StringKind("WriteRecordingEdge3")
	d := openBuilderReuseDriver(t, chain)
	ctx := context.Background()
	if err := d.AssertSchema(ctx, graph.Schema{
		Graphs:       []graph.Graph{{Name: graphtest.GraphName, Nodes: graph.Kinds{lazyReadKind}, Edges: graph.Kinds{chain, second, third}}},
		DefaultGraph: graph.Graph{Name: graphtest.GraphName},
	}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	ids := lazyReadIDs(t, d)
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, kind := range []graph.Kind{second, third} {
			if _, err := tx.CreateRelationshipByIDs(ids[0], ids[1], kind, graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("edges: %v", err)
	}
	compare := func(t *testing.T) {
		t.Helper()
		for _, kind := range []graph.Kind{chain, second, third} {
			sameOnBothDrivers(t, d, edgeCountText(kind))
		}
	}
	compare(t)

	t.Run("a provider answering differently each time", func(t *testing.T) {
		next := []graph.Kind{second, chain}
		if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
			return tx.Relationships().Filterf(func() graph.Criteria {
				kind := next[0]
				next = next[1:]
				return query.KindIn(query.Relationship(), kind)
			}).Delete()
		}); err != nil {
			t.Fatalf("write: %v", err)
		}
		compare(t)
	})

	t.Run("a criteria changed after Filter", func(t *testing.T) {
		if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
			criteria := query.KindIn(query.Relationship(), third)
			q := tx.Relationships().Filter(criteria)
			criteria.Kinds[0] = chain
			return q.Delete()
		}); err != nil {
			t.Fatalf("write: %v", err)
		}
		compare(t)
	})
}
