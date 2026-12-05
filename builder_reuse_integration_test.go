// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"fmt"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// dawgs' PostgreSQL builder keeps what First and Query apply to it for good:
// First runs with a Limit(1), and Query applies its final criteria (a Skip,
// a Limit, an order) to the builder itself, so a later call on the same
// builder carries them. The recording builders tainted on neither, so a call
// they served afterwards answered a different question than stock dawgs did
// for the same calls. These tests run the same builder calls through the
// embedded stock driver and through BloodTrail and compare.

// readerOf is what both drivers offer these tests.
type readerOf interface {
	ReadTransaction(context.Context, graph.TransactionDelegate, ...graph.TransactionOption) error
}

// openBuilderReuseDriver is openLazyReadDriver plus a chain of edgeKind edges
// through its nodes, in id order.
func openBuilderReuseDriver(t *testing.T, edgeKind graph.Kind) *Driver {
	t.Helper()
	ctx := context.Background()
	d, _ := openLazyReadDriver(t, graphtest.PGAvailable(t))

	if err := d.AssertSchema(ctx, graph.Schema{
		Graphs:       []graph.Graph{{Name: graphtest.GraphName, Nodes: graph.Kinds{lazyReadKind}, Edges: graph.Kinds{edgeKind}}},
		DefaultGraph: graph.Graph{Name: graphtest.GraphName},
	}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	var ids []graph.ID
	if err := d.Driver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		return tx.Nodes().Filter(query.Kind(query.Node(), lazyReadKind)).OrderBy(query.Order(query.NodeID(), query.Ascending())).FetchIDs(func(c graph.Cursor[graph.ID]) error {
			for id := range c.Chan() {
				ids = append(ids, id)
			}
			return c.Error()
		})
	}); err != nil {
		t.Fatalf("ids: %v", err)
	}
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := 0; i+1 < len(ids); i++ {
			if _, err := tx.CreateRelationshipByIDs(ids[i], ids[i+1], edgeKind, graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("edges: %v", err)
	}
	return d
}

// sameOnBothDrivers runs read through the stock driver and BloodTrail and
// fails unless they report the same thing.
func sameOnBothDrivers(t *testing.T, d *Driver, read func(tx graph.Transaction) (string, error)) {
	t.Helper()
	ctx := context.Background()
	outcome := func(db readerOf) string {
		var got string
		err := db.ReadTransaction(ctx, func(tx graph.Transaction) (err error) {
			got, err = read(tx)
			return err
		})
		return fmt.Sprintf("%s (error: %v)", got, err != nil)
	}
	if stock, bt := outcome(d.Driver), outcome(d); stock != bt {
		t.Fatalf("same builder calls answered differently\n stock dawgs: %s\n  BloodTrail: %s", stock, bt)
	}
}

func drainCount[T any](c graph.Cursor[T]) (int, error) {
	n := 0
	for range c.Chan() {
		n++
	}
	return n, c.Error()
}

func TestNodeBuilderReuseAfterFirstMatchesStock(t *testing.T) {
	d := openBuilderReuseDriver(t, graph.StringKind("BuilderReuseEdge"))
	sameOnBothDrivers(t, d, func(tx graph.Transaction) (string, error) {
		q := tx.Nodes().Filter(query.Kind(query.Node(), lazyReadKind))
		if _, err := q.First(); err != nil {
			return "", err
		}
		var ids, kinds int
		if err := q.FetchIDs(func(c graph.Cursor[graph.ID]) (err error) { ids, err = drainCount(c); return err }); err != nil {
			return "", err
		}
		if err := q.FetchKinds(func(c graph.Cursor[graph.KindsResult]) (err error) { kinds, err = drainCount(c); return err }); err != nil {
			return "", err
		}
		count, err := q.Count()
		return fmt.Sprintf("ids %d, kinds %d, count %d", ids, kinds, count), err
	})
}

func TestRelationshipBuilderReuseAfterFirstMatchesStock(t *testing.T) {
	edgeKind := graph.StringKind("BuilderReuseEdge")
	d := openBuilderReuseDriver(t, edgeKind)
	sameOnBothDrivers(t, d, func(tx graph.Transaction) (string, error) {
		q := tx.Relationships().Filter(query.Kind(query.Relationship(), edgeKind))
		if _, err := q.First(); err != nil {
			return "", err
		}
		var triples int
		err := q.FetchTriples(func(c graph.Cursor[graph.RelationshipTripleResult]) (err error) {
			triples, err = drainCount(c)
			return err
		})
		return fmt.Sprintf("triples %d", triples), err
	})
}

func TestRelationshipBuilderReuseAfterQueryMatchesStock(t *testing.T) {
	edgeKind := graph.StringKind("BuilderReuseEdge")
	d := openBuilderReuseDriver(t, edgeKind)

	// A Query that goes to PostgreSQL, final criteria and all, then a Count.
	sameOnBothDrivers(t, d, func(tx graph.Transaction) (string, error) {
		q := tx.Relationships().Filter(query.Kind(query.Relationship(), edgeKind))
		rows := 0
		if err := q.Query(func(results graph.Result) error {
			for results.Next() {
				rows++
			}
			return results.Error()
		}, query.Returning(query.RelationshipID()), query.Offset(1)); err != nil {
			return "", err
		}
		count, err := q.Count()
		return fmt.Sprintf("rows %d, count %d", rows, count), err
	})

	// A Query the engine serves, then a Count: still the same answers.
	sameOnBothDrivers(t, d, func(tx graph.Transaction) (string, error) {
		q := tx.Relationships().Filter(query.Kind(query.Relationship(), edgeKind))
		rows := 0
		if err := q.Query(func(results graph.Result) error {
			for results.Next() {
				rows++
			}
			return results.Error()
		}, query.Returning(query.StartID(), query.EndID())); err != nil {
			return "", err
		}
		count, err := q.Count()
		return fmt.Sprintf("rows %d, count %d", rows, count), err
	})
}
