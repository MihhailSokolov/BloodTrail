// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"testing"

	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// TestServedResultsStopAtCloseLikePostgreSQL pins what a served result does
// once its caller closes it part-way through: what PostgreSQL's result does,
// which is to return no further row. It covers both served graph.Result
// kinds, a Cypher answer and a builder row projection.
func TestServedResultsStopAtCloseLikePostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	buf := installLogCapture(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	nodeKind, edgeKind := graph.StringKind("ResultCloseNode"), graph.StringKind("ResultCloseEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	var hub graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		n, err := tx.CreateNode(graph.NewProperties(), nodeKind)
		if err != nil {
			return err
		}
		hub = n.ID
		for i := 0; i < 3; i++ {
			far, err := tx.CreateNode(graph.NewProperties(), nodeKind)
			if err != nil {
				return err
			}
			if _, err := tx.CreateRelationshipByIDs(hub, far.ID, edgeKind, graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	cfg := dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool}
	schema := graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}
	oracle := openAssertedOracle(t, ctx, cfg, schema)
	bt, err := dawgs.Open(ctx, bloodtrail.DriverName, cfg)
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = bt.Close(ctx) })
	if err := bt.AssertSchema(ctx, schema); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	waitForBootLoad(t, bt.(*bloodtrail.Driver))

	// afterClose reads one row, closes the result, and reports whether Next
	// then still returns a row.
	afterClose := func(t *testing.T, result graph.Result) bool {
		t.Helper()
		if !result.Next() {
			t.Fatalf("no first row: %v", result.Error())
		}
		result.Close()
		return result.Next()
	}

	for _, tc := range []struct {
		name   string
		marker string
		run    func(t *testing.T, tx graph.Transaction) bool
	}{
		{
			name:   "cypher",
			marker: cypherServedMarker,
			run: func(t *testing.T, tx graph.Transaction) bool {
				return afterClose(t, tx.Query("MATCH (n:ResultCloseNode) RETURN n", nil))
			},
		},
		{
			name:   "builder row projection",
			marker: builderServedMarker,
			run: func(t *testing.T, tx graph.Transaction) bool {
				var more bool
				if err := tx.Relationships().Filter(query.Kind(query.Relationship(), edgeKind)).Query(func(result graph.Result) error {
					more = afterClose(t, result)
					return nil
				}, query.Returning(query.StartID(), query.EndID())); err != nil {
					t.Fatalf("query: %v", err)
				}
				return more
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want, got bool
			if err := oracle.ReadTransaction(ctx, func(tx graph.Transaction) error {
				want = tc.run(t, tx)
				return nil
			}); err != nil {
				t.Fatalf("oracle read: %v", err)
			}
			before := markerCount(buf, tc.marker)
			if err := bt.ReadTransaction(ctx, func(tx graph.Transaction) error {
				got = tc.run(t, tx)
				return nil
			}); err != nil {
				t.Fatalf("bloodtrail read: %v", err)
			}
			if served := markerCount(buf, tc.marker) - before; served != 1 {
				t.Fatalf("served marker delta %d, want 1: the engine did not serve the query", served)
			}
			if got != want {
				t.Fatalf("Next() after Close = %v served, %v from PostgreSQL", got, want)
			}
		})
	}
}
