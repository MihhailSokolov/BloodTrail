// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"math"
	"testing"

	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// TestBuilderIDAboveInt64GetsPostgreSQLsAnswer pins builder and path queries
// carrying an id above math.MaxInt64 (a negative int64 id converted to
// graph.ID) to PostgreSQL's outcome, and to being handed to PostgreSQL. For a
// builder query that outcome is an error: pgx cannot encode the id as an int8
// parameter. The engine used to treat the id as one no node has and serve an
// empty or partial answer instead. (dawgs v0.x's shortest-path query renders
// the id into its SQL, and finds no path; the engine declines it all the
// same, which is always safe.)
func TestBuilderIDAboveInt64GetsPostgreSQLsAnswer(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	buf := installLogCapture(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	nodeKind, edgeKind := graph.StringKind("IDRangeNode"), graph.StringKind("IDRangeEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	var a, b graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		na, err := tx.CreateNode(graph.NewProperties(), nodeKind)
		if err != nil {
			return err
		}
		nb, err := tx.CreateNode(graph.NewProperties(), nodeKind)
		if err != nil {
			return err
		}
		a, b = na.ID, nb.ID
		_, err = tx.CreateRelationshipByIDs(a, b, edgeKind, graph.NewProperties())
		return err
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

	huge := graph.ID(math.MaxUint64)
	for _, tc := range []struct {
		name    string
		builder bool
		run     func(tx graph.Transaction) (int64, error)
	}{
		{"relationship count, start id", true, func(tx graph.Transaction) (int64, error) {
			return tx.Relationships().Filter(query.Equals(query.StartID(), huge)).Count()
		}},
		{"relationship count, start id in a list", true, func(tx graph.Transaction) (int64, error) {
			return tx.Relationships().Filter(query.InIDs(query.StartID(), huge, a)).Count()
		}},
		{"node count, kind and id", true, func(tx graph.Transaction) (int64, error) {
			return tx.Nodes().Filter(query.And(query.Kind(query.Node(), nodeKind), query.Equals(query.NodeID(), huge))).Count()
		}},
		{"shortest paths", false, func(tx graph.Transaction) (int64, error) {
			var paths int64
			err := tx.Relationships().Filter(query.And(query.Equals(query.StartID(), huge), query.Equals(query.EndID(), b))).FetchAllShortestPaths(func(cursor graph.Cursor[graph.Path]) error {
				for range cursor.Chan() {
					paths++
				}
				return cursor.Error()
			})
			return paths, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want, got int64
			wantErr := oracle.ReadTransaction(ctx, func(tx graph.Transaction) (err error) {
				want, err = tc.run(tx)
				return err
			})
			if tc.builder && wantErr == nil {
				t.Fatal("PostgreSQL answered a builder query with an id above int64; the test's premise no longer holds")
			}
			served := markerCount(buf, builderServedMarker) + markerCount(buf, servedMarker)
			gotErr := bt.ReadTransaction(ctx, func(tx graph.Transaction) (err error) {
				got, err = tc.run(tx)
				return err
			})
			if delta := markerCount(buf, builderServedMarker) + markerCount(buf, servedMarker) - served; delta != 0 {
				t.Fatalf("the engine served the query (served markers +%d), want it handed to PostgreSQL", delta)
			}
			switch {
			case wantErr != nil && gotErr == nil:
				t.Fatalf("BloodTrail answered %d, PostgreSQL failed: %v", got, wantErr)
			case wantErr == nil && (gotErr != nil || got != want):
				t.Fatalf("BloodTrail = (%d, %v), PostgreSQL = (%d, nil)", got, gotErr, want)
			}
		})
	}
}
