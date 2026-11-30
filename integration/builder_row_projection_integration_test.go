// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// TestBuilderRowProjectionsMatchPostgreSQL pins the three relationship-query
// row projections the engine serves (TryRelQueryRows) to PostgreSQL's own
// answer on the linked dawgs version: the same Keys(), the same rows with
// the same Go value types (ids as int64, a node's kinds as a []any of names,
// a relationship's kind as a string), and the same Scan results into every
// target dawgs' consumers or a caller might use -- *graph.ID, *graph.Kinds,
// *graph.Kind (what container.FetchDirectedGraph and
// traversal.shallowFetchRelationships scan into) and the plain integers
// PostgreSQL's ids also map to.
//
// The far nodes carry three kinds stored in an order that is neither their
// kind ids' order nor their names', so an answer that names a node's kinds
// in any order other than the one PostgreSQL returns them in is caught; one
// more far node carries no kind at all.
func TestBuilderRowProjectionsMatchPostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	buf := installLogCapture(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	midKind := graph.StringKind("RowProjectionMid")
	alphaKind := graph.StringKind("RowProjectionAlpha")
	zuluKind := graph.StringKind("RowProjectionZulu")
	edgeKind := graph.StringKind("RowProjectionEdge")
	// Asserted one at a time, in this order, so that on a fresh kind table
	// mid < alpha < zulu by id.
	ids := map[string]int16{}
	for _, kind := range []graph.Kind{midKind, alphaKind, zuluKind, edgeKind} {
		kindIDs, err := pgDriver.AssertKinds(ctx, graph.Kinds{kind})
		if err != nil {
			t.Fatalf("assert %s: %v", kind, err)
		}
		ids[kind.String()] = kindIDs[0]
	}
	stored := graph.Kinds{zuluKind, midKind, alphaKind}
	byID := append(graph.Kinds(nil), stored...)
	sort.Slice(byID, func(i, j int) bool { return ids[byID[i].String()] < ids[byID[j].String()] })
	byName := append(graph.Kinds(nil), stored...)
	sort.Slice(byName, func(i, j int) bool { return byName[i].String() < byName[j].String() })
	if reflect.DeepEqual(stored, byID) || reflect.DeepEqual(stored, byName) {
		t.Fatalf("the stored kind order %v matches the id order %v or the name order %v; the test would not tell them apart", stored, byID, byName)
	}

	var hub graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		n, err := tx.CreateNode(graph.NewProperties(), midKind)
		if err != nil {
			return err
		}
		hub = n.ID
		for i := 0; i < 4; i++ {
			kinds := stored
			if i == 3 {
				kinds = nil
			}
			far, err := tx.CreateNode(graph.NewProperties(), kinds...)
			if err != nil {
				return err
			}
			if _, err := tx.CreateRelationshipByIDs(hub, far.ID, edgeKind, graph.NewProperties()); err != nil {
				return err
			}
			if _, err := tx.CreateRelationshipByIDs(far.ID, hub, edgeKind, graph.NewProperties()); err != nil {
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
	d := bt.(*bloodtrail.Driver)
	waitForBootLoad(t, d)

	// render describes every row the way a caller can observe it.
	render := func(db graph.Database, crit, ret graph.Criteria, ordered bool) (keys []string, rows []string) {
		t.Helper()
		if err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
			q := tx.Relationships().Filter(crit)
			if ordered {
				q = q.OrderBy(query.Order(query.Identity(query.Relationship()), query.Ascending()))
			}
			return q.Query(func(r graph.Result) error {
				for r.Next() {
					keys = r.Keys()
					values := r.Values()
					row := fmt.Sprintf("%#v |", values)
					for _, v := range values {
						var (
							id    graph.ID
							kinds graph.Kinds
							kind  graph.Kind
							i64   int64
							u64   uint64
						)
						mapper := r.Mapper()
						row += fmt.Sprintf(" id:%v", mapped(mapper.Map(v, &id), id))
						row += fmt.Sprintf(" kinds:%v", mapped(mapper.Map(v, &kinds), kinds))
						row += fmt.Sprintf(" kind:%v", mapped(mapper.Map(v, &kind), kind))
						row += fmt.Sprintf(" int64:%v", mapped(mapper.Map(v, &i64), i64))
						row += fmt.Sprintf(" uint64:%v", mapped(mapper.Map(v, &u64), u64))
					}
					rows = append(rows, row)
				}
				return r.Error()
			}, ret)
		}); err != nil {
			t.Fatalf("query: %v", err)
		}
		if !ordered {
			sort.Strings(rows)
		}
		return keys, rows
	}

	for _, tc := range []struct {
		name    string
		crit    graph.Criteria
		ret     graph.Criteria
		ordered bool
	}{
		{
			name: "start and end ids",
			crit: query.Kind(query.Relationship(), edgeKind),
			ret:  query.Returning(query.StartID(), query.EndID()),
		},
		{
			name:    "outbound step",
			crit:    query.And(query.Equals(query.StartID(), hub), query.Kind(query.Relationship(), edgeKind)),
			ret:     query.Returning(query.EndID(), query.KindsOf(query.End()), query.RelationshipID(), query.KindsOf(query.Relationship())),
			ordered: true,
		},
		{
			name:    "inbound step",
			crit:    query.And(query.Equals(query.EndID(), hub), query.Kind(query.Relationship(), edgeKind)),
			ret:     query.Returning(query.StartID(), query.KindsOf(query.Start()), query.RelationshipID(), query.KindsOf(query.Relationship())),
			ordered: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := markerCount(buf, builderServedMarker)
			gotKeys, gotRows := render(bt, tc.crit, tc.ret, tc.ordered)
			if served := markerCount(buf, builderServedMarker) - before; served != 1 {
				t.Fatalf("builder served marker delta %d, want 1: the engine did not serve the projection", served)
			}
			wantKeys, wantRows := render(oracle, tc.crit, tc.ret, tc.ordered)
			if len(wantRows) == 0 {
				t.Fatal("PostgreSQL returned no rows; the comparison would be vacuous")
			}
			if !reflect.DeepEqual(gotKeys, wantKeys) {
				t.Errorf("Keys() differ\n engine: %q\n     pg: %q", gotKeys, wantKeys)
			}
			if !reflect.DeepEqual(gotRows, wantRows) {
				t.Errorf("rows differ\n engine:\n  %s\n     pg:\n  %s", joinRows(gotRows), joinRows(wantRows))
			}
		})
	}
}

// mapped renders one Mapper().Map outcome: the value it produced, or
// "unmapped".
func mapped(ok bool, value any) string {
	if !ok {
		return "unmapped"
	}
	return fmt.Sprintf("%v", value)
}

func joinRows(rows []string) string {
	out := ""
	for i, row := range rows {
		if i > 0 {
			out += "\n  "
		}
		out += row
	}
	return out
}
