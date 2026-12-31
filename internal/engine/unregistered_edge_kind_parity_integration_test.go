// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// unregisteredKind and unregisteredKind2 are relationship kinds no test
// creates, so no kind row ever holds them.
const (
	unregisteredKind  = "NeverRegisteredEdge"
	unregisteredKind2 = "NeverRegisteredEdgeToo"
)

// logDecisions points g's engine at a log the test can read.
func (g *pathParityGraph) logDecisions() *lockedBuffer {
	logs := &lockedBuffer{}
	g.eng.cfg.Log = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return logs
}

// assertDeclinesWith requires the engine to decline text for reason alone.
func (g *pathParityGraph) assertDeclinesWith(t *testing.T, logs *lockedBuffer, text, reason string) {
	t.Helper()
	mark := len(logs.String())
	if served, rows := g.engineRows(t, text); served {
		t.Errorf("engine served %v, want a decline (%s)\nquery: %s", rows, reason, text)
		return
	}
	matches := declineReasonAttr.FindAllStringSubmatch(logs.String()[mark:], -1)
	if len(matches) != 1 || matches[0][1] != reason {
		t.Errorf("decline reasons = %v, want exactly one %q\nquery: %s", matches, reason, text)
	}
}

// TestUnregisteredEdgeKindMatchesOracle compares queries whose relationship
// pattern names a kind PostgreSQL's kind table does not hold. dawgs v1.0
// drops the name and answers from the rest; dawgs v0.x fails the query, which
// the engine leaves to it. The engine used to decline every such query under
// both.
func TestUnregisteredEdgeKindMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, twoEdgeKindFixture())

	for _, q := range []string{
		// Beside a registered kind.
		`MATCH p = (a:RU)-[:RM|NeverRegisteredEdge]->(b) RETURN p`,
		`MATCH p = (a:RU)-[:NeverRegisteredEdge|RM|RA|NeverRegisteredEdgeToo]->(b) RETURN p`,
		`MATCH p = (a:RU)<-[:RM|NeverRegisteredEdge]-(b) RETURN p`,
		`MATCH (a:RU)-[:RM|NeverRegisteredEdge]-(b) RETURN a, b`,
		`MATCH p = (a:RU)-[:RM|NeverRegisteredEdge*1..]->(b:RG) RETURN p`,
		`MATCH p = (a:RU)-[:RM|NeverRegisteredEdge*1..2]->(b) RETURN p`,
		`MATCH (a:RG)-[:RM|NeverRegisteredEdge*0..]->(b) RETURN a, b`,
		`MATCH p = shortestPath((a:RU)-[:RM|NeverRegisteredEdge*1..]->(b:RG)) WHERE a <> b RETURN p`,
		`MATCH p = allShortestPaths((a:RU)-[:RM|NeverRegisteredEdge*1..]->(b:RG)) WHERE a <> b RETURN p`,
		`MATCH p = (a:RU)-[:RM|NeverRegisteredEdge]->(b:RG)-[:NeverRegisteredEdge|RM]->(c:RG) RETURN p`,
		`MATCH (a:RU) OPTIONAL MATCH (a)-[:RM|NeverRegisteredEdge]->(b:RG) RETURN a, b`,
		`MATCH (a:RU) WHERE (a)-[:RM|NeverRegisteredEdge]->() RETURN a`,
		`MATCH (a:RU) WHERE NOT (a)-[:RM|NeverRegisteredEdge]->() RETURN a`,
		`MATCH (a:RU) WHERE NOT (a)-[:RM|NeverRegisteredEdge]->(:RG) RETURN a`,
		`MATCH (a:RU)-[:RM|NeverRegisteredEdge]->(b) RETURN b.name, count(a)`,
		`MATCH p = (a:RU)-[:RM|NeverRegisteredEdge]->(b) RETURN p LIMIT 1000`,

		// On its own: matches nothing, and never everything.
		`MATCH p = (a:RU)-[:NeverRegisteredEdge]->(b) RETURN p`,
		`MATCH (a)-[:NeverRegisteredEdge]->(b) RETURN a, b`,
		`MATCH (a)-[:NeverRegisteredEdge]-(b) RETURN a, b`,
		`MATCH (a)-[:NeverRegisteredEdge|NeverRegisteredEdgeToo]->(b) RETURN a, b LIMIT 1000`,
		`MATCH p = (a:RU)-[:NeverRegisteredEdge*1..]->(b) RETURN p`,
		`MATCH p = (a:RU)-[:NeverRegisteredEdge*1..3]->(b) RETURN p`,
		`MATCH (a:RG)-[:NeverRegisteredEdge*0..]->(b) RETURN a, b`,
		`MATCH p = (a:RU)-[:RM]->(b:RG)-[:NeverRegisteredEdge]->(c) RETURN p`,
		`MATCH p = (a:RU)-[:RM]->(b:RG)-[:NeverRegisteredEdge*1..]->(c) RETURN p`,
		`MATCH (a:RU) OPTIONAL MATCH (a)-[:NeverRegisteredEdge]->(b:RG) RETURN a, b`,
		`MATCH (a:RU) WHERE (a)-[:NeverRegisteredEdge]->() RETURN a`,
		`MATCH (a:RU) WHERE NOT (a)-[:NeverRegisteredEdge]->() RETURN a`,
		`MATCH (a:RU) WHERE NOT (a)-[:NeverRegisteredEdge]->(:RG) RETURN a`,
		`MATCH (a:RU)-[:RM]->(b) WHERE NOT (a)-[:NeverRegisteredEdge]->(b) RETURN a, b`,
	} {
		if graphtest.TestDialect() == dialect.Legacy {
			g.assertAlwaysDeclines(t, q)
			if rows, err := g.oracleRows(t, q); err == nil {
				t.Errorf("PostgreSQL answers %v; dawgs v0.x is expected to fail an unregistered kind\nquery: %s", rows, q)
			}
			continue
		}
		g.assertServesOracle(t, q)
	}

	// Free to decline, never free to differ.
	for _, q := range []string{
		`MATCH (a)-[:NeverRegisteredEdge]->(b) RETURN count(a)`,
		`MATCH ()-[r:NeverRegisteredEdge]->() RETURN count(r)`,
		`MATCH ()-[r:RM|NeverRegisteredEdge]->() RETURN count(r)`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) WHERE type(r) = 'NeverRegisteredEdge' RETURN a, b`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) WHERE type(r) <> 'NeverRegisteredEdge' RETURN a, b`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) WHERE NOT type(r) = 'NeverRegisteredEdge' RETURN a, b`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) WHERE type(r) IN ['RM', 'NeverRegisteredEdge'] RETURN a, b`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) WHERE r:NeverRegisteredEdge RETURN a, b`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) WHERE NOT r:NeverRegisteredEdge RETURN a, b`,
		`MATCH (a:RU)-[r:RM|NeverRegisteredEdge]->(b) RETURN type(r), b`,
		`MATCH (a:NeverRegisteredEdge)-[:RM|NeverRegisteredEdge]->(b) RETURN a, b`,
		`MATCH (a:RU)-[:RM|NeverRegisteredEdge]->(b) WHERE NOT b:NeverRegisteredEdge RETURN a, b`,
		`MATCH (a:RU)-[:RM]->(b) WITH b MATCH (c)-[:NeverRegisteredEdge]->(d) RETURN c, d`,
		`MATCH p = shortestPath((a:RU)-[:NeverRegisteredEdge|NeverRegisteredEdgeToo*1..]->(b:RG)) WHERE a <> b RETURN p`,
		`MATCH p = allShortestPaths((a:RU)-[:NeverRegisteredEdge*1..]->(b:RG)) WHERE a <> b RETURN p`,
	} {
		g.assertNeverWrong(t, q)
	}

	// A shortest path none of whose kinds is registered is PostgreSQL's to
	// answer: over the last shape dawgs v1.0.0 returns u0-RM->g0-RM->g1, a
	// path of another kind, where v1.0.2 returns nothing.
	for _, q := range []string{
		`MATCH p = shortestPath((a:RU)-[:NeverRegisteredEdge*1..]->(b:RG)) WHERE a <> b RETURN p`,
		`MATCH p = allShortestPaths((a:RU)-[:NeverRegisteredEdge*1..]->(b:RG)) WHERE a <> b RETURN p`,
		fmt.Sprintf(`MATCH p = allShortestPaths((a)-[:NeverRegisteredEdge*1..3]->(b)) WHERE id(a) = %d AND id(b) = %d RETURN p`, g.ids["u0"], g.ids["g1"]),
	} {
		g.assertAlwaysDeclines(t, q)
	}
}

// TestUnregisteredEdgeKindIsConfirmed: the engine takes a kind as missing only
// on PostgreSQL's word. A kind another writer registered, and an edge carrying
// it, that the View has not caught up with must not read as "matches nothing".
func TestUnregisteredEdgeKindIsConfirmed(t *testing.T) {
	if graphtest.TestDialect() == dialect.Legacy {
		t.Skip("dawgs v0.x fails a query naming an unregistered kind, so none is planned")
	}
	ctx := context.Background()
	const late = "RegisteredLateEdge"
	dsn := graphtest.PGAvailable(t)
	deleteKinds(t, ctx, dsn, []string{late})

	g := seedPathParityGraph(t, twoEdgeKindFixture())
	logs := g.logDecisions()
	t.Cleanup(func() {
		graphtest.WipeGraph(t, g.pg)
		deleteKinds(t, ctx, dsn, []string{late})
	})

	const q = `MATCH p = (a:RU)-[:RM|RegisteredLateEdge]->(b) RETURN p`
	g.assertServesOracle(t, q)

	if err := g.pg.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateRelationshipByIDs(g.ids["u2"], g.ids["g1"], graph.StringKind(late), graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("create the late edge: %v", err)
	}
	g.assertDeclinesWith(t, logs, q, reasonUnknownKind)

	// Once the View holds the kind, the query is an ordinary one.
	if err := g.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	g.assertServesOracle(t, q)
}

// TestUnregisteredEdgeKindBuilderMatchesOracle is the same comparison for the
// relationship queries BloodHound builds without Cypher text.
func TestUnregisteredEdgeKindBuilderMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, twoEdgeKindFixture())
	ctx := context.Background()
	legacy := graphtest.TestDialect() == dialect.Legacy
	kinds := func(names ...string) graph.Kinds {
		out := make(graph.Kinds, len(names))
		for i, name := range names {
			out[i] = graph.StringKind(name)
		}
		return out
	}

	for _, tc := range []struct {
		name  string
		kinds graph.Kinds
		paths bool // whether a path joins u0 to g1 over these kinds
	}{
		{name: "beside a registered kind", kinds: kinds("RM", unregisteredKind), paths: true},
		{name: "alone", kinds: kinds(unregisteredKind)},
		{name: "two", kinds: kinds(unregisteredKind, unregisteredKind2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := query.KindIn(query.Relationship(), tc.kinds...)

			var (
				wantIDs []graph.ID
				wantErr error
			)
			if err := g.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
				wantErr = tx.Relationships().Filter(filter).FetchIDs(func(cursor graph.Cursor[graph.ID]) error {
					for id := range cursor.Chan() {
						wantIDs = append(wantIDs, id)
					}
					return cursor.Error()
				})
				return nil
			}); err != nil && wantErr == nil {
				t.Fatalf("ReadTransaction: %v", err)
			}

			spec := recognize.RelSpec{EdgeKinds: tc.kinds}
			count, countServed := g.eng.TryRelCount(ctx, spec)
			cursor, idsServed := g.eng.TryRelFetchIDs(ctx, spec)
			if legacy {
				if countServed || idsServed {
					t.Fatalf("served (count %v, ids %v), want declined under dawgs v0.x", countServed, idsServed)
				}
				if wantErr == nil {
					t.Fatalf("PostgreSQL answers %v; dawgs v0.x is expected to fail an unregistered kind", wantIDs)
				}
				return
			}
			if wantErr != nil {
				t.Fatalf("PostgreSQL raises %v; the fixture no longer shows this case", wantErr)
			}
			if !countServed || !idsServed {
				t.Fatalf("declined (count served %v, ids served %v), want served", countServed, idsServed)
			}
			var gotIDs []graph.ID
			for id := range cursor.Chan() {
				gotIDs = append(gotIDs, id)
			}
			if err := cursor.Error(); err != nil {
				t.Fatalf("cursor: %v", err)
			}
			slices.Sort(gotIDs)
			slices.Sort(wantIDs)
			if !reflect.DeepEqual(gotIDs, wantIDs) || count != int64(len(wantIDs)) {
				t.Errorf("engine returned ids %v (count %d), PostgreSQL %v", gotIDs, count, wantIDs)
			}

			start, end := []graph.ID{g.ids["u0"]}, []graph.ID{g.ids["g1"]}
			var (
				paths  graph.PathSet
				served bool
			)
			if err := g.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
				paths, served = g.eng.TryAllShortestPaths(ctx, tx, recognize.PathQuery{
					Start:     recognize.Endpoint{IDs: start},
					End:       recognize.Endpoint{IDs: end},
					EdgeKinds: tc.kinds,
					Mode:      recognize.ModeAll,
				})
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction: %v", err)
			}
			if !served {
				t.Fatal("TryAllShortestPaths declined, want served")
			}
			var want graph.PathSet
			for _, found := range oraclePathsByPair(t, ctx, g.pg, start, end, tc.kinds, false) {
				want = append(want, found...)
			}
			if (len(want) > 0) != tc.paths {
				t.Fatalf("PostgreSQL returns %d paths; the fixture no longer shows this case", len(want))
			}
			assertSameSet(t, paths, want, !tc.paths)
		})
	}
}
