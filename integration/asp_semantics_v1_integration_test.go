// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

// aspV1TraversalShapes is the dataset TestTryCypherDifferential
// (internal/engine/cypher_integration_test.go) runs its shortest-path
// queries over: a chain, a diamond and an allowed/blocked split.
const aspV1TraversalShapes = "../testdata/dawgs/traversal_shapes.json"

// readCommittedRead is what dawgs v1.0's
// pg.OptionSetTransactionIsolation(pgx.ReadCommitted) does to a read
// transaction, built by hand because dawgs v0.x has no such option and this
// file compiles against every supported dawgs.
func readCommittedRead() graph.TransactionOption {
	return func(cfg *graph.TransactionConfig) {
		if pgCfg, ok := cfg.DriverConfig.(*pg.Config); ok {
			pgCfg.Options.IsoLevel = pgx.ReadCommitted
		}
	}
}

// repeatableReadRead is what dawgs v1.0's
// pg.OptionSetTransactionIsolation(pgx.RepeatableRead) does to a read
// transaction: REPEATABLE READ, READ WRITE (the temporary tables its
// shortest-path functions create need it). Built by hand for the same reason
// as readCommittedRead.
func repeatableReadRead() graph.TransactionOption {
	return func(cfg *graph.TransactionConfig) {
		if pgCfg, ok := cfg.DriverConfig.(*pg.Config); ok {
			pgCfg.Options.IsoLevel = pgx.RepeatableRead
			pgCfg.Options.AccessMode = pgx.ReadWrite
		}
	}
}

// aspV1PathSignatures runs text in one ReadTransaction of db opened with
// options and renders its paths (renderPathSignatures), sorted. A query
// error is returned, not fatal: in an explicit READ COMMITTED transaction
// PostgreSQL refuses every shortest-path query under dawgs v1.0.
func aspV1PathSignatures(ctx context.Context, db graph.Database, text string, options ...graph.TransactionOption) ([]string, error) {
	var paths graph.PathSet
	err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(text, map[string]any{})
		defer result.Close()
		for result.Next() {
			var p graph.Path
			if err := result.Scan(&p); err != nil {
				return err
			}
			paths = append(paths, p)
		}
		return result.Error()
	}, options...)
	if err != nil {
		return nil, err
	}
	sigs := renderPathSignatures(paths)
	sort.Strings(sigs)
	return sigs, nil
}

// aspV1BuilderPaths runs FetchAllShortestPaths for one (start, end) pair in
// one ReadTransaction of db opened with options, the call BloodHound's
// pathfinding endpoint makes, and renders its paths, sorted.
func aspV1BuilderPaths(ctx context.Context, db graph.Database, start, end graph.ID, options ...graph.TransactionOption) ([]string, error) {
	var paths graph.PathSet
	err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
		criteria := query.And(query.Equals(query.StartID(), start), query.Equals(query.EndID(), end))
		return tx.Relationships().Filter(criteria).FetchAllShortestPaths(func(cursor graph.Cursor[graph.Path]) error {
			for p := range cursor.Chan() {
				paths = append(paths, p)
			}
			return cursor.Error()
		})
	}, options...)
	if err != nil {
		return nil, err
	}
	sigs := renderPathSignatures(paths)
	sort.Strings(sigs)
	return sigs, nil
}

// loadASPV1PropertyFixture adds, through the plain pg driver, the property
// fixture TestTryCypherDifferential's shortestPath/allShortestPaths cases
// need beside traversal_shapes.json, and returns the ids those cases name.
func loadASPV1PropertyFixture(t *testing.T, ctx context.Context, db graph.Database) map[string]graph.ID {
	t.Helper()

	var (
		propNode      = graph.StringKind("PropNode")
		propEdge      = graph.StringKind("PropEdge")
		multiKindA    = graph.StringKind("MultiKindA")
		multiKindB    = graph.StringKind("MultiKindB")
		multiKindEdge = graph.StringKind("MultiKindEdge")
		hydratedEdge  = graph.StringKind("HydratedPropEdge")
	)
	ids := map[string]graph.ID{}
	if err := db.WriteTransaction(ctx, func(tx graph.Transaction) error {
		node := func(name string, props *graph.Properties, kinds ...graph.Kind) error {
			n, err := tx.CreateNode(props, kinds...)
			if err != nil {
				return fmt.Errorf("create %s: %w", name, err)
			}
			ids[name] = n.ID
			return nil
		}
		edge := func(start, end string, kind graph.Kind, props *graph.Properties) error {
			if _, err := tx.CreateRelationshipByIDs(ids[start], ids[end], kind, props); err != nil {
				return fmt.Errorf("create %s->%s: %w", start, end, err)
			}
			return nil
		}
		for _, step := range []func() error{
			// NOT + COALESCE: two candidate starts, one filtered out.
			func() error {
				return node("match", graph.NewProperties().Set("hasspn", true).Set("silent", false), propNode)
			},
			func() error {
				return node("excluded", graph.NewProperties().Set("hasspn", true).Set("silent", true), propNode)
			},
			func() error { return node("coalesceEnd", graph.NewProperties(), propNode) },
			func() error { return edge("match", "coalesceEnd", propEdge, graph.NewProperties()) },
			func() error { return edge("excluded", "coalesceEnd", propEdge, graph.NewProperties()) },
			// Regex: two candidate ends, one filtered out.
			func() error { return node("regexStart", graph.NewProperties(), propNode) },
			func() error { return node("admin", graph.NewProperties().Set("name", "Administrator"), propNode) },
			func() error { return node("operator", graph.NewProperties().Set("name", "operator"), propNode) },
			func() error { return edge("regexStart", "admin", propEdge, graph.NewProperties()) },
			func() error { return edge("regexStart", "operator", propEdge, graph.NewProperties()) },
			// An edge with a real property bag, so hydration is compared.
			func() error { return node("hydratedStart", graph.NewProperties(), propNode) },
			func() error { return node("hydratedEnd", graph.NewProperties(), propNode) },
			func() error {
				return edge("hydratedStart", "hydratedEnd", hydratedEdge, graph.NewProperties().Set("since", "2020-01-01").Set("weight", float64(7)))
			},
			// Multi-label start: only the node carrying both labels qualifies.
			func() error {
				return node("multiMatch", graph.NewProperties().Set("name", "alice"), multiKindA, multiKindB)
			},
			func() error { return node("multiDecoy", graph.NewProperties().Set("name", "alice"), multiKindA) },
			func() error { return node("multiEnd", graph.NewProperties(), propNode) },
			func() error { return edge("multiMatch", "multiEnd", multiKindEdge, graph.NewProperties()) },
			func() error { return edge("multiDecoy", "multiEnd", multiKindEdge, graph.NewProperties()) },
		} {
			if err := step(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("load property fixture: %v", err)
	}
	return ids
}

// TestV1AllShortestPathsServedAndMatch: under dawgs v1.0 every
// shortestPath/allShortestPaths query of TestTryCypherDifferential's list
// (internal/engine/cypher_integration_test.go) is served from memory and
// equals PostgreSQL's paths. Before v1.0's all-shortest-paths functions were
// recognised (gate.go, harnessSemantics), every allShortestPaths query there
// declined with shortest_semantics.
//
// In an explicit REPEATABLE READ read transaction PostgreSQL answers each
// query as in autocommit, and the engine serves it the same way.
//
// The same queries inside an explicit READ COMMITTED read transaction
// decline with shortest_semantics: dawgs v1.0 opens that transaction READ
// ONLY, and its shortest-path functions create temporary tables, so
// PostgreSQL refuses every one of them (SQLSTATE 25006). The engine must
// not answer what PostgreSQL refuses, so the caller gets PostgreSQL's error.
// BloodHound's own reads pass no isolation option and run autocommit.
//
// The builder half: FetchAllShortestPaths is served in autocommit and in
// REPEATABLE READ, declines the same way in READ COMMITTED, and declines a
// pair whose start is its end
// (self_endpoint) -- v1.0.2 refuses every such pair with SQLSTATE 22023,
// v1.0.0 only one whose node has an outgoing edge, and declining hands the
// caller whichever answer the linked dawgs gives.
func TestV1AllShortestPathsServedAndMatch(t *testing.T) {
	if graphtest.TestDialect() == dialect.Legacy {
		t.Skip("dawgs v0.x: the engine reads v0.x's harnesses as before (TestShortestPathLevelParity)")
	}
	dsn := graphtest.PGAvailable(t)
	buf := installLogCapture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("captured log:\n%s", buf.String())
		}
	})

	oracle, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, oracle)

	rawBT, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = rawBT.Close(ctx) })
	d, ok := rawBT.(*bloodtrail.Driver)
	if !ok {
		t.Fatalf("expected *bloodtrail.Driver, got %T", rawBT)
	}
	if err := d.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema on bloodtrail driver: %v", err)
	}
	waitForBootLoad(t, d)

	ids := map[string]graph.ID{}
	for name, id := range graphtest.LoadDataset(t, oracle, aspV1TraversalShapes) {
		ids[name] = id
	}
	for name, id := range loadASPV1PropertyFixture(t, ctx, oracle) {
		ids[name] = id
	}
	if err := bloodtrail.TestingEngine(d).RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	rebuilds := bloodtrail.TestingEngine(d).RebuildCount()

	cases := []struct{ name, text string }{
		{"chain shortestPath with id() endpoints", fmt.Sprintf(`MATCH p = shortestPath((s)-[*1..]->(e)) WHERE id(s) = %d AND id(e) = %d RETURN p`, ids["c0"], ids["c10"])},
		{"diamond allShortestPaths with id() endpoints", fmt.Sprintf(`MATCH p = allShortestPaths((s)-[*1..]->(e)) WHERE id(s) = %d AND id(e) = %d RETURN p`, ids["d0"], ids["d4"])},
		{"kind-filtered variant restricted to Allowed edges", fmt.Sprintf(`MATCH p = shortestPath((s)-[:Allowed*1..]->(e)) WHERE id(s) = %d AND id(e) = %d RETURN p`, ids["s0"], ids["s3"])},
		{"NOT + COALESCE endpoint predicate", fmt.Sprintf(`MATCH p = shortestPath((s)-[:PropEdge*1..]->(e)) WHERE id(e) = %d AND s.hasspn = true AND NOT COALESCE(s.silent, false) = true RETURN p`, ids["coalesceEnd"])},
		{"regex endpoint predicate", fmt.Sprintf(`MATCH p = shortestPath((s)-[:PropEdge*1..]->(e)) WHERE id(s) = %d AND e.name =~ '(?i)^admin.*$' RETURN p`, ids["regexStart"])},
		{"multi-label endpoint ANDs its kinds", fmt.Sprintf(`MATCH p = allShortestPaths((s:MultiKindA:MultiKindB)-[:MultiKindEdge*1..]->(e)) WHERE id(e) = %d AND s.name = 'alice' RETURN p`, ids["multiEnd"])},
		{"shortestPath with a real hydrated edge property bag", fmt.Sprintf(`MATCH p = shortestPath((s)-[:HydratedPropEdge*1..]->(e)) WHERE id(s) = %d AND id(e) = %d RETURN p`, ids["hydratedStart"], ids["hydratedEnd"])},
	}

	for _, tc := range cases {
		t.Run("autocommit/"+tc.name, func(t *testing.T) {
			want, err := aspV1PathSignatures(ctx, oracle, tc.text)
			if err != nil {
				t.Fatalf("postgresql: %v", err)
			}
			if len(want) == 0 {
				t.Fatalf("postgresql returned no paths: the fixture no longer shows this case")
			}

			before := markerCount(buf, cypherServedMarker)
			got, err := aspV1PathSignatures(ctx, d, tc.text)
			if err != nil {
				t.Fatalf("bloodtrail: %v", err)
			}
			if served := markerCount(buf, cypherServedMarker) - before; served != 1 {
				t.Fatalf("%q log count changed by %d, want 1", cypherServedMarker, served)
			}
			if strings.Join(got, "|") != strings.Join(want, "|") {
				t.Fatalf("paths differ\n bloodtrail: %v\n postgresql: %v", got, want)
			}
		})
	}

	for _, tc := range cases {
		t.Run("repeatable read/"+tc.name, func(t *testing.T) {
			want, err := aspV1PathSignatures(ctx, oracle, tc.text, repeatableReadRead())
			if err != nil {
				t.Fatalf("postgresql: %v", err)
			}
			if len(want) == 0 {
				t.Fatalf("postgresql returned no paths: the fixture no longer shows this case")
			}

			before := markerCount(buf, cypherServedMarker)
			got, err := aspV1PathSignatures(ctx, d, tc.text, repeatableReadRead())
			if err != nil {
				t.Fatalf("bloodtrail: %v", err)
			}
			if served := markerCount(buf, cypherServedMarker) - before; served != 1 {
				t.Fatalf("%q log count changed by %d, want 1", cypherServedMarker, served)
			}
			if strings.Join(got, "|") != strings.Join(want, "|") {
				t.Fatalf("paths differ\n bloodtrail: %v\n postgresql: %v", got, want)
			}
		})
	}

	for _, tc := range cases {
		t.Run("read committed/"+tc.name, func(t *testing.T) {
			if _, err := aspV1PathSignatures(ctx, oracle, tc.text, readCommittedRead()); err == nil {
				t.Fatalf("postgresql answered in a READ COMMITTED read transaction: the decline below no longer stands in for its refusal")
			}

			before := buf.String()
			served := markerCount(buf, cypherServedMarker)
			if _, err := aspV1PathSignatures(ctx, d, tc.text, readCommittedRead()); err == nil {
				t.Fatalf("bloodtrail answered where postgresql refuses")
			}
			if delta := markerCount(buf, cypherServedMarker) - served; delta != 0 {
				t.Fatalf("%q log count changed by %d, want 0", cypherServedMarker, delta)
			}
			if reason := declineReason(buf.String()[len(before):]); reason != "shortest_semantics" {
				t.Fatalf("decline reason = %q, want %q", reason, "shortest_semantics")
			}
		})
	}

	t.Run("builder/one pair, autocommit", func(t *testing.T) {
		want, err := aspV1BuilderPaths(ctx, oracle, ids["d0"], ids["d4"])
		if err != nil || len(want) == 0 {
			t.Fatalf("postgresql = %v, %v; want paths", want, err)
		}
		before := markerCount(buf, servedMarker)
		got, err := aspV1BuilderPaths(ctx, d, ids["d0"], ids["d4"])
		if err != nil {
			t.Fatalf("bloodtrail: %v", err)
		}
		if served := markerCount(buf, servedMarker) - before; served != 1 {
			t.Fatalf("%q log count changed by %d, want 1", servedMarker, served)
		}
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Fatalf("paths differ\n bloodtrail: %v\n postgresql: %v", got, want)
		}
	})

	t.Run("builder/one pair, repeatable read", func(t *testing.T) {
		want, err := aspV1BuilderPaths(ctx, oracle, ids["d0"], ids["d4"], repeatableReadRead())
		if err != nil || len(want) == 0 {
			t.Fatalf("postgresql = %v, %v; want paths", want, err)
		}
		before := markerCount(buf, servedMarker)
		got, err := aspV1BuilderPaths(ctx, d, ids["d0"], ids["d4"], repeatableReadRead())
		if err != nil {
			t.Fatalf("bloodtrail: %v", err)
		}
		if served := markerCount(buf, servedMarker) - before; served != 1 {
			t.Fatalf("%q log count changed by %d, want 1", servedMarker, served)
		}
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Fatalf("paths differ\n bloodtrail: %v\n postgresql: %v", got, want)
		}
	})

	t.Run("builder/one pair, read committed", func(t *testing.T) {
		if _, err := aspV1BuilderPaths(ctx, oracle, ids["d0"], ids["d4"], readCommittedRead()); err == nil {
			t.Fatalf("postgresql answered in a READ COMMITTED read transaction: the decline below no longer stands in for its refusal")
		}
		before := buf.String()
		if _, err := aspV1BuilderPaths(ctx, d, ids["d0"], ids["d4"], readCommittedRead()); err == nil {
			t.Fatalf("bloodtrail answered where postgresql refuses")
		}
		if reason := declineReason(buf.String()[len(before):]); reason != "shortest_semantics" {
			t.Fatalf("decline reason = %q, want %q", reason, "shortest_semantics")
		}
	})

	// d4 is the diamond's sink: no outgoing edge.
	t.Run("builder/start is the end", func(t *testing.T) {
		want, wantErr := aspV1BuilderPaths(ctx, oracle, ids["d4"], ids["d4"])
		before := buf.String()
		got, gotErr := aspV1BuilderPaths(ctx, d, ids["d4"], ids["d4"])
		if reason := declineReason(buf.String()[len(before):]); reason != "self_endpoint" {
			t.Fatalf("decline reason = %q, want %q", reason, "self_endpoint")
		}
		if (gotErr == nil) != (wantErr == nil) || strings.Join(got, "|") != strings.Join(want, "|") {
			t.Fatalf("bloodtrail = %v, %v; postgresql = %v, %v", got, gotErr, want, wantErr)
		}
	})

	assertRebuildCountUnchanged(t, d, rebuilds, t.Name())
}
