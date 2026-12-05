// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// dawgs v0.x stops an expansion with no upper bound (`*1..`, a shortestPath
// or a pathfinding search) at 15 hops. dawgs v1.0 has no such cap: it bounds
// the search with a traversal budget instead, which graphtest.OpenPG lifts,
// so PostgreSQL there answers the whole question. The engine has to follow
// the linked version's rule, whichever answer that gives.

// depthCapUser and depthCapMemberOf are the chain fixtures' kinds.
var (
	depthCapUser     = graph.StringKind("User")
	depthCapMemberOf = graph.StringKind("MemberOf")
)

// depthCapFixture is an engine serving a MemberOf chain n0 -> n1 -> ... of
// User nodes, built from the PostgreSQL database it is compared with.
type depthCapFixture struct {
	pg   *pg.Driver
	eng  *Engine
	logs *lockedBuffer
	ids  []graph.ID
}

// openDepthCapChain loads a chain of nodes User nodes named n0 to
// n<nodes-1>, linked by MemberOf edges in order, and builds an engine over it.
func openDepthCapChain(t *testing.T, ctx context.Context, nodes int) depthCapFixture {
	t.Helper()

	dsn := graphtest.PGAvailable(t)
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{depthCapUser, depthCapMemberOf}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}

	f := depthCapFixture{pg: pgDriver, logs: &lockedBuffer{}}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := 0; i < nodes; i++ {
			n, err := tx.CreateNode(graph.NewProperties().Set("name", fmt.Sprintf("n%d", i)), depthCapUser)
			if err != nil {
				return err
			}
			f.ids = append(f.ids, n.ID)
		}
		for i := 1; i < nodes; i++ {
			if _, err := tx.CreateRelationshipByIDs(f.ids[i-1], f.ids[i], depthCapMemberOf, graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed chain: %v", err)
	}

	f.eng = New(pgDriver, pool, Config{
		Enabled: true,
		Dialect: graphtest.TestDialect(),
		Log:     slog.New(slog.NewTextHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	t.Cleanup(func() { stopEngineAndCloseWritePool(f.eng) })
	if err := f.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return f
}

// renderDepthCapRows reads result as its keys and then one string per row,
// each value as its Go type and value, a node as its name and a path as its
// node names. sorted sorts the rows, for a query without ORDER BY.
func renderDepthCapRows(result graph.Result, sorted bool) ([]string, error) {
	defer result.Close()

	var body []string
	for result.Next() {
		row := ""
		for _, v := range result.Values() {
			var (
				node graph.Node
				path graph.Path
			)
			switch {
			case v == nil:
				row += "null|"
			case isScalarValue(v):
				row += fmt.Sprintf("%T:%v|", v, v)
			case result.Mapper().Map(v, &node) && node.Properties != nil && node.Properties.Exists("name"):
				name, _ := node.Properties.Get("name").String()
				row += "node:" + name + "|"
			case result.Mapper().Map(v, &path):
				names := make([]string, 0, len(path.Nodes))
				for _, n := range path.Nodes {
					name, _ := n.Properties.Get("name").String()
					names = append(names, name)
				}
				row += fmt.Sprintf("path(%d hops):%s|", len(path.Edges), strings.Join(names, ">"))
			default:
				row += fmt.Sprintf("%T:%v|", v, v)
			}
		}
		body = append(body, row)
	}
	if sorted {
		sort.Strings(body)
	}
	// A pg result names its columns once it has read a row.
	return append([]string{fmt.Sprintf("keys=%v", result.Keys())}, body...), result.Error()
}

// servedAndPostgres runs text through TryCypher, which must serve it (the
// served line logged once), and through PostgreSQL, and fails unless the two
// give the same keys and rows. It returns the rows, keys first.
func (f depthCapFixture) servedAndPostgres(t *testing.T, ctx context.Context, text string, sorted bool) []string {
	t.Helper()

	before := strings.Count(f.logs.String(), cypherServedLogMessage)
	var (
		served     bool
		engineRows []string
		engineErr  error
	)
	if err := f.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
		var result graph.Result
		if result, served = f.eng.TryCypher(ctx, tx, text, nil); served {
			engineRows, engineErr = renderDepthCapRows(result, sorted)
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction (engine): %v", err)
	}
	if !served {
		t.Fatalf("TryCypher declined %q, want served\nlog:\n%s", text, f.logs.String())
	}
	if engineErr != nil {
		t.Fatalf("served result: %v", engineErr)
	}
	if got := strings.Count(f.logs.String(), cypherServedLogMessage) - before; got != 1 {
		t.Fatalf("cypher served line logged %d times, want 1", got)
	}

	var (
		pgRows []string
		pgErr  error
	)
	if err := f.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
		pgRows, pgErr = renderDepthCapRows(tx.Query(text, map[string]any{}), sorted)
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction (postgresql): %v", err)
	}
	if pgErr != nil {
		t.Fatalf("engine served %v; PostgreSQL raises an error: %v", engineRows, pgErr)
	}
	if !reflect.DeepEqual(engineRows, pgRows) {
		t.Fatalf("engine served %v\nPostgreSQL returns %v", engineRows, pgRows)
	}
	return engineRows
}

// byDialect picks the value for the linked dawgs' dialect.
func byDialect[T any](legacy, v1 T) T {
	if graphtest.TestDialect() == dialect.V1 {
		return v1
	}
	return legacy
}

// TestExpansionDepthFollowsTheDialect runs the three searches dawgs caps at 15
// hops on v0.x over an 18-node chain, 17 hops long: an unbounded expansion, a
// shortestPath and the builder's FetchAllShortestPaths. Under Legacy each stops
// at 15 hops; under V1 each reaches n17. Every one must be served and equal
// PostgreSQL's answer.
func TestExpansionDepthFollowsTheDialect(t *testing.T) {
	ctx := context.Background()
	f := openDepthCapChain(t, ctx, 18)

	t.Run("unbounded expansion", func(t *testing.T) {
		rows := f.servedAndPostgres(t, ctx, `MATCH (a:User {name:'n0'})-[:MemberOf*1..]->(b) RETURN count(b)`, false)
		want := byDialect(":15|", ":17|")
		if len(rows) != 2 || !strings.HasSuffix(rows[1], want) {
			t.Fatalf("rows = %v, want a count of %s", rows, strings.Trim(want, ":|"))
		}
	})

	t.Run("shortestPath", func(t *testing.T) {
		rows := f.servedAndPostgres(t, ctx, `MATCH p = shortestPath((a:User {name:'n0'})-[:MemberOf*1..]->(b:User {name:'n17'})) RETURN p`, false)
		chain := make([]string, 18)
		for i := range chain {
			chain[i] = fmt.Sprintf("n%d", i)
		}
		wantRows := byDialect(0, 1)
		if len(rows)-1 != wantRows {
			t.Fatalf("rows = %v, want %d", rows, wantRows)
		}
		if wantRows == 1 && rows[1] != "path(17 hops):"+strings.Join(chain, ">")+"|" {
			t.Fatalf("path = %s, want the 17-hop chain", rows[1])
		}
	})

	t.Run("builder FetchAllShortestPaths", func(t *testing.T) {
		start, end := f.ids[0], f.ids[17]
		pq := recognize.PathQuery{
			Start:     recognize.Endpoint{IDs: []graph.ID{start}},
			End:       recognize.Endpoint{IDs: []graph.ID{end}},
			EdgeKinds: graph.Kinds{depthCapMemberOf},
			Mode:      recognize.ModeAll,
		}

		const served = "bloodtrail: path engine served"
		before := strings.Count(f.logs.String(), served)
		var (
			got graph.PathSet
			ok  bool
		)
		if err := f.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
			got, ok = f.eng.TryAllShortestPaths(ctx, tx, pq)
			return nil
		}); err != nil {
			t.Fatalf("ReadTransaction (engine): %v", err)
		}
		if !ok {
			t.Fatalf("TryAllShortestPaths declined, want served\nlog:\n%s", f.logs.String())
		}
		if n := strings.Count(f.logs.String(), served) - before; n != 1 {
			t.Fatalf("path engine served line logged %d times, want 1", n)
		}

		var want graph.PathSet
		if err := f.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
			return tx.Relationships().Filter(query.And(
				query.Equals(query.StartID(), start),
				query.Equals(query.EndID(), end),
				query.KindIn(query.Relationship(), depthCapMemberOf),
			)).FetchAllShortestPaths(func(cursor graph.Cursor[graph.Path]) error {
				for p := range cursor.Chan() {
					want = append(want, p)
				}
				return cursor.Error()
			})
		}); err != nil {
			t.Fatalf("FetchAllShortestPaths (postgresql): %v", err)
		}

		assertSameSet(t, got, want, true)
		if wantPaths := byDialect(0, 1); len(got) != wantPaths {
			t.Fatalf("served %d paths, want %d", len(got), wantPaths)
		}
		if len(got) == 1 && len(got[0].Edges) != 17 {
			t.Fatalf("served a %d-hop path, want 17", len(got[0].Edges))
		}
	})
}

// TestParserRangeAndNegationFollowTheDialect pins two parser changes the engine
// shares with PostgreSQL, since both read the same dawgs frontend's AST. dawgs
// v0.x parses `*3` as 3 hops up to the cap and `NOT NOT x` as `NOT x`; v1.0
// parses `*3` as exactly 3 hops and `NOT NOT x` as x. Over a 5-node chain each
// query must be served and equal PostgreSQL's answer.
func TestParserRangeAndNegationFollowTheDialect(t *testing.T) {
	ctx := context.Background()
	f := openDepthCapChain(t, ctx, 5)

	t.Run("fixed range", func(t *testing.T) {
		rows := f.servedAndPostgres(t, ctx, `MATCH (a {name:'n0'})-[:MemberOf*3]->(b) RETURN b.name`, true)
		want := byDialect([]string{"string:n3|", "string:n4|"}, []string{"string:n3|"})
		if !reflect.DeepEqual(rows[1:], want) {
			t.Fatalf("rows = %v, want %v", rows[1:], want)
		}
	})

	t.Run("double negation", func(t *testing.T) {
		rows := f.servedAndPostgres(t, ctx, `MATCH (n:User) WHERE NOT NOT n.name = 'n0' RETURN n.name`, true)
		want := byDialect([]string{"string:n1|", "string:n2|", "string:n3|", "string:n4|"}, []string{"string:n0|"})
		if !reflect.DeepEqual(rows[1:], want) {
			t.Fatalf("rows = %v, want %v", rows[1:], want)
		}
	})
}
