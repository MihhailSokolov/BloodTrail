// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// servedNode is what a comparison of a returned node looks at: its id, its
// kinds by name, and its property map, values Go type for type.
type servedNode struct {
	ID    graph.ID
	Kinds []string
	Props map[string]any
}

func viewNode(n *graph.Node) servedNode {
	return servedNode{ID: n.ID, Kinds: n.Kinds.Strings(), Props: n.Properties.Map}
}

// servedEdge is servedNode for a returned edge.
type servedEdge struct {
	ID, Start, End graph.ID
	Kind           string
	Props          map[string]any
}

// readNodeColumn reads every row's only column into a node through the
// result's own mapper, as ops.FetchByQuery would.
func readNodeColumn(result graph.Result) ([]servedNode, error) {
	defer result.Close()
	var nodes []servedNode
	for result.Next() {
		var node graph.Node
		if values := result.Values(); len(values) != 1 || !result.Mapper().Map(values[0], &node) {
			return nil, fmt.Errorf("row %#v is not one node", result.Values())
		}
		nodes = append(nodes, viewNode(&node))
	}
	return nodes, result.Error()
}

// readPathColumn is readNodeColumn for a path column: each path as its
// nodes, then its edges.
func readPathColumn(result graph.Result) ([][]any, error) {
	defer result.Close()
	var paths [][]any
	for result.Next() {
		var path graph.Path
		if values := result.Values(); len(values) != 1 || !result.Mapper().Map(values[0], &path) {
			return nil, fmt.Errorf("row %#v is not one path", result.Values())
		}
		var parts []any
		for _, n := range path.Nodes {
			parts = append(parts, viewNode(n))
		}
		for _, e := range path.Edges {
			parts = append(parts, servedEdge{ID: e.ID, Start: e.StartID, End: e.EndID, Kind: e.Kind.String(), Props: e.Properties.Map})
		}
		paths = append(paths, parts)
	}
	return paths, result.Error()
}

// TestV1ValuesOnOverlayNodesMatchPostgreSQL compares the property values of
// `RETURN n` and `RETURN p` with PostgreSQL's, Go type for type, for nodes in
// the base snapshot and for nodes written after boot, which live in a delta
// segment (Review Focus 1: the overlay is the steady state of a live
// BloodHound). Under dawgs v1.0 an integer comes back int64 and a decimal or
// exponent spelling float64, inside lists and maps too; under v0.x every
// number is a float64. Either way the engine must give PostgreSQL's values.
//
// It also pins the two V1 integer boundaries the replica cannot follow
// exactly (Review Focus 4). A scalar the float64 cannot spell back --
// 9007199254740993, 9223372036854775807, or 5.0 as written -- makes the serve
// decline under V1, where PostgreSQL returns an exact int64 (or a float64 the
// replica cannot tell apart); Legacy serves it, equal to PostgreSQL. And an
// integer beyond int64, which v1.0's `RETURN n` rejects with an error, is
// served as a float64 (spec 6.3), as v0.x returns it.
func TestV1ValuesOnOverlayNodesMatchPostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	nodeKind, edgeKind := graph.StringKind("V1ValNode"), graph.StringKind("V1ValEdge")
	shapes := func(name string) *graph.Properties {
		return graph.NewProperties().
			Set("name", name).
			Set("i", 5).Set("neg", -5).Set("z", 0).Set("f", 1.5).
			Set("safe", json.Number("9007199254740991")).
			Set("l", []any{1, 2.5, json.Number("5.0"), json.Number("9007199254740993"), json.Number("-9223372036854775808")}).
			Set("m", map[string]any{"a": 1, "b": json.Number("2.50"), "c": []any{0, -0.5}}).
			Set("s", "[1]").
			Set("o", `{"b": 2}`)
	}
	nonCanonical := map[string]json.Number{
		"nc-big": "9007199254740993",
		"nc-max": "9223372036854775807",
		"nc-dot": "5.0",
	}

	create := func(tx graph.Transaction, name string, props *graph.Properties) (graph.ID, error) {
		n, err := tx.CreateNode(props, nodeKind)
		if err != nil {
			return 0, fmt.Errorf("create %s: %w", name, err)
		}
		return n.ID, nil
	}

	// The base: one node of every shape, written before the load.
	var baseID, baseHugeID, ovlHugeID graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		var err error
		if baseID, err = create(tx, "base", shapes("base")); err != nil {
			return err
		}
		for name, x := range nonCanonical {
			if _, err := create(tx, "base-"+name, graph.NewProperties().Set("name", "base-"+name).Set("x", x)); err != nil {
				return err
			}
		}
		baseHugeID, err = create(tx, "base-huge", graph.NewProperties().Set("name", "base-huge"))
		return err
	}); err != nil {
		t.Fatalf("seed base: %v", err)
	}
	// dawgs v1.0 refuses to write an integer beyond int64, so such a value
	// reaches a v1.0 database only from an older writer (data an upgrade
	// keeps) or from SQL; it is written with SQL here, under every version.
	setHuge := func(id graph.ID) {
		t.Helper()
		if _, err := pool.Exec(ctx, `update node set properties = properties || '{"huge": 1e19}'::jsonb where id = $1`, int64(id)); err != nil {
			t.Fatalf("set huge on node %d: %v", id, err)
		}
	}
	setHuge(baseHugeID)

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// The overlay: the same shapes written after boot, plus an edge from the
	// base node to the new one, applied as a committed write is.
	scope := NewWriteScope()
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		ovlID, err := create(tx, "ovl", shapes("ovl"))
		if err != nil {
			return err
		}
		scope.Changes().RecordNodeID(ovlID)
		for name, x := range nonCanonical {
			id, err := create(tx, "ovl-"+name, graph.NewProperties().Set("name", "ovl-"+name).Set("x", x))
			if err != nil {
				return err
			}
			scope.Changes().RecordNodeID(id)
		}
		if ovlHugeID, err = create(tx, "ovl-huge", graph.NewProperties().Set("name", "ovl-huge")); err != nil {
			return err
		}
		scope.Changes().RecordNodeID(ovlHugeID)
		rel, err := tx.CreateRelationshipByIDs(baseID, ovlID, edgeKind, graph.NewProperties().Set("w", 3).Set("r", 0.5))
		if err != nil {
			return err
		}
		scope.Changes().RecordEdgeID(rel.ID)
		return nil
	}); err != nil {
		t.Fatalf("write after boot: %v", err)
	}
	setHuge(ovlHugeID)
	eng.Apply(ctx, scope)
	if snap, serving := eng.serveState(); snap == nil || !snap.Overlay() || !serving {
		t.Fatal("the writes did not leave the engine serving an overlay; this test would be vacuous")
	}

	engineNodes := func(t *testing.T, text string) ([]servedNode, bool) {
		t.Helper()
		var (
			nodes  []servedNode
			served bool
			err    error
		)
		if txErr := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			var result graph.Result
			if result, served = eng.TryCypher(ctx, tx, text, nil); served {
				nodes, err = readNodeColumn(result)
			}
			return nil
		}); txErr != nil {
			t.Fatalf("ReadTransaction (engine): %v", txErr)
		}
		if err != nil {
			t.Fatalf("served result: %v", err)
		}
		return nodes, served
	}
	pgNodes := func(t *testing.T, text string) ([]servedNode, error) {
		t.Helper()
		var (
			nodes []servedNode
			err   error
		)
		if txErr := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			nodes, err = readNodeColumn(tx.Query(text, map[string]any{}))
			return nil
		}); txErr != nil {
			t.Fatalf("ReadTransaction (oracle): %v", txErr)
		}
		return nodes, err
	}
	nodeQuery := func(name string) string {
		return fmt.Sprintf(`MATCH (n:V1ValNode) WHERE n.name = '%s' RETURN n`, name)
	}

	for _, name := range []string{"base", "ovl"} {
		t.Run("shapes/"+name, func(t *testing.T) {
			got, served := engineNodes(t, nodeQuery(name))
			if !served {
				t.Fatal("TryCypher declined a node holding only canonical numbers")
			}
			want, err := pgNodes(t, nodeQuery(name))
			if err != nil {
				t.Fatalf("postgresql: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("engine served %#v\npostgresql returns %#v", got, want)
			}
			wantI := any(float64(5))
			if graphtest.TestDialect() == dialect.V1 {
				wantI = int64(5)
			}
			if len(got) != 1 || got[0].Props["i"] != wantI {
				t.Fatalf("i = %#v, want %#v: the comparison above saw no integer", got, wantI)
			}
		})
	}

	for name := range nonCanonical {
		for _, layout := range []string{"base-", "ovl-"} {
			t.Run("non-canonical/"+layout+name, func(t *testing.T) {
				got, served := engineNodes(t, nodeQuery(layout+name))
				if graphtest.TestDialect() == dialect.V1 {
					if served {
						t.Fatalf("V1 served %#v, a number the replica holds only as a float64", got)
					}
					return
				}
				if !served {
					t.Fatal("Legacy declined; PostgreSQL returns this number as the replica's float64")
				}
				want, err := pgNodes(t, nodeQuery(layout+name))
				if err != nil {
					t.Fatalf("postgresql: %v", err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("engine served %#v\npostgresql returns %#v", got, want)
				}
			})
		}
	}

	for _, name := range []string{"base-huge", "ovl-huge"} {
		t.Run("beyond-int64/"+name, func(t *testing.T) {
			got, served := engineNodes(t, nodeQuery(name))
			if !served {
				t.Fatal("TryCypher declined an integer beyond int64; spec 6.3 serves it as a float64")
			}
			if len(got) != 1 || got[0].Props["huge"] != float64(1e19) {
				t.Fatalf("engine served %#v, want huge = float64(1e19)", got)
			}
			want, err := pgNodes(t, nodeQuery(name))
			if graphtest.TestDialect() == dialect.V1 {
				if err == nil {
					t.Fatalf("postgresql returned %#v; dawgs v1.0 was expected to reject an integer beyond int64", want)
				}
				return
			}
			if err != nil {
				t.Fatalf("postgresql: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("engine served %#v\npostgresql returns %#v", got, want)
			}
		})
	}

	t.Run("path", func(t *testing.T) {
		const text = `MATCH p = (a:V1ValNode)-[:V1ValEdge]->(b:V1ValNode) WHERE a.name = 'base' RETURN p`
		var (
			got    [][]any
			served bool
			err    error
		)
		if txErr := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			var result graph.Result
			if result, served = eng.TryCypher(ctx, tx, text, nil); served {
				got, err = readPathColumn(result)
			}
			return nil
		}); txErr != nil {
			t.Fatalf("ReadTransaction (engine): %v", txErr)
		}
		if !served {
			t.Fatal("TryCypher declined the path")
		}
		if err != nil {
			t.Fatalf("served result: %v", err)
		}
		var want [][]any
		if txErr := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			want, err = readPathColumn(tx.Query(text, map[string]any{}))
			return nil
		}); txErr != nil {
			t.Fatalf("ReadTransaction (oracle): %v", txErr)
		}
		if err != nil {
			t.Fatalf("postgresql: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("engine served %#v\npostgresql returns %#v", got, want)
		}
		if len(got) != 1 || len(got[0]) != 3 {
			t.Fatalf("served %#v, want one base-to-overlay path", got)
		}
	})
}

// TestV1IntegersPast2To53MatchPostgreSQL: past 2^53 a float64's shortest
// spelling can stop short of its binary value. 9223372036854775000 is
// stored as the float64 2^63-1024, whose canonical spelling is that same
// 9223372036854775000, so the replica keeps it as canonical -- but dawgs
// v1.0 types the stored token, and returns int64(9223372036854775000), not
// int64(9223372036854774784), the float64's own value. Every path a number
// leaves the engine by -- a node returned whole, a property column, a list
// element -- must give PostgreSQL's value, Go type for type, under both
// dialects (v0.x returns the float64).
func TestV1IntegersPast2To53MatchPostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	kind := graph.StringKind("V1BigInt")
	values := map[string]json.Number{
		"top":     "9223372036854775000",  // 2^63-1024
		"twoTo60": "1152921504606847000",  // 2^60
		"neg":     "-4611686018427388000", // -2^62
		"exact":   "9007199254740994",     // 2^53+2, spelled exactly
	}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for name, x := range values {
			props := graph.NewProperties().Set("name", name).Set("x", x).Set("l", []any{x})
			if _, err := tx.CreateNode(props, kind); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:V1BigInt) RETURN n.name, n.x ORDER BY n.x`, true},
		{`MATCH (n:V1BigInt) RETURN n.name, n.l`, true},
		// Conditions may decline; whatever they serve must be PostgreSQL's.
		{`MATCH (n:V1BigInt) WHERE n.x = 9223372036854775000 RETURN n.name`, false},
		{`MATCH (n:V1BigInt) WHERE n.x = 9223372036854774784 RETURN n.name`, false},
		{`MATCH (n:V1BigInt) WHERE n.x > 9223372036854774784 RETURN n.name`, false},
		{`MATCH (n:V1BigInt) WHERE n.x IN [9223372036854774784] RETURN n.name`, false},
		{`MATCH (n:V1BigInt) WHERE 9223372036854774784 IN n.l RETURN n.name`, false},
		{`MATCH (n:V1BigInt) WHERE n.x = 1152921504606846976 RETURN n.name`, false},
		{`MATCH (n:V1BigInt) RETURN n.name, n.x + 0 ORDER BY n.name`, false},
		{`MATCH (n:V1BigInt) RETURN max(n.x), min(n.x)`, false},
		{`MATCH (n:V1BigInt) WITH n.x AS x RETURN x ORDER BY x`, false},
	})

	read := func(t *testing.T, engine bool) map[string]map[string]any {
		t.Helper()
		out := map[string]map[string]any{}
		if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			var result graph.Result
			if engine {
				var served bool
				if result, served = eng.TryCypher(ctx, tx, `MATCH (n:V1BigInt) RETURN n`, nil); !served {
					t.Fatalf("TryCypher declined RETURN n")
				}
			} else {
				result = tx.Query(`MATCH (n:V1BigInt) RETURN n`, map[string]any{})
			}
			nodes, err := readNodeColumn(result)
			if err != nil {
				return err
			}
			for _, n := range nodes {
				out[fmt.Sprint(n.Props["name"])] = n.Props
			}
			return nil
		}); err != nil {
			t.Fatalf("read: %v", err)
		}
		return out
	}
	got, want := read(t, true), read(t, false)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RETURN n: engine %#v\nPostgreSQL %#v", got, want)
	}
	if graphtest.TestDialect() == dialect.V1 && want["top"]["x"] != any(int64(9223372036854775000)) {
		t.Errorf("PostgreSQL gives %#v for top, not int64(9223372036854775000): the fixture no longer shows this case", want["top"]["x"])
	}
}

// TestV1IntegersPastInt64AreTheSpecDeviation pins spec 6.3's one deliberate
// difference from dawgs v1.0. An integral number whose canonical spelling is
// an integer token beyond int64 -- -2^63, spelled -9223372036854776000 (until
// this rule read the spelling it came back as int64(math.MinInt64)), 1e20
// and -2^64 -- makes dawgs v1.0 fail the query ("JSON integer outside signed
// 64-bit range", internal/jsonutil/numbers.go), whether the number is a
// scalar, a list element or part of a node returned whole. The engine
// answers with the float64, as dawgs v0.x does. If dawgs ever answers these
// queries itself, the engine's float64 is a different answer and this test
// says so. Under Legacy both give the float64.
func TestV1IntegersPastInt64AreTheSpecDeviation(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	kind := graph.StringKind("V1PastInt64")
	values := map[string]struct {
		spelling string
		want     float64
	}{
		"minInt64": {"-9223372036854776000", -math.Ldexp(1, 63)},
		"e20":      {"100000000000000000000", 1e20},
		"negTwo64": {"-18446744073709552000", -math.Ldexp(1, 64)},
	}
	ids := map[string]graph.ID{}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for name := range values {
			n, err := tx.CreateNode(graph.NewProperties().Set("name", name), kind)
			if err != nil {
				return err
			}
			ids[name] = n.ID
		}
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	// dawgs v1.0 refuses to write such a number, so it is written with SQL,
	// as it reaches a v1.0 database: from an older writer or from SQL.
	for name, v := range values {
		bag := fmt.Sprintf(`{"x": %s, "l": [%s]}`, v.spelling, v.spelling)
		if _, err := pool.Exec(ctx, `update node set properties = properties || $1::jsonb where id = $2`, bag, int64(ids[name])); err != nil {
			t.Fatalf("set %s: %v", name, err)
		}
	}
	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// run reads every value of every row, through the engine or PostgreSQL.
	run := func(t *testing.T, engine bool, query string) (rows [][]any, served bool, err error) {
		t.Helper()
		if txErr := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			var result graph.Result
			if engine {
				if result, served = eng.TryCypher(ctx, tx, query, nil); !served {
					return nil
				}
			} else {
				result = tx.Query(query, map[string]any{})
			}
			defer result.Close()
			for result.Next() {
				row := append([]any(nil), result.Values()...)
				for i, v := range row {
					var node graph.Node
					if _, isScalar := v.(float64); !isScalar && result.Mapper().Map(v, &node) && node.Properties != nil {
						row[i] = node.Properties.Map
					}
				}
				rows = append(rows, row)
			}
			err = result.Error()
			return nil
		}); txErr != nil {
			t.Fatalf("ReadTransaction: %v", txErr)
		}
		return rows, served, err
	}

	v1 := graphtest.TestDialect() == dialect.V1
	for name, v := range values {
		for _, shape := range []struct {
			query string
			want  any
		}{
			{fmt.Sprintf(`MATCH (n:V1PastInt64) WHERE n.name = '%s' RETURN n.x`, name), v.want},
			{fmt.Sprintf(`MATCH (n:V1PastInt64) WHERE n.name = '%s' RETURN n.l`, name), []any{v.want}},
			{fmt.Sprintf(`MATCH (n:V1PastInt64) WHERE n.name = '%s' RETURN n`, name), map[string]any{"name": name, "x": v.want, "l": []any{v.want}}},
		} {
			t.Run(shape.query, func(t *testing.T) {
				got, served, err := run(t, true, shape.query)
				if !served || err != nil {
					t.Fatalf("engine: served=%v err=%v; spec 6.3 serves the float64", served, err)
				}
				if len(got) != 1 || len(got[0]) != 1 || !reflect.DeepEqual(got[0][0], shape.want) {
					t.Fatalf("engine served %#v, want %#v", got, shape.want)
				}
				want, _, err := run(t, false, shape.query)
				if v1 {
					if err == nil || !strings.Contains(err.Error(), "JSON integer outside signed 64-bit range") {
						t.Fatalf("PostgreSQL through dawgs v1.0 gave %#v, %v; spec 6.3 expects it to fail the query with \"JSON integer outside signed 64-bit range\": if it now answers, the engine's float64 is a wrong serve", want, err)
					}
					return
				}
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("engine served %#v, PostgreSQL returns %#v, %v", got, want, err)
				}
			})
		}
	}
}
