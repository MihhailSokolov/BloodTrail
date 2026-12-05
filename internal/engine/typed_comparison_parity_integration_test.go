// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// typedNode is one fixture node for the typed-comparison differentials: a
// single kind and a property bag whose values span JSON types.
type typedNode struct {
	kind  string
	props map[string]any
}

// seedTypedGraph wipes the graph, writes nodes, and returns an engine
// serving a snapshot of them.
func seedTypedGraph(t *testing.T, nodes []typedNode) (*pg.Driver, *Engine) {
	t.Helper()
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, n := range nodes {
			props := graph.NewProperties()
			for k, v := range n.props {
				props.Set(k, v)
			}
			if _, err := tx.CreateNode(props, graph.StringKind(n.kind)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return pgDriver, eng
}

// renderTypedRows reads every row into a sorted list: a node as its name, a
// scalar as its Go type and value (the type is part of what is compared).
func renderTypedRows(result graph.Result) ([]string, error) {
	defer result.Close()
	var rows []string
	for result.Next() {
		row := ""
		for _, v := range result.Values() {
			var node graph.Node
			switch {
			case v == nil:
				row += "null|"
			case isScalarValue(v):
				row += fmt.Sprintf("%T:%v|", v, v)
			case result.Mapper().Map(v, &node) && node.Properties != nil && node.Properties.Exists("name"):
				name, _ := node.Properties.Get("name").String()
				row += "node:" + name + "|"
			default:
				row += fmt.Sprintf("%T:%v|", v, v)
			}
		}
		rows = append(rows, row)
	}
	if err := result.Error(); err != nil {
		return nil, err
	}
	sort.Strings(rows)
	return rows, nil
}

// typedCase is one differential query. mustServe marks a shape the engine
// is meant to answer, so a decline fails the test instead of silently
// dropping the comparison; every other case may decline, but if it is
// served it must be served with exactly PostgreSQL's answer -- and never
// where PostgreSQL raises an error.
type typedCase struct {
	query     string
	mustServe bool
}

func assertTypedCasesMatchOracle(t *testing.T, pgDriver *pg.Driver, eng *Engine, cases []typedCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			var (
				served     bool
				engineRows []string
				engineErr  error
			)
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				var result graph.Result
				if result, served = eng.TryCypher(ctx, tx, tc.query, nil); served {
					engineRows, engineErr = renderTypedRows(result)
				}
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (engine): %v", err)
			}
			if !served {
				if tc.mustServe {
					t.Fatalf("TryCypher declined a shape this test exists to compare")
				}
				return // PostgreSQL answers, and is right by definition
			}
			if engineErr != nil {
				t.Fatalf("served result failed: %v", engineErr)
			}

			var (
				oracleRows []string
				oracleErr  error
			)
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				oracleRows, oracleErr = renderTypedRows(tx.Query(tc.query, map[string]any{}))
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (oracle): %v", err)
			}
			if oracleErr != nil {
				t.Fatalf("engine served %v; PostgreSQL raises an error: %v", engineRows, oracleErr)
			}
			if !reflect.DeepEqual(engineRows, oracleRows) {
				t.Fatalf("engine served %v, PostgreSQL returns %v", engineRows, oracleRows)
			}
		})
	}
}

// TestTryCypherUntypedCoalesceMatchesOracle compares comparisons over a
// coalesce() with only property arguments -- which dawgs types by its
// context -- and the neighbouring shapes whose SQL typing differs from the
// evaluator's value model, with PostgreSQL:
//
//   - `coalesce(n.a, n.b) = 1` is `coalesce(...)::int8 = 1` (likewise
//     float8 and bool); the engine compared the text and served nothing;
//   - `coalesce(n.a, n.b) IN [1, 2]` is the constant `false`, and the
//     engine matched rows;
//   - a text value against a number is PostgreSQL's `operator does not
//     exist` error, and the engine answered FALSE;
//   - IS [NOT] NULL over anything but a plain property is dropped from the
//     SQL, and the engine filtered.
func TestTryCypherUntypedCoalesceMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TypNum", map[string]any{"name": "n0", "a": "1"}},
		{"TypNum", map[string]any{"name": "n1", "a": 1}},
		{"TypNum", map[string]any{"name": "n2", "b": "1"}},
		{"TypNum", map[string]any{"name": "n3", "a": nil, "b": 1}},
		{"TypNum", map[string]any{"name": "n4", "a": 2}},
		{"TypNum", map[string]any{"name": "n5"}},
		{"TypFloat", map[string]any{"name": "f0", "a": "1.5"}},
		{"TypFloat", map[string]any{"name": "f1", "a": 1.5}},
		{"TypFloat", map[string]any{"name": "f2", "b": "2"}},
		{"TypBool", map[string]any{"name": "b0", "a": "true"}},
		{"TypBool", map[string]any{"name": "b1", "a": true}},
		{"TypBool", map[string]any{"name": "b2", "b": false}},
		{"TypDirty", map[string]any{"name": "d0", "a": "abc"}},
		{"TypStr", map[string]any{"name": "s0", "a": "x"}},
		{"TypStr", map[string]any{"name": "s1", "a": "1"}},
		{"TypStr", map[string]any{"name": "s2"}},
	})

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = 1 RETURN n`, true},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) <> 1 RETURN n`, true},
		{`MATCH (n:TypNum) WHERE 1 = coalesce(n.a, n.b) RETURN n`, true},
		{`MATCH (n:TypNum) WHERE NOT coalesce(n.a, n.b) = 1 RETURN n`, true},
		{`MATCH (n:TypNum) WHERE coalesce(n.a) = 1 RETURN n`, true},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = (1) RETURN n`, true},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = '1' RETURN n`, true},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = 1 AND n.name = 'n0' RETURN n`, true},
		{`MATCH (n:TypFloat) WHERE coalesce(n.a, n.b) = 1.5 RETURN n`, true},
		{`MATCH (n:TypFloat) WHERE coalesce(n.a, n.b) = 2.0 RETURN n`, true},
		{`MATCH (n:TypBool) WHERE coalesce(n.a, n.b) = true RETURN n`, true},
		{`MATCH (n:TypBool) WHERE coalesce(n.a, n.b) = false RETURN n`, true},
		{`MATCH (n:TypBool) WHERE coalesce(n.a, n.b) <> true RETURN n`, true},
		{`MATCH (n:TypStr) WHERE (coalesce(n.a, n.b)) = '1' RETURN n`, true},
		{`MATCH (n:TypStr) WHERE coalesce(n.a, n.b) = toLower(n.a) RETURN n`, true},

		{`MATCH (n:TypDirty) WHERE coalesce(n.a, n.b) = 1 RETURN n`, false},
		{`MATCH (n:TypDirty) WHERE coalesce(n.a, n.b) = 1.5 RETURN n`, false},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = true RETURN n`, false},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = id(n) RETURN n`, false},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) = coalesce(n.x, 1) RETURN n`, false},
		{`MATCH (n:TypStr) WHERE (coalesce(n.a, n.b)) = 1 RETURN n`, false},
		{`MATCH (n:TypStr) WHERE toLower(n.a) = 1 RETURN n`, false},
		{`MATCH (n:TypStr) WHERE toUpper(n.a) = true RETURN n`, false},
		{`MATCH (n:TypStr) WHERE toLower(n.a) <> 1 RETURN n`, false},
		{`MATCH (n:TypStr) WHERE toLower(n.name) = id(n) RETURN n`, false},

		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) IN [1, 2] RETURN n`, false},
		{`MATCH (n:TypNum) WHERE NOT coalesce(n.a, n.b) IN [1, 2] RETURN n`, false},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) IN ['1', '2'] RETURN n`, false},

		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) IS NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, n.b) IS NOT NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE coalesce(n.a, '') IS NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE id(n) IS NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE (n.a) IS NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE n IS NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE n.name = 'n0' AND id(n) IS NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE n.name = 'n0' OR id(n) IS NOT NULL RETURN n`, false},
		{`MATCH (n:TypNum) WHERE n.a IS NULL RETURN n`, true},
		{`MATCH (n:TypNum) WHERE n.a IS NOT NULL RETURN n`, true},
	})
}

// TestTryCypherPropertyCastsMatchOracle compares the shapes where dawgs
// casts a property's `->>` text to the other operand's SQL type before
// comparing or computing -- `n.p IN [1, 3]` is `(p ->> 'p')::int8 =
// any(...)`, `n.v + 1` is `(p ->> 'v')::int8 + 1` -- with PostgreSQL, and the
// shapes it cannot type at all. The engine answered all of them on its own
// value model: ParseFloat matched '1.0' where the cast raises an error, an
// object IN a string list was NULL where pg's text compare is FALSE, 5.5 + 1
// computed where the int8 cast raises an error, and `n.a * n.b`, `-n.v` and
// `id(n) IN ['1']` were answered where PostgreSQL has no such operator.
func TestTryCypherPropertyCastsMatchOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"CastIn", map[string]any{"name": "i0", "p": 1}},
		{"CastIn", map[string]any{"name": "i1", "p": "1"}},
		{"CastIn", map[string]any{"name": "i2", "p": 2}},
		{"CastIn", map[string]any{"name": "i3"}},
		{"CastInFloat", map[string]any{"name": "f0", "p": 1.5}},
		{"CastInFloat", map[string]any{"name": "f1", "p": "1.5"}},
		{"CastInFloat", map[string]any{"name": "f2", "p": 2}},
		{"CastObj", map[string]any{"name": "o0", "p": map[string]any{"k": "a"}}},
		{"CastObj", map[string]any{"name": "o1", "p": "a"}},
		{"CastObj", map[string]any{"name": "o2", "p": "c"}},
		{"CastObj", map[string]any{"name": "o3", "p": []any{1}}},
		{"CastObj", map[string]any{"name": "o4", "p": []any{"a"}}},
		{"CastArith", map[string]any{"name": "v0", "v": 5, "a": 2, "b": 3}},
		{"CastArith", map[string]any{"name": "v1", "v": "5", "a": 4, "b": 1}},
		{"CastArith", map[string]any{"name": "v2", "v": 6, "a": 1, "b": 1}},
		{"CastArith", map[string]any{"name": "v3"}},
		{"CastDirtyA", map[string]any{"name": "d0", "p": "1.0", "v": 5.5}},
		{"CastDirtyB", map[string]any{"name": "d1", "p": "1e0", "v": "5.0"}},
		{"CastDirtyC", map[string]any{"name": "d2", "p": 1.5}},
		{"CastDirtyD", map[string]any{"name": "d3", "p": []any{1}}},
	})

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:CastIn) WHERE n.p IN [1, 3] RETURN n`, true},
		{`MATCH (n:CastIn) WHERE NOT n.p IN [1, 3] RETURN n`, true},
		{`MATCH (n:CastInFloat) WHERE n.p IN [1.5, 2.0] RETURN n`, true},
		{`MATCH (n:CastObj) WHERE n.p IN ['a', 'b'] RETURN n`, true},
		{`MATCH (n:CastObj) WHERE NOT n.p IN ['a', 'b'] RETURN n`, true},
		{`MATCH (n:CastArith) WHERE n.v + 1 = 6 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE 1 + n.v = 6 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE n.v * 2 + 1 = 11 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE n.v - 1 = 4 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE n.v + 1.5 = 6.5 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE 2 * n.v + n.a = 12 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE 1 * n.a * n.b = 6 RETURN n`, true},
		{`MATCH (n:CastArith) WHERE n.v + 1 IN [6, 7] RETURN n`, true},
		{`MATCH (n:CastIn) WHERE (n.p) IN ['1'] RETURN n`, true},
		{`MATCH (n:CastIn) WHERE id(n) IN [1] RETURN n`, true},

		{`MATCH (n:CastDirtyA) WHERE n.p IN [1, 3] RETURN n`, false},
		{`MATCH (n:CastDirtyB) WHERE n.p IN [1, 3] RETURN n`, false},
		{`MATCH (n:CastDirtyC) WHERE n.p IN [1, 3] RETURN n`, false},
		{`MATCH (n:CastDirtyD) WHERE n.p IN [1, 3] RETURN n`, false},
		{`MATCH (n:CastObj) WHERE n.p IN ['{"k": "a"}'] RETURN n`, false},
		{`MATCH (n:CastObj) WHERE NOT n.p IN ['[1]'] RETURN n`, false},
		{`MATCH (n:CastDirtyA) WHERE n.v + 1 = 6 RETURN n`, false},
		{`MATCH (n:CastDirtyB) WHERE n.v + 1 = 6 RETURN n`, false},
		{`MATCH (n:CastArith) WHERE n.a * n.b = 6 RETURN n`, false},
		{`MATCH (n:CastArith) WHERE n.a - n.b = -1 RETURN n`, false},
		{`MATCH (n:CastArith) WHERE (n.v) + 1 = 6 RETURN n`, false},
		{`MATCH (n:CastArith) WHERE -n.v = -5 RETURN n`, false},
		{`MATCH (n:CastIn) WHERE id(n) IN ['1'] RETURN n`, false},
		{`MATCH (n:CastIn) WHERE (n.p) IN [1] RETURN n`, false},
	})
}

// TestTryCypherNumericColumnsMatchOracle compares projected number columns
// with PostgreSQL TYPE for type. datetime().epochseconds/.epochmillis are
// numeric there (`extract(epoch from now())::numeric`, microseconds
// included), and so is arithmetic over float literals alone; the engine
// served the first as a truncated int64 -- or, as a group key next to
// count(), a float64 -- and the second as a float64. float8 arithmetic over a
// property and the integer calls are the served controls.
func TestTryCypherNumericColumnsMatchOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"NumCol", map[string]any{"name": "c0", "f": 1.5, "l": []any{"a"}}},
		{"NumCol", map[string]any{"name": "c1", "f": 2.5, "l": []any{"a", "b"}}},
	})

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:NumCol) RETURN n.f * 2.0 AS x`, true},
		{`MATCH (n:NumCol) RETURN 2.0 * n.f + 0.5 AS x`, true},
		{`MATCH (n:NumCol) RETURN size(n.l) AS s`, true},
		{`MATCH (n:NumCol) RETURN n.name, count(n)`, true},

		{`MATCH (n:NumCol) RETURN datetime().epochseconds AS e`, false},
		{`MATCH (n:NumCol) RETURN datetime().epochmillis AS e`, false},
		{`MATCH (n:NumCol) RETURN datetime().epochseconds, count(n)`, false},
		{`MATCH (n:NumCol) RETURN 1.5 * 2.0 AS x`, false},
		{`MATCH (n:NumCol) RETURN 2.5 + 1.5 AS x`, false},
	})
}

// servedTypedRows serves query through the engine, reporting the rendered
// rows (renderTypedRows) and whether it was served at all.
func servedTypedRows(t *testing.T, pgDriver *pg.Driver, eng *Engine, query string) ([]string, bool) {
	t.Helper()
	ctx := context.Background()
	var (
		rows   []string
		served bool
		err    error
	)
	if txErr := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
		var result graph.Result
		if result, served = eng.TryCypher(ctx, tx, query, nil); served {
			rows, err = renderTypedRows(result)
		}
		return nil
	}); txErr != nil {
		t.Fatalf("ReadTransaction: %v", txErr)
	}
	if err != nil {
		t.Fatalf("served result failed: %v", err)
	}
	return rows, served
}

// assertPostgresRefuses runs each query on PostgreSQL and requires it to fail
// with sqlstate, so a case the engine declines because PostgreSQL refuses it
// is checked against PostgreSQL rather than inferred from the decline.
func assertPostgresRefuses(t *testing.T, pgDriver *pg.Driver, sqlstate string, queries []string) {
	t.Helper()
	ctx := context.Background()
	for _, q := range queries {
		var qerr error
		if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			_, qerr = renderTypedRows(tx.Query(q, map[string]any{}))
			return nil
		}); err != nil {
			t.Fatalf("ReadTransaction (oracle): %v", err)
		}
		if qerr == nil || !strings.Contains(qerr.Error(), "SQLSTATE "+sqlstate) {
			t.Errorf("%s: PostgreSQL returned error %v, want SQLSTATE %s", q, qerr, sqlstate)
		}
	}
}

// TestTryCypherTypedOrderingFollowsTheDialect: dawgs v0.x casts a property's
// text to the other operand's type for `<` -- `(p ->> 'x')::int8 < 5`, so
// the string "3" is 3 and matches -- while dawgs v1.0 compares the stored
// JSON values, `cypher_compare(p -> 'x', to_jsonb(5)) < 0`, where a string
// and a number are incomparable (NULL). Over 3, "3", 7 and "7" that is
// {3, "3"} under Legacy and {3} under V1, both PostgreSQL's answer.
func TestTryCypherTypedOrderingFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TordStep", map[string]any{"name": "int3", "x": 3}},
		{"TordStep", map[string]any{"name": "str3", "x": "3"}},
		{"TordStep", map[string]any{"name": "int7", "x": 7}},
		{"TordStep", map[string]any{"name": "str7", "x": "7"}},
	})
	const query = `MATCH (n:TordStep) WHERE n.x < 5 RETURN n`

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{{query, true}})

	got, served := servedTypedRows(t, pgDriver, eng, query)
	want := byDialect([]string{"node:int3|", "node:str3|"}, []string{"node:int3|"})
	if !served || !reflect.DeepEqual(got, want) {
		t.Fatalf("served=%v rows %v, want %v", served, got, want)
	}
}

// TestTryCypherPushedPredicateQualOrderMatchesOracle: PostgreSQL sorts a
// scan's quals by estimated cost and fails a query on the first qual that
// fails on a row it reaches, whatever order the query wrote. Under dawgs v0.x
// `n.x IN [1, 2, 3] AND n.y < 5` is `(p ->> 'x')::int8 = any(array[1, 2,
// 3]::int8[]) and (p ->> 'y')::int8 < 5`; the ANY over three elements costs
// more, so the `< 5` cast runs first and fails on "abc" (22P02), though the
// row the IN rejects is the only one holding it. The engine rejected that row
// at the IN and served [ok]. predicatesAdmit now evaluates every pushed
// predicate of a candidate under both dialects, so the cast's error declines
// whichever order the conjuncts are written in. Under dawgs v1.0 the
// comparison is cypher_compare, NULL for a string against a number, and
// PostgreSQL answers [ok], which the engine serves.
func TestTryCypherPushedPredicateQualOrderMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"QualOrd", map[string]any{"name": "ok", "x": 1, "y": 1}},
		{"QualOrd", map[string]any{"name": "bad", "x": 99, "y": "abc"}},
	})
	v1 := graphtest.TestDialect() == dialect.V1
	queries := []string{
		`MATCH (n:QualOrd) WHERE n.x IN [1, 2, 3] AND n.y < 5 RETURN n`,
		`MATCH (n:QualOrd) WHERE n.y < 5 AND n.x IN [1, 2, 3] RETURN n`,
	}
	var cases []typedCase
	for _, q := range queries {
		cases = append(cases, typedCase{q, v1})
	}
	assertTypedCasesMatchOracle(t, pgDriver, eng, cases)
	if v1 {
		for _, q := range queries {
			assertServedByDialect(t, pgDriver, eng, q, nil, []string{"node:ok|"})
		}
		return
	}
	assertPostgresRefuses(t, pgDriver, "22P02", queries)
	for _, q := range queries {
		if rows, served := servedTypedRows(t, pgDriver, eng, q); served {
			t.Errorf("%s: served %v under Legacy, want a decline (PostgreSQL fails with 22P02)", q, rows)
		}
	}
}

// TestTryCypherTypedOrderingMatchesOracle compares `<`, `<=`, `>` and `>=`
// over a property of every JSON type with PostgreSQL. Under dawgs v1.0
// every ordered comparison with a property operand is cypher_compare
// (cypherCompare): numbers by value, strings byte by byte (collate "C"),
// booleans false first, lists element by element, and NULL for unlike
// types, a JSON null, an object or a missing property -- never an error. So
// each shape below is served under V1, the ones dawgs v0.x could not run
// (a property against a string, a boolean, another property; a
// parenthesised property) included. Under Legacy the same queries over this
// data are cast errors in PostgreSQL, which the engine must decline.
//
// The second group may decline under either dialect -- a coalesce() or an
// arithmetic operand, a list literal, a WITH-carried property, and a cast
// PostgreSQL runs before the comparison and that fails -- but whatever is
// served must be PostgreSQL's answer, Go types included.
func TestTryCypherTypedOrderingMatchesOracle(t *testing.T) {
	list := []any{"a", "b", "c", "d"}
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TordAll", map[string]any{"name": "i3", "x": 3, "l": list}},
		{"TordAll", map[string]any{"name": "f35", "x": 3.5, "l": list}},
		{"TordAll", map[string]any{"name": "neg", "x": -5, "l": list}},
		{"TordAll", map[string]any{"name": "frac", "x": 0.1, "l": list}},
		{"TordAll", map[string]any{"name": "big", "x": 3000000000, "l": list}},
		{"TordAll", map[string]any{"name": "s3", "x": "3", "l": list}},
		{"TordAll", map[string]any{"name": "sa", "x": "a", "l": list}},
		{"TordAll", map[string]any{"name": "sB", "x": "B", "l": list}},
		{"TordAll", map[string]any{"name": "sE", "x": "é", "l": list}},
		{"TordAll", map[string]any{"name": "sU", "x": "ü", "l": list}},
		{"TordAll", map[string]any{"name": "sEmpty", "x": "", "l": list}},
		{"TordAll", map[string]any{"name": "bt", "x": true, "l": list}},
		{"TordAll", map[string]any{"name": "bf", "x": false, "l": list}},
		{"TordAll", map[string]any{"name": "jn", "x": nil, "l": list}},
		{"TordAll", map[string]any{"name": "miss", "l": list}},
		{"TordAll", map[string]any{"name": "l1", "x": []any{1}, "l": list}},
		{"TordAll", map[string]any{"name": "l12", "x": []any{1, 2}, "l": list}},
		{"TordAll", map[string]any{"name": "la", "x": []any{"a"}, "l": list}},
		{"TordAll", map[string]any{"name": "lmix", "x": []any{1, "a"}, "l": list}},
		{"TordAll", map[string]any{"name": "lnull", "x": []any{nil}, "l": list}},
		{"TordAll", map[string]any{"name": "obj", "x": map[string]any{"a": 1}, "l": list}},
		{"TordAll", map[string]any{"name": "nol", "x": 2}},

		{"TordPair", map[string]any{"name": "p34", "x": 3, "y": 4}},
		{"TordPair", map[string]any{"name": "p43", "x": 4, "y": 3}},
		{"TordPair", map[string]any{"name": "p33", "x": 3, "y": 3.0}},
		{"TordPair", map[string]any{"name": "pf", "x": 1.5, "y": 2}},
		{"TordPair", map[string]any{"name": "pab", "x": "a", "y": "b"}},
		{"TordPair", map[string]any{"name": "paB", "x": "a", "y": "B"}},
		{"TordPair", map[string]any{"name": "pnumstr", "x": 3, "y": "4"}},
		{"TordPair", map[string]any{"name": "pbool", "x": false, "y": true}},
		{"TordPair", map[string]any{"name": "plist", "x": []any{1}, "y": []any{1, 2}}},
		{"TordPair", map[string]any{"name": "plistmix", "x": []any{1, "a"}, "y": []any{1, 2}}},
		{"TordPair", map[string]any{"name": "plistdecide", "x": []any{1, "a"}, "y": []any{2, 2}}},
		{"TordPair", map[string]any{"name": "pnull", "x": nil, "y": 1}},
		{"TordPair", map[string]any{"name": "pmiss", "y": 1}},
		{"TordPair", map[string]any{"name": "pobj", "x": map[string]any{"a": 1}, "y": map[string]any{"a": 2}}},

		{"TordMask", map[string]any{"name": "m3", "x": 3}},
		{"TordMask", map[string]any{"name": "mlist", "x": []any{"86400"}}},

		{"TordRepA", map[string]any{"name": "ra1", "a": []any{1, 2, 3}, "b": []any{1}, "y": 1, "z": 1}},
		{"TordRepA", map[string]any{"name": "ra2", "a": []any{1}, "b": []any{1, 2}, "y": "c", "z": []any{"q"}}},
		{"TordRepB", map[string]any{"name": "rb1", "x": 3, "l": []any{1, 2}, "y": 1, "z": 1}},
		{"TordRepB", map[string]any{"name": "rb2", "x": "a", "l": []any{1}, "y": "c", "z": []any{"q"}}},

		{"TordBig", map[string]any{"name": "big2p53", "x": float64(9007199254740992)}},
	})

	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TordAll) WHERE n.x < 5 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x <= 3 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x > 3 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x >= 3.5 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE 5 > n.x RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < -2.5 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x >= 0.1 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x > 2147483647 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE NOT n.x < 5 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < 0 OR n.x > 3 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x > 0 AND n.x < 4 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE (n.x) < 5 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < 'b' RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x >= 'B' RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE 'b' > n.x RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x > 'é' RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x <= '' RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < true RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x >= false RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < null RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < id(n) RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < size(n.l) RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE size(n.l) >= n.x RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < size(n.l) * 2 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < datetime().epochseconds RETURN n`, v1},
		{`WITH 4 AS k MATCH (n:TordAll) WHERE n.x < k RETURN n`, v1},
		{`WITH 2.5 AS k MATCH (n:TordAll) WHERE n.x > k RETURN n`, v1},
		{`WITH 2 AS k MATCH (n:TordAll) WHERE n.x < k * 2 RETURN n`, v1},
		{`MATCH (n:TordAll) WHERE n.x < 5 RETURN count(n)`, v1},
		{`MATCH (n:TordAll) WHERE n.x < 5 RETURN n.name, n.x`, v1},
		{`MATCH (n:TordPair) WHERE n.x < n.y RETURN n`, v1},
		{`MATCH (n:TordPair) WHERE n.x >= n.y RETURN n`, v1},
		{`MATCH (n:TordPair) WHERE (n.x) <= (n.y) RETURN n`, v1},
		{`MATCH (n:TordPair) WHERE NOT n.y > n.x RETURN n`, v1},
		{`MATCH (a:TordPair), (b:TordPair) WHERE a.x < b.y RETURN a.name, b.name`, v1},
		{`MATCH (n:TordAll) WHERE n.x < 5 AND n.name <> 'i3' RETURN n`, v1},

		{`MATCH (n:TordAll) WHERE coalesce(n.x, 0) < 5 RETURN n`, false},
		{`MATCH (n:TordAll) WHERE coalesce(n.x, 'a') < 'b' RETURN n`, false},
		{`MATCH (n:TordAll) WHERE coalesce(n.x, 0.5) / 2 < 1 RETURN n`, false},
		{`MATCH (n:TordAll) RETURN n.name, coalesce(n.x, 0.5) / 2`, false},
		{`MATCH (n:TordAll) RETURN n.name, coalesce(n.x, 0) / 2`, false},
		{`MATCH (n:TordAll) WHERE coalesce(n.x, 0) + 1 = 2 RETURN n`, false},
		{`MATCH (n:TordAll) WHERE n.x + 1 < 5 RETURN n`, false},
		{`MATCH (n:TordPair) WHERE n.x < n.y + 1 RETURN n`, false},
		{`MATCH (n:TordPair) WHERE n.x + n.y < 5 RETURN n`, false},
		{`MATCH (n:TordAll) WHERE n.x < [1, 2] RETURN n`, false},
		{`MATCH (n:TordAll) WHERE n.x < ['b'] RETURN n`, false},
		{`MATCH (n:TordAll) WHERE toLower(n.name) < 'b' RETURN n`, false},
		{`MATCH (n:TordAll) WITH n.x AS x WHERE x < 5 RETURN x`, false},
		{`MATCH (n:TordAll) RETURN n.name, n.x < 5 AS b`, false},
		{`MATCH (a:TordPair) OPTIONAL MATCH (b:TordPair) WHERE b.x < a.x RETURN a.name, b.name`, false},
	})

	// Queries PostgreSQL refuses under dawgs v1.0 (22P02, the IN's cast over
	// a list): it runs the cypher_compare qual after the cheaper cast, and
	// among cypher_compare quals the cheapest first, not the first written,
	// so whatever order the engine picked, one of each pair hid the cast's
	// error. predicatesAdmit evaluates every pushed predicate under V1 and
	// declines all of them; the refusal itself is checked against
	// PostgreSQL, not inferred from the engine's decline.
	mustError := []string{
		`MATCH (n:TordMask) WHERE n.x < 5 AND NOT n.x IN [-1.0, 0.0] RETURN n`,
		`MATCH (n:TordMask) WHERE NOT n.x IN [-1.0, 0.0] AND n.x < 5 RETURN n`,
		`MATCH (n:TordMask) WHERE (n.x < 5 OR n.x > 7) AND n.x IN [1.0] RETURN n`,
		`MATCH (n:TordRepA) WHERE (n.y < 5 OR n.z IN [1.0]) AND size(n.a) > size(n.b) RETURN n`,
		`MATCH (n:TordRepA) WHERE size(n.a) > size(n.b) AND (n.y < 5 OR n.z IN [1.0]) RETURN n`,
		`MATCH (n:TordRepB) WHERE n.x < size(n.l) AND (n.y < 5 OR n.z IN [1.0]) RETURN n`,
		`MATCH (n:TordRepB) WHERE (n.y < 5 OR n.z IN [1.0]) AND n.x < size(n.l) RETURN n`,
		`MATCH (n:TordRepB) WHERE (n.x < 5 OR n.x > 7) AND (n.y < 5 OR n.z IN [1.0]) RETURN n`,
		`MATCH (n:TordRepB) WHERE (n.y < 5 OR n.z IN [1.0]) AND (n.x < 5 OR n.x > 7) RETURN n`,
	}
	var mustErrorCases []typedCase
	for _, q := range mustError {
		mustErrorCases = append(mustErrorCases, typedCase{q, false})
	}
	assertTypedCasesMatchOracle(t, pgDriver, eng, mustErrorCases)
	if v1 {
		assertPostgresRefuses(t, pgDriver, "22P02", mustError)
	}

	// The literal 9007199254740993 and the stored 9007199254740992 are one
	// float64; PostgreSQL's numeric tells them apart, so the engine must
	// decline rather than compare the rounded literal.
	for _, query := range []string{
		`MATCH (n:TordBig) WHERE n.x >= 9007199254740993 RETURN n`,
		`MATCH (n:TordBig) WHERE 9007199254740993 <= n.x RETURN n`,
	} {
		if rows, served := servedTypedRows(t, pgDriver, eng, query); served {
			t.Errorf("%s: served %v, want a decline", query, rows)
		}
	}
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TordBig) WHERE n.x >= 9007199254740992 RETURN n`, v1},
	})
}

// TestTryCypherTypedOrderingOverOverlayMatchesOracle runs the typed
// comparisons over values a committed write left in a delta segment, the
// steady state of a live BloodHound: a number rewritten as a string, a
// string as a list, and a key the base never held. Each must compare as
// PostgreSQL's cypher_compare does under V1 (and decline or match under
// Legacy).
func TestTryCypherTypedOrderingOverOverlayMatchesOracle(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	var written []*graph.Node
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, props := range []map[string]any{
			{"name": "o1", "x": 1},
			{"name": "o2", "x": 2},
			{"name": "o3", "x": 3},
		} {
			n, err := tx.CreateNode(graph.AsProperties(props), graph.StringKind("TordOvl"))
			if err != nil {
				return err
			}
			written = append(written, n)
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	scope := NewWriteScope()
	for i, patch := range []string{
		`{"x": "1", "fresh": 2}`,
		`{"x": ["b"], "fresh": "a"}`,
	} {
		if _, err := pool.Exec(ctx, `update node set properties = properties || $2::jsonb where id = $1`, int64(written[i].ID), patch); err != nil {
			t.Fatalf("rewrite node: %v", err)
		}
		scope.Changes().RecordNodeID(written[i].ID)
	}
	eng.Apply(ctx, scope)
	if snap, serving := eng.serveState(); snap == nil || !snap.Overlay() || !serving {
		t.Fatalf("the rewrites did not leave the engine serving an overlay; this test would be vacuous")
	}

	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TordOvl) WHERE n.x < 5 RETURN n`, v1},
		{`MATCH (n:TordOvl) WHERE n.x >= '1' RETURN n`, v1},
		{`MATCH (n:TordOvl) WHERE n.x > ['a'] RETURN n`, false},
		{`MATCH (n:TordOvl) WHERE n.fresh > 1 RETURN n`, v1},
		{`MATCH (n:TordOvl) WHERE n.fresh < n.x RETURN n`, v1},
	})
}
