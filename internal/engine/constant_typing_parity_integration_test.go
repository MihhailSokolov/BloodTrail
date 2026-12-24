// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTryCypherAliasLeftOfACallMatchesOracle compares a WITH constant beside
// a size() or an integer coalesce() with PostgreSQL. dawgs casts the alias on
// the left of the call to the call's type, so a fraction is rounded there and
// a number out of range fails the statement; on the right it keeps its value.
func TestTryCypherAliasLeftOfACallMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"AcUser", map[string]any{"name": "one", "l": []any{"a"}, "y": 1}},
		{"AcUser", map[string]any{"name": "two", "l": []any{"a", "b"}, "y": 2}},
		{"AcUser", map[string]any{"name": "none"}},
	})
	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k = size(n.l) RETURN n`, false},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k <> size(n.l) RETURN n`, false},
		{`WITH 0.5 AS k MATCH (n:AcUser) WHERE NOT -k = size(n.l) RETURN n`, false},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE -k + size(n.l) = 0 RETURN n`, false},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k + size(n.l) > 3 RETURN n`, false},
		{`WITH 1e300 AS k MATCH (n:AcUser) WHERE k = size(n.l) RETURN n`, false},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k < size(n.l) RETURN n`, v1},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k <= coalesce(n.y, 1) RETURN n`, false},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k = coalesce(n.y, 1) RETURN n`, v1},
		{`WITH 3000000000 AS k MATCH (n:AcUser) WHERE k > size(n.l) RETURN n`, v1},
		{`WITH 3000000000 AS k MATCH (n:AcUser) WHERE k = coalesce(n.y, 1) RETURN n`, true},

		{`WITH 2 AS k MATCH (n:AcUser) WHERE k = size(n.l) RETURN n`, true},
		{`WITH 2.0 AS k MATCH (n:AcUser) WHERE k <> size(n.l) RETURN n`, true},
		{`WITH 1 AS k MATCH (n:AcUser) WHERE k + size(n.l) = 3 RETURN n`, true},
		{`MATCH (g:AcUser) WITH count(g) AS c MATCH (n:AcUser) WHERE c > size(n.l) RETURN n`, true},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE size(n.l) = k RETURN n`, true},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE size(n.l) > k RETURN n`, true},
		{`WITH 1.5 AS k MATCH (n:AcUser) WHERE k < size(n.l) + 1 RETURN n`, true},
	})
}

// TestTryCypherErrorsNoRowReachesMatchOracle compares statements PostgreSQL
// rejects while analysing or planning them with PostgreSQL. A conjunct before
// the wrong expression matches nothing, or its label has no node, so no row
// ever reaches it. The shapes beside them that are right stay served.
func TestTryCypherErrorsNoRowReachesMatchOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"NrUser", map[string]any{"name": "a", "s": "x", "y": 5, "l": []any{"a"}}},
	})
	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		// Arithmetic over constants is folded while planning.
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND n.y < 90 * 24 * 60 * 60 * 1000 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND n.y < datetime().epochmillis - 90 * 24 * 60 * 60 * 1000 RETURN n`, false},
		{`WITH 2147483647 AS k MATCH (n:NrUser) WHERE n.name = 'zz' AND n.y < k + 1 RETURN n`, false},
		{`MATCH (n:NrNone) WHERE n.y < 90 * 24 * 60 * 60 * 1000 RETURN n`, false},

		// Operand types without an operator.
		{`WITH 'a' AS k MATCH (n:NrUser) WHERE n.name = 'zz' AND k + 1 = 2 RETURN n`, false},
		{`WITH 'a' AS k MATCH (n:NrUser) WHERE n.name = 'zz' AND k + k <> 0 RETURN n`, false},
		{`WITH '2' AS k MATCH (n:NrUser) WHERE n.name = 'zz' AND k - size(n.l) = 1 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND n.s STARTS WITH 'a' * 2 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND labels(n) + 1 = 1 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND coalesce(n.y, n.z) * coalesce(n.z, n.y) = 1 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND -coalesce(n.y, n.z) = 1 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND -(null) <> 1 RETURN n`, false},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND 'a' + ['a'] <> 'b' RETURN n`, false},
		{`MATCH (n:NrUser) WHERE (coalesce(n.y, 1)) IN [5, 6] RETURN n`, !v1},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' MATCH (m:NrUser) WHERE m.s CONTAINS id(n) RETURN m`, v1},
		{`WITH 30 AS days, 86400 AS secs MATCH (n:NrUser) WHERE n.name = 'zz' AND n.y < days * secs RETURN n`, v1},
		{`WITH 3 AS k MATCH (n:NrUser) WHERE n.name = 'zz' AND n.y < -k RETURN n`, v1},
		{`MATCH (n:NrUser) WHERE n.name = 'zz' AND n.s CONTAINS [] RETURN n`, v1},

		{`MATCH (n:NrUser) WHERE n.y < 90 * 24 * 60 * 60 RETURN n`, true},
		{`MATCH (n:NrUser) WHERE n.y < datetime().epochseconds - 90 * 86400 RETURN n`, true},
		{`WITH 90 AS days MATCH (n:NrUser) WHERE n.y < datetime().epochseconds - days * 86400 RETURN n`, true},
		{`WITH 30 AS days, 86400 AS secs MATCH (n:NrUser) WHERE n.y < datetime().epochseconds - days * secs RETURN n`, true},
		{`WITH 3 AS k MATCH (n:NrUser) WHERE n.y < k + k + 1 RETURN n`, true},
		{`WITH 'x' AS k MATCH (n:NrUser) WHERE n.s + 'y' = k + 'y' RETURN n`, true},
	})
}

// TestTryCypherOrderCastBesideANullMatchesOracle compares an ordering between
// a property and a size() that is NULL, the node having no list, with
// PostgreSQL, which casts the property first and fails on one that is no int.
func TestTryCypherOrderCastBesideANullMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"OnText", map[string]any{"name": "t", "v": "abc"}},
		{"OnFraction", map[string]any{"name": "f", "v": 5.5}},
		{"OnBig", map[string]any{"name": "b", "v": 3000000000}},
		{"OnOk", map[string]any{"name": "o1", "v": 5, "l": []any{"a"}}},
		{"OnOk", map[string]any{"name": "o2", "v": "7"}},
		{"OnOk", map[string]any{"name": "o3", "l": []any{}}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:OnText) WHERE n.v > size(n.l) RETURN n`, false},
		{`MATCH (n:OnFraction) WHERE n.v > size(n.l) RETURN n`, false},
		{`MATCH (n:OnBig) WHERE size(n.l) <= n.v RETURN n`, false},
		{`MATCH (n:OnOk) WHERE n.v > size(n.l) RETURN n`, true},
		{`MATCH (n:OnOk) WHERE size(n.l) <= n.v RETURN n`, true},
	})
}

// TestTryCypherSignOfZeroMatchesOracle compares the sign of a zero column
// with PostgreSQL: '-0' cast to float8 is a negative zero, and a minus sign
// over a zero that is not float8 yet gives a plain one.
func TestTryCypherSignOfZeroMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"SzNode", map[string]any{"name": "text", "x": "-0"}},
		{"SzNode", map[string]any{"name": "zero", "x": 0}},
		{"SzNode", map[string]any{"name": "one", "x": 1}},
		{"SzNode", map[string]any{"name": "minus", "x": -1.5}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:SzNode) RETURN n.name, n.x * 1.0 AS v`, true},
		{`MATCH (n:SzNode) RETURN n.name, n.x * -1.0 AS v`, true},
		{`MATCH (n:SzNode) RETURN n.name, n.x * -0.0 AS v`, true},
		{`MATCH (n:SzNode) RETURN n.name, n.x * -(n.x * 1.0) AS v`, true},
		{`MATCH (n:SzNode) WHERE n.x * 1.0 = 0 RETURN n`, true},
	})
}

// TestNULByteMatchesOracle: PostgreSQL accepts a NUL byte in no statement and
// no parameter, so a query holding one fails there and is never served, as
// Cypher or as a path query with a property criterion.
func TestNULByteMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"NulNode", map[string]any{"name": "a"}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{"MATCH (n:NulNode) WHERE n.name <> 'a\x00b' RETURN n", false},
		{"MATCH (n:NulNode) WHERE n.`a\x00b` IS NULL RETURN n", false},
		{"MATCH (n:NulNode {name: '\x00'}) RETURN n", false},
	})

	for _, tc := range []struct {
		criteria graph.Criteria
		served   bool
	}{
		{query.Not(query.Equals(query.NodeProperty("name"), "ab")), true},
		{query.Not(query.Equals(query.NodeProperty("name"), "a\x00b")), false},
		{query.IsNull(query.NodeProperty("ab")), true},
		{query.IsNull(query.NodeProperty("a\x00b")), false},
	} {
		if err := pgDriver.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			if _, served := eng.TryAllShortestPaths(context.Background(), tx, recognize.PathQuery{
				Start:       recognize.Endpoint{Criteria: tc.criteria},
				End:         recognize.Endpoint{Kinds: graph.Kinds{graph.StringKind("NulNode")}},
				ExcludeSelf: true,
			}); served != tc.served {
				t.Errorf("path query from %#v: served = %v, want %v", tc.criteria, served, tc.served)
			}
			return nil
		}); err != nil {
			t.Fatalf("ReadTransaction: %v", err)
		}
	}
}

// TestTryCypherRandomConditionsOverNoRowsMatchOracle runs random conditions
// over an empty graph. No row reaches them, so an error from PostgreSQL is
// one it raises while analysing or planning the statement, whatever the data
// holds, and the engine must have declined the query. Every query is built
// from a fixed seed, so a failure repeats.
func TestTryCypherRandomConditionsOverNoRowsMatchOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, nil)
	ctx := context.Background()
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{graph.StringKind("RcNode"), graph.StringKind("RcEdge")}); err != nil {
		t.Fatalf("AssertKinds: %v", err)
	}
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	gen := conditionGenerator{rand.New(rand.NewSource(1))}
	served := 0
	for range 2000 {
		cypher := gen.query()
		var engineRows []string
		ok := false
		if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			var (
				result graph.Result
				err    error
			)
			if result, ok = eng.TryCypher(ctx, tx, cypher, nil); ok {
				engineRows, err = renderTypedRows(result)
			}
			return err
		}); err != nil {
			t.Fatalf("%s: served result failed: %v", cypher, err)
		}
		if !ok {
			continue
		}
		served++
		if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
			oracleRows, err := renderTypedRows(tx.Query(cypher, map[string]any{}))
			if err == nil && !reflect.DeepEqual(engineRows, oracleRows) {
				t.Errorf("%s: engine served %v, PostgreSQL returns %v", cypher, engineRows, oracleRows)
			}
			return err
		}); err != nil {
			t.Errorf("%s: engine served %v; PostgreSQL raises an error: %v", cypher, engineRows, err)
		}
	}
	if served < 200 {
		t.Errorf("%d queries served, want at least 200: the generator no longer writes shapes the engine takes on", served)
	}
}

// conditionGenerator writes queries whose WHERE mixes operand types freely.
type conditionGenerator struct{ rng *rand.Rand }

func (g conditionGenerator) pick(options ...string) string {
	return options[g.rng.Intn(len(options))]
}

func (g conditionGenerator) query() string {
	constant := func() string {
		return g.pick("1", "2.0", "1.5", "0.0", "'a'", "'2'", "2147483647", "3000000000", "1e300")
	}
	pattern := g.pick("MATCH (n:RcNode)", "MATCH (n:RcNode)", "MATCH (m:RcNode) MATCH (n:RcNode)", "MATCH (n:RcNode)-[r:RcEdge]->(m:RcNode)")
	return "WITH " + constant() + " AS k, " + constant() + " AS j " + pattern + " WHERE " + g.condition(1) + " RETURN n"
}

func (g conditionGenerator) condition(depth int) string {
	if depth > 0 {
		switch g.rng.Intn(6) {
		case 0:
			return "NOT " + g.condition(0)
		case 1:
			return g.condition(0) + g.pick(" AND ", " OR ") + g.condition(0)
		}
	}
	if g.rng.Intn(6) == 0 {
		member := g.operand(1)
		if strings.Trim(member, "()") == "n" {
			member = "n.x" // `n IN []` is answered under v1.0, where PostgreSQL fails
		}
		return member + " IN " + g.pick("[]", "[1, 2]", "[0.5]", "['a', 'b']", "n.l")
	}
	return g.operand(2) + g.pick(" = ", " <> ", " < ", " >= ", " STARTS WITH ", " ENDS WITH ", " CONTAINS ") + g.operand(2)
}

func (g conditionGenerator) operand(depth int) string {
	if depth > 0 {
		switch g.rng.Intn(5) {
		case 0:
			return g.operand(depth-1) + g.pick(" + ", " - ", " * ") + g.operand(depth-1)
		case 1:
			return g.pick("-", "") + "(" + g.operand(depth-1) + ")"
		}
	}
	return g.pick("k", "k", "j", "n.x", "n.x", "n.l", "(n.x)", "n", "id(n)", "size(n.l)", "labels(n)", "toLower(n.s)",
		"coalesce(n.x, n.y)", "coalesce(n.x, 1)", "coalesce(n.s, 'a')", "datetime().epochseconds",
		"1", "2", "1.5", "2147483647", "'a'", "'2'", "true", "null", "[]", "['a']")
}
