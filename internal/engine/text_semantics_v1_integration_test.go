// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// assertServedByDialect requires query to be served, with the rows PostgreSQL
// returns (assertTypedCasesMatchOracle) and the rows this dialect is pinned
// to: legacy under dawgs v0.x, v1 under dawgs v1.0.
func assertServedByDialect(t *testing.T, pgDriver *pg.Driver, eng *Engine, query string, legacy, v1 []string) {
	t.Helper()
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{{query, true}})
	got, served := servedTypedRows(t, pgDriver, eng, query)
	want := byDialect(legacy, v1)
	if !served || !sameRows(got, want) {
		t.Fatalf("%s: served=%v rows %v, want %v", query, served, got, want)
	}
}

// sameRows compares two rendered row lists, an empty list equal to none.
func sameRows(a, b []string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

// TestTryCypherNegatedStringPredicateFollowsTheDialect (S7): dawgs v0.x
// rewrites `NOT n.p ENDS WITH 'x'` to coalesce `p ->> 'p'` with the empty
// string, so a missing or JSON-null objectid matches the negation; dawgs v1.0 guards the
// predicate with `jsonb_typeof(p -> 'p') = 'string'` and negates the plain
// result, so only a string that does not end with the needle matches.
func TestTryCypherNegatedStringPredicateFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtS7", map[string]any{"name": "missing"}},
		{"TxtS7", map[string]any{"name": "jsonnull", "objectid": nil}},
		{"TxtS7", map[string]any{"name": "x-512", "objectid": "x-512"}},
		{"TxtS7", map[string]any{"name": "x", "objectid": "x"}},
	})
	assertServedByDialect(t, pgDriver, eng, `MATCH (n:TxtS7) WHERE NOT n.objectid ENDS WITH '-512' RETURN n`,
		[]string{"node:jsonnull|", "node:missing|", "node:x|"},
		[]string{"node:x|"})
}

// TestTryCypherNegatedStringPredicateBesideMembershipFollowsTheDialect: the
// same negations in the residual WHERE of a query with a COLLECT membership,
// which pipeline.go's evalNegationWithMembership evaluates. dawgs v0.x
// coalesces the operand of a negated STARTS WITH/ENDS WITH/CONTAINS with the
// empty string only when it is a plain property, and never a regex: `NOT toLower(n.x) STARTS WITH 'a'` is `not (p ->> 'x' ilike 'a%'
// and lower(p ->> 'x') like 'a%')` and `NOT n.x =~ 'a.*'` is `not (p ->> 'x'
// ~ 'a.*')`, both NULL over a missing or JSON-null x (dumped). The engine
// applied the coalesce to any subject and to the regex there and returned
// the missing and JSON-null rows too. dawgs v1.0 rewrites none of them.
func TestTryCypherNegatedStringPredicateBesideMembershipFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"NegMem", map[string]any{"name": "missing"}},
		{"NegMem", map[string]any{"name": "jsonnull", "x": nil}},
		{"NegMem", map[string]any{"name": "stra", "x": "a"}},
		{"NegMem", map[string]any{"name": "str3", "x": "3"}},
		{"NegMem", map[string]any{"name": "int3", "x": 3}},
		{"NegMem", map[string]any{"name": "neg"}},
	})
	const prefix = `MATCH (g:NegMem {name: 'int3'}) WITH collect(g) AS gs MATCH (n:NegMem), (m:NegMem {name: 'neg'}) WHERE n.name IN ['missing', 'jsonnull', 'stra', 'str3'] AND NOT n IN gs AND `
	assertServedByDialect(t, pgDriver, eng, prefix+`(NOT toLower(n.x) STARTS WITH 'a' OR n.name = m.name) RETURN n`,
		[]string{"node:str3|"}, []string{"node:str3|"})
	assertServedByDialect(t, pgDriver, eng, prefix+`(NOT n.x =~ 'a.*' OR n.name = m.name) RETURN n`,
		[]string{"node:str3|"}, []string{"node:str3|"})
	assertServedByDialect(t, pgDriver, eng, prefix+`(NOT (n.x) STARTS WITH 'a' OR n.name = m.name) RETURN n`,
		[]string{"node:str3|"}, []string{"node:str3|"})
	assertServedByDialect(t, pgDriver, eng, prefix+`(NOT n.x STARTS WITH 'a' OR n.name = m.name) RETURN n`,
		[]string{"node:jsonnull|", "node:missing|", "node:str3|"}, []string{"node:str3|"})
}

// TestTryCypherCoalesceFollowsTheDialect (S9): dawgs v0.x coalesces the `->>`
// text and casts it to the default's type, so the string "0" equals 0, and
// CONTAINS 'admin_tier_0' over a coalesce() with an empty-string default is
// an unescaped LIKE in which each _ matches any character; dawgs v1.0 coalesces the jsonb values,
// compares them as jsonb and escapes the needle.
func TestTryCypherCoalesceFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtS9Num", map[string]any{"name": "str0", "x": "0"}},
		{"TxtS9Num", map[string]any{"name": "int0", "x": 0}},
		{"TxtS9Str", map[string]any{"name": "adminXtierX0", "s": "adminXtierX0"}},
		{"TxtS9Str", map[string]any{"name": "admin_tier_0", "s": "admin_tier_0"}},
	})
	assertServedByDialect(t, pgDriver, eng, `MATCH (n:TxtS9Num) WHERE coalesce(n.x, 0) = 0 RETURN n`,
		[]string{"node:int0|", "node:str0|"},
		[]string{"node:int0|"})
	assertServedByDialect(t, pgDriver, eng, `MATCH (n:TxtS9Str) WHERE coalesce(n.s, '') CONTAINS 'admin_tier_0' RETURN n`,
		[]string{"node:adminXtierX0|", "node:admin_tier_0|"},
		[]string{"node:admin_tier_0|"})
}

// TestTryCypherLikeEscapingFollowsTheDialect (S10): dawgs v0.x escapes a
// literal needle's LIKE metacharacters only against a plain property, so
// `toLower(n.name) STARTS WITH 'a_b'` is `like 'a_b%'` there and matches
// "AXBc"; dawgs v1.0 escapes every literal needle (`like 'a\_b%'`).
func TestTryCypherLikeEscapingFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtS10", map[string]any{"name": "AXBc"}},
		{"TxtS10", map[string]any{"name": "A_Bc"}},
	})
	assertServedByDialect(t, pgDriver, eng, `MATCH (n:TxtS10) WHERE toLower(n.name) STARTS WITH 'a_b' RETURN n`,
		[]string{"node:AXBc|", "node:A_Bc|"},
		[]string{"node:A_Bc|"})
}

// TestTryCypherPropertyInequalityOverJSONNullFollowsTheDialect (S11): dawgs
// v0.x compares two properties as jsonb, `(p -> 'onpremid') <> (p ->
// 'objectid')`, where a JSON null is a value unequal to "x"; dawgs v1.0 wraps
// each side in `nullif(..., 'null')`, so a JSON null is SQL NULL and the
// pair drops out.
func TestTryCypherPropertyInequalityOverJSONNullFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtS11", map[string]any{"name": "a1", "objectid": nil}},
		{"TxtS11", map[string]any{"name": "a2", "objectid": "y"}},
		{"TxtS11", map[string]any{"name": "e1", "onpremid": "x"}},
	})
	assertServedByDialect(t, pgDriver, eng, `MATCH (a), (e) WHERE e.onpremid <> a.objectid RETURN a, e`,
		[]string{"node:a1|node:e1|", "node:a2|node:e1|"},
		[]string{"node:a2|node:e1|"})
}

// TestTryCypherEmptyListMembershipIsPinned (S14): `x IN []` is the constant
// false for a property under both dialects. For a node or relationship
// variable, dawgs v1.0 writes `case when cardinality(array []::anyarray) = 0
// ...`, which PostgreSQL refuses (42P18, cannot determine the type of an
// empty array). The engine serves the answer the fixture pins -- every row for
// the negation, none for the membership -- where PostgreSQL fails at
// execution (the policy for execution errors other than traversal budgets).
// Every served form is pinned here, the bare conditions and the composite ones
// the planner serves the same way (under OR, on a pattern's endpoint, under
// count()). The allowance covers the node shapes the engine served before
// dawgs v1.0 and nothing more: the relationship shapes decline under both
// dialects.
func TestTryCypherEmptyListMembershipIsPinned(t *testing.T) {
	pgDriver, _, eng, _ := seedPlannerShapeGraph(t, []plannerShapeNode{
		{kinds: []string{"TxtS14"}, props: map[string]any{"name": "k1", "k": 1}},
		{kinds: []string{"TxtS14"}, props: map[string]any{"name": "k0"}},
	}, []plannerShapeEdge{{0, 1, "TxtS14Rel"}})
	all := []string{"node:k0|", "node:k1|"}

	assertServedByDialect(t, pgDriver, eng, `MATCH (n) WHERE NOT n.k IN [] RETURN n`, all, all)
	assertServedByDialect(t, pgDriver, eng, `MATCH (n) WHERE n.k IN [] RETURN n`, nil, nil)

	entity := []struct {
		query string
		want  []string
	}{
		{`MATCH (n) WHERE NOT n IN [] RETURN n`, all},
		{`MATCH (n) WHERE n IN [] RETURN n`, nil},
		{`MATCH (n) WHERE NOT n IN [] OR n.k = 1 RETURN n`, all},
		{`MATCH (n)-[e:TxtS14Rel]->(m) WHERE NOT n IN [] RETURN n`, []string{"node:k1|"}},
		{`MATCH (n) WHERE n IN [] RETURN count(n)`, []string{"int64:0|"}},
	}
	v1 := graphtest.TestDialect() == dialect.V1
	for _, c := range entity {
		got, served := servedTypedRows(t, pgDriver, eng, c.query)
		if !served || !sameRows(got, c.want) {
			t.Errorf("%s: served=%v rows %v, want %v", c.query, served, got, c.want)
		}
		if v1 {
			assertPostgresRefuses(t, pgDriver, "42P18", []string{c.query})
		} else {
			assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{{c.query, true}})
		}
	}

	declined := []string{
		`MATCH (a)-[r]->(b) WHERE NOT r IN [] RETURN a`,
		`MATCH (a)-[r]->(b) WHERE r IN [] RETURN a`,
	}
	for _, q := range declined {
		if rows, served := servedTypedRows(t, pgDriver, eng, q); served {
			t.Errorf("%s: served %v, want a decline", q, rows)
		}
	}
	if v1 {
		assertPostgresRefuses(t, pgDriver, "42P18", declined)
	}
}

// TestTryCypherStringPredicatesMatchOracleV1 compares STARTS WITH, ENDS
// WITH, CONTAINS and =~ over a property of every JSON type with PostgreSQL.
// Under dawgs v1.0 each operand that is a property or a jsonb value
// (coalesce()) is guarded by `jsonb_typeof(...) = 'string'`, and the
// predicate is NULL for anything but a string -- never the `->>` text of a
// number, never an error -- and every literal needle has its LIKE
// metacharacters escaped. So each query over the mixed data is served under
// V1; under v0.x the same data makes PostgreSQL match a number's text, which
// the engine declines. The string-only kind keeps the text-typed subjects
// (toLower()) served under both dialects. (The property holds non-text values,
// so no string-index anchor is taken here; TestTryCypherLiteralNeedleAnchorMatchesOracle
// covers the anchors.)
func TestTryCypherStringPredicatesMatchOracleV1(t *testing.T) {
	nodes := []typedNode{
		{"TxtMix", map[string]any{"name": "missing"}},
		{"TxtMix", map[string]any{"name": "jsonnull", "p": nil}},
		{"TxtMix", map[string]any{"name": "abc", "p": "abc"}},
		{"TxtMix", map[string]any{"name": "a_c", "p": "a_c"}},
		{"TxtMix", map[string]any{"name": "a%c", "p": "a%c"}},
		{"TxtMix", map[string]any{"name": `a\c`, "p": `a\c`}},
		{"TxtMix", map[string]any{"name": `a\_c`, "p": `a\_c`}},
		{"TxtMix", map[string]any{"name": "empty", "p": ""}},
		{"TxtMix", map[string]any{"name": "xa_c", "p": "xa_c"}},
		{"TxtMix", map[string]any{"name": "A_C", "p": "A_C"}},
		{"TxtMix", map[string]any{"name": "num", "p": 5}},
		{"TxtMix", map[string]any{"name": "bool", "p": true}},
		{"TxtMix", map[string]any{"name": "list", "p": []any{"a_c"}}},
		{"TxtMix", map[string]any{"name": "obj", "p": map[string]any{"a": "c"}}},

		{"TxtStr", map[string]any{"name": "s-missing"}},
		{"TxtStr", map[string]any{"name": "s-jsonnull", "p": nil}},
		{"TxtStr", map[string]any{"name": "s-abc", "p": "abc"}},
		{"TxtStr", map[string]any{"name": "s-a_c", "p": "a_c"}},
		{"TxtStr", map[string]any{"name": "s-AXC", "p": "AXC"}},
		{"TxtStr", map[string]any{"name": "s-A_C", "p": "A_C"}},
		{"TxtStr", map[string]any{"name": `s-a\c`, "p": `a\c`}},
		{"TxtStr", map[string]any{"name": `s-c\`, "p": `c\`}},
		{"TxtStr", map[string]any{"name": "s-a%c", "p": "a%c"}},
	}
	pgDriver, eng := seedTypedGraph(t, nodes)

	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TxtMix) WHERE n.p STARTS WITH 'a_' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p ENDS WITH '_c' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p CONTAINS '%' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p CONTAINS '\\' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p STARTS WITH 'a\\_' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p STARTS WITH '' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE NOT n.p STARTS WITH 'a' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE NOT n.p CONTAINS '_' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE NOT (n.p ENDS WITH 'c') RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE (n.p) STARTS WITH 'a_c' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE (n.p) CONTAINS 'a%' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE NOT (n.p) CONTAINS 'b' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p STARTS WITH 'a' OR n.p ENDS WITH 'C' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE coalesce(n.p, '') CONTAINS 'a_c' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE coalesce(n.p, 'zz') STARTS WITH 'z' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE NOT coalesce(n.p, '') CONTAINS 'a' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE coalesce(n.p, '') ENDS WITH '\\c' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE n.p =~ 'a.c' RETURN n`, v1},
		{`MATCH (n:TxtMix) WHERE NOT n.p =~ 'a.*' RETURN n`, v1},

		{`MATCH (n:TxtStr) WHERE toLower(n.p) STARTS WITH 'a_c' RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE toLower(n.p) CONTAINS '%' RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE toLower(n.p) ENDS WITH '\\c' RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE NOT toLower(n.p) STARTS WITH 'a_' RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE toUpper(n.p) CONTAINS 'A_' RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE toLower(n.p) STARTS WITH ('a_c') RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE n.p STARTS WITH 'a' + '_c' RETURN n`, true},
		{`MATCH (n:TxtStr) WHERE toLower(n.p) ENDS WITH '\\' RETURN n`, v1},
		{`MATCH (n:TxtStr) WHERE NOT toLower(n.p) ENDS WITH '\\' RETURN n`, v1},

		// These may decline under either dialect; if served, the answer
		// must be PostgreSQL's.
		{`MATCH (n:TxtMix) WITH n WHERE NOT n.p ENDS WITH 'c' RETURN n`, false},
		{`MATCH (n:TxtMix) WHERE toLower(n.p) STARTS WITH 'a' RETURN n`, false},
		{`MATCH (n:TxtMix) WHERE n.p STARTS WITH n.name RETURN n`, false},
		{`MATCH (n:TxtMix) WHERE coalesce(n.p, 0) CONTAINS 'a' RETURN n`, false},
		{`MATCH (n:TxtMix) WHERE toUpper(coalesce(n.p, '')) CONTAINS 'A' RETURN n`, false},
	})
}

// TestTryCypherLiteralNeedleAnchorMatchesOracle runs string predicates whose
// needle holds LIKE metacharacters over a property index the planner narrows
// on, first over the base snapshot and then over an overlay whose delta holds
// new matches. Under dawgs v1.0 the needle is literal for every subject, so
// the anchor narrows on the needle itself; a v0.x-style anchor on a literal
// run of the needle read as a LIKE pattern (`a\_b` read as "a_b" and a
// wildcard) would miss the names that begin with a backslash.
func TestTryCypherLiteralNeedleAnchorMatchesOracle(t *testing.T) {
	nodes := []plannerShapeNode{
		{kinds: []string{"TxtAnchor"}, props: map[string]any{"name": `a\_b1`}},
		{kinds: []string{"TxtAnchor"}, props: map[string]any{"name": "a_b2"}},
		{kinds: []string{"TxtAnchor"}, props: map[string]any{"name": "aXb3"}},
		{kinds: []string{"TxtAnchor"}, props: map[string]any{"name": `x\%`}},
	}
	for i := 0; i < 40; i++ {
		nodes = append(nodes, plannerShapeNode{kinds: []string{"TxtAnchor"}, props: map[string]any{"name": fmt.Sprintf("filler%02d", i)}})
	}
	pgDriver, pool, eng, ids := seedPlannerShapeGraph(t, nodes, nil)

	cases := []typedCase{
		{`MATCH (n:TxtAnchor) WHERE (n.name) STARTS WITH 'a\\_b' RETURN n`, true},
		{`MATCH (n:TxtAnchor) WHERE (n.name) STARTS WITH 'a_b' RETURN n`, true},
		{`MATCH (n:TxtAnchor) WHERE n.name STARTS WITH 'a\\_' RETURN n`, true},
		{`MATCH (n:TxtAnchor) WHERE (n.name) ENDS WITH '\\%' RETURN n`, true},
		{`MATCH (n:TxtAnchor) WHERE coalesce(n.name, '') STARTS WITH 'a_b' RETURN n`, true},
		{`MATCH (n:TxtAnchor) WHERE coalesce(n.name, '') STARTS WITH 'a\\_b' RETURN n`, true},
	}
	t.Run("base", func(t *testing.T) {
		assertTypedCasesMatchOracle(t, pgDriver, eng, cases)
	})

	ctx := context.Background()
	var written []graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, name := range []string{`a\_b4`, "a_b5", "aYb6", `y\%`} {
			n, err := tx.CreateNode(graph.NewProperties().Set("name", name), graph.StringKind("TxtAnchor"))
			if err != nil {
				return err
			}
			written = append(written, n.ID)
		}
		return nil
	}); err != nil {
		t.Fatalf("create delta nodes: %v", err)
	}
	renamed := ids[len(ids)-1]
	if _, err := pool.Exec(ctx, `update node set properties = properties || '{"name": "a\\_b7"}'::jsonb where id = $1`, int64(renamed)); err != nil {
		t.Fatalf("rename node: %v", err)
	}
	for _, id := range append(written, renamed) {
		scope := NewWriteScope()
		scope.Changes().RecordNodeID(id)
		eng.Apply(ctx, scope)
	}
	if snap, serving := eng.serveState(); snap == nil || !snap.Overlay() || !serving {
		t.Fatalf("the writes did not leave the engine serving an overlay; the overlay half would be vacuous")
	}
	t.Run("overlay", func(t *testing.T) {
		assertTypedCasesMatchOracle(t, pgDriver, eng, cases)
	})
}

// TestTryCypherPropertyEqualityMatchesOracleV1 compares `=` and `<>` between
// two properties with PostgreSQL over every pairing of a JSON null, a missing
// key and present values. dawgs v0.x compares the raw jsonb values, in which
// a JSON null equals a JSON null; dawgs v1.0 compares `nullif(..., 'null')`
// of each, so a JSON null on either side is NULL.
func TestTryCypherPropertyEqualityMatchesOracleV1(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtEq", map[string]any{"name": "null-null", "p": nil, "q": nil}},
		{"TxtEq", map[string]any{"name": "null-1", "p": nil, "q": 1}},
		{"TxtEq", map[string]any{"name": "1-null", "p": 1, "q": nil}},
		{"TxtEq", map[string]any{"name": "1-1", "p": 1, "q": 1}},
		{"TxtEq", map[string]any{"name": "missing-1", "q": 1}},
		{"TxtEq", map[string]any{"name": "missing-null", "q": nil}},
		{"TxtEq", map[string]any{"name": "a-a", "p": "a", "q": "a"}},
		{"TxtEq", map[string]any{"name": "a-b", "p": "a", "q": "b"}},
		{"TxtEq", map[string]any{"name": "list-list", "p": []any{1, nil}, "q": []any{1, nil}}},
		{"TxtEq", map[string]any{"name": "obj-obj", "p": map[string]any{"a": nil}, "q": map[string]any{"a": nil}}},
		{"TxtEq", map[string]any{"name": "1-1.5", "p": 1, "q": 1.5}},
		{"TxtEq", map[string]any{"name": "1-str1", "p": 1, "q": "1"}},
	})

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TxtEq) WHERE n.p = n.q RETURN n`, true},
		{`MATCH (n:TxtEq) WHERE n.p <> n.q RETURN n`, true},
		{`MATCH (n:TxtEq) WHERE NOT n.p = n.q RETURN n`, true},
		{`MATCH (n:TxtEq) WHERE n.q = n.p RETURN n`, true},
		{`MATCH (n:TxtEq) WHERE n.p = n.q OR n.p <> n.q RETURN n`, true},
		{`MATCH (a:TxtEq), (b:TxtEq) WHERE a.p = b.q RETURN a, b`, true},
		{`MATCH (a:TxtEq), (b:TxtEq) WHERE a.p <> b.q RETURN a, b`, true},
	})
}

// TestTryCypherSizeFollowsTheDialect (C5): dawgs v0.x lowers size() to
// `jsonb_array_length(p -> 'v')::int`, which PostgreSQL refuses for a JSON
// null or a string; dawgs v1.0 lowers it to `cypher_size(nullif(p -> 'v',
// 'null'))::int8`, which is NULL for a JSON null, the character count of a
// string, the length of a list, and an error (22023) for anything else.
func TestTryCypherSizeFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtSize", map[string]any{"name": "list2", "v": []any{"a", "b"}}},
		{"TxtSize", map[string]any{"name": "héllo", "v": "héllo"}},
		{"TxtSize", map[string]any{"name": "empty", "v": ""}},
		{"TxtSize", map[string]any{"name": "jsonnull", "v": nil}},
		{"TxtSize", map[string]any{"name": "missing"}},
		{"TxtSizeNum", map[string]any{"name": "num", "v": 5}},
		{"TxtSizeNum", map[string]any{"name": "obj", "v": map[string]any{"a": 1}}},
	})

	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TxtSize) RETURN n.name, size(n.v)`, v1},
		{`MATCH (n:TxtSize) WHERE size(n.v) = 5 RETURN n`, v1},
		{`MATCH (n:TxtSize) WHERE size(n.v) > 1 RETURN n`, v1},
		{`MATCH (n:TxtSize) WHERE size(n.v) <> 2 RETURN n`, v1},
		{`MATCH (n:TxtSize) WHERE size(n.v) IN [0, 2] RETURN n`, v1},
		{`MATCH (n:TxtSize) RETURN n.name, size(n.v) + 1`, false},

		{`MATCH (n:TxtSizeNum) RETURN n.name, size(n.v)`, false},
		{`MATCH (n:TxtSizeNum) WHERE size(n.v) = 1 RETURN n`, false},
	})
	if v1 {
		assertPostgresRefuses(t, pgDriver, "22023", []string{
			`MATCH (n:TxtSizeNum) WHERE n.name = 'num' RETURN size(n.v)`,
			`MATCH (n:TxtSizeNum) WHERE n.name = 'obj' RETURN size(n.v)`,
		})
	}
}

// TestTryCypherCoalesceOrderingMatchesOracleV1 (C4): under dawgs v1.0 an
// ordered comparison over a coalesce() is cypher_compare over the coalesced
// jsonb value, `cypher_compare(coalesce(nullif(p -> 'x', 'null'),
// to_jsonb(0)), to_jsonb(5)) < 0`, which the engine reproduces exactly; under
// v0.x it casts the coalesced text, which fails over this data, and the
// engine declines. Arithmetic over a coalesce() is cypher_arithmetic under
// v1.0, which the engine does not reproduce: it may decline under both.
func TestTryCypherCoalesceOrderingMatchesOracleV1(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtCo", map[string]any{"name": "missing", "y": 4}},
		{"TxtCo", map[string]any{"name": "jsonnull", "x": nil, "y": 4}},
		{"TxtCo", map[string]any{"name": "int3", "x": 3, "y": 4}},
		{"TxtCo", map[string]any{"name": "int7", "x": 7, "y": 4}},
		{"TxtCo", map[string]any{"name": "str3", "x": "3", "y": "4"}},
		{"TxtCo", map[string]any{"name": "stra", "x": "a"}},
		{"TxtCo", map[string]any{"name": "bool", "x": true, "y": false}},
		{"TxtCo", map[string]any{"name": "list", "x": []any{1}}},
		{"TxtCo", map[string]any{"name": "frac", "x": 1.5, "y": 1.5}},
	})

	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 0) < 5 RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 'a') < 'b' RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE 5 > coalesce(n.x, 0) RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE NOT coalesce(n.x, 0) >= 5 RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, n.y) <= 3 RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 0) < n.y RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE (coalesce(n.x, 0)) < 5 RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 0.5) < 1 RETURN n`, v1},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, false) >= false RETURN n`, v1},

		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 0) + 1 = 2 RETURN n`, false},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 0.5) / 2 < 1 RETURN n`, false},
		{`MATCH (n:TxtCo) RETURN n.name, coalesce(n.x, 0) + 1`, false},
		{`MATCH (n:TxtCo) RETURN n.name, coalesce(n.x, 0.5) / 2`, false},
		{`MATCH (n:TxtCo) WHERE coalesce(n.x, 2.0) < 5 RETURN n`, false},
	})
}

// TestTryCypherCoalesceArithmeticFollowsTheDialect (C4): arithmetic over a
// coalesce() is `coalesce(...)::int8 + 1` under dawgs v0.x, which the engine
// reproduces and serves over integer data. Under v1.0 it is
// `cypher_arithmetic(coalesce(...), to_jsonb(1::int8), '+')`, computed from
// the runtime values: two integer spellings divide as integers and overflow
// with an error, a string partner concatenates under `+` and fails under `*`,
// and the jsonb result takes no unary sign and no IN list. The evaluator types
// each step statically, as v0.x does, and served each of the second group
// with v0.x's answer; under V1 the planner declines every arithmetic over a
// coalesce(), and the test pins what PostgreSQL does instead.
func TestTryCypherCoalesceArithmeticFollowsTheDialect(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtArInt", map[string]any{"name": "missing"}},
		{"TxtArInt", map[string]any{"name": "jsonnull", "x": nil}},
		{"TxtArInt", map[string]any{"name": "int3", "x": 3}},
		{"TxtArInt", map[string]any{"name": "neg", "x": -7}},
		{"TxtArBig", map[string]any{"name": "big", "x": 4503599627370496}},
		{"TxtArPair", map[string]any{"name": "pair", "x": 3, "y": "4"}},
	})
	v1 := graphtest.TestDialect() == dialect.V1

	served := []string{
		`MATCH (n:TxtArInt) WHERE coalesce(n.x, 0) + 1 = 4 RETURN n`,
		`MATCH (n:TxtArInt) WHERE coalesce(n.x, 0) - 1 <> 0 RETURN n`,
		`MATCH (n:TxtArInt) WHERE coalesce(n.x, 0) * 2 = 6 RETURN n`,
		`MATCH (n:TxtArInt) WHERE NOT coalesce(n.x, 0) + 1 = 1 RETURN n`,
	}
	for _, q := range served {
		if v1 {
			if rows, ok := servedTypedRows(t, pgDriver, eng, q); ok {
				t.Errorf("%s: served %v under V1, want a decline", q, rows)
			}
			continue
		}
		assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{{q, true}})
	}

	v1Answers := []struct {
		query    string
		sqlstate string   // PostgreSQL's error under v1.0, or "" for rows
		rows     []string // PostgreSQL's rows under v1.0
	}{
		{`MATCH (n:TxtArInt {name: 'int3'}) WHERE coalesce(n.x, 0.5) / 2 = 1 RETURN n`, "", []string{"node:int3|"}},
		{`MATCH (n:TxtArInt {name: 'int3'}) WHERE coalesce(n.x, 0.5) / 2 = 1.5 RETURN n`, "", nil},
		{`MATCH (n:TxtArInt {name: 'int3'}) WHERE 7 / coalesce(n.x, 0.5) = 2 RETURN n`, "", []string{"node:int3|"}},
		{`MATCH (n:TxtArBig) WHERE coalesce(n.x, 0.5) * 4096 = 0 RETURN n`, "22003", nil},
		{`MATCH (n:TxtArPair) WHERE coalesce(n.x, 0) + n.y = 7 RETURN n`, "", nil},
		{`MATCH (n:TxtArPair) WHERE coalesce(n.x, 0) * n.y = 12 RETURN n`, "22023", nil},
		{`MATCH (n:TxtArInt {name: 'int3'}) WHERE -coalesce(n.x, 0) = -3 RETURN n`, "42883", nil},
		{`MATCH (n:TxtArInt {name: 'int3'}) WHERE coalesce(n.x, 0) + 1 IN [4, 5] RETURN n`, "42883", nil},
	}
	var cases []typedCase
	for _, c := range v1Answers {
		cases = append(cases, typedCase{c.query, false})
	}
	assertTypedCasesMatchOracle(t, pgDriver, eng, cases)
	if !v1 {
		return
	}
	for _, c := range v1Answers {
		if rows, ok := servedTypedRows(t, pgDriver, eng, c.query); ok {
			t.Errorf("%s: served %v under V1, want a decline", c.query, rows)
		}
		if c.sqlstate != "" {
			assertPostgresRefuses(t, pgDriver, c.sqlstate, []string{c.query})
			continue
		}
		var (
			rows []string
			qerr error
		)
		if err := pgDriver.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			rows, qerr = renderTypedRows(tx.Query(c.query, map[string]any{}))
			return nil
		}); err != nil || qerr != nil || !sameRows(rows, c.rows) {
			t.Errorf("%s: PostgreSQL returned %v (%v, %v), want %v", c.query, rows, err, qerr, c.rows)
		}
	}
}

// TestTryCypherGateCasesV1Translates covers the two gate cases dawgs v1.0
// translates where v0.x refused them: a boolean coalesce() against a string
// (jsonb equality under v1.0) and RETURN *. Whatever the engine serves must
// be PostgreSQL's answer.
func TestTryCypherGateCasesV1Translates(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"TxtGate", map[string]any{"name": "x", "a": "x"}},
		{"TxtGate", map[string]any{"name": "t", "a": true}},
		{"TxtGate", map[string]any{"name": "missing"}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n) WHERE COALESCE(n.a, false) = 'x' RETURN n`, false},
		{`MATCH (n) RETURN *`, false},
	})
}
