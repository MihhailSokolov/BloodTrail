// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import "testing"

// The shapes below differ from ones the engine serves only in how an operand
// is written: a property in parentheses, which dawgs leaves as text, or
// decimal arithmetic, which PostgreSQL rounds in one place and not in others.

// TestOrderByAPropertyInParenthesesMatchesOracle: dawgs sorts `ORDER BY n.v`
// by the stored value and `ORDER BY (n.v)` by its text, where 10 and 100 come
// before 9. The engine sorted both as numbers, and a LIMIT then kept other
// rows. (Parentheses around the variable, or in the RETURN item, change
// nothing.)
func TestOrderByAPropertyInParenthesesMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{nodes: []pathParityNode{
		{name: "nine", kinds: []string{"OpNum"}, props: map[string]any{"v": 9}},
		{name: "ten", kinds: []string{"OpNum"}, props: map[string]any{"v": 10}},
		{name: "hundred", kinds: []string{"OpNum"}, props: map[string]any{"v": 100}},
		{name: "minus", kinds: []string{"OpNum"}, props: map[string]any{"v": -5}},
	}})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{"MATCH (n:OpNum) RETURN n ORDER BY (n.v) DESC LIMIT 1", false, false},
		{"MATCH (n:OpNum) RETURN n ORDER BY (n.v) LIMIT 2", false, false},
		{"MATCH (n:OpNum) RETURN n ORDER BY ((n.v)) LIMIT 2", false, false},
		{"MATCH (n:OpNum) RETURN n ORDER BY ((n).v) LIMIT 2", false, false},
		{"MATCH (n:OpNum) RETURN n.v ORDER BY (n.v) LIMIT 2", false, false},
		{"MATCH (n:OpNum) RETURN n.v AS x ORDER BY (n.v) LIMIT 2", false, false},
		{"MATCH (n:OpNum) RETURN (n.v) ORDER BY (n.v) LIMIT 2", false, false},
		{"MATCH (n:OpNum) RETURN DISTINCT n.v ORDER BY (n.v) LIMIT 2", false, false},
		{"MATCH (n:OpNum) WITH n, count(n) AS c RETURN n ORDER BY (n.v) LIMIT 2", false, false},

		{"MATCH (n:OpNum) RETURN n ORDER BY n.v LIMIT 2", true, true},
		{"MATCH (n:OpNum) RETURN n ORDER BY (n).v LIMIT 2", true, true},
		{"MATCH (n:OpNum) RETURN n.v ORDER BY n.v DESC LIMIT 1", true, true},
		{"MATCH (n:OpNum) RETURN (n.v) AS x ORDER BY x LIMIT 2", true, true},
		{"MATCH (n:OpNum) WITH n, count(n) AS c RETURN n ORDER BY n.v LIMIT 2", true, true},
	})
}

// TestRoundedArithmeticBesideCoalesceMatchesOracle: dawgs v1.0 compares a
// computed number with a coalesce() as jsonb, and casts the float8 result of
// the arithmetic to numeric on the way, which keeps 15 significant digits:
// 0.1 + 0.2 becomes 0.3, and a time stamp loses its last decimals. The engine
// compared all 17.
func TestRoundedArithmeticBesideCoalesceMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{nodes: []pathParityNode{
		{name: "sum", kinds: []string{"OpFloat"}, props: map[string]any{"a": 0.1, "b": 0.3, "u": 1.0, "i": 3, "l": []any{"x"}}},
		{name: "stamp", kinds: []string{"OpFloat"}, props: map[string]any{"a": 1700000000.123456, "b": 1700000000.123456, "u": 1.0, "i": 1, "l": []any{"x"}}},
		{name: "plain", kinds: []string{"OpFloat"}, props: map[string]any{"a": 1.5, "b": 1.5, "u": 1.0, "i": 2, "l": []any{"x", "y"}}},
	}})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{"MATCH (n:OpFloat) WHERE n.a + 0.2 = coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE coalesce(n.b, 0) = n.a + 0.2 RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 = coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE (n.a * 1.0) = (coalesce(n.b, 0)) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 <> coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE NOT n.a * 1.0 = coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE -(n.a * 1.0) <> coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat), (m:OpFloat) WHERE n.a * 1.0 = coalesce(m.b, 0) RETURN n, m", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 = coalesce(n.b, 0.5) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 = coalesce(n.b, n.a) RETURN n", false, false},
		{"MATCH (n:OpFloat) WITH n, n.a * 1.0 AS x WHERE x = coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 < coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 >= coalesce(n.b, 0) RETURN n", false, false},
		{"MATCH (n:OpFloat) WHERE n.a * 1.0 IN [0.1, 1.5, 1700000000.123456] RETURN n", false, false},

		{"MATCH (n:OpFloat) WHERE n.a * 1.0 = 1.5 RETURN n", true, true},
		{"MATCH (n:OpFloat) WHERE coalesce(n.b, 0.5) = 1.5 RETURN n", true, true},
		{"MATCH (n:OpFloat) WHERE coalesce(n.a, 0.5) = coalesce(n.b, 0.5) RETURN n", true, true},
		{"MATCH (n:OpFloat) WHERE size(n.l) = coalesce(n.i, 0) RETURN n", true, true},
		{"MATCH (n:OpFloat) WHERE size(n.l) + 1 = coalesce(n.i, 0) RETURN n", true, true},
	})
}

// TestCallOfAPropertyInParenthesesMatchesOracle: dawgs v0.x casts a property
// that is an argument of coalesce() or size(), unless it is in parentheses:
// that one stays text, and PostgreSQL refuses `coalesce(text, bigint)` and
// `jsonb_array_length(text)` for any data. The engine answered.
func TestCallOfAPropertyInParenthesesMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{nodes: []pathParityNode{
		{name: "a", kinds: []string{"OpCall"}, props: map[string]any{"v": 2, "f": true, "l": []any{"x"}, "s": "Ab"}},
		{name: "b", kinds: []string{"OpCall"}, props: map[string]any{"s": "z"}},
	}})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{"MATCH (n:OpCall) RETURN n.s, coalesce((n.v), 2) AS x", false, true},
		{"MATCH (n:OpCall) RETURN n.s, coalesce((n.f), false) AS x", false, true},
		{"MATCH (n:OpCall) WHERE coalesce((n.v), 2) = 2 RETURN n", false, true},
		{"MATCH (n:OpCall) WHERE coalesce(n.zz, (n.v), 2) = 2 RETURN n", false, true},
		{"MATCH (n:OpCall) WHERE coalesce((n.f), false) = true RETURN n", false, true},
		{"MATCH (n:OpCall) WHERE coalesce((n.f), false) RETURN n", false, false},
		{"MATCH (n:OpCall) RETURN n.s, size((n.l)) AS x", false, true},
		{"MATCH (n:OpCall) WHERE size((n.l)) > 0 RETURN n", false, true},
		{"MATCH (n:OpCall) WHERE size(((n.l))) = 1 RETURN n", false, true},

		{"MATCH (n:OpCall) WHERE coalesce(n.v, 2) = 2 RETURN n", true, true},
		{"MATCH (n:OpCall) WHERE coalesce((n).v, 2) = 2 RETURN n", true, true},
		{"MATCH (n:OpCall) WHERE coalesce((n.s), 'z') = 'z' RETURN n", true, true},
		{"MATCH (n:OpCall) WHERE toLower((n.s)) = 'ab' RETURN n", true, true},
		{"MATCH (n:OpCall) WHERE size((n).l) = 1 RETURN n", true, true},
		{"MATCH (n:OpCall) WHERE size(n.l) = 1 RETURN n", true, true},
	})
}
