// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import "testing"

// TestTryCypherPredicateTypingMatchesOracle compares value-shaped terms in a
// condition with PostgreSQL. dawgs gives boolean type only to a plain
// property (cast with `::bool`), a boolean or null literal and a boolean
// coalesce(); anything else is rejected while PostgreSQL analyses the
// statement (42804), whatever the data. The engine answered `(n.enabled)`
// with the property's truthiness, and `WHERE 1 AND n.name = 'zz'` with no
// rows, where PostgreSQL fails both.
func TestTryCypherPredicateTypingMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"BpUser", map[string]any{"name": "a", "enabled": true, "tags": []any{"x"}}},
		{"BpUser", map[string]any{"name": "b", "enabled": false, "tags": []any{}}},
		{"BpUser", map[string]any{"name": "c"}},
		{"BpOther", map[string]any{"name": "o"}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:BpUser) WHERE n.enabled RETURN n`, true},
		{`MATCH (n:BpUser) WHERE NOT n.enabled RETURN n`, true},
		{`MATCH (n:BpUser) WHERE (n.enabled AND n.name = 'a') RETURN n`, true},
		{`MATCH (n:BpUser) WHERE true RETURN n`, true},
		{`MATCH (n:BpUser) WHERE null RETURN n`, true},
		{`MATCH (n:BpUser) WHERE coalesce(n.enabled, false) RETURN n`, true},
		{`MATCH (n:BpUser) WHERE NOT (coalesce(n.enabled, false)) RETURN n`, true},

		{`MATCH (n:BpUser) WHERE (n.enabled) RETURN n`, false},
		{`MATCH (n:BpUser) WHERE NOT (n.enabled) RETURN n`, false},
		{`MATCH (n:BpUser) WHERE (n.enabled) AND n.name = 'a' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE ((n.enabled)) RETURN n`, false},
		{`MATCH (n:BpOther) WHERE (n.enabled) RETURN n`, false},
		{`MATCH (n:BpUser) WHERE 1 AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE n AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE id(n) AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE toLower(n.name) AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE size(n.tags) AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE 'a' AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE [1] AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE 1 RETURN n LIMIT 0`, false},
		{`MATCH (n:BpNone) WHERE 1 RETURN n`, false},
		{`MATCH (n:BpUser) WHERE coalesce(n.enabled, 1) AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:BpUser) WHERE datetime().epochseconds AND n.name = 'zz' RETURN n`, false},
	})
}

// TestTryCypherTextFunctionTypingMatchesOracle compares toLower(), toUpper()
// and split() over arguments that are not text with PostgreSQL, which has
// lower(), upper() and string_to_array() for text only and fails the
// statement while analysing it (42883). The engine errored only when a row
// reached the call, so over no candidates it served no rows.
func TestTryCypherTextFunctionTypingMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"AzUser", map[string]any{"name": "Ab", "label": "x,y"}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:AzUser) RETURN toLower(n.name) AS x`, true},
		{`MATCH (n:AzUser) RETURN toUpper((n.name)) AS x`, true},
		{`MATCH (n:AzUser) WHERE toLower(n.name) = 'ab' RETURN n`, true},
		{`MATCH (n:AzUser) WHERE 'x' IN split(n.label, ',') RETURN n`, true},
		{`MATCH (n:AzUser) WHERE 'x' IN split(n.label, null) RETURN n`, true},

		{`MATCH (n:AzUser) WHERE n.name = 'zz' RETURN toLower(1) AS x`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' RETURN toLower(n) AS x`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' AND toLower(id(n)) = 'a' RETURN n`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' RETURN split(n, ',') AS x`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' RETURN split(n.label, 1) AS x`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' AND 'x' IN split(n.label, 1) RETURN n`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' AND toUpper(true) = 'A' RETURN n`, false},
		{`MATCH (n:AzUser) WHERE n.name = 'zz' WITH n, count(n) AS c RETURN toLower(c) AS x`, false},
	})
}
