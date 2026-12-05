// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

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

// TestTryCypherLegacyPropertyCastMatchesOracle compares a bare property
// inside an OR, or inside an AND that dawgs does not split into the WHERE's
// top-level conditions, with PostgreSQL. dawgs v0.x casts such a property to
// boolean only when the operand beside it is already boolean-typed; next to
// another property, a null or a regular expression match it stays `->>`
// text, and PostgreSQL fails the statement (42804). v1.0 casts every one.
func TestTryCypherLegacyPropertyCastMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"BpUser", map[string]any{"name": "a", "enabled": true, "hasspn": false, "x": true}},
		{"BpUser", map[string]any{"name": "b", "enabled": false, "hasspn": true, "x": false}},
		{"BpUser", map[string]any{"name": "c"}},
		{"BpGroup", map[string]any{"name": "g", "x": true, "y": true}},
	})
	v1 := graphtest.TestDialect() == dialect.V1
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		// Served under both: the property is cast.
		{`MATCH (n:BpUser) WHERE n.enabled AND n.hasspn RETURN n`, true},
		{`MATCH (n:BpUser) WHERE n.enabled OR n.name = 'a' RETURN n`, true},
		{`MATCH (n:BpUser) WHERE n.name = 'a' OR n.enabled RETURN n`, true},
		{`MATCH (n:BpUser) WHERE n.enabled OR NOT n.hasspn RETURN n`, true},
		{`MATCH (n:BpUser) WHERE (n.enabled AND n.name = 'a') RETURN n`, true},
		{`MATCH (n:BpUser) WHERE n.enabled OR (n:BpGroup) RETURN n`, true},
		{`MATCH (n:BpUser) WHERE n.enabled AND n.hasspn OR n.x RETURN n`, v1},

		// Served under v1 only: dawgs v0.x leaves a property text.
		{`MATCH (n:BpUser) WHERE n.enabled OR n.hasspn RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.enabled OR n.hasspn OR n.x RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE NOT (n.enabled OR n.hasspn) RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.enabled = true AND (n.hasspn OR n.x) RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.enabled OR null RETURN n`, false},
		{`MATCH (n:BpUser) WHERE (n.enabled AND n.hasspn) RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.name = 'a' AND (n.enabled AND n.hasspn) RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.enabled OR n.name =~ 'a.*' RETURN n`, false},
		{`MATCH (n:BpUser) MATCH (m:BpGroup) WHERE n.enabled OR m.x RETURN n`, false},

		// `<>` types its partner only where dawgs rewrites a property
		// against a string literal.
		{`MATCH (n:BpUser) WHERE n.enabled OR n.name <> 'zz' RETURN n`, true},
		{`MATCH (n:BpUser) WHERE n.enabled OR n.hasspn <> n.x RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.hasspn <> n.x OR n.enabled RETURN n`, v1},
		{`MATCH (n:BpUser) WHERE n.enabled OR n.x <> null RETURN n`, false},

		// A WHERE that is an OR outside parentheses leaves dawgs v0.x's OR
		// depth raised, and a later WHERE's top-level AND stays whole.
		{`MATCH (n:BpUser) WHERE n.name = 'a' OR n.name = 'b' MATCH (m:BpGroup) WHERE m.x AND m.y RETURN n, m`, v1},
		{`MATCH (n:BpUser) WHERE NOT n.enabled OR n.name = 'a' MATCH (m:BpGroup) WHERE m.x AND m.y RETURN n, m`, v1},
		{`MATCH (n:BpUser) WHERE n.name = 'a' OR n.name = 'b' MATCH (m:BpGroup) WHERE m.name = 'g' AND m.x AND m.y RETURN n, m`, v1},
		{`MATCH (n:BpUser) WHERE n.name = 'a' OR n.name = 'b' MATCH (m:BpGroup) WHERE m.x AND m.name = 'g' RETURN n, m`, true},
		{`MATCH (n:BpUser) WHERE n.name = 'a' OR n.name = 'b' WITH n MATCH (m:BpGroup) WHERE m.x AND m.y RETURN n, m`, false},
		{`MATCH (n:BpGroup) WHERE n.name = 'g' OR n.name = 'h' OPTIONAL MATCH (n)-[:BpEdge]->(m:BpUser) WHERE m.enabled AND m.hasspn RETURN n, m`, false},
		// No leak: an OR in parentheses, or no OR.
		{`MATCH (n:BpUser) WHERE (n.name = 'a' OR n.name = 'b') MATCH (m:BpGroup) WHERE m.x AND m.y RETURN n, m`, true},
		{`MATCH (n:BpUser) WHERE n.name = 'a' AND n.enabled MATCH (m:BpGroup) WHERE m.x AND m.y RETURN n, m`, true},
	})
}
