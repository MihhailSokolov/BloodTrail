// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// TestPredicatePositionNeedsBooleanType pins which value-shaped terms may
// stand where a condition goes. PostgreSQL requires a boolean there and
// rejects anything else while it analyses the statement (42804), whatever
// the data. dawgs gives boolean type only to a plain property, which it casts
// (`(p ->> 'enabled')::bool`), a boolean or null literal, and a boolean
// coalesce(); a parenthesised property stays `->>` text. The evaluator
// answered every one of these with the value's truthiness -- or with no rows
// when no candidate reached evaluation.
func TestPredicatePositionNeedsBooleanType(t *testing.T) {
	snap := testSnapshot(t, nil)
	cases := []struct {
		query string
		want  bool
	}{
		// Served: boolean in dawgs' SQL.
		{`MATCH (n:User) WHERE n.enabled RETURN n`, true},
		{`MATCH (n:User) WHERE NOT n.enabled RETURN n`, true},
		{`MATCH (n:User) WHERE n.enabled AND n.name = 'a' RETURN n`, true},
		{`MATCH (n:User) WHERE (n.enabled AND n.name = 'a') RETURN n`, true},
		{`MATCH (n:User) WHERE n.name = 'a' OR NOT n.enabled RETURN n`, true},
		{`MATCH (n:User) WHERE true RETURN n`, true},
		{`MATCH (n:User) WHERE (true) RETURN n`, true},
		{`MATCH (n:User) WHERE null RETURN n`, true},
		{`MATCH (n:User) WHERE NOT false RETURN n`, true},
		{`MATCH (n:User) WHERE coalesce(n.enabled, false) RETURN n`, true},
		{`MATCH (n:User) WHERE (coalesce(n.enabled, false)) RETURN n`, true},
		{`MATCH (n:User) WHERE NOT coalesce(n.enabled, false) RETURN n`, true},
		{`MATCH (n:User) WHERE (n:User) RETURN n`, true},
		{`MATCH (n:User) OPTIONAL MATCH (n)-[:X]->(m:Group) WHERE m.enabled RETURN n, m`, true},

		// Declined: not boolean in dawgs' SQL.
		{`MATCH (n:User) WHERE (n.enabled) RETURN n`, false},
		{`MATCH (n:User) WHERE ((n.enabled)) RETURN n`, false},
		{`MATCH (n:User) WHERE NOT (n.enabled) RETURN n`, false},
		{`MATCH (n:User) WHERE (n.enabled) AND n.name = 'a' RETURN n`, false},
		{`MATCH (n:User) WHERE n.enabled AND (n.x) RETURN n`, false},
		{`MATCH (n:User) WHERE (n).enabled RETURN n`, false},
		{`MATCH (n:User) WHERE 1 RETURN n`, false},
		{`MATCH (n:User) WHERE 1 AND n.name = 'zz' RETURN n`, false},
		{`MATCH (n:User) WHERE -1 RETURN n`, false},
		{`MATCH (n:User) WHERE 'a' RETURN n`, false},
		{`MATCH (n:User) WHERE [1] RETURN n`, false},
		{`MATCH (n:User) WHERE n RETURN n`, false},
		{`MATCH (n:User) WHERE id(n) RETURN n`, false},
		{`MATCH (n:User) WHERE size(n.tags) RETURN n`, false},
		{`MATCH (n:User) WHERE toLower(n.name) RETURN n`, false},
		{`MATCH (n:User) WHERE labels(n) RETURN n`, false},
		{`MATCH (n:User) WHERE split(n.name, ',') RETURN n`, false},
		{`MATCH (n:User) WHERE n.x + 1 RETURN n`, false},
		{`MATCH (n:User) WHERE coalesce(n.x, 1) RETURN n`, false},
		{`MATCH (n:User) WHERE coalesce(n.x, 'a') RETURN n`, false},
		{`MATCH (n:User) WHERE coalesce(n.enabled, n.x) RETURN n`, false},
		{`MATCH (n:User) WHERE datetime().epochseconds RETURN n`, false},
		{`MATCH (n:User)-[r:X]->(m) WHERE type(r) RETURN n`, false},
		{`MATCH (n:User) OPTIONAL MATCH (n)-[:X]->(m:Group) WHERE (m.enabled) RETURN n, m`, false},
		{`WITH 1 AS one MATCH (n:User) WHERE one RETURN n`, false},
	}
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, tc := range cases {
			if got := plansUnder(t, snap, d, tc.query); got != tc.want {
				t.Errorf("%s: Plan ok = %v, want %v\nquery: %s", d, got, tc.want, tc.query)
			}
		}
	}
}

// TestTextFunctionArgumentsNeedTextType pins the plan-time typing of
// toLower(), toUpper() and split(): dawgs calls lower()/upper() and
// string_to_array(text, text), which PostgreSQL has for text only, and over
// a number, boolean, node or array it fails the statement while analysing
// it (42883), whatever the data. The evaluator errored only when a row
// reached the call, so over no candidates it answered no rows.
func TestTextFunctionArgumentsNeedTextType(t *testing.T) {
	snap := testSnapshot(t, nil)
	cases := []struct {
		query string
		want  bool
	}{
		// Served: a text argument.
		{`MATCH (n:User) RETURN toLower(n.name) AS x`, true},
		{`MATCH (n:User) RETURN toUpper(n.name) AS x`, true},
		{`MATCH (n:User) RETURN toLower((n.name)) AS x`, true},
		{`MATCH (n:User) RETURN toLower(toUpper(n.name)) AS x`, true},
		{`MATCH (n:User) RETURN toLower(coalesce(n.a, 'z')) AS x`, true},
		{`MATCH (n:User) RETURN toLower(coalesce(n.a, n.b)) AS x`, true},
		{`MATCH (n:User) RETURN toLower(null) AS x`, true},
		{`MATCH (n:User) RETURN toLower('ABC') AS x`, true},
		{`MATCH (n:User)-[r:X]->(m) RETURN toLower(type(r)) AS x`, true},
		{`MATCH (n:User) WHERE toLower(n.name) = 'a' RETURN n`, true},
		{`MATCH (n:User) RETURN split(n.name, ',') AS x`, true},
		{`MATCH (n:User) RETURN split(n.name, n.sep) AS x`, true},
		{`MATCH (n:User) RETURN split(toLower(n.name), ',') AS x`, true},

		// Declined: not text.
		{`MATCH (n:User) RETURN toLower(1) AS x`, false},
		{`MATCH (n:User) RETURN toLower(1.5) AS x`, false},
		{`MATCH (n:User) RETURN toUpper(true) AS x`, false},
		{`MATCH (n:User) RETURN toLower(n) AS x`, false},
		{`MATCH (n:User) RETURN toLower(id(n)) AS x`, false},
		{`MATCH (n:User) RETURN toLower(size(n.tags)) AS x`, false},
		{`MATCH (n:User) RETURN toLower(labels(n)) AS x`, false},
		{`MATCH (n:User) RETURN toLower(['a']) AS x`, false},
		{`MATCH (n:User) RETURN toLower(coalesce(n.a, 1)) AS x`, false},
		{`MATCH (n:User) WHERE n.name = 'zz' AND toLower(id(n)) = 'a' RETURN n`, false},
		{`MATCH (n:User) WHERE n.name = 'zz' AND toUpper(true) = 'A' RETURN n`, false},
		{`MATCH (n:User) WITH n, count(n) AS c RETURN toLower(c) AS x`, false},
		{`MATCH (n:User) RETURN split(n, ',') AS x`, false},
		{`MATCH (n:User) RETURN split(1, ',') AS x`, false},
		{`MATCH (n:User) RETURN split(n.name, 1) AS x`, false},
		{`MATCH (n:User) RETURN split(n.name, id(n)) AS x`, false},
	}
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, tc := range cases {
			if got := plansUnder(t, snap, d, tc.query); got != tc.want {
				t.Errorf("%s: Plan ok = %v, want %v\nquery: %s", d, got, tc.want, tc.query)
			}
		}
	}
}

// TestLegacyPropertyCastsInsideAndOr pins where dawgs v0.x casts a plain
// property that stands as a condition (legacyPropertiesCast): as a whole
// top-level condition, under NOT, or beside an operand that is already
// boolean-typed in an AND or OR it keeps whole, pairing an N-operand chain
// from the right. Anywhere else the property stays `->>` text and
// PostgreSQL refuses the statement, so the Legacy planner declines; v1.0
// casts every one, and V1 serves them all.
func TestLegacyPropertyCastsInsideAndOr(t *testing.T) {
	snap := testSnapshot(t, nil)
	cases := []struct {
		query      string
		legacy, v1 bool
	}{
		{`MATCH (n:User) WHERE n.a RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a AND n.b AND n.c RETURN n`, true, true},
		{`MATCH (n:User) WHERE NOT n.a AND n.b RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.name = 'x' RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.name = 'x' OR n.a RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR (n.name = 'x') RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR NOT n.b RETURN n`, true, true},
		{`MATCH (n:User) WHERE NOT n.a OR n.b RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR NOT n.name =~ 'x' RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR true RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n:Group RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR coalesce(n.b, false) RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.v < 5 RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.name STARTS WITH 'x' RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.x IS NULL RETURN n`, true, true},
		{`MATCH (n:User) WHERE (n.a AND n.name = 'x') RETURN n`, true, true},
		{`MATCH (n:User) WHERE NOT (n.a AND n.name = 'x') RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.x OR (n.a AND n.name = 'x') RETURN n`, true, true},
		{`MATCH (n:User) WHERE (n.a AND n.name = 'x') OR n.x RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.x OR (n.a OR n.name = 'x') RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a AND NOT n.b OR n.x RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.name = 'x' OR n.a OR n.v = 1 RETURN n`, true, true},

		{`MATCH (n:User) WHERE n.a OR n.b RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a OR n.b OR n.c RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.name = 'x' OR n.a OR n.b RETURN n`, false, true},
		{`MATCH (n:User) WHERE NOT (n.a OR n.b) RETURN n`, false, true},
		{`MATCH (n:User) WHERE (n.a AND n.b) RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.name = 'x' AND (n.a AND n.b) RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 AND (n.a OR n.b) RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a AND n.b OR n.x RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.x OR (n.a OR n.b) RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a OR null RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 OR null RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a OR n.name =~ 'x' RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a OR (n)-[:X]->() RETURN n`, false, true},
		{`MATCH (n:User) MATCH (m:Group) WHERE n.a OR m.b RETURN n`, false, true},
		{`MATCH (n:User) OPTIONAL MATCH (n)-[:X]->(m:Group) WHERE m.a OR m.b RETURN n, m`, false, true},

		// `<>`: boolean to dawgs only where it rewrites a property against
		// a string literal into an OR.
		{`MATCH (n:User) WHERE n.a OR n.name <> 'x' RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR 'x' <> n.name RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.v <> n.w RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.v <> n.w OR n.a RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a OR n.x <> null RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.a OR (n.name) <> 'x' RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.a OR n.v <= 5 RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.v >= 5 RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.v IN [1, 2] RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.name ENDS WITH 'x' RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.x IS NOT NULL RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.a OR n.name =~ 'x' OR n.v = 1 RETURN n`, true, true},

		// A WHERE whose whole condition is an OR outside parentheses leaves
		// dawgs v0.x's OR depth raised, and it then keeps every later
		// top-level AND whole, as a chain.
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 MATCH (m:Group) WHERE m.a AND m.b RETURN n, m`, false, true},
		{`MATCH (n:User) WHERE NOT n.a OR n.v = 1 MATCH (m:Group) WHERE m.a AND m.b RETURN n, m`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 MATCH (m:Group) WHERE m.v = 1 AND m.a AND m.b RETURN n, m`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 MATCH (m:Group) WHERE m.a AND m.b AND m.c RETURN n, m`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 MATCH (m:Group) WHERE m.a AND m.v = 1 RETURN n, m`, true, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 MATCH (m:Group) WHERE m.a RETURN n, m`, true, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 OPTIONAL MATCH (n)-[:X]->(m:Group) WHERE m.a AND m.b RETURN n, m`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 WITH n MATCH (m:Group) WHERE m.a AND m.b RETURN n, m`, false, true},
		{`MATCH (n:User) WHERE n.v = 1 OR n.w = 2 MATCH (m:Group) WHERE m.a AND m.b MATCH (k:Computer) WHERE k.c AND k.d RETURN n`, false, true},
		// No leak: the OR in parentheses, or no OR at all.
		{`MATCH (n:User) WHERE (n.v = 1 OR n.w = 2) MATCH (m:Group) WHERE m.a AND m.b RETURN n, m`, true, true},
		{`MATCH (n:User) WHERE n.v = 1 AND n.w = 2 MATCH (m:Group) WHERE m.a AND m.b RETURN n, m`, true, true},
		{`MATCH (n:User) MATCH (m:Group) WHERE m.a AND m.b MATCH (k:Computer) WHERE k.v = 1 OR k.w = 2 RETURN n`, true, true},
	}
	for _, tc := range cases {
		if got := plansUnder(t, snap, dialect.Legacy, tc.query); got != tc.legacy {
			t.Errorf("legacy: Plan ok = %v, want %v\nquery: %s", got, tc.legacy, tc.query)
		}
		if got := plansUnder(t, snap, dialect.V1, tc.query); got != tc.v1 {
			t.Errorf("v1: Plan ok = %v, want %v\nquery: %s", got, tc.v1, tc.query)
		}
	}
}
