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
