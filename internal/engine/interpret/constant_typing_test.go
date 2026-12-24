// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// dialectPlanCase is one query and whether each dialect's planner serves it.
type dialectPlanCase struct {
	query      string
	legacy, v1 bool
}

func assertDialectPlans(t *testing.T, cases []dialectPlanCase) {
	t.Helper()
	snap := testSnapshot(t, nil)
	for _, tc := range cases {
		for d, want := range map[dialect.Dialect]bool{dialect.Legacy: tc.legacy, dialect.V1: tc.v1} {
			if got := plansUnder(t, snap, d, tc.query); got != want {
				t.Errorf("%s: Plan ok = %v, want %v\nquery: %s", d, got, want, tc.query)
			}
		}
	}
}

// TestAliasLeftOfACallTakesTheCallsType pins which WITH constants are served
// to the left of a function call. dawgs cannot type a WITH alias, so it casts
// it, and a sign or arithmetic over aliases alone, to the type of the call:
// `(i0)::int = jsonb_array_length(...)::int`. PostgreSQL rounds a fraction
// there (1.5 is 2) and fails on a number outside the type.
func TestAliasLeftOfACallTakesTheCallsType(t *testing.T) {
	assertDialectPlans(t, []dialectPlanCase{
		// A fraction, which the cast rounds.
		{`WITH 1.5 AS k MATCH (n:User) WHERE k = size(n.l) RETURN n`, false, false},
		{`WITH 1.5 AS k MATCH (n:User) WHERE k <> size(n.l) RETURN n`, false, false},
		{`WITH 1.5 AS k MATCH (n:User) WHERE (k) = size(n.l) RETURN n`, false, false},
		{`WITH 0.5 AS k MATCH (n:User) WHERE -k >= size(n.l) RETURN n`, false, false},
		{`WITH 1.5 AS k, 2 AS j MATCH (n:User) WHERE k + j = size(n.l) RETURN n`, false, false},
		{`WITH 1.5 AS k MATCH (n:User) WHERE NOT k = size(n.l) RETURN n`, false, false},
		// v1.0 orders a bare alias as float8, and has no int8 coalesce().
		{`WITH 1.5 AS k MATCH (n:User) WHERE k < size(n.l) RETURN n`, false, true},
		{`WITH 1.5 AS k MATCH (n:User) WHERE k = coalesce(n.y, 1) RETURN n`, false, true},
		// Out of range for v0.x's int4 size(), within v1.0's int8.
		{`WITH 3000000000 AS k MATCH (n:User) WHERE k = size(n.l) RETURN n`, false, true},
		{`WITH 3000000000 AS k MATCH (n:User) WHERE k > size(n.l) RETURN n`, false, true},
		{`WITH 3000000000 AS k MATCH (n:User) WHERE k + size(n.l) > 5 RETURN n`, false, true},
		{`WITH 3000000000 AS k MATCH (n:User) WHERE k = coalesce(n.y, 1) RETURN n`, true, true},
		// Out of range for int8 as well.
		{`WITH 1e300 AS k MATCH (n:User) WHERE k = size(n.l) RETURN n`, false, false},
		{`WITH 1e300 AS k MATCH (n:User) WHERE k - size(n.l) > 5 RETURN n`, false, false},

		// Whole numbers in range, which the cast leaves alone.
		{`WITH 2 AS k MATCH (n:User) WHERE k = size(n.l) RETURN n`, true, true},
		{`WITH 2.0 AS k MATCH (n:User) WHERE k <> size(n.l) RETURN n`, true, true},
		{`WITH 2 AS k MATCH (n:User) WHERE -k < size(n.l) RETURN n`, true, true},
		{`WITH 2 AS k, 3 AS j MATCH (n:User) WHERE k * j >= size(n.l) RETURN n`, true, true},
		{`WITH 2 AS k MATCH (n:User) WHERE k + size(n.l) = 5 RETURN n`, true, true},
		{`MATCH (g:Group) WITH count(g) AS c MATCH (n:User) WHERE c = size(n.l) RETURN n`, true, true},
		// The alias right of the call, or beside no call, keeps its value.
		{`WITH 1.5 AS k MATCH (n:User) WHERE size(n.l) = k RETURN n`, true, true},
		{`WITH 1.5 AS k MATCH (n:User) WHERE size(n.l) > k RETURN n`, true, true},
		{`WITH 1.5 AS k MATCH (n:User) WHERE k = id(n) RETURN n`, true, true},
		{`WITH 1.5 AS k MATCH (n:User) WHERE k < size(n.l) + 1 RETURN n`, true, true},
	})
}

// TestConstantArithmeticThatFailsIsDeclined pins the plan-time evaluation of
// arithmetic over literals and WITH constants. PostgreSQL folds it while
// planning, so an "integer out of range" there fails the statement whatever
// the data, also when no row reaches the predicate.
func TestConstantArithmeticThatFailsIsDeclined(t *testing.T) {
	assertDialectPlans(t, []dialectPlanCase{
		{`MATCH (n:User) WHERE n.s = 'none' AND n.y < 90 * 24 * 60 * 60 * 1000 RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.s = 'none' AND n.y < datetime().epochmillis - 90 * 24 * 60 * 60 * 1000 RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.s = 'none' AND NOT 2147483647 + 1 > 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.s = 'none' AND 2147483647 + 1 + id(n) > 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.s = 'none' AND id(n) < 9223372036854775807 * 2 RETURN n`, false, false},
		{`MATCH (a:User)-[:MemberOf]->(b:Group) WHERE a.y < 365 * 86400 * 1000 RETURN a`, false, false},
		{`MATCH (n:User) RETURN n.y * (365 * 86400 * 1000.0) AS x`, false, false},
		{`WITH 2147483647 AS k MATCH (n:User) WHERE n.s = 'none' AND n.y < k + 1 RETURN n`, false, false},

		{`MATCH (n:User) WHERE n.y < 90 * 24 * 60 * 60 RETURN n`, true, true},
		{`MATCH (n:User) WHERE n.y < datetime().epochseconds - 90 * 86400 RETURN n`, true, true},
		{`MATCH (n:User) WHERE id(n) + 2147483647 + 1 > 1 RETURN n`, true, true},
		{`MATCH (n:User) WHERE 2147483648 * 2 > id(n) RETURN n`, true, true},
		{`WITH 90 AS days MATCH (n:User) WHERE n.y < datetime().epochseconds - days * 86400 RETURN n`, true, true},
		{`WITH 30 AS days, 86400 AS secs MATCH (n:User) WHERE n.y < datetime().epochseconds - days * secs RETURN n`, true, true},
	})
}

// TestIllTypedOperandsAreDeclined pins the operands PostgreSQL, or dawgs'
// translation for it, refuses by type alone. The evaluator meets them only
// when a row reaches the expression, and PostgreSQL's error does not wait for
// one, so the planner has to decline them.
func TestIllTypedOperandsAreDeclined(t *testing.T) {
	assertDialectPlans(t, []dialectPlanCase{
		// A text WITH constant in a numeric step: `text + integer`.
		{`WITH 'a' AS k MATCH (n:User) WHERE k + 1 = 2 RETURN n`, false, false},
		{`WITH 'a' AS k MATCH (n:User) WHERE k + k <> 0 RETURN n`, false, false},
		{`WITH 'a' AS k MATCH (n:User) WHERE id(n) * k = 4 RETURN n`, false, false},
		{`WITH '2' AS k MATCH (n:User) WHERE k - size(n.l) = 1 RETURN n`, false, false},
		{`WITH '2' AS k MATCH (n:User) WHERE k + datetime().epochseconds > 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.s STARTS WITH 'a' * 2 RETURN n`, false, false},
		// A concatenation is not a numeric step.
		{`WITH 'a' AS k MATCH (n:User) WHERE n.s = 'x' + k RETURN n`, true, true},
		{`WITH 'a' AS k MATCH (n:User) WHERE n.s CONTAINS k + 'x' RETURN n`, true, true},

		// v0.x orders a property by its partner's type, and arithmetic over
		// aliases alone has none: `(p ->> 'y') < i0 * i1` is `text < integer`.
		{`WITH 30 AS days, 86400 AS secs MATCH (n:User) WHERE n.y < days * secs RETURN n`, false, true},
		{`WITH 3 AS k MATCH (n:User) WHERE k + k > n.y RETURN n`, false, true},
		{`WITH 3 AS k MATCH (n:User) WHERE n.y < -k RETURN n`, false, true},
		{`WITH 3 AS k MATCH (n:User) WHERE n.y < k RETURN n`, false, true},
		{`WITH 3 AS k MATCH (n:User) WHERE n.y < k + k + 1 RETURN n`, true, true},
		{`WITH 3 AS k MATCH (n:User) WHERE n.y < k * 1 RETURN n`, true, true},

		// v0.x writes an empty list needle as `(array []::anyarray)::text`.
		{`MATCH (n:User) WHERE n.s CONTAINS [] RETURN n`, false, true},
		{`MATCH (n:User) WHERE n.s STARTS WITH [] RETURN n`, false, true},
		{`MATCH (n:User) WHERE NOT toLower(n.s) ENDS WITH ([]) RETURN n`, false, true},

		// A coalesce() of properties alone is text beside a partner that
		// lends it no type; v1.0 computes it with cypher_arithmetic, which is
		// not reproduced either.
		{`MATCH (n:User) WHERE coalesce(n.x, n.y) * coalesce(n.y, n.x) = 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE coalesce(n.x, n.y) - coalesce(n.y, n.x) = 1 RETURN n`, false, false},
		{`WITH 3 AS k MATCH (n:User) WHERE coalesce(n.x, n.y) * k = 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE -coalesce(n.x, n.y) = 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE -coalesce(n.x, 'a') < id(n) RETURN n`, false, false},
		{`MATCH (n:User) WHERE -coalesce(n.y, 1) = 5 RETURN n`, true, false},

		// An operator over nulls alone has no type to be chosen by.
		{`MATCH (n:User) WHERE -(null) <> 1 RETURN n`, false, false},
		{`MATCH (n:User) WHERE n.s CONTAINS null + null RETURN n`, false, false},
		{`MATCH (n:User) WHERE id(n) + null <> 1 RETURN n`, true, true},

		// A list next to text is an array: `text[] <> text`.
		{`MATCH (n:User) WHERE 'a' + ['a'] <> 'b' RETURN n`, false, false},
		{`MATCH (n:User) WHERE labels(n) + toLower(n.s) = 'b' RETURN n`, false, false},

		// v1.0's coalesce() is jsonb, which no element of a list is. Without
		// the parentheses its translator refuses the shape.
		{`MATCH (n:User) WHERE (coalesce(n.y, 1)) IN [1, 2] RETURN n`, true, false},
		{`MATCH (n:User) WHERE (coalesce(n.y, 1)) IN [] RETURN n`, true, true},

		// v0.x refers to the node of a bare id() needle by a name that is out
		// of scope once a second clause follows.
		{`MATCH (n:User) MATCH (m:Group) WHERE m.name CONTAINS id(n) RETURN m`, false, true},
		{`MATCH (n:User) MATCH (m:Group) WHERE m.name CONTAINS toLower(n.name) RETURN m`, true, true},
	})
}
