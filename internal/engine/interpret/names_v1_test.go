// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"reflect"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestOrderByNamesV1 pins which ORDER BY names a dialect.V1 plan serves, and
// which of them it leaves to the translation to confirm: an alias that also
// names a binding (other than the binding itself), and a parenthesised alias.
// A lower-case reserved word, two items with one column name, a
// parenthesised name no alias carries and an alias over a carried COUNT
// decline. Under dialect.Legacy every shadowing, folded, parenthesised or
// reserved shape still declines, and no check is ever recorded.
func TestOrderByNamesV1(t *testing.T) {
	snap := buildExecSnapshot(t,
		map[snapshot.KindID]string{1: "U", 2: "G", 3: "M"},
		[]execNodeSpec{
			{id: 1, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "u1"}},
			{id: 2, kinds: []snapshot.KindID{2}, props: map[string]any{"name": "g1", "v": 5}},
		},
		[]execEdgeSpec{{id: 10, start: 1, end: 2, kind: 3}},
	)
	const chain = `MATCH (u:U)-[:M]->(g:G) `
	none := []OrderAliasCheck(nil)
	for _, tc := range []struct {
		query      string
		v1         bool
		checks     []OrderAliasCheck
		legacyPlan bool
	}{
		{`MATCH (g:G) RETURN g.v AS gv ORDER BY gv`, true, none, true},
		{`MATCH (g:G) RETURN g.v AS g ORDER BY g`, true, []OrderAliasCheck{{0, "g"}}, false},
		{`MATCH (g:G) RETURN id(g) AS n, g.v AS g ORDER BY n, g DESC`, true, []OrderAliasCheck{{1, "g"}}, false},
		{`MATCH (g:G) RETURN id(g) AS i ORDER BY (i)`, true, []OrderAliasCheck{{0, "i"}}, false},
		{`MATCH (g:G) RETURN g.v AS x, id(g) AS X ORDER BY X`, true, none, false},
		{`MATCH (g:G) RETURN id(g) AS Group ORDER BY Group`, true, none, false},
		{`MATCH (g:G) RETURN id(g) AS group ORDER BY group`, false, none, false},
		{`MATCH (g:G) RETURN g.v AS x, id(g) AS x ORDER BY x`, false, none, false},
		{`MATCH (g:G) RETURN g ORDER BY (g)`, false, none, false},
		{chain + `WITH g, count(u) AS c RETURN g, c ORDER BY c`, true, none, true},
		{chain + `WITH g, count(u) AS c RETURN g.v AS c ORDER BY c`, false, none, false},
		{chain + `RETURN count(u) AS u ORDER BY u`, true, []OrderAliasCheck{{0, "u"}}, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
			if err != nil {
				t.Fatalf("ParseCypher: %v", err)
			}
			q, ok := Plan(rq, snap, dialect.V1)
			if ok != tc.v1 {
				t.Fatalf("Plan(V1) ok = %v, want %v", ok, tc.v1)
			}
			if ok && !reflect.DeepEqual(q.OrderAliasesV1, tc.checks) {
				t.Fatalf("OrderAliasesV1 = %#v, want %#v", q.OrderAliasesV1, tc.checks)
			}
			legacy, ok := Plan(rq, snap, dialect.Legacy)
			if ok != tc.legacyPlan {
				t.Fatalf("Plan(Legacy) ok = %v, want %v", ok, tc.legacyPlan)
			}
			if ok && legacy.OrderAliasesV1 != nil {
				t.Fatalf("Plan(Legacy) recorded ORDER BY checks %#v", legacy.OrderAliasesV1)
			}
		})
	}
}
