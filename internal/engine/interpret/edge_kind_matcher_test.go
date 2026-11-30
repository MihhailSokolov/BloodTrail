// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestEdgeKindMatcherIsAnyOf pins `r:A:B` on a relationship as "either
// kind": every dawgs release lowers it to `e.kind_id = any(array[A, B])`.
// Read as "all of", it matched nothing and its negation everything. A node
// matcher stays "all of" (`kind_ids @> array[A, B]`).
func TestEdgeKindMatcherIsAnyOf(t *testing.T) {
	const (
		kU  snapshot.KindID = 1
		kG  snapshot.KindID = 2
		kRM snapshot.KindID = 3
		kRA snapshot.KindID = 4
		kRX snapshot.KindID = 5
	)
	snap := buildExecSnapshot(t,
		map[snapshot.KindID]string{kU: "U", kG: "G", kRM: "RM", kRA: "RA", kRX: "RX"},
		[]execNodeSpec{
			{1, []snapshot.KindID{kU}, map[string]any{"name": "u"}},
			{2, []snapshot.KindID{kU, kG}, map[string]any{"name": "ug"}},
			{3, []snapshot.KindID{kG}, map[string]any{"name": "g"}},
		},
		[]execEdgeSpec{
			{101, 1, 3, kRM},
			{102, 1, 2, kRA},
			{103, 2, 3, kRX},
		})

	names := func(rs *ResultSet) string {
		var out []string
		for _, row := range rs.Rows {
			var cols []string
			for _, v := range row {
				s, _ := v.Scalar.(string)
				cols = append(cols, s)
			}
			out = append(out, strings.Join(cols, ">"))
		}
		sort.Strings(out)
		return strings.Join(out, " ")
	}
	cases := []struct{ query, want string }{
		{`MATCH (a)-[r]->(b) WHERE r:RM:RA RETURN a.name, b.name`, "u>g u>ug"},
		{`MATCH (a)-[r]->(b) WHERE r:RA:RM RETURN a.name, b.name`, "u>g u>ug"},
		{`MATCH (a)-[r]->(b) WHERE NOT r:RM:RA RETURN a.name, b.name`, "ug>g"},
		{`MATCH (a)-[r]->(b) WHERE (r:RM:RA) RETURN a.name, b.name`, "u>g u>ug"},
		{`MATCH (a)-[r]->(b) WHERE r:RM:RA OR b.name = 'zz' RETURN a.name, b.name`, "u>g u>ug"},
		{`MATCH (a)-[r]->(b) WHERE r:RM:RM RETURN a.name, b.name`, "u>g"},
		{`MATCH (a)-[r]->(b) WHERE r:RM RETURN a.name, b.name`, "u>g"},
		// Nodes: all of.
		{`MATCH (a) WHERE a:U:G RETURN a.name`, "ug"},
		{`MATCH (a) WHERE NOT a:U:G RETURN a.name`, "g u"},
	}
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, tc := range cases {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
			if err != nil {
				t.Fatalf("parse %s: %v", tc.query, err)
			}
			q, ok := Plan(rq, snap, d)
			if !ok {
				t.Fatalf("%s: Plan declined %s", d, tc.query)
			}
			rs, err := Execute(&Env{Dialect: d, Snap: snap}, q, generousBudget)
			if err != nil {
				t.Fatalf("%s: Execute(%s): %v", d, tc.query, err)
			}
			if got := names(rs); got != tc.want {
				t.Errorf("%s: %s = %q, want %q", d, tc.query, got, tc.want)
			}
		}
	}
}
