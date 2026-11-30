// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// plansUnder reports whether query plans under dialect d (a parse failure is
// a decline, as in production).
func plansUnder(t *testing.T, snap *snapshot.View, d dialect.Dialect, query string) bool {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil || rq == nil {
		return false
	}
	_, ok := Plan(rq, snap, d)
	return ok
}

// TestPathVariableDeclaredTwiceIsDeclined pins the decline of a path variable
// bound by two patterns. dawgs builds the path from the pattern that assigns
// it last and never joins the two, where binding both patterns' steps to one
// path symbol returned the first pattern's path, or both spliced into one
// when they share a node. Two DIFFERENT path names, and a node variable
// reused across patterns, stay served.
func TestPathVariableDeclaredTwiceIsDeclined(t *testing.T) {
	snap := testSnapshot(t, nil)
	cases := []struct {
		query string
		want  bool
	}{
		{`MATCH p = (a:User)-[:X]->(b), p = (c:Group)-[:X]->(d) RETURN p`, false},
		{`MATCH p = (a:User)-[:X]->(b), p = (b)-[:X]->(c) RETURN p`, false},
		{`MATCH p = (a:User)-[:X]->(b) MATCH p = (b)-[:X]->(c) RETURN p`, false},
		{`MATCH p = (a:User)-[:X]->(b) MATCH p = (c:Group)-[:X]->(d) RETURN p`, false},
		{`MATCH p = (a:User)-[:X*1..2]->(b) MATCH p = (c:Group)-[:Y]->(d) RETURN p`, false},
		{`MATCH p = (a:User)-[:Y]->(b) OPTIONAL MATCH p = (b)-[:X]->(c) RETURN a, p`, false},
		{`MATCH p = shortestPath((a:User)-[:X*1..]->(b:Group)) MATCH p = (b)-[:X]->(c) RETURN p`, false},
		// Must stay served.
		{`MATCH p = (a:User)-[:X]->(b), q = (b)-[:X]->(c) RETURN p, q`, true},
		{`MATCH p = (a:User)-[:X]->(b) MATCH q = (b)-[:X]->(c) RETURN p, q`, true},
		{`MATCH p = (a:User)-[:Y]->(b), q = (c:Group)-[:X]->(d) RETURN p, q`, true},
		{`MATCH (a:User)-[:X]->(b), (b)-[:X]->(c) RETURN a, c`, true},
		{`MATCH p = (a:User)-[:X]->(b) RETURN p`, true},
	}
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, tc := range cases {
			if got := plansUnder(t, snap, d, tc.query); got != tc.want {
				t.Errorf("%s: Plan ok = %v, want %v\nquery: %s", d, got, tc.want, tc.query)
			}
		}
	}
}
