// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import "testing"

// TestEdgeKindMatcherMatchesOracle compares a multi-kind matcher on a
// relationship with PostgreSQL. Every dawgs release lowers `r:A:B` to
// `e.kind_id = any(array[A, B])`; the engine read it as "all of", which no
// single-kind edge satisfies, so it served no rows for `r:A:B` and every
// row for its negation. A node matcher stays "all of".
func TestEdgeKindMatcherMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, twoEdgeKindFixture())
	for _, q := range []string{
		`MATCH (a)-[r]->(b) WHERE r:RM:RA RETURN a, b`,
		`MATCH (a)-[r]->(b) WHERE r:RA:RM RETURN a, b`,
		`MATCH (a)-[r]->(b) WHERE NOT r:RM:RA RETURN a, b`,
		`MATCH (a)-[r]->(b) WHERE (r:RM:RA) RETURN a, b`,
		`MATCH (a)-[r]->(b) WHERE r:RM RETURN a, b`,
		`MATCH (a)-[r]->(b) WHERE r:RM:RM RETURN a, b`,
		`MATCH (a:RU)-[r]->(b) WHERE r:RA:RM OR b.name = 'zz' RETURN a, b`,
		`MATCH (a:RU)-[r]->(b) WHERE NOT r:RA:RM OR b.name = 'g0' RETURN a, b`,
		`MATCH (a:RU) WHERE a:RU:RG RETURN a`,
		`MATCH (a) WHERE NOT a:RU:RG RETURN a`,
	} {
		g.assertServesOracle(t, q)
	}
}
