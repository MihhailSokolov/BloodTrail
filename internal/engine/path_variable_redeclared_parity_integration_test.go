// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import "testing"

// twoEdgeKindFixture is a small membership graph with a second edge kind,
// shared by the parity tests of path names and edge kind matchers:
//
//	u0(RU) -RM-> g0(RG) -RM-> g1(RG)
//	u1(RU) -RM-> g0
//	u2(RU) -RA-> c0(RC)
//	u0 -RA-> c0
func twoEdgeKindFixture() pathParityFixture {
	return pathParityFixture{
		nodes: []pathParityNode{
			{name: "u0", kinds: []string{"RU"}},
			{name: "u1", kinds: []string{"RU"}},
			{name: "u2", kinds: []string{"RU"}},
			{name: "g0", kinds: []string{"RG"}},
			{name: "g1", kinds: []string{"RG"}},
			{name: "c0", kinds: []string{"RC"}},
		},
		edges: []pathParityEdge{
			{"u0", "g0", "RM"},
			{"u1", "g0", "RM"},
			{"g0", "g1", "RM"},
			{"u2", "c0", "RA"},
			{"u0", "c0", "RA"},
		},
	}
}

// TestPathVariableDeclaredTwiceMatchesOracle compares a path variable bound
// by two patterns -- comma-separated, in two MATCH clauses, and on the
// optional side of an OPTIONAL MATCH -- with PostgreSQL. dawgs builds the
// path from the last pattern that assigns it; the engine returned the first
// pattern's path, or both spliced into one when they shared a node. Two
// different path names over disjoint patterns stay served.
func TestPathVariableDeclaredTwiceMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, twoEdgeKindFixture())
	for _, q := range []string{
		`MATCH p = (a:RU)-[:RM]->(b), p = (c:RG)-[:RM]->(d) RETURN p`,
		`MATCH p = (a:RU)-[:RM]->(b) MATCH p = (c:RG)-[:RM]->(d) RETURN p`,
		`MATCH p = (a:RU)-[:RA]->(b) MATCH p = (c:RG)-[:RM]->(d) RETURN p`,
		`MATCH p = (c:RG)-[:RM]->(d) MATCH p = (a:RU)-[:RA]->(b) RETURN p`,
		`MATCH p = (c:RU)-[:RM]->(d), p = (a:RU {name: 'u2'})-[:RA]->(b) RETURN p`,
		`MATCH p = (a:RU {name: 'u2'})-[:RA]->(b), p = (c:RU)-[:RM]->(d) RETURN p`,
		`MATCH p = (a:RU)-[:RM*1..2]->(b), p = (c:RU {name: 'u2'})-[:RA]->(d) RETURN p`,
		`MATCH p = (c:RU {name: 'u2'})-[:RA]->(d) MATCH p = (a:RU)-[:RM*1..2]->(b) RETURN p`,
		`MATCH p = (a:RU)-[:RM]->(b), p = (b)-[:RM]->(c) RETURN p`,
		`MATCH p = (a:RU)-[:RM]->(b) MATCH p = (b)-[:RM]->(c) RETURN p`,
		`MATCH p = (a:RU)-[:RM]->(b), p = (b)-[:RM*1..2]->(c) RETURN p`,
		`MATCH p = (a:RU)-[:RA]->(b) OPTIONAL MATCH p = (b)-[:RM]->(c) RETURN a, p`,
		`MATCH p = (a:RU)-[:RM]->(b) OPTIONAL MATCH p = (a)-[:RA]->(c) RETURN a, p`,
		`MATCH p = (a:RU)-[:RM]->(b) OPTIONAL MATCH p = (a)-[:RA]->(c) RETURN a, b, p`,
	} {
		g.assertAlwaysDeclines(t, q)
		g.assertNeverWrong(t, q)
	}
	g.assertServesOracle(t, `MATCH p = (a:RU)-[:RA]->(b), q = (c:RG)-[:RM]->(d) RETURN p, q`)
	// Declined for other reasons today; held to the oracle if ever served.
	g.assertNeverWrong(t, `MATCH p = (a:RU)-[:RM]->(b), q = (b)-[:RM]->(c) RETURN p, q`)
	g.assertNeverWrong(t, `MATCH p = (a:RU)-[:RM]->(b) MATCH q = (b)-[:RM]->(c) RETURN p, q`)
}
