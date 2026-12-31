// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// The shapes below are ones some dawgs release translates into SQL that
// PostgreSQL answers wrongly or refuses (translatesAsWritten, gate_answer.go).
// The engine may serve them only with PostgreSQL's rows, so a release that
// translates one right may have it served. Their neighbours, translated
// right, must be served.

// translatedAnswerCase is one query. legacy and v1 say whether the engine must
// serve it under that dialect: the vetted releases translate it right and the
// planner covers it.
type translatedAnswerCase struct {
	query      string
	legacy, v1 bool
}

func (g *pathParityGraph) runTranslatedAnswerCases(t *testing.T, cases []translatedAnswerCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			served := tc.legacy
			if graphtest.TestDialect() == dialect.V1 {
				served = tc.v1
			}
			if served {
				g.assertServesOracle(t, tc.query)
			} else {
				g.assertNeverWrong(t, tc.query)
			}
		})
	}
}

// TestSharedMiddleConditionMatchesOracle: a condition over two nodes that
// were bound before a variable-length step. Two users share the group g, and
// only u1 has its d:
//
//	u1(User, d=x) -MemberOf-> g(Group, d=x) -MemberOf-> h(Group, d=y)
//	u2(User, d=y) -MemberOf-> g             h -AdminTo-> c(Computer, d=x)
//
// dawgs filters the nodes the step starts from (g, which qualifies through
// u1) and can leave the joined rows unfiltered, so u2 comes back too.
func TestSharedMiddleConditionMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u1", kinds: []string{"User"}, props: map[string]any{"d": "x", "on": true}},
			{name: "u2", kinds: []string{"User"}, props: map[string]any{"d": "y", "on": false}},
			{name: "g", kinds: []string{"Group"}, props: map[string]any{"d": "x", "on": true}},
			{name: "h", kinds: []string{"Group"}, props: map[string]any{"d": "y", "on": true}},
			{name: "c", kinds: []string{"Computer"}, props: map[string]any{"d": "x"}},
		},
		edges: []pathParityEdge{
			{"u1", "g", "MemberOf"}, {"u2", "g", "MemberOf"}, {"g", "h", "MemberOf"}, {"h", "c", "AdminTo"},
		},
	})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		// Two ranges in a row: the condition on the first one's ends is only
		// a filter on the second one's starts.
		{`MATCH (u:User)-[:MemberOf*1..]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, false},
		{`MATCH (u:User)-[:MemberOf*1..2]->(m:Group)-[:MemberOf*1..2]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, false},
		{`MATCH (u)-[:MemberOf*0..]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u <> m RETURN u, m, h`, false, false},
		{`MATCH (u)-[:MemberOf*1..]->(m)-[:MemberOf|AdminTo*1..]->(h) WHERE u.d = m.d AND u.name <> h.name RETURN u, m, h`, false, false},
		// The condition belongs to the clause that opens with the range.
		{`MATCH (u:User)-[:MemberOf]->(m:Group) MATCH (m)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, true},
		{`MATCH (u:User)-[:MemberOf]->(m:Group) MATCH (m)-[:MemberOf*1..]->(h:Group) WHERE u.d <> m.d RETURN u, m, h`, false, true},
		{`MATCH (u:User)-[:MemberOf]->(m:Group) MATCH (m)-[:MemberOf*1..]->(h:Group) WHERE u.on = true RETURN u, m, h`, false, true},
		{`MATCH (u:User) MATCH (m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, true},
		{`MATCH (u:User) WITH u MATCH (m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, true},
		{`MATCH (a) WITH a MATCH (b)-[:MemberOf*0..2]->(c) WHERE b <> a RETURN count(b) AS n`, false, true},

		{`MATCH (u:User)-[:MemberOf]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, true, true},
		{`MATCH p = (u:User)-[:MemberOf]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN p`, true, true},
		{`MATCH (u:User)-[:MemberOf*1..1]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, true, true},
		{`MATCH (u:User)-[:MemberOf]->(m:Group) WHERE u.d = m.d MATCH (m)-[:MemberOf*1..]->(h:Group) RETURN u, m, h`, true, true},
		{`MATCH (u:User)-[:MemberOf]->(m:Group), (m)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, true, true},
		{`MATCH (u:User)-[:MemberOf*1..]->(m:Group), (m)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, true, true},
		{`MATCH (u:User)-[:MemberOf*1..]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.on = true AND m.on = true RETURN u, m, h`, true, true},
		{`MATCH (u:User)-[:MemberOf]->(m:Group) MATCH (m)-[:MemberOf*1..]->(h:Group) WHERE m.on = true RETURN u, m, h`, true, true},
		{`MATCH (u:User)-[:MemberOf*1..]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = h.d RETURN u, m, h`, true, true},
		{`MATCH (u:User) WITH collect(u) AS us MATCH (m:User)-[:MemberOf*1..]->(h:Group) WHERE m IN us RETURN m, h`, true, true},
	})
}

// TestBoundEndAfterFirstStepMatchesOracle: a variable-length step that is not
// its pattern's first and ends at a node bound before it. dawgs v0.x walks it
// from its start and never compares where it ends with the bound node. Its
// optimizer also reverses a pattern that opens with an unbounded range and
// whose far end the WHERE narrows, which moves a bound end to the front (and
// answers right) or a start bound in the same clause to the back.
func TestBoundEndAfterFirstStepMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u1", kinds: []string{"User"}, props: map[string]any{"on": true}},
			{name: "u2", kinds: []string{"User"}, props: map[string]any{"on": false}},
			{name: "g1", kinds: []string{"Group"}, props: map[string]any{"on": true}},
			{name: "g2", kinds: []string{"Group"}, props: map[string]any{"on": true}},
			{name: "g3", kinds: []string{"Group"}, props: map[string]any{"on": false}},
		},
		edges: []pathParityEdge{
			{"u1", "g1", "MemberOf"}, {"u2", "g1", "MemberOf"}, {"g1", "g2", "MemberOf"}, {"g2", "g3", "MemberOf"}, {"g3", "u1", "Owns"},
		},
	})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{`MATCH (a:Group) MATCH (x)-[:MemberOf]->()-[:MemberOf*1..3]->(a) RETURN x, a`, false, true},
		{`MATCH (a:Group) MATCH (x)-[:MemberOf]->()-[:MemberOf*1..3]->(a) RETURN x`, false, true},
		{`MATCH (a) MATCH ()-[:MemberOf*1..2]->()-[:MemberOf*1..3]->(a) WHERE a.on = true RETURN a`, false, true},
		{`MATCH (a:Group) WHERE a.on = true MATCH (x)-[:MemberOf*1..]->(y)-[:MemberOf*1..]->(a) RETURN x, y, a`, false, true},
		{`MATCH (a:Group) WITH a MATCH (x)-[:MemberOf]->()-[:MemberOf*1..3]->(a) RETURN x, a`, false, false},
		{`MATCH (a)-[:Owns]->(b)-[:MemberOf*1..]->(a) RETURN a, b`, false, false},
		{`MATCH (a:User), (a)-[:MemberOf*1..]->(b)-[:MemberOf*1..]->(c) WHERE c.on = true RETURN a, b, c`, false, true},

		{`MATCH (a:Group) MATCH (x)-[:MemberOf*1..]->(y)-[:MemberOf*1..]->(a) WHERE a.on = true RETURN x, y, a`, true, true},
		{`MATCH (a:User) MATCH (a)-[:MemberOf*1..]->(b)-[:MemberOf*1..]->(c) WHERE c.on = true RETURN a, b, c`, true, true},
		{`MATCH (a:Group) MATCH (x)-[:MemberOf*1..]->(a) RETURN x, a`, true, true},
		{`MATCH (a:Group) MATCH (x)-[:MemberOf*1..]->(y)-[:MemberOf]->(a) RETURN x, y, a`, true, true},
		{`MATCH (a:Group) MATCH (x)-[:MemberOf]->(y)-[:MemberOf*1..1]->(a) RETURN x, y, a`, false, true},
	})
}

// TestShortestPathConditionBesidePatternPredicateMatchesOracle: dawgs applies
// a shortest path's condition over both its ends after the search, unless a
// pattern predicate in the same WHERE is translated first and takes the
// condition into its own subquery, where a NOT turns it around. s1 -> t1
// qualifies on reachability alone: their d differ, and s1 has an X edge.
func TestShortestPathConditionBesidePatternPredicateMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "s1", kinds: []string{"User"}, props: map[string]any{"d": "x", "enabled": true}},
			{name: "t1", kinds: []string{"Group"}, props: map[string]any{"d": "y"}},
			{name: "s2", kinds: []string{"User"}, props: map[string]any{"d": "x", "enabled": true}},
			{name: "t2", kinds: []string{"Group"}, props: map[string]any{"d": "x"}},
		},
		edges: []pathParityEdge{{"s1", "t1", "E"}, {"s1", "t2", "X"}, {"s2", "t2", "E"}, {"s2", "t1", "E"}},
	})
	var cases []translatedAnswerCase
	for _, fn := range []string{"shortestPath", "allShortestPaths"} {
		for _, tc := range []translatedAnswerCase{
			{`s <> t AND NOT (s)-[:X]->()`, false, false},
			{`s <> t AND NOT (s)-[:X]->() AND s.d = t.d`, false, false},
			{`s <> t AND NOT (t)-[:E]->() AND s.d <> t.d`, false, false},
			{`NOT (s)-[:X]->() AND s.d = t.d`, false, false},

			{`s <> t AND s.d = t.d`, true, true},
			{`s <> t AND s.enabled = true`, true, true},
			// Where v0.x answers allShortestPaths with the shortest paths over
			// all pairs, a predicate declines
			// (TestAllShortestPathsPatternPredicateMatchesOracle).
			{`s <> t AND (t)<-[:X]-() AND s.d = t.d`, fn == "shortestPath", true},
			{`NOT (s)-[:X]->()`, fn == "shortestPath", true},
			{`s <> t AND (NOT (s)-[:X]->() OR s.d = t.d)`, fn == "shortestPath", true},
		} {
			tc.query = `MATCH ` + fn + `((s:User)-[:E*1..]->(t:Group)) WHERE ` + tc.query + ` RETURN s, t`
			cases = append(cases, tc)
		}
	}
	g.runTranslatedAnswerCases(t, cases)
}

// TestPathBesidePatternPredicateMatchesOracle: dawgs v1.0 loses the graph id
// while it translates a pattern predicate as a subquery, and then assembles
// the returned path from graph 0, which has no edges: PostgreSQL returns NULL
// for every path. A single undirected relationship between two bound nodes is
// tested without a subquery and keeps the id.
func TestPathBesidePatternPredicateMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{{name: "d1", kinds: []string{"Domain"}}, {name: "d2", kinds: []string{"Domain"}}, {name: "d3", kinds: []string{"Domain"}}},
		edges: []pathParityEdge{
			{"d1", "d2", "CrossForestTrust"}, {"d1", "d2", "SpoofSIDHistory"}, {"d2", "d3", "CrossForestTrust"}, {"d3", "d2", "AbuseTGTDelegation"},
		},
	})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{`MATCH p=(n:Domain)-[:CrossForestTrust]->(m:Domain) WHERE (n)-[:SpoofSIDHistory]->() RETURN p`, true, false},
		{`MATCH p=(n:Domain)-[:CrossForestTrust]->(m:Domain) WHERE NOT (m)-[:CrossForestTrust]->() RETURN p LIMIT 1000`, true, false},
		{`MATCH p=(n:Domain)-[:CrossForestTrust*1..]->(m:Domain) WHERE (n)-[:SpoofSIDHistory]->() RETURN p`, true, false},
		{`MATCH p=shortestPath((n:Domain)-[:CrossForestTrust*1..]->(m:Domain)) WHERE n <> m AND (n)-[:SpoofSIDHistory]->() RETURN p`, true, false},

		{`MATCH p=(n:Domain)-[:CrossForestTrust|SpoofSIDHistory|AbuseTGTDelegation]-(m:Domain) WHERE (n)-[:SpoofSIDHistory|AbuseTGTDelegation]-(m) RETURN p`, true, true},
		{`MATCH p=(n:Domain)-[:CrossForestTrust]->(m:Domain) RETURN p`, true, true},
		{`MATCH (n:Domain)-[:CrossForestTrust]->(m:Domain) WHERE (n)-[:SpoofSIDHistory]->() RETURN n, m`, true, true},
	})
}

// TestReturnedRelationshipBeforeRangeMatchesOracle: under dawgs v1.0 a range
// whose far end has a property condition is also walked from that end, and the
// check that it reuses no earlier relationship puts the relationship itself
// into an array of ids. PostgreSQL refuses that (42846) when the query
// returns the relationship; when it does not, only its id was kept.
func TestReturnedRelationshipBeforeRangeMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u1", kinds: []string{"User"}},
			{name: "g1", kinds: []string{"Group"}, props: map[string]any{"on": true}},
			{name: "g2", kinds: []string{"Group"}, props: map[string]any{"on": false}},
		},
		edges: []pathParityEdge{{"u1", "g1", "MemberOf"}, {"g1", "g2", "MemberOf"}},
	})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{`MATCH (a:User)-[r:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) WHERE c.on = false RETURN b, r`, true, false},
		{`MATCH (a:User)-[r:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) WHERE c.on = false RETURN type(r) AS t`, true, false},

		{`MATCH (a:User)-[r:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) RETURN b, r`, true, true},
		{`MATCH p = (a:User)-[:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) WHERE c.on = false RETURN p`, true, true},
		{`MATCH (a:User)-[r:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) WHERE c.on = false RETURN a, b`, true, true},
	})
}

// TestSelfLoopStepAfterAnotherBindingMatchesOracle: a fixed step from a new
// node to itself. dawgs joins the relationship on the node before it joins
// the node, which PostgreSQL refuses (42P01), unless the step opens the
// query; under v0.x a WITH further on is enough to do it.
func TestSelfLoopStepAfterAnotherBindingMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u1", kinds: []string{"User"}},
			{name: "g1", kinds: []string{"Group"}},
			{name: "g2", kinds: []string{"Group"}},
		},
		edges: []pathParityEdge{{"u1", "g1", "MemberOf"}, {"g1", "g1", "Owns"}, {"g1", "g2", "MemberOf"}, {"u1", "u1", "Owns"}},
	})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{`MATCH (a:User) MATCH (b)-[r:Owns]->(b) RETURN a, b`, false, false},
		{`MATCH (a:User), (b)-[r:Owns]->(b) RETURN a, b`, false, false},
		{`MATCH (a:User) MATCH (b)-[:Owns]->(b)-[:MemberOf]->(c) RETURN a, b, c`, false, false},
		{`MATCH (a:User) WITH a MATCH (b)-[:Owns]->(b) RETURN a, b`, false, false},
		{`MATCH (b)-[:Owns]->(b) WITH count(b) AS n RETURN n`, false, true},

		{`MATCH (b)-[r:Owns]->(b) RETURN b`, true, true},
		{`MATCH (b)-[:Owns]->(b)-[:MemberOf]->(c) RETURN b, c`, true, true},
		{`MATCH (a:User)-[:MemberOf]->(b)-[r:Owns]->(b) RETURN a, b`, true, true},
		{`MATCH (a:User) MATCH (a)-[r:Owns]->(a) RETURN a`, true, true},
	})
}

// TestShortestPathConditionBeforeOptionalMatchMatchesOracle: dawgs moves a
// shortest path's condition over both its ends into the OPTIONAL MATCH that
// follows, where it decides whether x is null and no longer drops the row.
func TestShortestPathConditionBeforeOptionalMatchMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "s1", kinds: []string{"User"}, props: map[string]any{"d": "x", "on": true}},
			{name: "s2", kinds: []string{"User"}, props: map[string]any{"d": "y", "on": false}},
			{name: "t1", kinds: []string{"Group"}, props: map[string]any{"d": "x"}},
			{name: "c1", kinds: []string{"Computer"}},
		},
		// s1 and s2 reach themselves over F.
		edges: []pathParityEdge{{"s1", "t1", "E"}, {"s2", "t1", "E"}, {"t1", "c1", "AdminTo"}, {"s1", "s2", "F"}, {"s2", "s1", "F"}},
	})
	var cases []translatedAnswerCase
	for _, fn := range []string{"shortestPath", "allShortestPaths"} {
		match := `MATCH ` + fn + `((s:User)-[:E*1..]->(t:Group)) `
		cases = append(cases,
			translatedAnswerCase{match + `WHERE s.d = t.d OPTIONAL MATCH (t)-[:AdminTo]->(x) RETURN s, x`, false, false},
			translatedAnswerCase{match + `WHERE (s.d = 'x' OR t.d = 'z') OPTIONAL MATCH (t)-[:AdminTo]->(x) RETURN s, x`, false, false},
			translatedAnswerCase{match + `WHERE s <> t AND s.d <> t.d OPTIONAL MATCH (t)-[:AdminTo]->(x) RETURN s, x`, false, false},
			translatedAnswerCase{`MATCH ` + fn + `((s)-[:F*1..]->(t:User)) WHERE s <> t OPTIONAL MATCH (t)-[:AdminTo]->(x) RETURN s, t, x`, false, false},

			translatedAnswerCase{match + `WHERE s.on = true OPTIONAL MATCH (t)-[:AdminTo]->(x) RETURN s, x`, true, true},
			translatedAnswerCase{match + `WHERE s.d = t.d RETURN s, t`, true, true},
		)
	}
	g.runTranslatedAnswerCases(t, cases)
}

// TestAllShortestPathsPatternPredicateMatchesOracle: dawgs v0.x mostly
// answers allShortestPaths with the shortest paths over all pairs, and
// applies a pattern predicate on an end to them afterwards. near reaches t in
// one hop and has no X edge; far does in two and has one, so asking for ends
// with an X edge returns nothing there, and far under v1.0, which resolves
// each pair at its own length, and for shortestPath, which does so everywhere.
func TestAllShortestPathsPatternPredicateMatchesOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "near", kinds: []string{"User"}},
			{name: "far", kinds: []string{"User"}, props: map[string]any{"on": true}},
			{name: "t", kinds: []string{"Group"}},
			{name: "o", kinds: []string{"Computer"}},
		},
		edges: []pathParityEdge{{"near", "t", "E"}, {"far", "near", "E"}, {"far", "o", "X"}, {"t", "o", "Y"}},
	})
	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		{`MATCH allShortestPaths((s)-[:E*1..]->(t:Group)) WHERE (s)-[:X]->() AND s <> t RETURN s, t`, false, true},
		{`MATCH allShortestPaths((s:User)-[:E*1..]->(t:Group)) WHERE (s)-[:X]->() AND s <> t RETURN s, t`, false, true},
		{`MATCH p = allShortestPaths((s:User)-[:E*1..]->(t:Group)) WHERE (s)-[:X]->(:Computer) AND s <> t RETURN p`, false, false},
		{`MATCH allShortestPaths((s:User)-[:E*1..]->(t:Group)) WHERE (s)-[:X]->() RETURN s, t`, false, true},
		{`MATCH allShortestPaths((s:User)-[:E*1..]->(t:Group)) WHERE (t)-[:Y]->() AND s <> t RETURN s, t`, false, true},

		{`MATCH shortestPath((s:User)-[:E*1..]->(t:Group)) WHERE (s)-[:X]->() AND s <> t RETURN s, t`, true, true},
		{`MATCH allShortestPaths((s:User)-[:E*1..]->(t:Group)) WHERE s.on = true AND s <> t RETURN s, t`, true, true},
	})
}

// TestWideTargetListsMatchOracle: PostgreSQL refuses a SELECT list of more
// than 1,664 entries, and counts the GROUP BY and ORDER BY expressions that
// are not in the list along with it. It does so in a WITH as in a RETURN, and
// whether or not a later clause reads the columns.
func TestWideTargetListsMatchOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u1", kinds: []string{"User"}, props: map[string]any{"v": 1}},
			{name: "u2", kinds: []string{"User"}, props: map[string]any{"v": 2}},
			{name: "g", kinds: []string{"Group"}},
		},
		edges: []pathParityEdge{{"u1", "g", "MemberOf"}, {"u2", "g", "MemberOf"}},
	})
	for name, query := range wideTargetListQueries(1700) {
		t.Run(name+" too wide", func(t *testing.T) {
			if _, err := g.oracleRows(t, query); err == nil {
				t.Fatal("PostgreSQL answers it; the fixture no longer shows this case")
			}
			g.assertNeverWrong(t, query)
		})
	}
	narrow := wideTargetListQueries(50)
	for _, name := range []string{"RETURN", "WITH"} {
		t.Run(name, func(t *testing.T) { g.assertServesOracle(t, narrow[name]) })
	}
}
