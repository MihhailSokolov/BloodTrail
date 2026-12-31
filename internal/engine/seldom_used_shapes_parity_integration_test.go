// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import "testing"

// TestSeldomUsedShapesMatchOracle compares shapes that no other test ran, one
// group for each part of the interpreter only they reach. The nodes carry
// values that tell the rules apart: a missing property, a null, an empty text
// and an empty list, equal numbers written as an integer and a fraction, text
// with characters LIKE and regular expressions treat specially, self-loops and
// parallel edges.
func TestSeldomUsedShapesMatchOracle(t *testing.T) {
	g := seedPathParityGraph(t, pathParityFixture{
		nodes: []pathParityNode{
			{name: "u0", kinds: []string{"FA"}, props: map[string]any{"v": 1, "w": "7", "b": true, "c": true, "t": "a_b", "l": []any{"x", "y"}, "d": 5, "f": 1.5, "objectid": "S-1"}},
			{name: "u1", kinds: []string{"FA"}, props: map[string]any{"v": 2, "w": 7, "b": false, "t": "aXb", "l": []any{}, "d": 5, "f": 2, "objectid": "S-2"}},
			{name: "u2", kinds: []string{"FA"}, props: map[string]any{"v": 3, "w": nil, "b": true, "c": false, "t": "Ab%", "d": 6, "f": 0.5, "objectid": "S-3"}},
			{name: "u3", kinds: []string{"FA", "FC"}, props: map[string]any{"v": 1, "w": true, "b": nil, "t": "", "l": []any{"a_b"}, "d": 7, "objectid": "S-4"}},
			{name: "g0", kinds: []string{"FB"}, props: map[string]any{"v": 1, "w": []any{"x"}, "b": true, "c": true, "t": "x", "l": []any{"y"}, "d": 5, "f": 1.5, "objectid": "S-5"}},
			{name: "g1", kinds: []string{"FB"}, props: map[string]any{"v": 4, "w": "abc", "b": false, "t": "a_b", "d": -1, "f": -2.5, "objectid": "S-6"}},
			{name: "g2", kinds: []string{"FB", "FC"}, props: map[string]any{"v": 2, "w": map[string]any{"k": 1}, "t": "b", "l": nil, "d": 0, "objectid": "S-7"}},
			{name: "c0", kinds: []string{"FC"}, props: map[string]any{"v": 5, "w": 1.5, "b": true, "t": nil, "d": 100, "objectid": "S-8"}},
			{name: "c1", kinds: []string{"FC"}, props: map[string]any{"b": false, "c": true}},
			{name: "x0", kinds: []string{"FD"}, props: map[string]any{"v": 9, "w": "9", "d": 3, "t": "S-1"}},
		},
		edges: []pathParityEdge{
			{"u0", "g0", "E1"}, {"u1", "g0", "E1"}, {"u2", "g1", "E1"}, {"u3", "g1", "E1"},
			{"g0", "g1", "E1"}, {"g1", "g2", "E1"}, {"g2", "g0", "E1"},
			{"u0", "c0", "E2"}, {"u1", "c0", "E2"}, {"u2", "c1", "E2"}, {"g0", "c1", "E2"}, {"g1", "c0", "E2"},
			{"u0", "g0", "E2"}, {"c0", "u0", "E2"}, {"c1", "u3", "E2"},
			{"g0", "g0", "E3"}, {"u0", "u0", "E3"}, {"u0", "g0", "E3"}, {"g0", "u1", "E3"}, {"c0", "x0", "E3"},
		},
	})

	g.runTranslatedAnswerCases(t, []translatedAnswerCase{
		// What WITH carries: DISTINCT, constants and aggregates of aggregates.
		{`MATCH (n:FA)-[:E1]->(m) WITH DISTINCT n RETURN n`, true, true},
		{`MATCH (n:FA)-[]->(m) WITH DISTINCT n RETURN count(n)`, true, true},
		{`MATCH (n)-[r]->(m) WITH DISTINCT n, m RETURN n.name, m.name`, true, true},
		{`MATCH (n)-[r]->(m) WITH DISTINCT m MATCH (m)-[]->(o) RETURN m.name, o.name`, false, false},
		{`MATCH (n)-[r]->(m) WITH DISTINCT n, 'x' AS k RETURN n.name, k`, true, true},
		{`MATCH (n:FA) WITH n, 5 AS k WHERE n.d = k RETURN n`, false, false},
		{`MATCH (n:FA)-[]->(m) WITH DISTINCT n, 5 AS k MATCH (n)-[]->(o) WHERE o.d = k RETURN n.name, o.name`, false, false},
		{`MATCH (n:FA)-[]->(m) WITH n, 'a_b' AS k, count(m) AS c MATCH (n) WHERE n.t = k RETURN n.name, c`, false, false},
		{`MATCH (n:FA)-[]->(m) WITH n, 'S-1' AS k, count(m) AS c MATCH (o) WHERE o.objectid = k RETURN n.name, o.name, c`, false, false},
		{`MATCH (n:FA)-[]->(m) WITH 'S-1' AS k, count(m) AS c MATCH (o) WHERE o.objectid = k RETURN o.name, c`, false, false},
		{`MATCH (n:FA)-[]->(m) WITH DISTINCT 'S-1' AS k MATCH (o) WHERE o.objectid = k RETURN o.name`, false, false},
		{`MATCH (n:FA)-[r]->(m) WITH DISTINCT r RETURN count(r)`, true, true},
		{`MATCH (n:FA)-[r]->(m) WITH DISTINCT r, n RETURN n.name, type(r)`, false, true},
		{`MATCH (n:FA)-[]->(m) WITH n, count(m) AS c WITH DISTINCT c RETURN c`, false, false},
		{`MATCH (n:FA)-[]->(m) WITH n, count(m) AS c WITH count(c) AS k RETURN k`, false, false},
		{`MATCH (n)-[]->(m) WITH n, count(DISTINCT m) AS c WITH c, count(n) AS k RETURN c, k`, false, false},
		{`MATCH (n)-[r]->(m) WITH n, count(DISTINCT r) AS c RETURN n.name, c`, true, true},
		{`MATCH (n)-[r]->(m) WITH m, count(r) AS c RETURN m.name, c`, true, true},
		// XOR, and conditions beside a collected list.
		{`MATCH (s:FA) WITH COLLECT(s) AS ex MATCH (n) WHERE NOT n IN ex XOR n.d = 5 RETURN n`, false, false},
		{`MATCH (s:FA) WITH COLLECT(s) AS ex MATCH (n) WHERE NOT n IN ex XOR n.d = 5 XOR n.v = 1 RETURN n`, false, false},
		{`MATCH (s:FC) WITH COLLECT(s) AS ex MATCH (n) WHERE NOT n IN ex AND n:FA RETURN n`, true, true},
		{`MATCH (s:FC) WITH COLLECT(s) AS ex MATCH (n) WHERE NOT n IN ex OR n:FA RETURN n`, true, true},
		{`MATCH (s:FC) WITH COLLECT(s) AS ex MATCH (n) WHERE n IN ex OR n:FB RETURN n`, true, true},
		{`MATCH (s:FC) WITH COLLECT(s) AS ex MATCH (n:FA) WHERE NOT n IN ex AND n.b RETURN n`, true, true},
		{`MATCH (s:FC) WITH COLLECT(s) AS ex MATCH (n:FA) WHERE NOT n IN ex OR n.b RETURN n`, true, true},
		{`MATCH (s:FC) WITH COLLECT(s) AS ex MATCH (n:FA) WHERE (NOT n IN ex OR n.b = true) AND n.v = 1 RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.d = 5 XOR n.v = 1 RETURN n`, false, false},
		{`MATCH (n:FA) WHERE NOT (n.d = 5 XOR n.v = 1) RETURN n`, false, false},
		{`MATCH (n:FA) WHERE n.b = true XOR n.c = true RETURN n`, false, false},
		// Arithmetic over properties and constants.
		{`MATCH (n:FA) WHERE n.d - 1 = 4 RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.f - 0.5 = 1 RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.f - 0.5 > 0 RETURN n`, false, false},
		{`MATCH (n:FA) WHERE n.d = 6 - 1 RETURN n`, false, false},
		{`MATCH (n:FA) WHERE n.d = 6.5 - 1.5 RETURN n`, false, false},
		{`MATCH (n:FA) WHERE n.d - n.v > 3 RETURN n`, false, false},
		{`MATCH (n:FA) WHERE n.v > -1 RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.v > - 1.5 RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.d > 1.5 - 9 RETURN n`, false, false},
		{`MATCH (n:FA) RETURN n.d - 1`, false, false},
		{`MATCH (n:FA) RETURN n.d - 1.5`, false, true},
		{`MATCH (n:FA) RETURN 5 - 1.5`, false, false},
		// OPTIONAL MATCH whose WHERE narrows the node the MATCH bound.
		{`MATCH (u:FA) WHERE u.d = 5 OPTIONAL MATCH (u)-[:E1]->(g) WHERE u.t = 'a_b' RETURN u, g`, true, true},
		{`MATCH (u:FA) OPTIONAL MATCH (u)-[]->(g) WHERE u.t = 'a_b' RETURN u, g`, true, true},
		{`MATCH (u:FA) OPTIONAL MATCH (u)-[]->(g) WHERE u.objectid = 'S-1' RETURN u, g`, true, true},
		{`MATCH (u:FA) WHERE u.v = 1 OPTIONAL MATCH (u)-[]->(g) WHERE u.t CONTAINS 'a' AND g.d = 5 RETURN u, g`, true, true},
		{`MATCH (u:FA) OPTIONAL MATCH (u)-[]->(g) WHERE u.t STARTS WITH 'a' RETURN u.name, g.name`, false, false},
		{`MATCH (u:FA) OPTIONAL MATCH (g)-[]->(u) WHERE u.d = 5 RETURN u.name, g.name`, false, false},
		{`MATCH (u:FA) OPTIONAL MATCH (u)-[]->(g) WHERE id(u) = 1 RETURN u.name, g.name`, false, false},
		// String escapes, negated string conditions, joined text and lists.
		{`MATCH (n:FA) WHERE n.t <> 'a\bb' RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.t <> 'a\fb' RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.t <> 'a\rb' RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.t <> 'a' + '_b' RETURN n`, false, false},
		{`MATCH (n:FA) WHERE n.t = 'a' + '_b' RETURN n`, false, false},
		{`MATCH (n:FA) WHERE NOT n.t = 'a' + '_b' RETURN n`, false, false},
		{`MATCH (n:FA) WHERE NOT n.t CONTAINS '_' RETURN n`, true, true},
		{`MATCH (n:FA) WHERE NOT (n.t STARTS WITH 'a') RETURN n`, true, true},
		{`MATCH (n:FA) WHERE NOT (n.t ENDS WITH 'b' AND n.d = 5) RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.l <> ['x', 'y'] RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.l = ['x', 'y'] RETURN n`, true, true},
		{`MATCH (n:FA) WHERE n.l <> [] RETURN n`, true, true},
		// coalesce() and comparing two edges.
		{`MATCH (n:FA) WHERE coalesce(n.f, 2.5) > 1 RETURN n`, false, true},
		{`MATCH (n:FA) WHERE coalesce(n.f, 2.5) = 2.5 RETURN n`, true, true},
		{`MATCH (n:FA) WHERE coalesce(n.c, true) = true RETURN n`, true, true},
		{`MATCH (a)-[r]->(b), (c)-[s]->(d) WHERE r = s RETURN count(r)`, true, true},
		{`MATCH (a)-[r]->(b) MATCH (c)-[s]->(d) WHERE r <> s RETURN count(r)`, true, true},
		{`MATCH (a)-[r]->(b) MATCH (a)-[s]->(d) WHERE r = s RETURN a.name, d.name`, true, true},
		{`MATCH (a)-[r]->(b) MATCH (a)-[s]->(b) WHERE r <> s RETURN a.name, b.name`, true, true},
		// Regular expressions the engine takes a literal out of.
		{`MATCH (n) WHERE n.t =~ '(?i)A.B' RETURN n`, true, true},
		{`MATCH (n) WHERE n.t =~ 'a(_|X)b' RETURN n`, true, true},
		{`MATCH (n) WHERE n.t =~ '(a_b)?' RETURN n`, true, true},
		{`MATCH (n) WHERE n.t =~ 'a_b|aXb' RETURN n`, true, true},
		{`MATCH (n) WHERE n.t =~ '(a){1}_b' RETURN n`, true, true},
		{`MATCH (n) WHERE n.t =~ 'a\\_b' RETURN n`, false, false},
		{`MATCH (n) WHERE n.objectid =~ 'S-[12]' RETURN n`, true, true},
		{`MATCH (n) WHERE n.objectid =~ '(S)-(1|2)+$' RETURN n`, true, true},
	})
}
