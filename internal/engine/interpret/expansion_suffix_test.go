// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"fmt"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// endpointSuffixSnapshot is a small graph carrying every kind the queries
// below name, so a decline comes from the rule under test and not from an
// unknown label.
func endpointSuffixSnapshot(t *testing.T) *snapshot.View {
	t.Helper()
	kinds := map[snapshot.KindID]string{
		1: "User", 2: "Group", 3: "ExpansionRoot", 4: "ExpansionNode", 5: "SuffixHead",
		10: "MemberOf", 11: "R", 12: "T", 13: "U", 14: "Expand", 15: "EnterSuffix",
	}
	nodes := []execNodeSpec{
		{1, []snapshot.KindID{1}, map[string]any{"v": 1}},
		{2, []snapshot.KindID{1, 2}, map[string]any{"v": 2}},
		{3, []snapshot.KindID{2}, map[string]any{"v": 99}},
		{4, []snapshot.KindID{3}, map[string]any{"name": "root"}},
		{5, []snapshot.KindID{4}, map[string]any{"name": "bound"}},
		{6, []snapshot.KindID{5}, map[string]any{"name": "head"}},
	}
	edges := []execEdgeSpec{
		{100, 1, 2, 10}, {101, 2, 3, 10},
		{102, 1, 2, 11}, {103, 2, 3, 11}, {104, 3, 1, 12}, {105, 1, 2, 13},
		{106, 4, 5, 14}, {107, 5, 6, 15},
	}
	return buildExecSnapshot(t, kinds, nodes, edges)
}

// TestPlanDeclinesExpansionSuffixShapes pins the variable-length shapes the
// running dawgs translates wrongly or cannot run, which the engine (answering
// as Cypher does) declines, and their neighbours that stay planned:
//
//   - a WHERE conjunct over two of a variable-length step's root,
//     relationship and terminal, where a fixed step follows the expansion in
//     the same pattern: dawgs v0.x drops it (DAWGS-028), v1.0 keeps it.
//     dawgs splits only the top-level AND, not one in parentheses; a conjunct
//     that also names a node of a later step is placed after that step and
//     kept. The steps count in the order dawgs walks them, which can be the
//     reverse of the written one. Declined under dialect.Legacy only;
//   - `MATCH (s:A) MATCH (s:B)-[*]->(t) WITH s, count(t) ... ORDER BY ...
//     LIMIT`, or the same with t written as s: v0.x's aggregate-count
//     lowering keeps only the first MATCH's filter (DAWGS-030). Declined
//     under dialect.Legacy only;
//   - a variable-length step whose root and terminal are both already bound,
//     followed by a fixed suffix: dawgs references the earlier CTE inside
//     the recursive one (42P01). Declined under both dialects, except under
//     dialect.V1 for a suffix of three or more fixed steps the query uses
//     elsewhere, which dawgs v1.0 lowers without the failing filter. With a
//     fresh root dawgs starts from the terminal and answers.
func TestPlanDeclinesExpansionSuffixShapes(t *testing.T) {
	snap := endpointSuffixSnapshot(t)
	const suffix = `MATCH (s)-[:R*1..2]->(g)-[:T]->(d) `
	const count = ` RETURN count(*) AS c`
	const bothBound = `MATCH (root:ExpansionRoot), (boundary:ExpansionNode) MATCH `

	// v1 marks the shapes the planner serves under dialect.V1.
	legacyOnly := []struct {
		query string
		v1    bool
	}{
		{suffix + `WHERE s.v = 99 OR g.v = 99` + count, true},
		{suffix + `WHERE s = g` + count, true},
		{suffix + `WHERE s.v = g.v` + count, true},
		{suffix + `WHERE NOT (s.v = 99 OR g.v = 99)` + count, true},
		{suffix + `WHERE (s.v = 99 OR g.v = 99) AND s.v = 1` + count, true},
		{suffix + `WHERE (s.v = 99 AND g.v = 99)` + count, true},
		{suffix + `WHERE s.v = 99 AND (s.v = 1 OR g.v = 2)` + count, true},
		{`MATCH (s)-[:R*0..2]->(g)-[:T]->(d) WHERE s.v = 99 OR g.v = 99` + count, true},
		{`MATCH (s)-[:R*1..2]->(g)-[:T]->(d)-[:U]->(e) WHERE s.v = 99 OR g.v = 99` + count, true},
		{`MATCH (p)-[:R]->(s)-[:R*1..2]->(g)-[:T]->(d) WHERE s.v = 99 OR g.v = 99` + count, true},
		{`MATCH (p)-[:R]->(s)-[:R*1..2]->(g)-[:T]->(d) WHERE p.v = 1 OR s.v = g.v` + count, true},
		{`MATCH (s)-[:R*1..2]->(g)-[:R*1..1]->(d) WHERE s.v = g.v` + count, true},
		{`MATCH (s)-[:R*1..2]->(g)-[:R*2..2]->(d) WHERE s.v = g.v` + count, true},
		{`MATCH (s)-[:R*1..2]->(g)-[:T]-(d) WHERE s.v = g.v` + count, false},
		{`MATCH (s)<-[:R*1..2]-(g)-[:T]->(d) WHERE s.v = g.v` + count, true},
		{`MATCH (s)-[:R*1..2]->(g)-[:T]->(d), (x) WHERE s.v = g.v` + count, false},
		{`MATCH (s)-[r:R*1..2]->(g)-[:T]->(d) WHERE s.v = 99 OR size(r) = 2` + count, false},
		{`MATCH p = (s)-[:R*1..2]->(g)-[:T]->(d) WHERE s.v = 99 OR g.v = 99 RETURN p`, true},
		{`MATCH (s {v: 1}) MATCH (s)-[:R*1..2]->(g)-[:T]->(d) WHERE s.v = g.v` + count, true},
		{`MATCH (s:User) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c  RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`, true},
		{`MATCH (s:User) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(*) AS c  RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`, true},
		{`MATCH (s:User) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c RETURN s ORDER BY c DESC LIMIT 1`, true},
		{`MATCH (s:User) MATCH (s)-[:MemberOf*1..2]->(s) WITH s, count(s) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`, false},
		// `d.v IN []` is a constant to dawgs, so the condition is over s and g.
		{suffix + `WHERE s.v = g.v OR d.v IN []` + count, true},
		// Walked from d, for its comparison: b's step follows the one over c and d.
		{`MATCH (a)-[:R*1..]->(b)-[:T]->(c)-[:R*1..2]->(d) WHERE d.v = 99 AND id(c) > id(d)` + count, true},
		{`MATCH (a)-[:R*1..]->(b)-[:T]->(c)-[:R*1..2]->(d {v: 99}) WHERE id(c) > id(d)` + count, true},
		// A three-step suffix the query uses: v1.0 skips the failing filter.
		{bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) RETURN z`, true},
		{bothBound + `p = (root)-[:Expand*0..16]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) RETURN p`, true},
		{bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) WHERE head.name = 'h' RETURN root`, true},
	}
	// Both ends of the expansion bound before it, a fixed suffix after it:
	// 42P01 under both releases.
	bothDialects := []string{
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (root:ExpansionRoot) MATCH (boundary:ExpansionNode) MATCH (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		bothBound + `p = (root)-[:Expand*0..16]->(boundary)-[:EnterSuffix]->(head:SuffixHead) RETURN p`,
		bothBound + `(root)<-[:Expand*1..3]-(boundary)-[:EnterSuffix]->(head) RETURN head`,
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m) RETURN m`,
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) RETURN root`,
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) RETURN count(*) AS c`,
		bothBound + `p = (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) RETURN count(*) AS c`,
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]-(z) RETURN z`,
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head)-[:T]->(m)-[:U]->(z) RETURN root.name AS z`,
		`MATCH (boundary:ExpansionNode) MATCH (p)-[:R]->(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (boundary:ExpansionNode) WITH boundary MATCH (root:ExpansionRoot) MATCH (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (root:ExpansionRoot), (boundary:ExpansionNode) WITH root, boundary MATCH (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (a)-[:R]->(b)-[:Expand*1..2]->(a)-[:EnterSuffix]->(h) RETURN h`,
		// The terminal is the root, which the previous step binds.
		`MATCH (a)-[:R]->(b)-[:R*1..2]->(b)-[:T]->(h) RETURN h`,
		`MATCH (p)-[:R]->(s)-[:R*1..2]->(s)-[:T]->(d) WHERE s.v = 2 RETURN d`,
		`MATCH (s:User) MATCH (s)-[:R*1..2]->(s)-[:T]->(d) RETURN d`,
		// Walked from d, for its inline map: the suffix is b's step.
		`MATCH (c:User) MATCH (d:Group) MATCH (a)-[:R*1..]->(b)-[:T]->(c)-[:R*1..2]->(d {v: 99}) RETURN a`,
	}
	kept := []string{
		suffix + `WHERE s.v = 99` + count,
		suffix + `WHERE g.v = 99` + count,
		suffix + `WHERE s.v = 99 AND g.v = 99` + count,
		suffix + `WHERE s.v = d.v` + count,
		suffix + `WHERE (s.v = 99 OR g.v = 99) AND d.v = 1 OR d.v = 2` + count,
		suffix + count,
		`MATCH (s)-[:R*1..2]->(g) WHERE s.v = 99 OR g.v = 99` + count,
		`MATCH (s)-[:R]->(g)-[:T]->(d) WHERE s.v = 99 OR g.v = 99` + count,
		`MATCH (s)-[:R*1..2]->(s)-[:T]->(d) WHERE s.v = 1` + count,
		`MATCH (s)-[:R*1..2]->(g)-[:T]->(d) MATCH (g)-[:U]->(e) WHERE s.v = g.v` + count,
		`MATCH (a)-[:R*1..]->(b)-[:T]->(c)-[:R*1..2]->(d) WHERE id(c) > id(d)` + count,
		`MATCH (a)-[:R*1..2]->(b)-[:T]->(c)-[:R*1..2]->(d) WHERE d.v = 99 AND id(c) > id(d)` + count,
		`MATCH (c:User) MATCH (d:Group) MATCH (a)-[:R*1..]->(b)-[:T]->(c)-[:R*1..2]->(d) RETURN a`,
		`MATCH (root:ExpansionRoot) MATCH (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (boundary:ExpansionNode) MATCH (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (boundary:ExpansionNode {name: 'bound'}) MATCH (root:ExpansionRoot)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (boundary:ExpansionNode) WITH boundary MATCH (root)-[:Expand*1..3]->(boundary)-[:EnterSuffix]->(head) RETURN head`,
		`MATCH (root:ExpansionRoot) MATCH (boundary:ExpansionNode) MATCH (root)-[:Expand*1..3]->(boundary) RETURN boundary`,
		bothBound + `(root)-[:Expand*1..3]->(boundary)-[:EnterSuffix*1..1]->(head) RETURN head`,
		`MATCH (s:User) MATCH (s)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
		`MATCH (s:User:Group) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
		`MATCH (s:User) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c RETURN s AS source, c AS total`,
		`MATCH (s:User) MATCH (s:Group)-[:MemberOf]->(t) WITH s, count(t) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
	}

	plans := func(query string, d dialect.Dialect) bool {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", query, err)
		}
		_, ok := Plan(rq, snap, d)
		return ok
	}
	for _, tc := range legacyOnly {
		if plans(tc.query, dialect.Legacy) {
			t.Errorf("legacy planned, want a decline: %s", tc.query)
		}
		if tc.v1 && !plans(tc.query, dialect.V1) {
			t.Errorf("v1 declined, want a plan: %s", tc.query)
		}
	}
	for _, query := range bothDialects {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			if plans(query, d) {
				t.Errorf("%v planned, want a decline: %s", d, query)
			}
		}
	}
	for _, query := range kept {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			if !plans(query, d) {
				t.Errorf("%v declined, want a plan: %s", d, query)
			}
		}
	}
}

// TestPlanDeclinesShortestPathConditionBeforeOptionalMatch: a shortest path's
// condition over both its ends, or over the path, ends up in the OPTIONAL
// MATCH after it (shortestConditionReachesOptional), under both dialects.
func TestPlanDeclinesShortestPathConditionBeforeOptionalMatch(t *testing.T) {
	snap := endpointSuffixSnapshot(t)
	const optional = ` OPTIONAL MATCH (g)-[:T]->(d) `
	cases := []struct {
		query string
		plans bool
	}{
		{`MATCH shortestPath((s:User)-[:R*1..]->(g:Group)) WHERE s <> g` + optional + `RETURN s, d`, false},
		{`MATCH allShortestPaths((s:User)-[:R*1..]->(g:Group)) WHERE s <> g` + optional + `RETURN s, d`, false},
		{`MATCH shortestPath((s:User)-[:R*1..]->(g:Group)) WHERE s.v = 1 AND s.v = g.v` + optional + `RETURN s, d`, false},
		{`MATCH shortestPath((s:User)-[:R*1..]->(g:Group)) WHERE (s.v = 1 OR g.v = 1)` + optional + `RETURN s, d`, false},

		{`MATCH shortestPath((s:User)-[:R*1..]->(g:Group)) WHERE s.v = 1 AND g.v = 1` + optional + `RETURN s, d`, true},
		{`MATCH shortestPath((s:User)-[:R*1..]->(g:Group))` + optional + `WHERE s <> g RETURN s, d`, true},
		{`MATCH shortestPath((s:User)-[:R*1..]->(g:Group)) WHERE s <> g RETURN s, g`, true},
		{`MATCH (s:User)-[:R*1..]->(g:Group) WHERE s <> g` + optional + `RETURN s, d`, true},
	}
	for _, tc := range cases {
		rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", tc.query, err)
		}
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			if _, ok := Plan(rq, snap, d); ok != tc.plans {
				t.Errorf("%v: planned %v, want %v: %s", d, ok, tc.plans, tc.query)
			}
		}
	}
}

// TestAllShortestPathsHavePatternPredicate: only a pattern predicate in the
// allShortestPaths pattern's own WHERE filters the pairs its search is given.
func TestAllShortestPathsHavePatternPredicate(t *testing.T) {
	snap := endpointSuffixSnapshot(t)
	const all = `MATCH allShortestPaths((s:User)-[:R*1..]->(g:Group)) `
	for query, want := range map[string]bool{
		all + `WHERE (s)-[:T]->() RETURN s, g`:                                                      true,
		all + `WHERE s.v = 1 AND (s.v = 2 OR NOT (g)-[:T]->()) RETURN s, g`:                         true,
		all + `WHERE s.v = 1 RETURN s, g`:                                                           false,
		all + `RETURN s, g`:                                                                         false,
		all + `WITH s MATCH (s)-[:R]->(d) WHERE (d)-[:T]->() RETURN s, d`:                           false,
		`MATCH shortestPath((s:User)-[:R*1..]->(g:Group)) WHERE (s)-[:T]->() RETURN s, g`:           false,
		`MATCH (a:User) WHERE (a)-[:T]->() WITH a MATCH (s:User)-[:R]->(g) WHERE s = a RETURN s, g`: false,
	} {
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", query, err)
		}
		q, ok := Plan(rq, snap, dialect.Legacy)
		if !ok {
			t.Errorf("not planned: %s", query)
			continue
		}
		if got := q.AllShortestPathsHavePatternPredicate(); got != want {
			t.Errorf("got %v, want %v: %s", got, want, query)
		}
	}
}

// TestLegacyPushedPredicatesAreErrorEager: dawgs v0.x writes
// `n.x IN [1, 2, 3] AND n.y < 5` as `(p ->> 'x')::int8 = any(array[1, 2,
// 3]::int8[]) and (p ->> 'y')::int8 < 5`, and PostgreSQL runs the cheaper
// `< 5` cast first, failing on the second node's "abc" (22P02) although the
// IN rejects that node. predicatesAdmit evaluates every pushed predicate of a
// candidate under dialect.Legacy as under dialect.V1, so the cast's error
// declines in both written orders. Under dialect.V1 `<` is cypher_compare,
// NULL for a string against a number, and the query serves [1].
func TestLegacyPushedPredicatesAreErrorEager(t *testing.T) {
	const k snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{"x": 1, "y": 1}},
		{2, []snapshot.KindID{k}, map[string]any{"x": 99, "y": "abc"}},
	}, nil)
	for _, query := range []string{
		`MATCH (n:K) WHERE n.x IN [1, 2, 3] AND n.y < 5 RETURN n`,
		`MATCH (n:K) WHERE n.y < 5 AND n.x IN [1, 2, 3] RETURN n`,
	} {
		q := planUnder(t, snap, dialect.Legacy, query)
		if rs, err := Execute(&Env{Dialect: dialect.Legacy, Snap: snap}, q, generousBudget); !errors.Is(err, ErrRuntimeCast) {
			t.Errorf("legacy %s: %d rows, error %v; want ErrRuntimeCast (PostgreSQL's cast error)", query, rowCount(rs), err)
		}
		if got, served := servedIDsUnder(t, snap, dialect.V1, query); !served || fmt.Sprint(got) != "[1]" {
			t.Errorf("v1 %s: served=%v %v, want [1]", query, served, got)
		}
	}
}
