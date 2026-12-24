// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// endpointSuffixNode is one fixture node: its name (stored as the "name"
// property, which the rendering reads back), kinds and other properties.
type endpointSuffixNode struct {
	name  string
	kinds []string
	props map[string]any
}

// seedEndpointSuffixGraph wipes the graph, writes nodes and edges through the
// plain pg driver and rebuilds an engine snapshot from them, returning the
// pathParityGraph harness that renders nodes and paths by name.
func seedEndpointSuffixGraph(t *testing.T, nodes []endpointSuffixNode, edges []pathParityEdge) *pathParityGraph {
	t.Helper()
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	ids := map[string]graph.ID{}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, n := range nodes {
			props := graph.NewProperties().Set("name", n.name)
			for k, v := range n.props {
				props.Set(k, v)
			}
			var kinds graph.Kinds
			for _, k := range n.kinds {
				kinds = append(kinds, graph.StringKind(k))
			}
			created, err := tx.CreateNode(props, kinds...)
			if err != nil {
				return err
			}
			ids[n.name] = created.ID
		}
		for _, e := range edges {
			if _, err := tx.CreateRelationshipByIDs(ids[e.from], ids[e.to], graph.StringKind(e.kind), graph.NewProperties()); err != nil {
				return fmt.Errorf("edge %s-%s->%s: %w", e.from, e.kind, e.to, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	names := make(map[graph.ID]string, len(ids))
	for name, id := range ids {
		names[id] = name
	}
	return &pathParityGraph{pg: pgDriver, eng: eng, ids: ids, names: names}
}

// endpointSuffixFixture holds a variable-length run followed by fixed steps,
// twice over (EndpointR/EndpointT/EndpointU and EdgeKind1/EdgeKind2), plus a
// User/Group membership graph:
//
//	p0 -R-> s0 -R-> m1 -R-> m2 -R-> m3        (R: EndpointR, EdgeKind1)
//	        s0 <-R- m1                         (a 2-cycle: s = g at two hops)
//	s0, m1 -T-> d1 -U-> e1                     (T: EndpointT, EdgeKind2;
//	m2, m3 -T-> d2                              U: EndpointU, EdgeKind2)
//	p0 -EdgeKind2-> s0
//
// v is 99 on s0 and m2, 2 on m1 and d1, 5 on p0 and absent elsewhere; no
// node holds 123. u2 and u3 are both User and Group, u1 is a User only:
//
//	u1 -MemberOf-> g1, g2;  u2 -MemberOf-> g1;  g1 -MemberOf-> g2;  u3 -MemberOf-> g2
func endpointSuffixFixture() ([]endpointSuffixNode, []pathParityEdge) {
	nodes := []endpointSuffixNode{
		{name: "p0", props: map[string]any{"v": 5}},
		{name: "s0", props: map[string]any{"v": 99, "objectid": "source"}},
		{name: "m1", props: map[string]any{"v": 2}},
		{name: "m2", props: map[string]any{"v": 99}},
		{name: "m3"},
		{name: "d1", props: map[string]any{"v": 2}},
		{name: "d2"},
		{name: "e1"},
		{name: "u1", kinds: []string{"User"}},
		{name: "u2", kinds: []string{"User", "Group"}},
		{name: "u3", kinds: []string{"User", "Group"}},
		{name: "g1", kinds: []string{"Group"}},
		{name: "g2", kinds: []string{"Group"}},
	}
	var edges []pathParityEdge
	for _, kinds := range [][3]string{{"EndpointR", "EndpointT", "EndpointU"}, {"EdgeKind1", "EdgeKind2", "EdgeKind2"}} {
		r, tk, u := kinds[0], kinds[1], kinds[2]
		edges = append(edges,
			pathParityEdge{"s0", "m1", r}, pathParityEdge{"m1", "m2", r}, pathParityEdge{"m1", "s0", r}, pathParityEdge{"m2", "m3", r},
			pathParityEdge{"s0", "d1", tk}, pathParityEdge{"m1", "d1", tk}, pathParityEdge{"m2", "d2", tk}, pathParityEdge{"m3", "d2", tk},
			pathParityEdge{"d1", "e1", u},
		)
	}
	edges = append(edges,
		pathParityEdge{"p0", "s0", "EndpointR"}, pathParityEdge{"p0", "s0", "EdgeKind2"},
		pathParityEdge{"u1", "g1", "MemberOf"}, pathParityEdge{"u1", "g2", "MemberOf"}, pathParityEdge{"u2", "g1", "MemberOf"},
		pathParityEdge{"g1", "g2", "MemberOf"}, pathParityEdge{"u3", "g2", "MemberOf"},
	)
	return nodes, edges
}

// TestTryCypherEndpointSuffixFollowsTheDialect runs the 18 queries of dawgs
// v1.0's expansion_endpoint_predicate_shapes and aggregate_traversal_count_shapes
// templates that the engine answered differently from dawgs v0.9.3, plus
// neighbouring shapes. dawgs v0.x answers them wrongly, and v1.0 fixed both
// defects (dawgs' variance review, DAWGS-028 and DAWGS-030):
//
//   - A WHERE conjunct over both endpoints of a variable-length step that a
//     fixed step follows is dropped from the SQL: the expansion leaves it for
//     the next step, which consumes it as its left-node constraint and
//     renders that only for the first step of a pattern. `WHERE s = g`
//     counts every path.
//   - The aggregate-count lowering of `MATCH (s:A) MATCH (s:B)-[*]->(t) WITH
//     s, count(t) ... ORDER BY ... LIMIT` filters the sources by the first
//     MATCH only, dropping the :B label (and a terminal that repeats s).
//
// The engine answers both as Cypher does, which is v1.0's answer: under V1
// every one is served and equal to PostgreSQL; under Legacy every one
// declines, since modelling v0.x's wrong answer serves nobody. The shapes
// v0.x renders correctly -- a conjunct over one endpoint, or over an endpoint
// and a node of the fixed suffix, no fixed step after the expansion, an
// expansion towards an already bound end from a fresh one, a second MATCH
// that adds no label to the source -- stay served under both.
func TestTryCypherEndpointSuffixFollowsTheDialect(t *testing.T) {
	nodes, edges := endpointSuffixFixture()
	g := seedEndpointSuffixGraph(t, nodes, edges)
	v1 := graphtest.TestDialect() == dialect.V1

	divergent := []string{
		`MATCH (s:User) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c  RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
		`MATCH (s:User) MATCH (s:Group)-[:MemberOf*1..2]->(t) WITH s, count(*) AS c  RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 123 OR g.v = 123 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 OR g.v = 99 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s = g RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = g.v RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v <> g.v RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE NOT (s.v = 99 OR g.v = 99) RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE (s.v = 99 OR g.v = 99) AND (s.objectid = 'source' OR g.v = 2) RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*0..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 OR g.v = 99 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d)-[:EndpointU]->(e) WHERE s.v = 99 OR g.v = 99 RETURN count(*) AS c`,
		`MATCH (prefix)-[:EndpointR]->(s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 OR g.v = 99 RETURN count(*) AS c`,
		`MATCH p = (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 OR g.v = 99 RETURN p`,
		`match (s)-[:EdgeKind1*1..2]->(g)-[:EdgeKind2]->(d) where s.v = 99 or g.v = 99 return count(*) as c`,
		`match (s)-[:EdgeKind1*0..2]->(g)-[:EdgeKind2]->(d) where s.v = 99 or g.v = 99 return count(*) as c`,
		`match (prefix)-[:EdgeKind2]->(s)-[:EdgeKind1*1..2]->(g)-[:EdgeKind2]->(d) where s.v = 99 or g.v = 99 return count(*) as c`,
		`match (s)-[:EdgeKind1*1..2]->(g)-[:EdgeKind2]->(d)-[:EdgeKind2]->(tail) where s.v = 99 or g.v = 99 return count(*) as c`,
		`match (s)-[:EdgeKind1*1..2]->(g)-[:EdgeKind2]->(d) where s = g return count(*) as c`,
	}
	for _, query := range divergent {
		t.Run(query, func(t *testing.T) {
			if v1 {
				g.assertServesOracle(t, query)
				return
			}
			if served, rows := g.engineRows(t, query); served {
				want, err := g.oracleRows(t, query)
				t.Errorf("engine served %v under Legacy, want a decline (PostgreSQL: %v, error %v)", rows, want, err)
			}
		})
	}

	// More of the same two defects: a parenthesised conjunction is one
	// conjunct to dawgs, a root bound by an earlier MATCH is still the
	// expansion's root, and a conjunct over the root and the variable-length
	// relationship is left over the same way. `d.v IN []` is a constant to
	// dawgs, which leaves a conjunct over s and g; the pattern after it is
	// walked from d, so the step to b follows the expansion over c and d; and
	// after the top-level OR dawgs takes `s.v = 99 AND g.v = 99` as one
	// conjunct (the same without the OR, or with it in parentheses, is below).
	// Declined under Legacy, never wrong under V1.
	for _, query := range []string{
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE (s.v = 99 AND g.v = 99) RETURN count(*) AS c`,
		`MATCH (s {objectid: 'source'}) MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = g.v RETURN count(*) AS c`,
		`MATCH (s)-[r:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 OR size(r) = 2 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE id(s) > id(g) OR d.v IN [] RETURN count(*) AS c`,
		`MATCH (a)-[:EndpointR*1..]->(b)-[:EndpointR]->(c)-[:EndpointR*1..2]->(d) WHERE d.v = 99 AND id(c) > id(d) RETURN count(*) AS c`,
		`MATCH (x:User) WHERE x.name = 'u1' OR x.name = 'none' MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 AND g.v = 99 RETURN count(*) AS c`,
		`MATCH (s:User) MATCH (s)-[:MemberOf*1..2]->(s) WITH s, count(s) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
	} {
		t.Run(query, func(t *testing.T) {
			if v1 {
				g.assertNeverWrong(t, query)
				return
			}
			g.assertAlwaysDeclines(t, query)
		})
	}

	// Both ends of the expansion bound before it, and a fixed suffix of one
	// or two steps: dawgs joins the bound end to the earlier frame from
	// inside the recursive CTE, which cannot see it, under v0.x and v1.0
	// alike (42P01, whatever the data). Declined under both dialects.
	// (TestTryCypherWherePostgresFailsIsPinned runs a three-step suffix the
	// query returns, which v1.0 lowers without that join and answers.)
	for _, query := range []string{
		`MATCH (s {objectid: 'source'}), (g {v: 2}) MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) RETURN count(*) AS c`,
		`MATCH (s {objectid: 'source'}) MATCH (g {v: 2}) MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d)-[:EndpointU]->(e) RETURN e`,
		`MATCH (p {v: 5})-[:EndpointR]->(s) MATCH (g {v: 2}) MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) RETURN d`,
		// The terminal is the root, which the previous step binds. No row
		// reaches the expansion here (no User has an EndpointR edge, no node
		// holds v = 123), so a served answer would be empty or 0.
		`MATCH (a:User)-[:EndpointR]->(b)-[:EndpointR*1..2]->(b)-[:EndpointT]->(h) RETURN h`,
		`MATCH (a:User)-[:EndpointR]->(b)-[:EndpointR*1..2]->(b)-[:EndpointT]->(h) RETURN count(h) AS c`,
		`MATCH (p)-[:EndpointR]->(s)-[:EndpointR*1..2]->(s)-[:EndpointT]->(d) WHERE s.v = 123 RETURN d`,
		// Walked from d, for its inline map: c's end is bound, b's step follows.
		`MATCH (c {v: 2}) MATCH (d) MATCH (a)-[:EndpointR*1..]->(b)-[:EndpointR]->(c)-[:EndpointR*1..2]->(d {v: 99}) RETURN a`,
	} {
		t.Run(query, func(t *testing.T) {
			g.assertAlwaysDeclines(t, query)
			if _, err := g.oracleRows(t, query); sqlstateClass(err) != "42" {
				t.Errorf("PostgreSQL returned error %v, want a class 42 SQLSTATE", err)
			}
		})
	}

	// A terminal bound earlier in the same pattern, with no fixed step
	// after it: dawgs v0.x rebinds the terminal to the expansion's end
	// without holding it to the earlier binding (DAWGS-029); the executor
	// declines the closing expansion under both dialects.
	t.Run("bound terminal", func(t *testing.T) {
		g.assertNeverWrong(t, `MATCH (a)-[:EndpointR]->(b)-[:EndpointR*1..2]->(a) RETURN a, b`)
	})

	for _, query := range []string{
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE g.v = 99 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 AND g.v = 99 RETURN count(*) AS c`,
		`MATCH (x:User) WHERE (x.name = 'u1' OR x.name = 'none') MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = 99 AND g.v = 99 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) WHERE s.v = d.v RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR*1..2]->(g) WHERE s.v = 99 OR g.v = 99 RETURN count(*) AS c`,
		`MATCH (s)-[:EndpointR]->(g)-[:EndpointT]->(d) WHERE s.v = 99 OR g.v = 99 RETURN count(*) AS c`,
		`MATCH (s:User) MATCH (s)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
		`MATCH (s:User) MATCH (s:User)-[:MemberOf*1..2]->(t) WITH s, count(t) AS c RETURN s AS source, c AS total ORDER BY total DESC LIMIT 10`,
		`MATCH (g {v: 2}) MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d) RETURN count(*) AS c`,
	} {
		t.Run(query, func(t *testing.T) { g.assertServesOracle(t, query) })
	}
}

// pgErrorFixture holds users for the five-condition filter of BloodHound's
// pre-built Kerberoastable queries -- uA and uE pass it, uB holds "-502"
// where booleans belong, uC's objectid ends with -502, uD is a gMSA -- and
// the same again as NodeKind1/NodeKind2/EdgeKind1/EdgeKind2, plus a bound
// suffix path:
//
//	uA -AdminTo-> c1;  uA -MemberOf-> gX -AdminTo-> c2;  uE -AdminTo-> c2;  uD -AdminTo-> c1
//	root -Expand-> x -Expand-> bound -EnterSuffix-> head -ContinueSuffix-> middle -CompleteSuffix-> terminal
func pgErrorFixture() ([]endpointSuffixNode, []pathParityEdge) {
	pass := func(objectid string) map[string]any {
		return map[string]any{"hasspn": true, "enabled": true, "objectid": objectid}
	}
	with := func(m map[string]any, kv ...any) map[string]any {
		out := map[string]any{}
		for k, v := range m {
			out[k] = v
		}
		for i := 0; i+1 < len(kv); i += 2 {
			out[kv[i].(string)] = kv[i+1]
		}
		return out
	}
	bad := map[string]any{"hasspn": "-502", "enabled": "-502", "gmsa": "-502", "msa": "-502", "objectid": "S-1-5-21-1002", "system_tags": "admin_tier_0"}
	var nodes []endpointSuffixNode
	for _, set := range []struct {
		prefix, user, computer string
	}{{"u", "User", "Computer"}, {"k", "NodeKind1", "NodeKind2"}} {
		nodes = append(nodes,
			endpointSuffixNode{set.prefix + "A", []string{set.user}, with(pass("S-1-5-21-1001"), "gmsa", false, "msa", false, "system_tags", "admin_tier_0")},
			endpointSuffixNode{set.prefix + "B", []string{set.user, "Tag_Tier_Zero"}, bad},
			endpointSuffixNode{set.prefix + "C", []string{set.user}, pass("S-1-5-21-502")},
			endpointSuffixNode{set.prefix + "D", []string{set.user}, with(pass("S-1-5-21-1004"), "gmsa", true)},
			endpointSuffixNode{set.prefix + "E", []string{set.user, "Tag_Tier_Zero"}, pass("S-1-5-21-1005")},
			endpointSuffixNode{set.prefix + "c1", []string{set.computer}, nil},
			endpointSuffixNode{set.prefix + "c2", []string{set.computer}, nil},
			endpointSuffixNode{set.prefix + "gX", []string{"Group"}, nil},
		)
	}
	nodes = append(nodes,
		endpointSuffixNode{"root", []string{"ExpansionRoot"}, map[string]any{"root_key": "bound-suffix-root"}},
		endpointSuffixNode{"x", []string{"ExpansionNode"}, nil},
		endpointSuffixNode{"bound", []string{"ExpansionNode"}, nil},
		endpointSuffixNode{"unreachable", []string{"ExpansionNode"}, nil},
		endpointSuffixNode{"head", []string{"SuffixHead"}, nil},
		endpointSuffixNode{"middle", []string{"SuffixMiddle"}, nil},
		endpointSuffixNode{"terminal", []string{"SuffixTerminal"}, nil},
	)
	edges := []pathParityEdge{
		{"uA", "uc1", "AdminTo"}, {"uA", "ugX", "MemberOf"}, {"ugX", "uc2", "AdminTo"}, {"uE", "uc2", "AdminTo"}, {"uD", "uc1", "AdminTo"},
		{"kA", "kc1", "EdgeKind1"}, {"kA", "kgX", "EdgeKind2"}, {"kgX", "kc2", "EdgeKind1"}, {"kE", "kc2", "EdgeKind1"}, {"kD", "kc1", "EdgeKind1"},
		{"root", "x", "Expand"}, {"x", "bound", "Expand"}, {"bound", "head", "EnterSuffix"},
		{"head", "middle", "ContinueSuffix"}, {"middle", "terminal", "CompleteSuffix"},
	}
	return nodes, edges
}

// sqlstateClass extracts the class (first two characters) of the SQLSTATE a
// PostgreSQL error carries, or "" if it carries none.
func sqlstateClass(err error) string {
	if err == nil {
		return ""
	}
	m := regexp.MustCompile(`SQLSTATE ([0-9A-Z]{5})`).FindStringSubmatch(err.Error())
	if m == nil {
		return ""
	}
	return m[1][:2]
}

// TestTryCypherWherePostgresFailsIsPinned runs the 11 queries the engine
// served where dawgs v0.9.3's PostgreSQL fails: nine of BloodHound's
// Kerberoastable filters, whose `coalesce((p ->> 'gmsa')::bool, false)`
// PostgreSQL runs before the jsonb equalities, which cost more, and fails on
// "-502" (22P02, at execution, depending on the data), and two bound-suffix
// paths of dawgs v1.0's bound_suffix_boundary_shapes template, whose SQL
// references a CTE inside the recursive one that cannot see it (42P01, at
// compile time, whatever the data). dawgs v1.0 answers all 11: it drops the
// cast, and lowers a three-step suffix the query returns without that join.
//
// Each answer is pinned to the rows dawgs v1.0's PostgreSQL returns on this
// fixture (golden; worked out by hand as well). The engine may decline;
// whatever it serves must be the golden answer and PostgreSQL's where
// PostgreSQL answers. Where PostgreSQL fails, it may serve only an execution
// error (SQLSTATE class 22) and never a statement PostgreSQL rejects at
// compile time (class 42), which is dawgs' translation, not the data. Under
// V1 every one must be served, and under Legacy the five the engine answers
// without reading the failing row.
func TestTryCypherWherePostgresFailsIsPinned(t *testing.T) {
	nodes, edges := pgErrorFixture()
	g := seedEndpointSuffixGraph(t, nodes, edges)
	v1 := graphtest.TestDialect() == dialect.V1

	const (
		kerberoastable  = "MATCH (u:User)\nWHERE u.hasspn = true\n  AND u.enabled = true\n  AND NOT u.objectid ENDS WITH '-502'\n  AND NOT COALESCE(u.gmsa, false) = true\n  AND NOT COALESCE(u.msa, false) = true\nMATCH (u)-[:MemberOf|AdminTo*1..]->(c:Computer)\nWITH DISTINCT u, COUNT(c) AS adminCount\n"
		kerberoastable2 = "MATCH (u:User)\nWHERE u.hasspn=true\nAND u.enabled = true\nAND NOT u.objectid ENDS WITH '-502'\nAND NOT COALESCE(u.gmsa, false) = true\nAND NOT COALESCE(u.msa, false) = true\n"
		boundSuffix     = "MATCH (root:ExpansionRoot) WHERE root.root_key = 'bound-suffix-root' MATCH (boundary:ExpansionNode) WHERE boundary.name = '%s' MATCH path = (root)-[:Expand*0..16]->(boundary)-[:EnterSuffix]->(head:SuffixHead)-[:ContinueSuffix]->(middle:SuffixMiddle)-[:CompleteSuffix]->(terminal:SuffixTerminal)  RETURN path"
	)
	// legacy marks the queries the engine serves under Legacy on this
	// fixture: it reaches users through their edges and never examines uB,
	// whose cast fails PostgreSQL's query. (The other Kerberoastable filters
	// scan every User, meet uB's "-502" and decline; the bound suffixes are
	// 42P01 at compile time and decline.)
	for _, tc := range []struct {
		query  string
		golden []string
		legacy bool
	}{
		{kerberoastable + "RETURN u, adminCount", []string{"node:uA | int64:2", "node:uE | int64:1"}, true},
		{kerberoastable + "RETURN u\nORDER BY adminCount DESC\nLIMIT 100", []string{"node:uA", "node:uE"}, true},
		{kerberoastable + "RETURN u\nORDER BY adminCount DESC\nLIMIT 2", []string{"node:uA", "node:uE"}, true},
		{kerberoastable2 + "AND COALESCE(u.system_tags, '') CONTAINS 'admin_tier_0'\nRETURN u\nLIMIT 100", []string{"node:uA"}, false},
		{kerberoastable2 + "RETURN u\nLIMIT 100", []string{"node:uA", "node:uE"}, false},
		{"MATCH (u:User)\nWHERE (u:Tag_Tier_Zero) AND u.hasspn=true\nAND u.enabled = true\nAND NOT u.objectid ENDS WITH '-502'\nAND NOT COALESCE(u.gmsa, false) = true\nAND NOT COALESCE(u.msa, false) = true \nRETURN u\nLIMIT 100", []string{"node:uE"}, false},
		{"MATCH (u:User) WHERE u.hasspn = true AND u.enabled = true AND NOT u.objectid ENDS WITH '-502' AND NOT COALESCE(u.gmsa, false) = true AND NOT COALESCE(u.msa, false) = true MATCH (u)-[:MemberOf|AdminTo*1..]->(c:Computer) WITH DISTINCT u, COUNT(c) AS adminCount RETURN u ORDER BY adminCount DESC LIMIT 100", []string{"node:uA", "node:uE"}, true},
		{"match (u:NodeKind1) where u.hasspn = true and u.enabled = true and not '-502' ends with u.objectid and not coalesce(u.gmsa, false) = true and not coalesce(u.msa, false) = true return u limit 10", []string{"node:kA", "node:kC", "node:kE"}, false},
		{"match (n:NodeKind1) where n.hasspn = true and n.enabled = true and not n.objectid ends with '-502' and not coalesce(n.gmsa, false) = true and not coalesce(n.msa, false) = true match (n)-[:EdgeKind1|EdgeKind2*1..]->(c:NodeKind2) with distinct n, count(c) as adminCount return n order by adminCount desc limit 100", []string{"node:kA", "node:kE"}, true},
		{fmt.Sprintf(boundSuffix, "bound"), []string{"path:root-Expand->x-Expand->bound-EnterSuffix->head-ContinueSuffix->middle-CompleteSuffix->terminal"}, false},
		{fmt.Sprintf(boundSuffix, "unreachable"), nil, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			served, got := g.engineRows(t, tc.query)
			want, pgErr := g.oracleRows(t, tc.query)
			t.Logf("served=%v %v; PostgreSQL %v, error %v", served, got, want, pgErr)
			if !served {
				if v1 || tc.legacy {
					t.Fatalf("engine declined (PostgreSQL: %v, error %v)", want, pgErr)
				}
				return
			}
			if strings.Join(got, "\n") != strings.Join(tc.golden, "\n") {
				t.Errorf("engine served %v, want the pinned answer %v", got, tc.golden)
			}
			switch class := sqlstateClass(pgErr); {
			case pgErr == nil:
				if strings.Join(got, "\n") != strings.Join(want, "\n") {
					t.Errorf("engine served %v, PostgreSQL returns %v", got, want)
				}
			case class != "22":
				t.Errorf("engine served %v where PostgreSQL rejects the statement (%v): not an execution error", got, pgErr)
			}
		})
	}
}

// TestTryCypherBoundRootSuffixIsDeclined: a variable-length step whose
// terminal is its own root, bound by the pattern's previous step, with a
// fixed step after it (`(a)-[:R]->(b)-[:R*1..2]->(b)-[:S]->(h)`), is a bound
// suffix too: dawgs joins the terminal to the earlier frame from inside the
// recursive CTE, 42P01 under v0.x and v1.0 alike, whatever the data. The
// executor declines the closing expansion whenever a row reaches it, but
// over an edge kind the kind table registers and no edge carries (BloodHound
// registers every kind it knows) the engine answers without walking, and
// served an empty answer, or 0, where PostgreSQL rejects the statement. The
// plan now declines under both dialects.
func TestTryCypherBoundRootSuffixIsDeclined(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	ids := map[string]graph.ID{}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, n := range []struct {
			name string
			v    any
		}{{"a", 1}, {"b", 2}, {"h", 3}} {
			created, err := tx.CreateNode(graph.NewProperties().Set("name", n.name).Set("v", n.v))
			if err != nil {
				return err
			}
			ids[n.name] = created.ID
		}
		for _, e := range []pathParityEdge{{"a", "b", "BrsR"}, {"b", "a", "BrsR"}, {"b", "h", "BrsT"}} {
			if _, err := tx.CreateRelationshipByIDs(ids[e.from], ids[e.to], graph.StringKind(e.kind), graph.NewProperties()); err != nil {
				return err
			}
		}
		// Register BrsQuiet in the kind table; its one edge is deleted below.
		_, err := tx.CreateRelationshipByIDs(ids["a"], ids["h"], graph.StringKind("BrsQuiet"), graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
	if err := pgDriver.DeleteRelationshipsByKinds(ctx, graph.Kinds{graph.StringKind("BrsQuiet")}); err != nil {
		t.Fatalf("delete BrsQuiet edges: %v", err)
	}
	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	names := map[graph.ID]string{}
	for name, id := range ids {
		names[id] = name
	}
	g := &pathParityGraph{pg: pgDriver, eng: eng, ids: ids, names: names}

	for _, query := range []string{
		`MATCH (a)-[:BrsQuiet]->(b)-[:BrsR*1..2]->(b)-[:BrsT]->(h) RETURN h`,
		`MATCH (a)-[:BrsQuiet]->(b)-[:BrsR*1..2]->(b)-[:BrsT]->(h) RETURN count(h) AS c`,
		`MATCH (p)-[:BrsR]->(s)-[:BrsR*1..2]->(s)-[:BrsQuiet]->(d) WHERE s.v = 2 RETURN d`,
	} {
		t.Run(query, func(t *testing.T) {
			g.assertAlwaysDeclines(t, query)
			if _, err := g.oracleRows(t, query); sqlstateClass(err) != "42" {
				t.Errorf("PostgreSQL returned error %v, want a class 42 SQLSTATE", err)
			}
		})
	}
}

// TestTryCypherBoundRootThreeStepSuffixFollowsTheDialect: the root-as-terminal
// bound suffix of TestTryCypherBoundRootSuffixIsDeclined, with a suffix of
// three fixed steps the query uses (the path, the last node, a WHERE on the
// first). dawgs v1.0 lowers that suffix without the failing join (keeping
// `root_id = next_id`) and answers; dawgs v0.x still fails it (42P01).
//
//	a -RtR-> b -RtR-> x -RtR-> b       (b back to itself in two hops)
//	b -RtS-> c -RtS-> d -RtS-> e,  b -RtS-> c2 -RtS-> d
//
// Rows reach the closing expansion here, and the executor declines it there
// under both dialects (b repeats: not a strict linear chain), so under V1 the
// engine is held to never being wrong. Over an edge kind the kind table
// registers and no edge carries (RtQuiet), it answers without walking, under
// V1 with PostgreSQL's answer. Under Legacy every form declines.
func TestTryCypherBoundRootThreeStepSuffixFollowsTheDialect(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	ids := map[string]graph.ID{}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for _, n := range []struct {
			name string
			v    any
		}{{"a", 0}, {"b", 2}, {"x", 0}, {"c", 1}, {"c2", 3}, {"d", 0}, {"e", 0}} {
			created, err := tx.CreateNode(graph.NewProperties().Set("name", n.name).Set("v", n.v))
			if err != nil {
				return err
			}
			ids[n.name] = created.ID
		}
		for _, e := range []pathParityEdge{
			{"a", "b", "RtR"}, {"b", "x", "RtR"}, {"x", "b", "RtR"},
			{"b", "c", "RtS"}, {"c", "d", "RtS"}, {"d", "e", "RtS"}, {"b", "c2", "RtS"}, {"c2", "d", "RtS"},
			{"a", "e", "RtQuiet"},
		} {
			if _, err := tx.CreateRelationshipByIDs(ids[e.from], ids[e.to], graph.StringKind(e.kind), graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
	if err := pgDriver.DeleteRelationshipsByKinds(ctx, graph.Kinds{graph.StringKind("RtQuiet")}); err != nil {
		t.Fatalf("delete RtQuiet edges: %v", err)
	}
	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	names := map[graph.ID]string{}
	for name, id := range ids {
		names[id] = name
	}
	g := &pathParityGraph{pg: pgDriver, eng: eng, ids: ids, names: names}
	v1 := graphtest.TestDialect() == dialect.V1

	const suffix = `(b)-[:RtR*1..2]->(b)-[:RtS]->(c)-[:RtS]->(d)-[:RtS]->(e)`
	for _, tc := range []struct {
		query   string
		reached bool
	}{
		{`MATCH p = (a)-[:RtR]->` + suffix + ` RETURN p`, true},
		{`MATCH (a)-[:RtR]->` + suffix + ` RETURN e`, true},
		{`MATCH (a)-[:RtR]->` + suffix + ` WHERE c.v = 1 RETURN a`, true},
		{`MATCH p = (a)-[:RtQuiet]->` + suffix + ` RETURN p`, false},
		{`MATCH (a)-[:RtQuiet]->` + suffix + ` RETURN e`, false},
		{`MATCH (a)-[:RtQuiet]->` + suffix + ` WHERE c.v = 1 RETURN a`, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			switch {
			case !v1:
				g.assertAlwaysDeclines(t, tc.query)
				if _, err := g.oracleRows(t, tc.query); sqlstateClass(err) != "42" {
					t.Errorf("PostgreSQL returned error %v, want a class 42 SQLSTATE", err)
				}
			case tc.reached:
				if rows, err := g.oracleRows(t, tc.query); err != nil || len(rows) == 0 {
					t.Fatalf("PostgreSQL returned %v, error %v; the fixture must reach the suffix", rows, err)
				}
				g.assertNeverWrong(t, tc.query)
			default:
				g.assertServesOracle(t, tc.query)
			}
		})
	}
}
