// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTryCypherTranslationGapsAreDeclined runs a few of the shapes
// translationGapDiverges (package interpret) and the shortest-path endpoint
// rule decline: the engine leaves each to PostgreSQL, whose answer to dawgs'
// SQL is an error or rows other than the ones the Cypher asks for. The
// queries beside them, which dawgs translates as written, stay served.
// TestPlanDeclinesTranslationGaps has every shape.
func TestTryCypherTranslationGapsAreDeclined(t *testing.T) {
	nodes, edges := endpointSuffixFixture()
	g := seedEndpointSuffixGraph(t, nodes, edges)
	v1 := graphtest.TestDialect() == dialect.V1

	// PostgreSQL refuses the statement while analysing it.
	refused := []string{
		`MATCH (b {v: 99}) MATCH (b)-[:EndpointR*1..2]->(c {v: 2}) WHERE b.v = 99 RETURN b, c`,
		`MATCH (b:User) MATCH (b)-[:MemberOf*1..2]->(c:Group) WHERE c.v IN [] RETURN b, c`,
		`MATCH (a)-[:EndpointR]->(b)-[:EndpointR*1..2]->(c) WHERE a.v = 5 OR b.v = 99 OR c.v = 2 RETURN c`,
		// Walked from c, for its inline map.
		`MATCH (a)-[:EndpointR*1..]->(b)-[:EndpointT]->(c {v: 2}) WHERE a.v = 5 OR b.v = 99 OR c.v = 2 RETURN c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d)-[:EndpointU]->(e) WHERE e <> s RETURN e`,
		`MATCH shortestPath((s:User)-[:MemberOf*1..]->(t:Group)) WHERE s <> t WITH collect(s) AS k MATCH (u) WHERE u IN k RETURN u`,
		`MATCH (s:User) WHERE s.v = 99 OR (s)-[:MemberOf]->() WITH collect(s) AS k MATCH (u) WHERE u IN k RETURN u`,
		`MATCH (s)-[:MemberOf*1..2]->(t:Group) WHERE null RETURN s`,
		// The label on a is a condition that clause's walk cannot place.
		`MATCH (a) MATCH (b {v: 99}) MATCH (b)-[:EndpointR*1..2]->(c {v: 2}), (a:User)-[:MemberOf]->(d) RETURN c, d`,
		// No edge has the kind User, so the engine would have no row to fail on.
		`MATCH (a)-[r:User*1..]->(b) RETURN type(r)`,
		`MATCH (a)-[r:User*1..]->(b) WHERE r <> r OR id(a) = 1 RETURN b`,
		`MATCH (a)-[r:User*1..]->(b)-[s:MemberOf]->(c) WHERE s <> r RETURN b`,
	}
	// dawgs v1.0's jsonb comparison only.
	const idAfterItsStep = `MATCH (a:User) MATCH (b) WHERE b.v > id(a) RETURN b`
	// dawgs v0.x only, which does not split the AND after a top-level OR.
	const andAfterOr = `MATCH (x:User) WHERE x.name = 'u1' OR x.name = 'none' MATCH (a)-[:EndpointR]->(b)-[:EndpointR*1..2]->(c) WHERE a.v = 5 AND b.v = 99 AND c.v = 2 RETURN c`
	// dawgs v1.0 only, which carries a as its bare id into the second clause.
	const emptyIDList = `MATCH ()-[:MemberOf]->(a) MATCH (b:User) WHERE id(a) IN [] RETURN b`
	// dawgs v0.x only, which translates the selective clause first, and its OR
	// with it.
	const castBeforeOr = `MATCH (u:User) WHERE u.enabled AND u.owned MATCH (x {objectid: 'source'}) WHERE x.v = 5 OR x.v = 99 RETURN u`
	if v1 {
		refused = append(refused, idAfterItsStep, emptyIDList)
	} else {
		refused = append(refused, andAfterOr, castBeforeOr)
	}
	for _, query := range refused {
		t.Run(query, func(t *testing.T) {
			g.assertAlwaysDeclines(t, query)
			if _, err := g.oracleRows(t, query); sqlstateClass(err) != "42" {
				t.Errorf("PostgreSQL returned error %v, want a class 42 SQLSTATE", err)
			}
		})
	}

	// u2 and u3 are both User and Group, and the names are compared after the
	// search has met them: an error of the search itself.
	const sharedEnd = `MATCH shortestPath((s:User)-[:MemberOf*1..]->(t:Group)) WHERE (s.name = 'u1' AND t.name = 'g1') RETURN s, t`
	t.Run(sharedEnd, func(t *testing.T) {
		g.assertAlwaysDeclines(t, sharedEnd)
		if _, err := g.oracleRows(t, sharedEnd); err == nil || !strings.Contains(err.Error(), "22023") {
			t.Errorf("PostgreSQL returned error %v, want SQLSTATE 22023", err)
		}
	})

	// PostgreSQL answers with other rows. row is one that differs:
	// the Cypher asks for it and PostgreSQL leaves it out, or (extra) the
	// reverse.
	type otherRows struct {
		query, row string
		extra      bool
	}
	idInList := fmt.Sprintf(`MATCH ()-[:MemberOf]->(a) MATCH (b:User) WHERE id(a) IN [%d] RETURN b`, g.ids["g1"])
	const suffixBeforeOr = `MATCH (a)-[:EndpointR*1..2]->(b)-[:EndpointT]->(c) WHERE a.v = 99 AND b.v = 2 MATCH (x {objectid: 'source'}) WHERE x.v = 5 OR x.v = 99 RETURN c`
	perDialect := otherRows{suffixBeforeOr, "node:d2", true}
	if v1 {
		perDialect = otherRows{idInList, "node:u1", false}
	}
	for _, tc := range []otherRows{
		perDialect,
		// p0 has an EndpointR edge, so the NOT rules it out.
		{`MATCH (n) WHERE (n.v = 99 OR (n)-[:EndpointT]->()) AND NOT (n)-[:EndpointR]->() RETURN n`, "node:p0", true},
		// u1 has no incoming edge, which is what the search tests.
		{`MATCH shortestPath((s:User)-[:MemberOf*1..]->(t)) WHERE (t)<-[:MemberOf]-() RETURN s, t`, "node:u1 | node:g1", false},
		{`MATCH shortestPath((s:User)-[:MemberOf*1..]->(t)) WHERE s <> t AND t:Group AND (t.v = 99 OR (t)<-[:MemberOf]-()) RETURN s, t`, "node:u1 | node:g1", false},
		{`MATCH shortestPath((s)-[:MemberOf*1..]->(t)) WHERE s <> t AND (s:User AND t:Group) RETURN s, t`, "node:u1 | node:g1", false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			g.assertAlwaysDeclines(t, tc.query)
			rows, err := g.oracleRows(t, tc.query)
			if err != nil {
				t.Fatalf("PostgreSQL: %v", err)
			}
			if got := strings.Contains(strings.Join(rows, "\n")+"\n", tc.row+"\n"); got != tc.extra {
				t.Errorf("PostgreSQL returns %v; has %s: %v, want %v", rows, tc.row, got, tc.extra)
			}
		})
	}

	served := []string{
		`MATCH (b {v: 99}) MATCH (b)-[:EndpointR*1..2]->(c {v: 2}) RETURN b, c`,
		`MATCH (a)-[:EndpointR]->(b)-[:EndpointR*1..2]->(c) WHERE b.v = 99 OR c.v = 2 RETURN c`,
		`MATCH (s)-[:EndpointR*1..2]->(g)-[:EndpointT]->(d)-[:EndpointU]->(e) WHERE d <> s RETURN e`,
		`MATCH shortestPath((s:User)-[:MemberOf*1..]->(t:Group)) WHERE s <> t RETURN s, t`,
		`MATCH (s:User)-[:MemberOf*1..2]->(t:Group) WHERE null RETURN s`,
		`MATCH (a:User) MATCH (b) WHERE b.v > id(a) + 1 RETURN b`,
		`MATCH (n) WHERE n.v = 99 AND NOT (n)-[:EndpointR]->() RETURN n`,
		`MATCH (s:User) WHERE (s)-[:MemberOf]->() WITH collect(s) AS k MATCH (u) WHERE u IN k RETURN u`,
		`MATCH shortestPath((s:User)-[:MemberOf*1..]->(t:Group)) WHERE s <> t AND (t)<-[:MemberOf]-() RETURN s, t`,
		`MATCH shortestPath((s)-[:MemberOf*1..]->(t)) WHERE s <> t AND s:User AND t:Group RETURN s, t`,
		`MATCH shortestPath((s:User)-[:MemberOf*1..]->(t:Group)) WHERE s.name = 'u1' AND t.name = 'g1' RETURN s, t`,
	}
	served = append(served,
		fmt.Sprintf(`MATCH ()-[:MemberOf]->(a) WHERE id(a) IN [%d] MATCH (b:User) RETURN b`, g.ids["g1"]),
		fmt.Sprintf(`MATCH ()-[:MemberOf]->(a) MATCH (b:User) WHERE id(a) = %d RETURN b`, g.ids["g1"]),
		fmt.Sprintf(`MATCH ()-[:MemberOf]->(a) MATCH (b:User) WHERE id(a) IN [%d] RETURN a, b`, g.ids["g1"]),
		`MATCH (a) MATCH (b {v: 99}) MATCH (b)-[:EndpointR*1..2]->(c {v: 2}), (a)-[:MemberOf]->(d) RETURN c, d`,
		`MATCH (a:User) MATCH (b {v: 99}) MATCH (b)-[:EndpointR*1..2]->(c {v: 2}), (a)-[:MemberOf]->(d:Group) RETURN c, d`,
		`MATCH p = (a)-[r:User*1..]->(b) RETURN p`,
		`MATCH (a)-[r:User*1..]->(b) RETURN r`,
		`MATCH (a)-[r:User*1..]->(b) RETURN count(r)`,
		// A second clause that is no more selective than the first stays
		// second, and a selective one goes ahead of the OR.
		`MATCH (a)-[:EndpointR*1..2]->(b)-[:EndpointT]->(c) WHERE a.v = 99 AND b.v = 2 MATCH (x:User) WHERE x.name = 'u1' OR x.name = 'u2' RETURN c, x`,
		`MATCH (x:User) WHERE x.name = 'u1' OR x.name = 'u2' MATCH (a {objectid: 'source'})-[:EndpointR*1..2]->(b)-[:EndpointT]->(c) WHERE a.v = 99 AND b.v = 2 RETURN c, x`,
	)
	if v1 {
		served = append(served, andAfterOr, castBeforeOr, suffixBeforeOr)
	} else {
		served = append(served, idAfterItsStep, emptyIDList, idInList)
	}
	for _, query := range served {
		t.Run(query, func(t *testing.T) { g.assertServesOracle(t, query) })
	}
}
