// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// orderByNameFixture: four groups whose v is 5, a stored null, absent and 1,
// and four users with 1..4 memberships each group's way.
func orderByNameFixture(t *testing.T) *snapshot.View {
	t.Helper()
	const (
		kUser, kGroup snapshot.KindID = 1, 2
		kMemberOf     snapshot.KindID = 10
	)
	nodes := []execNodeSpec{
		{1, []snapshot.KindID{kUser}, map[string]any{"name": "u1"}},
		{2, []snapshot.KindID{kUser}, map[string]any{"name": "u2"}},
		{3, []snapshot.KindID{kUser}, map[string]any{"name": "u3"}},
		{4, []snapshot.KindID{kUser}, map[string]any{"name": "u4"}},
		{11, []snapshot.KindID{kGroup}, map[string]any{"name": "g1", "v": 5}},
		{12, []snapshot.KindID{kGroup}, map[string]any{"name": "g2", "v": nil}},
		{13, []snapshot.KindID{kGroup}, map[string]any{"name": "g3"}},
		{14, []snapshot.KindID{kGroup}, map[string]any{"name": "g4", "v": 1}},
	}
	edges := []execEdgeSpec{
		{100, 1, 11, kMemberOf},
		{101, 1, 12, kMemberOf}, {102, 2, 12, kMemberOf},
		{103, 1, 13, kMemberOf}, {104, 2, 13, kMemberOf}, {105, 3, 13, kMemberOf},
		{106, 1, 14, kMemberOf}, {107, 2, 14, kMemberOf}, {108, 3, 14, kMemberOf}, {109, 4, 14, kMemberOf},
	}
	return buildExecSnapshot(t, map[snapshot.KindID]string{kUser: "User", kGroup: "Group", kMemberOf: "MemberOf"}, nodes, edges)
}

// TestPlanDeclinesOrderByNameDAWGSResolvesElsewhere: planOrder resolves a
// bare ORDER BY name to the RETURN item carrying that name. dawgs does not.
// A name the MATCH or WITH scope binds -- a node, an edge, a carried COUNT
// or constant -- sorts by that binding whatever a RETURN alias of the same
// name projects (`RETURN g.v AS g ORDER BY g` is `order by s0.n0`, the
// node), and any other name is emitted as the unquoted output alias, which
// PostgreSQL folds to lower case. (A path variable is emitted as the alias,
// which the engine also sorts by; declining it is a deliberate
// over-decline.) The engine therefore served a different sort key --
// different rows under LIMIT -- or served where PostgreSQL rejects the SQL:
// a shadowed aggregate (42803), a shadowed DISTINCT key (42P10), two
// aliases that fold together (42702). Each such query must decline; the
// shapes where both readings agree must still plan.
func TestPlanDeclinesOrderByNameDAWGSResolvesElsewhere(t *testing.T) {
	snap := orderByNameFixture(t)
	const chain = `MATCH (u:User)-[:MemberOf]->(g:Group) `
	const counted = chain + `WITH g, count(u) AS c `

	declined := []string{
		// A MATCH variable shadowed by a RETURN alias.
		`MATCH (g:Group) RETURN g.v AS g ORDER BY g`,
		`MATCH (g:Group) RETURN g.v AS g ORDER BY g LIMIT 1`,
		`MATCH (g:Group) RETURN g.v AS g ORDER BY g DESC`,
		`MATCH (g:Group) RETURN id(g) AS g ORDER BY g DESC`,
		`MATCH (g:Group) RETURN DISTINCT g.v AS g ORDER BY g`,
		chain + `RETURN g.v AS u ORDER BY u LIMIT 3`,
		chain + `RETURN g.name AS name, g.v AS u ORDER BY u DESC LIMIT 3`,
		chain + `RETURN g.name AS name, id(u) AS g ORDER BY g DESC LIMIT 2`,
		`MATCH (u:User)-[r:MemberOf]->(g:Group) RETURN id(g) AS r ORDER BY r DESC LIMIT 3`,
		`MATCH p = (u:User)-[:MemberOf]->(g:Group) RETURN id(u) AS p ORDER BY p`,
		// ... and one an aggregate folds (pg: 42803, not grouped).
		chain + `RETURN count(u) AS u ORDER BY u`,
		chain + `RETURN g, count(u) AS u ORDER BY u DESC`,
		// A carried COUNT or constant shadowed by a RETURN alias.
		counted + `RETURN g, g.v AS c ORDER BY c`,
		counted + `RETURN g, g.v AS c ORDER BY c DESC`,
		counted + `RETURN g.name AS name, g.v AS c ORDER BY c LIMIT 2`,
		counted + `RETURN g.name AS name, g.v AS c ORDER BY c DESC LIMIT 1`,
		counted + `RETURN c AS n, g.v AS c ORDER BY c`,
		counted + `RETURN DISTINCT g.v AS c ORDER BY c`,
		counted + `RETURN g.v AS g ORDER BY g`,
		counted + `RETURN g.v AS g ORDER BY g DESC LIMIT 2`,
		`MATCH (g:Group) WITH g, 1 AS k RETURN g.v AS k ORDER BY k`,
		// Two output columns PostgreSQL folds to the same name (42702).
		`MATCH (g:Group) RETURN g.v AS x, id(g) AS X ORDER BY X DESC`,
		`MATCH (g:Group) RETURN id(g) AS x, g.v AS X ORDER BY x DESC`,
		chain + `RETURN g, count(u) AS c, count(DISTINCT u) AS C ORDER BY c DESC`,
		// A deliberate over-decline: c is the carried COUNT and a bare RETURN
		// item, so dawgs sorts by the binding and PostgreSQL accepts the
		// query, but a second alias folds to the same output name and the
		// plan-time check does not tell the two readings apart.
		counted + `RETURN c, g.v AS C ORDER BY c`,
		// A parenthesised name: dawgs rewrites only a bare identifier to the
		// projection, so `ORDER BY (i)` is emitted as `order by (i0)`, a
		// column that does not exist (42703).
		`MATCH (g:Group) RETURN id(g) AS i ORDER BY (i)`,
		`MATCH (g:Group) RETURN g, id(g) AS i ORDER BY (i) LIMIT 1`,
		`MATCH (g:Group) RETURN g.v AS gv ORDER BY ((gv)) DESC`,
		chain + `RETURN g, count(u) AS c ORDER BY (c)`,
		`MATCH (g:Group) RETURN count(g) AS c ORDER BY (c)`,
		counted + `RETURN g, c ORDER BY (c)`,
		// A name PostgreSQL reserves, emitted unquoted: a syntax error (42601)
		// or, for the reserved words that are SQL value functions (user,
		// current_date, true), a constant sort key.
		`MATCH (g:Group) RETURN id(g) AS select ORDER BY select`,
		`MATCH (g:Group) RETURN id(g) AS table ORDER BY table`,
		`MATCH (g:Group) RETURN id(g) AS group ORDER BY group DESC`,
		`MATCH (g:Group) RETURN id(g) AS SELECT ORDER BY SELECT`,
		`MATCH (g:Group) RETURN count(g) AS select ORDER BY select`,
		`MATCH (g:Group) RETURN g.v AS user ORDER BY user`,
		`MATCH (g:Group) RETURN g.v AS left ORDER BY left LIMIT 2`,
	}
	served := []string{
		counted + `RETURN g, c ORDER BY c`,
		counted + `RETURN g, c ORDER BY c DESC LIMIT 2`,
		counted + `RETURN g ORDER BY c DESC`,
		counted + `RETURN g.name AS g ORDER BY c`,
		chain + `RETURN g.name AS name, count(u) AS c ORDER BY c DESC`,
		chain + `RETURN g, count(u) AS g2 ORDER BY g2 DESC`,
		`MATCH (g:Group) RETURN g.v AS gv ORDER BY gv`,
		`MATCH (g:Group) RETURN g.v AS g ORDER BY g.v`,
		`MATCH (g:Group) RETURN id(g) AS i ORDER BY i DESC`,
		// A keyword PostgreSQL does not reserve is an ordinary column name.
		`MATCH (g:Group) RETURN id(g) AS name ORDER BY name`,
		`MATCH (g:Group) RETURN id(g) AS value ORDER BY value DESC`,
	}

	plans := func(query string) bool {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", query, err)
		}
		_, ok := Plan(rq, snap, dialect.Legacy)
		return ok
	}
	for _, query := range declined {
		if plans(query) {
			t.Errorf("planned, want a decline: %s", query)
		}
	}
	for _, query := range served {
		if !plans(query) {
			t.Errorf("declined, want it planned: %s", query)
		}
	}
}

// TestPlanDeclinesShadowedBindingUnderV1: after an item aliased with the name
// of a binding it does not project, dawgs v1.0 resolves a later reference to
// that binding -- in a later item, an aggregate's argument or the ORDER BY
// -- to the alias's identifier, which no FROM clause names (42P01, or 42703
// in a column position), whatever the data. Each such query declines under
// dialect.V1 and plans under dialect.Legacy, where dawgs v0.x keeps the
// binding. A reference before the shadowing item, an alias of a variable as
// itself, a path alias, or no later reference at all plans under both.
func TestPlanDeclinesShadowedBindingUnderV1(t *testing.T) {
	snap := orderByNameFixture(t)
	const chain = `MATCH (u:User)-[:MemberOf]->(g:Group) `

	plans := func(query string, d dialect.Dialect) bool {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", query, err)
		}
		_, ok := Plan(rq, snap, d)
		return ok
	}
	// legacy marks the shapes dialect.Legacy plans; it declines the others
	// for reasons of its own.
	for _, tc := range []struct {
		query  string
		legacy bool
	}{
		{`MATCH (g:Group) RETURN g.v AS g ORDER BY g.v`, true},
		{`MATCH (g:Group) RETURN g.v AS g ORDER BY g.v DESC LIMIT 1`, true},
		{`MATCH (g:Group) RETURN g.v AS g, g.name AS n`, true},
		{chain + `RETURN g.name AS u, count(u) AS c ORDER BY c`, true},
		{chain + `RETURN g.name AS u, count(u) AS c`, true},
		{`MATCH (u:User)-[r:MemberOf]->(g:Group) RETURN u.name AS r, type(r) AS t`, true},
		{chain + `WITH g, count(u) AS c RETURN g.name AS c, c + 1 AS d`, false},
		{`MATCH (g:Group) WITH g.v AS g, g.name AS n RETURN g, n`, false},
	} {
		if plans(tc.query, dialect.V1) {
			t.Errorf("v1 planned, want a decline: %s", tc.query)
		}
		if tc.legacy && !plans(tc.query, dialect.Legacy) {
			t.Errorf("legacy declined, want a plan: %s", tc.query)
		}
	}
	for _, query := range []string{
		`MATCH (g:Group) RETURN g.name AS n, g.v AS g`,
		`MATCH (g:Group) RETURN g AS g ORDER BY g.v`,
		`MATCH (g:Group) RETURN g.v AS gv ORDER BY g.v`,
		`MATCH (g:Group) RETURN g.v AS g`,
		chain + `RETURN u.name AS g, count(u) AS c ORDER BY c`,
		`MATCH p = (u:User)-[:MemberOf]->(g:Group) RETURN p AS p`,
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			if !plans(query, d) {
				t.Errorf("%v declined, want a plan: %s", d, query)
			}
		}
	}
}

// TestShadowedBindingReferencedV1ReadsWithProjections calls the rule on WITH
// projections directly: planWith serves no WITH item but a variable, a
// constant or an aggregate today, so no shadowing WITH reaches it through
// Plan, and the rule keeps a wider planWith from serving one.
func TestShadowedBindingReferencedV1ReadsWithProjections(t *testing.T) {
	known := map[string]symKind{"g": symNode, "u": symNode, "r": symEdge, "p": symPath}
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{`MATCH (g) WITH g.v AS g, g.name AS n RETURN g, n`, true},
		{`MATCH (u)-[r]->(g) WITH g.name AS u, count(u) AS c RETURN u, c`, true},
		{`MATCH (u)-[r]->(g) WITH u.name AS r, type(r) AS t RETURN r, t`, true},
		{`MATCH (g) WITH g.name AS n, g.v AS g RETURN g, n`, false},
		{`MATCH (g) WITH g AS g, g.name AS n RETURN g, n`, false},
		{`MATCH p = (g)-[r]->(u) WITH length(p) AS p, nodes(p) AS n RETURN p, n`, false},
	} {
		rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", tc.query, err)
		}
		with := rq.SingleQuery.MultiPartQuery.Parts[0].With
		if got := shadowedBindingReferencedV1(known, with.Projection); got != tc.want {
			t.Errorf("%s: shadowedBindingReferencedV1 = %v, want %v", tc.query, got, tc.want)
		}
	}
}
