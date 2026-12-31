// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"slices"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// planAs parses query and plans it against snap under d.
func planAs(t *testing.T, snap *snapshot.View, query string, d dialect.Dialect) (*Query, bool) {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", query, err)
	}
	return Plan(rq, snap, d)
}

// TestPlanUnregisteredEdgeKind pins what a relationship pattern naming a kind
// the kind table does not hold plans to. dawgs v0.x fails such a query, so
// dialect.Legacy always declines. dawgs v1.0 drops the unknown names from the
// pattern's kind list, so dialect.V1 plans it and reports the names for the
// caller to confirm. Everywhere else an unknown name still declines.
func TestPlanUnregisteredEdgeKind(t *testing.T) {
	snap := buildAbsentKindFixture(t, 3)

	for _, tc := range []struct {
		name  string
		query string
		// names is Query.UnregisteredEdgeKinds under dialect.V1; nil means
		// dialect.V1 declines the query too.
		names []string
	}{
		{
			name:  "one of two kinds",
			query: `MATCH (u:User)-[:MemberOf|NoSuchKind]->(g:Group) RETURN u`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "the only kind",
			query: `MATCH (u:User)-[:NoSuchKind]->(g:Group) RETURN u`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "variable-length",
			query: `MATCH (u:User)-[:NoSuchKind*1..]->(g:Group) RETURN u`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "zero-length",
			query: `MATCH (g:Group)-[:NoSuchKind*0..]->(x) RETURN x`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "each name once, across steps and a pattern predicate",
			query: `MATCH (u:User)-[:MemberOf|NoSuchKind]->(g:Group)-[:OtherMissing|NoSuchKind]->(x) WHERE NOT (u)-[:ThirdMissing|NoSuchKind]->(x) RETURN u`,
			names: []string{"NoSuchKind", "OtherMissing", "ThirdMissing"},
		},
		{
			name:  "optional match",
			query: `MATCH (u:User) OPTIONAL MATCH (u)-[:NoSuchKind]->(g:Group) RETURN u, g`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "after a WITH",
			query: `MATCH (u:User)-[:MemberOf]->(g:Group) WITH g MATCH (a)-[:NoSuchKind]->(b) RETURN b`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "pattern predicate only",
			query: `MATCH (u:User) WHERE NOT (u)-[:NoSuchKind]->() RETURN u`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "shortestPath, one of two kinds",
			query: `MATCH p = shortestPath((u:User)-[:MemberOf|NoSuchKind*1..]->(g:Group)) WHERE u <> g RETURN p`,
			names: []string{"NoSuchKind"},
		},
		{
			name:  "allShortestPaths, one of two kinds",
			query: `MATCH p = allShortestPaths((u:User)-[:MemberOf|NoSuchKind*1..]->(g:Group)) WHERE u <> g RETURN p`,
			names: []string{"NoSuchKind"},
		},

		// dawgs v1.0.0 can hand its all-shortest-paths search an empty kind
		// list here, which the search reads as every kind.
		{
			name:  "shortestPath, the only kind",
			query: `MATCH p = shortestPath((u:User)-[:NoSuchKind*1..]->(g:Group)) WHERE u <> g RETURN p`,
		},
		{
			name:  "allShortestPaths, every kind",
			query: `MATCH p = allShortestPaths((u:User)-[:NoSuchKind|OtherMissing*1..]->(g:Group)) WHERE u <> g RETURN p`,
		},
		{
			name:  "node label",
			query: `MATCH (u:NoSuchKind)-[:MemberOf]->(g:Group) RETURN u`,
		},
		{
			name:  "node label the query also uses as a relationship kind",
			query: `MATCH (u:NoSuchKind)-[:MemberOf|NoSuchKind]->(g:Group) RETURN u`,
		},
		{
			name:  "kind matcher on the relationship",
			query: `MATCH (u:User)-[r:MemberOf|NoSuchKind]->(g:Group) WHERE r:NoSuchKind RETURN u`,
		},
		{
			name:  "kind matcher on a node",
			query: `MATCH (u:User)-[:MemberOf|NoSuchKind]->(g:Group) WHERE NOT g:NoSuchKind RETURN u`,
		},
		{
			name:  "label inside a pattern predicate",
			query: `MATCH (u:User) WHERE NOT (u)-[:MemberOf]->(:NoSuchKind) RETURN u`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := planAs(t, snap, tc.query, dialect.Legacy); ok {
				t.Errorf("Plan under dialect.Legacy = ok, want declined\nquery: %s", tc.query)
			}
			q, ok := planAs(t, snap, tc.query, dialect.V1)
			if ok != (tc.names != nil) {
				t.Fatalf("Plan under dialect.V1 ok = %v, want %v\nquery: %s", ok, tc.names != nil, tc.query)
			}
			if ok && !slices.Equal(q.UnregisteredEdgeKinds, tc.names) {
				t.Errorf("UnregisteredEdgeKinds = %v, want %v\nquery: %s", q.UnregisteredEdgeKinds, tc.names, tc.query)
			}
		})
	}
}

// TestPlanRegisteredEdgeKindsReportNothing: a kind the table holds needs no
// confirming, whether or not an edge carries it.
func TestPlanRegisteredEdgeKindsReportNothing(t *testing.T) {
	snap := buildAbsentKindFixture(t, 3)
	const query = `MATCH (u:User)-[:MemberOf|ProtectAdminGroups]->(g:Group) RETURN u`
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		q, ok := planAs(t, snap, query, d)
		if !ok {
			t.Fatalf("Plan under %v declined, want served", d)
		}
		if len(q.UnregisteredEdgeKinds) != 0 {
			t.Errorf("UnregisteredEdgeKinds under %v = %v, want none", d, q.UnregisteredEdgeKinds)
		}
	}
}

// TestExecuteUnregisteredEdgeKind runs the plans of
// TestPlanUnregisteredEdgeKind: an unregistered kind matches no edge, exactly
// like a registered one no edge carries, and never reads as "any kind".
func TestExecuteUnregisteredEdgeKind(t *testing.T) {
	const users = 50
	snap := buildAbsentKindFixture(t, users)
	// One unit of work: an answer that needs no edge must not walk any.
	tight := Budgets{MaxRows: 1000, MaxWork: 1}

	for _, tc := range []struct {
		name   string
		query  string
		budget Budgets
		rows   int
	}{
		{"beside a present kind", `MATCH (u:User)-[:MemberOf|NoSuchKind]->(g:Group) RETURN u`, generousBudget, users},
		{"alone", `MATCH (u:User)-[:NoSuchKind]->(g:Group) RETURN u`, tight, 0},
		{"alone, unlabelled ends", `MATCH (a)-[:NoSuchKind]->(b) RETURN a`, tight, 0},
		{"alone, undirected", `MATCH (a)-[:NoSuchKind]-(b) RETURN a`, tight, 0},
		{"alone, variable-length", `MATCH (u:User)-[:NoSuchKind*1..]->(g:Group) RETURN u`, tight, 0},
		{"variable-length beside a present kind", `MATCH (u:User)-[:MemberOf|NoSuchKind*1..]->(g:Group) RETURN u`, generousBudget, users},
		{"zero-length", `MATCH (g:Group)-[:NoSuchKind*0..]->(x) RETURN x`, generousBudget, 1},
		{"later step", `MATCH (u:User)-[:MemberOf]->(g:Group)-[:NoSuchKind]->(x) RETURN u`, tight, 0},
		{"optional match", `MATCH (u:User) OPTIONAL MATCH (u)-[:NoSuchKind]->(g:Group) RETURN u, g`, generousBudget, users},
		{"pattern predicate", `MATCH (u:User) WHERE (u)-[:NoSuchKind]->() RETURN u`, generousBudget, 0},
		{"negated pattern predicate", `MATCH (u:User) WHERE NOT (u)-[:NoSuchKind]->() RETURN u`, generousBudget, users},
		{"negated pattern predicate beside a present kind", `MATCH (u:User) WHERE NOT (u)-[:MemberOf|NoSuchKind]->() RETURN u`, generousBudget, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, ok := planAs(t, snap, tc.query, dialect.V1)
			if !ok {
				t.Fatalf("Plan declined\nquery: %s", tc.query)
			}
			rs, err := Execute(&Env{Dialect: dialect.V1, Snap: snap, CaseMapping: CaseMappingUnicode}, q, tc.budget)
			if err != nil {
				t.Fatalf("Execute: %v\nquery: %s", err, tc.query)
			}
			if len(rs.Rows) != tc.rows {
				t.Errorf("got %d rows, want %d\nquery: %s", len(rs.Rows), tc.rows, tc.query)
			}
		})
	}
}
