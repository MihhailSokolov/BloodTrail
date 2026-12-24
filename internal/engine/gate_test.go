// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql"
	"github.com/specterops/dawgs/cypher/models/pgsql/translate"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// corpusAggregationQueryText mirrors interpret/plan_test.go's unexported
// corpusAggregationQuery constant byte for byte (that file's own doc names
// it as a query migrated from BloodHound's real analysis-query corpus): it
// cannot be imported directly (unexported, and defined in a _test.go file,
// so invisible outside package interpret even if exported), so the literal
// is duplicated here. This is the "corpus aggregation query"
// fixture -- WITH DISTINCT/COUNT/ORDER BY/LIMIT over a MemberOf|AdminTo
// traversal -- and is expected to pass the gate (dawgs' own pg translator
// accepts it, since it is real BloodHound query shape, not a shape
// BloodTrail's interpreter merely happens to accept).
const corpusAggregationQueryText = `MATCH (u:User)
WHERE u.hasspn = true
  AND u.enabled = true
  AND NOT u.objectid ENDS WITH '-502'
  AND NOT COALESCE(u.gmsa, false) = true
  AND NOT COALESCE(u.msa, false) = true
MATCH (u)-[:MemberOf|AdminTo*1..]->(c:Computer)
WITH DISTINCT u, COUNT(c) AS adminCount
RETURN u
ORDER BY adminCount DESC
LIMIT 100`

// gateTestKinds registers every kind name this file's test corpus
// references: User/Group/Computer as node labels, MemberOf/AdminTo as
// relationship types. "Missing" is deliberately never registered here, so
// the unknown-kind test case below has something real to fail on.
var gateTestKinds = map[snapshot.KindID]string{
	1: "User",
	2: "Group",
	3: "Computer",
	4: "MemberOf",
	5: "AdminTo",
}

// gateTestSnapshot builds the shared snapshot translateGateOK's tests run
// against. translate.Translate itself never reads node/edge data -- only
// kind *names*, via the KindMapper -- so a couple of nodes and one edge are
// enough to exercise the mapper realistically without needing a graph shape
// tailored to each individual query.
func gateTestSnapshot(t *testing.T) *snapshot.Snapshot {
	t.Helper()
	return buildCypherTestSnapshot(t, gateTestKinds,
		[]cypherTestNode{
			{id: 10, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "alice"}},
			{id: 20, kinds: []snapshot.KindID{2}},
		},
		[]cypherTestEdge{
			{id: 100, start: 10, end: 20, kind: 4},
		},
	)
}

// --- translateGateOK ---------------------------------------------------

func TestTranslateGateOK(t *testing.T) {
	snap := gateTestSnapshot(t)
	v1 := graphtest.TestDialect() == dialect.V1

	tests := []struct {
		name string
		text string
		want bool
	}{
		// MERGE is a write clause dawgs' own translator has no read-serving
		// case for (its cypher.Merge branch is create-only plumbing) --
		// unable to translate cypher type *cypher.Merge.
		{"merge unsupported", `MERGE (n) RETURN n`, false},
		// keys() has no pgsql translation -- unknown function.
		{"unknown function", `MATCH (n) RETURN keys(n)`, false},
		// "Missing" is not in gateTestKinds -- our own snapshotKindMapper
		// fails MapKinds before the query ever reaches pg's own type
		// checker.
		{"unknown kind", `MATCH (n:Missing) RETURN n`, false},
		// COALESCE(n.a, false) types as boolean under dawgs v0.x; comparing
		// it to the string literal 'x' is a type mismatch pgsql's own
		// type-checker rejects. dawgs v1.0 types coalesce() jsonb and
		// translates it (`coalesce(...)::jsonb = to_jsonb('x'::text)`); the
		// planner declines it (TestPlanDeclinesV1GateShapes).
		{"coalesce type mismatch", `MATCH (n) WHERE COALESCE(n.a, false) = 'x' RETURN n`, v1},
		// RETURN * has no pgsql translation under dawgs v0.x -- unsupported
		// projection shape. dawgs v1.0 projects every bound variable; the
		// planner declines it.
		{"return star", `MATCH (n) RETURN *`, v1},

		{"simple predicate", `MATCH (n:User) WHERE n.name = 'x' RETURN n`, true},
		{"shortest path", `MATCH p=shortestPath((s:User)-[:MemberOf*1..]->(t:Group)) WHERE s<>t RETURN p`, true},
		{"corpus aggregation", corpusAggregationQueryText, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.text)
			if err != nil {
				t.Fatalf("ParseCypher(%q): %v", tc.text, err)
			}
			if got := translateGateOK(context.Background(), rq, snapshot.NewView(snap), graphtest.TestDialect()); got != tc.want {
				t.Fatalf("translateGateOK(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

// TestPlanDeclinesV1GateShapes pins the planner's answer for the two
// TestTranslateGateOK shapes dawgs v1.0 translates and v0.x does not: a
// boolean coalesce() against a string, and RETURN *. Neither is served under
// either dialect, so PostgreSQL answers them.
func TestPlanDeclinesV1GateShapes(t *testing.T) {
	view := snapshot.NewView(gateTestSnapshot(t))
	for _, text := range []string{
		`MATCH (n) WHERE COALESCE(n.a, false) = 'x' RETURN n`,
		`MATCH (n) RETURN *`,
	} {
		rq, err := frontend.ParseCypher(frontend.NewContext(), text)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", text, err)
		}
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			if _, ok := interpret.Plan(rq, view, d); ok {
				t.Errorf("Plan(%q, %v) served, want a decline", text, d)
			}
		}
	}
}

// TestTranslateGateAllShortestSemantics pins, per dialect, which answer
// PostgreSQL gives each allShortestPaths shape, read off the translation the
// way TryCypher reads it. A case runs only against the dawgs it describes:
// the translation it classifies is the linked translator's own.
//
// Legacy (dawgs v0.x): dawgs hands bidirectional_asp_harness a pair filter
// (per-pair resolution) only for property or id constraints on both
// endpoints, and otherwise stops at the query's overall shortest length.
// Each classification matches what PostgreSQL returned for the same shape in
// integration/shortest_path_level_integration_test.go.
//
// V1 (dawgs v1.0): every all-shortest-paths function the translator emits
// answers per pair (the table above harnessSemantics), except a
// bidirectional_asp_harness that can return a path of more than one hop,
// whose answer the engine does not reproduce. The function names are
// matched as strings, since v1.0 alone defines most of them; where v1.0.0 and
// v1.0.2 translate a shape differently, the case lists both.
func TestTranslateGateAllShortestSemantics(t *testing.T) {
	snap := gateTestSnapshot(t)
	linked := graphtest.TestDialect()
	version, _ := dialect.LinkedDawgsVersion()

	type v1Want struct {
		fns  []string
		want allShortestSemantics
	}
	tests := []struct {
		name    string
		dialect dialect.Dialect
		text    string
		want    allShortestSemantics
		// v1 holds a V1 case's expectations by the dawgs version that
		// introduced them: each applies until a later entry replaces it, and
		// "" from the first. A new dawgs release therefore gets its
		// predecessor's, and fails here only if it translates differently.
		v1 map[string]v1Want
	}{
		{name: "no path", dialect: dialect.Legacy, text: `MATCH (n:User) RETURN n`, want: allShortestNone},
		{name: "shortestPath is not allShortestPaths", dialect: dialect.Legacy, text: `MATCH p = shortestPath((s:User)-[:MemberOf*1..]->(e:Group)) RETURN p`, want: allShortestNone},
		{name: "kind-only endpoints", dialect: dialect.Legacy, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) RETURN p`, want: allShortestOverall},
		{name: "property roots, kind-only terminals", dialect: dialect.Legacy, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE s.name IN ['a', 'b'] RETURN p`, want: allShortestOverall},
		{name: "kind-only roots, property terminal", dialect: dialect.Legacy, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE e.name = 'x' RETURN p`, want: allShortestOverall},
		{name: "property constraints on both endpoints", dialect: dialect.Legacy, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE s.name IN ['a', 'b'] AND e.name = 'x' RETURN p`, want: allShortestPerPair},
		{name: "unconstrained roots", dialect: dialect.Legacy, text: `MATCH p = allShortestPaths((s)-[:MemberOf*1..]->(e:Group)) WHERE e.name = 'x' RETURN p`, want: allShortestOverall},
		{
			name:    "both semantics in one query",
			dialect: dialect.Legacy,
			text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE s.name = 'a' AND e.name = 'x'
			 MATCH q = allShortestPaths((u:User)-[:MemberOf*1..]->(g:Group))
			 RETURN p, q`,
			want: allShortestMixed,
		},

		{name: "v1/no path", dialect: dialect.V1, text: `MATCH (n:User) RETURN n`,
			v1: map[string]v1Want{"": {fns: nil, want: allShortestNone}}},
		{name: "v1/shortestPath is not allShortestPaths", dialect: dialect.V1, text: `MATCH p = shortestPath((s:User)-[:MemberOf*1..]->(e:Group)) RETURN p`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_sp_harness_v2"}, want: allShortestNone}}},
		{name: "v1/kind-only endpoints", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) RETURN p`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_asp_harness_v2"}, want: allShortestPerPair}}},
		{name: "v1/property roots, kind-only terminals", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE s.name IN ['a', 'b'] RETURN p`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_asp_harness_v2"}, want: allShortestPerPair}}},
		{name: "v1/kind-only roots, property terminal", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE e.name = 'x' RETURN p`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_asp_harness_v2"}, want: allShortestPerPair}}},
		{name: "v1/property constraints on both endpoints", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE s.name IN ['a', 'b'] AND e.name = 'x' RETURN p`,
			v1: map[string]v1Want{
				"v1.0.0": {fns: []string{"unidirectional_asp_harness_v2"}, want: allShortestPerPair},
				"v1.0.2": {fns: []string{"all_shortest_paths_dag_v2"}, want: allShortestPerPair},
			}},
		{name: "v1/id-bound endpoints", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s)-[:MemberOf*1..]->(e)) WHERE id(s) IN [10, 11] AND id(e) = 20 RETURN p`,
			v1: map[string]v1Want{
				"v1.0.0": {fns: []string{"unidirectional_asp_harness_v2"}, want: allShortestPerPair},
				"v1.0.2": {fns: []string{"all_shortest_paths_dag_v2"}, want: allShortestPerPair},
			}},
		{name: "v1/unconstrained roots", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s)-[:MemberOf*1..]->(e:Group)) WHERE e.name = 'x' RETURN p`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_asp_harness_v2"}, want: allShortestPerPair}}},
		{
			// S5: the same SQL text as dawgs v0.9.3, whose function body
			// answered overall; v1.0's body answers per pair.
			name: "v1/bounded kind-only endpoints", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..4]->(e:Group)) RETURN p`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_asp_harness"}, want: allShortestPerPair}},
		},
		{
			// v1.0.0's bidirectional_asp_harness resolves pairs one by one,
			// but when dawgs walks the pattern from its end, PostgreSQL drops
			// every path of more than one hop from the answer.
			name: "v1/bounded property constraints on both endpoints", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..4]->(e:Group)) WHERE s.name IN ['a', 'b'] AND e.name = 'x' RETURN p`,
			v1: map[string]v1Want{
				"v1.0.0": {fns: []string{"bidirectional_asp_harness"}, want: allShortestUnknown},
				"v1.0.2": {fns: []string{"all_shortest_paths_dag_v2"}, want: allShortestPerPair},
			},
		},
		{
			// With one hop at most, every answer is the same.
			name: "v1/one-hop property constraints on both endpoints", dialect: dialect.V1, text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..1]->(e:Group)) WHERE s.name IN ['a', 'b'] AND e.name = 'x' RETURN p`,
			v1: map[string]v1Want{
				"v1.0.0": {fns: []string{"bidirectional_asp_harness"}, want: allShortestPerPair},
				"v1.0.2": {fns: []string{"all_shortest_paths_dag_v2"}, want: allShortestPerPair},
			},
		},
		{
			name:    "v1/two allShortestPaths patterns",
			dialect: dialect.V1,
			text: `MATCH p = allShortestPaths((s:User)-[:MemberOf*1..]->(e:Group)) WHERE s.name = 'a' AND e.name = 'x'
			 MATCH q = allShortestPaths((u:User)-[:MemberOf*1..]->(g:Group))
			 RETURN p, q`,
			v1: map[string]v1Want{"": {fns: []string{"unidirectional_asp_harness_v2", "unidirectional_asp_harness_v2"}, want: allShortestPerPair}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.dialect != linked {
				t.Skipf("classifies a %s translation; the linked dawgs (%s) translates as %s", tc.dialect, version, linked)
			}
			want := tc.want
			var wantFns []string
			checkFns := false
			if tc.dialect == dialect.V1 {
				since, ok := latestVersionUpTo(tc.v1, version)
				expect := tc.v1[since]
				if !ok {
					t.Fatalf("no expectation for dawgs %s", version)
				}
				want, wantFns, checkFns = expect.want, expect.fns, true
			}

			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.text)
			if err != nil {
				t.Fatalf("ParseCypher(%q): %v", tc.text, err)
			}
			translation, ok := translateGate(context.Background(), rq, snapshot.NewView(snap), tc.dialect)
			if !ok {
				t.Fatalf("translateGate(%q) did not translate", tc.text)
			}
			if checkFns {
				if got := shortestPathFunctionNames(translation.Statement); !reflect.DeepEqual(got, wantFns) {
					t.Fatalf("shortest-path functions in the translation = %v, want %v", got, wantFns)
				}
			}
			if got := harnessSemantics(translation.Statement, tc.dialect); got != want {
				t.Fatalf("harnessSemantics(%q, %s) = %d, want %d", tc.text, tc.dialect, got, want)
			}
		})
	}
}

// latestVersionUpTo returns the highest of byVersion's keys that is not above
// version, "" being below every version; ok is false when there is none.
func latestVersionUpTo[T any](byVersion map[string]T, version string) (latest string, ok bool) {
	for v := range byVersion {
		if slices.Compare(versionNumbers(v), versionNumbers(version)) > 0 {
			continue
		}
		if !ok || slices.Compare(versionNumbers(v), versionNumbers(latest)) > 0 {
			latest, ok = v, true
		}
	}
	return latest, ok
}

// versionNumbers is "v1.0.2" as [1 0 2], a pre-release suffix aside, and nil
// for "".
func versionNumbers(version string) []int {
	release, _, _ := strings.Cut(strings.TrimPrefix(version, "v"), "-")
	var numbers []int
	for _, field := range strings.Split(release, ".") {
		if n, err := strconv.Atoi(field); err == nil {
			numbers = append(numbers, n)
		}
	}
	return numbers
}

func TestLatestVersionUpTo(t *testing.T) {
	both := map[string]int{"v1.0.0": 0, "v1.0.2": 0}
	withDefault := map[string]int{"": 0, "v1.0.10": 0}
	for _, tc := range []struct {
		from          map[string]int
		version, want string
		ok            bool
	}{
		{both, "v1.0.0", "v1.0.0", true},
		{both, "v1.0.1", "v1.0.0", true},
		{both, "v1.0.2", "v1.0.2", true},
		{both, "v1.0.10", "v1.0.2", true},
		{both, "v0.9.3", "", false},
		{withDefault, "v1.0.9", "", true},
		{withDefault, "v1.1.0", "v1.0.10", true},
	} {
		if got, ok := latestVersionUpTo(tc.from, tc.version); got != tc.want || ok != tc.ok {
			t.Errorf("latestVersionUpTo(%v, %s) = (%q, %v), want (%q, %v)", tc.from, tc.version, got, ok, tc.want, tc.ok)
		}
	}
}

// shortestPathFunctionNames lists, sorted, the name of every call in stmt to
// a shortest-path function: a harness or an all_shortest_paths_* function.
func shortestPathFunctionNames(stmt pgsql.Statement) []string {
	var names []string
	for _, call := range functionCalls(stmt) {
		name := string(call.Function)
		if strings.Contains(name, "harness") || strings.HasPrefix(name, "all_shortest_paths") {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// harnessCall builds a call to the named function with params, inside a
// statement, for TestHarnessSemanticsRules.
func harnessCall(name string, params ...pgsql.Expression) pgsql.FunctionCall {
	return pgsql.FunctionCall{Function: pgsql.Identifier(name), Parameters: params}
}

// harnessStatement wraps calls in a select, the way a translation nests its
// harness call inside a CTE.
func harnessStatement(calls ...pgsql.FunctionCall) pgsql.Statement {
	projection := make(pgsql.Projection, 0, len(calls))
	for _, call := range calls {
		projection = append(projection, call)
	}
	return pgsql.Query{Body: pgsql.Select{Projection: projection}}
}

// TestHarnessSemanticsRules pins harnessSemantics' rule per dialect on
// hand-built calls, so every build checks both dialects, whichever dawgs it
// links. The same function name can mean different answers: S5, v1.0 changed
// unidirectional_asp_harness's body and kept its name and arguments. Any
// other dialect gets allShortestUnknown, whatever the calls.
func TestHarnessSemanticsRules(t *testing.T) {
	text := func(s string) pgsql.Expression { return pgsql.NewTypeCast(pgsql.NewLiteral(s, pgsql.Text), pgsql.Text) }
	param := &pgsql.Parameter{Identifier: "pi0"}
	depth := func(n int) pgsql.Expression { return pgsql.NewLiteral(n, pgsql.Int) }
	bidirectional := func(maxDepth int, pairFilter string) pgsql.FunctionCall {
		return harnessCall("bidirectional_asp_harness", param, param, param, param, depth(maxDepth), text(""), text(""), text(pairFilter))
	}
	unidirectional := harnessCall("unidirectional_asp_harness", param, param, depth(4), text(""), text("insert into traversal_terminal_filter ..."))
	unidirectionalV2 := harnessCall("unidirectional_asp_harness_v2", param, param, depth(0), text(""), text("insert into traversal_terminal_filter ..."), pgsql.NewLiteral(false, pgsql.Boolean))
	dagV2 := harnessCall("all_shortest_paths_dag_v2", depth(1), pgsql.CompoundIdentifier{"asp_resolved_endpoints", "root_id"}, pgsql.CompoundIdentifier{"asp_resolved_endpoints", "terminal_id"}, depth(1), depth(0), pgsql.NewLiteral(false, pgsql.Boolean))
	spV2 := harnessCall("unidirectional_sp_harness_v2", param, param, depth(0), pgsql.NewLiteral(false, pgsql.Boolean))
	guard := harnessCall("shortest_path_self_endpoint_error", param, param)

	tests := []struct {
		name          string
		stmt          pgsql.Statement
		legacy, rules allShortestSemantics
	}{
		{"no harness", harnessStatement(), allShortestNone, allShortestNone},
		{"self-endpoint guard and shortestPath harness only", harnessStatement(guard, spV2), allShortestNone, allShortestNone},
		{"unidirectional_asp_harness", harnessStatement(unidirectional), allShortestOverall, allShortestPerPair},
		{"unidirectional_asp_harness_v2", harnessStatement(unidirectionalV2), allShortestNone, allShortestPerPair},
		{"all_shortest_paths_dag_v2", harnessStatement(dagV2), allShortestNone, allShortestPerPair},
		{"bidirectional_asp_harness, pair filter, several hops", harnessStatement(bidirectional(4, "insert into traversal_pair_filter ...")), allShortestPerPair, allShortestUnknown},
		{"bidirectional_asp_harness, no pair filter, several hops", harnessStatement(bidirectional(4, "")), allShortestOverall, allShortestUnknown},
		{"bidirectional_asp_harness, pair filter, one hop", harnessStatement(bidirectional(1, "insert into traversal_pair_filter ...")), allShortestPerPair, allShortestPerPair},
		{"bidirectional_asp_harness, no pair filter, one hop", harnessStatement(bidirectional(1, "")), allShortestOverall, allShortestPerPair},
		{"all_shortest_paths_dag (v1.0.0 bounded ids, v1.0.2 READ COMMITTED)", harnessStatement(harnessCall("all_shortest_paths_dag", depth(1))), allShortestNone, allShortestUnknown},
		{"all_shortest_paths_no_path_probe beside a known harness", harnessStatement(unidirectionalV2, harnessCall("all_shortest_paths_no_path_probe", depth(1))), allShortestNone, allShortestUnknown},
		{"two per-pair functions", harnessStatement(dagV2, unidirectionalV2), allShortestNone, allShortestPerPair},
		{"unidirectional and bidirectional with a pair filter", harnessStatement(unidirectional, bidirectional(4, "insert into traversal_pair_filter ...")), allShortestMixed, allShortestUnknown},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := harnessSemantics(tc.stmt, dialect.Legacy); got != tc.legacy {
				t.Fatalf("harnessSemantics(legacy) = %d, want %d", got, tc.legacy)
			}
			if got := harnessSemantics(tc.stmt, dialect.V1); got != tc.rules {
				t.Fatalf("harnessSemantics(v1) = %d, want %d", got, tc.rules)
			}
			// A dialect without rules of its own inherits none.
			if got := harnessSemantics(tc.stmt, dialect.Unknown); got != allShortestUnknown {
				t.Fatalf("harnessSemantics(unknown) = %d, want %d", got, allShortestUnknown)
			}
		})
	}
}

// disableOptimizedTranslation turns the pg driver's optimizer setting off
// for one test and restores it afterwards; the setting is process-global.
func disableOptimizedTranslation(t *testing.T) {
	t.Helper()
	previous := pg.SetOptimizedTranslation(false)
	t.Cleanup(func() { pg.SetOptimizedTranslation(previous) })
}

// TestTranslateAsPGFollowsTextTranslation pins the options the gate
// translates Cypher text with. With the pg driver's optimizer setting off,
// dawgs v1.0's transaction.Query optimizes anyway, so under dialect.V1 the
// gate must read the optimized translation, while dawgs v0.x's compiles as
// the setting says, so under dialect.Legacy it reads the unoptimized one.
// The translation is the linked dawgs's, but the choice is checked under
// both dialects on every build, on a query whose optimized and unoptimized
// translations differ in every vetted dawgs (the count-store fast path).
func TestTranslateAsPGFollowsTextTranslation(t *testing.T) {
	const text = `MATCH (n:User) RETURN count(n)`
	view := snapshot.NewView(gateTestSnapshot(t))
	mapper := snapshotKindMapper{kinds: view.Kinds()}
	graphID := int32(view.Base().GraphID)
	parse := func(t *testing.T) *cypher.RegularQuery {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), text)
		if err != nil {
			t.Fatalf("ParseCypher(%q): %v", text, err)
		}
		return rq
	}
	// sql prints a translation: its SQL text under dawgs v0.x, and its
	// statement with the literal parameters under v1.0, whose Translated
	// returns a struct.
	sql := func(t *testing.T, translation translate.Result) string {
		t.Helper()
		formatted, err := translate.Translated(translation)
		if err != nil {
			t.Fatalf("Translated: %v", err)
		}
		return fmt.Sprint(formatted)
	}
	direct := func(t *testing.T, mode translate.OptimizerMode) string {
		t.Helper()
		translation, err := translate.TranslateWithOptions(context.Background(), parse(t), mapper, nil, graphID, translate.Options{OptimizerMode: mode})
		if err != nil {
			t.Fatalf("TranslateWithOptions(%s): %v", mode, err)
		}
		return sql(t, translation)
	}
	gate := func(t *testing.T, d dialect.Dialect) string {
		t.Helper()
		translation, err := translateAsPG(context.Background(), parse(t), mapper, graphID, d)
		if err != nil {
			t.Fatalf("translateAsPG(%s): %v", d, err)
		}
		return sql(t, translation)
	}

	disableOptimizedTranslation(t)
	optimized, unoptimized := direct(t, translate.OptimizerEnabled), direct(t, translate.OptimizerDisabled)
	if optimized == unoptimized {
		t.Fatalf("%q translates the same with the optimizer on and off, so this test cannot tell them apart:\n%s", text, optimized)
	}
	if got := gate(t, dialect.V1); got != optimized {
		t.Errorf("translateAsPG(v1), setting off:\n%s\nwant the optimized translation:\n%s", got, optimized)
	}
	if got := gate(t, dialect.Legacy); got != unoptimized {
		t.Errorf("translateAsPG(legacy), setting off:\n%s\nwant the unoptimized translation:\n%s", got, unoptimized)
	}

	pg.SetOptimizedTranslation(true)
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		if got := gate(t, d); got != optimized {
			t.Errorf("translateAsPG(%s), setting on:\n%s\nwant the optimized translation:\n%s", d, got, optimized)
		}
	}
}

// --- snapshotKindMapper --------------------------------------------------

func TestSnapshotKindMapperMapKindsHit(t *testing.T) {
	snap := gateTestSnapshot(t)
	mapper := snapshotKindMapper{kinds: snap.Kinds}

	got, err := mapper.MapKinds(context.Background(), graph.Kinds{graph.StringKind("User"), graph.StringKind("Group")})
	if err != nil {
		t.Fatalf("MapKinds(User, Group): unexpected error: %v", err)
	}

	want := []int16{1, 2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("MapKinds(User, Group) = %v, want %v", got, want)
	}
}

func TestSnapshotKindMapperMapKindsMiss(t *testing.T) {
	snap := gateTestSnapshot(t)
	mapper := snapshotKindMapper{kinds: snap.Kinds}

	got, err := mapper.MapKinds(context.Background(), graph.Kinds{graph.StringKind("User"), graph.StringKind("Nonexistent")})
	if err == nil {
		t.Fatalf("MapKinds(User, Nonexistent) = (%v, nil), want a non-nil error", got)
	}
	if got != nil {
		t.Fatalf("MapKinds(User, Nonexistent) ids = %v, want nil on error (all-or-nothing)", got)
	}
}

func TestSnapshotKindMapperAssertKindsAlwaysErrors(t *testing.T) {
	snap := gateTestSnapshot(t)
	mapper := snapshotKindMapper{kinds: snap.Kinds}

	got, err := mapper.AssertKinds(context.Background(), graph.Kinds{graph.StringKind("User")})
	if err == nil {
		t.Fatalf("AssertKinds(User) = (%v, nil), want a non-nil error", got)
	}
	if got != nil {
		t.Fatalf("AssertKinds(User) ids = %v, want nil", got)
	}
	const want = "bloodtrail: kind assertion during read serving"
	if err.Error() != want {
		t.Fatalf("AssertKinds(User) error = %q, want %q", err.Error(), want)
	}
}

// --- gate mutation cannot leak into a served result ------------------------

// TestTranslateGateOKCopyLeavesOriginalASTUntouched is the regression test
// for a critical finding on TryCypher's pipeline
// (engine.go's TryCypher doc, step 7): dawgs' translate.Translate runs a
// real optimizer (cypher/models/pgsql/optimize) over whatever
// *cypher.RegularQuery it is given, and that optimizer is free to mutate
// its input in place -- so TryCypher must call translateGateOK with a fresh
// cypher.Copy of the parsed query, never the same object interpret.Plan
// already built its Query IR from, because that Query IR holds direct
// pointers into the original AST's own WHERE expression nodes for
// interpret.Execute to evaluate afterwards. Handing the gate the original
// object instead -- an easy-to-introduce regression a future refactor could
// make without any type system or compiler help to catch it -- would risk
// silently corrupting those nodes before Execute ever runs, potentially
// serving a subtly wrong result from a query the gate itself rewrote
// in-place.
//
// This test reproduces TryCypher's exact call sequence directly (Plan, then
// a copy to the gate, then Execute against the *original* query) against a
// hand-built snapshot -- no live database needed, mirroring engine_test.go's
// own white-box style -- over a multi-hop variable-length chain with a WHERE
// predicate: the same general shape (a leading unbounded variable-length
// step feeding a further hop, plus endpoint predicates) dawgs' own
// InboundTraversalReversalRule/PredicateAttachmentRule optimizer rules
// document themselves as rewriting (cypher/models/pgsql/optimize/
// direction.go's own doc comment names almost this exact pattern), so the
// gate call here is not a no-op translation for dawgs' optimizer to ignore.
// It asserts both halves of "gate mutation cannot leak": (1) the parsed
// query object itself is still byte-for-byte identical (reflect.DeepEqual
// against a cypher.Copy taken immediately before the gate call) after the
// gate has run, and (2) interpret.Execute against that same, still-original
// query still produces exactly the one correct row -- not an empty result,
// not a differently-shaped one -- proving the served answer reflects the
// query as written, never whatever the gate's own copy may have been
// rewritten into.
func TestTranslateGateOKCopyLeavesOriginalASTUntouched(t *testing.T) {
	// gateTestKinds (gate_test.go): User(1)/Group(2)/Computer(3)/
	// MemberOf(4)/AdminTo(5) -- reused here so the query below's
	// MemberOf|AdminTo variable-length chain has something concrete to
	// traverse alongside its WHERE predicate on the User endpoint.
	snap := buildCypherTestSnapshot(t, gateTestKinds,
		[]cypherTestNode{
			{id: 10, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "alice"}},
			{id: 20, kinds: []snapshot.KindID{2}},
			{id: 30, kinds: []snapshot.KindID{3}},
		},
		[]cypherTestEdge{
			{id: 100, start: 10, end: 20, kind: 4}, // alice -MemberOf-> group
			{id: 101, start: 10, end: 30, kind: 5}, // alice -AdminTo-> computer
		},
	)

	const text = `MATCH (u:User)-[:MemberOf|AdminTo*1..]->(c:Computer) WHERE u.name = 'alice' RETURN u`

	view := snapshot.NewView(snap)

	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", text, err)
	}

	q, ok := interpret.Plan(rq, view, graphtest.TestDialect())
	if !ok {
		t.Fatalf("Plan(%q): not served", text)
	}

	pristine := cypher.Copy[*cypher.RegularQuery](rq)

	// Exactly TryCypher's own step 7: a copy goes to the gate, never rq
	// itself.
	if !translateGateOK(context.Background(), cypher.Copy[*cypher.RegularQuery](rq), view, graphtest.TestDialect()) {
		t.Fatalf("translateGateOK(%q) = false, want true", text)
	}

	if !reflect.DeepEqual(pristine, rq) {
		t.Fatalf("rq was mutated by translateGateOK despite being handed only a copy:\nbefore: %#v\nafter:  %#v", pristine, rq)
	}

	rs, err := interpret.Execute(&interpret.Env{Snap: view, Dialect: graphtest.TestDialect()}, q, generousBudgetForGateTest)
	if err != nil {
		t.Fatalf("Execute(%q): %v", text, err)
	}

	alice, _ := snap.Dense(10)
	if len(rs.Rows) != 1 || len(rs.Rows[0]) != 1 || rs.Rows[0][0].Kind != interpret.OutNode || rs.Rows[0][0].Node != alice {
		t.Fatalf("rows = %+v, want exactly one row: [{OutNode %d}]", rs.Rows, alice)
	}
}

// generousBudgetForGateTest mirrors interpret's own generousBudget test
// helper (unexported, package interpret, so not directly reusable here): a
// budget large enough to never trip for this file's tiny fixture.
var generousBudgetForGateTest = interpret.Budgets{MaxRows: 10_000, MaxWork: 10_000_000}

// TestQueryIRIndependentOfASTCopyMutation is
// TestTranslateGateOKCopyLeavesOriginalASTUntouched's deterministic,
// dawgs-version-independent companion: that test proves the *real*
// translateGateOK call leaves rq alone, which is airtight evidence against
// today's dawgs@v0.8.0 (translate.Translate's non-borrowed
// optimize.Optimize path happens to copy its input before any rule ever
// runs -- see optimize/optimizer.go -- so it cannot currently demonstrate a
// rewrite actually landing on a *mutated copy* while rq itself survives).
// This test instead performs that mutation directly and deterministically,
// with no dependency on which optimizer rules dawgs happens to fire for any
// particular query text: it plans q from rq, takes a cypher.Copy of rq, and
// then aggressively mutates that copy in the most destructive way available
// short of a nil pointer -- discarding its entire ReadingClauses list,
// exactly mirroring the dawgs optimizer package's own
// analysisMutatingTestRule fixture (cypher/models/pgsql/optimize/
// optimizer_test.go) -- then asserts rq itself is completely unaffected and
// interpret.Execute(q) against rq still returns the correct row. This is
// the property TryCypher's step 7 actually depends on -- not "dawgs'
// optimizer happens not to mutate its input today" (which this package has
// no control over and cannot pin against a future dawgs upgrade), but "a
// mutation to a cypher.Copy of rq, however severe, can never reach rq
// itself, because interpret.Plan already extracted everything Execute
// needs from the original before any copy was ever made."
func TestQueryIRIndependentOfASTCopyMutation(t *testing.T) {
	snap := buildCypherTestSnapshot(t, gateTestKinds,
		[]cypherTestNode{
			{id: 10, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "alice"}},
			{id: 20, kinds: []snapshot.KindID{2}},
			{id: 30, kinds: []snapshot.KindID{3}},
		},
		[]cypherTestEdge{
			{id: 100, start: 10, end: 20, kind: 4}, // alice -MemberOf-> group
			{id: 101, start: 10, end: 30, kind: 5}, // alice -AdminTo-> computer
		},
	)

	const text = `MATCH (u:User)-[:MemberOf|AdminTo*1..]->(c:Computer) WHERE u.name = 'alice' RETURN u`

	view := snapshot.NewView(snap)

	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", text, err)
	}

	q, ok := interpret.Plan(rq, view, graphtest.TestDialect())
	if !ok {
		t.Fatalf("Plan(%q): not served", text)
	}

	mutatedCopy := cypher.Copy[*cypher.RegularQuery](rq)
	mutatedCopy.SingleQuery.SinglePartQuery.ReadingClauses = nil // as destructive as dawgs' own analysisMutatingTestRule fixture

	if rq.SingleQuery.SinglePartQuery.ReadingClauses == nil {
		t.Fatalf("rq.ReadingClauses is nil after mutating an unrelated copy, want the original list untouched")
	}

	rs, err := interpret.Execute(&interpret.Env{Snap: view, Dialect: graphtest.TestDialect()}, q, generousBudgetForGateTest)
	if err != nil {
		t.Fatalf("Execute(%q): %v", text, err)
	}

	alice, _ := snap.Dense(10)
	if len(rs.Rows) != 1 || len(rs.Rows[0]) != 1 || rs.Rows[0][0].Kind != interpret.OutNode || rs.Rows[0][0].Node != alice {
		t.Fatalf("rows = %+v, want exactly one row: [{OutNode %d}]", rs.Rows, alice)
	}
}
