// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTranslatesAsWritten pins, for the linked dawgs, which translations the
// gate accepts, at least one query to each of translatesAsWritten's rules and
// one next to it. translated_answer_parity_integration_test.go holds the
// same shapes against PostgreSQL's answers.
func TestTranslatesAsWritten(t *testing.T) {
	cases := []struct {
		name       string
		query      string
		legacy, v1 bool
	}{
		{"condition over two bound nodes, seed only", `MATCH (u:User)-[:MemberOf*1..]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, false},
		{"the same as the clause's first step", `MATCH (u:User)-[:MemberOf]->(m:Group) MATCH (m)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, true},
		{"condition over an earlier row and a new start", `MATCH (u:User) WITH u MATCH (m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.d = m.d RETURN u, m, h`, false, true},
		{"earlier column that differs between groups", `MATCH (u:User) WITH u.d AS d, collect(u) AS us MATCH (m:User)-[:MemberOf*1..]->(h:Group) WHERE m IN us RETURN d, m, h`, false, true},
		{"earlier column of the only row", `MATCH (u:User) WITH collect(u) AS us MATCH (m:User)-[:MemberOf*1..]->(h:Group) WHERE m IN us RETURN m, h`, true, true},
		{"earlier column that is a constant", `MATCH (u:User) WITH u, 'x' AS want MATCH (u)-[:MemberOf*1..]->(h:Group) WHERE want = 'x' RETURN u, h`, true, true},
		{"condition on the start alone", `MATCH (u:User)-[:MemberOf*1..]->(m:Group)-[:MemberOf*1..]->(h:Group) WHERE u.on = true AND m.on = true RETURN u, m, h`, true, true},

		{"bound end after the first step", `MATCH (a:Group) MATCH (x)-[:MemberOf]->()-[:MemberOf*1..3]->(a) RETURN x, a`, false, true},
		{"the pattern's own start as the end", `MATCH (a)-[:Owns]->(b)-[:MemberOf*1..]->(a) RETURN a, b`, false, true},
		{"bound end of an unrolled range", `MATCH (a:Group) MATCH (x)-[:MemberOf]->(y)-[:MemberOf*1..1]->(a) RETURN x, y, a`, false, true},
		{"bound end of a first step", `MATCH (a:Group) MATCH (x)-[:MemberOf*1..]->(a) RETURN x, a`, true, true},

		{"shortest path condition beside a negated predicate", `MATCH shortestPath((s:User)-[:E*1..]->(t:Group)) WHERE s <> t AND NOT (s)-[:X]->() AND s.d = t.d RETURN s, t`, false, false},
		{"shortest path condition beside a plain predicate", `MATCH shortestPath((s:User)-[:E*1..]->(t:Group)) WHERE s <> t AND (t)<-[:X]-() AND s.d = t.d RETURN s, t`, true, true},
		{"negated predicate alone", `MATCH shortestPath((s:User)-[:E*1..]->(t:Group)) WHERE NOT (s)-[:X]->() RETURN s, t`, true, true},

		{"path beside a predicate", `MATCH p=(n:Domain)-[:Trust]->(m:Domain) WHERE (n)-[:SID]->() RETURN p`, true, false},
		{"path beside a predicate between bound nodes", `MATCH p=(n:Domain)-[:Trust]-(m:Domain) WHERE (n)-[:SID]-(m) RETURN p`, true, true},
		{"nodes beside a predicate", `MATCH (n:Domain)-[:Trust]->(m:Domain) WHERE (n)-[:SID]->() RETURN n, m`, true, true},

		{"returned relationship before a range walked from its end", `MATCH (a:User)-[r:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) WHERE c.on = false RETURN b, r`, true, false},
		{"the relationship not returned", `MATCH (a:User)-[r:MemberOf]->(b)-[:MemberOf*1..2]->(c:Group) WHERE c.on = false RETURN a, b`, true, true},

		{"self loop after another binding", `MATCH (a:User) MATCH (b)-[r:Owns]->(b) RETURN a, b`, false, false},
		{"self loop before a WITH", `MATCH (b)-[:Owns]->(b) WITH count(b) AS n RETURN n`, false, true},
		{"self loop on a bound node", `MATCH (a:User) MATCH (a)-[r:Owns]->(a) RETURN a`, true, true},
	}
	var texts []string
	for _, tc := range cases {
		texts = append(texts, tc.query)
	}
	view := corpusKindView(t, texts, 1, "")
	d := graphtest.TestDialect()
	const graphID = 7
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			translation, err := translateWithOptions(context.Background(), rq, snapshotKindMapper{kinds: view.Kinds()}, graphID, textTranslationOptions(d))
			if err != nil {
				t.Fatalf("translate: %v", err)
			}
			want := tc.legacy
			if d == dialect.V1 {
				want = tc.v1
			}
			if got := translatesAsWritten(translation.Statement, graphID, d); got != want {
				t.Errorf("translatesAsWritten = %v, want %v\nquery: %s", got, want, tc.query)
			}
		})
	}
}

// wideTargetListQueries returns queries whose translation has a SELECT list,
// or one with its GROUP BY or ORDER BY expressions, of about n entries.
func wideTargetListQueries(n int) map[string]string {
	items := func(format string) string {
		var out []string
		for i := range n {
			out = append(out, fmt.Sprintf(format, i))
		}
		return strings.Join(out, ", ")
	}
	return map[string]string{
		"RETURN":                `MATCH (u:User) RETURN ` + items(`u.v AS c%d`),
		"RETURN with aggregate": `MATCH (u:User) RETURN count(u), ` + items(`u.v%d`),
		"WITH":                  `MATCH (u:User)-[:MemberOf]->(g:Group) WITH u, ` + items(`count(g) AS c%d`) + ` RETURN u`,
		"ORDER BY":              `MATCH (u:User) RETURN u.v ORDER BY ` + items(`u.v%d`),
	}
}

// TestTargetListsFit pins how wide a SELECT list the gate accepts, over the
// clauses that make one: PostgreSQL refuses more than 1,664 entries, and a
// path's nodes and relationships are carried through every later step, two
// entries to a step.
func TestTargetListsFit(t *testing.T) {
	d := graphtest.TestDialect()
	accepts := func(query string) bool {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		view := corpusKindView(t, []string{query}, 1, "")
		translation, err := translateWithOptions(context.Background(), rq, snapshotKindMapper{kinds: view.Kinds()}, 7, textTranslationOptions(d))
		if err != nil {
			t.Fatalf("translate: %v", err)
		}
		return translatesAsWritten(translation.Statement, 7, d)
	}
	path := func(steps int) string {
		return `MATCH p = (u:User)` + strings.Repeat(`-[:MemberOf]->()`, steps) + ` RETURN p`
	}
	for name, query := range wideTargetListQueries(100) {
		if !accepts(query) {
			t.Errorf("%s: 100 entries are refused", name)
		}
	}
	for name, query := range wideTargetListQueries(1700) {
		if accepts(query) {
			t.Errorf("%s: 1,700 entries are accepted", name)
		}
	}
	if !accepts(path(100)) {
		t.Error("a path of 100 steps is refused")
	}
	if accepts(path(300)) {
		t.Error("a path of 300 steps is accepted")
	}
}

// TestUnrolledRangesMatchTheTranslation: under dialect.Legacy the plan counts
// as fixed steps exactly the ranges the linked dawgs writes as such, and the
// gate refuses a query whose ranges it did not unroll, as with the pg
// driver's optimizer off.
func TestUnrolledRangesMatchTheTranslation(t *testing.T) {
	d := graphtest.TestDialect()
	if d != dialect.Legacy {
		t.Skip("dawgs v1.0's edge rule does not depend on it")
	}
	queries := map[string]int{
		`MATCH (a:User)-[:E*1..1]->(b) RETURN a, b`:                          1,
		`MATCH (a:User)-[:E*2..2]->(b)-[:E*1..1]->(c) RETURN a, c`:           2,
		`MATCH (a:User)<-[:E*2..2]-(b) RETURN a, b`:                          1,
		`MATCH (a:User)-[:E*2..2]->(b)-[:E*1..2]->(c) RETURN a, c`:           1,
		`MATCH (a:User)-[:E*2..2]->(b) MATCH (b)-[:E*1..1]->(c) RETURN a, c`: 2,
		`MATCH (a:User)-[:E*3..3]->(b) RETURN a, b`:                          0,
		`MATCH (a:User) OPTIONAL MATCH (a)-[:E*2..2]->(b) RETURN a, b`:       0,
		`MATCH (a:User)-[:E*1..]->(b) RETURN a, b`:                           0,
	}
	var texts []string
	for query := range queries {
		texts = append(texts, query)
	}
	view := corpusKindView(t, texts, 1, "")
	verdict := func(query string) (gateVerdict, int) {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		q, ok := interpret.Plan(rq, view, d)
		if !ok {
			t.Fatalf("not planned: %s", query)
		}
		v, _ := translateForVerdict(context.Background(), rq, view, d, textTranslationOptions(d), gateQuestion{unrolledRanges: q.UnrolledRanges()})
		return v, q.UnrolledRanges()
	}
	previous := pg.SetOptimizedTranslation(true)
	t.Cleanup(func() { pg.SetOptimizedTranslation(previous) })
	for query, want := range queries {
		if v, got := verdict(query); got != want || !v.translated || !v.asWritten {
			t.Errorf("unrolled %d, want %d; verdict %+v\nquery: %s", got, want, v, query)
		}
	}
	pg.SetOptimizedTranslation(false)
	for query, count := range queries {
		if v, _ := verdict(query); !v.translated || v.asWritten != (count == 0) {
			t.Errorf("optimizer off: verdict %+v with %d ranges the plan counts as fixed\nquery: %s", v, count, query)
		}
	}
}
