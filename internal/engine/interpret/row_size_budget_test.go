// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// rowSizeUsers is how many users rowSizeSnapshot holds.
const rowSizeUsers = 2000

// rowSizeSnapshot is rowSizeUsers users, each a member of its own group, and
// a ring of 40 computers that a long pattern can walk.
func rowSizeSnapshot(t *testing.T) *snapshot.View {
	t.Helper()
	var nodes []execNodeSpec
	var edges []execEdgeSpec
	for i := uint64(0); i < rowSizeUsers; i++ {
		nodes = append(nodes,
			execNodeSpec{id: 100 + 2*i, kinds: []snapshot.KindID{1}, props: map[string]any{"v": i, "name": fmt.Sprintf("user-%d", i)}},
			execNodeSpec{id: 101 + 2*i, kinds: []snapshot.KindID{2}, props: map[string]any{"v": i}})
		edges = append(edges, execEdgeSpec{id: 1000 + i, start: 100 + 2*i, end: 101 + 2*i, kind: 10})
	}
	const ring = 40
	for i := uint64(0); i < ring; i++ {
		nodes = append(nodes, execNodeSpec{id: 90000 + i, kinds: []snapshot.KindID{3}, props: map[string]any{"v": i}})
		// Two parallel relationships to the next computer, so a pattern of n
		// steps has 40 * 2^n matches and a short one already fills a budget.
		edges = append(edges, execEdgeSpec{id: 50000 + 2*i, start: 90000 + i, end: 90000 + (i+1)%ring, kind: 11})
		edges = append(edges, execEdgeSpec{id: 50001 + 2*i, start: 90000 + i, end: 90000 + (i+1)%ring, kind: 12})
	}
	return buildExecSnapshot(t, map[snapshot.KindID]string{1: "User", 2: "Group", 3: "Computer", 10: "MemberOf", 11: "AdminTo", 12: "HasSession"}, nodes, edges)
}

// repeatItems joins format, applied to 0..n-1, with ", ".
func repeatItems(n int, format string) string {
	items := make([]string, n)
	for i := range items {
		items[i] = strings.ReplaceAll(format, "%d", fmt.Sprint(i))
	}
	return strings.Join(items, ", ")
}

// execDialect plans and runs query under d.
func execDialect(t *testing.T, snap *snapshot.View, d dialect.Dialect, ctx context.Context, query string, b Budgets) (*ResultSet, *workMeter, error) {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil {
		t.Fatalf("ParseCypher(%.80q): %v", query, err)
	}
	q, ok := Plan(rq, snap, d)
	if !ok {
		t.Fatalf("%v does not plan %.80q", d, query)
	}
	meter := &workMeter{budget: b, ctx: ctx}
	env := &Env{Dialect: d, Snap: snap, CaseMapping: CaseMappingUnicode, Ctx: ctx, meter: meter}
	rs, err := runQuery(env, q, meter)
	return rs, meter, err
}

// TestLiveRowBudgetCountsRowSize: a query whose rows are made wide by its text
// alone is held to the live-row budget by their size. Every query here
// produces at most 2,000 rows under a budget of 5,000, which its narrow form
// is served in; the wide one holds many megabytes in as many rows.
func TestLiveRowBudgetCountsRowSize(t *testing.T) {
	snap := rowSizeSnapshot(t)
	budget := Budgets{MaxLiveRows: 5000}
	for name, build := range map[string]func(n int) string{
		"RETURN columns": func(n int) string {
			return "MATCH (u:User) RETURN " + repeatItems(n, "u.v AS c%d")
		},
		"RETURN columns, ordered": func(n int) string {
			return "MATCH (u:User) RETURN u.v AS v, " + repeatItems(n, "u.v AS c%d") + " ORDER BY v"
		},
		"RETURN DISTINCT columns": func(n int) string {
			return "MATCH (u:User) RETURN DISTINCT " + repeatItems(n, "u.name AS c%d")
		},
		"RETURN aggregates": func(n int) string {
			return "MATCH (u:User) RETURN u.v, " + repeatItems(n, "count(u) AS c%d")
		},
		"RETURN grouping keys": func(n int) string {
			return "MATCH (u:User) RETURN count(u) AS n, " + repeatItems(n, "u.name AS c%d")
		},
		"WITH aggregates": func(n int) string {
			return "MATCH (u:User)-[:MemberOf]->(g:Group) WITH u, " + repeatItems(n, "count(g) AS c%d") + " RETURN u"
		},
		"WITH sets": func(n int) string {
			return "MATCH (u:User)-[:MemberOf]->(g:Group) WITH u, " + repeatItems(n, "collect(g) AS c%d") +
				" MATCH (x:Group) WHERE x.v = 5 AND x IN c0 RETURN x"
		},
		"WITH constants": func(n int) string {
			return "MATCH (u:User) WITH u, " + repeatItems(n, "%d AS c%d") + " RETURN u"
		},
		"joined node patterns": func(n int) string {
			var b strings.Builder
			b.WriteString("MATCH (u:User)")
			for i := range n {
				fmt.Fprintf(&b, " MATCH (x%d:Computer {v: 5})", i)
			}
			return b.String() + " RETURN count(u)"
		},
		"steps from one node": func(n int) string {
			var b strings.Builder
			for i := range n {
				fmt.Fprintf(&b, "MATCH (u:User)-[:MemberOf]->(g%d:Group) ", i)
			}
			return b.String() + "RETURN count(u)"
		},
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			if _, meter, err := execDialect(t, snap, d, nil, build(2), budget); err != nil {
				t.Errorf("%s, %v: 2 items: %v (at most %d rows)", name, d, err, meter.peakRows)
			}
			if _, meter, err := execDialect(t, snap, d, nil, build(200), budget); !errors.Is(err, ErrBudget) {
				t.Errorf("%s, %v: 200 items: err = %v, want ErrBudget (at most %d rows)", name, d, err, meter.peakRows)
			}
		}
	}
}

// TestShortRowsCostOneLiveRow: rows of one- and two-step patterns, the longest
// trail of dawgs v0.x's cap and a named path included, cost what they always
// did, one live row each, whatever holds them along the way.
func TestShortRowsCostOneLiveRow(t *testing.T) {
	snap := rowSizeSnapshot(t)
	for query, live := range map[string]int{
		`MATCH (u:User)-[:MemberOf]->(g:Group) RETURN u, g`:                                            rowSizeUsers,
		`MATCH p = (u:User)-[r:MemberOf]->(g:Group) RETURN p`:                                          rowSizeUsers,
		`MATCH (u:User)-[:MemberOf]->(g:Group) RETURN g, count(u)`:                                     rowSizeUsers,
		`MATCH (u:User)-[:MemberOf]->(g:Group) WITH g, count(u) AS n RETURN g, n ORDER BY n`:           rowSizeUsers,
		`MATCH (u:User)-[:MemberOf]->(g:Group) WHERE u.v = g.v RETURN u.name, g.v`:                     rowSizeUsers,
		`MATCH (u:User)-[:MemberOf]->(g:Group) RETURN DISTINCT u.name, g`:                              rowSizeUsers,
		`MATCH p = (a:Computer)-[r:AdminTo]->(b:Computer)-[s:AdminTo]->(c:Computer) RETURN p`:          40,
		`MATCH p = (a:Computer)-[:AdminTo*15..15]->(b:Computer) RETURN p`:                              40,
		`MATCH p = (a:Computer)-[r:HasSession]->(b:Computer)-[:AdminTo*15..15]->(c:Computer) RETURN p`: 40,
		`MATCH p = (a:Computer)-[:AdminTo*15..15]->(b:Computer)-[r:HasSession]->(c:Computer) RETURN p`: 40,
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			rs, _, err := execDialect(t, snap, d, nil, query, Budgets{MaxLiveRows: live})
			if err != nil || len(rs.Rows) != live {
				t.Errorf("%v: %v under a budget of %d live rows, want %d rows\nquery: %s", d, err, live, live, query)
			}
		}
	}
}

// TestRowBytesMatchesTheHeap holds rowBytes, which the live-row budget charges
// a row by, to what such rows take on the heap.
func TestRowBytesMatchesTheHeap(t *testing.T) {
	pathOf := func(hops int) *PathVal {
		return &PathVal{Nodes: make([]snapshot.NodeID, hops+1), Edges: make([]EdgeRef, hops)}
	}
	// Symbol names are the query's own strings, shared by every row.
	names := make([]string, 100)
	for i := range names {
		names[i] = fmt.Sprint("c", i)
	}
	for name, build := range map[string]func() *Row{
		"one node": func() *Row {
			r := NewRow()
			r.SetNode("a", 1)
			return r
		},
		"two steps, named": func() *Row {
			r := NewRow()
			for _, s := range []string{"a", "b", "c"} {
				r.SetNode(s, 1)
			}
			r.SetEdge("r", EdgeRef{})
			r.SetEdge("s", EdgeRef{})
			r.markEdgeUsed(0, 1)
			r.markEdgeUsed(0, 2)
			r.SetPathVar("p", pathOf(2))
			return r
		},
		"a cloned row": func() *Row {
			r := NewRow()
			for _, name := range names[:20] {
				r.SetNode(name, 1)
			}
			c := cloneRow(r)
			c.SetNode("x", 1)
			return c
		},
		"a trail": func() *Row {
			r := NewRow()
			r.SetNode("a", 1)
			r.SetNode("b", 1)
			for i := range 15 {
				r.trailEdges = append(r.trailEdges, patternEdge{0, uint64(i)})
			}
			r.SetPathVar("p", pathOf(15))
			return r
		},
		"a long path": func() *Row {
			r := NewRow()
			r.SetPathVar("p", pathOf(120))
			return r
		},
		"numbers": func() *Row {
			r := NewRow()
			for i, name := range names {
				r.SetScalar(name, float64(i)+0.5)
			}
			return r
		},
		"text and a list": func() *Row {
			r := NewRow()
			r.SetScalar("s", strings.Repeat("x", 4000))
			list := make([]any, 200)
			for i := range list {
				list[i] = strings.Repeat("y", 40)
			}
			r.SetScalar("l", list)
			return r
		},
	} {
		const n = 2000
		rows := make([]*Row, n)
		before := heapInUse()
		for i := range rows {
			rows[i] = build()
		}
		actual := float64(heapInUse()-before) / n
		counted := float64(sizeOfRows(rows).bytes) / n
		if counted < 0.8*actual || counted > 1.35*actual {
			t.Errorf("%s: a row takes %.0f bytes on the heap, counted as %.0f", name, actual, counted)
		}
		runtime.KeepAlive(rows)
	}
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// TestWideRowsCostWork: copying wide rows and scanning their bindings is work,
// so it grows with the width of the query and not only with its rows.
func TestWideRowsCostWork(t *testing.T) {
	snap := rowSizeSnapshot(t)
	for name, build := range map[string]func(n int) string{
		"RETURN columns":    func(n int) string { return "MATCH (u:User) RETURN " + repeatItems(n, "u.v AS c%d") },
		"RETURN aggregates": func(n int) string { return "MATCH (u:User) RETURN u.v, " + repeatItems(n, "count(u) AS c%d") },
		"WITH aggregates": func(n int) string {
			return "MATCH (u:User)-[:MemberOf]->(g:Group) WITH u, " + repeatItems(n, "count(g) AS c%d") + " RETURN u"
		},
		"steps from one node": func(n int) string {
			var b strings.Builder
			for i := range n {
				fmt.Fprintf(&b, "MATCH (u:User)-[:MemberOf]->(g%d:Group) ", i)
			}
			return b.String() + "RETURN count(u)"
		},
	} {
		perStep := func(n int) float64 {
			_, meter, err := execDialect(t, snap, dialect.V1, nil, build(n), Budgets{})
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			return float64(meter.work) / rowSizeUsers
		}
		if narrow, wide := perStep(4), perStep(200); wide < narrow+20 {
			t.Errorf("%s: %.1f units a row with 4 items, %.1f with 200", name, narrow, wide)
		}
	}
}

// TestOptionalMatchHoldsBothSides: the rows an OPTIONAL MATCH extends stay
// alive while its own pattern is matched and joined, so the live-row budget
// covers the two together.
func TestOptionalMatchHoldsBothSides(t *testing.T) {
	snap := rowSizeSnapshot(t)
	const query = `MATCH (u:User) OPTIONAL MATCH (u)-[:MemberOf]->(g:Group) RETURN u, count(g)`
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		if _, _, err := execDialect(t, snap, d, nil, query, Budgets{MaxLiveRows: 2 * rowSizeUsers}); err != nil {
			t.Errorf("%v: %v under a budget for both sides", d, err)
		}
		if _, _, err := execDialect(t, snap, d, nil, query, Budgets{MaxLiveRows: 2*rowSizeUsers - 1}); !errors.Is(err, ErrBudget) {
			t.Errorf("%v: err = %v under a budget one row short of both sides, want ErrBudget", d, err)
		}
	}
}
