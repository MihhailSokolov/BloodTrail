// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// cypherCompareValues are the operands of TestCypherCompareTable, in the
// package's value model, under the names the PostgreSQL output below uses.
// "missing" is a property the node does not carry: SQL NULL, not the JSON
// null "null" stands for.
var cypherCompareValues = []struct {
	name    string
	value   any
	present bool
}{
	{"int 3", float64(3), true},
	{"float 3.5", 3.5, true},
	{`string "3"`, "3", true},
	{`string "a"`, "a", true},
	{"bool true", true, true},
	{"null", nil, true},
	{"missing", nil, false},
	{"list [1]", []any{float64(1)}, true},
	{`object {"a":1}`, map[string]any{"a": float64(1)}, true},
}

// cypherCompareMatrix is PostgreSQL 18's own answer for every pair of
// cypherCompareValues, pasted from psql (-A -F '|') on a database holding
// dawgs v1.0.2's schema:
//
//	select l.name, r.name, coalesce(cypher_compare(l.j, r.j)::text, 'NULL'),
//	       coalesce((cypher_compare(l.j, r.j) < 0)::text, 'NULL')
//	from v l cross join v r
//
// with v the values as jsonb literals ('3', '3.5', '"3"', '"a"', 'true',
// 'null', null::jsonb, '[1]', '{"a":1}'). The columns are left, right,
// cypher_compare and the `<` dawgs builds on it (`cypher_compare(...) < 0`).
const cypherCompareMatrix = `
int 3|int 3|0|false
int 3|float 3.5|-1|true
int 3|string "3"|NULL|NULL
int 3|string "a"|NULL|NULL
int 3|bool true|NULL|NULL
int 3|null|NULL|NULL
int 3|missing|NULL|NULL
int 3|list [1]|NULL|NULL
int 3|object {"a":1}|NULL|NULL
float 3.5|int 3|1|false
float 3.5|float 3.5|0|false
float 3.5|string "3"|NULL|NULL
float 3.5|string "a"|NULL|NULL
float 3.5|bool true|NULL|NULL
float 3.5|null|NULL|NULL
float 3.5|missing|NULL|NULL
float 3.5|list [1]|NULL|NULL
float 3.5|object {"a":1}|NULL|NULL
string "3"|int 3|NULL|NULL
string "3"|float 3.5|NULL|NULL
string "3"|string "3"|0|false
string "3"|string "a"|-1|true
string "3"|bool true|NULL|NULL
string "3"|null|NULL|NULL
string "3"|missing|NULL|NULL
string "3"|list [1]|NULL|NULL
string "3"|object {"a":1}|NULL|NULL
string "a"|int 3|NULL|NULL
string "a"|float 3.5|NULL|NULL
string "a"|string "3"|1|false
string "a"|string "a"|0|false
string "a"|bool true|NULL|NULL
string "a"|null|NULL|NULL
string "a"|missing|NULL|NULL
string "a"|list [1]|NULL|NULL
string "a"|object {"a":1}|NULL|NULL
bool true|int 3|NULL|NULL
bool true|float 3.5|NULL|NULL
bool true|string "3"|NULL|NULL
bool true|string "a"|NULL|NULL
bool true|bool true|0|false
bool true|null|NULL|NULL
bool true|missing|NULL|NULL
bool true|list [1]|NULL|NULL
bool true|object {"a":1}|NULL|NULL
null|int 3|NULL|NULL
null|float 3.5|NULL|NULL
null|string "3"|NULL|NULL
null|string "a"|NULL|NULL
null|bool true|NULL|NULL
null|null|NULL|NULL
null|missing|NULL|NULL
null|list [1]|NULL|NULL
null|object {"a":1}|NULL|NULL
missing|int 3|NULL|NULL
missing|float 3.5|NULL|NULL
missing|string "3"|NULL|NULL
missing|string "a"|NULL|NULL
missing|bool true|NULL|NULL
missing|null|NULL|NULL
missing|missing|NULL|NULL
missing|list [1]|NULL|NULL
missing|object {"a":1}|NULL|NULL
list [1]|int 3|NULL|NULL
list [1]|float 3.5|NULL|NULL
list [1]|string "3"|NULL|NULL
list [1]|string "a"|NULL|NULL
list [1]|bool true|NULL|NULL
list [1]|null|NULL|NULL
list [1]|missing|NULL|NULL
list [1]|list [1]|0|false
list [1]|object {"a":1}|NULL|NULL
object {"a":1}|int 3|NULL|NULL
object {"a":1}|float 3.5|NULL|NULL
object {"a":1}|string "3"|NULL|NULL
object {"a":1}|string "a"|NULL|NULL
object {"a":1}|bool true|NULL|NULL
object {"a":1}|null|NULL|NULL
object {"a":1}|missing|NULL|NULL
object {"a":1}|list [1]|NULL|NULL
object {"a":1}|object {"a":1}|NULL|NULL
`

// cypherCompareSameType is PostgreSQL 18's answer, on the same database, for
// pairs that exercise each branch of the function body: numbers by value
// (scale aside), strings byte by byte under collate "C" -- the database's
// own collation is en_US.utf8, under which "a" sorts before "B" -- booleans
// false first, and lists element by element, where the first pair that is
// NULL or unequal decides, then by length. Columns: left and right, the text
// cast to jsonb (`l::jsonb`), then cypher_compare and `cypher_compare(...) <
// 0`. psql printed the non-ASCII characters themselves (é, U+1F600, U+FFFF);
// they are written here as the JSON escapes for the same strings.
const cypherCompareSameType = `
3|3.0|0|false
3|4|-1|true
-5|3|-1|true
0.1|0.1|0|false
1e-310|0|1|false
"a"|"B"|1|false
"Z"|"a"|-1|true
"a"|"ab"|-1|true
""|"a"|-1|true
"\u00e9"|"z"|1|false
"a"|"A"|1|false
false|true|-1|true
true|false|1|false
false|false|0|false
[]|[]|0|false
[]|[1]|-1|true
[1, 2]|[1]|1|false
[1, "a"]|[1, 2]|NULL|NULL
[1, "a"]|[2, 2]|-1|true
[null]|[null]|NULL|NULL
[[1]]|[[2]]|-1|true
[{"a": 1}]|[{"a": 1}]|NULL|NULL
["b"]|["a", "z"]|1|false
[1]|[1.0]|0|false
[true]|[false]|1|false
{}|{}|NULL|NULL
[1, null]|[1]|1|false
[1]|[1, null]|-1|true
[1, null]|[2]|-1|true
["a", 1]|["a", "b"]|NULL|NULL
[[1, 2], 3]|[[1, 2], 4]|-1|true
[[]]|[[1]]|-1|true
[1]|[]|1|false
"abc"|"abd"|-1|true
"\u00e9"|"e"|1|false
"\ud83d\ude00"|"\uffff"|1|false
-1.5|-1|-1|true
1e300|1.5|1|false
[3, "3"]|[3, "3"]|0|false
[[1], {"a": 1}]|[[2], {"a": 1}]|-1|true
`

// TestCypherCompareTable pins cypherCompare to PostgreSQL's own
// cypher_compare: every pair of a value of each JSON type (plus a missing
// property), then same-type pairs through every branch of the body.
func TestCypherCompareTable(t *testing.T) {
	byName := map[string]int{}
	for i, v := range cypherCompareValues {
		byName[v.name] = i
	}
	rows := parsePGCompareRows(t, cypherCompareMatrix)
	if want := len(cypherCompareValues) * len(cypherCompareValues); len(rows) != want {
		t.Fatalf("matrix has %d rows, want %d", len(rows), want)
	}
	for _, r := range rows {
		li, lok := byName[r.left]
		ri, rok := byName[r.right]
		if !lok || !rok {
			t.Fatalf("matrix row %q|%q names an unknown value", r.left, r.right)
		}
		l, rv := cypherCompareValues[li], cypherCompareValues[ri]
		assertCypherCompare(t, r, l.value, rv.value, l.present, rv.present)
	}

	for _, r := range parsePGCompareRows(t, cypherCompareSameType) {
		var l, rv any
		if err := json.Unmarshal([]byte(r.left), &l); err != nil {
			t.Fatalf("decode %s: %v", r.left, err)
		}
		if err := json.Unmarshal([]byte(r.right), &rv); err != nil {
			t.Fatalf("decode %s: %v", r.right, err)
		}
		assertCypherCompare(t, r, l, rv, true, true)
	}
}

// TestCypherCompareDeclinesOutsideTheValueModel: a Go value no jsonb value
// corresponds to (an int64 here; the value model's numbers are float64)
// declines wherever the comparison meets it, inside a list as at the top,
// rather than reading as NULL. An element the comparison never reaches does
// not matter: an earlier pair decides whatever it stood for.
func TestCypherCompareDeclinesOutsideTheValueModel(t *testing.T) {
	for _, tc := range []struct {
		name               string
		a, b               any
		aPresent, bPresent bool
		wantErr            bool
		wantCmp            int
		wantOK             bool
	}{
		{"top level", int64(3), float64(3), true, true, true, 0, false},
		{"top level, other missing", int64(3), nil, true, false, true, 0, false},
		{"nested", []any{int64(1)}, []any{float64(1)}, true, true, true, 0, false},
		{"nested, both sides", []any{float64(1), []any{int64(2)}}, []any{float64(1), []any{int64(2)}}, true, true, true, 0, false},
		{"nested, never reached", []any{float64(1), int64(2)}, []any{float64(2), float64(2)}, true, true, false, -1, true},
	} {
		cmp, ok, err := cypherCompare(tc.a, tc.b, tc.aPresent, tc.bPresent)
		if (err != nil) != tc.wantErr || (!tc.wantErr && (cmp != tc.wantCmp || ok != tc.wantOK)) {
			t.Errorf("%s: (%d, %v, %v), want err=%v cmp=%d ok=%v", tc.name, cmp, ok, err, tc.wantErr, tc.wantCmp, tc.wantOK)
		}
		if tc.wantErr && !errors.Is(err, ErrUnsupported) {
			t.Errorf("%s: %v, want ErrUnsupported", tc.name, err)
		}
	}
}

type pgCompareRow struct {
	left, right string
	cmp, lt     string
}

func parsePGCompareRows(t *testing.T, text string) []pgCompareRow {
	t.Helper()
	var rows []pgCompareRow
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		fields := strings.Split(line, "|")
		if len(fields) != 4 {
			t.Fatalf("bad row %q", line)
		}
		rows = append(rows, pgCompareRow{fields[0], fields[1], fields[2], fields[3]})
	}
	return rows
}

// assertCypherCompare checks cypherCompare(a, b) against one PostgreSQL row:
// the comparison and the `<` built on it.
func assertCypherCompare(t *testing.T, r pgCompareRow, a, b any, aPresent, bPresent bool) {
	t.Helper()
	cmp, ok, err := cypherCompare(a, b, aPresent, bPresent)
	if err != nil {
		t.Errorf("cypher_compare(%s, %s): %v", r.left, r.right, err)
		return
	}
	got, gotLT := "NULL", "NULL"
	if ok {
		got, gotLT = fmt.Sprint(cmp), fmt.Sprint(cmp < 0)
	}
	if got != r.cmp || gotLT != r.lt {
		t.Errorf("cypher_compare(%s, %s) = %s (< %s), PostgreSQL %s (< %s)", r.left, r.right, got, gotLT, r.cmp, r.lt)
	}
}

// TestTypedOrderingDoesNotMaskACastError: a pushed predicate under
// dialect.V1 that is not TRUE for a row must not hide an error a later one
// raises on the same row. PostgreSQL sorts a scan's quals by estimated cost
// (order_qual_clauses) and cypher_compare is a plpgsql function of cost 100,
// so in
//
//	WHERE n.x < 5 AND NOT n.x IN [-1.0, 0.0]
//
// the IN's `(p ->> 'x')::float8` cast runs first, on every row, and the list
// ["86400"] makes the query an error (EXPLAIN shows the filter reordered;
// the statement fails with 22P02). Among several cypher_compare quals the
// cheapest runs first, so no written order is safe: predicatesAdmit
// evaluates every pushed predicate of a row, and an error in any declines
// (the last four queries: `size(n.a) > size(n.b)` and `n.x < size(n.l)` are
// FALSE or NULL for the second node, so in written order they ended its
// evaluation before the failing IN). PostgreSQL reorders dawgs v0.x's quals
// by cost too, so dialect.Legacy evaluates every pushed predicate as well;
// there most of these fail on the comparison's own cast, the cheap one,
// which meets the list first.
func TestTypedOrderingDoesNotMaskACastError(t *testing.T) {
	const k snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{"x": 3, "l": []any{1, 2}, "y": 1, "z": 1, "a": []any{1, 2, 3}, "b": []any{1}}},
		{2, []snapshot.KindID{k}, map[string]any{"x": []any{"86400"}, "l": []any{1}, "y": "c", "z": []any{"q"}, "a": []any{1}, "b": []any{1, 2}}},
	}, nil)
	for _, query := range []string{
		`MATCH (n:K) WHERE n.x < 5 AND NOT n.x IN [-1.0, 0.0] RETURN n`,
		`MATCH (n:K) WHERE NOT n.x IN [-1.0, 0.0] AND n.x < 5 RETURN n`,
		`MATCH (n:K) WHERE (n.x < 5 OR n.x > 7) AND n.x IN [1.0] RETURN n`,
		`MATCH (n:K) WHERE (n.y < 5 OR n.z IN [1.0]) AND size(n.a) > size(n.b) RETURN n`,
		`MATCH (n:K) WHERE size(n.a) > size(n.b) AND (n.y < 5 OR n.z IN [1.0]) RETURN n`,
		`MATCH (n:K) WHERE n.x < size(n.l) AND (n.y < 5 OR n.z IN [1.0]) RETURN n`,
		`MATCH (n:K) WHERE (n.x < 5 OR n.x > 7) AND (n.y < 5 OR n.z IN [1.0]) RETURN n`,
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			q := planUnder(t, snap, d, query)
			if _, err := Execute(&Env{Dialect: d, Snap: snap}, q, generousBudget); !errors.Is(err, ErrRuntimeCast) {
				t.Errorf("%v %s: got %v, want ErrRuntimeCast (PostgreSQL's cast error)", d, query, err)
			}
		}
	}
}

// TestTypedOrderingKeepsThePrecisionFence: a stored 9007199254740992 and the
// literal 9007199254740993 are one float64, so serving `n.x >= 9007199254740993`
// would match a row PostgreSQL's exact numeric comparison rejects. The
// literal declines (evalLiteralValue) under both dialects, the cypher_compare
// path included.
func TestTypedOrderingKeepsThePrecisionFence(t *testing.T) {
	const k snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{"x": float64(9007199254740992)}},
	}, nil)
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, query := range []string{
			`MATCH (n:K) WHERE n.x >= 9007199254740993 RETURN n`,
			`MATCH (n:K) WHERE 9007199254740993 <= n.x RETURN n`,
			`MATCH (n:K) WHERE n.x < -9007199254740993 RETURN n`,
		} {
			if got, served := servedIDsUnder(t, snap, d, query); served {
				t.Errorf("%v %s: served %v, want a decline", d, query, got)
			}
		}
		if got, served := servedIDsUnder(t, snap, d, `MATCH (n:K) WHERE n.x >= 9007199254740992 RETURN n`); d == dialect.V1 && (!served || fmt.Sprint(got) != "[1]") {
			t.Errorf("%v control: served=%v %v, want [1]", d, served, got)
		}
	}
}

// servedIDsUnder plans and executes q under d, returning the database ids of
// its node column and whether it was served (planned and executed without
// an error).
func servedIDsUnder(t *testing.T, snap *snapshot.View, d dialect.Dialect, q string) ([]uint64, bool) {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), q)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", q, err)
	}
	pq, ok := Plan(rq, snap, d)
	if !ok {
		return nil, false
	}
	rs, err := Execute(&Env{Dialect: d, Snap: snap, CaseMapping: CaseMappingUnicode}, pq, generousBudget)
	if err != nil {
		return nil, false
	}
	ids := make([]uint64, 0, len(rs.Rows))
	for _, row := range rs.Rows {
		ids = append(ids, snap.GraphID(row[0].Node))
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return ids, true
}

// TestTypedOrderingFollowsTheDialect: over 3, "3", 7 and "7", `n.x < 5` is
// {3, "3"} under dawgs v0.x, which casts the text, and {3} under v1.0, where
// a string and a number are incomparable. Both are PostgreSQL's answers
// (TestTryCypherTypedOrderingFollowsTheDialect checks them against it).
func TestTypedOrderingFollowsTheDialect(t *testing.T) {
	const k snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{"x": 3}},
		{2, []snapshot.KindID{k}, map[string]any{"x": "3"}},
		{3, []snapshot.KindID{k}, map[string]any{"x": 7}},
		{4, []snapshot.KindID{k}, map[string]any{"x": "7"}},
	}, nil)
	for _, tc := range []struct {
		d    dialect.Dialect
		want []uint64
	}{
		{dialect.Legacy, []uint64{1, 2}},
		{dialect.V1, []uint64{1}},
	} {
		got, served := servedIDsUnder(t, snap, tc.d, `MATCH (n:K) WHERE n.x < 5 RETURN n`)
		if !served || fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%v: served=%v %v, want %v", tc.d, served, got, tc.want)
		}
	}
}

// TestTypedOrderingShapesFollowTheDialect pins which ordered comparisons
// each dialect serves. Under dialect.V1 every operand of a cypher_compare
// comparison must be a node property, a string, boolean or null literal or a
// statically numeric expression, so a property against another, a string, a
// boolean, a bare numeric WITH alias, or in parentheses is served there and
// declined under dialect.Legacy, whose casts cannot run them; so is a
// coalesce(), whose jsonb value dawgs v1.0 compares. Arithmetic over a
// property, a list literal, a WITH-carried property and a relationship's
// property decline under both. Every V1 answer here is PostgreSQL's, read from
// dawgs v1.0.2 over this fixture.
func TestTypedOrderingShapesFollowTheDialect(t *testing.T) {
	const (
		k snapshot.KindID = 1
		r snapshot.KindID = 2
	)
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K", r: "R"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{"x": 3, "y": 4}},
		{2, []snapshot.KindID{k}, map[string]any{"x": "a", "y": "b"}},
		{3, []snapshot.KindID{k}, map[string]any{"x": "B", "y": 1}},
		{4, []snapshot.KindID{k}, map[string]any{"x": false, "y": true}},
		{5, []snapshot.KindID{k}, map[string]any{"x": []any{1}, "y": []any{1, 2}}},
		{6, []snapshot.KindID{k}, map[string]any{"x": nil, "y": 1}},
		{7, []snapshot.KindID{k}, map[string]any{"y": 1}},
	}, []execEdgeSpec{{100, 1, 2, r}})
	for _, tc := range []struct {
		query string
		v1    []uint64 // nil: declined under dialect.V1 too
	}{
		{`MATCH (n:K) WHERE n.x < n.y RETURN n`, []uint64{1, 2, 4, 5}},
		{`MATCH (n:K) WHERE (n.x) < 5 RETURN n`, []uint64{1}},
		{`MATCH (n:K) WHERE n.x < 'b' RETURN n`, []uint64{2, 3}},
		{`MATCH (n:K) WHERE 'a' <= n.x RETURN n`, []uint64{2}},
		{`MATCH (n:K) WHERE n.x < true RETURN n`, []uint64{4}},
		{`MATCH (n:K) WHERE n.x < null RETURN n`, []uint64{}},
		{`WITH 4 AS d MATCH (n:K) WHERE n.x < d RETURN n`, []uint64{1}},
		{`MATCH (n:K) WHERE coalesce(n.x, 0) < 5 RETURN n`, []uint64{1, 6, 7}},
		{`MATCH (n:K) WHERE n.x + 1 < 5 RETURN n`, nil},
		{`MATCH (n:K) WHERE n.x < [2] RETURN n`, nil},
		{`MATCH (n:K) WITH n.x AS x WHERE x < 5 RETURN x`, nil},
		{`MATCH (n:K)-[r:R]->(m:K) WHERE r.x < 5 RETURN n`, nil},
		{`MATCH (n:K)-[r:R]->(m:K) WHERE r.x < m.y RETURN n`, nil},
	} {
		if _, served := servedIDsUnder(t, snap, dialect.Legacy, tc.query); served {
			t.Errorf("legacy %s: served; dawgs v0.x cannot run it as written", tc.query)
		}
		got, served := servedIDsUnder(t, snap, dialect.V1, tc.query)
		switch {
		case tc.v1 == nil && served:
			t.Errorf("v1 %s: served %v, want a decline", tc.query, got)
		case tc.v1 != nil && (!served || fmt.Sprint(got) != fmt.Sprint(tc.v1)):
			t.Errorf("v1 %s: served=%v %v, want %v", tc.query, served, got, tc.v1)
		}
	}
}

// TestPushedPatternPredicateEdgeScanIsMetered: predicatesAdmit evaluates
// every pushed predicate of every candidate, under both dialects, so a
// pattern predicate's edge scan (hasKindedNeighbor) runs for each one and is
// charged per edge examined, as an expansion's adjacency is. 60 users with
// 60 edges each to a non-Group node make `NOT (u)-[:R]->(:Group)` scan 3,600
// edges: past a 2,000-unit budget, and served in full within a generous one.
func TestPushedPatternPredicateEdgeScanIsMetered(t *testing.T) {
	const (
		user  snapshot.KindID = 1
		other snapshot.KindID = 2
		group snapshot.KindID = 3
		rel   snapshot.KindID = 4
	)
	var (
		nodes []execNodeSpec
		edges []execEdgeSpec
	)
	const users, degree = 60, 60
	for u := 0; u < users; u++ {
		nodes = append(nodes, execNodeSpec{uint64(u + 1), []snapshot.KindID{user}, map[string]any{}})
	}
	for o := 0; o < degree; o++ {
		nodes = append(nodes, execNodeSpec{uint64(1000 + o), []snapshot.KindID{other}, map[string]any{}})
	}
	nodes = append(nodes, execNodeSpec{5000, []snapshot.KindID{group}, map[string]any{}})
	id := uint64(10000)
	for u := 0; u < users; u++ {
		for o := 0; o < degree; o++ {
			edges = append(edges, execEdgeSpec{id, uint64(u + 1), uint64(1000 + o), rel})
			id++
		}
	}
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{user: "User", other: "Other", group: "Group", rel: "R"}, nodes, edges)
	const query = `MATCH (u:User) WHERE NOT (u)-[:R]->(:Group) RETURN u`
	small := Budgets{MaxRows: 10000, MaxWork: 2000}

	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		q := planUnder(t, snap, d, query)
		if _, err := Execute(&Env{Dialect: d, Snap: snap}, q, small); !errors.Is(err, ErrBudget) {
			t.Fatalf("%v: got %v, want ErrBudget (3,600 edge visits charged)", d, err)
		}
		if rs, err := Execute(&Env{Dialect: d, Snap: snap}, q, generousBudget); err != nil || len(rs.Rows) != users {
			t.Fatalf("%v generous budget: %v rows, %v; want %d rows", d, rowCount(rs), err, users)
		}
	}
}

// TestBoundPatternPredicateEdgeScanIsMetered: a pattern predicate whose two
// endpoints are both bound probes one (src, dst) pair with hasAdjacentEdge,
// which walks src's outgoing edges and charges each one examined -- on a base
// view and on an overlay alike, the two branches it takes. 60 users with 60
// edges each to other nodes make `NOT (u)-[:R]->(g)` against one group scan
// 3,600 edges: past a 2,000-unit budget, and served in full within a generous
// one.
func TestBoundPatternPredicateEdgeScanIsMetered(t *testing.T) {
	const (
		user  snapshot.KindID = 1
		other snapshot.KindID = 2
		group snapshot.KindID = 3
		rel   snapshot.KindID = 4
	)
	var (
		nodes []execNodeSpec
		edges []execEdgeSpec
	)
	const users, degree = 60, 60
	for u := 0; u < users; u++ {
		nodes = append(nodes, execNodeSpec{uint64(u + 1), []snapshot.KindID{user}, map[string]any{}})
	}
	for o := 0; o < degree; o++ {
		nodes = append(nodes, execNodeSpec{uint64(1000 + o), []snapshot.KindID{other}, map[string]any{}})
	}
	nodes = append(nodes, execNodeSpec{5000, []snapshot.KindID{group}, map[string]any{}})
	id := uint64(10000)
	for u := 0; u < users; u++ {
		for o := 0; o < degree; o++ {
			edges = append(edges, execEdgeSpec{id, uint64(u + 1), uint64(1000 + o), rel})
			id++
		}
	}
	kinds := map[snapshot.KindID]string{user: "User", other: "Other", group: "Group", rel: "R"}
	base := buildExecSnapshot(t, kinds, nodes, edges)
	var seg snapshot.SegmentBuilder
	seg.AddEdgeState(99999, 1000, 1001, rel)
	overlay := buildExecSnapshot(t, kinds, nodes, edges).WithSegment(seg.Build())
	if !overlay.Overlay() {
		t.Fatal("the overlay view has no delta: its branch would go untested")
	}
	const query = `MATCH (u:User), (g:Group) WHERE NOT (u)-[:R]->(g) RETURN u, g`
	small := Budgets{MaxRows: 10000, MaxWork: 2000}

	for name, snap := range map[string]*snapshot.View{"base": base, "overlay": overlay} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			q := planUnder(t, snap, d, query)
			if _, err := Execute(&Env{Dialect: d, Snap: snap}, q, small); !errors.Is(err, ErrBudget) {
				t.Fatalf("%s/%v: got %v, want ErrBudget (3,600 edge visits charged)", name, d, err)
			}
			if rs, err := Execute(&Env{Dialect: d, Snap: snap}, q, generousBudget); err != nil || len(rs.Rows) != users {
				t.Fatalf("%s/%v generous budget: %v rows, %v; want %d rows", name, d, rowCount(rs), err, users)
			}
		}
	}
}

func rowCount(rs *ResultSet) int {
	if rs == nil {
		return 0
	}
	return len(rs.Rows)
}
