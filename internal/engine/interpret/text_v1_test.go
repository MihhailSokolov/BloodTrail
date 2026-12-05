// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestTextSemanticsFollowTheDialect pins, per dialect, the answers dawgs
// v0.x and v1.0 give the text, coalesce and null shapes whose SQL v1.0
// changed. A nil answer is a decline. Every answer is PostgreSQL's under the
// matching dawgs version (the integration tests in
// text_semantics_v1_integration_test.go compare the same shapes with it).
func TestTextSemanticsFollowTheDialect(t *testing.T) {
	const k snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K"}, []execNodeSpec{
		// S7: a missing, a JSON-null and two string objectids.
		{1, []snapshot.KindID{k}, map[string]any{"name": "AXBc"}},
		{2, []snapshot.KindID{k}, map[string]any{"name": "A_Bc", "objectid": nil}},
		{3, []snapshot.KindID{k}, map[string]any{"name": "n3", "objectid": "x-512"}},
		{4, []snapshot.KindID{k}, map[string]any{"name": "n4", "objectid": "x"}},
		// S9: the string "0" and the number 0; two system_tags.
		{5, []snapshot.KindID{k}, map[string]any{"name": "n5", "x": "0", "s": "adminXtierX0"}},
		{6, []snapshot.KindID{k}, map[string]any{"name": "n6", "x": 0, "s": "admin_tier_0"}},
		// S11: a JSON null against a value, and a value against a value.
		{7, []snapshot.KindID{k}, map[string]any{"name": "n7", "p": nil, "q": "x"}},
		{8, []snapshot.KindID{k}, map[string]any{"name": "n8", "p": "y", "q": "x"}},
		{9, []snapshot.KindID{k}, map[string]any{"name": "n9", "p": nil, "q": nil}},
	}, nil)

	for _, tc := range []struct {
		query      string
		legacy, v1 []uint64
	}{
		{`MATCH (n:K) WHERE NOT n.objectid ENDS WITH '-512' RETURN n`,
			[]uint64{1, 2, 4, 5, 6, 7, 8, 9}, []uint64{4}},
		{`MATCH (n:K) WHERE NOT (n.objectid ENDS WITH '-512') RETURN n`,
			[]uint64{1, 2, 4, 5, 6, 7, 8, 9}, []uint64{4}},
		{`MATCH (n:K) WHERE n.objectid ENDS WITH '-512' RETURN n`, []uint64{3}, []uint64{3}},
		{`MATCH (n:K) WHERE coalesce(n.x, 0) = 0 RETURN n`, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}, []uint64{1, 2, 3, 4, 6, 7, 8, 9}},
		{`MATCH (n:K) WHERE coalesce(n.s, '') CONTAINS 'admin_tier_0' RETURN n`, []uint64{5, 6}, []uint64{6}},
		// Arithmetic over a coalesce() is cypher_arithmetic under v1.0, which
		// the evaluator does not reproduce (coalesceArithmeticV1).
		{`MATCH (n:K) WHERE coalesce(n.x, 0) + 1 = 1 RETURN n`, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}, nil},
		{`MATCH (n:K) WHERE -coalesce(n.x, 0) = 0 RETURN n`, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9}, nil},
		{`MATCH (n:K) WHERE toLower(n.name) STARTS WITH 'a_b' RETURN n`, []uint64{1, 2}, []uint64{2}},
		{`MATCH (n:K) WHERE n.p <> n.q RETURN n`, []uint64{7, 8}, []uint64{8}},
		{`MATCH (n:K) WHERE n.p = n.q RETURN n`, []uint64{9}, []uint64{}},
		{`MATCH (n:K) WHERE NOT n.p = n.q RETURN n`, []uint64{7, 8}, []uint64{8}},
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			want := tc.legacy
			if d == dialect.V1 {
				want = tc.v1
			}
			got, served := servedIDsUnder(t, snap, d, tc.query)
			switch {
			case want == nil && served:
				t.Errorf("%v %s: served %v, want a decline", d, tc.query, got)
			case want != nil && (!served || fmt.Sprint(got) != fmt.Sprint(want)):
				t.Errorf("%v %s: served=%v %v, want %v", d, tc.query, served, got, want)
			}
		}
	}
}

// TestStringPredicatesV1TreatNonStringsAsNull: under dawgs v1.0 a string
// predicate over a property or a coalesce() is NULL for every value that is
// not a string, so the engine serves it over data dawgs v0.x would match by
// the value's `->>` text (which the engine declines). The needle is literal.
func TestStringPredicatesV1TreatNonStringsAsNull(t *testing.T) {
	const k snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{}},
		{2, []snapshot.KindID{k}, map[string]any{"p": nil}},
		{3, []snapshot.KindID{k}, map[string]any{"p": "a_c"}},
		{4, []snapshot.KindID{k}, map[string]any{"p": "abc"}},
		{5, []snapshot.KindID{k}, map[string]any{"p": `a\c`}},
		{6, []snapshot.KindID{k}, map[string]any{"p": 5}},
		{7, []snapshot.KindID{k}, map[string]any{"p": true}},
		{8, []snapshot.KindID{k}, map[string]any{"p": []any{"a_c"}}},
		{9, []snapshot.KindID{k}, map[string]any{"p": map[string]any{"a": "c"}}},
	}, nil)

	for _, tc := range []struct {
		query string
		v1    []uint64
	}{
		{`MATCH (n:K) WHERE n.p STARTS WITH 'a_' RETURN n`, []uint64{3}},
		{`MATCH (n:K) WHERE (n.p) STARTS WITH 'a_' RETURN n`, []uint64{3}},
		{`MATCH (n:K) WHERE n.p CONTAINS '\\' RETURN n`, []uint64{5}},
		{`MATCH (n:K) WHERE NOT n.p STARTS WITH 'a_' RETURN n`, []uint64{4, 5}},
		{`MATCH (n:K) WHERE NOT n.p =~ 'a.c' RETURN n`, []uint64{}},
		{`MATCH (n:K) WHERE n.p =~ 'a.c' RETURN n`, []uint64{3, 4, 5}},
		{`MATCH (n:K) WHERE coalesce(n.p, 'zz') STARTS WITH 'z' RETURN n`, []uint64{1, 2}},
		{`MATCH (n:K) WHERE NOT coalesce(n.p, '') CONTAINS 'b' RETURN n`, []uint64{1, 2, 3, 5}},
	} {
		if got, served := servedIDsUnder(t, snap, dialect.Legacy, tc.query); served {
			t.Errorf("legacy %s: served %v; dawgs v0.x matches the number's text here", tc.query, got)
		}
		got, served := servedIDsUnder(t, snap, dialect.V1, tc.query)
		if !served || fmt.Sprint(got) != fmt.Sprint(tc.v1) {
			t.Errorf("v1 %s: served=%v %v, want %v", tc.query, served, got, tc.v1)
		}
	}
}

// TestV1StringAnchorTakesTheNeedleLiterally pins the string-index anchors
// under dialect.V1, where dawgs escapes every literal needle: the anchor must
// narrow on the needle itself, not on a literal run of the needle read as a
// LIKE pattern. `(n.name) STARTS WITH 'a\\_b'` is the literal prefix `a\_b`
// under V1, which only the first fixture name has; read as the v0.x pattern
// `a\_b%` it would anchor on "a_b" and miss it. The budget is far too small
// to have walked the User bitmap, so the answer came from the index.
func TestV1StringAnchorTakesTheNeedleLiterally(t *testing.T) {
	const kiUser snapshot.KindID = 1
	var nodes []execNodeSpec
	for i := 0; i < 4000; i++ {
		nodes = append(nodes, execNodeSpec{uint64(i + 1), []snapshot.KindID{kiUser},
			map[string]any{"name": fmt.Sprintf("user%04d", i)}})
	}
	nodes = append(nodes,
		execNodeSpec{5001, []snapshot.KindID{kiUser}, map[string]any{"name": `a\_b1`}},
		execNodeSpec{5002, []snapshot.KindID{kiUser}, map[string]any{"name": "a_b2"}},
		execNodeSpec{5003, []snapshot.KindID{kiUser}, map[string]any{"name": "aXb3"}},
	)
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{kiUser: "User"}, nodes, nil)
	tight := Budgets{MaxRows: 100, MaxWork: 200, MaxLiveRows: 1000}

	for _, tc := range []struct {
		query      string
		legacy, v1 []uint64
	}{
		{`MATCH (n:User) WHERE (n.name) STARTS WITH 'a\\_b' RETURN n`, []uint64{5002}, []uint64{5001}},
		{`MATCH (n:User) WHERE (n.name) STARTS WITH 'a_b' RETURN n`, []uint64{5002, 5003}, []uint64{5002}},
		{`MATCH (n:User) WHERE coalesce(n.name, '') STARTS WITH 'a_b' RETURN n`, []uint64{5002, 5003}, []uint64{5002}},
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			want := tc.legacy
			if d == dialect.V1 {
				want = tc.v1
			}
			got, err := execIDsUnder(t, snap, d, tc.query, tight)
			if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("%v %s: %v, err %v; want %v", d, tc.query, got, err, want)
			}
		}
	}

	// CONTAINS scans the property's population, which here is every User,
	// so no anchor is taken; the per-row match is literal under V1 too.
	const contains = `MATCH (n:User) WHERE coalesce(n.name, '') CONTAINS '\\_b' RETURN n`
	for d, want := range map[dialect.Dialect][]uint64{dialect.Legacy: {5001, 5002}, dialect.V1: {5001}} {
		if got, served := servedIDsUnder(t, snap, d, contains); !served || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%v %s: served=%v %v, want %v", d, contains, served, got, want)
		}
	}
}

// execIDsUnder plans q under d (which must serve it) and executes it within
// b, returning the sorted node ids of the first column.
func execIDsUnder(t *testing.T, snap *snapshot.View, d dialect.Dialect, q string, b Budgets) ([]uint64, error) {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), q)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", q, err)
	}
	pq, ok := Plan(rq, snap, d)
	if !ok {
		return nil, errors.New("declined")
	}
	rs, err := Execute(&Env{Dialect: d, Snap: snap, CaseMapping: CaseMappingUnicode}, pq, b)
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, 0, len(rs.Rows))
	for _, row := range rs.Rows {
		ids = append(ids, snap.GraphID(row[0].Node))
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return ids, nil
}

// TestSizeFollowsTheDialect: dawgs v0.x lowers size() to jsonb_array_length,
// which PostgreSQL refuses for a JSON null or a string (the engine declines);
// dawgs v1.0 lowers it to cypher_size, which is NULL for a JSON null and the
// character count of a string, and still refuses a number.
func TestSizeFollowsTheDialect(t *testing.T) {
	const k, kn snapshot.KindID = 1, 2
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{k: "K", kn: "N"}, []execNodeSpec{
		{1, []snapshot.KindID{k}, map[string]any{"v": []any{"a", "b"}}},
		{2, []snapshot.KindID{k}, map[string]any{"v": "héllo"}},
		{3, []snapshot.KindID{k}, map[string]any{"v": ""}},
		{4, []snapshot.KindID{k}, map[string]any{"v": nil}},
		{5, []snapshot.KindID{k}, map[string]any{}},
		{6, []snapshot.KindID{kn}, map[string]any{"v": 5}},
	}, nil)

	for _, tc := range []struct {
		query      string
		legacy, v1 []uint64
	}{
		{`MATCH (n:K) WHERE size(n.v) = 5 RETURN n`, nil, []uint64{2}},
		{`MATCH (n:K) WHERE size(n.v) < 3 RETURN n`, nil, []uint64{1, 3}},
		{`MATCH (n:K) WHERE NOT size(n.v) = 2 RETURN n`, nil, []uint64{2, 3}},
		{`MATCH (n:N) WHERE size(n.v) = 1 RETURN n`, nil, nil},
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			want := tc.legacy
			if d == dialect.V1 {
				want = tc.v1
			}
			got, served := servedIDsUnder(t, snap, d, tc.query)
			switch {
			case want == nil && served:
				t.Errorf("%v %s: served %v, want a decline", d, tc.query, got)
			case want != nil && (!served || fmt.Sprint(got) != fmt.Sprint(want)):
				t.Errorf("%v %s: served=%v %v, want %v", d, tc.query, served, got, want)
			}
		}
	}

	for _, tc := range []struct {
		val     any
		ok      bool
		want    any
		present bool
		err     error
	}{
		{[]any{1, 2, 3}, true, float64(3), true, nil},
		{"héllo", true, float64(5), true, nil},
		{"", true, float64(0), true, nil},
		{nil, true, nil, false, nil},
		{nil, false, nil, false, nil},
		{float64(5), true, nil, false, ErrRuntimeCast},
		{true, true, nil, false, ErrRuntimeCast},
		{map[string]any{"a": 1}, true, nil, false, ErrRuntimeCast},
	} {
		got, present, err := cypherSizeV1(tc.val, tc.ok)
		if got != tc.want || present != tc.present || !errors.Is(err, tc.err) {
			t.Errorf("cypherSizeV1(%#v, %v) = %v, %v, %v; want %v, %v, %v", tc.val, tc.ok, got, present, err, tc.want, tc.present, tc.err)
		}
	}
}
