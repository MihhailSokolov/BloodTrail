// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestNormalizeNumbersV1 pins the rule for numbers the interpreter already
// holds as float64: an integral value whose canonical spelling is an int64
// becomes that int64, recursively through lists and maps; a fractional
// value, or an integral one spelled beyond int64 (spec 6.3) -- -2^63 is
// spelled -9223372036854776000 -- stays float64.
func TestNormalizeNumbersV1(t *testing.T) {
	twoTo63 := math.Ldexp(1, 63)
	for _, tc := range []struct {
		in, want any
	}{
		{float64(5), int64(5)},
		{float64(-5), int64(-5)},
		{float64(0), int64(0)},
		{math.Copysign(0, -1), int64(0)},
		{1.5, 1.5},
		{-0.5, -0.5},
		{float64(9007199254740992), int64(9007199254740992)},
		{-twoTo63, -twoTo63},
		{twoTo63, twoTo63},
		{float64(1e19), float64(1e19)},
		{"[1]", "[1]"},
		{true, true},
		{nil, nil},
		{[]any{float64(1), 2.5, "x"}, []any{int64(1), 2.5, "x"}},
		{map[string]any{"a": float64(1), "b": []any{float64(2), map[string]any{"c": 0.25}}},
			map[string]any{"a": int64(1), "b": []any{int64(2), map[string]any{"c": 0.25}}}},
		{[]any{}, []any{}},
		{map[string]any{}, map[string]any{}},
	} {
		if got := normalizeNumbersV1(tc.in); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("normalizeNumbersV1(%#v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}

	// The interpreter's own value is left as it was: a carried value may be
	// read again for another row.
	in := []any{float64(1), map[string]any{"a": float64(2)}}
	_ = normalizeNumbersV1(in)
	if !reflect.DeepEqual(in, []any{float64(1), map[string]any{"a": float64(2)}}) {
		t.Fatalf("normalizeNumbersV1 changed its input: %#v", in)
	}
}

// TestDecodeJSONV1 pins the token rule dawgs v1.0's codec decodes stored
// JSON with (internal/jsonutil/numbers.go): an integer token is an int64,
// exactly, and a token with '.', 'e' or 'E' is a float64 whatever its value.
// An integer token beyond int64 is an error there; here it is a float64
// (spec 6.3).
func TestDecodeJSONV1(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want any
	}{
		{`[1, 2.5]`, []any{int64(1), 2.5}},
		{`[5.0]`, []any{float64(5)}},
		{`[1e2, 1E2, 2.50]`, []any{float64(100), float64(100), 2.5}},
		{`[-5, 0, -0]`, []any{int64(-5), int64(0), int64(0)}},
		{`[9007199254740993]`, []any{int64(9007199254740993)}},
		{`[9223372036854775807, -9223372036854775808]`, []any{int64(math.MaxInt64), int64(math.MinInt64)}},
		{`[9223372036854775808]`, []any{math.Ldexp(1, 63)}},
		{`[10000000000000000000]`, []any{float64(1e19)}},
		{`{"a": 1, "b": {"c": [0, -0.5]}, "s": "[1]"}`, map[string]any{"a": int64(1), "b": map[string]any{"c": []any{int64(0), -0.5}}, "s": "[1]"}},
		{`[null, true, "x"]`, []any{nil, true, "x"}},
		{`[]`, []any{}},
		{`{}`, map[string]any{}},
	} {
		got, err := decodeJSONV1([]byte(tc.raw))
		if err != nil {
			t.Errorf("decodeJSONV1(%s): %v", tc.raw, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("decodeJSONV1(%s) = %#v, want %#v", tc.raw, got, tc.want)
		}
	}

	for _, raw := range []string{`[1`, `[1] [2]`, `[1` + strings.Repeat("0", 400) + `]`} {
		if got, err := decodeJSONV1([]byte(raw)); err == nil {
			t.Errorf("decodeJSONV1(%.20s...) = %#v, want an error", raw, got)
		}
	}
}

// TestDecodeJSONV1ShortcutsMatchTheTokenDecoder: decodeJSONV1 skips the
// token decoder for an empty list or object and for text that holds no
// number, where typing numbers by token cannot change anything. Each
// shortcut must give exactly the token decoder's value, a fresh one per
// call, and fail wherever it fails.
func TestDecodeJSONV1ShortcutsMatchTheTokenDecoder(t *testing.T) {
	for _, raw := range []string{
		`[]`, `{}`, ` [] `, `[ ]`, `{ }`,
		`["MSSQLSvc/host.corp.local:1433", "HTTP/web"]`,
		`["a\"1", "b\\", "é-2", "x\ny"]`,
		`[true, false, null, "", [], {}, [[]], {"a": []}]`,
		`{"k": "v", "n": null, "l": ["1", "-2"], "o": {"p": true}}`,
		`["-", "0", "e1"]`,
		`[1]`, `[-1]`, `["x", 2]`, `{"a": 0.5}`,
		`[9223372036854775808]`,
	} {
		want, wantErr := decodeJSONV1Tokens([]byte(raw))
		got, err := decodeJSONV1([]byte(raw))
		if (err != nil) != (wantErr != nil) {
			t.Errorf("decodeJSONV1(%s) error = %v, the token decoder's = %v", raw, err, wantErr)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("decodeJSONV1(%s) = %#v, the token decoder gives %#v", raw, got, want)
		}
	}

	for _, raw := range []string{`[`, `[] []`, `["a"] ["b"]`, `{"a"}`, `["a",]`, `[tru]`, `["a`, `[1` + strings.Repeat("0", 400) + `]`} {
		if _, wantErr := decodeJSONV1Tokens([]byte(raw)); wantErr == nil {
			t.Fatalf("the token decoder accepts %.20s: fix the fixture", raw)
		}
		if got, err := decodeJSONV1([]byte(raw)); err == nil {
			t.Errorf("decodeJSONV1(%.20s) = %#v, want an error", raw, got)
		}
	}

	// A caller may change the value it gets: a second call must not see that.
	first, _ := decodeJSONV1([]byte(`{}`))
	first.(map[string]any)["x"] = 1
	if second, _ := decodeJSONV1([]byte(`{}`)); len(second.(map[string]any)) != 0 {
		t.Fatalf("decodeJSONV1({}) handed out a shared map: %#v", second)
	}
	list, _ := decodeJSONV1([]byte(`["a"]`))
	list.([]any)[0] = "changed"
	if again, _ := decodeJSONV1([]byte(`["a"]`)); again.([]any)[0] != "a" {
		t.Fatalf("decodeJSONV1([\"a\"]) handed out a shared list: %#v", again)
	}
}

// TestDecodeJSONV1EmptyListAllocatesNothing: an empty list, which nearly
// every BloodHound user carries (serviceprincipalnames, sidhistory), is
// decoded once per served node, so its decode must not allocate, and a list
// of strings must cost less than the token decoder.
func TestDecodeJSONV1EmptyListAllocatesNothing(t *testing.T) {
	empty := []byte(`[]`)
	if allocs := testing.AllocsPerRun(100, func() { _, _ = decodeJSONV1(empty) }); allocs != 0 {
		t.Errorf("decodeJSONV1([]) allocates %v times, want 0", allocs)
	}
	raw := []byte(`["MSSQLSvc/host.corp.local:1433", "HTTP/web.corp.local"]`)
	fast := testing.AllocsPerRun(100, func() { _, _ = decodeJSONV1(raw) })
	tokens := testing.AllocsPerRun(100, func() { _, _ = decodeJSONV1Tokens(raw) })
	if fast >= tokens {
		t.Errorf("decodeJSONV1 of a string list allocates %v times, the token decoder %v: want fewer", fast, tokens)
	}
}

// v1ValuesKind is the one node kind the fixtures below carry, and
// v1ValuesEdge their one edge kind.
const (
	v1ValuesKind snapshot.KindID = 1
	v1ValuesEdge snapshot.KindID = 2
)

// v1ValuesBase builds a base whose nodes, database ids 1, 2, ..., carry bags
// as raw JSON, verbatim, and an edge 1001 from node 1 to node 2 when there
// are two. A spelling is written the way PostgreSQL's jsonb renders it,
// since that rendering is what the replica stores: `1e19` reaches the
// replica as 10000000000000000000.
func v1ValuesBase(t *testing.T, bags ...string) *snapshot.Snapshot {
	t.Helper()

	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{v1ValuesKind: "V", v1ValuesEdge: "R"})
	for i, bag := range bags {
		if err := b.AddNode(uint64(i+1), []snapshot.KindID{v1ValuesKind}, []byte(bag)); err != nil {
			t.Fatalf("AddNode(%d): %v", i+1, err)
		}
	}
	if len(bags) >= 2 {
		b.AddEdge(1001, 1, 2, v1ValuesEdge)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snap
}

// v1ValuesOverlay is the same nodes written after boot: a base holding one
// node (database id 1, no numbers), and bags as nodes 2, 3, ... of one delta
// segment, with an edge 1001 from node 1 to node 2. Review Focus 1: a delta
// node must materialise exactly as a base node does.
func v1ValuesOverlay(t *testing.T, bags ...string) *snapshot.View {
	t.Helper()

	base := v1ValuesBase(t, `{"name":"base"}`)
	var sb snapshot.SegmentBuilder
	for i, bag := range bags {
		if err := sb.AddNodeState(uint64(i+2), []snapshot.KindID{v1ValuesKind}, []byte(bag)); err != nil {
			t.Fatalf("AddNodeState(%d): %v", i+2, err)
		}
	}
	sb.AddEdgeState(1001, 1, 2, v1ValuesEdge)
	view := snapshot.NewView(base).WithSegment(sb.Build())
	if !view.Overlay() {
		t.Fatal("view.Overlay() = false, want true")
	}
	return view
}

// v1ValuesEngine is an enabled engine with dialect d over view, logging at
// Debug into the returned builder. Its pg driver is a bare one: every query
// below serves from the replica or declines before reaching PostgreSQL.
func v1ValuesEngine(t *testing.T, view *snapshot.View, d dialect.Dialect) (*Engine, *strings.Builder) {
	t.Helper()

	logs := &strings.Builder{}
	e := New(pg.NewDriver(size.Gibibyte, nil), nil, Config{
		Enabled: true,
		Dialect: d,
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	e.snap.Store(view)
	// As if the startup check had found a vetted libc UTF-8 ctype.
	e.caseMapping.Store(uint32(interpret.CaseMappingUnicode))
	return e, logs
}

// servedRows runs text through e.TryCypher, failing t on a decline, and
// returns every row's values.
//
// An engine under dialect.V1 on a dawgs v0.x build reads its column names
// off a v0.x translation, which leaves a property read bare, so it declines
// (column_names) rather than guess the name. That pairing never runs in
// production, so such a decline skips the case there; on a v1.0 build it
// fails as any other decline does.
func servedRows(t *testing.T, e *Engine, logs *strings.Builder, text string) [][]any {
	t.Helper()

	result, ok := e.TryCypher(context.Background(), nil, text, nil)
	if !ok {
		matches := declineReasonAttr.FindAllStringSubmatch(logs.String(), -1)
		if e.cfg.Dialect == dialect.V1 && graphtest.TestDialect() != dialect.V1 &&
			len(matches) == 1 && matches[0][1] == reasonColumnNames {
			t.Skipf("dialect.V1 on a %s build: the column names come from a dawgs v1.0 translation", graphtest.TestDialect())
		}
		t.Fatalf("TryCypher declined %q, want served\nlog:\n%s", text, logs.String())
	}
	defer result.Close()
	var rows [][]any
	for result.Next() {
		rows = append(rows, append([]any(nil), result.Values()...))
	}
	return rows
}

// servedNodeProps returns the property map of every node `MATCH (n:V)
// RETURN n` serves, by database id.
func servedNodeProps(t *testing.T, e *Engine, logs *strings.Builder) map[graph.ID]map[string]any {
	t.Helper()

	out := map[graph.ID]map[string]any{}
	for _, row := range servedRows(t, e, logs, `MATCH (n:V) RETURN n`) {
		node, ok := row[0].(*graph.Node)
		if !ok {
			t.Fatalf("RETURN n served %#v, want a *graph.Node", row[0])
		}
		out[node.ID] = node.Properties.Map
	}
	return out
}

// v1BriefNode is the task's value fixture, `1e19` written as PostgreSQL
// renders it.
const v1BriefNode = `{"i":5,"neg":-5,"z":0,"f":1.5,"l":[1,2.5],"m":{"a":1},"s":"[1]","big":10000000000000000000}`

// v1SpelledLists holds the spellings a list or object keeps that its float64
// values do not: the token, not the value, decides the type under V1.
const v1SpelledLists = `{"l":[5.0, 9007199254740993, 10000000000000000000, -9223372036854775808],"m":{"a":2.50,"b":7}}`

// TestMaterializeNodeV1 checks `RETURN n` for a base node and a delta node:
// under V1 every number is typed the way dawgs v1.0 decodes it (integers
// int64, decimals float64, an integer beyond int64 float64, a list or
// object element by its spelling, a string never decoded again); under
// Legacy every number is a float64, as before.
func TestMaterializeNodeV1(t *testing.T) {
	wantBrief := map[dialect.Dialect]map[string]any{
		dialect.V1: {
			"i": int64(5), "neg": int64(-5), "z": int64(0), "f": 1.5,
			"l": []any{int64(1), 2.5}, "m": map[string]any{"a": int64(1)},
			"s": "[1]", "big": float64(1e19),
		},
		dialect.Legacy: {
			"i": float64(5), "neg": float64(-5), "z": float64(0), "f": 1.5,
			"l": []any{float64(1), 2.5}, "m": map[string]any{"a": float64(1)},
			"s": "[1]", "big": float64(1e19),
		},
	}
	wantSpelled := map[dialect.Dialect]map[string]any{
		dialect.V1: {
			"l": []any{float64(5), int64(9007199254740993), float64(1e19), int64(math.MinInt64)},
			"m": map[string]any{"a": 2.5, "b": int64(7)},
		},
		dialect.Legacy: {
			"l": []any{float64(5), float64(9007199254740992), float64(1e19), float64(math.MinInt64)},
			"m": map[string]any{"a": 2.5, "b": float64(7)},
		},
	}

	for _, d := range []dialect.Dialect{dialect.V1, dialect.Legacy} {
		for _, layout := range []struct {
			name    string
			view    *snapshot.View
			briefID graph.ID
		}{
			{"base", snapshot.NewView(v1ValuesBase(t, v1BriefNode, v1SpelledLists)), 1},
			{"overlay", v1ValuesOverlay(t, v1BriefNode, v1SpelledLists), 2},
		} {
			t.Run(fmt.Sprintf("%s/%s", d, layout.name), func(t *testing.T) {
				e, logs := v1ValuesEngine(t, layout.view, d)
				got := servedNodeProps(t, e, logs)
				if !reflect.DeepEqual(got[layout.briefID], wantBrief[d]) {
					t.Errorf("node %d = %#v\nwant %#v", layout.briefID, got[layout.briefID], wantBrief[d])
				}
				if !reflect.DeepEqual(got[layout.briefID+1], wantSpelled[d]) {
					t.Errorf("node %d = %#v\nwant %#v", layout.briefID+1, got[layout.briefID+1], wantSpelled[d])
				}
			})
		}
	}
}

// TestNumberBoundariesV1 pins the edges of dialect.V1's integer range on
// every path a number takes out of the engine. 2^63-1024 is the largest
// float64 below 2^63, and its canonical spelling is 9223372036854775000,
// which dawgs v1.0 reads as that int64, not as the float64's own value
// 9223372036854774784; -2^64 is integral but outside int64, so it stays a
// float64. As a scalar property the replica types it from its canonical
// spelling (normalizeNumberV1), inside a list by its stored spelling
// (jsonNumberV1), and the two agree. Under Legacy both are float64.
func TestNumberBoundariesV1(t *testing.T) {
	top, low := math.Ldexp(1, 63)-1024, -math.Ldexp(1, 64)
	for _, tc := range []struct {
		in   float64
		want any
	}{
		{top, int64(9223372036854775000)},
		{low, low},
		{math.Ldexp(1, 53), int64(9007199254740992)},
		{math.Ldexp(1, 53) + 2, int64(9007199254740994)},
		{math.Ldexp(1, 60), int64(1152921504606847000)},
		{-math.Ldexp(1, 62), int64(-4611686018427388000)},
		{-math.Ldexp(1, 63), -math.Ldexp(1, 63)},
	} {
		if got := normalizeNumberV1(tc.in); got != tc.want {
			t.Errorf("normalizeNumberV1(%v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
	got, err := decodeJSONV1([]byte(`[9223372036854775000, -18446744073709552000]`))
	if err != nil || !reflect.DeepEqual(got, []any{int64(9223372036854775000), low}) {
		t.Errorf("decodeJSONV1 = %#v, %v; want [int64(9223372036854775000) float64(%v)]", got, err, low)
	}

	const bag = `{"top":9223372036854775000,"low":-18446744073709552000,"l":[9223372036854775000, -18446744073709552000]}`
	want := map[dialect.Dialect]map[string]any{
		dialect.V1:     {"top": int64(9223372036854775000), "low": low, "l": []any{int64(9223372036854775000), low}},
		dialect.Legacy: {"top": top, "low": low, "l": []any{top, low}},
	}
	for _, d := range []dialect.Dialect{dialect.V1, dialect.Legacy} {
		t.Run(d.String(), func(t *testing.T) {
			e, logs := v1ValuesEngine(t, snapshot.NewView(v1ValuesBase(t, bag)), d)
			if got := servedNodeProps(t, e, logs)[1]; !reflect.DeepEqual(got, want[d]) {
				t.Errorf("node = %#v\nwant %#v", got, want[d])
			}
		})
	}
}

// TestTryCypherV1DeclinesNodesHoldingNonCanonicalNumbers: a number whose
// stored spelling is not the rendering of its float64 cannot be given back
// as dawgs v1.0 returns it -- 9007199254740993 and 9223372036854775807 are
// exact int64s there, and the replica holds only their float64 -- so under
// V1 returning a node that holds one declines, base and delta alike. 5.0
// would be a float64(5) there, but all the replica keeps of its spelling is
// the mark that it is not canonical, which 9007199254740993 carries too.
// Under Legacy PostgreSQL returns the float64 as well, and the node is
// served as before.
func TestTryCypherV1DeclinesNodesHoldingNonCanonicalNumbers(t *testing.T) {
	for _, tc := range []struct {
		bag        string
		wantLegacy any
	}{
		{`{"x":9007199254740993}`, float64(9007199254740992)},
		{`{"x":9223372036854775807}`, math.Ldexp(1, 63)},
		{`{"x":5.0}`, float64(5)},
	} {
		for _, layout := range []struct {
			name string
			view func() *snapshot.View
			id   graph.ID
		}{
			{"base", func() *snapshot.View { return snapshot.NewView(v1ValuesBase(t, tc.bag)) }, 1},
			{"overlay", func() *snapshot.View { return v1ValuesOverlay(t, tc.bag) }, 2},
		} {
			t.Run(tc.bag+"/"+layout.name, func(t *testing.T) {
				e, logs := v1ValuesEngine(t, layout.view(), dialect.V1)
				if result, ok := e.TryCypher(context.Background(), nil, `MATCH (n:V) RETURN n`, nil); ok {
					result.Close()
					t.Fatalf("V1 served a node holding %s", tc.bag)
				}
				matches := declineReasonAttr.FindAllStringSubmatch(logs.String(), -1)
				if len(matches) != 1 || matches[0][1] != reasonNumberSpelling {
					t.Fatalf("decline reasons = %v, want exactly one %q\nlog:\n%s", matches, reasonNumberSpelling, logs.String())
				}

				legacy, legacyLogs := v1ValuesEngine(t, layout.view(), dialect.Legacy)
				if got := servedNodeProps(t, legacy, legacyLogs)[layout.id]["x"]; !reflect.DeepEqual(got, tc.wantLegacy) {
					t.Fatalf("Legacy served x = %#v, want %#v", got, tc.wantLegacy)
				}
			})
		}
	}
}

// TestMaterializeScalarV1Columns checks scalar columns by PostgreSQL column
// type. A property read is a jsonb column: under V1 its numbers are typed by
// dawgs v1.0's codec and a string is never decoded a second time, where
// Legacy keeps float64 and decodes JSON-looking text. float8 arithmetic is a
// float8 column under both, so an integral result stays a float64. The
// integer calls and text columns are as before.
func TestMaterializeScalarV1Columns(t *testing.T) {
	view := snapshot.NewView(v1ValuesBase(t,
		`{"name":"a","i":5,"neg":-5,"z":0,"f":1.5,"l":[1,2.5],"m":{"a":1},"s":"[1]","o":"{\"b\": 2}","big":10000000000000000000}`))

	for _, tc := range []struct {
		query      string
		wantV1     []any
		wantLegacy []any
	}{
		{`MATCH (n:V) RETURN n.i`, []any{int64(5)}, []any{float64(5)}},
		{`MATCH (n:V) RETURN n.neg`, []any{int64(-5)}, []any{float64(-5)}},
		{`MATCH (n:V) RETURN n.z`, []any{int64(0)}, []any{float64(0)}},
		{`MATCH (n:V) RETURN n.f`, []any{1.5}, []any{1.5}},
		{`MATCH (n:V) RETURN n.big`, []any{float64(1e19)}, []any{float64(1e19)}},
		{`MATCH (n:V) RETURN n.l`, []any{[]any{int64(1), 2.5}}, []any{[]any{float64(1), 2.5}}},
		{`MATCH (n:V) RETURN n.m`, []any{map[string]any{"a": int64(1)}}, []any{map[string]any{"a": float64(1)}}},
		{`MATCH (n:V) RETURN n.s`, []any{"[1]"}, []any{[]any{float64(1)}}},
		{`MATCH (n:V) RETURN n.o`, []any{`{"b": 2}`}, []any{map[string]any{"b": float64(2)}}},
		{`MATCH (n:V) RETURN n.missing`, []any{nil}, []any{nil}},
		{`MATCH (n:V) RETURN DISTINCT n.i`, []any{int64(5)}, []any{float64(5)}},
		{`MATCH (n:V) RETURN n.i, count(n)`, []any{int64(5), int64(1)}, []any{float64(5), int64(1)}},
		{`MATCH (n:V) RETURN n.f * 2.0 AS x`, []any{float64(3)}, []any{float64(3)}},
		{`MATCH (n:V) RETURN 2.0 * n.i AS x`, []any{float64(10)}, []any{float64(10)}},
		{`MATCH (n:V) RETURN (n.i * -2.0) AS x`, []any{float64(-10)}, []any{float64(-10)}},
		{`MATCH (n:V) RETURN id(n) AS x`, []any{int64(1)}, []any{int64(1)}},
		{`MATCH (n:V) RETURN toLower(n.s) AS x`, []any{"[1]"}, []any{"[1]"}},
		{`MATCH (n:V) RETURN n.name, n.i`, []any{"a", int64(5)}, []any{"a", float64(5)}},
	} {
		for _, d := range []dialect.Dialect{dialect.V1, dialect.Legacy} {
			t.Run(fmt.Sprintf("%s/%s", d, tc.query), func(t *testing.T) {
				want := tc.wantLegacy
				if d == dialect.V1 {
					want = tc.wantV1
				}
				e, logs := v1ValuesEngine(t, view, d)
				rows := servedRows(t, e, logs, tc.query)
				if len(rows) != 1 || !reflect.DeepEqual(rows[0], want) {
					t.Fatalf("served %#v, want one row %#v", rows, want)
				}
			})
		}
	}

	// A property read hands the interpreter's float64 to the column, and the
	// float64 has lost the spelling dawgs v1.0's codec types a number by:
	// 5.0, alone or in a list, is a float64 there and the same float64 as 5
	// here. The planner refuses to read a property holding a non-canonical
	// spelling (checkPropertyLookup, View.NumbersCanonical), so these
	// decline rather than serve an int64 PostgreSQL would not. The decline
	// is pinned to the planner: `unsupported` alone is also the reason an
	// executor error maps to (cypherExecReason).
	for _, tc := range []struct{ bag, query string }{
		{`{"l":[5.0]}`, `MATCH (n:V) RETURN n.l`},
		{`{"x":5.0}`, `MATCH (n:V) RETURN n.x`},
	} {
		for _, layout := range []struct {
			name string
			view func() *snapshot.View
		}{
			{"base", func() *snapshot.View { return snapshot.NewView(v1ValuesBase(t, tc.bag)) }},
			{"overlay", func() *snapshot.View { return v1ValuesOverlay(t, tc.bag) }},
		} {
			t.Run(fmt.Sprintf("%s/%s/%s/declines", dialect.V1, tc.bag, layout.name), func(t *testing.T) {
				view := layout.view()
				rq, err := frontend.ParseCypher(frontend.NewContext(), tc.query)
				if err != nil {
					t.Fatalf("ParseCypher: %v", err)
				}
				if _, planned := interpret.Plan(rq, view, dialect.V1); planned {
					t.Fatalf("interpret.Plan(%q) over %s under V1 = ok, want the planner to decline", tc.query, tc.bag)
				}

				e, logs := v1ValuesEngine(t, view, dialect.V1)
				if result, ok := e.TryCypher(context.Background(), nil, tc.query, nil); ok {
					var rows [][]any
					for result.Next() {
						rows = append(rows, append([]any(nil), result.Values()...))
					}
					result.Close()
					t.Fatalf("V1 served %q over %s: %#v, want a decline", tc.query, tc.bag, rows)
				}
				matches := declineReasonAttr.FindAllStringSubmatch(logs.String(), -1)
				if len(matches) != 1 || matches[0][1] != reasonUnsupported {
					t.Fatalf("decline reasons = %v, want exactly one %q (the planner)\nlog:\n%s", matches, reasonUnsupported, logs.String())
				}
			})
		}
	}
}

// TestMaterializeSizeAndCoalesceV1 checks the two column types dawgs v1.0
// changed (spec 3.2, S13 and S15). size() of a property is
// `cypher_size(...)::int8` there, an int64, where v0.x's
// `jsonb_array_length(...)::int` is an int32. coalesce() is jsonb there:
// `coalesce(nullif(p -> 'x', 'null'), ..., to_jsonb(<literal>))`, the first
// argument present and not JSON null, as stored, typed by v1.0's codec;
// v0.x casts every argument's text to the literal's type, so the number 0
// under a string default is the text "0" and a list declines. Under V1 an
// integral float literal declines when it is the answer: PostgreSQL returns
// the jsonb 2.0, a float64 by its spelling, which the value model cannot
// tell from the integer 2. A nil want means the dialect declines.
func TestMaterializeSizeAndCoalesceV1(t *testing.T) {
	view := snapshot.NewView(v1ValuesBase(t,
		`{"z":0,"i":5,"f":1.5,"t":"7","l":[1,2.5],"m":{"a":1},"s":"[1]","nul":null}`))

	for _, tc := range []struct {
		query      string
		wantV1     []any
		wantLegacy []any
	}{
		{`MATCH (n:V) RETURN size(n.l) AS s`, []any{int64(2)}, []any{int32(2)}},
		{`MATCH (n:V) RETURN size(n.l)`, []any{int64(2)}, nil},
		{`MATCH (n:V) RETURN n.i, size(n.l) AS s`, []any{int64(5), int64(2)}, []any{float64(5), int32(2)}},
		{`MATCH (n:V) RETURN coalesce(n.z, 'none') AS c`, []any{int64(0)}, []any{"0"}},
		{`MATCH (n:V) RETURN coalesce(n.z, 'none')`, []any{int64(0)}, nil},
		{`MATCH (n:V) RETURN coalesce(n.missing, 'none') AS c`, []any{"none"}, []any{"none"}},
		{`MATCH (n:V) RETURN coalesce(n.nul, 'none') AS c`, []any{"none"}, []any{"none"}},
		{`MATCH (n:V) RETURN coalesce(n.f, 'none') AS c`, []any{1.5}, []any{"1.5"}},
		{`MATCH (n:V) RETURN coalesce(n.t, 0) AS c`, []any{"7"}, []any{int64(7)}},
		{`MATCH (n:V) RETURN coalesce(n.i, 0) AS c`, []any{int64(5)}, []any{int64(5)}},
		{`MATCH (n:V) RETURN coalesce(n.missing, 0) AS c`, []any{int64(0)}, []any{int64(0)}},
		{`MATCH (n:V) RETURN coalesce(n.missing, n.i) AS c`, []any{int64(5)}, []any{"5"}},
		{`MATCH (n:V) RETURN coalesce(n.missing, n.nul) AS c`, []any{nil}, []any{nil}},
		{`MATCH (n:V) RETURN coalesce(n.l, 'none') AS c`, []any{[]any{int64(1), 2.5}}, nil},
		{`MATCH (n:V) RETURN coalesce(n.m, 'none') AS c`, []any{map[string]any{"a": int64(1)}}, nil},
		{`MATCH (n:V) RETURN coalesce(n.s, 'none') AS c`, []any{"[1]"}, []any{"[1]"}},
		{`MATCH (n:V) RETURN coalesce(n.missing, true) AS c`, []any{true}, []any{true}},
		{`MATCH (n:V) RETURN coalesce(n.missing, 1.5) AS c`, []any{1.5}, []any{1.5}},
		{`MATCH (n:V) RETURN coalesce(n.missing, 2.0) AS c`, nil, []any{float64(2)}},
		{`MATCH (n:V) RETURN coalesce(n.i, 2.0) AS c`, []any{int64(5)}, []any{float64(5)}},
	} {
		for _, d := range []dialect.Dialect{dialect.V1, dialect.Legacy} {
			want := tc.wantLegacy
			if d == dialect.V1 {
				want = tc.wantV1
			}
			t.Run(fmt.Sprintf("%s/%s", d, tc.query), func(t *testing.T) {
				e, logs := v1ValuesEngine(t, view, d)
				if want == nil {
					if result, ok := e.TryCypher(context.Background(), nil, tc.query, nil); ok {
						result.Close()
						t.Fatalf("served, want a decline")
					}
					return
				}
				rows := servedRows(t, e, logs, tc.query)
				if len(rows) != 1 || !reflect.DeepEqual(rows[0], want) {
					t.Fatalf("served %#v, want one row %#v", rows, want)
				}
			})
		}
	}
}

// TestMaterializePathV1 checks a path's nodes take the same rules as a
// returned node, and that a path through a node holding a non-canonical
// number declines under V1 with errNumberSpelling, delta node included.
func TestMaterializePathV1(t *testing.T) {
	const text = `MATCH p = (a:V)-[:R]->(b:V) RETURN p`
	for _, layout := range []struct {
		name string
		view func(bags ...string) *snapshot.View
	}{
		{"base", func(bags ...string) *snapshot.View { return snapshot.NewView(v1ValuesBase(t, bags...)) }},
		{"overlay", func(bags ...string) *snapshot.View {
			// The base's own node 1 is the path's start; bags[1] is its end.
			return v1ValuesOverlay(t, bags[1:]...)
		}},
	} {
		t.Run(layout.name, func(t *testing.T) {
			view := layout.view(`{"name":"base"}`, `{"i":5,"l":[5.0]}`)
			rs, kinds := planAndExecuteAs(t, view, text, dialect.V1)
			result, err := newCypherRowsResult(view, rs, kinds, nil, dialect.V1)
			if err != nil {
				t.Fatalf("newCypherRowsResult: %v", err)
			}
			if !result.Next() {
				t.Fatal("no row")
			}
			path, ok := result.Values()[0].(graph.Path)
			if !ok || len(path.Nodes) != 2 {
				t.Fatalf("served %#v, want a two-node graph.Path", result.Values()[0])
			}
			want := map[string]any{"i": int64(5), "l": []any{float64(5)}}
			if got := path.Nodes[1].Properties.Map; !reflect.DeepEqual(got, want) {
				t.Fatalf("path end node = %#v, want %#v", got, want)
			}

			declined := layout.view(`{"name":"base"}`, `{"x":9007199254740993}`)
			rs, kinds = planAndExecuteAs(t, declined, text, dialect.V1)
			if _, err := newCypherRowsResult(declined, rs, kinds, nil, dialect.V1); !errors.Is(err, errNumberSpelling) {
				t.Fatalf("newCypherRowsResult over a non-canonical number: err = %v, want errNumberSpelling", err)
			}
			if got := cypherExecReason(errNumberSpelling); got != reasonNumberSpelling {
				t.Fatalf("cypherExecReason(errNumberSpelling) = %q, want %q", got, reasonNumberSpelling)
			}
			rs, kinds = planAndExecuteAs(t, declined, text, dialect.Legacy)
			if _, err := newCypherRowsResult(declined, rs, kinds, nil, dialect.Legacy); err != nil {
				t.Fatalf("Legacy newCypherRowsResult: %v, want served", err)
			}
		})
	}
}

// TestNewCypherRowsResultRefusesUnknownDialect: materialisation has no rule
// set for Unknown, so it fails closed.
func TestNewCypherRowsResultRefusesUnknownDialect(t *testing.T) {
	if _, err := newCypherRowsResult(nil, &interpret.ResultSet{}, nil, nil, dialect.Unknown); !errors.Is(err, interpret.ErrUnknownDialect) {
		t.Fatalf("newCypherRowsResult(Unknown): err = %v, want interpret.ErrUnknownDialect", err)
	}
}

// planAndExecuteAs plans and executes text against view under dialect d,
// failing t on a decline, and returns the rows with their value kinds.
func planAndExecuteAs(t *testing.T, view *snapshot.View, text string, d dialect.Dialect) (*interpret.ResultSet, []valueKind) {
	t.Helper()

	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil {
		t.Fatalf("ParseCypher(%q): %v", text, err)
	}
	q, ok := interpret.Plan(rq, view, d)
	if !ok {
		t.Fatalf("Plan(%q): not served", text)
	}
	rs, err := interpret.Execute(&interpret.Env{Snap: view, Dialect: d}, q, interpret.Budgets{MaxRows: maxCypherRows, MaxWork: maxCypherWork})
	if err != nil {
		t.Fatalf("Execute(%q): %v", text, err)
	}
	return rs, projectionValueKindsAs(q, d)
}

// TestJSONObjectMapperV1 pins how the V1 mapper files a decoded JSON object,
// following dawgs v1.0's pg mapper: an object whose "id" is an integer, whose
// "kind_ids" is an empty list (no decoded JSON number is the int16 a kind id
// must be) and whose "properties" is an object is a node composite, so it
// maps into a *graph.Node, and a list of them under "nodes" makes a path of
// those nodes. Under Legacy a decoded JSON number is always a float64, so no
// such object exists and the Legacy mapper is unchanged.
func TestJSONObjectMapperV1(t *testing.T) {
	result, err := newCypherRowsResult(nil, &interpret.ResultSet{}, nil, nil, dialect.V1)
	if err != nil {
		t.Fatalf("newCypherRowsResult: %v", err)
	}
	mapper := result.Mapper()

	props := map[string]any{"a": int64(1)}
	composite := map[string]any{"id": int64(7), "kind_ids": []any{}, "properties": props}
	wantNode := &graph.Node{ID: 7, Kinds: graph.Kinds{}, Properties: graph.AsProperties(props)}

	var node graph.Node
	if !mapper.Map(composite, &node) || !reflect.DeepEqual(&node, wantNode) {
		t.Fatalf("node composite into *graph.Node = %#v, want %#v", &node, wantNode)
	}

	var path graph.Path
	if !mapper.Map(map[string]any{"nodes": []any{composite}}, &path) ||
		!reflect.DeepEqual(path, graph.Path{Nodes: []*graph.Node{wantNode}, Edges: []*graph.Relationship{}}) {
		t.Fatalf("nodes list into *graph.Path = %#v, want one node", path)
	}

	for _, value := range []any{
		map[string]any{"id": int64(7), "kind_ids": []any{int64(1)}, "properties": props},
		map[string]any{"id": 7.0, "kind_ids": []any{}, "properties": props},
		map[string]any{"id": int64(7), "kind_ids": []any{}, "properties": nil},
		map[string]any{"id": int64(7), "properties": props},
	} {
		var node graph.Node
		if mapper.Map(value, &node) {
			t.Errorf("%#v mapped into *graph.Node, want refused", value)
		}
		var path graph.Path
		if mapper.Map(map[string]any{"nodes": []any{value}}, &path) {
			t.Errorf("a nodes list holding %#v mapped into *graph.Path, want refused", value)
		}
	}

	edge := map[string]any{"id": int64(1), "start_id": int64(1), "end_id": int64(2), "kind_id": int64(1), "properties": map[string]any{}}
	var rel graph.Relationship
	if mapper.Map(edge, &rel) {
		t.Errorf("edge composite mapped into *graph.Relationship; a decoded kind_id is never an int16")
	}
	if mapper.Map(map[string]any{"edges": []any{edge}}, &path) {
		t.Errorf("an edges list mapped into *graph.Path; a decoded kind_id is never an int16")
	}

	legacy, err := newCypherRowsResult(nil, &interpret.ResultSet{}, nil, nil, dialect.Legacy)
	if err != nil {
		t.Fatalf("newCypherRowsResult(Legacy): %v", err)
	}
	if legacy.Mapper().Map(map[string]any{"nodes": []any{composite}}, &graph.Path{}) {
		t.Errorf("the Legacy mapper filed a nodes list as a path")
	}
}

// TestMaterializeNodeV1AllocatesNoMoreThanLegacy: dialect.V1 types each
// value differently from dialect.Legacy but reads the same bag, so turning a
// BloodHound-shaped node into a graph.Node must not cost more allocations
// under V1. Every number is boxed once, already typed, and an empty list not
// at all.
func TestMaterializeNodeV1AllocatesNoMoreThanLegacy(t *testing.T) {
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{v1ValuesKind: "User"})
	bags := []string{
		`{"name": "USER1@CORP.LOCAL", "enabled": true, "whencreated": 1700000000, ` +
			`"pwdlastset": 1700000000, "lastlogon": 1700086400, "lastlogontimestamp": 1700086400, ` +
			`"serviceprincipalnames": [], "sidhistory": []}`,
		`{"name": "COMP1@CORP.LOCAL", "enabled": true, "whencreated": 1700000000, ` +
			`"pwdlastset": 1700000000, "lastlogon": 1700086400, "operatingsystem": "Windows Server 2022"}`,
	}
	for i, bag := range bags {
		if err := b.AddNode(uint64(i+1), []snapshot.KindID{v1ValuesKind}, []byte(bag)); err != nil {
			t.Fatalf("AddNode: %v", err)
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	view := snapshot.NewView(snap)

	for n := range bags {
		allocs := func(d dialect.Dialect) float64 {
			return testing.AllocsPerRun(100, func() {
				if _, err := materializeNodeAs(view, snapshot.NodeID(n), d); err != nil {
					t.Fatal(err)
				}
			})
		}
		if v1, legacy := allocs(dialect.V1), allocs(dialect.Legacy); v1 > legacy {
			t.Errorf("materializing node %d allocates %v times under V1, %v under Legacy: want no more", n, v1, legacy)
		}
	}
}
