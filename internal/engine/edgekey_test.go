// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
)

var (
	// layoutV081 is the unique key dawgs v0.8.1 and later declare:
	// (start_id, kind_id, end_id, graph_id) include (id).
	layoutV081 = edgeKeyLayout{edgeStartColumn, edgeKindColumn, edgeEndColumn}
	// layoutV080 is dawgs v0.8.0's: (start_id, end_id, kind_id, graph_id).
	layoutV080 = edgeKeyLayout{edgeStartColumn, edgeEndColumn, edgeKindColumn}
)

// TestEdgeTripleSQLBoundsTheUniqueKeysLastTripleColumn pins the statement
// both read-back and hydration look edges up by (edgeTripleSQL's doc):
// equality on the unique key's first two triple columns and a range of one
// value on its third, except where the third is kind_id (dawgs v0.8.0),
// where the second and third are bounded together by a pair of row
// comparisons in a subquery PostgreSQL may not flatten; and three plain
// equalities when the key's order is unknown.
func TestEdgeTripleSQLBoundsTheUniqueKeysLastTripleColumn(t *testing.T) {
	const from = "FROM unnest($2::int8[], $3::int8[], $4::int2[]) AS v(start_id, end_id, kind_id) JOIN edge e ON e.graph_id = $1 AND "
	const lateral = "FROM unnest($2::int8[], $3::int8[], $4::int2[]) AS v(start_id, end_id, kind_id) CROSS JOIN LATERAL ("
	tests := []struct {
		name   string
		layout edgeKeyLayout
		props  bool
		want   string
	}{
		{"dawgs v0.8.1+ read-back", layoutV081, false,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id " + from +
				"e.start_id = v.start_id AND e.kind_id = v.kind_id AND e.end_id >= v.end_id AND e.end_id <= v.end_id"},
		{"dawgs v0.8.0 read-back", layoutV080, false,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id " + lateral +
				"SELECT edge.id, edge.start_id, edge.end_id, edge.kind_id FROM edge WHERE edge.graph_id = $1 AND " +
				"edge.start_id = v.start_id AND (edge.end_id, edge.kind_id) >= (v.end_id, v.kind_id) AND (edge.end_id, edge.kind_id) <= (v.end_id, v.kind_id) OFFSET 0) e"},
		{"dawgs v0.8.0 hydration", layoutV080, true,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id, e.properties " + lateral +
				"SELECT edge.id, edge.start_id, edge.end_id, edge.kind_id, edge.properties FROM edge WHERE edge.graph_id = $1 AND " +
				"edge.start_id = v.start_id AND (edge.end_id, edge.kind_id) >= (v.end_id, v.kind_id) AND (edge.end_id, edge.kind_id) <= (v.end_id, v.kind_id) OFFSET 0) e"},
		{"kind_id last, start_id second", edgeKeyLayout{edgeEndColumn, edgeStartColumn, edgeKindColumn}, false,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id " + lateral +
				"SELECT edge.id, edge.start_id, edge.end_id, edge.kind_id FROM edge WHERE edge.graph_id = $1 AND " +
				"edge.end_id = v.end_id AND (edge.start_id, edge.kind_id) >= (v.start_id, v.kind_id) AND (edge.start_id, edge.kind_id) <= (v.start_id, v.kind_id) OFFSET 0) e"},
		{"end_id first", edgeKeyLayout{edgeEndColumn, edgeKindColumn, edgeStartColumn}, false,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id " + from +
				"e.end_id = v.end_id AND e.kind_id = v.kind_id AND e.start_id >= v.start_id AND e.start_id <= v.start_id"},
		{"dawgs v0.8.1+ hydration", layoutV081, true,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id, e.properties " + from +
				"e.start_id = v.start_id AND e.kind_id = v.kind_id AND e.end_id >= v.end_id AND e.end_id <= v.end_id"},
		{"unknown layout", edgeKeyLayout{}, false,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id " + from +
				"e.start_id = v.start_id AND e.end_id = v.end_id AND e.kind_id = v.kind_id"},
		{"not a permutation", edgeKeyLayout{edgeStartColumn, edgeStartColumn, edgeEndColumn}, true,
			"SELECT e.id, e.start_id, e.end_id, e.kind_id, e.properties " + from +
				"e.start_id = v.start_id AND e.end_id = v.end_id AND e.kind_id = v.kind_id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := edgeTripleSQL(tt.layout, tt.props); got != tt.want {
				t.Errorf("edgeTripleSQL:\n got %s\nwant %s", got, tt.want)
			}
		})
	}
}

// TestEdgeTripleArgsAreAlignedArrays checks the statement's four parameters:
// the graph id, then one array per triple column, element i of each being
// batch[i]'s, so the statement's text never depends on the batch.
func TestEdgeTripleArgsAreAlignedArrays(t *testing.T) {
	batch := []edgeKey{{start: 7, end: 9, kind: 3}, {start: 1 << 40, end: 2, kind: 31}, {start: 7, end: 9, kind: 4}}
	got := edgeTripleArgs(42, batch)
	want := []any{int32(42), []int64{7, 1 << 40, 7}, []int64{9, 2, 9}, []int16{3, 31, 4}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("edgeTripleArgs = %#v, want %#v", got, want)
	}

	empty := edgeTripleArgs(1, nil)
	if len(empty) != 4 || len(empty[1].([]int64)) != 0 || len(empty[2].([]int64)) != 0 || len(empty[3].([]int16)) != 0 {
		t.Errorf("edgeTripleArgs(nil) = %#v, want the graph id and three empty arrays", empty)
	}
}

// TestChooseEdgeKeyLayout covers the catalog rule: a unique, valid,
// non-partial, column-only index whose key, up to its last triple column,
// holds nothing but the three triple columns and graph_id.
func TestChooseEdgeKeyLayout(t *testing.T) {
	pkey := edgeIndexInfo{name: "edge_pkey", unique: true, valid: true, keyColumns: []string{"id", "graph_id"}}
	inbound := edgeIndexInfo{name: "edge_end_id_kind_id_id_start_id_idx", valid: true, keyColumns: []string{"end_id", "kind_id"}}
	kindIdx := edgeIndexInfo{name: "edge_kind_id_idx", valid: true, keyColumns: []string{"kind_id"}}
	unique := func(name string, columns ...string) edgeIndexInfo {
		return edgeIndexInfo{name: name, unique: true, valid: true, keyColumns: columns}
	}

	tests := []struct {
		name    string
		indexes []edgeIndexInfo
		want    edgeKeyLayout
	}{
		{"dawgs v0.8.1+", []edgeIndexInfo{pkey, inbound, kindIdx, unique("edge_start_id_kind_id_end_id_graph_id_key", "start_id", "kind_id", "end_id", "graph_id")}, layoutV081},
		{"dawgs v0.8.0", []edgeIndexInfo{
			pkey, inbound, kindIdx,
			{name: "edge_start_id_kind_id_id_end_id_index", valid: true, keyColumns: []string{"start_id", "kind_id"}},
			unique("edge_start_id_end_id_kind_id_graph_id_key", "start_id", "end_id", "kind_id", "graph_id"),
		}, layoutV080},
		{"graph_id leading", []edgeIndexInfo{unique("edge_graph_id_start_id_end_id_kind_id_key", "graph_id", "start_id", "end_id", "kind_id")}, layoutV080},
		{"graph_id between", []edgeIndexInfo{unique("u", "start_id", "graph_id", "kind_id", "end_id")}, layoutV081},
		{"columns after the third are irrelevant", []edgeIndexInfo{unique("u", "end_id", "kind_id", "start_id", "id")}, edgeKeyLayout{edgeEndColumn, edgeKindColumn, edgeStartColumn}},
		{"only the primary key", []edgeIndexInfo{pkey, inbound, kindIdx}, edgeKeyLayout{}},
		{"not unique", []edgeIndexInfo{{name: "n", valid: true, keyColumns: []string{"start_id", "kind_id", "end_id"}}}, edgeKeyLayout{}},
		{"invalid", []edgeIndexInfo{{name: "i", unique: true, keyColumns: []string{"start_id", "kind_id", "end_id"}}}, edgeKeyLayout{}},
		{"partial", []edgeIndexInfo{{name: "p", unique: true, valid: true, partial: true, keyColumns: []string{"start_id", "kind_id", "end_id"}}}, edgeKeyLayout{}},
		{"expression", []edgeIndexInfo{{name: "x", unique: true, valid: true, expressions: true, keyColumns: []string{"start_id", "kind_id", "end_id"}}}, edgeKeyLayout{}},
		{"expression column without the flag", []edgeIndexInfo{unique("x", "start_id", "", "kind_id", "end_id")}, edgeKeyLayout{}},
		{"another column before the last triple column", []edgeIndexInfo{unique("u", "start_id", "id", "kind_id", "end_id")}, edgeKeyLayout{}},
		{"a triple column missing", []edgeIndexInfo{unique("u", "start_id", "kind_id", "graph_id")}, edgeKeyLayout{}},
		{"a triple column twice", []edgeIndexInfo{unique("u", "start_id", "start_id", "kind_id", "end_id")}, edgeKeyLayout{}},
		{"first usable by name wins", []edgeIndexInfo{
			unique("b_key", "start_id", "end_id", "kind_id"),
			unique("a_key", "start_id", "kind_id", "end_id"),
		}, layoutV081},
		{"unusable indexes are skipped", []edgeIndexInfo{
			{name: "a_partial", unique: true, valid: true, partial: true, keyColumns: []string{"end_id", "kind_id", "start_id"}},
			unique("b_key", "start_id", "end_id", "kind_id"),
		}, layoutV080},
		{"none", nil, edgeKeyLayout{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := chooseEdgeKeyLayout(tt.indexes); got != tt.want {
				t.Errorf("chooseEdgeKeyLayout = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestEdgeKeyLayoutCache covers when a detection is kept and when the
// engine asks again: a layout read from a catalog that holds the edge table
// is kept, usable or not; a failed read, or a catalog without the edge table
// yet, is asked again on the next call. A layout that leaves the statement
// on its fallback form is logged at Warn once, and so is a failed read,
// unless the caller's context ended it.
func TestEdgeKeyLayoutCache(t *testing.T) {
	type result struct {
		layout edgeKeyLayout
		found  bool
		err    error
	}
	run := func(t *testing.T, ctx context.Context, results ...result) (got []edgeKeyLayout, calls int, log string) {
		t.Helper()
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, nil))
		var c edgeKeyLayoutCache
		for range results {
			got = append(got, c.get(ctx, logger, func(context.Context) (edgeKeyLayout, bool, error) {
				r := results[calls]
				calls++
				return r.layout, r.found, r.err
			}))
		}
		return got, calls, buf.String()
	}

	t.Run("a usable layout is kept", func(t *testing.T) {
		got, calls, log := run(t, context.Background(), result{layoutV081, true, nil}, result{layoutV080, true, nil})
		if calls != 1 || got[0] != layoutV081 || got[1] != layoutV081 || log != "" {
			t.Errorf("got %v after %d detections, log %q; want the first layout twice from one detection, no log", got, calls, log)
		}
	})
	t.Run("an unusable layout is kept and logged once", func(t *testing.T) {
		got, calls, log := run(t, context.Background(), result{edgeKeyLayout{}, true, nil}, result{layoutV081, true, nil})
		if calls != 1 || got[0] != (edgeKeyLayout{}) || got[1] != (edgeKeyLayout{}) {
			t.Errorf("got %v after %d detections, want the unknown layout twice from one detection", got, calls)
		}
		if strings.Count(log, "level=WARN") != 1 || !strings.Contains(log, "unique key") {
			t.Errorf("log %q, want one Warn naming the unique key", log)
		}
	})
	t.Run("no edge table is asked again", func(t *testing.T) {
		got, calls, log := run(t, context.Background(), result{edgeKeyLayout{}, false, nil}, result{layoutV081, true, nil})
		if calls != 2 || got[0] != (edgeKeyLayout{}) || got[1] != layoutV081 || log != "" {
			t.Errorf("got %v after %d detections, log %q; want unknown then the layout from two detections, no log", got, calls, log)
		}
	})
	t.Run("a failed read is asked again and logged once", func(t *testing.T) {
		failed := result{err: errors.New("injected: catalog read failed")}
		got, calls, log := run(t, context.Background(), failed, failed, result{layoutV080, true, nil})
		if calls != 3 || got[0] != (edgeKeyLayout{}) || got[1] != (edgeKeyLayout{}) || got[2] != layoutV080 {
			t.Errorf("got %v after %d detections, want unknown, unknown, then the layout from three detections", got, calls)
		}
		if strings.Count(log, "level=WARN") != 1 || !strings.Contains(log, "injected: catalog read failed") {
			t.Errorf("log %q, want one Warn carrying the error", log)
		}
	})
	t.Run("a read the caller cancelled is not logged", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		got, calls, log := run(t, ctx, result{err: context.Canceled})
		if calls != 1 || got[0] != (edgeKeyLayout{}) || log != "" {
			t.Errorf("got %v after %d detections, log %q; want unknown from one detection, no log", got, calls, log)
		}
	})
}
