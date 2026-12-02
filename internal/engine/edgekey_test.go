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

	"github.com/specterops/dawgs/drivers/pg/model"
)

var (
	// layoutV081 is the unique key dawgs v0.8.1 and later declare:
	// (start_id, kind_id, end_id, graph_id) include (id).
	layoutV081 = edgeKeyLayout{edgeStartColumn, edgeKindColumn, edgeEndColumn}
	// layoutV080 is dawgs v0.8.0's: (start_id, end_id, kind_id, graph_id).
	layoutV080 = edgeKeyLayout{edgeStartColumn, edgeEndColumn, edgeKindColumn}
)

// TestEdgeTripleSQLProbesEachTripleThroughTheUniqueKey pins the statement
// both read-back and hydration look edges up by (edgeTripleSQL's doc): for a
// known layout, a LATERAL subquery run once a triple, reading the graph's
// partition when its name is known (binding no graph id) and `edge` by
// graph_id otherwise, with start_id bounded by an equality and a range of
// one value, then equality on the key's second triple column and a range of
// one value on its third -- or, where the third is kind_id (dawgs v0.8.0),
// the second and third bounded together by a pair of row comparisons; and,
// for an unknown layout, three plain equalities in a plain join.
func TestEdgeTripleSQLProbesEachTripleThroughTheUniqueKey(t *testing.T) {
	const (
		selectRB    = "SELECT e.id, e.start_id, e.end_id, e.kind_id FROM unnest("
		selectHyd   = "SELECT e.id, e.start_id, e.end_id, e.kind_id, e.properties FROM unnest("
		partArrays  = "$1::int8[], $2::int8[], $3::int2[]) AS v(start_id, end_id, kind_id) "
		graphArrays = "$2::int8[], $3::int8[], $4::int2[]) AS v(start_id, end_id, kind_id) "
		lateralRB   = "CROSS JOIN LATERAL (SELECT p.id, p.start_id, p.end_id, p.kind_id FROM "
		lateralHyd  = "CROSS JOIN LATERAL (SELECT p.id, p.start_id, p.end_id, p.kind_id, p.properties FROM "
		startBound  = "p.start_id = v.start_id AND p.start_id >= v.start_id AND p.start_id <= v.start_id AND "
		v081Cond    = startBound + "p.kind_id = v.kind_id AND p.end_id >= v.end_id AND p.end_id <= v.end_id OFFSET 0) e"
		v080Cond    = startBound + "(p.end_id, p.kind_id) >= (v.end_id, v.kind_id) AND (p.end_id, p.kind_id) <= (v.end_id, v.kind_id) OFFSET 0) e"
		plainJoin   = "JOIN edge e ON e.graph_id = $1 AND e.start_id = v.start_id AND e.end_id = v.end_id AND e.kind_id = v.kind_id"
	)
	tests := []struct {
		name   string
		lookup edgeTripleLookup
		props  bool
		want   string
	}{
		{"dawgs v0.8.1+ read-back", edgeTripleLookup{layoutV081, "edge_2"}, false,
			selectRB + partArrays + lateralRB + `"edge_2" p WHERE ` + v081Cond},
		{"dawgs v0.8.1+ hydration", edgeTripleLookup{layoutV081, "edge_2"}, true,
			selectHyd + partArrays + lateralHyd + `"edge_2" p WHERE ` + v081Cond},
		{"dawgs v0.8.1+ without the partition", edgeTripleLookup{layoutV081, ""}, false,
			selectRB + graphArrays + lateralRB + "edge p WHERE p.graph_id = $1 AND " + v081Cond},
		{"dawgs v0.8.0 read-back", edgeTripleLookup{layoutV080, "edge_2"}, false,
			selectRB + partArrays + lateralRB + `"edge_2" p WHERE ` + v080Cond},
		{"dawgs v0.8.0 hydration without the partition", edgeTripleLookup{layoutV080, ""}, true,
			selectHyd + graphArrays + lateralHyd + "edge p WHERE p.graph_id = $1 AND " + v080Cond},
		{"end_id first", edgeTripleLookup{edgeKeyLayout{edgeEndColumn, edgeKindColumn, edgeStartColumn}, "edge_2"}, false,
			selectRB + partArrays + lateralRB + `"edge_2" p WHERE ` +
				"p.end_id = v.end_id AND p.end_id >= v.end_id AND p.end_id <= v.end_id AND p.kind_id = v.kind_id AND p.start_id >= v.start_id AND p.start_id <= v.start_id OFFSET 0) e"},
		{"kind_id last, start_id second", edgeTripleLookup{edgeKeyLayout{edgeEndColumn, edgeStartColumn, edgeKindColumn}, "edge_2"}, false,
			selectRB + partArrays + lateralRB + `"edge_2" p WHERE ` +
				"p.end_id = v.end_id AND p.end_id >= v.end_id AND p.end_id <= v.end_id AND (p.start_id, p.kind_id) >= (v.start_id, v.kind_id) AND (p.start_id, p.kind_id) <= (v.start_id, v.kind_id) OFFSET 0) e"},
		{"a partition name that needs quoting", edgeTripleLookup{layoutV081, `edge"2`}, false,
			selectRB + partArrays + lateralRB + `"edge""2" p WHERE ` + v081Cond},
		{"unknown layout", edgeTripleLookup{edgeKeyLayout{}, "edge_2"}, false, selectRB + graphArrays + plainJoin},
		{"unknown layout without the partition", edgeTripleLookup{edgeKeyLayout{}, ""}, true, selectHyd + graphArrays + plainJoin},
		{"not a permutation", edgeTripleLookup{edgeKeyLayout{edgeStartColumn, edgeStartColumn, edgeEndColumn}, "edge_2"}, false, selectRB + graphArrays + plainJoin},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := edgeTripleSQL(tt.lookup, tt.props); got != tt.want {
				t.Errorf("edgeTripleSQL:\n got %s\nwant %s", got, tt.want)
			}
		})
	}
}

// TestEdgeTripleArgsAreAlignedArrays checks the statement's parameters: the
// graph id unless the statement reads the graph's partition, then one array
// per triple column, element i of each being batch[i]'s, so the statement's
// text never depends on the batch.
func TestEdgeTripleArgsAreAlignedArrays(t *testing.T) {
	batch := []edgeKey{{start: 7, end: 9, kind: 3}, {start: 1 << 40, end: 2, kind: 31}, {start: 7, end: 9, kind: 4}}
	arrays := []any{[]int64{7, 1 << 40, 7}, []int64{9, 2, 9}, []int16{3, 31, 4}}
	tests := []struct {
		name   string
		lookup edgeTripleLookup
		want   []any
	}{
		{"the partition", edgeTripleLookup{layoutV081, "edge_42"}, arrays},
		{"no partition", edgeTripleLookup{layoutV080, ""}, append([]any{int32(42)}, arrays...)},
		{"unknown layout", edgeTripleLookup{edgeKeyLayout{}, "edge_42"}, append([]any{int32(42)}, arrays...)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := edgeTripleArgs(tt.lookup, 42, batch); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("edgeTripleArgs = %#v, want %#v", got, tt.want)
			}
		})
	}

	empty := edgeTripleArgs(edgeTripleLookup{layoutV081, "edge_1"}, 1, nil)
	if len(empty) != 3 || len(empty[0].([]int64)) != 0 || len(empty[1].([]int64)) != 0 || len(empty[2].([]int16)) != 0 {
		t.Errorf("edgeTripleArgs(nil) = %#v, want three empty arrays", empty)
	}
}

// TestChooseEdgeKeyLayout covers the catalog rule: a unique, valid,
// non-partial, column-only index whose first three key columns are the three
// triple columns (graph_id only after them).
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
		{"graph_id leading", []edgeIndexInfo{unique("edge_graph_id_start_id_end_id_kind_id_key", "graph_id", "start_id", "end_id", "kind_id")}, edgeKeyLayout{}},
		{"graph_id between", []edgeIndexInfo{unique("u", "start_id", "graph_id", "kind_id", "end_id")}, edgeKeyLayout{}},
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

// TestDefaultGraphPartitionOnlyNamesTheDefaultGraphs pins the guard behind
// Engine.edgeTripleLookup: the partition is named only for the driver's
// default graph, and any other graph id -- or no default graph at all --
// looks edges up in `edge` by graph_id instead.
func TestDefaultGraphPartitionOnlyNamesTheDefaultGraphs(t *testing.T) {
	defaultGraph := model.Graph{ID: 2, Name: "bloodhound", Partitions: model.GraphPartitions{Edge: model.GraphPartition{Name: "edge_2"}}}
	tests := []struct {
		name    string
		ok      bool
		graphID int32
		want    string
	}{
		{"the default graph", true, 2, "edge_2"},
		{"another graph", true, 3, ""},
		{"no default graph", false, 2, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := defaultGraphPartition(defaultGraph, tt.ok, tt.graphID)
			if got != tt.want {
				t.Fatalf("defaultGraphPartition = %q, want %q", got, tt.want)
			}
			sql := edgeTripleSQL(edgeTripleLookup{layout: layoutV081, partition: got}, false)
			if readsGraph := strings.Contains(sql, "FROM edge p WHERE p.graph_id = $1 AND "); readsGraph != (tt.want == "") {
				t.Errorf("for graph %d the lookup reads %s", tt.graphID, sql)
			}
		})
	}
}
