// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// cypherRowsOf returns a cypherRowsResult over n one-column rows, honouring
// ctx as TryCypher's own result does.
func cypherRowsOf(ctx context.Context, n int) *cypherRowsResult {
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = []any{int64(i)}
	}
	return &cypherRowsResult{keys: []string{"n"}, materialized: rows, idx: -1, ctx: ctx}
}

// TestCypherRowsResultStopsOnCancellation pins that a served Cypher result
// honours a request cancelled while its rows are being read, as the builder's
// row result does: it stops at its next 1,024-row check, reports the
// cancellation, and stays stopped.
func TestCypherRowsResultStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := cypherRowsOf(ctx, cancelCheckInterval*3)

	if !r.Next() {
		t.Fatal("Next() = false on a live request's first row")
	}
	cancel()
	rows := 1
	for r.Next() {
		rows++
	}
	if rows >= cancelCheckInterval*3 {
		t.Fatalf("read all %d rows after the request was cancelled", rows)
	}
	if !errors.Is(r.Error(), context.Canceled) {
		t.Fatalf("Error() = %v after %d rows, want context.Canceled", r.Error(), rows)
	}
	if r.Next() || r.Values() != nil {
		t.Fatalf("Next()/Values() returned a row after the stop")
	}
	if r.Keys() == nil {
		t.Fatal("Keys() = nil after rows were read, want them kept")
	}
}

// TestCypherRowsResultStopsAtClose pins that Close ends a served Cypher
// result, as closing a PostgreSQL result's rows does, and that Keys keep
// PostgreSQL's lifecycle: none if no row was read.
func TestCypherRowsResultStopsAtClose(t *testing.T) {
	r := cypherRowsOf(context.Background(), 3)
	if !r.Next() {
		t.Fatal("Next() = false on the first row")
	}
	r.Close()
	if r.Next() || r.Values() != nil {
		t.Fatal("Next()/Values() returned a row after Close")
	}
	if r.Error() != nil {
		t.Fatalf("Error() = %v after Close, want nil", r.Error())
	}

	unread := cypherRowsOf(context.Background(), 3)
	unread.Close()
	if unread.Next() || unread.Keys() != nil {
		t.Fatalf("a result closed before any row: Next() true or Keys() = %q", unread.Keys())
	}
}

// TestCypherRowsResultStaysDoneAfterExhaustion pins that Next keeps
// returning false once the rows have run out.
func TestCypherRowsResultStaysDoneAfterExhaustion(t *testing.T) {
	r := cypherRowsOf(context.Background(), 2)
	for r.Next() {
	}
	if again, third := r.Next(), r.Next(); again || third {
		t.Fatal("Next() returned true after the rows ran out")
	}
}

// wideAnswer is a result set of rows rows, each returning the snapshot's one
// node in columns columns, and the snapshot.
func wideAnswer(t *testing.T, rows, columns int) (*snapshot.View, *interpret.ResultSet, []valueKind) {
	t.Helper()
	props := map[string]any{"names": []string{"one", "two"}}
	for i := range 20 {
		props[fmt.Sprintf("property%d", i)] = i
	}
	snap := snapshot.NewView(buildCypherTestSnapshot(t, map[snapshot.KindID]string{1: "User"},
		[]cypherTestNode{{id: 100, kinds: []snapshot.KindID{1}, props: props}}, nil))
	rs := &interpret.ResultSet{Keys: make([]string, columns)}
	for range rows {
		rs.Rows = append(rs.Rows, make([]interpret.OutVal, columns))
	}
	return snap, rs, make([]valueKind, columns)
}

// TestCypherRowsResultStopsWhileBuilt pins that a request cancelled while its
// answer is being built stops the building, which can take longer than the
// query itself when every column is a whole node.
func TestCypherRowsResultStopsWhileBuilt(t *testing.T) {
	snap, rs, kinds := wideAnswer(t, 3*cancelCheckInterval, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		if _, err := buildCypherRowsResult(ctx, snap, rs, kinds, nil, d); !errors.Is(err, context.Canceled) {
			t.Errorf("%v: buildCypherRowsResult under a cancelled request: err = %v, want context.Canceled", d, err)
		}
	}
	if _, err := collectEdgeIDs(ctx, snap, rs); !errors.Is(err, context.Canceled) {
		t.Errorf("collectEdgeIDs under a cancelled request: err = %v, want context.Canceled", err)
	}
}

// TestCollectEdgeIDsOncePerRow pins that a path returned in many columns has
// its edges read once.
func TestCollectEdgeIDsOncePerRow(t *testing.T) {
	snap := snapshot.NewView(buildCypherTestSnapshot(t, map[snapshot.KindID]string{1: "User", 10: "MemberOf"},
		[]cypherTestNode{{id: 100, kinds: []snapshot.KindID{1}}, {id: 101, kinds: []snapshot.KindID{1}}},
		[]cypherTestEdge{{id: 7, start: 100, end: 101, kind: 10}, {id: 8, start: 101, end: 100, kind: 10}}))
	path := interpret.OutVal{Kind: interpret.OutPath, Path: &interpret.PathVal{
		Nodes: []snapshot.NodeID{0, 1, 0}, Edges: []interpret.EdgeRef{{Fwd: 0, EdgeID: 7}, {Fwd: 1, EdgeID: 8}}}}
	edge := interpret.OutVal{Kind: interpret.OutEdge, Edge: interpret.EdgeRef{Fwd: 1, EdgeID: 8}}
	rs := &interpret.ResultSet{Rows: [][]interpret.OutVal{{path, path, edge}, {edge, path, path}}}
	ids, err := collectEdgeIDs(context.Background(), snap, rs)
	if err != nil || !reflect.DeepEqual(ids, []uint64{7, 8}) {
		t.Fatalf("collectEdgeIDs = %v, %v, want each edge once: [7 8]", ids, err)
	}
}

// TestCypherRowsResultBoundsTheAnswer pins that an answer is bounded by the
// bytes it takes, not only by its rows: a node returned in many columns is
// built once for each.
func TestCypherRowsResultBoundsTheAnswer(t *testing.T) {
	const rows, limit = 1000, 8 << 20
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for columns, served := range map[int]bool{1: true, 100: false} {
			snap, rs, kinds := wideAnswer(t, rows, columns)
			_, err := materializeCypherRows(context.Background(), limit, snap, rs, kinds, nil, d)
			if served && err != nil || !served && !errors.Is(err, interpret.ErrBudget) {
				t.Errorf("%v: %d rows of %d nodes within %d bytes: err = %v, want served = %v", d, rows, columns, limit, err, served)
			}
		}
	}
}

// TestAnswerBytesMatchesTheHeap holds answerBytes to what the values it
// measures take on the heap.
func TestAnswerBytesMatchesTheHeap(t *testing.T) {
	heap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	const n = 5000
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		snap, _, _ := wideAnswer(t, 1, 1)
		nodes := make([]*graph.Node, n)
		var counted int64
		before := heap()
		for i := range nodes {
			node, err := materializeNodeAs(snap, 0, d)
			if err != nil {
				t.Fatal(err)
			}
			nodes[i] = node
			counted += answerBytes(node, true)
		}
		actual := float64(heap()-before) / n
		if got := float64(counted) / n; got < 0.8*actual || got > 1.5*actual {
			t.Errorf("%v: a node takes %.0f bytes on the heap, counted as %.0f", d, actual, got)
		}
		runtime.KeepAlive(nodes)
	}
}
