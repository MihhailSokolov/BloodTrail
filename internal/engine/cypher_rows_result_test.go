// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"testing"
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
