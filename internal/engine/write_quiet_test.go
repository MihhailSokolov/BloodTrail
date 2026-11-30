// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestStillQuietDeclinesEveryWayAWriteCanBeOutsideTheView pins the guard a
// served read applies to the rows it reads from PostgreSQL (writeQuiet,
// stillQuiet) against each signal of a write that may have committed without
// being in the captured View: one open when the View was captured, one
// opened, failed or applied since, an Apply holding applyMu, a fallback, and
// another published View. With none of them, the read is served.
func TestStillQuietDeclinesEveryWayAWriteCanBeOutsideTheView(t *testing.T) {
	newEngine := func() (*Engine, *snapshot.View) {
		e := New(nil, nil, Config{})
		view := snapshot.NewView(&snapshot.Snapshot{})
		e.snap.Store(view)
		return e, view
	}

	for _, tc := range []struct {
		name string
		// before runs before the sample, between runs between the sample
		// and stillQuiet.
		before, between func(e *Engine)
		want            bool
	}{
		{name: "no write", want: true},
		{name: "a bumped write open at capture", before: func(e *Engine) { e.inflightBumps.Add(1) }},
		{name: "a write whose bump failed, unsettled at capture", before: func(e *Engine) { e.dirtyGen.Add(1) }},
		{name: "a settled bump failure before capture", before: func(e *Engine) { e.dirtyGen.Add(1); e.settledDirtyGen.Add(1) }, want: true},
		{name: "a write bumped since", between: func(e *Engine) { e.inflightBumps.Add(1) }},
		{name: "a write whose bump failed since", between: func(e *Engine) { e.dirtyGen.Add(1); e.settledDirtyGen.Add(1) }},
		{name: "an Apply run since", between: func(e *Engine) { e.applyEpoch.Add(1) }},
		{name: "an Apply running now", between: func(e *Engine) { e.applyMu.Lock() }},
		{name: "fallback since", between: func(e *Engine) { e.state.Store(stateFallback) }},
		{name: "another view published since", between: func(e *Engine) { e.snap.Store(snapshot.NewView(&snapshot.Snapshot{})) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, view := newEngine()
			if tc.before != nil {
				tc.before(e)
			}
			q := e.sampleWriteQuiet()
			if tc.between != nil {
				tc.between(e)
			}
			if got := e.stillQuiet(q, view); got != tc.want {
				t.Fatalf("stillQuiet = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestStillQuietConcurrentReadsDoNotFailEachOther pins that served reads
// checking at the same moment, with no write anywhere, are all served: one
// read's brief hold of applyMu must not read as a publication to another's
// TryLock.
func TestStillQuietConcurrentReadsDoNotFailEachOther(t *testing.T) {
	e := New(nil, nil, Config{})
	view := snapshot.NewView(&snapshot.Snapshot{})
	e.snap.Store(view)

	const readers, rounds = 16, 2000
	var (
		wg       sync.WaitGroup
		declined atomic.Int64
	)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				if !e.stillQuiet(e.sampleWriteQuiet(), view) {
					declined.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if n := declined.Load(); n != 0 {
		t.Fatalf("%d of %d concurrent checks declined with no write in flight", n, readers*rounds)
	}
}

// criteriaLookupTx counts the PostgreSQL lookups a criteria endpoint makes
// through it, and answers each with no node.
type criteriaLookupTx struct {
	graph.Transaction
	lookups *int
}

func (criteriaLookupTx) GraphQueryMemoryLimit() size.Size { return size.Gibibyte }

func (tx criteriaLookupTx) Nodes() graph.NodeQuery {
	*tx.lookups++
	return criteriaLookupQuery{}
}

type criteriaLookupQuery struct{ graph.NodeQuery }

func (q criteriaLookupQuery) Filter(graph.Criteria) graph.NodeQuery { return q }

func (criteriaLookupQuery) FetchIDs(delegate func(graph.Cursor[graph.ID]) error) error {
	cursor := newFeedCursor(context.Background(), func(func(graph.ID) bool) {})
	defer cursor.Close()
	return delegate(cursor)
}

// TestShortestPathCriteriaEndpointNeedsAQuietWrite pins that a shortest-path
// endpoint looked up in PostgreSQL by criteria gets the same guard as
// hydration's rows, even when the search then finds no path to hydrate:
// with a write in flight it declines before the lookup; with none it is
// served (an endpoint matching no node finds no path).
func TestShortestPathCriteriaEndpointNeedsAQuietWrite(t *testing.T) {
	e := newServedReadContextEngine(t)
	lookups := 0
	tx := criteriaLookupTx{lookups: &lookups}
	pq := recognize.PathQuery{
		Start: recognize.Endpoint{Criteria: query.Kind(query.Node(), graph.StringKind("User"))},
		End:   recognize.Endpoint{IDs: []graph.ID{1}},
	}

	e.inflightBumps.Add(1)
	if _, served := e.TryAllShortestPaths(context.Background(), tx, pq); served {
		t.Fatal("served a criteria endpoint while a write was in flight")
	}
	if lookups != 0 {
		t.Fatalf("looked the endpoint up %d times before declining, want 0", lookups)
	}

	e.inflightBumps.Add(-1)
	paths, served := e.TryAllShortestPaths(context.Background(), tx, pq)
	if !served || len(paths) != 0 || lookups != 1 {
		t.Fatalf("with no write: served %v, %d paths, %d lookups; want served, no path, one lookup", served, len(paths), lookups)
	}
}

// TestWriteOpenWatchWarnsOnlyWhenNothingMoves pins the rate-limited Warn for
// a write path stuck open: none while the state keeps changing (an ingest
// applying writes), one once the same state has persisted for
// writeOpenStuckAfter, at most one per writeOpenWarnEvery after that, and the
// clock restarts when the state moves.
func TestWriteOpenWatchWarnsOnlyWhenNothingMoves(t *testing.T) {
	var w writeOpenWatch
	t0 := time.Unix(1_000_000, 0)
	stuck := writePathState{epoch: 7, inflight: 1}

	if warn, _, _ := w.note(stuck, t0); warn {
		t.Fatal("warned on the first decline")
	}
	if warn, _, _ := w.note(stuck, t0.Add(writeOpenStuckAfter-time.Second)); warn {
		t.Fatal("warned before the state had been stuck for writeOpenStuckAfter")
	}
	warn, stuckFor, declines := w.note(stuck, t0.Add(writeOpenStuckAfter))
	if !warn || stuckFor != writeOpenStuckAfter || declines != 3 {
		t.Fatalf("note at the threshold = (%v, %v, %d), want (true, %v, 3)", warn, stuckFor, declines, writeOpenStuckAfter)
	}
	if warn, _, _ := w.note(stuck, t0.Add(writeOpenStuckAfter+writeOpenWarnEvery-time.Second)); warn {
		t.Fatal("warned twice within writeOpenWarnEvery")
	}
	if warn, _, _ := w.note(stuck, t0.Add(writeOpenStuckAfter+writeOpenWarnEvery)); !warn {
		t.Fatal("did not warn again after writeOpenWarnEvery")
	}

	// An ingest: the state moves at every decline, so it never looks stuck.
	var busy writeOpenWatch
	for i := 0; i < 100; i++ {
		state := writePathState{epoch: uint64(i), inflight: 1}
		if warn, _, _ := busy.note(state, t0.Add(time.Duration(i)*writeOpenStuckAfter)); warn {
			t.Fatalf("warned at decline %d although the write path kept moving", i)
		}
	}
}

// TestDeclineWriteOpenLogsTheStuckWritePath pins that the Warn reaches the
// engine's log, with the counts that say what is stuck.
func TestDeclineWriteOpenLogsTheStuckWritePath(t *testing.T) {
	var buf bytes.Buffer
	e := New(nil, nil, Config{Log: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	e.inflightBumps.Add(1)

	e.declineWriteOpen(context.Background())
	if strings.Contains(buf.String(), "level=WARN") {
		t.Fatalf("warned on the first decline:\n%s", buf.String())
	}
	// The same state, first seen writeOpenStuckAfter ago.
	e.writeOpenWatch.since = e.writeOpenWatch.since.Add(-writeOpenStuckAfter)
	e.declineWriteOpen(context.Background())
	e.declineWriteOpen(context.Background())
	if n := strings.Count(buf.String(), "level=WARN"); n != 1 {
		t.Fatalf("logged %d Warns, want 1:\n%s", n, buf.String())
	}
	if !strings.Contains(buf.String(), "writes_in_flight=1") {
		t.Fatalf("the Warn does not report the write in flight:\n%s", buf.String())
	}
}

// TestDeclineWriteOpenNeverReportsAnUnderflowedCount pins the unsettled
// count the Warn reports when its reads tear: loadWritePathState reads
// dirtyGen before settledDirtyGen, so a bump failure recorded and settled
// between the two reads leaves settled one ahead of dirty. The count must
// read 0 then, not the uint64 the subtraction wraps to.
func TestDeclineWriteOpenNeverReportsAnUnderflowedCount(t *testing.T) {
	var buf bytes.Buffer
	e := New(nil, nil, Config{Log: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	e.inflightBumps.Add(1)
	// The torn read: a failure dirty missed, which settled had already seen.
	e.settledDirtyGen.Store(1)

	e.declineWriteOpen(context.Background())
	e.writeOpenWatch.since = e.writeOpenWatch.since.Add(-writeOpenStuckAfter)
	e.declineWriteOpen(context.Background())
	if !strings.Contains(buf.String(), "level=WARN") {
		t.Fatalf("no Warn:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), "unsettled_bump_failures=0 ") {
		t.Fatalf("the Warn does not report 0 unsettled failures:\n%s", buf.String())
	}
}
