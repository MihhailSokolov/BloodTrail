// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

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
