// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"sync"
	"sync/atomic"
	"testing"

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
