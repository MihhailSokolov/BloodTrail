// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestCleanPointReapDecision pins the exporter's bounds: the hard cap ends a
// snapshot whatever is going on, one that serves nothing ends at once, and
// the idle close ends one only when no write is open and no Apply runs.
func TestCleanPointReapDecision(t *testing.T) {
	const idle, hard = 30 * time.Second, 5 * time.Minute
	for _, tc := range []struct {
		name          string
		age           time.Duration
		useful, quiet bool
		end           bool
		wait          time.Duration
	}{
		{"young and idle waits for the idle bound", 10 * time.Second, true, true, false, 20 * time.Second},
		{"young with a write open waits for the idle bound", 10 * time.Second, true, false, false, 20 * time.Second},
		{"idle past the idle bound ends", 30 * time.Second, true, true, true, 0},
		{"a write open past the idle bound rechecks", 31 * time.Second, true, false, false, cleanPointRecheck},
		{"a recheck never passes the hard cap", hard - time.Second, true, false, false, time.Second},
		{"the hard cap ends it with a write open", hard, true, false, true, 0},
		{"a snapshot no read can use ends at once", time.Second, false, false, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end, wait := cleanPointReapDecision(tc.age, tc.useful, tc.quiet, idle, hard)
			if end != tc.end || wait != tc.wait {
				t.Fatalf("cleanPointReapDecision(%v, useful %v, idle %v) = (%v, %v), want (%v, %v)", tc.age, tc.useful, tc.quiet, end, wait, tc.end, tc.wait)
			}
		})
	}
}

// TestValidSnapshotID: only what pg_export_snapshot returns may reach SET
// TRANSACTION SNAPSHOT's quoted literal.
func TestValidSnapshotID(t *testing.T) {
	for id, want := range map[string]bool{
		"00000004-0000003A-1":  true,
		"00000003-00000002-12": true,
		"0000000A-1":           true,
		"":                     false,
		"0000-'; DROP TABLE x": false,
		"00000004-0000003A-1'": false,
		"00000004 0000003A 1":  false,
	} {
		if got := validSnapshotID(id); got != want {
			t.Errorf("validSnapshotID(%q) = %v, want %v", id, got, want)
		}
	}
}

// TestMarkCleanPointWithoutAPoolIsANoOp: an engine with no PostgreSQL pool
// (unit tests, or a misconfigured caller) makes no clean point and opens
// nothing.
func TestMarkCleanPointWithoutAPoolIsANoOp(t *testing.T) {
	e := New(nil, nil, Config{Enabled: true})
	e.snap.Store(buildApplyView(t))
	e.markCleanPoint(context.Background())
	if e.cleanPair.Load() != nil || e.exporter.conn != nil {
		t.Fatal("made a clean point with no pool")
	}
}

// TestCleanPointWithdrawnByCompactionAndFallback: a background compaction's
// publication and entering FALLBACK withdraw the clean point (neither makes
// one), as a reload's adoption does (TestCleanPointWithdrawnWhenARebuild
// IsAdopted).
func TestCleanPointWithdrawnByCompactionAndFallback(t *testing.T) {
	ctx := context.Background()

	t.Run("compaction", func(t *testing.T) {
		e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
		e.snap.Store(buildApplyView(t))
		v1 := publishAppend(ctx, e, newNodeSegment(t, 100))
		e.cleanPair.Store(&cleanPoint{view: v1, id: "00000003-00000002-1"})
		e.runCompaction(v1.Base(), v1.Segments())
		if e.CompactionCount() != 1 {
			t.Fatalf("CompactionCount() = %d, want 1 (fixture assumption)", e.CompactionCount())
		}
		if e.cleanPair.Load() != nil {
			t.Fatal("a compaction's publication left the clean point paired")
		}
	})

	t.Run("fallback", func(t *testing.T) {
		e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
		e.snap.Store(buildApplyView(t))
		e.fallbackRebuilding.Store(true) // nothing here could run a recovery load
		e.cleanPair.Store(&cleanPoint{view: e.snap.Load(), id: "00000003-00000002-1"})
		e.applyMu.Lock()
		e.enterFallback(ctx, "test")
		e.applyMu.Unlock()
		if e.cleanPair.Load() != nil {
			t.Fatal("entering fallback left the clean point paired")
		}
	})
}

// TestSnapshotGone: only PostgreSQL saying the snapshot no longer exists
// releases it; a failure that is the read's own does not.
func TestSnapshotGone(t *testing.T) {
	for _, tc := range []struct {
		err  error
		gone bool
	}{
		{&pgconn.PgError{Code: "42704", Message: `snapshot "00000003-0000ABCD-1" does not exist`}, true},
		{&pgconn.PgError{Code: "22023", Message: `invalid snapshot identifier: "zz"`}, true},
		{&pgconn.PgError{Code: "55000", Message: "could not import the requested snapshot"}, true},
		{fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "42704"}), true},
		{&pgconn.PgError{Code: "08006", Message: "connection failure"}, false},
		{&pgconn.PgError{Code: "0A000", Message: "transaction blocks not allowed"}, false},
		{errors.New("unexpected EOF"), false},
	} {
		if got := snapshotGone(tc.err); got != tc.gone {
			t.Errorf("snapshotGone(%v) = %v, want %v", tc.err, got, tc.gone)
		}
	}
}

// TestWritesQuietIsNeverTrueWithAWriteOpen pins the order writesQuiet and
// sampleWriteQuiet read the failure counters in. One write is open for the
// whole test (its bump failed, and nothing settles it) while others fail
// their bumps and are abandoned, which ResolveAbandonedWrite does outside
// applyMu. Reading dirtyGen first let such a pair, falling between the two
// reads, make up for the open write: a clean point could then be made for a
// View that lacks a committed write.
func TestWritesQuietIsNeverTrueWithAWriteOpen(t *testing.T) {
	e := &Engine{}
	e.dirtyGen.Store(1)
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			e.dirtyGen.Add(1)
			e.settledDirtyGen.Add(1)
			for i := 0; i < 200 && !stop.Load(); i++ { // leave a gap to fall into
			}
		}
	}()
	defer func() { stop.Store(true); <-done }()

	quiet, sampled, calls := 0, 0, 0
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); calls++ {
		if e.writesQuiet() {
			quiet++
		}
		if e.sampleWriteQuiet().quiet {
			sampled++
		}
	}
	if quiet > 0 || sampled > 0 {
		t.Fatalf("with a write open the whole time, writesQuiet was true %d times and sampleWriteQuiet %d times in %d calls", quiet, sampled, calls)
	}
}
