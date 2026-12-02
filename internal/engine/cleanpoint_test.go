// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"testing"
	"time"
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
