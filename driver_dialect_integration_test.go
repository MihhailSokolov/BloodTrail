// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// dialectLogBuffer is a bytes.Buffer safe for the engine's goroutines and the test to share.
type dialectLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *dialectLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *dialectLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestOpenWithUnknownDialectNeverLoadsTheReplica: a dawgs version the dialect table does not know
// turns the engine off, as BLOODTRAIL_ENGINE=off does. No load ever runs, no replica is built, a
// write is not applied to one, and a read goes to PostgreSQL. A driver opened with the linked
// dialect over the same data loads its replica first, which is what makes the zeros mean
// something.
func TestOpenWithUnknownDialectNeverLoadsTheReplica(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	logs := &dialectLogBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	open := func(t *testing.T) *Driver {
		t.Helper()
		db, err := dawgs.Open(ctx, DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
		if err != nil {
			t.Fatalf("open bloodtrail: %v", err)
		}
		t.Cleanup(func() { _ = db.Close(ctx) })
		if err := db.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
			t.Fatalf("assert schema: %v", err)
		}
		return db.(*Driver)
	}

	// Control: the linked dialect boots a replica.
	started := time.Now()
	control := open(t)
	for {
		if _, serving := control.engine.Fresh(); serving && control.engine.RebuildCount() > 0 {
			break
		}
		if time.Since(started) > 10*time.Second {
			t.Fatal("control: the linked dialect did not load a replica within 10s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	bootTime := time.Since(started)

	orig := linkedDialect
	t.Cleanup(func() { linkedDialect = orig })
	linkedDialect = func() dialect.Dialect { return dialect.Unknown }

	d := open(t)
	version, ok := dialect.LinkedDawgsVersion()
	if !ok {
		t.Fatal("no dawgs version in build info: the log's dawgs attribute below would be empty")
	}
	var logged string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "bloodtrail: dawgs version not recognised, engine disabled") {
			logged = line
		}
	}
	if !strings.Contains(logged, "level=ERROR") || !strings.Contains(logged, "dawgs="+version) {
		t.Fatalf("want an Error log for the unrecognised dawgs version carrying dawgs=%s, got %q\nlog:\n%s", version, logged, logs.String())
	}

	kind := graph.StringKind("UnknownDialectNode")
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties(), kind)
		return err
	}); err != nil {
		t.Fatalf("write: %v", err)
	}

	// An enabled engine would have loaded by now: give it four times what the control needed.
	time.Sleep(4*bootTime + 100*time.Millisecond)
	if got := d.engine.RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount = %d under the Unknown dialect, want 0", got)
	}
	if view, serving := d.engine.Fresh(); view != nil || serving {
		t.Fatalf("Fresh() = (%v, %v) under the Unknown dialect, want (nil, false): a replica was built", view, serving)
	}

	before := logs.String()
	var count int64
	if err := d.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(`MATCH (n:UnknownDialectNode) RETURN count(n)`, map[string]any{})
		defer result.Close()
		if !result.Next() {
			return result.Error()
		}
		return result.Scan(&count)
	}); err != nil {
		t.Fatalf("read: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1 from PostgreSQL", count)
	}
	if added := strings.TrimPrefix(logs.String(), before); !strings.Contains(added, "reason=disabled") {
		t.Fatalf("the read was not declined as disabled:\n%s", added)
	}
}

// TestOpenDisablesTheEngineWhenTheDialectCheckFails: a dialect table that maps the linked dawgs to
// the other dialect is caught by Open's startup self-check, which logs every mismatch at Error and
// opens in delegate mode. With the linked dialect over the same pool, the check passes and the
// engine is on, which is what makes the failure mean something.
func TestOpenDisablesTheEngineWhenTheDialectCheckFails(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	logs := &dialectLogBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	const mismatchMessage = "bloodtrail: dawgs behaviour does not match the expected rules, engine disabled"
	open := func(t *testing.T) (logged string) {
		t.Helper()
		before := logs.String()
		db, err := dawgs.Open(ctx, DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
		if err != nil {
			t.Fatalf("open bloodtrail: %v", err)
		}
		t.Cleanup(func() { _ = db.Close(ctx) })
		return strings.TrimPrefix(logs.String(), before)
	}
	lineWith := func(log, text string) string {
		for _, line := range strings.Split(log, "\n") {
			if strings.Contains(line, text) {
				return line
			}
		}
		return ""
	}

	linked := dialect.Linked()
	var wrong dialect.Dialect
	switch linked {
	case dialect.Legacy:
		wrong = dialect.V1
	case dialect.V1:
		wrong = dialect.Legacy
	default:
		t.Fatalf("the test binary's dawgs maps to dialect %s: nothing to confirm", linked)
	}

	control := open(t)
	if line := lineWith(control, mismatchMessage); line != "" {
		t.Fatalf("the linked dialect %s failed the self-check: %s", linked, line)
	}
	if line := lineWith(control, "BloodTrail driver active"); !strings.Contains(line, "mode=engine") {
		t.Fatalf("control: want mode=engine, got %q", line)
	}

	orig := linkedDialect
	t.Cleanup(func() { linkedDialect = orig })
	linkedDialect = func() dialect.Dialect { return wrong }

	logged := open(t)
	line := lineWith(logged, mismatchMessage)
	if !strings.Contains(line, "level=ERROR") || !strings.Contains(line, "dialect="+wrong.String()) ||
		strings.Count(line, "observed") < 2 {
		t.Fatalf("want an Error log naming dialect=%s and at least 2 observed mismatches, got %q\nlog:\n%s", wrong, line, logged)
	}
	if active := lineWith(logged, "BloodTrail driver active"); !strings.Contains(active, "mode=delegate") {
		t.Fatalf("want mode=delegate after a failed self-check, got %q", active)
	}
}
