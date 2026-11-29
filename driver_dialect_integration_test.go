// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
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

// setDefaultLogger makes logger slog's default until tb ends -- Open builds
// the engine's logger from it, and takes no logger of its own -- and then puts
// back everything that changed: slog's default, and the log package's output
// and flags, which slog.SetDefault redirects to the new handler and a later
// slog.SetDefault of the original default does not restore.
func setDefaultLogger(tb testing.TB, logger *slog.Logger) {
	tb.Helper()
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(logger)
	tb.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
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
	setDefaultLogger(t, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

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

// dialectLineWith returns the first line of log that contains text, or "".
func dialectLineWith(log, text string) string {
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, text) {
			return line
		}
	}
	return ""
}

// waitForDialectLog waits up to 10s for a log line containing text.
func waitForDialectLog(t *testing.T, logs *dialectLogBuffer, text string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if line := dialectLineWith(logs.String(), text); line != "" {
			return line
		}
		if time.Now().After(deadline) {
			t.Fatalf("no log line containing %q within 10s\nlog:\n%s", text, logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// dialectMismatchMessage is the Error the boot load logs when the startup self-check fails.
const dialectMismatchMessage = "bloodtrail: dawgs behaviour does not match the expected rules, engine disabled"

// TestBootLoadDisablesTheEngineWhenTheDialectCheckFails: a dialect table that maps the linked
// dawgs to the other dialect is caught by the startup self-check at the start of the boot load.
// It logs every mismatch at Error, and the engine never loads: RebuildCount stays 0, no replica is
// published, a write still reaches PostgreSQL without reaching a replica, and a read declines
// with "dialect". A driver opened with the linked dialect over the same pool passes the check and
// loads, which is what makes the zeros mean something.
func TestBootLoadDisablesTheEngineWhenTheDialectCheckFails(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	logs := &dialectLogBuffer{}
	setDefaultLogger(t, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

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

	// Control: the linked dialect passes the check and loads a replica.
	started := time.Now()
	control := open(t)
	for {
		if _, serving := control.engine.Fresh(); serving && control.engine.RebuildCount() > 0 {
			break
		}
		if time.Since(started) > 10*time.Second {
			t.Fatalf("control: the linked dialect did not load a replica within 10s\nlog:\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	bootTime := time.Since(started)
	if line := dialectLineWith(logs.String(), dialectMismatchMessage); line != "" {
		t.Fatalf("the linked dialect %s failed the self-check: %s", linked, line)
	}

	orig := linkedDialect
	t.Cleanup(func() { linkedDialect = orig })
	linkedDialect = func() dialect.Dialect { return wrong }

	d := open(t)
	line := waitForDialectLog(t, logs, dialectMismatchMessage)
	if !strings.Contains(line, "level=ERROR") || !strings.Contains(line, "dialect="+wrong.String()) ||
		strings.Count(line, "observed") < 2 {
		t.Fatalf("want an Error log naming dialect=%s and at least 2 observed mismatches, got %q", wrong, line)
	}

	kind := graph.StringKind("RejectedDialectNode")
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties(), kind)
		return err
	}); err != nil {
		t.Fatalf("write: %v", err)
	}

	// An engine that went on to load would have by now: give it four times what the control needed.
	time.Sleep(4*bootTime + 100*time.Millisecond)
	if got := d.engine.RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount = %d after a failed self-check, want 0", got)
	}
	if view, serving := d.engine.Fresh(); view != nil || serving {
		t.Fatalf("Fresh() = (%v, %v) after a failed self-check, want (nil, false): a replica was published", view, serving)
	}

	before := logs.String()
	var count int64
	if err := d.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(`MATCH (n:RejectedDialectNode) RETURN count(n)`, map[string]any{})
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
	if added := strings.TrimPrefix(logs.String(), before); !strings.Contains(added, "reason=dialect") {
		t.Fatalf("the read was not declined as dialect:\n%s", added)
	}
}

// TestBootLoadConfirmsTheDialectOnAFreshDatabase: BloodHound opens the driver before it creates
// dawgs' schema, and dawgs v1.0 cannot run the self-check's value probes without it. The check
// therefore waits, with the boot load, for the default graph; once the schema exists it passes,
// the engine loads, and a query is served. Each run gets its own throwaway database.
func TestBootLoadConfirmsTheDialectOnAFreshDatabase(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	name := fmt.Sprintf("bt_impl_fresh_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "create database "+name+" template template0"); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create database: %v", err)
	}
	// Registered first, so it runs last, after the driver and the pool are closed.
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "drop database if exists "+name+" with (force)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
		_ = admin.Close(context.Background())
	})

	freshURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	freshURL.Path = "/" + name
	freshDSN := freshURL.String()
	cfg, err := pgxpool.ParseConfig(freshDSN)
	if err != nil {
		t.Fatalf("parse fresh dsn: %v", err)
	}
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	logs := &dialectLogBuffer{}
	setDefaultLogger(t, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

	db, err := dawgs.Open(ctx, DriverName, dawgs.Config{ConnectionString: freshDSN, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	d := db.(*Driver)

	// The boot load is waiting for the default graph, and the check with it.
	waitForDialectLog(t, logs, "bloodtrail: boot load waiting for the default graph")
	if line := dialectLineWith(logs.String(), dialectMismatchMessage); line != "" {
		t.Fatalf("the self-check ran before the schema existed: %s", line)
	}

	kind := graph.StringKind("FreshDatabaseNode")
	target := graph.Graph{Name: graphtest.GraphName, Nodes: graph.Kinds{kind}}
	if err := db.AssertSchema(ctx, graph.Schema{Graphs: []graph.Graph{target}, DefaultGraph: target}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	if err := db.SetDefaultGraph(ctx, target); err != nil {
		t.Fatalf("set default graph: %v", err)
	}
	if err := db.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := 0; i < 3; i++ {
			if _, err := tx.CreateNode(graph.NewProperties(), kind); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("write: %v", err)
	}

	started := time.Now()
	for {
		if _, serving := d.engine.Fresh(); serving && d.engine.RebuildCount() > 0 {
			break
		}
		if time.Since(started) > 15*time.Second {
			t.Fatalf("the engine did not load a replica within 15s\nlog:\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if line := dialectLineWith(logs.String(), dialectMismatchMessage); line != "" {
		t.Fatalf("the self-check failed on a database whose schema exists: %s", line)
	}

	before := logs.String()
	var count int64
	if err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(`MATCH (n:FreshDatabaseNode) RETURN count(n)`, map[string]any{})
		defer result.Close()
		if !result.Next() {
			return result.Error()
		}
		return result.Scan(&count)
	}); err != nil {
		t.Fatalf("read: %v", err)
	}
	if count != 3 {
		t.Fatalf("count = %d, want 3", count)
	}
	if added := strings.TrimPrefix(logs.String(), before); !strings.Contains(added, "bloodtrail: cypher engine served") {
		t.Fatalf("the read was not served from the replica:\n%s", added)
	}
}
