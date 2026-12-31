// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
)

// kindTableRead closes read once a connection has read the whole kind table
// (queryKindTable).
type kindTableRead struct {
	read chan struct{}
	once sync.Once
}

type kindTableReadKey struct{}

func (k *kindTableRead) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == "SELECT id, name FROM kind" {
		return context.WithValue(ctx, kindTableReadKey{}, true)
	}
	return ctx
}

func (k *kindTableRead) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if ctx.Value(kindTableReadKey{}) != nil {
		k.once.Do(func() { close(k.read) })
	}
}

// TestFileBootRechecksKindsRefreshedMeanwhile renames a kind, and calls
// CheckKinds as RefreshKinds does, after a boot from the snapshot file has
// read the kind table and before it publishes. Nothing is served yet, so
// CheckKinds has nothing to compare: only the boot's own recheckKinds can see
// that the View it adopts names a kind PostgreSQL has renamed.
func TestFileBootRechecksKindsRefreshedMeanwhile(t *testing.T) {
	ctx := context.Background()
	f := saveFileKindMergeFixture(t, ctx)

	cfg, err := pgxpool.ParseConfig(f.dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	kinds := &kindTableRead{read: make(chan struct{})}
	cfg.ConnConfig.Tracer = kinds
	cfg.AfterConnect = pg.AfterPooledConnectionEstablished
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	eng, logs := newLogCapturingEngine(f.pg, pool, f.dir)
	defer stopEngineAndCloseWritePool(eng)
	eng.captureStartState(ctx)
	eng.bootGap.activate()
	// A write that has moved the counter and is not recorded yet. The boot
	// waits for its record after it has read the kind table.
	var counter uint64
	if err := f.pool.QueryRow(ctx, "UPDATE bloodtrail_watermark SET counter = counter + 1 RETURNING counter").Scan(&counter); err != nil {
		t.Fatalf("advance the watermark: %v", err)
	}
	adopted := make(chan bool, 1)
	go func() { adopted <- eng.tryLoadSnapshotFile(ctx) }()
	select {
	case <-kinds.read:
	case ok := <-adopted:
		t.Fatalf("the boot ended (adopted %v) without reading the kind table:\n%s", ok, logs.String())
	case <-time.After(30 * time.Second):
		t.Fatalf("the boot never read the kind table:\n%s", logs.String())
	}

	if _, err := f.pool.Exec(ctx, "UPDATE kind SET name = $1 WHERE name = $2", fileKindMergeProbe+"Renamed", fileKindMergeProbe); err != nil {
		t.Fatalf("rename the kind: %v", err)
	}
	if _, serving := eng.serveState(); serving {
		t.Fatal("the engine serves already; the test needs the boot to be waiting")
	}
	eng.CheckKinds(ctx)

	// The write turns out to have changed nothing, and the boot goes on.
	eng.bootGap.mu.Lock()
	eng.bootGap.append(counter, nil)
	eng.bootGap.mu.Unlock()
	if !<-adopted {
		t.Fatalf("the file was not adopted:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "bloodtrail: snapshot file loaded") {
		t.Fatalf("no snapshot file loaded marker:\n%s", logs.String())
	}
	if view, serving := eng.serveState(); serving {
		if _, old := view.Kinds().ID(fileKindMergeProbe); old {
			t.Fatalf("the engine serves a View that names %s, which PostgreSQL has renamed:\n%s", fileKindMergeProbe, logs.String())
		}
	}
}
