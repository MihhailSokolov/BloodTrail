// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// readBackNodesByIDSQL is the text of readBackNodesByIDBatch's statement,
// which the stall proxy below holds the response of.
const readBackNodesByIDSQL = "SELECT id, kind_ids, properties FROM node WHERE graph_id = $1 AND id = ANY($2)"

// TestShutdownCutsAHungReadBackShort: Apply's read-back ignores its caller's
// cancellation and runs under a two-minute bound of the engine's own, and the
// shutdown save waits for it on applyMu. Against a PostgreSQL that stopped
// answering, a stopping engine would hold Driver.Close for those two minutes.
// Once the engine is stopping the read-back gets a few seconds more, and one
// cut short there is a fallback -- which makes the save skip, as any fallback
// at shutdown does.
func TestShutdownCutsAHungReadBackShort(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	var nodeID graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		n, err := tx.CreateNode(graph.NewProperties().Set("objectid", "shutdown-read-back"), graph.StringKind("ShutdownReadBackNode"))
		if err != nil {
			return err
		}
		nodeID = n.ID
		return nil
	}); err != nil {
		t.Fatalf("create node: %v", err)
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if strings.HasPrefix(cfg.ConnConfig.Host, "/") {
		t.Skipf("this test proxies TCP; BLOODTRAIL_TEST_PG names the unix socket directory %q", cfg.ConnConfig.Host)
	}
	proxy := newBumpStallProxy(t, net.JoinHostPort(cfg.ConnConfig.Host, strconv.Itoa(int(cfg.ConnConfig.Port))), readBackNodesByIDSQL)
	host, portText, err := net.SplitHostPort(proxy.ln.Addr().String())
	if err != nil {
		t.Fatalf("proxy address: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("proxy port: %v", err)
	}
	pointConnConfigAtProxy(cfg.ConnConfig, host, uint16(port))
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeDescribeExec
	enginePool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("engine pool: %v", err)
	}
	t.Cleanup(enginePool.Close)
	t.Cleanup(proxy.releaseHeld)

	eng, buf := newLogCapturingEngine(pgDriver, enginePool, "")
	defer stopEngineAndCloseWritePool(eng)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	proxy.arm()
	scope := NewWriteScope()
	scope.Changes().RecordNodeID(nodeID)
	applied := make(chan struct{})
	go func() {
		eng.Apply(ctx, scope)
		close(applied)
	}()
	proxy.waitStalled(t)

	stopped := time.Now()
	eng.Stop()
	select {
	case <-applied:
	case <-time.After(60 * time.Second):
		t.Fatalf("Apply was still reading back 60s after the engine began stopping:\n%s", buf.String())
	}
	if waited := time.Since(stopped); waited > shutdownReadBackGrace+10*time.Second {
		t.Fatalf("Apply returned %v after the engine began stopping, want about %v", waited, shutdownReadBackGrace)
	}
	if _, serving := eng.serveState(); serving {
		t.Fatalf("a read-back cut short at shutdown left the engine serving:\n%s", buf.String())
	}
}
