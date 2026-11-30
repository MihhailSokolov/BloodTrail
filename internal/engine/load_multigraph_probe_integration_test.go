// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestMultiGraphProbeReadsAFewNodeRows: the load's multi-graph probe asks
// whether two graphs have a node each, so it needs at most a row of node per
// graph. Written as a semi-join, PostgreSQL planned it as a hash join that
// read every node of every graph -- about 0.1 s per million nodes, on every
// load. It must read no more than a couple of node rows however many there
// are, and say how many graphs have nodes correctly.
func TestMultiGraphProbeReadsAFewNodeRows(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	kind := graph.StringKind("MultiGraphProbeNode")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{kind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	graphModel, _ := pgDriver.DefaultGraph()
	const nodes = 200_000
	if _, err := pool.Exec(ctx, `insert into node (graph_id, kind_ids, properties)
		select $1, array[(select id from kind where name = $2)]::int2[], '{}'::jsonb
		from generate_series(1, $3::int) g`, graphModel.ID, kind.String(), nodes); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	if _, err := pool.Exec(ctx, "analyze node"); err != nil {
		t.Fatalf("analyze: %v", err)
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	multiGraph, err := probeMultiGraph(ctx, tx)
	if err != nil {
		t.Fatalf("probeMultiGraph: %v", err)
	}
	var graphsWithNodes int
	if err := tx.QueryRow(ctx, "select count(*) from graph g where exists (select 1 from node n where n.graph_id = g.id)").Scan(&graphsWithNodes); err != nil {
		t.Fatalf("count graphs with nodes: %v", err)
	}
	if multiGraph != (graphsWithNodes >= 2) {
		t.Fatalf("probeMultiGraph = %v with %d graph(s) holding nodes", multiGraph, graphsWithNodes)
	}

	var planJSON []byte
	if err := tx.QueryRow(ctx, "explain (analyze, format json, costs off, timing off, summary off) "+multiGraphProbeSQL).Scan(&planJSON); err != nil {
		t.Fatalf("explain the probe: %v", err)
	}
	var plans []struct {
		Plan explainNode `json:"Plan"`
	}
	if err := json.Unmarshal(planJSON, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("decode the plan (%v): %s", err, planJSON)
	}
	if read := plans[0].Plan.rowsReadFrom("node"); read > 4 {
		t.Fatalf("the probe read %.0f node rows of %d to find whether two graphs have one each:\n%s", read, nodes, planJSON)
	}
}

// TestMultiGraphProbeLocksGraphBeforeNode pins the lock order the probe
// exists to give the load (loadSnapshot): graph before node. With graph held
// exclusively elsewhere, as dawgs v1.0's schema DDL holds it, the probe must
// be waiting on graph while it holds no lock on node or a node partition --
// a load that held node while it waited for graph deadlocked with that DDL.
func TestMultiGraphProbeLocksGraphBeforeNode(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	_, pool := graphtest.OpenPG(t, dsn)

	ddl, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the locking transaction: %v", err)
	}
	defer func() { _ = ddl.Rollback(ctx) }()
	if _, err := ddl.Exec(ctx, "lock table graph in access exclusive mode"); err != nil {
		t.Fatalf("lock graph: %v", err)
	}

	load, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatalf("begin the load transaction: %v", err)
	}
	defer func() { _ = load.Rollback(ctx) }()
	var pid int32
	if err := load.QueryRow(ctx, "select pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatalf("load backend pid: %v", err)
	}

	probed := make(chan error, 1)
	go func() {
		_, err := probeMultiGraph(ctx, load)
		probed <- err
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		var waitingOnGraph bool
		if err := pool.QueryRow(ctx, `select exists (select 1 from pg_locks
			where pid = $1 and not granted and relation = 'graph'::regclass)`, pid).Scan(&waitingOnGraph); err != nil {
			t.Fatalf("read pg_locks: %v", err)
		}
		if waitingOnGraph {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the probe never waited on graph: it did not read graph, or not while graph was locked")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var nodeLocks []string
	rows, err := pool.Query(ctx, `select c.relname from pg_locks l join pg_class c on c.oid = l.relation
		where l.pid = $1 and (c.relname = 'node' or c.relname like 'node\_%')`, pid)
	if err != nil {
		t.Fatalf("read the probe's node locks: %v", err)
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan: %v", err)
		}
		nodeLocks = append(nodeLocks, name)
	}
	rows.Close()
	if len(nodeLocks) > 0 {
		t.Errorf("waiting on graph, the probe already holds locks on %v: node is locked before graph", nodeLocks)
	}

	if err := ddl.Rollback(ctx); err != nil {
		t.Fatalf("release graph: %v", err)
	}
	select {
	case err := <-probed:
		if err != nil {
			t.Fatalf("probeMultiGraph after graph was released: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the probe did not finish after graph was released")
	}
}

// explainNode is the part of an EXPLAIN (FORMAT JSON) plan node this needs.
type explainNode struct {
	RelationName string        `json:"Relation Name"`
	ActualRows   float64       `json:"Actual Rows"`
	ActualLoops  float64       `json:"Actual Loops"`
	Plans        []explainNode `json:"Plans"`
}

// rowsReadFrom sums the rows every scan of a table named table, or of one
// of its partitions (table_<graph id>), returned across all its loops.
func (n explainNode) rowsReadFrom(table string) float64 {
	var total float64
	if n.RelationName == table || strings.HasPrefix(n.RelationName, table+"_") {
		total += n.ActualRows * n.ActualLoops
	}
	for _, child := range n.Plans {
		total += child.rowsReadFrom(table)
	}
	return total
}
