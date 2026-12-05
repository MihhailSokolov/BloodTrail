// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// edgeTripleStatementPrefix is the start of edgeTripleSQL's text, read-back's
// and hydration's alike, which is how pg_prepared_statements names the
// statement on a connection.
const edgeTripleStatementPrefix = "SELECT e.id, e.start_id, e.end_id, e.kind_id"

// TestReadBackEdgeBatchNeverRunsAGenericPlanCachedOnASmallTable reproduces
// the plan collapse behind a slow ingest. Write-through read-back runs its
// 500-triple edge-batch statement on the write path's own two-connection
// pool. Executed as a named prepared statement, PostgreSQL switches it to a
// generic plan after five executions, and if that happens while the edge
// table is still small (the first file of an ingest), the generic plan is
// costed for a small table: a hash join that reads the whole partition. It
// stays cached while the table grows, until something invalidates it, so
// every later batch reads the whole partition: 1.3 s a batch against 0.9 ms
// for the index plan, measured on 2.4 M edges.
//
// The test plays that ingest at a small scale: it warms the statement while
// the partition is empty, loads edges without letting autovacuum analyze
// them (an ANALYZE would invalidate the cached plan and hide the hazard),
// and reads back once more. No connection the read-backs ran on may then
// hold the read-back statement prepared under a name (namedStatements):
// that is what can run a generic plan, and on a fresh install's database it
// does from the sixth execution on. Once the partition has the statistics
// autovacuum would give it, the plan the statement gets on that connection
// must look its triples up in an index: without them, a table this small
// can make a fresh plan prefer the scan too.
//
// It runs twice: on the write path's own pool, and on BloodHound's pool,
// which the write path falls back to when its own pool cannot be created.
func TestReadBackEdgeBatchNeverRunsAGenericPlanCachedOnASmallTable(t *testing.T) {
	t.Run("write path pool", func(t *testing.T) { runReadBackPlanCollapse(t, false) })
	t.Run("fallback to the main pool", func(t *testing.T) { runReadBackPlanCollapse(t, true) })
}

func runReadBackPlanCollapse(t *testing.T, mainPoolFallback bool) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	if mainPoolFallback {
		original := newWritePathPool
		t.Cleanup(func() { newWritePathPool = original })
		newWritePathPool = func(context.Context, *pgxpool.Config) (*pgxpool.Pool, error) {
			return nil, errors.New("injected: the write path's pool cannot be created")
		}
	}

	nodeKind := graph.StringKind("PlanCacheNode")
	edgeKind := graph.StringKind("PlanCacheEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	graphModel, ok := pgDriver.DefaultGraph()
	if !ok {
		t.Fatal("no default graph")
	}
	graphID := graphModel.ID
	nodeTable, edgeTable := graphModel.Partitions.Node.Name, graphModel.Partitions.Edge.Name

	// A partition PostgreSQL has no statistics for, as on a fresh install:
	// TRUNCATE resets the size estimate a previous test's ANALYZE left, and
	// autovacuum stays off for the partition until the test ends.
	if _, err := pool.Exec(ctx, fmt.Sprintf("truncate %s, %s", pgx.Identifier{edgeTable}.Sanitize(), pgx.Identifier{nodeTable}.Sanitize())); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf("alter table %s set (autovacuum_enabled = false)", pgx.Identifier{edgeTable}.Sanitize())); err != nil {
		t.Fatalf("disable autovacuum: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), fmt.Sprintf("alter table %s reset (autovacuum_enabled)", pgx.Identifier{edgeTable}.Sanitize()))
	})

	var edgeKindID int16
	if err := pool.QueryRow(ctx, "select id from kind where name = $1", edgeKind.String()).Scan(&edgeKindID); err != nil {
		t.Fatalf("edge kind id: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	defer stopEngineAndCloseWritePool(eng)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	view := eng.snap.Load()

	// The connections the read-backs run on: the write path's own pool, or
	// the main pool it falls back to.
	readBackPool := eng.writePool.get(pool, nil)
	if (readBackPool == pool) != mainPoolFallback {
		t.Fatalf("read-back runs on the main pool = %v, want %v", readBackPool == pool, mainPoolFallback)
	}
	// No connection left from the rebuild, so every statement inspected
	// below was prepared by this test's read-backs.
	readBackPool.Reset()

	// Warm the statement on the empty partition: a full batch of triples
	// nothing holds, read back more often than PostgreSQL's five custom
	// plans before it considers the generic one.
	const absentBase = 1 << 40
	absent := NewWriteScope().Changes()
	for i := 0; i < edgeBatchSize; i++ {
		absent.RecordEdgeTriple(graph.ID(absentBase+i), graph.ID(absentBase+i+1), edgeKind)
	}
	for i := 0; i < 8; i++ {
		if _, err := eng.readBack(ctx, view, absent); err != nil {
			t.Fatalf("warm-up read-back %d: %v", i, err)
		}
	}

	// The partition grows, as it does through an ingest.
	const nodes, fanout = 20_000, 10
	if _, err := pool.Exec(ctx, `insert into node (graph_id, kind_ids, properties)
		select $1, array[(select id from kind where name = $2)]::int2[], jsonb_build_object('objectid', 'plan-cache-' || g)
		from generate_series(1, $3::int) g`, graphID, nodeKind.String(), nodes); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	var lo int64
	if err := pool.QueryRow(ctx, "select min(id) from node where graph_id = $1", graphID).Scan(&lo); err != nil {
		t.Fatalf("lowest node id: %v", err)
	}
	if _, err := pool.Exec(ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, $2::bigint + g / $5::int, $2::bigint + ((g % $5::int) * 7919 + g / $5::int + 1) % $4::int, $3, '{}'::jsonb
		from generate_series(0, $4::int * $5::int - 1) g
		on conflict do nothing`, graphID, lo, edgeKindID, nodes, fanout); err != nil {
		t.Fatalf("seed edges: %v", err)
	}

	// Read back a batch that names edges the partition now holds.
	type triple struct{ start, end int64 }
	var present []triple
	rows, err := pool.Query(ctx, "select start_id, end_id from edge where graph_id = $1 order by id limit $2", graphID, edgeBatchSize)
	if err != nil {
		t.Fatalf("pick present triples: %v", err)
	}
	for rows.Next() {
		var tr triple
		if err := rows.Scan(&tr.start, &tr.end); err != nil {
			t.Fatalf("scan triple: %v", err)
		}
		present = append(present, tr)
	}
	rows.Close()
	if len(present) != edgeBatchSize {
		t.Fatalf("picked %d present triples, want %d", len(present), edgeBatchSize)
	}
	cs := NewWriteScope().Changes()
	keys := make([]edgeKey, 0, len(present))
	for _, tr := range present {
		cs.RecordEdgeTriple(graph.ID(tr.start), graph.ID(tr.end), edgeKind)
		keys = append(keys, edgeKey{start: uint64(tr.start), end: uint64(tr.end), kind: edgeKindID})
	}
	rb, err := eng.readBack(ctx, view, cs)
	if err != nil {
		t.Fatalf("read-back after the load: %v", err)
	}
	if len(rb.edges) != edgeBatchSize || len(rb.absentTriples) != 0 {
		t.Fatalf("read-back after the load found %d edges and %d absent triples, want %d and 0", len(rb.edges), len(rb.absentTriples), edgeBatchSize)
	}

	// Every connection the read-backs ran on: a read-back statement
	// prepared under a name is the hazard itself, and the plan the
	// statement gets there now has to look its triples up in an index.
	conns := readBackPool.AcquireAllIdle(ctx)
	defer func() {
		for _, conn := range conns {
			conn.Release()
		}
	}()
	if len(conns) == 0 {
		t.Fatal("the read-back pool holds no idle connection")
	}
	lookup := linkedEdgeTripleLookup(t, ctx, mainPoolDB(pool), pgDriver)
	sql, args := edgeTripleSQL(lookup, false), edgeTripleArgs(lookup, graphID, keys)
	for i, conn := range conns {
		for _, stmt := range namedStatements(t, ctx, conn, edgeTripleStatementPrefix) {
			t.Errorf("connection %d: read-back statement %s is prepared under a name and has run %d generic plan(s) (and %d custom); executed now, its cached plan reads:\n%s",
				i, stmt.name, stmt.genericPlans, stmt.customPlans, explainPrepared(t, ctx, conn, stmt.name, args))
		}
	}
	if _, err := conns[0].Exec(ctx, fmt.Sprintf("analyze %s", pgx.Identifier{edgeTable}.Sanitize())); err != nil {
		t.Fatalf("analyze: %v", err)
	}
	for i, conn := range conns {
		mode := planSafeExecMode(conn.Conn().Config())
		plan := explainText(t, ctx, conn, "explain (costs off) "+sql, append([]any{mode}, args...)...)
		if strings.Contains(plan, "Seq Scan on "+edgeTable) || !indexLookupByTriple(plan) {
			t.Errorf("connection %d: in exec mode %v the read-back statement's plan on the grown partition does not look its triples up in an index:\n%s", i, mode, plan)
		}
	}
}

// The two hydration statements that look rows up by id: hydrateNodes' and
// hydrateEdgePropsBatch's.
const (
	hydrateNodeStatementPrefix      = "SELECT id, kind_ids, properties FROM node WHERE graph_id = $1 AND id = ANY($2)"
	hydrateEdgePropsStatementPrefix = "SELECT id, properties FROM edge WHERE graph_id = $1 AND id = ANY($2)"
)

// TestServedHydrationNeverRunsAGenericPlanCachedOnASmallTable is
// TestReadBackEdgeBatchNeverRunsAGenericPlanCachedOnASmallTable for the
// statements a served answer completes itself with: the same edge-batch
// statement (hydrateEdgeBatch), and the node and edge-property lookups by
// id. They run on the serving path's own small, long-lived pool
// (serveReadPool), so a generic plan they settle on while the graph is
// small would be kept as it grows, exactly as read-back's was.
//
// It runs twice: on the serving path's own pool, and on BloodHound's pool,
// which the serving path falls back to when its own pool cannot be created.
func TestServedHydrationNeverRunsAGenericPlanCachedOnASmallTable(t *testing.T) {
	t.Run("serving pool", func(t *testing.T) { runServedHydrationPlanCollapse(t, false) })
	t.Run("fallback to the main pool", func(t *testing.T) { runServedHydrationPlanCollapse(t, true) })
}

func runServedHydrationPlanCollapse(t *testing.T, mainPoolFallback bool) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	if mainPoolFallback {
		original := newServeReadPool
		t.Cleanup(func() { newServeReadPool = original })
		newServeReadPool = func(context.Context, *pgxpool.Config) (*pgxpool.Pool, error) {
			return nil, errors.New("injected: the serving path's pool cannot be created")
		}
	}

	nodeKind := graph.StringKind("PlanCacheNode")
	edgeKind := graph.StringKind("PlanCacheEdge")
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{nodeKind, edgeKind}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	graphModel, ok := pgDriver.DefaultGraph()
	if !ok {
		t.Fatal("no default graph")
	}
	graphID := graphModel.ID
	nodeTable, edgeTable := graphModel.Partitions.Node.Name, graphModel.Partitions.Edge.Name

	// Partitions PostgreSQL has no statistics for, as on a fresh install
	// (see runReadBackPlanCollapse).
	if _, err := pool.Exec(ctx, fmt.Sprintf("truncate %s, %s", pgx.Identifier{edgeTable}.Sanitize(), pgx.Identifier{nodeTable}.Sanitize())); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	for _, table := range []string{edgeTable, nodeTable} {
		if _, err := pool.Exec(ctx, fmt.Sprintf("alter table %s set (autovacuum_enabled = false)", pgx.Identifier{table}.Sanitize())); err != nil {
			t.Fatalf("disable autovacuum: %v", err)
		}
		t.Cleanup(func() {
			_, _ = pool.Exec(context.Background(), fmt.Sprintf("alter table %s reset (autovacuum_enabled)", pgx.Identifier{table}.Sanitize()))
		})
	}

	var edgeKindID int16
	if err := pool.QueryRow(ctx, "select id from kind where name = $1", edgeKind.String()).Scan(&edgeKindID); err != nil {
		t.Fatalf("edge kind id: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	defer eng.CloseServeReadPool()
	defer stopEngineAndCloseWritePool(eng)

	// The connections served reads complete their answers on: the serving
	// path's own pool, or the main pool it falls back to.
	db := eng.servePool()
	servePool := db.pool
	lookup := linkedEdgeTripleLookup(t, ctx, mainPoolDB(pool), pgDriver)
	if (servePool == pool) != mainPoolFallback {
		t.Fatalf("hydration runs on the main pool = %v, want %v", servePool == pool, mainPoolFallback)
	}
	// No connection left from the setup, so every statement inspected
	// below was prepared by this test's hydrations.
	servePool.Reset()

	// Warm the statements on the empty partitions: full batches of keys
	// nothing holds, hydrated more often than PostgreSQL's five custom plans
	// before it considers the generic one. Every row is missing, which
	// hydration reports as an error once the statement has run.
	const absentBase = 1 << 40
	absentKeys := make([]edgeKey, edgeBatchSize)
	absentIDs := make([]uint64, edgeBatchSize)
	for i := range absentKeys {
		absentKeys[i] = edgeKey{start: absentBase + uint64(i), end: absentBase + uint64(i) + 1, kind: edgeKindID}
		absentIDs[i] = absentBase + uint64(i)
	}
	for i := 0; i < 8; i++ {
		if _, err := hydrateNodes(ctx, db, graphID, absentIDs); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("warm-up node hydration %d: %v, want a not-found error", i, err)
		}
		if _, err := hydrateEdges(ctx, db, lookup, graphID, absentKeys); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("warm-up edge hydration %d: %v, want a not-found error", i, err)
		}
		if _, err := hydrateEdgePropsByID(ctx, db, graphID, absentIDs); err == nil || !strings.Contains(err.Error(), "vanished") {
			t.Fatalf("warm-up edge-property hydration %d: %v, want a vanished error", i, err)
		}
	}

	// The partitions grow, as they do through an ingest.
	const nodes, fanout = 20_000, 10
	if _, err := pool.Exec(ctx, `insert into node (graph_id, kind_ids, properties)
		select $1, array[(select id from kind where name = $2)]::int2[], jsonb_build_object('objectid', 'plan-cache-' || g)
		from generate_series(1, $3::int) g`, graphID, nodeKind.String(), nodes); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	var lo int64
	if err := pool.QueryRow(ctx, "select min(id) from node where graph_id = $1", graphID).Scan(&lo); err != nil {
		t.Fatalf("lowest node id: %v", err)
	}
	if _, err := pool.Exec(ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, $2::bigint + g / $5::int, $2::bigint + ((g % $5::int) * 7919 + g / $5::int + 1) % $4::int, $3, '{}'::jsonb
		from generate_series(0, $4::int * $5::int - 1) g
		on conflict do nothing`, graphID, lo, edgeKindID, nodes, fanout); err != nil {
		t.Fatalf("seed edges: %v", err)
	}
	// And the node partition grows well past the nodes the edges join, so
	// that once it is analyzed an index lookup is the only reasonable plan
	// for a batch of node ids on every PostgreSQL. The batch below names
	// about 550 nodes, and PostgreSQL 16 charges each element of an `id =
	// ANY(...)` list an index descent of its own: on 20,000 nodes that priced
	// the probes above reading the partition whole, and the fresh plan this
	// test expects to look rows up in an index read them all instead. The
	// probes' cost is bounded by the index and table pages they can touch,
	// while the scan's grows with every row, so at twenty times the size the
	// scan costs a few times what the probes do.
	const fillerNodes = 400_000
	if _, err := pool.Exec(ctx, `insert into node (graph_id, kind_ids, properties)
		select $1, array[(select id from kind where name = $2)]::int2[], jsonb_build_object('objectid', 'plan-cache-filler-' || g)
		from generate_series(1, $3::int) g`, graphID, nodeKind.String(), fillerNodes); err != nil {
		t.Fatalf("seed filler nodes: %v", err)
	}

	// Hydrate a batch of each that the partitions now hold.
	var (
		keys     []edgeKey
		edgeIDs  []uint64
		nodeIDs  []uint64
		seenNode = map[uint64]bool{}
	)
	rows, err := pool.Query(ctx, "select id, start_id, end_id from edge where graph_id = $1 order by id limit $2", graphID, edgeBatchSize)
	if err != nil {
		t.Fatalf("pick present edges: %v", err)
	}
	for rows.Next() {
		var id, start, end int64
		if err := rows.Scan(&id, &start, &end); err != nil {
			t.Fatalf("scan edge: %v", err)
		}
		keys = append(keys, edgeKey{start: uint64(start), end: uint64(end), kind: edgeKindID})
		edgeIDs = append(edgeIDs, uint64(id))
		for _, n := range []uint64{uint64(start), uint64(end)} {
			if !seenNode[n] {
				seenNode[n] = true
				nodeIDs = append(nodeIDs, n)
			}
		}
	}
	rows.Close()
	if len(keys) != edgeBatchSize {
		t.Fatalf("picked %d present edges, want %d", len(keys), edgeBatchSize)
	}
	if got, err := hydrateNodes(ctx, db, graphID, nodeIDs); err != nil || len(got) != len(nodeIDs) {
		t.Fatalf("node hydration after the load: %d rows, %v; want %d", len(got), err, len(nodeIDs))
	}
	if got, err := hydrateEdges(ctx, db, lookup, graphID, keys); err != nil || len(got) != len(keys) {
		t.Fatalf("edge hydration after the load: %d rows, %v; want %d", len(got), err, len(keys))
	}
	if got, err := hydrateEdgePropsByID(ctx, db, graphID, edgeIDs); err != nil || len(got) != len(edgeIDs) {
		t.Fatalf("edge-property hydration after the load: %d rows, %v; want %d", len(got), err, len(edgeIDs))
	}

	// Every connection the hydrations ran on: a hydration statement
	// prepared under a name is the hazard itself, and the plan each
	// statement gets there now has to look its rows up in an index.
	conns := servePool.AcquireAllIdle(ctx)
	defer func() {
		for _, conn := range conns {
			conn.Release()
		}
	}()
	if len(conns) == 0 {
		t.Fatal("the serving pool holds no idle connection")
	}
	toInt64s := func(ids []uint64) []int64 {
		out := make([]int64, len(ids))
		for i, id := range ids {
			out[i] = int64(id)
		}
		return out
	}
	edgeSQL, edgeArgs := edgeTripleSQL(lookup, true), edgeTripleArgs(lookup, graphID, keys)
	statements := []struct {
		name, prefix, sql, table string
		args                     []any
		indexed                  func(plan string) bool
	}{
		{"edge batch", edgeTripleStatementPrefix, edgeSQL, edgeTable, edgeArgs, indexLookupByTriple},
		{"nodes by id", hydrateNodeStatementPrefix, hydrateNodeStatementPrefix, nodeTable, []any{graphID, toInt64s(nodeIDs)}, indexLookupByID},
		{"edge properties by id", hydrateEdgePropsStatementPrefix, hydrateEdgePropsStatementPrefix, edgeTable, []any{graphID, toInt64s(edgeIDs)}, indexLookupByID},
	}
	for i, conn := range conns {
		for _, st := range statements {
			for _, stmt := range namedStatements(t, ctx, conn, st.prefix) {
				t.Errorf("connection %d: %s statement %s is prepared under a name and has run %d generic plan(s) (and %d custom)", i, st.name, stmt.name, stmt.genericPlans, stmt.customPlans)
			}
		}
	}
	for _, table := range []string{edgeTable, nodeTable} {
		if _, err := conns[0].Exec(ctx, fmt.Sprintf("analyze %s", pgx.Identifier{table}.Sanitize())); err != nil {
			t.Fatalf("analyze: %v", err)
		}
	}
	for i, conn := range conns {
		mode := planSafeExecMode(conn.Conn().Config())
		for _, st := range statements {
			plan := explainText(t, ctx, conn, "explain (costs off) "+st.sql, append([]any{mode}, st.args...)...)
			if strings.Contains(plan, "Seq Scan on "+st.table) || !st.indexed(plan) {
				t.Errorf("connection %d: in exec mode %v the %s statement's plan on the grown partition does not look its rows up in an index:\n%s", i, mode, st.name, plan)
			}
		}
	}
}

// indexLookupByID reports whether plan has an index condition on a row's
// id.
func indexLookupByID(plan string) bool {
	for _, line := range strings.Split(plan, "\n") {
		if strings.Contains(line, "Index Cond:") && strings.Contains(line, "id = ANY") {
			return true
		}
	}
	return false
}

// indexLookupByTriple reports whether plan has an index condition on an
// edge's start_id, which the unique key, the index the triple statement
// bounds its probes by (edgeTripleSQL), leads with.
func indexLookupByTriple(plan string) bool {
	for _, line := range strings.Split(plan, "\n") {
		if strings.Contains(line, "Index Cond:") && strings.Contains(line, "start_id =") {
			return true
		}
	}
	return false
}

// preparedStatementPlans is one row of pg_prepared_statements.
type preparedStatementPlans struct {
	name                      string
	genericPlans, customPlans int64
}

// namedStatements lists the statements on conn whose text starts with
// prefix and that were prepared under a name: the statements PostgreSQL can
// settle on a generic plan for, whether or not it has yet. When it does
// depends on how the generic plan's cost compares with the custom plans',
// which other graphs' partitions in the same database change (a generic plan
// scans them all), so a test database that other tests have filled can keep
// a named statement on custom plans that a fresh install's would not.
func namedStatements(t *testing.T, ctx context.Context, conn *pgxpool.Conn, prefix string) []preparedStatementPlans {
	t.Helper()
	rows, err := conn.Query(ctx, `select name, generic_plans, custom_plans from pg_prepared_statements
		where starts_with(statement, $1)`, pgx.QueryExecModeSimpleProtocol, prefix)
	if err != nil {
		t.Fatalf("read pg_prepared_statements: %v", err)
	}
	defer rows.Close()
	var out []preparedStatementPlans
	for rows.Next() {
		var s preparedStatementPlans
		if err := rows.Scan(&s.name, &s.genericPlans, &s.customPlans); err != nil {
			t.Fatalf("scan pg_prepared_statements: %v", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("pg_prepared_statements rows: %v", err)
	}
	return out
}

// explainPrepared is EXPLAIN ANALYZE EXECUTE of the prepared statement name
// with args written out as literals: the plan the statement's cached plan
// source picks for them, generic or custom, with the rows it really read.
func explainPrepared(t *testing.T, ctx context.Context, conn *pgxpool.Conn, name string, args []any) string {
	t.Helper()
	literals := make([]string, len(args))
	for i, arg := range args {
		literals[i] = sqlLiteral(arg)
	}
	return explainText(t, ctx, conn, fmt.Sprintf("explain (analyze, costs off, timing off, summary off) execute %s(%s)",
		pgx.Identifier{name}.Sanitize(), strings.Join(literals, ", ")), pgx.QueryExecModeSimpleProtocol)
}

// sqlLiteral writes arg the way EXECUTE takes it: a scalar as itself, and
// the edge triple statement's arrays as array literals.
func sqlLiteral(arg any) string {
	join := func(n int, at func(int) any) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprint(at(i))
		}
		return "'{" + strings.Join(parts, ",") + "}'"
	}
	switch v := arg.(type) {
	case []int64:
		return join(len(v), func(i int) any { return v[i] })
	case []int16:
		return join(len(v), func(i int) any { return v[i] })
	}
	return fmt.Sprint(arg)
}

func explainText(t *testing.T, ctx context.Context, conn *pgxpool.Conn, sql string, args ...any) string {
	t.Helper()
	rows, err := conn.Query(ctx, sql, args...)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan explain: %v", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("explain rows: %v", err)
	}
	return strings.Join(lines, "\n")
}
