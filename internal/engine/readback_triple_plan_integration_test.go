// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// The shape of the graph every case below loads: a low-degree background,
// then two hubs of the kind an ingest builds. Node ids are made up (the edge
// table has no foreign key to node) and start far above any real id.
const (
	tripleNodeBase   = int64(1) << 40
	tripleBackground = 150_000
	tripleHubDegree  = 75_000
	tripleKindCount  = 15

	// tripleFanInHub is the end of tripleHubDegree edges of the first kind,
	// each from a node of its own: every user MemberOf Domain Users.
	tripleFanInHub = tripleNodeBase + 900_000
	// tripleFanOutHub is the start of tripleHubDegree edges of the second
	// kind, to even-numbered nodes only, so an odd one between two of them
	// is an absent triple in the middle of the hub's run: an OU that
	// Contains its objects.
	tripleFanOutHub = tripleNodeBase + 900_001

	// Per probe, the unique key reads its own descent and at most two
	// entries. Reading a hub's run, as the (end_id, kind_id) index does for
	// the fan-in batch, costs hundreds of blocks a probe at this size.
	maxBlocksPerProbe = 8
	// jitAboveCost is PostgreSQL's default jit_above_cost: a plan estimated
	// above it is compiled first, which a batch must never pay for.
	jitAboveCost = 100_000
)

// TestEdgeTripleLookupBoundsEveryProbeByTheUniqueKey is the ingest's slow
// read-back, reproduced: on statistics that lag the table, PostgreSQL
// probed each triple of a batch of edges into a hub through the (end_id,
// kind_id) index and read the hub's every existing edge once per triple --
// 2.6 s a 500-triple batch on 100,000 Domain Users members, the ingest's
// dominant statement. The estimate it chose on comes from the average
// degree (a probe's value is unknown when the join is planned), so no
// statistics, stale or fresh, show it the hub: the index was a cost tie.
//
// It loads that shape -- a background, ANALYZE, then a fan-in hub and a
// fan-out hub the statistics never saw -- and asks for the plan the
// statement the engine sends gets for batches into, out of and around both
// hubs: every probe must be one bounded descent of the unique key, whatever
// the statistics (lagging, fresh, or none at all). It runs on the dawgs
// schema this build links, and on the two unique-key layouts dawgs has
// shipped, each built in a schema of its own so that every build checks
// both: (start_id, kind_id, end_id, graph_id) since v0.8.1, and v0.8.0's
// (start_id, end_id, kind_id, graph_id) beside its start-led index.
func TestEdgeTripleLookupBoundsEveryProbeByTheUniqueKey(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	kinds := make(graph.Kinds, tripleKindCount)
	for i := range kinds {
		kinds[i] = graph.StringKind(fmt.Sprintf("TriplePlanKind%02d", i))
	}
	kindIDs, err := pgDriver.AssertKinds(ctx, kinds)
	if err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	graphModel, ok := pgDriver.DefaultGraph()
	if !ok {
		t.Fatal("no default graph")
	}

	t.Run("linked dawgs schema", func(t *testing.T) {
		partition := graphModel.Partitions.Edge.Name
		fx := tripleFixture{
			db: mainPoolDB(pool), admin: pool, graphID: graphModel.ID, kinds: kindIDs,
			schema: "public", relation: partition,
		}
		if _, err := pool.Exec(ctx, "truncate "+fx.qualified()); err != nil {
			t.Fatalf("truncate: %v", err)
		}
		if _, err := pool.Exec(ctx, fmt.Sprintf("alter table %s set (autovacuum_enabled = false)", fx.qualified())); err != nil {
			t.Fatalf("disable autovacuum: %v", err)
		}
		t.Cleanup(func() {
			_, _ = pool.Exec(context.Background(), fmt.Sprintf("alter table %s reset (autovacuum_enabled)", fx.qualified()))
			_, _ = pool.Exec(context.Background(), "truncate "+fx.qualified())
		})
		fx.runStaleThenFresh(t, ctx)
	})

	for _, layout := range tripleScratchLayouts {
		t.Run(layout.name, func(t *testing.T) {
			fx, create := newTripleScratch(t, ctx, dsn, pool, layout, graphModel.ID, kindIDs)

			t.Run("never analysed", func(t *testing.T) {
				create(t)
				fx.loadBackground(t, ctx)
				fx.loadHubs(t, ctx)
				fx.checkAllBatches(t, ctx)
			})
			create(t)
			fx.runStaleThenFresh(t, ctx)
		})
	}
}

// tripleScratchLayout is one unique-key layout dawgs has shipped, with the
// indexes it declared beside it, built as a table named edge in a schema of
// its own (newTripleScratch).
type tripleScratchLayout struct {
	name, schema, ddl string
	want              edgeKeyLayout
}

// tripleScratchLayouts are both: (start_id, kind_id, end_id, graph_id) since
// dawgs v0.8.1, and v0.8.0's (start_id, end_id, kind_id, graph_id) beside
// its start-led index.
var tripleScratchLayouts = []tripleScratchLayout{
	{"dawgs v0.8.1+ layout", "bt_rbtriple_v081", `
			create table %[1]s.edge (
			  id bigserial not null, graph_id integer not null, start_id bigint not null, end_id bigint not null,
			  kind_id smallint not null, properties jsonb not null,
			  primary key (id, graph_id),
			  constraint edge_start_id_kind_id_end_id_graph_id_key unique (start_id, kind_id, end_id, graph_id) include (id)
			) with (autovacuum_enabled = false);
			create index edge_inbound_traversal_index on %[1]s.edge using btree (end_id, kind_id) include (id, start_id);
			create index edge_kind_index on %[1]s.edge using btree (kind_id);`, layoutV081},
	{"dawgs v0.8.0 layout", "bt_rbtriple_v080", `
			create table %[1]s.edge (
			  id bigserial not null, graph_id integer not null, start_id bigint not null, end_id bigint not null,
			  kind_id smallint not null, properties jsonb not null,
			  primary key (id, graph_id),
			  unique (start_id, end_id, kind_id, graph_id)
			) with (autovacuum_enabled = false);
			create index edge_start_id_kind_id_id_end_id_index on %[1]s.edge using btree (start_id, kind_id) include (id, end_id);
			create index edge_end_id_kind_id_id_start_id_index on %[1]s.edge using btree (end_id, kind_id) include (id, start_id);
			create index edge_kind_id_id_start_id_end_id_index on %[1]s.edge using btree (kind_id) include (id, start_id, end_id);`, layoutV080},
}

// newTripleScratch returns a fixture for layout -- a table named edge in a
// schema of its own, found first on the search_path of a pool of its own, so
// that the engine's unqualified statements read it exactly as they read
// dawgs' table -- and the function that (re)creates that table empty. The
// schema is dropped when the test ends.
func newTripleScratch(t *testing.T, ctx context.Context, dsn string, admin *pgxpool.Pool, layout tripleScratchLayout, graphID int32, kinds []int16) (tripleFixture, func(t *testing.T)) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = layout.schema + ", public"
	scratch, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("scratch pool: %v", err)
	}
	t.Cleanup(scratch.Close)
	schema := pgx.Identifier{layout.schema}.Sanitize()
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), fmt.Sprintf("drop schema if exists %s cascade", schema))
	})
	fx := tripleFixture{
		db: planSafeDB{pool: scratch, mode: planSafeExecMode(cfg.ConnConfig)}, admin: admin,
		graphID: graphID, kinds: kinds, schema: layout.schema, relation: "edge", wantLayout: layout.want,
	}
	create := func(t *testing.T) {
		t.Helper()
		if _, err := admin.Exec(ctx, fmt.Sprintf("drop schema if exists %[1]s cascade; create schema %[1]s;", schema)+fmt.Sprintf(layout.ddl, schema)); err != nil {
			t.Fatalf("create %s: %v", layout.schema, err)
		}
	}
	return fx, create
}

// tripleFixture is one edge table the test loads and plans against: db
// reads it through the engine's unqualified statements, admin (BloodHound's
// pool) runs the DDL and ANALYZE, and schema.relation is the table a plan
// scans -- the graph's partition, or a scratch schema's edge. wantLayout is
// the unique key a scratch table's DDL declares (zero for dawgs' own).
type tripleFixture struct {
	db               planSafeDB
	admin            *pgxpool.Pool
	graphID          int32
	kinds            []int16
	schema, relation string
	wantLayout       edgeKeyLayout
}

func (fx tripleFixture) qualified() string {
	return pgx.Identifier{fx.schema, fx.relation}.Sanitize()
}

func (fx tripleFixture) memberOf() int16 { return fx.kinds[0] }
func (fx tripleFixture) contains() int16 { return fx.kinds[1] }

// runStaleThenFresh loads the background, analyzes it, adds both hubs
// without analyzing again -- the statistics a running upload plans on -- and
// checks every batch; then analyzes and checks them again.
func (fx tripleFixture) runStaleThenFresh(t *testing.T, ctx context.Context) {
	t.Helper()
	fx.loadBackground(t, ctx)
	fx.analyze(t, ctx)
	fx.loadHubs(t, ctx)
	t.Run("statistics behind both hubs", func(t *testing.T) {
		fx.assertStale(t, ctx)
		fx.checkAllBatches(t, ctx)
	})
	fx.analyze(t, ctx)
	t.Run("fresh statistics", func(t *testing.T) {
		fx.checkAllBatches(t, ctx)
	})
}

// loadBackground inserts tripleBackground edges of every kind in turn, from
// 7,500 starts (20 edges each, in no particular physical order) to an end of
// their own: a degree low enough that the planner's average per (end, kind)
// is about one edge.
func (fx tripleFixture) loadBackground(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := fx.db.pool.Exec(ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, $2::bigint + (g::bigint * 7919) % 7500, $2::bigint + 1000000 + g, ($3::int2[])[1 + g % $4::int], '{}'::jsonb
		from generate_series(0, $5::int - 1) g`, fx.graphID, tripleNodeBase, fx.kinds, tripleKindCount, tripleBackground); err != nil {
		t.Fatalf("load background: %v", err)
	}
}

// loadHubs inserts the fan-in hub's and the fan-out hub's edges.
func (fx tripleFixture) loadHubs(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := fx.db.pool.Exec(ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, $2::bigint + 2000000 + g, $3::bigint, $4::int2, '{}'::jsonb from generate_series(0, $5::int - 1) g`,
		fx.graphID, tripleNodeBase, tripleFanInHub, fx.memberOf(), tripleHubDegree); err != nil {
		t.Fatalf("load fan-in hub: %v", err)
	}
	if _, err := fx.db.pool.Exec(ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
		select $1, $3::bigint, $2::bigint + 3000000 + 2 * g, $4::int2, '{}'::jsonb from generate_series(0, $5::int - 1) g`,
		fx.graphID, tripleNodeBase, tripleFanOutHub, fx.contains(), tripleHubDegree); err != nil {
		t.Fatalf("load fan-out hub: %v", err)
	}
}

func (fx tripleFixture) analyze(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := fx.admin.Exec(ctx, "analyze "+fx.qualified()); err != nil {
		t.Fatalf("analyze: %v", err)
	}
}

// assertStale checks the fixture is what it claims: the planner's row count
// is the background's, start_id's distinct count is stored as a number
// (so it does not grow with the table), and neither hub is a most common
// value of the column it is a hub of.
func (fx tripleFixture) assertStale(t *testing.T, ctx context.Context) {
	t.Helper()
	var reltuples float64
	var rows int64
	if err := fx.admin.QueryRow(ctx, "select c.reltuples, (select count(*) from "+fx.qualified()+") from pg_class c where c.oid = $1::regclass",
		fx.qualified()).Scan(&reltuples, &rows); err != nil {
		t.Fatalf("read reltuples: %v", err)
	}
	if reltuples > tripleBackground*1.1 || rows != tripleBackground+2*tripleHubDegree {
		t.Fatalf("reltuples %.0f with %d rows; want the background's %d analyzed and both hubs added since", reltuples, rows, tripleBackground)
	}
	stat := func(column string) (nDistinct float64, mcv []int64) {
		var text *string
		if err := fx.admin.QueryRow(ctx, "select n_distinct, most_common_vals::text from pg_stats where schemaname = $1 and tablename = $2 and attname = $3",
			fx.schema, fx.relation, column).Scan(&nDistinct, &text); err != nil {
			t.Fatalf("read pg_stats for %s: %v", column, err)
		}
		if text != nil {
			for _, v := range strings.Split(strings.Trim(*text, "{}"), ",") {
				var n int64
				if _, err := fmt.Sscan(v, &n); err != nil {
					t.Fatalf("parse most common value %q of %s: %v", v, column, err)
				}
				mcv = append(mcv, n)
			}
		}
		return nDistinct, mcv
	}
	if nd, mcv := stat("start_id"); nd <= 0 || slices.Contains(mcv, tripleFanOutHub) {
		t.Fatalf("start_id: n_distinct %v, most common values %v; want a positive count without the fan-out hub", nd, mcv)
	}
	if _, mcv := stat("end_id"); slices.Contains(mcv, tripleFanInHub) {
		t.Fatalf("end_id: most common values %v hold the fan-in hub", mcv)
	}
}

// batches are the read-backs checked: 500 edges into the fan-in hub, 500
// out of the fan-out hub, a mix of background edges (one in four asked for
// with a kind its edge does not have, so absent), edges of both hubs and
// absent triples next to both (a start the fan-in hub never had, an end in
// the middle of the fan-out hub's run), and a single edge into the fan-in
// hub.
func (fx tripleFixture) batches() map[string][]edgeKey {
	b := tripleNodeBase
	fanIn := make([]edgeKey, 0, edgeBatchSize)
	fanOut := make([]edgeKey, 0, edgeBatchSize)
	for i := 0; i < edgeBatchSize; i++ {
		fanIn = append(fanIn, edgeKey{start: uint64(b + 2_000_000 + tripleHubDegree - 1 - int64(i)), end: uint64(tripleFanInHub), kind: fx.memberOf()})
		fanOut = append(fanOut, edgeKey{start: uint64(tripleFanOutHub), end: uint64(b + 3_000_000 + 2*int64(i)*149), kind: fx.contains()})
	}
	var mixed []edgeKey
	for i := int64(0); i < 200; i++ {
		g := i * 701
		kind := g % tripleKindCount
		if i%4 == 3 {
			kind = (kind + 1) % tripleKindCount
		}
		mixed = append(mixed, edgeKey{start: uint64(b + (g*7919)%7500), end: uint64(b + 1_000_000 + g), kind: fx.kinds[kind]})
	}
	mixed = append(mixed, fanIn[:100]...)
	mixed = append(mixed, fanOut[:100]...)
	for i := int64(0); i < 50; i++ {
		mixed = append(mixed,
			edgeKey{start: uint64(b + 2_000_000 + tripleHubDegree + i), end: uint64(tripleFanInHub), kind: fx.memberOf()},
			edgeKey{start: uint64(tripleFanOutHub), end: uint64(b + 3_000_000 + 2*i*1000 + 1), kind: fx.contains()},
		)
	}
	return map[string][]edgeKey{
		"fan-in": fanIn, "fan-out": fanOut, "mixed": mixed[:edgeBatchSize],
		"single": {{start: uint64(b + 2_000_000), end: uint64(tripleFanInHub), kind: fx.memberOf()}},
	}
}

// checkAllBatches checks, for every batch, the plans of read-back's and
// hydration's statements (checkPlan) and the rows both functions return
// (checkRows); then a read-back of 1,201 triples, more than two batches'
// worth, whose rows must all come back (completeness across batch
// boundaries, not the split itself, which nothing here observes); and logs
// the plan the replaced statement gets for the fan-in batch, for the record
// (a cost tie, so not asserted).
func (fx tripleFixture) checkAllBatches(t *testing.T, ctx context.Context) {
	t.Helper()
	lookup := fx.lookup(t, ctx)
	unique := fx.uniqueIndexes(t, ctx)
	batches := fx.batches()
	for _, name := range []string{"fan-in", "fan-out", "mixed", "single"} {
		batch := batches[name]
		t.Run(name, func(t *testing.T) {
			args := edgeTripleArgs(lookup, fx.graphID, batch)
			fx.checkPlan(t, ctx, fx.db, unique, edgeTripleSQL(lookup, false), args, len(batch), true)
			fx.checkPlan(t, ctx, fx.db, unique, edgeTripleSQL(lookup, true), args, len(batch), true)
			fx.checkRows(t, ctx, lookup, batch, name == "mixed")
		})
	}
	t.Run("1,201 triples", func(t *testing.T) {
		keys := slices.Concat(batches["fan-in"], batches["fan-out"], batches["mixed"][:200], batches["mixed"][400:401])
		if len(keys) != 2*edgeBatchSize+201 {
			t.Fatalf("%d keys, want %d", len(keys), 2*edgeBatchSize+201)
		}
		fx.checkRows(t, ctx, lookup, keys, false)
	})

	sql, args := legacyEdgeBatchQuery(fx.graphID, batches["fan-in"])
	var lines []string
	rows, err := fx.db.Query(ctx, "explain "+sql, args...)
	if err == nil {
		lines, err = pgx.CollectRows(rows, pgx.RowTo[string])
	}
	if err != nil {
		t.Fatalf("explain the replaced statement: %v", err)
	}
	t.Logf("layout %v; the replaced statement's plan for the fan-in batch:\n%s", lookup.layout, strings.Join(lines, "\n"))
}

// layout is the unique-key layout the engine reads for the fixture's table:
// the one its DDL declares for a scratch layout, and a usable one for the
// linked schema, whichever dawgs version declared it.
func (fx tripleFixture) layout(t *testing.T, ctx context.Context) edgeKeyLayout {
	t.Helper()
	layout := detectedEdgeKeyLayout(t, ctx, fx.db)
	if fx.wantLayout != (edgeKeyLayout{}) && layout != fx.wantLayout {
		t.Fatalf("detected layout %v, want %v", layout, fx.wantLayout)
	}
	return layout
}

// lookup is how the engine looks the fixture's edges up (edgeTripleSQL): its
// layout, and the table holding exactly the graph's edges -- the graph's
// partition for dawgs' schema, a scratch layout's whole table -- read
// directly, as the engine reads the default graph's partition.
func (fx tripleFixture) lookup(t *testing.T, ctx context.Context) edgeTripleLookup {
	t.Helper()
	return edgeTripleLookup{layout: fx.layout(t, ctx), partition: fx.relation}
}

// checkRows requires read-back's lookup to return exactly the edges an
// independent query finds for keys (every edge of each key's start, matched
// by triple), whether it reads the graph's partition or, as when its name is
// not known, `edge` by graph_id; and hydration's to return the same edges for
// the keys that exist; withLegacy also requires the replaced statement to
// agree.
func (fx tripleFixture) checkRows(t *testing.T, ctx context.Context, lookup edgeTripleLookup, keys []edgeKey, withLegacy bool) {
	t.Helper()
	want := fx.oracle(t, ctx, keys)
	if !lookup.readsPartition() {
		t.Fatalf("lookup %+v reads no partition", lookup)
	}
	byGraph, err := readBackEdgesByTriple(ctx, fx.db, fx.graphID, edgeTripleLookup{layout: lookup.layout}, keys)
	if err != nil {
		t.Fatalf("readBackEdgesByTriple without the partition: %v", err)
	}
	byGraphIDs := make(map[edgeKey]uint64, len(byGraph))
	for key, es := range byGraph {
		byGraphIDs[key] = es.id
	}
	if !maps.Equal(byGraphIDs, want) {
		t.Errorf("read-back without the partition found %d edges, the oracle %d", len(byGraphIDs), len(want))
	}
	got, err := readBackEdgesByTriple(ctx, fx.db, fx.graphID, lookup, keys)
	if err != nil {
		t.Fatalf("readBackEdgesByTriple: %v", err)
	}
	gotIDs := make(map[edgeKey]uint64, len(got))
	for key, es := range got {
		if es.start != key.start || es.end != key.end || es.kindID != key.kind {
			t.Errorf("read-back row %+v filed under %+v", es, key)
		}
		gotIDs[key] = es.id
	}
	if !maps.Equal(gotIDs, want) {
		t.Errorf("read-back found %d edges, the oracle %d:\n got %v\nwant %v", len(gotIDs), len(want), gotIDs, want)
	}

	present := make([]edgeKey, 0, len(want))
	for _, key := range keys {
		if _, ok := want[key]; ok {
			present = append(present, key)
		}
	}
	hydrated, err := hydrateEdges(ctx, fx.db, lookup, fx.graphID, present)
	if err != nil {
		t.Fatalf("hydrateEdges: %v", err)
	}
	for _, key := range present {
		if row, ok := hydrated[key]; !ok || row.id != want[key] || row.properties == nil {
			t.Errorf("hydration of %+v: %+v (found %v), want id %d with its properties", key, row, ok, want[key])
		}
	}

	if withLegacy {
		sql, args := legacyEdgeBatchQuery(fx.graphID, keys)
		rows, err := fx.db.Query(ctx, sql, args...)
		if err != nil {
			t.Fatalf("replaced statement: %v", err)
		}
		legacy := map[edgeKey]uint64{}
		for rows.Next() {
			var id, start, end int64
			var kind int16
			var properties map[string]any
			if err := rows.Scan(&id, &start, &end, &kind, &properties); err != nil {
				t.Fatalf("scan replaced statement: %v", err)
			}
			legacy[edgeKey{start: uint64(start), end: uint64(end), kind: kind}] = uint64(id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("replaced statement rows: %v", err)
		}
		if !maps.Equal(gotIDs, legacy) {
			t.Errorf("read-back found %d edges, the replaced statement %d", len(gotIDs), len(legacy))
		}
	}
}

// oracle finds the edges of keys without asking for triples at all: every
// edge of every start named, matched against keys here.
func (fx tripleFixture) oracle(t *testing.T, ctx context.Context, keys []edgeKey) map[edgeKey]uint64 {
	t.Helper()
	wanted := make(map[edgeKey]bool, len(keys))
	var starts []int64
	for _, key := range keys {
		wanted[key] = true
		starts = append(starts, int64(key.start))
	}
	rows, err := fx.db.Query(ctx, "select id, start_id, end_id, kind_id from edge where graph_id = $1 and start_id = any($2)", fx.graphID, starts)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	defer rows.Close()
	out := map[edgeKey]uint64{}
	for rows.Next() {
		var id, start, end int64
		var kind int16
		if err := rows.Scan(&id, &start, &end, &kind); err != nil {
			t.Fatalf("scan oracle: %v", err)
		}
		if key := (edgeKey{start: uint64(start), end: uint64(end), kind: kind}); wanted[key] {
			out[key] = uint64(id)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("oracle rows: %v", err)
	}
	return out
}

// linkedEdgeTripleLookup is how the engine looks the default graph's edges up
// by triple on db: the layout it reads (detectedEdgeKeyLayout) and the
// graph's partition, for a test that calls the lookups directly.
func linkedEdgeTripleLookup(t *testing.T, ctx context.Context, db planSafeDB, pgDriver *pg.Driver) edgeTripleLookup {
	t.Helper()
	graphModel, ok := pgDriver.DefaultGraph()
	if !ok {
		t.Fatal("no default graph")
	}
	return edgeTripleLookup{layout: detectedEdgeKeyLayout(t, ctx, db), partition: graphModel.Partitions.Edge.Name}
}

// detectedEdgeKeyLayout is the unique-key layout the engine reads for db's
// edge table (detectEdgeKeyLayout), for a test that calls the lookups by
// triple directly. Every dawgs schema has a usable one, so anything else
// fails the test.
func detectedEdgeKeyLayout(t *testing.T, ctx context.Context, db planSafeDB) edgeKeyLayout {
	t.Helper()
	layout, found, err := detectEdgeKeyLayout(ctx, db)
	if err != nil || !found || !layout.known() {
		t.Fatalf("detect the edge table's unique key: layout %v, found %v, %v", layout, found, err)
	}
	return layout
}

// assertEngineEdgeKeyLayout checks the engine's own lookups by triple
// against the layout cache they read through (Engine.edgeKeyLayout):
// before them (want false) the engine has read no layout; after them (want
// true) it holds a usable one. A call site that passed the zero layout
// instead of asking would leave the cache empty, and send the three-equality
// form that probes hubs, with every row still correct -- the regression no
// result check can see.
func assertEngineEdgeKeyLayout(t *testing.T, eng *Engine, want bool) {
	t.Helper()
	layout := eng.edgeKeys.layout.Load()
	switch {
	case !want && layout != nil:
		t.Fatalf("the engine read the edge key layout %v before any lookup by triple", *layout)
	case want && layout == nil:
		t.Fatal("the engine looked edges up by triple without reading the edge table's unique-key layout")
	case want && !layout.known():
		t.Fatalf("the engine read the edge key layout %v, want a usable one", *layout)
	}
}

// sqlCapture is a pgx tracer that keeps the text of every statement sent on
// the connections it is configured on.
type sqlCapture struct {
	mu   sync.Mutex
	sqls []string
}

func (c *sqlCapture) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sqls = append(c.sqls, data.SQL)
	return ctx
}

func (c *sqlCapture) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// statements returns every captured statement that starts with prefix.
func (c *sqlCapture) statements(prefix string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, sql := range c.sqls {
		if strings.HasPrefix(sql, prefix) {
			out = append(out, sql)
		}
	}
	return out
}

// tracedPool opens a pool the way dawgs does whose connections report every
// statement to the returned capture -- and so do the write path's and the
// serving path's own pools an engine built on it derives from its
// configuration (writePathPool, serveReadPool), which carry its tracer.
func tracedPool(t *testing.T, dsn string) (*pgxpool.Pool, *sqlCapture) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	capture := &sqlCapture{}
	cfg.ConnConfig.Tracer = capture
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("traced pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool, capture
}

// assertTripleStatementsReadPartition requires the engine to have sent at
// least one edge lookup by triple, and every one it sent to read partition
// directly: what the engine's own call sites built, not what a test builds.
func assertTripleStatementsReadPartition(t *testing.T, capture *sqlCapture, partition string) {
	t.Helper()
	sent := capture.statements(edgeTripleStatementPrefix)
	if len(sent) == 0 {
		t.Fatal("the engine sent no edge lookup by triple")
	}
	want := " FROM " + pgx.Identifier{partition}.Sanitize() + " p WHERE "
	for _, sql := range sent {
		if !strings.Contains(sql, want) {
			t.Errorf("the engine looked edges up with\n%s\nwant it to read the partition %s", sql, partition)
		}
	}
}

// legacyEdgeBatchQuery is the statement edgeTripleSQL replaced, kept here
// to show the plan it gets and to check the replacement returns its rows:
// (start_id, end_id, kind_id) IN (VALUES ...), three equalities a triple.
func legacyEdgeBatchQuery(graphID int32, batch []edgeKey) (string, []any) {
	var sql strings.Builder
	sql.WriteString("SELECT id, start_id, end_id, kind_id, properties FROM edge WHERE graph_id = $1 AND (start_id, end_id, kind_id) IN (VALUES ")
	args := make([]any, 0, 1+len(batch)*3)
	args = append(args, graphID)
	for i, key := range batch {
		if i > 0 {
			sql.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&sql, "($%d::bigint, $%d::bigint, $%d::smallint)", n+1, n+2, n+3)
		args = append(args, int64(key.start), int64(key.end), key.kind)
	}
	sql.WriteString(")")
	return sql.String(), args
}

// uniqueIndexes names the unique indexes of the table plans scan, other
// than its primary key: the index every probe must use.
func (fx tripleFixture) uniqueIndexes(t *testing.T, ctx context.Context) []string {
	t.Helper()
	rows, err := fx.admin.Query(ctx, `select c.relname from pg_index i join pg_class c on c.oid = i.indexrelid
		where i.indrelid = $1::regclass and i.indisunique and not i.indisprimary`, fx.qualified())
	if err != nil {
		t.Fatalf("list unique indexes: %v", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(names) == 0 {
		t.Fatalf("unique indexes of %s: %v, %v", fx.qualified(), names, err)
	}
	return names
}

// queryRower is what an EXPLAIN runs through: the engine's own pool
// (planSafeDB), or one transaction of it with planner settings of its own
// (modeTx).
type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// modeTx is a transaction whose statements go out in mode, the exec mode the
// engine sends its own in (planSafeExecMode), as planSafeDB's do.
type modeTx struct {
	tx   pgx.Tx
	mode pgx.QueryExecMode
}

func (m modeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return m.tx.QueryRow(ctx, sql, append([]any{m.mode}, args...)...)
}

// explainPlan runs EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) of sql on q and
// returns its one document: the plan, its timings and any JIT section.
func explainPlan(t *testing.T, ctx context.Context, q queryRower, sql string, args []any) map[string]any {
	t.Helper()
	var raw []byte
	if err := q.QueryRow(ctx, "explain (analyze, buffers, format json) "+sql, args...).Scan(&raw); err != nil {
		t.Fatalf("explain: %v", err)
	}
	var out []map[string]any
	if err := json.Unmarshal(raw, &out); err != nil || len(out) != 1 {
		t.Fatalf("decode explain: %v (%d documents)", err, len(out))
	}
	return out[0]
}

// edgeScans returns every node of plan that reads relation.
func edgeScans(plan map[string]any, relation string) []map[string]any {
	var scans []map[string]any
	var walk func(node map[string]any)
	walk = func(node map[string]any) {
		if node["Relation Name"] == relation {
			scans = append(scans, node)
		}
		children, _ := node["Plans"].([]any)
		for _, child := range children {
			if c, ok := child.(map[string]any); ok {
				walk(c)
			}
		}
	}
	walk(plan)
	return scans
}

// checkPlan runs EXPLAIN (ANALYZE, BUFFERS) of sql through q -- in the exec
// mode the engine sends it in, so planned for these very arguments -- and
// requires the one scan of the edge table to be an index scan (or a bitmap
// scan of one index) of a unique index whose condition names all three
// triple columns, run once for each of the batch's probes triples, that
// filters out nothing and reads at most maxBlocksPerProbe blocks a probe
// (one descent a probe on PostgreSQL 18, which counts them), in a plan cheap
// enough that PostgreSQL never compiles it -- unless !costed, for a plan
// whose estimate a disabled plan node distorts (PostgreSQL before 18 prices
// one at ten billion more).
func (fx tripleFixture) checkPlan(t *testing.T, ctx context.Context, q queryRower, unique []string, sql string, args []any, probes int, costed bool) {
	t.Helper()
	out := explainPlan(t, ctx, q, sql, args)
	plan, _ := out["Plan"].(map[string]any)
	report := func(format string, a ...any) {
		t.Helper()
		indented, _ := json.MarshalIndent(plan, "", "  ")
		t.Errorf(format+"\nplan:\n%s", append(a, indented)...)
	}

	if _, ok := out["JIT"]; ok && costed {
		report("the plan was JIT-compiled")
	}
	if cost, _ := plan["Total Cost"].(float64); cost >= jitAboveCost && costed {
		report("estimated cost %.0f, want below jit_above_cost %d", cost, jitAboveCost)
	}

	scans := edgeScans(plan, fx.relation)
	if len(scans) != 1 {
		report("%d scans of %s, want one", len(scans), fx.relation)
		return
	}
	scan := scans[0]
	number := func(key string) float64 { v, _ := scan[key].(float64); return v }
	nodeType, _ := scan["Node Type"].(string)
	// The node naming the index: the scan itself, or the one bitmap index
	// scan under a bitmap heap scan (which PostgreSQL may prefer for a
	// single probe, and which then reads exactly the same entries).
	indexNode, indexed := scan, nodeType == "Index Scan" || nodeType == "Index Only Scan"
	if nodeType == "Bitmap Heap Scan" {
		children, _ := scan["Plans"].([]any)
		if len(children) == 1 {
			if child, ok := children[0].(map[string]any); ok && child["Node Type"] == "Bitmap Index Scan" {
				indexNode, indexed = child, true
			}
		}
		if removed := number("Rows Removed by Index Recheck"); removed != 0 {
			report("%.0f rows removed by the recheck, want 0", removed)
		}
	}
	if !indexed {
		report("the edge table is read by a %s, want an index scan", nodeType)
		return
	}
	index, _ := indexNode["Index Name"].(string)
	cond, _ := indexNode["Index Cond"].(string)
	if !slices.Contains(unique, index) {
		report("probes use %s, want the unique key (one of %v)", index, unique)
	}
	for _, column := range []string{"start_id", "kind_id", "end_id"} {
		if !strings.Contains(cond, column) {
			report("the index condition %q does not bound %s", cond, column)
		}
	}
	if removed := number("Rows Removed by Filter"); removed != 0 {
		report("%.0f rows removed by the filter, want 0", removed)
	}
	loops := number("Actual Loops")
	if loops != float64(probes) {
		report("the edge table is scanned %.0f times for %d triples, want one probe a triple", loops, probes)
	}
	if blocks := number("Shared Hit Blocks") + number("Shared Read Blocks"); loops == 0 || blocks/loops > maxBlocksPerProbe {
		report("%.0f blocks over %.0f probes, want at most %d a probe", blocks, loops, maxBlocksPerProbe)
	}
	if searches, ok := indexNode["Index Searches"].(float64); ok && searches > loops {
		report("%.0f index searches over %.0f probes, want one a probe", searches, loops)
	}
	cost, _ := plan["Total Cost"].(float64)
	ms, _ := out["Execution Time"].(float64)
	t.Logf("%s of %s: %.0f probes, %.1f blocks and %.2f rows a probe, plan cost %.0f, %.2f ms",
		nodeType, index, loops, (number("Shared Hit Blocks")+number("Shared Read Blocks"))/max(loops, 1), number("Actual Rows"), cost, ms)
}

// TestEdgeTripleLookupProbesEveryTripleOnItsOwn covers the join method the
// 1M-node ingest's lookup by triple lost. Written as a plain join, the
// lookup let PostgreSQL join the batch to the edge table by other means than
// probing it triple by triple: by merging the two on (start_id, kind_id),
// the order the unique key already returns rows in, or by hashing one of
// them. Either way only the equalities join the rows, the one-value range on
// end_id is left as a filter of the join, and a batch that repeats one
// (start_id, kind_id) pair compares every triple with every edge of that
// pair. On the ingest that was a merge join removing 24,999,000 rows for one
// fan-out batch while edges were being loaded (1.8 s, no timeout), and
// parallel merge joins removing 7.98 million rows a worker for batches of the
// analysis phase on about 1.8 million edges (0.8 s), where two read-backs a
// run passed their two-minute bound.
//
// What it reproduces: the fan-out batch's merge join -- one node's 49,999
// edges of one kind, 500 triples, 24,999,000 rows removed -- on PostgreSQL
// 16, 17 and 18; and, for a batch of 420 triples out of two nodes on 1.7
// million edges in the analysis phase's proportions, a hash join on
// PostgreSQL 18 (87,780 rows removed, about 0.25 s), not the benchmark's
// parallel merge join; 16 and 17 probe that one. Both shapes are loaded into
// both unique-key layouts. The statement the engine sends must probe once a
// triple, through the unique key, whatever PostgreSQL would rather do, and
// still does with nested loops disabled, where the plain join of the same
// predicates must stop probing; the plain join's own plan is logged, with a
// loud canary where it no longer reproduces the ingest's.
func TestEdgeTripleLookupProbesEveryTripleOnItsOwn(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)

	kinds := make(graph.Kinds, 16)
	for i := range kinds {
		kinds[i] = graph.StringKind(fmt.Sprintf("TripleShapeKind%02d", i))
	}
	kindIDs, err := pgDriver.AssertKinds(ctx, kinds)
	if err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	graphModel, ok := pgDriver.DefaultGraph()
	if !ok {
		t.Fatal("no default graph")
	}
	var serverVersion int
	if err := pool.QueryRow(ctx, "select current_setting('server_version_num')::int").Scan(&serverVersion); err != nil {
		t.Fatalf("server version: %v", err)
	}

	for _, layout := range tripleScratchLayouts {
		t.Run(layout.name, func(t *testing.T) {
			fx, create := newTripleScratch(t, ctx, dsn, pool, layout, graphModel.ID, kindIDs)

			t.Run("one start, 500 ends: an early ingest's fan-out", func(t *testing.T) {
				// About a minute into an ingest, freshly analyzed: every edge so
				// far is one node's, of one kind.
				const edges = 49_999
				create(t)
				fx.exec(t, ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
					select $1, $2::bigint, $2::bigint + 1000000 + g, $3::int2, '{}'::jsonb from generate_series(0, $4::int - 1) g`,
					fx.graphID, tripleNodeBase, fx.kinds[0], edges)
				fx.analyze(t, ctx)
				batch := make([]edgeKey, 0, edgeBatchSize)
				for g := int64(edges - edgeBatchSize); g < edges; g++ {
					batch = append(batch, edgeKey{start: uint64(tripleNodeBase), end: uint64(tripleNodeBase + 1_000_000 + g), kind: fx.kinds[0]})
				}
				// The plain join merges here on every PostgreSQL: with one start
				// and one kind in the statistics it estimates each probe at a
				// ninth of the table.
				fx.checkShape(t, ctx, batch, true)
			})

			t.Run("two starts, 420 ends: post-processing on a grown table", func(t *testing.T) {
				// 1.7 million edges in the statistics' proportions the analysis
				// phase planned on: about 81,000 starts, 35,000 ends, 16 kinds;
				// then the batch, two starts' edges of one kind.
				create(t)
				fx.exec(t, ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
					select $1, $2::bigint + g / 21, $2::bigint + 5000000 + (g::bigint * 7919) % 35000, ($3::int2[])[1 + g % 16], '{}'::jsonb
					from generate_series(0, 1699999) g on conflict do nothing`, fx.graphID, tripleNodeBase, fx.kinds)
				batch := make([]edgeKey, 0, 420)
				for g := int64(0); g < 420; g++ {
					batch = append(batch, edgeKey{start: uint64(tripleNodeBase + 9_000_000 + g%2), end: uint64(tripleNodeBase + 5_000_000 + (g*83)%35_000), kind: fx.kinds[7]})
				}
				fx.exec(t, ctx, `insert into edge (graph_id, start_id, end_id, kind_id, properties)
					select $1, unnest($2::int8[]), unnest($3::int8[]), unnest($4::int2[]), '{}'::jsonb`, plainJoinTripleArgs(fx.graphID, batch)...)
				fx.analyze(t, ctx)
				// The plain join stops probing here on PostgreSQL 18, which
				// prices a probe that also binds graph_id, after the range on
				// end_id, as a skip over end_id's values; 16 and 17 probe.
				fx.checkShape(t, ctx, batch, serverVersion >= 180000)
			})
		})
	}
}

// checkShape requires the engine's statement to probe once a triple
// through the unique key (checkPlan) and to return the edges an independent
// query finds (checkRows); logs the plan the plain join of the same
// predicates gets, loudly when plainJoins (for the layout whose statement it
// was, dawgs v0.8.1+'s) and it no longer joins the batch some other way --
// a canary on the fixture, not a failure, since the engine does not send
// that statement; and runs both again with nested loops disabled, where the
// plain join must stop probing and the engine's statement, which has no
// other plan, must not.
func (fx tripleFixture) checkShape(t *testing.T, ctx context.Context, batch []edgeKey, plainJoins bool) {
	t.Helper()
	lookup := fx.lookup(t, ctx)
	unique := fx.uniqueIndexes(t, ctx)
	sql, args := edgeTripleSQL(lookup, false), edgeTripleArgs(lookup, fx.graphID, batch)
	fx.checkPlan(t, ctx, fx.db, unique, sql, args, len(batch), true)
	fx.checkRows(t, ctx, lookup, batch, false)

	plainSQL, plainArgs := plainJoinTripleSQL(lookup.layout), plainJoinTripleArgs(fx.graphID, batch)
	scans, join := fx.plainJoinScans(t, ctx, fx.db, plainSQL, plainArgs)
	t.Logf("the plain join: %s, the edge table scanned %.0f times for %d triples", join, scans, len(batch))
	if plainJoins && fx.wantLayout == layoutV081 && scans == float64(len(batch)) {
		// Not a failure: the engine no longer sends this statement, and
		// which plan PostgreSQL gives it is the fixture's business, which a
		// release of PostgreSQL may change without a line of ours changing.
		t.Logf("FIXTURE CANARY: the plain join no longer merges or hashes on this server (%s); this case no longer reproduces the ingest's plan", join)
	}

	t.Run("with nested loops disabled", func(t *testing.T) {
		tx, err := fx.db.pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(ctx, "set local enable_nestloop = off"); err != nil {
			t.Fatalf("disable nested loops: %v", err)
		}
		q := modeTx{tx: tx, mode: fx.db.mode}
		fx.checkPlan(t, ctx, q, unique, sql, args, len(batch), false)
		scans, join := fx.plainJoinScans(t, ctx, q, plainSQL, plainArgs)
		t.Logf("the plain join with nested loops disabled: %s, the edge table scanned %.0f times for %d triples", join, scans, len(batch))
		if scans == float64(len(batch)) {
			t.Errorf("with nested loops disabled the plain join still probed once a triple (%s), want it to merge or hash", join)
		}
	})
}

// plainJoinScans returns how many times the plain join's plan scanned the
// edge table, and a description of the plan: its top join node, the rows that
// join's filter removed (in every worker) and the execution time.
func (fx tripleFixture) plainJoinScans(t *testing.T, ctx context.Context, q queryRower, sql string, args []any) (float64, string) {
	t.Helper()
	out := explainPlan(t, ctx, q, sql, args)
	plan, _ := out["Plan"].(map[string]any)
	var join string
	var removed float64
	var find func(node map[string]any)
	find = func(node map[string]any) {
		if nodeType, _ := node["Node Type"].(string); join == "" && strings.Contains(nodeType, "Join") || join == "" && nodeType == "Nested Loop" {
			join = nodeType
			perWorker, _ := node["Rows Removed by Join Filter"].(float64)
			loops, _ := node["Actual Loops"].(float64)
			removed = perWorker * max(loops, 1)
		}
		children, _ := node["Plans"].([]any)
		for _, child := range children {
			if c, ok := child.(map[string]any); ok {
				find(c)
			}
		}
	}
	find(plan)
	var loops float64
	for _, scan := range edgeScans(plan, fx.relation) {
		v, _ := scan["Actual Loops"].(float64)
		loops += v
	}
	ms, _ := out["Execution Time"].(float64)
	return loops, fmt.Sprintf("%s, %.0f rows removed by its join filter, %.2f ms", join, removed, ms)
}

// exec runs sql on the fixture's own pool.
func (fx tripleFixture) exec(t *testing.T, ctx context.Context, sql string, args ...any) {
	t.Helper()
	if _, err := fx.db.pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec: %v", err)
	}
}

// plainJoinTripleSQL is layout's lookup predicates written as a plain join
// of the batch to `edge` -- dawgs v0.8.1+'s statement before the probe moved
// into a LATERAL subquery -- for the plans it gets.
func plainJoinTripleSQL(layout edgeKeyLayout) string {
	first, second, last := layout[0].name(), layout[1].name(), layout[2].name()
	cond := fmt.Sprintf("e.%[1]s = v.%[1]s AND e.%[2]s = v.%[2]s AND e.%[3]s >= v.%[3]s AND e.%[3]s <= v.%[3]s", first, second, last)
	if layout[2] == edgeKindColumn {
		cond = fmt.Sprintf("e.%[1]s = v.%[1]s AND (e.%[2]s, e.%[3]s) >= (v.%[2]s, v.%[3]s) AND (e.%[2]s, e.%[3]s) <= (v.%[2]s, v.%[3]s)", first, second, last)
	}
	return "SELECT e.id, e.start_id, e.end_id, e.kind_id FROM unnest($2::int8[], $3::int8[], $4::int2[]) AS v(start_id, end_id, kind_id) JOIN edge e ON e.graph_id = $1 AND " + cond
}

// plainJoinTripleArgs is plainJoinTripleSQL's arguments: the graph id, then
// the batch's starts, ends and kinds.
func plainJoinTripleArgs(graphID int32, batch []edgeKey) []any {
	starts := make([]int64, len(batch))
	ends := make([]int64, len(batch))
	kinds := make([]int16, len(batch))
	for i, key := range batch {
		starts[i], ends[i], kinds[i] = int64(key.start), int64(key.end), key.kind
	}
	return []any{graphID, starts, ends, kinds}
}
