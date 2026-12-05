// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// kindsAddedSinceSave are kinds BloodHound v9.10's startup SQL inserts
// straight into PostgreSQL's kind table. No graph write is involved, so the
// watermark does not move, and a snapshot file a v9.9 image saved is still
// adopted after the upgrade -- with a kind table that lacks them.
var kindsAddedSinceSave = []string{"ADCSESC16", "CoerceAndRelayNTLMToADCSRPC"}

// fileKindMergeProbe is a kind the saved file names. The clash sub-tests
// rename it, move it to another id, or delete it in PostgreSQL behind the
// file's back.
const fileKindMergeProbe = "FileKindMergeProbe"

// fileKindMergeFixture is a graph seeded through the plain pg driver, saved
// to a snapshot file by an engine that then stopped.
type fileKindMergeFixture struct {
	dsn  string
	pg   *pg.Driver
	pool *pgxpool.Pool
	dir  string
	// ids holds the seeded nodes' ids by name: user, group1, group2.
	ids map[string]graph.ID
	// probeID is fileKindMergeProbe's id in the saved file.
	probeID snapshot.KindID
}

// saveFileKindMergeFixture seeds a small Base/Group membership graph, has an
// engine rebuild and save it, and stops that engine. It deletes this test's
// kinds first, so a previous run's rows cannot already name them, and again
// once the test ends.
func saveFileKindMergeFixture(t *testing.T, ctx context.Context) fileKindMergeFixture {
	t.Helper()

	dsn := graphtest.PGAvailable(t)
	owned := append([]string{fileKindMergeProbe, fileKindMergeProbe + "Renamed"}, kindsAddedSinceSave...)
	deleteKinds(t, ctx, dsn, owned)

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)
	t.Cleanup(func() {
		graphtest.WipeGraph(t, pgDriver)
		deleteKinds(t, ctx, dsn, owned)
	})

	base, group, user := graph.StringKind("Base"), graph.StringKind("Group"), graph.StringKind("User")
	memberOf := graph.StringKind("MemberOf")
	ids := map[string]graph.ID{}
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		u, err := tx.CreateNode(graph.NewProperties().
			Set("name", "user").Set("objectid", "S-1-5-21-1-1001").Set("logons", 5).Set("ratio", 1.5), base, user)
		if err != nil {
			return err
		}
		g1, err := tx.CreateNode(graph.NewProperties().
			Set("name", "group1").Set("objectid", "S-1-5-21-1-512").Set("members", 2), base, group)
		if err != nil {
			return err
		}
		g2, err := tx.CreateNode(graph.NewProperties().
			Set("name", "group2").Set("objectid", "S-1-5-21-1-519").Set("members", 1), base, group)
		if err != nil {
			return err
		}
		ids["user"], ids["group1"], ids["group2"] = u.ID, g1.ID, g2.ID
		if _, err := tx.CreateRelationshipByIDs(u.ID, g1.ID, memberOf, graph.NewProperties().Set("isacl", false).Set("weight", 3)); err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(g1.ID, g2.ID, memberOf, graph.NewProperties().Set("isacl", false).Set("weight", 1.25))
		return err
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
	if _, err := pgDriver.AssertKinds(ctx, graph.Kinds{graph.StringKind(fileKindMergeProbe)}); err != nil {
		t.Fatalf("assert %s: %v", fileKindMergeProbe, err)
	}

	dir := t.TempDir()
	engA := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), SnapshotDir: dir, Log: testEngineLogger()})
	resetWatermarkTable(t, ctx, engA)
	if err := engA.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	if err := engA.SaveSnapshot(ctx); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	stopEngineAndCloseWritePool(engA)

	// The file holds the probe and none of the kinds the sub-tests add.
	saved, _, err := snapshot.ReadSnapshotFile(snapshotFilePathFor(t, pgDriver, dir))
	if err != nil {
		t.Fatalf("read the saved file: %v", err)
	}
	probeID, ok := saved.Kinds.ID(fileKindMergeProbe)
	if !ok {
		t.Fatalf("the saved file does not name %s; the clash sub-tests would be vacuous", fileKindMergeProbe)
	}
	for _, name := range kindsAddedSinceSave {
		if _, ok := saved.Kinds.ID(name); ok {
			t.Fatalf("the saved file already names %s; the merge sub-test would be vacuous", name)
		}
	}

	return fileKindMergeFixture{dsn: dsn, pg: pgDriver, pool: pool, dir: dir, ids: ids, probeID: probeID}
}

// insertKindsAddedSinceSave inserts kindsAddedSinceSave the way BloodHound's
// startup SQL does -- plain inserts, no graph write -- and returns their ids.
func insertKindsAddedSinceSave(t *testing.T, ctx context.Context, f fileKindMergeFixture) map[string]snapshot.KindID {
	t.Helper()

	if _, err := f.pool.Exec(ctx, "INSERT INTO kind (name) VALUES ($1), ($2) ON CONFLICT (name) DO NOTHING",
		kindsAddedSinceSave[0], kindsAddedSinceSave[1]); err != nil {
		t.Fatalf("insert kinds: %v", err)
	}
	return kindIDsByName(t, ctx, f.pool, kindsAddedSinceSave)
}

// requireKindsUncached fails the test if driver's kind cache holds any of
// ids. The engines here run over the fixture's driver, opened before the
// added kinds existed: while its cache still lacks them, every name the
// engine gave them came from its View, since kindNamesByID's fallback --
// MapKindIDs, and under dawgs v1.0 RefreshKinds -- loads what it finds into
// that cache.
func requireKindsUncached(t *testing.T, driver *pg.Driver, ids map[string]snapshot.KindID, when string) {
	t.Helper()

	cached := driver.GetKindIDsByKind()
	for name, id := range ids {
		if _, hit := cached[int16(id)]; hit {
			t.Fatalf("%s, the engine's driver caches %s (id %d): the View did not name it on its own", when, name, id)
		}
	}
}

// kindMergeEdge is one edge writeKindMergeEdges creates.
type kindMergeEdge struct {
	start, end graph.ID
	kind       string
}

// writeKindMergeEdges commits edges in one write through writer and hands
// the write to eng the way the BloodTrail driver does (bump, write, Apply;
// seedFileBootSnapshot's doc explains why this package rebuilds that wiring
// from engine primitives). Against a serving View, Apply reads the edges
// back into a delta segment; before one is adopted, the armed boot gap
// buffer records the write for the file boot to replay. writer is a driver
// other than the engine's own, so the write leaves the engine driver's kind
// cache as it was.
func writeKindMergeEdges(t *testing.T, ctx context.Context, eng *Engine, writer *pg.Driver, edges []kindMergeEdge) []graph.ID {
	t.Helper()

	counter, err := eng.BumpWatermark(ctx)
	if err != nil {
		t.Fatalf("BumpWatermark: %v", err)
	}
	var ids []graph.ID
	if err := writer.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i, e := range edges {
			edge, err := tx.CreateRelationshipByIDs(e.start, e.end, graph.StringKind(e.kind), graph.NewProperties().Set("isacl", true).Set("weight", 7+i))
			if err != nil {
				return err
			}
			ids = append(ids, edge.ID)
		}
		return nil
	}); err != nil {
		t.Fatalf("write edges: %v", err)
	}

	scope := NewWriteScope()
	scope.SetWatermark(counter)
	for _, id := range ids {
		scope.Changes().RecordEdgeID(id)
	}
	eng.Apply(ctx, scope)
	return ids
}

// requireServedRelKinds asks eng for the kinds of every relationship leaving
// start -- a builder fetch that names no kind, so every kind name in its
// answer comes from kindNamesByID -- and requires it served exactly once,
// equal to PostgreSQL's answer, and naming wantKind.
func requireServedRelKinds(t *testing.T, ctx context.Context, eng *Engine, logs *lockedBuffer, oracle *pg.Driver, start graph.ID, wantKind string) {
	t.Helper()

	const marker = "bloodtrail: builder engine served"
	before := strings.Count(logs.String(), marker)
	var got []string
	cursor, ok := eng.TryRelFetchKinds(ctx, recognize.RelSpec{StartIDs: []graph.ID{start}})
	if ok {
		got = drainRelationshipKinds(t, cursor)
	}
	if delta := strings.Count(logs.String(), marker) - before; !ok || delta != 1 {
		t.Fatalf("TryRelFetchKinds served %v (marker delta %d), want served once\n%s", ok, delta, logs.String())
	}

	var want []string
	if err := oracle.ReadTransaction(ctx, func(tx graph.Transaction) error {
		return tx.Relationships().Filter(query.Equals(query.StartID(), start)).FetchKinds(func(cursor graph.Cursor[graph.RelationshipKindsResult]) error {
			want = drainRelationshipKinds(t, cursor)
			return nil
		})
	}); err != nil {
		t.Fatalf("oracle FetchKinds: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("relationship kinds differ\n engine: %v\n oracle: %v", got, want)
	}
	named := false
	for _, row := range got {
		named = named || strings.HasSuffix(row, " "+wantKind)
	}
	if !named {
		t.Fatalf("no relationship leaving %d is named %s: %v", start, wantKind, got)
	}
}

// kindIDsByName reads names' ids from PostgreSQL's kind table, failing the
// test if any is missing.
func kindIDsByName(t *testing.T, ctx context.Context, pool *pgxpool.Pool, names []string) map[string]snapshot.KindID {
	t.Helper()

	rows, err := pool.Query(ctx, "SELECT id, name FROM kind WHERE name = ANY($1::text[])", names)
	if err != nil {
		t.Fatalf("read kind ids: %v", err)
	}
	defer rows.Close()
	ids := make(map[string]snapshot.KindID, len(names))
	for rows.Next() {
		var (
			id   snapshot.KindID
			name string
		)
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatalf("scan kind id: %v", err)
		}
		ids[name] = id
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("kind id rows: %v", err)
	}
	for _, name := range names {
		if _, ok := ids[name]; !ok {
			t.Fatalf("PostgreSQL's kind table holds no %s", name)
		}
	}
	return ids
}

// kindMergeRows runs query through serve: an engine's TryCypher, or the plain
// pg driver. It returns whether the query was served, the result's keys, and
// its rows rendered with every value's Go type, sorted.
func kindMergeRows(t *testing.T, ctx context.Context, oracle *pg.Driver, query string, serve func(graph.Transaction) (graph.Result, bool)) (bool, []string, []string) {
	t.Helper()

	var (
		served  bool
		keys    []string
		rows    []string
		readErr error
	)
	if err := oracle.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result, ok := serve(tx)
		if !ok {
			return nil
		}
		served = true
		defer result.Close()
		for result.Next() {
			var cols []string
			for _, v := range result.Values() {
				cols = append(cols, renderKindMergeValue(result.Mapper(), v))
			}
			rows = append(rows, strings.Join(cols, " | "))
		}
		readErr = result.Error()
		// From the result, not from a row, so a zero-row answer's keys are
		// compared too.
		keys = append([]string{}, result.Keys()...)
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction: %v\nquery: %s", err, query)
	}
	if readErr != nil {
		t.Fatalf("result error: %v\nquery: %s", readErr, query)
	}
	sort.Strings(rows)
	return served, keys, rows
}

// renderKindMergeValue renders a path node by node and edge by edge, each
// with its id, kinds and properties, every property value with its Go type:
// the dialect decides those types, so two answers that agree here agree on
// the values a caller reads.
func renderKindMergeValue(mapper graph.ValueMapper, v any) string {
	var path graph.Path
	if !mapper.Map(v, &path) || len(path.Nodes) == 0 {
		return fmt.Sprintf("%T:%v", v, v)
	}
	var b strings.Builder
	for i, n := range path.Nodes {
		if i > 0 {
			e := path.Edges[i-1]
			fmt.Fprintf(&b, " -[%d %s %d->%d %s]-> ", e.ID, e.Kind, e.StartID, e.EndID, renderKindMergeProps(e.Properties))
		}
		fmt.Fprintf(&b, "(%d %v %s)", n.ID, n.Kinds.Strings(), renderKindMergeProps(n.Properties))
	}
	return b.String()
}

func renderKindMergeProps(props *graph.Properties) string {
	if props == nil {
		return "{}"
	}
	keys := make([]string, 0, len(props.Map))
	for key := range props.Map {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		value := props.Map[key]
		parts = append(parts, fmt.Sprintf("%s=%T(%v)", key, value, value))
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// compareKindMergeQueries requires eng to serve every query in queries, with
// the answer PostgreSQL gives (through oracle, opened after the added kinds
// existed) and the answer a freshly rebuilt engine gives: keys, and rows
// with every value's Go type. A query marked true must have rows.
func compareKindMergeQueries(t *testing.T, ctx context.Context, eng *Engine, logs *lockedBuffer, oracle *pg.Driver, oraclePool *pgxpool.Pool, queries map[string]bool) {
	t.Helper()

	fresh := New(oracle, oraclePool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	defer stopEngineAndCloseWritePool(fresh)
	if err := fresh.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("fresh RebuildNow: %v", err)
	}

	for query, nonEmpty := range queries {
		adoptedServed, adoptedKeys, adopted := kindMergeRows(t, ctx, oracle, query, func(tx graph.Transaction) (graph.Result, bool) {
			return eng.TryCypher(ctx, tx, query, nil)
		})
		if !adoptedServed {
			t.Fatalf("the adopted engine declined %s\n%s", query, logs.String())
		}
		rebuiltServed, rebuiltKeys, rebuilt := kindMergeRows(t, ctx, oracle, query, func(tx graph.Transaction) (graph.Result, bool) {
			return fresh.TryCypher(ctx, tx, query, nil)
		})
		if !rebuiltServed {
			t.Fatalf("the freshly rebuilt engine declined %s", query)
		}
		_, wantKeys, want := kindMergeRows(t, ctx, oracle, query, func(tx graph.Transaction) (graph.Result, bool) {
			return tx.Query(query, map[string]any{}), true
		})

		if nonEmpty && len(want) == 0 {
			t.Fatalf("PostgreSQL answered %s with no rows; the comparison would be vacuous", query)
		}
		if !reflect.DeepEqual(adopted, want) || !reflect.DeepEqual(adoptedKeys, wantKeys) {
			t.Fatalf("the adopted engine's answer differs from PostgreSQL's for %s\nadopted keys %v rows:\n%s\nPostgreSQL keys %v rows:\n%s",
				query, adoptedKeys, strings.Join(adopted, "\n"), wantKeys, strings.Join(want, "\n"))
		}
		if !reflect.DeepEqual(adopted, rebuilt) || !reflect.DeepEqual(adoptedKeys, rebuiltKeys) {
			t.Fatalf("the adopted engine's answer differs from a fresh rebuild's for %s\nadopted keys %v rows:\n%s\nrebuilt keys %v rows:\n%s",
				query, adoptedKeys, strings.Join(adopted, "\n"), rebuiltKeys, strings.Join(rebuilt, "\n"))
		}
	}
}

// The queries the adopted engine must serve. The first is the shape the
// added kinds exist for; the second filters on the other added kind alone.
const (
	kindMergePathQuery  = `MATCH p=(:Base)-[:ADCSESC16|MemberOf*1..]->(:Group) RETURN p`
	kindMergeRelayQuery = `MATCH p=(:Base)-[:CoerceAndRelayNTLMToADCSRPC]->(:Group) RETURN p`
)

// TestFileAdoptionMergesKindsAddedSinceSave is an in-place upgrade with a
// snapshot file: a file saved before kinds were inserted straight into
// PostgreSQL's kind table is still adopted, and its View names those kinds
// with PostgreSQL's ids, so a query that filters on one is served -- with
// the values the running build's dialect gives, equal to PostgreSQL's and to
// a fresh rebuild's -- rather than declined, and a row of one of those kinds,
// written after the boot or replayed by it, is named from the View. A file
// whose kind ids disagree with PostgreSQL's kind table describes other rows,
// and is refused.
func TestFileAdoptionMergesKindsAddedSinceSave(t *testing.T) {
	ctx := context.Background()

	t.Run("adopts and serves the added kinds", func(t *testing.T) {
		f := saveFileKindMergeFixture(t, ctx)
		wantIDs := insertKindsAddedSinceSave(t, ctx, f)

		// Over the driver opened before the insert, whose kind cache lacks
		// the new kinds (requireKindsUncached says what that proves).
		engB, buf := newLogCapturingEngine(f.pg, f.pool, f.dir)
		engB.Start(ctx)
		defer stopEngineAndCloseWritePool(engB)

		waitForFresh(t, engB)
		waitForBootMarker(t, buf, "bloodtrail: snapshot file loaded")
		if got := engB.RebuildCount(); got != 0 {
			t.Fatalf("RebuildCount = %d, want 0: the file must be adopted, not rebuilt from PostgreSQL\n%s", got, buf.String())
		}
		if logged := buf.String(); strings.Contains(logged, "bloodtrail: snapshot file rejected") {
			t.Fatalf("the file was rejected:\n%s", logged)
		}
		requireKindsUncached(t, f.pg, wantIDs, "before any query")

		// The oracle, the fresh rebuilds and the writer all open after the
		// insert.
		oracle, oraclePool := graphtest.OpenPG(t, f.dsn)

		// No row carries an added kind yet.
		compareKindMergeQueries(t, ctx, engB, buf, oracle, oraclePool, map[string]bool{
			kindMergePathQuery:  true,
			kindMergeRelayQuery: false,
		})

		// A write after the boot adds an edge of each added kind.
		writeKindMergeEdges(t, ctx, engB, oracle, []kindMergeEdge{
			{f.ids["user"], f.ids["group2"], kindsAddedSinceSave[0]},
			{f.ids["group1"], f.ids["group2"], kindsAddedSinceSave[1]},
		})
		if view, _ := engB.Fresh(); view == nil || !view.Overlay() {
			t.Fatalf("the write after the boot did not land as a delta\n%s", buf.String())
		}
		requireServedRelKinds(t, ctx, engB, buf, oracle, f.ids["user"], kindsAddedSinceSave[0])
		requireServedRelKinds(t, ctx, engB, buf, oracle, f.ids["group1"], kindsAddedSinceSave[1])
		compareKindMergeQueries(t, ctx, engB, buf, oracle, oraclePool, map[string]bool{
			kindMergePathQuery:  true,
			kindMergeRelayQuery: true,
		})
		requireKindsUncached(t, f.pg, wantIDs, "after serving rows of the added kinds")

		view, serving := engB.Fresh()
		if !serving {
			t.Fatalf("engine B is not serving after adopting the file")
		}
		for name, want := range wantIDs {
			if got, ok := view.Kinds().ID(name); !ok || got != want {
				t.Fatalf("the adopted View's kind table: ID(%s) = (%d, %v), want (%d, true)", name, got, ok, want)
			}
			if got, ok := view.Kinds().Name(want); !ok || got != name {
				t.Fatalf("the adopted View's kind table: Name(%d) = (%q, %v), want (%q, true)", want, got, ok, name)
			}
		}

		// The shutdown save writes the merged table, and the file reads back
		// with it. The old file goes first, so a save that quietly did
		// nothing cannot pass for one that wrote.
		engB.Stop()
		path := snapshotFilePathFor(t, f.pg, f.dir)
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove the adopted file: %v", err)
		}
		if err := engB.SaveSnapshot(ctx); err != nil {
			t.Fatalf("SaveSnapshot after adoption: %v", err)
		}
		resaved, _, err := snapshot.ReadSnapshotFile(path)
		if err != nil {
			t.Fatalf("read the re-saved file: %v\n%s", err, buf.String())
		}
		for name, want := range wantIDs {
			if got, ok := resaved.Kinds.ID(name); !ok || got != want {
				t.Fatalf("the re-saved file's kind table: ID(%s) = (%d, %v), want (%d, true)", name, got, ok, want)
			}
		}
	})

	t.Run("replays a boot write of an added kind", func(t *testing.T) {
		f := saveFileKindMergeFixture(t, ctx)
		wantIDs := insertKindsAddedSinceSave(t, ctx, f)
		oracle, oraclePool := graphtest.OpenPG(t, f.dsn)

		// The file attempt runs synchronously, as in bootgap_integration_test.go,
		// so the write lands after the save and before the attempt, and the
		// attempt has to replay it.
		engB, buf := newLogCapturingEngine(f.pg, f.pool, f.dir)
		defer stopEngineAndCloseWritePool(engB)
		engB.captureStartState(ctx)
		engB.bootGap.activate()
		writeKindMergeEdges(t, ctx, engB, oracle, []kindMergeEdge{{f.ids["user"], f.ids["group2"], kindsAddedSinceSave[0]}})

		if !engB.tryLoadSnapshotFile(ctx) {
			t.Fatalf("tryLoadSnapshotFile did not adopt the file:\n%s", buf.String())
		}
		logged := buf.String()
		if got := engB.RebuildCount(); got != 0 {
			t.Fatalf("RebuildCount = %d, want 0\n%s", got, logged)
		}
		if !strings.Contains(logged, "bloodtrail: snapshot file loaded") || !strings.Contains(logged, "replayed_writes=1") {
			t.Fatalf("the boot did not adopt the file with one replayed write:\n%s", logged)
		}
		if strings.Contains(logged, "bloodtrail: snapshot file rejected") {
			t.Fatalf("the file was rejected:\n%s", logged)
		}

		requireServedRelKinds(t, ctx, engB, buf, oracle, f.ids["user"], kindsAddedSinceSave[0])
		compareKindMergeQueries(t, ctx, engB, buf, oracle, oraclePool, map[string]bool{
			kindMergePathQuery:  true,
			kindMergeRelayQuery: false,
		})
		requireKindsUncached(t, f.pg, wantIDs, "after serving the replayed edge")
	})

	// Each case changes the probe kind in PostgreSQL after the save, then
	// boots from the file. The file's kind ids no longer describe
	// PostgreSQL's rows, so the boot must refuse it, rebuild, and serve
	// PostgreSQL's kind table.
	const (
		clash   = "kind table disagrees with PostgreSQL's"
		missing = "the file names kinds PostgreSQL's kind table no longer holds"
	)
	for _, tc := range []struct {
		name   string
		change string
		// wantReason is the rejection's reason.
		wantReason string
		// wantLogged is more the rejection must say.
		wantLogged []string
		// wantName is what the rebuilt View names the probe's old id; ""
		// for no name at all.
		wantName string
	}{
		{"id clash refuses the file", "UPDATE kind SET name = '" + fileKindMergeProbe + "Renamed' WHERE name = '" + fileKindMergeProbe + "'", clash,
			[]string{fileKindMergeProbe + `\"`, fileKindMergeProbe + `Renamed\"`}, fileKindMergeProbe + "Renamed"},
		{"name clash refuses the file", "UPDATE kind SET id = nextval(pg_get_serial_sequence('kind', 'id')) WHERE name = '" + fileKindMergeProbe + "'", clash,
			[]string{fileKindMergeProbe}, ""},
		{"deleted kind refuses the file", "DELETE FROM kind WHERE name = '" + fileKindMergeProbe + "'", missing,
			[]string{"missing_kinds=[" + fileKindMergeProbe + "]", "missing_count=1"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := saveFileKindMergeFixture(t, ctx)
			if _, err := f.pool.Exec(ctx, tc.change); err != nil {
				t.Fatalf("change the probe kind: %v", err)
			}

			engB, buf := newLogCapturingEngine(f.pg, f.pool, f.dir)
			engB.Start(ctx)
			defer stopEngineAndCloseWritePool(engB)

			waitForFresh(t, engB)
			waitForRebuildCounted(t, engB, "after booting from a file whose kind table disagrees with PostgreSQL's")

			logged := buf.String()
			if !strings.Contains(logged, "bloodtrail: snapshot file rejected") || !strings.Contains(logged, tc.wantReason) {
				t.Fatalf("the boot did not reject the file with reason %q:\n%s", tc.wantReason, logged)
			}
			for _, want := range tc.wantLogged {
				if !strings.Contains(logged, want) {
					t.Fatalf("the rejection does not say %q:\n%s", want, logged)
				}
			}
			if strings.Contains(logged, "bloodtrail: snapshot file loaded") {
				t.Fatalf("the boot adopted a file whose kind table disagrees with PostgreSQL's:\n%s", logged)
			}

			view, serving := engB.Fresh()
			if !serving {
				t.Fatalf("engine B is not serving after the rebuild")
			}
			got, ok := view.Kinds().Name(f.probeID)
			if tc.wantName == "" && ok {
				t.Fatalf("the rebuilt View still names kind id %d (%q), which PostgreSQL no longer holds", f.probeID, got)
			}
			if tc.wantName != "" && (!ok || got != tc.wantName) {
				t.Fatalf("the rebuilt View's Name(%d) = (%q, %v), want (%q, true)", f.probeID, got, ok, tc.wantName)
			}
		})
	}
}
