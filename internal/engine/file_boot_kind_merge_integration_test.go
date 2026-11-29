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

	return fileKindMergeFixture{dsn: dsn, pg: pgDriver, pool: pool, dir: dir, probeID: probeID}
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
			if keys == nil {
				keys = append([]string{}, result.Keys()...)
			}
			var cols []string
			for _, v := range result.Values() {
				cols = append(cols, renderKindMergeValue(result.Mapper(), v))
			}
			rows = append(rows, strings.Join(cols, " | "))
		}
		readErr = result.Error()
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

// TestFileAdoptionMergesKindsAddedSinceSave is an in-place upgrade with a
// snapshot file: a file saved before kinds were inserted straight into
// PostgreSQL's kind table is still adopted, and its View names those kinds
// with PostgreSQL's ids, so a query that filters on one is served -- with
// the values the running build's dialect gives, equal to PostgreSQL's and to
// a fresh rebuild's -- rather than declined. A file whose kind ids disagree
// with PostgreSQL's kind table describes other rows, and is refused.
func TestFileAdoptionMergesKindsAddedSinceSave(t *testing.T) {
	ctx := context.Background()

	t.Run("adopts and serves the added kinds", func(t *testing.T) {
		f := saveFileKindMergeFixture(t, ctx)

		// BloodHound's startup SQL: plain inserts, no graph write.
		if _, err := f.pool.Exec(ctx, "INSERT INTO kind (name) VALUES ($1), ($2) ON CONFLICT (name) DO NOTHING",
			kindsAddedSinceSave[0], kindsAddedSinceSave[1]); err != nil {
			t.Fatalf("insert kinds: %v", err)
		}
		wantIDs := kindIDsByName(t, ctx, f.pool, kindsAddedSinceSave)

		// Over the driver opened before the insert, whose kind cache lacks
		// the new kinds: the View has to name them on its own.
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

		// The oracle and the fresh rebuild both open after the insert.
		oracle, oraclePool := graphtest.OpenPG(t, f.dsn)
		engC := New(oracle, oraclePool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
		defer stopEngineAndCloseWritePool(engC)
		if err := engC.RebuildNow(ctx, "manual"); err != nil {
			t.Fatalf("fresh RebuildNow: %v", err)
		}

		for _, tc := range []struct {
			query    string
			nonEmpty bool
		}{
			{`MATCH p=(:Base)-[:ADCSESC16|MemberOf*1..]->(:Group) RETURN p`, true},
			{`MATCH p=(:Base)-[:CoerceAndRelayNTLMToADCSRPC]->(:Group) RETURN p`, false},
		} {
			adoptedServed, adoptedKeys, adopted := kindMergeRows(t, ctx, oracle, tc.query, func(tx graph.Transaction) (graph.Result, bool) {
				return engB.TryCypher(ctx, tx, tc.query, nil)
			})
			if !adoptedServed {
				t.Fatalf("the adopted engine declined %s\n%s", tc.query, buf.String())
			}
			rebuiltServed, rebuiltKeys, rebuilt := kindMergeRows(t, ctx, oracle, tc.query, func(tx graph.Transaction) (graph.Result, bool) {
				return engC.TryCypher(ctx, tx, tc.query, nil)
			})
			if !rebuiltServed {
				t.Fatalf("the freshly rebuilt engine declined %s", tc.query)
			}
			_, wantKeys, want := kindMergeRows(t, ctx, oracle, tc.query, func(tx graph.Transaction) (graph.Result, bool) {
				return tx.Query(tc.query, map[string]any{}), true
			})

			if tc.nonEmpty && len(want) == 0 {
				t.Fatalf("PostgreSQL answered %s with no rows; the comparison would be vacuous", tc.query)
			}
			if !reflect.DeepEqual(adopted, want) || !reflect.DeepEqual(adoptedKeys, wantKeys) {
				t.Fatalf("the adopted engine's answer differs from PostgreSQL's for %s\nadopted keys %v rows:\n%s\nPostgreSQL keys %v rows:\n%s",
					tc.query, adoptedKeys, strings.Join(adopted, "\n"), wantKeys, strings.Join(want, "\n"))
			}
			if !reflect.DeepEqual(adopted, rebuilt) || !reflect.DeepEqual(adoptedKeys, rebuiltKeys) {
				t.Fatalf("the adopted engine's answer differs from a fresh rebuild's for %s\nadopted keys %v rows:\n%s\nrebuilt keys %v rows:\n%s",
					tc.query, adoptedKeys, strings.Join(adopted, "\n"), rebuiltKeys, strings.Join(rebuilt, "\n"))
			}
		}

		// The View names the added kinds with PostgreSQL's ids, so the
		// engine's kind naming never has to ask the driver's cache.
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
		// wantName is what the rebuilt View names the probe's old id; ""
		// for no name at all.
		wantName string
	}{
		{"id clash refuses the file", "UPDATE kind SET name = '" + fileKindMergeProbe + "Renamed' WHERE name = '" + fileKindMergeProbe + "'", clash, fileKindMergeProbe + "Renamed"},
		{"name clash refuses the file", "UPDATE kind SET id = nextval(pg_get_serial_sequence('kind', 'id')) WHERE name = '" + fileKindMergeProbe + "'", clash, ""},
		{"deleted kind refuses the file", "DELETE FROM kind WHERE name = '" + fileKindMergeProbe + "'", missing, ""},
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
