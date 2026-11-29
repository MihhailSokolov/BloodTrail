// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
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

// The engine names a kind from its View, but some of its served answers used
// to take that name from the pg driver's kind cache instead: the builder's
// kind listings (resolveKindNameMap) and path hydration (hydratePaths). That
// cache is per driver instance. A kind another instance created, or one this
// process only met in a row it read back, is a miss there, and dawgs v1.0's
// MapKindIDs answers a miss with an error, where v0.x refetched the kind
// table. Under v1.0 every such answer declined, and the same driver's
// PostgreSQL answer could not name those kinds either: a FetchAllShortestPaths
// call failed outright, so the caller got an error for a query the View could
// answer.

// kindCacheMissFixture is one engine serving a View that names three kinds
// its own pg driver's cache has never seen. The kinds, two nodes carrying
// nodeKind and tagKind, and an edgeKind edge between them were all created
// through another driver instance, and the engine's write path (Apply) read
// the rows back into a delta segment.
type kindCacheMissFixture struct {
	eng  *Engine
	logs *lockedBuffer
	// own is the engine's driver; other is the instance that created the
	// kinds, and the oracle.
	own, other                  *pg.Driver
	start, end                  graph.ID
	nodeKind, tagKind, edgeKind graph.Kind
}

// openKindCacheMissFixture builds a kindCacheMissFixture whose kind names end
// in tag, so every subtest gets kinds no driver it opens has cached.
//
// A driver loads the whole kind table when it opens, and WipeGraph leaves
// that table alone, so a previous run's kinds would already be in both
// drivers' caches (and the other driver's AssertKinds would hand back their
// deleted ids from it). They are deleted before either driver opens
// (deleteKinds), and again, after the rows using them, when the test ends.
func openKindCacheMissFixture(t *testing.T, ctx context.Context, tag string) kindCacheMissFixture {
	t.Helper()

	dsn := graphtest.PGAvailable(t)
	f := kindCacheMissFixture{
		logs:     &lockedBuffer{},
		nodeKind: graph.StringKind("KindCacheMissNode" + tag),
		tagKind:  graph.StringKind("KindCacheMissTag" + tag),
		edgeKind: graph.StringKind("KindCacheMissEdge" + tag),
	}
	kinds := graph.Kinds{f.nodeKind, f.tagKind, f.edgeKind}
	names := kinds.Strings()

	deleteKinds(t, ctx, dsn, names)
	other, _ := graphtest.OpenPG(t, dsn)
	f.other = other
	graphtest.WipeGraph(t, other)
	t.Cleanup(func() {
		graphtest.WipeGraph(t, other)
		deleteKinds(t, ctx, dsn, names)
	})

	own, ownPool := graphtest.OpenPG(t, dsn)
	f.own = own
	f.eng = New(own, ownPool, Config{
		Enabled: true,
		Dialect: graphtest.TestDialect(),
		Log:     slog.New(slog.NewTextHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	t.Cleanup(func() { stopEngineAndCloseWritePool(f.eng) })
	if err := f.eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	if _, err := other.AssertKinds(ctx, kinds); err != nil {
		t.Fatalf("assert kinds through the other driver: %v", err)
	}
	var edgeID graph.ID
	if err := other.WriteTransaction(ctx, func(tx graph.Transaction) error {
		start, err := tx.CreateNode(graph.NewProperties().Set("name", "start"), f.nodeKind, f.tagKind)
		if err != nil {
			return err
		}
		end, err := tx.CreateNode(graph.NewProperties().Set("name", "end"), f.nodeKind, f.tagKind)
		if err != nil {
			return err
		}
		edge, err := tx.CreateRelationshipByIDs(start.ID, end.ID, f.edgeKind, graph.NewProperties().Set("name", "edge"))
		if err != nil {
			return err
		}
		f.start, f.end, edgeID = start.ID, end.ID, edge.ID
		return nil
	}); err != nil {
		t.Fatalf("write through the other driver: %v", err)
	}

	scope := NewWriteScope()
	scope.Changes().RecordNodeID(f.start)
	scope.Changes().RecordNodeID(f.end)
	scope.Changes().RecordEdgeID(edgeID)
	f.eng.Apply(ctx, scope)

	view, serving := f.eng.serveState()
	if !serving || !view.Overlay() {
		t.Fatalf("the engine is not serving an overlay after Apply (serving %v); the test would be vacuous", serving)
	}
	cached := own.GetKindIDsByKind()
	for _, kind := range kinds {
		id, named := view.Kinds().ID(kind.String())
		if !named {
			t.Fatalf("the View does not name %s after Apply", kind)
		}
		if _, hit := cached[id]; hit {
			t.Fatalf("the engine's driver already caches %s (id %d); the test would be vacuous", kind, id)
		}
	}

	return f
}

// deleteKinds deletes the kind rows named names, on a pool of its own, so it
// can run before any pg driver has opened (and loaded the kind table). On a
// database no driver has set up yet there is no kind table to delete from.
func deleteKinds(t *testing.T, ctx context.Context, dsn string, names []string) {
	t.Helper()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("delete kinds %v: open pool: %v", names, err)
	}
	defer pool.Close()

	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('kind') IS NOT NULL").Scan(&exists); err != nil {
		t.Fatalf("delete kinds %v: look for the kind table: %v", names, err)
	}
	if !exists {
		return
	}
	if _, err := pool.Exec(ctx, "DELETE FROM kind WHERE name = ANY($1::text[])", names); err != nil {
		t.Fatalf("delete kinds %v: %v", names, err)
	}
}

// served runs serve and reports how many times marker was logged meanwhile.
func (f kindCacheMissFixture) served(marker string, serve func()) int {
	before := strings.Count(f.logs.String(), marker)
	serve()
	return strings.Count(f.logs.String(), marker) - before
}

// TestKindKnownToSnapshotNeverDeclinesOnCacheMiss runs builder fetches whose
// answers carry kind names, over kinds the View names and the engine's own
// driver has never cached. Each must be served, and equal what PostgreSQL
// answers through the driver that created the kinds.
//
// Every answer carries a kind its fetch does not name. The kinds a fetch
// names are looked up by name first (MapKind), and on dawgs v1.0 that lookup
// queries the kind table and adds what it finds to the driver's cache, so
// only an unnamed kind is still a miss when the answer's names are resolved.
func TestKindKnownToSnapshotNeverDeclinesOnCacheMiss(t *testing.T) {
	ctx := context.Background()
	const (
		pathServed    = "bloodtrail: path engine served"
		builderServed = "bloodtrail: builder engine served"
	)

	t.Run("all shortest paths naming the edge kind", func(t *testing.T) {
		f := openKindCacheMissFixture(t, ctx, "Paths")
		pq := recognize.PathQuery{
			Start:     recognize.Endpoint{IDs: []graph.ID{f.start}},
			End:       recognize.Endpoint{IDs: []graph.ID{f.end}},
			EdgeKinds: graph.Kinds{f.edgeKind},
			Mode:      recognize.ModeAll,
		}

		var (
			got graph.PathSet
			ok  bool
		)
		delta := f.served(pathServed, func() {
			if err := f.own.ReadTransaction(ctx, func(tx graph.Transaction) error {
				got, ok = f.eng.TryAllShortestPaths(ctx, tx, pq)
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction: %v", err)
			}
		})
		if !ok || delta != 1 {
			t.Fatalf("TryAllShortestPaths served %v (marker delta %d), want served once\nlog:\n%s", ok, delta, f.logs.String())
		}

		want := oraclePathsByPair(t, ctx, f.other, []graph.ID{f.start}, []graph.ID{f.end}, pq.EdgeKinds, false)[[2]graph.ID{f.start, f.end}]
		if len(want) == 0 {
			t.Fatal("the oracle found no path; the test would be vacuous")
		}
		if g, w := renderPathsWithKinds(got), renderPathsWithKinds(want); !reflect.DeepEqual(g, w) {
			t.Fatalf("paths differ\n engine: %v\n oracle: %v", g, w)
		}
	})

	t.Run("relationship kinds of every kind", func(t *testing.T) {
		f := openKindCacheMissFixture(t, ctx, "Rels")

		var (
			got []string
			ok  bool
		)
		delta := f.served(builderServed, func() {
			var cursor graph.Cursor[graph.RelationshipKindsResult]
			cursor, ok = f.eng.TryRelFetchKinds(ctx, recognize.RelSpec{StartIDs: []graph.ID{f.start}})
			if ok {
				got = drainRelationshipKinds(t, cursor)
			}
		})
		if !ok || delta != 1 {
			t.Fatalf("TryRelFetchKinds served %v (marker delta %d), want served once\nlog:\n%s", ok, delta, f.logs.String())
		}

		var want []string
		if err := f.other.ReadTransaction(ctx, func(tx graph.Transaction) error {
			return tx.Relationships().Filter(query.Equals(query.StartID(), f.start)).FetchKinds(func(cursor graph.Cursor[graph.RelationshipKindsResult]) error {
				want = drainRelationshipKinds(t, cursor)
				return nil
			})
		}); err != nil {
			t.Fatalf("oracle FetchKinds: %v", err)
		}
		if len(want) == 0 {
			t.Fatal("the oracle found no relationship; the test would be vacuous")
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("relationship kinds differ\n engine: %v\n oracle: %v", got, want)
		}
	})

	t.Run("node kinds naming one of the node kinds", func(t *testing.T) {
		f := openKindCacheMissFixture(t, ctx, "Nodes")
		spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{{Kinds: graph.Kinds{f.nodeKind}}}}

		var (
			got []string
			ok  bool
		)
		delta := f.served(builderServed, func() {
			var cursor graph.Cursor[graph.KindsResult]
			cursor, ok = f.eng.TryNodeFetchKinds(ctx, spec)
			if ok {
				got = drainNodeKinds(t, cursor)
			}
		})
		if !ok || delta != 1 {
			t.Fatalf("TryNodeFetchKinds served %v (marker delta %d), want served once\nlog:\n%s", ok, delta, f.logs.String())
		}

		var want []string
		if err := f.other.ReadTransaction(ctx, func(tx graph.Transaction) error {
			return tx.Nodes().Filter(query.KindIn(query.Node(), f.nodeKind)).FetchKinds(func(cursor graph.Cursor[graph.KindsResult]) error {
				want = drainNodeKinds(t, cursor)
				return nil
			})
		}); err != nil {
			t.Fatalf("oracle FetchKinds: %v", err)
		}
		if len(want) == 0 {
			t.Fatal("the oracle found no node; the test would be vacuous")
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("node kinds differ\n engine: %v\n oracle: %v", got, want)
		}
	})
}

// TestKindNamesByIDResolvesKindsTheViewLacks pins kindNamesByID's fallback.
// An id the View does not name -- a kind another driver instance created
// after the load, which the engine's driver has not cached either -- is
// named through PostgreSQL, under dawgs v1.0 by reloading that driver's kind
// cache. An id no kind row holds fails instead of coming back unnamed.
func TestKindNamesByIDResolvesKindsTheViewLacks(t *testing.T) {
	ctx := context.Background()
	dsn := graphtest.PGAvailable(t)
	seedKind := graph.StringKind("KindNamesByIDSeed")
	laterKind := graph.StringKind("KindNamesByIDLater")

	// Deleted before either driver opens, as in openKindCacheMissFixture, so
	// neither loads it.
	deleteKinds(t, ctx, dsn, []string{laterKind.String()})
	t.Cleanup(func() { deleteKinds(t, ctx, dsn, []string{laterKind.String()}) })
	other, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, other)

	own, ownPool := graphtest.OpenPG(t, dsn)
	seedIDs, err := own.AssertKinds(ctx, graph.Kinds{seedKind})
	if err != nil {
		t.Fatalf("assert %s: %v", seedKind, err)
	}
	eng := New(own, ownPool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	t.Cleanup(func() { stopEngineAndCloseWritePool(eng) })
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	laterIDs, err := other.AssertKinds(ctx, graph.Kinds{laterKind})
	if err != nil {
		t.Fatalf("assert %s through the other driver: %v", laterKind, err)
	}
	seedID, laterID := seedIDs[0], laterIDs[0]

	view := eng.snap.Load()
	if _, named := view.Kinds().Name(seedID); !named {
		t.Fatalf("the View does not name %s (id %d)", seedKind, seedID)
	}
	if _, named := view.Kinds().Name(laterID); named {
		t.Fatalf("the View already names %s (id %d); the test would be vacuous", laterKind, laterID)
	}
	if _, hit := own.GetKindIDsByKind()[laterID]; hit {
		t.Fatalf("the engine's driver already caches %s (id %d); the test would be vacuous", laterKind, laterID)
	}

	got, err := eng.kindNamesByID(ctx, []snapshot.KindID{laterID, seedID})
	if err != nil {
		t.Fatalf("kindNamesByID(%d, %d): %v", laterID, seedID, err)
	}
	if want := (graph.Kinds{laterKind, seedKind}); !reflect.DeepEqual(got.Strings(), want.Strings()) {
		t.Fatalf("kindNamesByID(%d, %d) = %v, want %v", laterID, seedID, got, want)
	}

	var unnamed snapshot.KindID
	if err := ownPool.QueryRow(ctx, "SELECT max(id) + 1 FROM kind").Scan(&unnamed); err != nil {
		t.Fatalf("pick an unissued kind id: %v", err)
	}
	if got, err := eng.kindNamesByID(ctx, []snapshot.KindID{seedID, unnamed}); err == nil {
		t.Fatalf("kindNamesByID(%d, %d) = %v, want an error for the id no kind row holds", seedID, unnamed, got)
	}
}

// renderPathsWithKinds renders each path as JSON -- node ids, sorted node
// kinds and properties, edge kinds and properties -- sorted, for set
// comparison. Unlike renderSet it keeps the node kinds, the names hydration
// resolves.
func renderPathsWithKinds(paths graph.PathSet) []string {
	type node struct {
		ID    graph.ID       `json:"id"`
		Kinds []string       `json:"kinds"`
		Props map[string]any `json:"props"`
	}
	type edge struct {
		Kind  string         `json:"kind"`
		Props map[string]any `json:"props"`
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		var rendered struct {
			Nodes []node `json:"nodes"`
			Edges []edge `json:"edges"`
		}
		for _, n := range p.Nodes {
			kinds := n.Kinds.Strings()
			sort.Strings(kinds)
			rendered.Nodes = append(rendered.Nodes, node{ID: n.ID, Kinds: kinds, Props: n.Properties.MapOrEmpty()})
		}
		for _, e := range p.Edges {
			rendered.Edges = append(rendered.Edges, edge{Kind: e.Kind.String(), Props: e.Properties.MapOrEmpty()})
		}
		b, err := json.Marshal(rendered)
		if err != nil {
			panic(fmt.Sprintf("renderPathsWithKinds: %v", err))
		}
		out = append(out, string(b))
	}
	sort.Strings(out)
	return out
}

// drainRelationshipKinds renders every row of cursor (drained by
// drainRelKinds, serve_builder_test.go) as "id start->end kind", sorted.
func drainRelationshipKinds(t *testing.T, cursor graph.Cursor[graph.RelationshipKindsResult]) []string {
	t.Helper()

	var out []string
	for _, row := range drainRelKinds(t, cursor) {
		out = append(out, fmt.Sprintf("%d %d->%d %s", row.ID, row.StartID, row.EndID, row.Kind))
	}
	sort.Strings(out)
	return out
}

// drainNodeKinds renders every row of cursor (drained by drainKinds,
// serve_builder_test.go) as "id kinds", the kinds sorted, and the rows
// sorted.
func drainNodeKinds(t *testing.T, cursor graph.Cursor[graph.KindsResult]) []string {
	t.Helper()

	var out []string
	for _, row := range drainKinds(t, cursor) {
		kinds := row.Kinds.Strings()
		sort.Strings(kinds)
		out = append(out, fmt.Sprintf("%d %v", row.ID, kinds))
	}
	sort.Strings(out)
	return out
}
