// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// BloodHound changes rows of PostgreSQL's kind table on its own connection,
// not through the driver: renaming an asset group tag runs UPDATE kind, and
// deleting one, DELETE FROM kind. It then calls RefreshKinds so the driver
// stops using the old names. The replica holds kind names too.

var refreshKindA, refreshKindB, refreshKindC, refreshKindUnused = graph.StringKind("RefreshKindsA"), graph.StringKind("RefreshKindsB"), graph.StringKind("RefreshKindsC"), graph.StringKind("RefreshKindsUnused")

// openRefreshKindsDriver is openLazyReadDriver plus one node of refreshKindA
// and two of refreshKindB, all served. The kind rows the tests make or rename
// are deleted before and after, with the nodes that carry them.
func openRefreshKindsDriver(t *testing.T) (*Driver, *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	d, pool := openLazyReadDriver(t, graphtest.PGAvailable(t))

	deleteKinds := func() error {
		_, err := pool.Exec(ctx, `delete from kind where name like 'RefreshKinds%'`)
		return err
	}
	if err := deleteKinds(); err != nil {
		t.Fatalf("delete leftover kinds: %v", err)
	}
	t.Cleanup(func() {
		if err := d.WipeGraph(ctx, nil); err != nil {
			t.Errorf("wipe graph: %v", err)
		}
		if err := deleteKinds(); err != nil {
			t.Errorf("delete kinds: %v", err)
		}
	})
	// The driver cached any leftover names when it opened.
	if err := d.Driver.RefreshKinds(ctx); err != nil {
		t.Fatalf("refresh kinds: %v", err)
	}

	if err := d.AssertSchema(ctx, graph.Schema{
		Graphs:       []graph.Graph{{Name: graphtest.GraphName, Nodes: graph.Kinds{lazyReadKind, refreshKindA, refreshKindB, refreshKindUnused}}},
		DefaultGraph: graph.Graph{Name: graphtest.GraphName},
	}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for name, kind := range map[string]graph.Kind{"was A": refreshKindA, "was B": refreshKindB, "was B too": refreshKindB} {
			if _, err := tx.CreateNode(graph.NewProperties().Set("name", name), lazyReadKind, kind); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := d.engine.RebuildNow(ctx, "refresh_kinds_test"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	return d, pool
}

// holdRebuilds keeps any rebuild from finishing until the returned function
// is called: a load ends by reading the watermark, which nothing else a read
// or RefreshKinds does needs.
func holdRebuilds(t *testing.T, pool *pgxpool.Pool) (release func()) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	released := false
	release = func() {
		if !released {
			released = true
			_ = tx.Rollback(ctx)
		}
	}
	t.Cleanup(release)
	if _, err := tx.Exec(ctx, `lock table bloodtrail_watermark in access exclusive mode`); err != nil {
		t.Fatalf("lock the watermark table: %v", err)
	}
	return release
}

// waitForServedKinds waits until the engine serves a view, and fails unless
// that view names every kind as PostgreSQL's kind table does.
func waitForServedKinds(t *testing.T, d *Driver, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	view, serving := d.engine.Fresh()
	for ; !serving; view, serving = d.engine.Fresh() {
		if time.Now().After(deadline) {
			t.Fatal("the engine did not return to serving within a minute")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, kind := range []graph.Kind{refreshKindA, refreshKindB, refreshKindC, refreshKindUnused} {
		var inPG int16
		if err := pool.QueryRow(context.Background(), `select coalesce((select id from kind where name = $1), -1)`, kind.String()).Scan(&inPG); err != nil {
			t.Fatalf("look up %s: %v", kind, err)
		}
		inView := int16(-1)
		if id, ok := view.Kinds().ID(kind.String()); ok {
			inView = int16(id)
		}
		if inView != inPG {
			t.Errorf("%s: the serving view has id %d, PostgreSQL %d (-1: none)", kind, inView, inPG)
		}
	}
}

// compareRefreshedKinds compares what both drivers answer by and about the
// kinds the tests rename.
func compareRefreshedKinds(t *testing.T, d *Driver) {
	t.Helper()
	nodes := func(text string) func(tx graph.Transaction) (string, error) {
		return func(tx graph.Transaction) (string, error) {
			result := tx.Query(text, nil)
			defer result.Close()
			var out string
			for result.Next() {
				var node graph.Node
				if err := result.Scan(&node); err != nil {
					return "", err
				}
				out += fmt.Sprintf("%v %v; ", node.Properties.Get("name").Any(), node.Kinds)
			}
			return out, result.Error()
		}
	}
	sameOnBothDrivers(t, d, nodes(`MATCH (n:LazyReadNode) WHERE n.name STARTS WITH 'was' RETURN n ORDER BY n.name`))
	for _, kind := range []graph.Kind{refreshKindA, refreshKindB, refreshKindC, refreshKindUnused} {
		sameOnBothDrivers(t, d, nodes(fmt.Sprintf(`MATCH (n:%s) RETURN n ORDER BY n.name`, kind)))
		sameOnBothDrivers(t, d, func(tx graph.Transaction) (string, error) {
			n, err := tx.Nodes().Filter(query.Kind(query.Node(), kind)).Count()
			return fmt.Sprint(n), err
		})
	}
	sameOnBothDrivers(t, d, func(tx graph.Transaction) (string, error) {
		kinds := map[graph.ID]string{}
		err := tx.Nodes().Filter(query.Kind(query.Node(), lazyReadKind)).FetchKinds(func(c graph.Cursor[graph.KindsResult]) error {
			for row := range c.Chan() {
				kinds[row.ID] = fmt.Sprint(row.Kinds)
			}
			return c.Error()
		})
		return fmt.Sprint(kinds), err
	})
}

// TestRefreshKindsAfterKindsChanged: from the moment RefreshKinds returns, the
// driver answers with PostgreSQL's kind names, first from PostgreSQL while
// the replica is rebuilt, then from the rebuilt replica.
func TestRefreshKindsAfterKindsChanged(t *testing.T) {
	ctx := context.Background()
	d, pool := openRefreshKindsDriver(t)
	compareRefreshedKinds(t, d)

	for _, step := range []struct {
		name string
		sql  []string
	}{
		{"a kind renamed", []string{
			`update kind set name = 'RefreshKindsC' where name = 'RefreshKindsA'`,
		}},
		{"two kinds with their names swapped", []string{
			`update kind set name = 'RefreshKindsSwap' where name = 'RefreshKindsB'`,
			`update kind set name = 'RefreshKindsB' where name = 'RefreshKindsC'`,
			`update kind set name = 'RefreshKindsC' where name = 'RefreshKindsSwap'`,
		}},
		{"a kind deleted", []string{
			`delete from kind where name = 'RefreshKindsUnused'`,
		}},
		{"a deleted kind inserted again, under a new id", []string{
			`insert into kind (name) values ('RefreshKindsUnused')`,
		}},
		{"a kind moved to another id", []string{
			`delete from kind where name = 'RefreshKindsUnused'`,
			`insert into kind (name) values ('RefreshKindsUnused')`,
		}},
	} {
		t.Run(step.name, func(t *testing.T) {
			if _, serving := d.engine.Fresh(); !serving {
				t.Fatal("the engine is not serving before the change; the test would be vacuous")
			}
			// The fourth step only adds a row: the view may go on serving.
			for _, sql := range step.sql {
				if _, err := pool.Exec(ctx, sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			release := holdRebuilds(t, pool)
			if err := d.RefreshKinds(ctx); err != nil {
				t.Fatalf("RefreshKinds: %v", err)
			}
			compareRefreshedKinds(t, d)
			release()
			if step.name == "a deleted kind inserted again, under a new id" {
				// The view learns an added kind at its next load.
				if err := d.engine.RebuildNow(ctx, "refresh_kinds_test"); err != nil {
					t.Fatalf("RebuildNow: %v", err)
				}
			}
			waitForServedKinds(t, d, pool)
			compareRefreshedKinds(t, d)
		})
	}
}

// TestRefreshKindsAfterKindsWereAdded: BloodHound also calls RefreshKinds
// after every registration, during ingest included. Rows added to the kind
// table contradict nothing the replica holds, so it serves on, on the same
// view.
func TestRefreshKindsAfterKindsWereAdded(t *testing.T) {
	ctx := context.Background()
	d, pool := openRefreshKindsDriver(t)

	view, serving := d.engine.Fresh()
	if !serving {
		t.Fatal("the engine is not serving; the test would be vacuous")
	}
	rebuilds := d.engine.RebuildCount()
	for _, step := range []struct{ name, sql string }{
		{"nothing", `select 1`},
		{"kinds added", `insert into kind (name) values ('RefreshKindsAdded1'), ('RefreshKindsAdded2')`},
	} {
		if _, err := pool.Exec(ctx, step.sql); err != nil {
			t.Fatalf("%s: %v", step.sql, err)
		}
		if err := d.RefreshKinds(ctx); err != nil {
			t.Fatalf("RefreshKinds: %v", err)
		}
		if now, serving := d.engine.Fresh(); !serving || now != view || d.engine.RebuildCount() != rebuilds {
			t.Fatalf("%s: RefreshKinds cost the replica (serving %v, same view %v, rebuilds %d, before %d)", step.name, serving, now == view, d.engine.RebuildCount(), rebuilds)
		}
	}
	compareRefreshedKinds(t, d)
}

// TestRefreshKindsForACallerThatHasGone: the rename has committed whether or
// not the request that made it is still there. RefreshKinds fails with the
// context's error, as the stock driver's does, and the replica is checked all
// the same.
func TestRefreshKindsForACallerThatHasGone(t *testing.T) {
	ctx := context.Background()
	d, pool := openRefreshKindsDriver(t)
	gone, cancel := context.WithCancel(ctx)
	cancel()

	view, _ := d.engine.Fresh()
	if err := d.RefreshKinds(gone); !errors.Is(err, context.Canceled) {
		t.Fatalf("RefreshKinds = %v, want the context's own error", err)
	}
	if now, serving := d.engine.Fresh(); !serving || now != view {
		t.Fatal("a cancelled RefreshKinds with no kind changed cost the replica")
	}

	if _, err := pool.Exec(ctx, `update kind set name = 'RefreshKindsC' where name = 'RefreshKindsA'`); err != nil {
		t.Fatal(err)
	}
	if err := d.RefreshKinds(gone); !errors.Is(err, context.Canceled) {
		t.Fatalf("RefreshKinds = %v, want the context's own error", err)
	}
	waitForServedKinds(t, d, pool)
}
