// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// The tests in this file pin what the engine does with a node PostgreSQL
// holds and a replica cannot (snapshot.PropertyError): it stays on PostgreSQL,
// tries again only at the long interval, and says why in a short line --
// whichever way it met the node.

var unholdableNodeKind = graph.StringKind("UnholdablePropertyNode")

// unholdableQuiet is how long a test watches for loads that should not come.
// The ordinary backoff starts at 100 ms and doubles, so it fits several.
const unholdableQuiet = 1500 * time.Millisecond

// createUnholdableFixture writes two nodes through db and returns their ids.
func createUnholdableFixture(t *testing.T, ctx context.Context, db graph.Database) (first, second graph.ID) {
	t.Helper()
	if err := db.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for name, id := range map[string]*graph.ID{"first": &first, "second": &second} {
			n, err := tx.CreateNode(graph.AsProperties(map[string]any{"objectid": name}), unholdableNodeKind)
			if err != nil {
				return err
			}
			*id = n.ID
		}
		return nil
	}); err != nil {
		t.Fatalf("create the fixture: %v", err)
	}
	return first, second
}

// requireUnholdableState checks the state every test here must end in: not
// serving, after exactly wantLoads more loads than before, with no more to
// come, and with every line about it short.
func requireUnholdableState(t *testing.T, d *bloodtrail.Driver, buf *lockedBuffer, loadsBefore, wantLoads uint64, failure, why string) {
	t.Helper()
	eng := bloodtrail.TestingEngine(d)
	deadline := time.Now().Add(20 * time.Second)
	for strings.Count(buf.String(), failure) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no %q logged:\n%.3000s", failure, buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(unholdableQuiet)
	if _, serving := eng.Fresh(); serving {
		t.Errorf("the engine serves a graph it cannot hold")
	}
	if got := eng.RebuildCount() - loadsBefore; got != wantLoads {
		t.Errorf("%d loads ran, want %d: the graph has not changed, so another load fails the same way", got, wantLoads)
	}
	explained := false
	for line := range strings.Lines(buf.String()) {
		if strings.Contains(line, strings.Repeat("0", 200)) {
			t.Errorf("a log line carries the whole number: %.600s", line)
		}
		explained = explained || strings.Contains(line, failure) && strings.Contains(line, why)
	}
	if !explained {
		t.Errorf("no %q line says %q:\n%.3000s", failure, why, buf.String())
	}
}

// TestWritingANumberPastFloat64StaysOnPostgres: a Cypher write can store a
// number no float64 holds. The write must succeed, and leave the engine on
// PostgreSQL without a load per write or per backoff step.
func TestWritingANumberPastFloat64StaysOnPostgres(t *testing.T) {
	d, bt, buf, ctx := openApplyDriver(t)
	waitForBootRebuildCounted(t, d, "after opening the driver")
	createUnholdableFixture(t, ctx, bt)
	loads := bloodtrail.TestingEngine(d).RebuildCount()

	if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(fmt.Sprintf(`MATCH (n:%s) WHERE n.objectid = 'first' SET n.x = 1e308 * 1e308 RETURN n.objectid`, unholdableNodeKind), nil)
		defer result.Close()
		for result.Next() {
		}
		return result.Error()
	}); err != nil {
		t.Fatalf("store the number: %v", err)
	}

	requireUnholdableState(t, d, buf, loads, 1, "bloodtrail: fallback rebuild failed", "a float64 cannot hold")

	// Later writes neither load again nor fail.
	for i := range 5 {
		if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
			_, err := tx.CreateNode(graph.AsProperties(map[string]any{"objectid": fmt.Sprintf("later-%d", i)}), unholdableNodeKind)
			return err
		}); err != nil {
			t.Fatalf("write %d while on PostgreSQL: %v", i, err)
		}
	}
	requireUnholdableState(t, d, buf, loads, 1, "bloodtrail: fallback rebuild failed", "a float64 cannot hold")
	if got := nodeCountByKind(t, ctx, bt, unholdableNodeKind); got != 7 {
		t.Errorf("PostgreSQL counts %d nodes, want 7", got)
	}
}

// storeUnholdableBag gives node id a property bag from SQL, behind the
// engine's back: what is under test is what happens once a write of the
// driver's own makes the engine read the row.
func storeUnholdableBag(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id graph.ID, bag string) {
	t.Helper()
	if _, err := pool.Exec(ctx, "update node set properties = $2::jsonb where id = $1", id.Int64(), bag); err != nil {
		t.Fatalf("store the bag: %v", err)
	}
}

// TestApplyOfAnUnholdableNodeStaysOnPostgres: the write path reads the row
// back and meets the value there, in the segment build. It must end where a
// load that meets it ends, and the first load once the row is mended -- here
// one asked for by hand -- must bring the engine back.
func TestApplyOfAnUnholdableNodeStaysOnPostgres(t *testing.T) {
	for _, tc := range []struct{ name, bag, why string }{
		{"a number past float64", `{"objectid":"first","x":1e400}`, "a float64 cannot hold"},
		{"a list instead of an object", `["first"]`, "not an object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, bt, buf, ctx := openApplyDriver(t)
			waitForBootRebuildCounted(t, d, "after opening the driver")
			first, _ := createUnholdableFixture(t, ctx, bt)
			_, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
			loads := bloodtrail.TestingEngine(d).RebuildCount()

			storeUnholdableBag(t, ctx, pool, first, tc.bag)
			if err := bt.WriteTransaction(ctx, func(tx graph.Transaction) error {
				return tx.UpdateNode(&graph.Node{ID: first, Kinds: graph.Kinds{unholdableNodeKind}, Properties: graph.NewProperties()})
			}); err != nil {
				t.Fatalf("UpdateNode: %v", err)
			}
			requireUnholdableState(t, d, buf, loads, 1, "bloodtrail: fallback rebuild failed", tc.why)

			storeUnholdableBag(t, ctx, pool, first, `{"objectid":"first"}`)
			if err := bloodtrail.TestingEngine(d).RebuildNow(ctx, "manual"); err != nil {
				t.Fatalf("RebuildNow after the row was mended: %v", err)
			}
			if _, serving := bloodtrail.TestingEngine(d).Fresh(); !serving {
				t.Errorf("the engine still does not serve after the row was mended")
			}
		})
	}
}

// TestStartWithAnUnholdableNodeStaysOnPostgres: the same node met by the load
// at startup.
func TestStartWithAnUnholdableNodeStaysOnPostgres(t *testing.T) {
	t.Setenv("BLOODTRAIL_SNAPSHOT_DIR", "")
	_, bt, _, ctx := openApplyDriver(t)
	first, _ := createUnholdableFixture(t, ctx, bt)
	_, pool := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	storeUnholdableBag(t, ctx, pool, first, `{"objectid":"first","x":1e400}`)

	buf := installLogCapture(t)
	dsn := graphtest.PGAvailable(t)
	_, secondPool := graphtest.OpenPG(t, dsn)
	restarted, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: secondPool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close(ctx) })
	if err := restarted.AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	d := restarted.(*bloodtrail.Driver)
	requireUnholdableState(t, d, buf, 0, 1, "bloodtrail: boot load failed", "a float64 cannot hold")
}
