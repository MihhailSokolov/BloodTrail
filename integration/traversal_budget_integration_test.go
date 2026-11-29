// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
)

const (
	// budgetRoots, budgetWidth and budgetLayers shape the layered fixture of
	// seedBudgetFixture: 200*25 root edges, 20*25*25 layer edges and 25 sink
	// edges, 17525 in all.
	budgetRoots  = 200
	budgetWidth  = 25
	budgetLayers = 21

	// budgetStateLimit is the traversal state limit of the low-budget pool,
	// far below what one shortest-path search over the fixture admits.
	// budgetEdgeCount is the number of edges seedBudgetFixture writes.
	budgetEdgeCount = budgetRoots*budgetWidth + (budgetLayers-1)*budgetWidth*budgetWidth + budgetWidth

	budgetStateLimit = "50"

	// pgProgramLimitExceeded is the SQLSTATE dawgs v1.0's traversal functions
	// raise when a query exceeds its traversal budget.
	pgProgramLimitExceeded = "54000"
)

// seedBudgetFixture writes budgetRoots TlRoot nodes, budgetLayers layers of
// budgetWidth TlMid nodes (complete bipartite between consecutive layers,
// every root joined to the first layer) and one TlSink node joined from the
// last layer, all over TlE edges, through d.
func seedBudgetFixture(t *testing.T, d *pg.Driver) {
	t.Helper()
	ctx := context.Background()

	var (
		rootIDs  []graph.ID
		layerIDs [][]graph.ID
		sinkID   graph.ID
	)
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		mk := func(kind, name string) (graph.ID, error) {
			props := graph.NewProperties()
			props.Set("name", name)
			n, err := tx.CreateNode(props, graph.StringKind(kind))
			if err != nil {
				return 0, err
			}
			return n.ID, nil
		}
		for i := 0; i < budgetRoots; i++ {
			id, err := mk("TlRoot", fmt.Sprintf("r%d", i))
			if err != nil {
				return err
			}
			rootIDs = append(rootIDs, id)
		}
		for l := 0; l < budgetLayers; l++ {
			var ids []graph.ID
			for w := 0; w < budgetWidth; w++ {
				id, err := mk("TlMid", fmt.Sprintf("m%d_%d", l, w))
				if err != nil {
					return err
				}
				ids = append(ids, id)
			}
			layerIDs = append(layerIDs, ids)
		}
		id, err := mk("TlSink", "sink")
		sinkID = id
		return err
	}); err != nil {
		t.Fatalf("seed nodes: %v", err)
	}
	if _, err := d.KindMapper().AssertKinds(ctx, graph.Kinds{graph.StringKind("TlE")}); err != nil {
		t.Fatalf("assert kinds: %v", err)
	}
	if err := d.BatchOperation(ctx, func(b graph.Batch) error {
		add := func(s, e graph.ID) error {
			return b.CreateRelationship(&graph.Relationship{StartID: s, EndID: e, Kind: graph.StringKind("TlE"), Properties: graph.NewProperties()})
		}
		for _, r := range rootIDs {
			for _, m := range layerIDs[0] {
				if err := add(r, m); err != nil {
					return err
				}
			}
		}
		for l := 0; l+1 < budgetLayers; l++ {
			for _, a := range layerIDs[l] {
				for _, z := range layerIDs[l+1] {
					if err := add(a, z); err != nil {
						return err
					}
				}
			}
		}
		for _, m := range layerIDs[budgetLayers-1] {
			if err := add(m, sinkID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed edges: %v", err)
	}
}

// openLowBudgetPool opens a pool whose every connection starts with
// dawgs.traversal_state_limit = budgetStateLimit. dawgs v1.0.0 reads that
// session setting, and v1.0.2 reads it too when dawgs.Config leaves its own
// limits at zero, which this test does, so one mechanism holds the limit on
// both. The byte limit stays lifted so only the state limit can stop a query.
func openLowBudgetPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["dawgs.traversal_state_limit"] = budgetStateLimit
	cfg.ConnConfig.RuntimeParams["dawgs.traversal_byte_limit"] = "9000000000000000000"
	pool, err := pg.NewPool(cfg)
	if err != nil {
		t.Fatalf("new low-budget pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// budgetEdge is one TlE edge of the fixture as PostgreSQL stores it.
type budgetEdge struct{ start, end graph.ID }

// budgetEdgeSet reads every TlE edge, by id, through db.
func budgetEdgeSet(ctx context.Context, db graph.Database) (map[graph.ID]budgetEdge, error) {
	edges := map[graph.ID]budgetEdge{}
	err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(`MATCH ()-[r:TlE]->() RETURN r`, map[string]any{})
		defer result.Close()
		for result.Next() {
			var r graph.Relationship
			if err := result.Scan(&r); err != nil {
				return err
			}
			edges[r.ID] = budgetEdge{r.StartID, r.EndID}
		}
		return result.Error()
	})
	return edges, err
}

// budgetCheckPath reports why p is not a TlRoot-to-TlSink path over edges
// of the fixture: every edge must exist in pgEdges under its id with the
// same start and end, in the direction the path walks it, and carry kind
// TlE, and the path's ends must have the root and sink kinds.
func budgetCheckPath(p graph.Path, pgEdges map[graph.ID]budgetEdge) error {
	if len(p.Nodes) < 2 || len(p.Edges) != len(p.Nodes)-1 {
		return fmt.Errorf("path has %d nodes and %d edges", len(p.Nodes), len(p.Edges))
	}
	if !p.Nodes[0].Kinds.ContainsOneOf(graph.StringKind("TlRoot")) {
		return fmt.Errorf("path starts at node %d of kinds %v, want TlRoot", p.Nodes[0].ID, p.Nodes[0].Kinds)
	}
	if last := p.Nodes[len(p.Nodes)-1]; !last.Kinds.ContainsOneOf(graph.StringKind("TlSink")) {
		return fmt.Errorf("path ends at node %d of kinds %v, want TlSink", last.ID, last.Kinds)
	}
	for i, e := range p.Edges {
		want, ok := pgEdges[e.ID]
		if !ok {
			return fmt.Errorf("edge %d of a path (id %d) is not a TlE edge in postgresql", i, e.ID)
		}
		if e.Kind.String() != "TlE" {
			return fmt.Errorf("edge %d (id %d) has kind %v, want TlE", i, e.ID, e.Kind)
		}
		if e.StartID != want.start || e.EndID != want.end {
			return fmt.Errorf("edge %d (id %d) runs %d->%d, postgresql has %d->%d", i, e.ID, e.StartID, e.EndID, want.start, want.end)
		}
		if e.StartID != p.Nodes[i].ID || e.EndID != p.Nodes[i+1].ID {
			return fmt.Errorf("edge %d (id %d) runs %d->%d but the path walks %d->%d", i, e.ID, e.StartID, e.EndID, p.Nodes[i].ID, p.Nodes[i+1].ID)
		}
	}
	return nil
}

// budgetPathShapes runs text in one default ReadTransaction, as BloodHound
// runs it, and renders each returned path as "start->end/hops", sorted, or
// returns the query's error. With pgEdges it also fails on a path that
// budgetCheckPath rejects. Every root has many equally short paths to the
// sink and shortestPath leaves the choice among them open, so the paths'
// endpoints and length are what two answers must agree on, not which of the
// ties each picked.
func budgetPathShapes(ctx context.Context, db graph.Database, text string, pgEdges map[graph.ID]budgetEdge) ([]string, error) {
	var shapes []string
	err := db.ReadTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Query(text, map[string]any{})
		defer result.Close()
		for result.Next() {
			var p graph.Path
			if err := result.Scan(&p); err != nil {
				return err
			}
			if pgEdges != nil {
				if err := budgetCheckPath(p, pgEdges); err != nil {
					return fmt.Errorf("invalid path: %w", err)
				}
			}
			shapes = append(shapes, fmt.Sprintf("%d->%d/%d", p.Nodes[0].ID, p.Nodes[len(p.Nodes)-1].ID, len(p.Edges)))
		}
		return result.Error()
	})
	sort.Strings(shapes)
	return shapes, err
}

// TestEngineAnswersWherePostgreSQLExceedsItsBudget pins the decision of
// WHITEPAPER section 19: dawgs v1.0 bounds a traversal by a budget (states
// and bytes) and PostgreSQL refuses a query that exceeds it with SQLSTATE
// 54000; the engine serves within its own budgets and never consults
// dawgs', so a query PostgreSQL would refuse is answered from memory when
// the engine can serve it. Three claims, over a pool whose state limit is
// 50:
//
//   - stock PostgreSQL refuses a shortestPath over every root with 54000
//     (which also proves the limit took effect: the test cannot pass
//     vacuously);
//   - BloodTrail on that same pool serves the query, and
//   - its paths match, endpoint for endpoint and hop for hop, the paths
//     PostgreSQL gives with the budget lifted (not which of the equally
//     short paths each picks: shortestPath leaves that open).
//
// dawgs v0.x has no traversal budget, so there is nothing to diverge on.
func TestEngineAnswersWherePostgreSQLExceedsItsBudget(t *testing.T) {
	if graphtest.TestDialect() == dialect.Legacy {
		t.Skip("dawgs v0.x has no traversal budget: nothing for the engine to answer past")
	}
	dsn := graphtest.PGAvailable(t)
	buf := installLogCapture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("captured log:\n%s", buf.String())
		}
	})

	// The lifted-budget pool: the oracle for the rows, and the writer.
	lifted, _ := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, lifted)
	seedBudgetFixture(t, lifted)

	schema := graph.Schema{DefaultGraph: graph.Graph{Name: graphtest.GraphName}}
	lowPool := openLowBudgetPool(t, dsn)
	stock := pg.NewDriver(size.Gibibyte, lowPool)
	if err := stock.AssertSchema(ctx, schema); err != nil {
		t.Fatalf("assert schema on the stock low-budget driver: %v", err)
	}

	rawBT, err := dawgs.Open(ctx, bloodtrail.DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: lowPool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	t.Cleanup(func() { _ = rawBT.Close(ctx) })
	d, ok := rawBT.(*bloodtrail.Driver)
	if !ok {
		t.Fatalf("expected *bloodtrail.Driver, got %T", rawBT)
	}
	if err := d.AssertSchema(ctx, schema); err != nil {
		t.Fatalf("assert schema on bloodtrail driver: %v", err)
	}
	waitForBootLoad(t, d)
	if err := bloodtrail.TestingEngine(d).RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	const text = `MATCH p = shortestPath((a:TlRoot)-[:TlE*1..]->(b:TlSink)) RETURN p`

	pgEdges, err := budgetEdgeSet(ctx, lifted)
	if err != nil {
		t.Fatalf("read the TlE edges through the lifted pool: %v", err)
	}
	if len(pgEdges) != budgetEdgeCount {
		t.Fatalf("postgresql has %d TlE edges, want %d", len(pgEdges), budgetEdgeCount)
	}

	// With the budget lifted, PostgreSQL answers one path per root.
	want, err := budgetPathShapes(ctx, lifted, text, pgEdges)
	if err != nil {
		t.Fatalf("postgresql with the budget lifted: %v", err)
	}
	if len(want) != budgetRoots {
		t.Fatalf("postgresql with the budget lifted returned %d paths, want %d: the fixture no longer shows the case", len(want), budgetRoots)
	}

	// Stock PostgreSQL at the low limit refuses.
	_, err = budgetPathShapes(ctx, stock, text, nil)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != pgProgramLimitExceeded {
		t.Fatalf("stock postgresql at dawgs.traversal_state_limit = %s: error %v, want SQLSTATE %s", budgetStateLimit, err, pgProgramLimitExceeded)
	}

	// BloodTrail on the same pool serves it, from memory.
	before := markerCount(buf, cypherServedMarker)
	got, err := budgetPathShapes(ctx, d, text, pgEdges)
	if err != nil {
		t.Fatalf("bloodtrail at dawgs.traversal_state_limit = %s: %v", budgetStateLimit, err)
	}
	if served := markerCount(buf, cypherServedMarker) - before; served != 1 {
		t.Fatalf("%q log count changed by %d, want 1", cypherServedMarker, served)
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("path shapes differ\n bloodtrail: %v\n postgresql with the budget lifted: %v", got, want)
	}
}
