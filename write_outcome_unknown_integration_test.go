// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// A write call that ends in an error of the client's -- a lost connection, a
// cancelled context -- says nothing about what PostgreSQL does with the
// statement it had already received: it can commit it after the call has
// returned. These tests hold such a commit back until well after the client
// gave up, and compare the replica with PostgreSQL once it has landed.

// cancelRequestCode is what a PostgreSQL client sends in place of a protocol
// version to ask for another connection's statement to be cancelled.
const cancelRequestCode = 80877102

// lostConnectionProxy forwards to PostgreSQL until cut, which drops every
// client connection without telling the server and swallows the cancel
// requests that follow, as a network failure would. Connections made after a
// cut are forwarded again.
type lostConnectionProxy struct {
	ln net.Listener
	to string

	mu    sync.Mutex
	lossy bool
	conns []net.Conn
}

// newLostConnectionProxy starts a proxy in front of dsn's server and returns
// it with the dsn that goes through it.
func newLostConnectionProxy(t *testing.T, dsn string) (*lostConnectionProxy, string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || u.Host == "" {
		t.Skipf("this test proxies TCP and needs BLOODTRAIL_TEST_PG as a URL naming a host (parse error: %v)", err != nil)
	}
	to := u.Host
	if u.Port() == "" {
		to = net.JoinHostPort(u.Hostname(), "5432")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &lostConnectionProxy{ln: ln, to: to}
	t.Cleanup(func() { _ = ln.Close(); p.cut() })
	go p.serve()
	u.Host = ln.Addr().String()
	return p, u.String()
}

func (p *lostConnectionProxy) serve() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.forward(client)
	}
}

func (p *lostConnectionProxy) forward(client net.Conn) {
	head := make([]byte, 8)
	if _, err := io.ReadFull(client, head); err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	drop := p.lossy && binary.BigEndian.Uint32(head[4:]) == cancelRequestCode
	if !drop {
		p.conns = append(p.conns, client)
	}
	p.mu.Unlock()
	if drop {
		_ = client.Close()
		return
	}
	server, err := net.Dial("tcp", p.to)
	if err != nil {
		_ = client.Close()
		return
	}
	_, _ = server.Write(head)
	go func() {
		_, _ = io.Copy(client, server)
		_ = client.Close()
		_ = server.Close()
	}()
	// The server's side stays open when the client's ends: it hears nothing
	// of the cut until it next writes.
	_, _ = io.Copy(server, client)
}

func (p *lostConnectionProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lossy = true
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// commitGate makes every transaction that inserts, updates or deletes a node
// or an edge wait, at its commit, for an advisory lock this holds until open.
type commitGate struct {
	pool *pgxpool.Pool
	lock *pgxpool.Conn
	once sync.Once
}

// commitGateKey is an arbitrary advisory lock key.
const commitGateKey = 7215533

func closeCommitGate(t *testing.T, pool *pgxpool.Pool) *commitGate {
	t.Helper()
	ctx := context.Background()
	lock, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	g := &commitGate{pool: pool, lock: lock}
	const drop = `begin; set local lock_timeout = '10s';
		drop trigger if exists bt_test_commit_gate on node;
		drop trigger if exists bt_test_commit_gate on edge;
		drop function if exists bt_test_commit_gate();`
	if _, err := pool.Exec(ctx, drop+`
		create function bt_test_commit_gate() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock_shared(7215533); return null; end $$;
		create constraint trigger bt_test_commit_gate after insert or update or delete on node deferrable initially deferred for each row execute function bt_test_commit_gate();
		create constraint trigger bt_test_commit_gate after insert or update or delete on edge deferrable initially deferred for each row execute function bt_test_commit_gate();
		commit;`); err != nil {
		t.Fatalf("create the gate: %v", err)
	}
	if _, err := lock.Exec(ctx, `select pg_advisory_lock($1)`, commitGateKey); err != nil {
		t.Fatalf("take the gate's lock: %v", err)
	}
	t.Cleanup(func() {
		g.open()
		if _, err := pool.Exec(ctx, drop+`commit;`); err != nil {
			t.Errorf("drop the gate: %v", err)
		}
	})
	return g
}

// open lets the held commits, and every later one, through.
func (g *commitGate) open() {
	g.once.Do(func() {
		_, _ = g.lock.Exec(context.Background(), `select pg_advisory_unlock($1)`, commitGateKey)
		g.lock.Release()
	})
}

// waitHeld returns once a transaction waits at the gate.
func (g *commitGate) waitHeld(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var held int
		if err := g.pool.QueryRow(context.Background(),
			`select count(*) from pg_locks where locktype = 'advisory' and objid = $1 and not granted
			 and database = (select oid from pg_database where datname = current_database())`, commitGateKey).Scan(&held); err != nil {
			t.Fatalf("read the gate's waiters: %v", err)
		}
		if held > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no transaction reached its commit within 20s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// tableCounts are the rows of the node and edge tables, as PostgreSQL holds
// them.
func tableCounts(t *testing.T, pool *pgxpool.Pool) (nodes, edges int64) {
	t.Helper()
	if err := pool.QueryRow(context.Background(), `select (select count(*) from node), (select count(*) from edge)`).Scan(&nodes, &edges); err != nil {
		t.Fatalf("count the tables: %v", err)
	}
	return nodes, edges
}

// servedBase is the base of the view the engine serves from. Only a load of the
// graph replaces it here, as these tests write far too little for a
// compaction. RebuildCount would not do: it is raised just after a load is
// served from, so one that is over can still be counted a moment later.
func servedBase(t *testing.T, d *Driver) *snapshot.Snapshot {
	t.Helper()
	view, serving := d.engine.Fresh()
	if !serving {
		t.Fatal("the engine is not serving")
	}
	return view.Base()
}

// servedCounts waits for the engine to serve and returns the node and edge
// counts it answers with.
func servedCounts(t *testing.T, d *Driver) (nodes, edges int64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, serving := d.engine.Fresh(); serving {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the engine did not serve again within 30s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := d.ReadTransaction(context.Background(), func(tx graph.Transaction) (err error) {
		if nodes, err = tx.Nodes().Filter(query.Kind(query.Node(), lazyReadKind)).Count(); err != nil {
			return err
		}
		edges, err = tx.Relationships().Filter(query.Kind(query.Relationship(), lateCommitEdge)).Count()
		return err
	}); err != nil {
		t.Fatalf("read the replica's counts: %v", err)
	}
	return nodes, edges
}

var lateCommitEdge = graph.StringKind("LateCommitEdge")

// lateCommitNodes is how many nodes openLateCommitDriver seeds, and
// lateCommitGraph the graph it seeds them in: one of its own, for the
// objectid constraint an upsert needs.
const (
	lateCommitNodes = 5
	lateCommitGraph = "bloodtrail_late_commit_test"
)

// lateCommitSchema is the graph the late-commit tests write to.
func lateCommitSchema() graph.Graph {
	return graph.Graph{
		Name:            lateCommitGraph,
		Nodes:           graph.Kinds{lazyReadKind},
		Edges:           graph.Kinds{lateCommitEdge},
		NodeConstraints: []graph.Constraint{{Field: "objectid", Type: graph.BTreeIndex}},
	}
}

// openLateCommitDatabase opens a driver on dsn, which the caller closes. Its
// default graph is not set yet.
func openLateCommitDatabase(t *testing.T, dsn string) *Driver {
	t.Helper()
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	pool, err := pg.NewPool(poolCfg)
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	t.Cleanup(pool.Close)
	db, err := dawgs.Open(context.Background(), DriverName, dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool})
	if err != nil {
		t.Fatalf("open bloodtrail: %v", err)
	}
	return db.(*Driver)
}

// seedLateCommitGraph asserts the schema and leaves lateCommitNodes nodes,
// whose ids it returns, and one lateCommitEdge between the first two.
func seedLateCommitGraph(t *testing.T, d *Driver) []graph.ID {
	t.Helper()
	ctx := context.Background()
	// The default graph is asserted last, and dawgs drops a constraint an
	// assertion does not declare.
	g := lateCommitSchema()
	if err := d.AssertSchema(ctx, graph.Schema{Graphs: []graph.Graph{g}, DefaultGraph: g}); err != nil {
		t.Fatalf("assert schema: %v", err)
	}
	if err := d.WipeGraph(ctx, nil); err != nil {
		t.Fatalf("wipe graph: %v", err)
	}
	var ids []graph.ID
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := 0; i < lateCommitNodes; i++ {
			n, err := tx.CreateNode(graph.NewProperties().Set("objectid", fmt.Sprintf("seed-%d", i)), lazyReadKind)
			if err != nil {
				return err
			}
			ids = append(ids, n.ID)
		}
		_, err := tx.CreateRelationshipByIDs(ids[0], ids[1], lateCommitEdge, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return ids
}

// openLateCommitDriver opens a driver on dsn over a freshly seeded graph, and
// closes it when the test ends.
func openLateCommitDriver(t *testing.T, dsn string) (*Driver, []graph.ID) {
	t.Helper()
	d := openLateCommitDatabase(t, dsn)
	t.Cleanup(func() { _ = d.Close(context.Background()) })
	return d, seedLateCommitGraph(t, d)
}

// lateCommitUpsert is the upsert BloodHound's ingest makes of a node.
func lateCommitUpsert(objectID string) graph.NodeUpdate {
	return graph.NodeUpdate{
		Node:               graph.PrepareNode(graph.NewProperties().Set("objectid", objectID), lazyReadKind),
		IdentityProperties: []string{"objectid"},
	}
}

// TestWriteThatCommitsAfterItsCallFailedReachesTheReplica: the connection is
// lost while PostgreSQL is committing, and the commit completes a second
// later. Whatever the write path, the replica that serves afterwards must
// hold what PostgreSQL holds; a batch that names its keys gets there without
// a rebuild, as any failed batch does.
func TestWriteThatCommitsAfterItsCallFailedReachesTheReplica(t *testing.T) {
	createNode := func(tx graph.Transaction) error {
		_, err := tx.CreateNode(graph.NewProperties().Set("objectid", "late"), lazyReadKind)
		return err
	}
	for _, tc := range []struct {
		name  string
		write func(ctx context.Context, d *Driver, ids []graph.ID) error
		// nodes and edges are the change PostgreSQL ends up with, checked so
		// the comparison is not between two replicas of nothing.
		nodes, edges int64
		rebuilds     bool
	}{
		{"batch upsert", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.BatchOperation(ctx, func(b graph.Batch) error { return b.UpdateNodeBy(lateCommitUpsert("late")) })
		}, 1, 0, false},
		{"batch node delete", func(ctx context.Context, d *Driver, ids []graph.ID) error {
			return d.BatchOperation(ctx, func(b graph.Batch) error { return b.DeleteNode(ids[0]) })
		}, -1, -1, false},
		{"batch edge create", func(ctx context.Context, d *Driver, ids []graph.ID) error {
			return d.BatchOperation(ctx, func(b graph.Batch) error {
				return b.CreateRelationship(&graph.Relationship{StartID: ids[1], EndID: ids[2], Kind: lateCommitEdge, Properties: graph.NewProperties()})
			})
		}, 0, 1, false},
		{"batch commit called by its delegate", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.BatchOperation(ctx, func(b graph.Batch) error {
				if err := b.UpdateNodeBy(lateCommitUpsert("late")); err != nil {
					return err
				}
				return b.Commit()
			})
		}, 1, 0, false},
		// dawgs reports no error at all for this one.
		{"batch query delete", func(ctx context.Context, d *Driver, ids []graph.ID) error {
			return d.BatchOperation(ctx, func(b graph.Batch) error {
				return b.Nodes().Filter(query.InIDs(query.NodeID(), ids[0])).Delete()
			})
		}, -1, -1, false},
		{"batch bulk create", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.BatchOperation(ctx, func(b graph.Batch) error {
				_, err := b.(graph.NodeBatchCreator).CreateNodes([]*graph.Node{graph.PrepareNode(graph.NewProperties().Set("objectid", "late"), lazyReadKind)})
				return err
			})
		}, 1, 0, true},
		{"transaction", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.WriteTransaction(ctx, createNode)
		}, 1, 0, true},
		{"transaction commit called by its delegate", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.WriteTransaction(ctx, func(tx graph.Transaction) error {
				if err := createNode(tx); err != nil {
					return err
				}
				return tx.Commit()
			})
		}, 1, 0, true},
		{"run", func(ctx context.Context, d *Driver, ids []graph.ID) error {
			return d.Run(ctx, "delete from node where id = "+ids[0].String(), nil)
		}, -1, -1, true},
		{"wipe", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.WipeGraph(ctx, createNode)
		}, 1 - lateCommitNodes, -1, true},
		{"nodes deleted by kind", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.DeleteNodesByKinds(ctx, graph.Kinds{lazyReadKind}, nil)
		}, -lateCommitNodes, -1, true},
		{"edges deleted by kind", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.DeleteRelationshipsByKinds(ctx, graph.Kinds{lateCommitEdge})
		}, 0, -1, true},
		{"write in a read transaction", func(ctx context.Context, d *Driver, _ []graph.ID) error {
			return d.ReadTransaction(ctx, createNode)
		}, 1, 0, true},
	} {
		t.Run(strings.ReplaceAll(tc.name, " ", "_"), func(t *testing.T) {
			ctx := context.Background()
			dsn := graphtest.PGAvailable(t)
			direct, err := pgxpool.New(ctx, dsn)
			if err != nil {
				t.Fatalf("direct pool: %v", err)
			}
			t.Cleanup(direct.Close)
			proxy, proxied := newLostConnectionProxy(t, dsn)
			d, ids := openLateCommitDriver(t, proxied)
			nodesBefore, edgesBefore := tableCounts(t, direct)
			if nodes, edges := servedCounts(t, d); nodes != nodesBefore || edges != edgesBefore {
				t.Fatalf("before the write the replica serves %d nodes and %d edges, PostgreSQL holds %d and %d", nodes, edges, nodesBefore, edgesBefore)
			}
			base := servedBase(t, d)

			gate := closeCommitGate(t, direct)
			outcome := make(chan error, 1)
			go func() { outcome <- tc.write(ctx, d, ids) }()
			gate.waitHeld(t)
			proxy.cut()
			// Long enough for a replica that does not wait for PostgreSQL to
			// have read its rows back, or loaded them all again, without the
			// write.
			time.AfterFunc(time.Second, gate.open)
			t.Logf("the call returned %v", <-outcome)
			gate.waitDone(t)

			nodesAfter, edgesAfter := tableCounts(t, direct)
			if nodesAfter != nodesBefore+tc.nodes || edgesAfter != edgesBefore+tc.edges {
				t.Fatalf("PostgreSQL went from %d nodes and %d edges to %d and %d, want a change of %d and %d: the write did not commit late and the test would be vacuous",
					nodesBefore, edgesBefore, nodesAfter, edgesAfter, tc.nodes, tc.edges)
			}
			if nodes, edges := servedCounts(t, d); nodes != nodesAfter || edges != edgesAfter {
				t.Errorf("the replica serves %d nodes and %d edges, PostgreSQL holds %d and %d", nodes, edges, nodesAfter, edgesAfter)
			}
			if !tc.rebuilds && servedBase(t, d) != base {
				t.Error("the failed batch cost a load of the graph, want none")
			}
		})
	}
}

// waitDone returns once every transaction the gate held has ended, which none
// does before something opens it.
func (g *commitGate) waitDone(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var writing int
		if err := g.pool.QueryRow(context.Background(),
			`select count(*) from pg_locks where locktype = 'relation' and mode = 'RowExclusiveLock' and pid <> pg_backend_pid()
			 and database = (select oid from pg_database where datname = current_database())
			 and relation::regclass::text ~ '^(node|edge)(_[0-9]+)?$'`).Scan(&writing); err != nil {
			t.Fatalf("read the open writers: %v", err)
		}
		if writing == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("a held transaction did not end within 20s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestCloseRightAfterALostWriteKeepsItForTheNextStart is a restart during an
// ingest: a batch loses its connection while PostgreSQL is committing its
// flush, and the driver is closed at once. The next start must serve that
// flush, from the snapshot file when the commit ended in time for the
// shutdown's save, and from PostgreSQL when it did not, even if the statement
// outlives the process.
func TestCloseRightAfterALostWriteKeepsItForTheNextStart(t *testing.T) {
	for _, tc := range []struct {
		name string
		// outlives keeps the commit held until the next start is loading.
		outlives bool
	}{{"the commit ends during the shutdown", false}, {"the commit outlives the process", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			t.Setenv("BLOODTRAIL_SNAPSHOT_DIR", dir)
			dsn := graphtest.PGAvailable(t)
			direct, err := pgxpool.New(ctx, dsn)
			if err != nil {
				t.Fatalf("direct pool: %v", err)
			}
			t.Cleanup(direct.Close)
			proxy, proxied := newLostConnectionProxy(t, dsn)
			d := openLateCommitDatabase(t, proxied)
			seedLateCommitGraph(t, d)
			servedCounts(t, d)

			gate := closeCommitGate(t, direct)
			outcome := make(chan error, 1)
			go func() {
				outcome <- d.BatchOperation(ctx, func(b graph.Batch) error { return b.UpdateNodeBy(lateCommitUpsert("late")) })
			}()
			gate.waitHeld(t)
			proxy.cut()
			if !tc.outlives {
				time.AfterFunc(time.Second, gate.open)
			}
			shutdown, cancel := context.WithCancel(ctx)
			cancel()
			if err := d.Close(shutdown); err != nil {
				t.Logf("Close: %v", err)
			}
			if err := <-outcome; err == nil {
				t.Error("the batch reported success although its connection was lost")
			}
			files, err := os.ReadDir(dir)
			if err != nil || (len(files) == 1) == tc.outlives {
				t.Fatalf("snapshot files after the shutdown: %v (error %v)", files, err)
			}

			next := openLateCommitDatabase(t, dsn)
			t.Cleanup(func() { _ = next.Close(ctx) })
			if err := next.SetDefaultGraph(ctx, lateCommitSchema()); err != nil {
				t.Fatalf("set the default graph: %v", err)
			}
			if tc.outlives {
				time.Sleep(500 * time.Millisecond)
				if _, serving := next.engine.Fresh(); serving {
					t.Error("the next start serves although the statement can still commit")
				}
				gate.open()
			}
			gate.waitDone(t)
			wantNodes, wantEdges := tableCounts(t, direct)
			if wantNodes != lateCommitNodes+1 {
				t.Fatalf("PostgreSQL holds %d nodes, want %d: the flush did not commit and the test would be vacuous", wantNodes, lateCommitNodes+1)
			}
			if nodes, edges := servedCounts(t, next); nodes != wantNodes || edges != wantEdges {
				t.Errorf("the next start serves %d nodes and %d edges, PostgreSQL holds %d and %d", nodes, edges, wantNodes, wantEdges)
			}
			// A load is counted just after it is served from.
			for deadline := time.Now().Add(5 * time.Second); tc.outlives && next.engine.RebuildCount() == 0 && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
			if loads := next.engine.RebuildCount(); (loads == 0) == tc.outlives {
				t.Errorf("the next start loaded the graph %d times from PostgreSQL", loads)
			}
		})
	}
}
