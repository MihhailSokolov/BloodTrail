// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// BloodHound v9.10.1's default traversal limits, which it hands dawgs v1.0.2
// as dawgs.Config.TraversalStateLimit and TraversalByteLimit.
const (
	bloodHoundTraversalStateLimit = 5_000_000
	bloodHoundTraversalByteLimit  = 2 * int64(size.Gibibyte)
)

// setBloodHoundTraversalLimits sets cfg's traversal limits to BloodHound
// v9.10.1's defaults where the linked dawgs.Config has them (v1.0.2 on), by
// name, so this file compiles against every dawgs version, and reports
// whether it did.
func setBloodHoundTraversalLimits(cfg *dawgs.Config) bool {
	v := reflect.ValueOf(cfg).Elem()
	state, bytes := v.FieldByName("TraversalStateLimit"), v.FieldByName("TraversalByteLimit")
	if !state.IsValid() || !bytes.IsValid() {
		return false
	}
	state.SetInt(bloodHoundTraversalStateLimit)
	bytes.SetInt(bloodHoundTraversalByteLimit)
	return true
}

// lazyReadNodes is how many nodes of lazyReadKind openLazyReadDriver seeds,
// named "n0" onwards.
const lazyReadNodes = 16

var lazyReadKind = graph.StringKind("LazyReadNode")

// openLazyReadDriver opens the driver as BloodHound opens it: over a pool
// with no session settings of its own and, under dawgs v1.0.2, with
// BloodHound v9.10.1's traversal limits, which make dawgs set them up and
// restore them on every transaction it opens. It seeds lazyReadNodes nodes
// and returns once the engine serves them. The driver and pool are closed
// when tb ends. A benchmark's driver logs nowhere, so no engine line lands in
// the middle of the benchmark's own output.
func openLazyReadDriver(tb testing.TB, dsn string) (*Driver, *pgxpool.Pool) {
	tb.Helper()
	ctx := context.Background()

	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		tb.Fatalf("parse dsn: %v", err)
	}
	pool, err := pg.NewPool(poolCfg)
	if err != nil {
		tb.Fatalf("new pool: %v", err)
	}
	tb.Cleanup(pool.Close)

	if _, benchmarking := tb.(*testing.B); benchmarking {
		setDefaultLogger(tb, slog.New(slog.DiscardHandler))
	}

	cfg := dawgs.Config{ConnectionString: dsn, GraphQueryMemoryLimit: size.Gibibyte, Pool: pool}
	tb.Logf("traversal limits configured: %v", setBloodHoundTraversalLimits(&cfg))

	db, err := dawgs.Open(ctx, DriverName, cfg)
	if err != nil {
		tb.Fatalf("open bloodtrail: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close(ctx) })
	d := db.(*Driver)

	if err := d.AssertSchema(ctx, graph.Schema{
		Graphs:       []graph.Graph{{Name: graphtest.GraphName, Nodes: graph.Kinds{lazyReadKind}}},
		DefaultGraph: graph.Graph{Name: graphtest.GraphName},
	}); err != nil {
		tb.Fatalf("assert schema: %v", err)
	}
	if err := d.WipeGraph(ctx, nil); err != nil {
		tb.Fatalf("wipe graph: %v", err)
	}
	if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
		for i := 0; i < lazyReadNodes; i++ {
			if _, err := tx.CreateNode(graph.NewProperties().Set("name", fmt.Sprintf("n%d", i)), lazyReadKind); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		tb.Fatalf("seed: %v", err)
	}
	// The rebuild loop Open started (the boot load, which the wipe's
	// fallback recovery joins) adopts first, ending it: still running, it
	// would load from pool while the tests below count pool acquisitions,
	// and adopt a View after RebuildNow's.
	deadline := time.Now().Add(time.Minute)
	for {
		if _, serving := d.engine.Fresh(); serving {
			break
		}
		if time.Now().After(deadline) {
			tb.Fatal("the engine's rebuild loop did not adopt a snapshot within a minute")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := d.engine.RebuildNow(ctx, "lazy_read_test"); err != nil {
		tb.Fatalf("RebuildNow: %v", err)
	}
	if _, serving := d.engine.Fresh(); !serving {
		tb.Fatal("the engine is not serving after a rebuild")
	}
	return d, pool
}

// lazyReadCount is a builder count of lazyReadKind, which the engine serves.
func lazyReadCount(tx graph.Transaction) (int64, error) {
	return tx.Nodes().Filter(query.Kind(query.Node(), lazyReadKind)).Count()
}

// TestLazyReadAgainstPostgreSQL runs reads through the driver opened as
// BloodHound opens it, under each kind of read transaction: a read the engine
// serves whole takes no pooled connection, and a read that mixes served and
// declined calls gets every answer right, the declined ones from PostgreSQL's
// transaction, opened on the first of them. A done context fails the first
// declined call with its own error without opening anything.
func TestLazyReadAgainstPostgreSQL(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	d, pool := openLazyReadDriver(t, dsn)

	for _, tc := range []struct {
		name    string
		options []graph.TransactionOption
	}{
		{"autocommit", nil},
		{"read committed", []graph.TransactionOption{isolationOption(pgx.ReadCommitted)}},
		{"repeatable read", []graph.TransactionOption{isolationOption(pgx.RepeatableRead)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acquired := pool.Stat().AcquireCount()
			if err := d.ReadTransaction(ctx, func(tx graph.Transaction) error {
				n, err := lazyReadCount(tx)
				if err == nil && n != lazyReadNodes {
					return fmt.Errorf("served count = %d, want %d", n, lazyReadNodes)
				}
				return err
			}, tc.options...); err != nil {
				t.Fatalf("served read: %v", err)
			}
			if got := pool.Stat().AcquireCount() - acquired; got != 0 {
				t.Fatalf("a read the engine served took %d pooled connections, want 0", got)
			}

			acquired = pool.Stat().AcquireCount()
			var declined int64
			var first *graph.Node
			if err := d.ReadTransaction(ctx, func(tx graph.Transaction) error {
				if n, err := lazyReadCount(tx); err != nil || n != lazyReadNodes {
					return fmt.Errorf("served count before the decline = (%d, %v)", n, err)
				}
				// Bound parameters are a shape the engine declines (reasonParams).
				result := tx.Query(fmt.Sprintf("MATCH (n:%s) WHERE n.name = $name RETURN count(n)", lazyReadKind), map[string]any{"name": "n3"})
				if !result.Next() {
					result.Close()
					return fmt.Errorf("declined count: no row: %v", result.Error())
				}
				scanErr := result.Scan(&declined)
				result.Close()
				if scanErr != nil {
					return scanErr
				}
				if n, err := lazyReadCount(tx); err != nil || n != lazyReadNodes {
					return fmt.Errorf("served count after the decline = (%d, %v)", n, err)
				}
				var err error
				first, err = tx.Nodes().Filter(query.And(
					query.Kind(query.Node(), lazyReadKind),
					query.Equals(query.NodeProperty("name"), "n5"),
				)).First()
				return err
			}, tc.options...); err != nil {
				t.Fatalf("mixed read: %v", err)
			}
			if declined != 1 {
				t.Fatalf("declined count = %d, want 1", declined)
			}
			if name, _ := first.Properties.Get("name").String(); name != "n5" {
				t.Fatalf("First = %v, want the node named n5", first.Properties)
			}
			if got := pool.Stat().AcquireCount() - acquired; got < 1 {
				t.Fatalf("a read with declined calls took %d pooled connections, want at least 1", got)
			}
		})
	}

	t.Run("done context", func(t *testing.T) {
		done, cancel := context.WithCancel(ctx)
		cancel()
		acquired := pool.Stat().AcquireCount()
		var declinedErr error
		err := d.ReadTransaction(done, func(tx graph.Transaction) error {
			_, declinedErr = lazyReadCount(tx)
			return declinedErr
		})
		if !errors.Is(declinedErr, context.Canceled) || !errors.Is(err, context.Canceled) {
			t.Fatalf("declined call = %v, ReadTransaction = %v, want the context's own error from both", declinedErr, err)
		}
		if got := pool.Stat().AcquireCount() - acquired; got != 0 {
			t.Fatalf("a read under a done context took %d pooled connections, want 0", got)
		}
	})
}

// BenchmarkServedReadTransaction measures a ReadTransaction the engine
// answers whole, through the driver opened as BloodHound opens it
// (openLazyReadDriver): one that runs nothing, and one that runs a builder
// count the engine serves. acquires/op counts the pooled connections each read
// took: a served read takes none.
func BenchmarkServedReadTransaction(b *testing.B) {
	dsn := os.Getenv(graphtest.TestPGEnv)
	if dsn == "" {
		b.Skipf("%s not set", graphtest.TestPGEnv)
	}
	ctx := context.Background()
	d, pool := openLazyReadDriver(b, dsn)

	for _, bc := range []struct {
		name     string
		delegate graph.TransactionDelegate
	}{
		{"empty", func(graph.Transaction) error { return nil }},
		{"count", func(tx graph.Transaction) error {
			n, err := lazyReadCount(tx)
			if err == nil && n != lazyReadNodes {
				return fmt.Errorf("count = %d, want %d", n, lazyReadNodes)
			}
			return err
		}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			acquired := pool.Stat().AcquireCount()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := d.ReadTransaction(ctx, bc.delegate); err != nil {
					b.Fatalf("ReadTransaction: %v", err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(pool.Stat().AcquireCount()-acquired)/float64(b.N), "acquires/op")
		})
	}
}
