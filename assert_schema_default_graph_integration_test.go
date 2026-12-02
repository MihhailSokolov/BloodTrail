// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"fmt"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestAssertSchemaCannotRetargetTheDefaultGraph pins why AssertSchema is
// left promoted, not overridden like SetDefaultGraph: it cannot change which
// graph the replica mirrors. dawgs' pg driver records its default graph once
// (SchemaManager.setDefaultGraph returns early once one is set, in every
// supported version), and the replica is loaded only once that has happened,
// so a later AssertSchema naming another default graph changes neither the
// driver's default graph nor what the engine serves. A dawgs version that
// made the default graph reassignable would fail this test, and AssertSchema
// would then need SetDefaultGraph's treatment.
func TestAssertSchemaCannotRetargetTheDefaultGraph(t *testing.T) {
	ctx := context.Background()
	d, _ := openLazyReadDriver(t, graphtest.PGAvailable(t))
	const other = "bloodtrail_test_assert_schema_other"

	if err := d.AssertSchema(ctx, graph.Schema{
		Graphs:       []graph.Graph{{Name: other}},
		DefaultGraph: graph.Graph{Name: other},
	}); err != nil {
		t.Fatalf("AssertSchema naming another default graph: %v", err)
	}

	if g, ok := d.DefaultGraph(); !ok || g.Name != graphtest.GraphName {
		t.Fatalf("default graph after AssertSchema = (%q, %v), want %q unchanged", g.Name, ok, graphtest.GraphName)
	}
	if _, serving := d.engine.Fresh(); !serving {
		t.Fatal("the engine stopped serving after AssertSchema")
	}
	var n int64
	if err := d.ReadTransaction(ctx, func(tx graph.Transaction) (err error) {
		n, err = lazyReadCount(tx)
		return err
	}); err != nil || n != lazyReadNodes {
		t.Fatalf("count after AssertSchema = (%d, %v), want (%d, nil)", n, err, lazyReadNodes)
	}
}

// TestSetDefaultGraphCannotRetargetTheDefaultGraph is the same pin for
// SetDefaultGraph, whose override settles a call that kept the default graph
// as a write with no effect (no fallback, so the snapshot file survives a
// start with BloodHound's migrations disabled). That is sound only while
// dawgs ignores a SetDefaultGraph once a default is set. A dawgs version
// that honoured it would fail here first; the override would then record its
// fallback, since the default graph after the call would differ.
func TestSetDefaultGraphCannotRetargetTheDefaultGraph(t *testing.T) {
	ctx := context.Background()
	d, pool := openLazyReadDriver(t, graphtest.PGAvailable(t))
	const other = "bloodtrail_test_set_default_graph_other"

	// The other graph must exist: SetDefaultGraph only selects one. A fresh
	// driver with no default graph yet creates it in every dawgs version
	// (dawgs v0.x's AssertSchema leaves non-default graphs alone).
	if err := pg.NewDriver(size.Gibibyte, pool).AssertSchema(ctx, graph.Schema{DefaultGraph: graph.Graph{Name: other}}); err != nil {
		t.Fatalf("AssertSchema creating %s: %v", other, err)
	}
	applied := d.engine.ApplyCount()

	if err := d.SetDefaultGraph(ctx, graph.Graph{Name: other}); err != nil {
		t.Fatalf("SetDefaultGraph naming another graph: %v", err)
	}

	if g, ok := d.DefaultGraph(); !ok || g.Name != graphtest.GraphName {
		t.Fatalf("default graph after SetDefaultGraph = (%q, %v), want %q unchanged", g.Name, ok, graphtest.GraphName)
	}
	if _, serving := d.engine.Fresh(); !serving {
		t.Fatal("the engine stopped serving after a SetDefaultGraph that changed nothing")
	}
	if d.engine.ApplyCount() != applied {
		t.Fatal("a SetDefaultGraph that changed nothing was applied (with a fallback)")
	}
}

// TestSetDefaultGraphKeepingADefaultNoViewMirrorsFallsBack: a SetDefaultGraph
// that kept the default graph settles as a write with no effect only while
// the published view was loaded from that graph (Engine.ViewGraphMatches).
// A view of any other graph -- a state no supported dawgs can reach, stood in
// for here by a backend that reports a kept default with another id -- must
// be applied with a fallback, so the replica is rebuilt from the default
// graph rather than kept.
func TestSetDefaultGraphKeepingADefaultNoViewMirrorsFallsBack(t *testing.T) {
	ctx := context.Background()
	d, _ := openLazyReadDriver(t, graphtest.PGAvailable(t))
	view, serving := d.engine.Fresh()
	if !serving {
		t.Fatal("the engine is not serving")
	}

	other := model.Graph{ID: view.Base().GraphID + 1000, Name: "other"}
	keptOther := &defaultGraphBackend{graphs: map[string]model.Graph{other.Name: other}, current: other, has: true}
	retargeted := &Driver{engine: d.engine, pgOverride: keptOther}

	applied := d.engine.ApplyCount()
	if err := retargeted.SetDefaultGraph(ctx, graph.Graph{Name: other.Name}); err != nil {
		t.Fatalf("SetDefaultGraph: %v", err)
	}
	if d.engine.ApplyCount() != applied+1 {
		t.Fatal("a kept default graph the published view was not loaded from settled without a fallback")
	}
}

// blockingDefaultGraphBackend is a defaultGraphBackend whose SetDefaultGraph
// signals entered and then waits for release, holding the call open.
type blockingDefaultGraphBackend struct {
	*defaultGraphBackend
	entered, release chan struct{}
}

func (b *blockingDefaultGraphBackend) SetDefaultGraph(ctx context.Context, schema graph.Graph) error {
	close(b.entered)
	<-b.release
	return b.defaultGraphBackend.SetDefaultGraph(ctx, schema)
}

// TestSetDefaultGraphKeptOpenHoldsOffCleanPoints: a SetDefaultGraph that
// keeps the default graph settles through resolveAbandonedWrite, with no
// Apply, once dawgs' call has returned. Until then it is a write open like
// any other -- ensureBumped counts it before the call -- so an Apply that
// ends meanwhile makes no clean point: a clean point pairs a snapshot with
// the View only when every write that could have committed is accounted for
// (cleanpoint.go), and a write settled without an Apply is sound to retire
// only once it has provably committed nothing. Once it is settled, the next
// quiet Apply makes a clean point again.
func TestSetDefaultGraphKeptOpenHoldsOffCleanPoints(t *testing.T) {
	ctx := context.Background()
	d, _ := openLazyReadDriver(t, graphtest.PGAvailable(t))
	view, serving := d.engine.Fresh()
	if !serving {
		t.Fatal("the engine is not serving")
	}
	written := 0
	write := func(what string) {
		t.Helper()
		written++
		if err := d.WriteTransaction(ctx, func(tx graph.Transaction) error {
			_, err := tx.CreateNode(graph.NewProperties().Set("name", fmt.Sprintf("kept-%d", written)), lazyReadKind)
			return err
		}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}

	before := d.engine.CleanPointStats().Made
	write("a write with nothing else open")
	made := d.engine.CleanPointStats().Made
	if made != before+1 {
		t.Fatalf("a write with nothing else open made %d clean point(s), want 1: the fixture shows nothing", made-before)
	}

	kept := model.Graph{ID: view.Base().GraphID, Name: graphtest.GraphName}
	backend := &blockingDefaultGraphBackend{
		defaultGraphBackend: &defaultGraphBackend{graphs: map[string]model.Graph{kept.Name: kept}, current: kept, has: true},
		entered:             make(chan struct{}),
		release:             make(chan struct{}),
	}
	keeper := &Driver{engine: d.engine, pgOverride: backend}
	applied := d.engine.ApplyCount()
	done := make(chan error, 1)
	go func() { done <- keeper.SetDefaultGraph(ctx, graph.Graph{Name: kept.Name}) }()
	<-backend.entered

	write("a write while SetDefaultGraph is open")
	if got := d.engine.CleanPointStats().Made; got != made {
		close(backend.release)
		<-done
		t.Fatalf("an Apply made a clean point while a SetDefaultGraph was still open (%d made, want %d)", got, made)
	}

	close(backend.release)
	if err := <-done; err != nil {
		t.Fatalf("SetDefaultGraph: %v", err)
	}
	if got := d.engine.ApplyCount(); got != applied+1 {
		t.Fatalf("Apply ran %d time(s) beside the one write, want none for a SetDefaultGraph that kept the default graph", got-applied-1)
	}
	if _, serving := d.engine.Fresh(); !serving {
		t.Fatal("the engine stopped serving after a SetDefaultGraph that kept the default graph")
	}

	write("a write once SetDefaultGraph has settled")
	if got := d.engine.CleanPointStats().Made; got != made+1 {
		t.Fatalf("the first quiet write after SetDefaultGraph settled made %d clean point(s), want 1", got-made)
	}
}
