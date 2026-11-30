// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestApplyFallsBackWhenTheDefaultGraphIsNotTheViewsGraph: read-back reads
// the driver's current default graph, and the delta it builds is layered on
// the View, which holds one graph -- its base's. Should the two ever differ,
// staging rows of one graph into a replica of another would serve them, so
// Apply falls back instead. (A default-graph switch through the driver
// records a fallback of its own; this holds whatever made them differ.)
func TestApplyFallsBackWhenTheDefaultGraphIsNotTheViewsGraph(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	kind := graph.StringKind("GraphMismatchNode")
	var nodeID graph.ID
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		n, err := tx.CreateNode(graph.NewProperties().Set("objectid", "graph-mismatch"), kind)
		if err != nil {
			return err
		}
		nodeID = n.ID
		return nil
	}); err != nil {
		t.Fatalf("create node: %v", err)
	}
	graphModel, _ := pgDriver.DefaultGraph()

	eng, buf := newLogCapturingEngine(pgDriver, pool, "")
	defer stopEngineAndCloseWritePool(eng)
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}
	parkRebuildLoop(eng)

	// A View of another graph, as if the default graph had moved under it.
	other := snapshot.NewBuilder(graphModel.ID + 1)
	other.SetKinds(map[snapshot.KindID]string{})
	otherSnap, err := other.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	eng.snap.Store(snapshot.NewView(otherSnap))

	scope := NewWriteScope()
	scope.Changes().RecordNodeID(nodeID)
	eng.Apply(ctx, scope)

	if view, serving := eng.serveState(); serving {
		t.Fatalf("Apply staged graph %d's node into a View of graph %d and kept serving (%d nodes)", graphModel.ID, otherSnap.GraphID, view.NodeCount())
	}
	if logged := buf.String(); !strings.Contains(logged, "default graph") {
		t.Fatalf("the fallback does not name the graph mismatch:\n%s", logged)
	}
}
