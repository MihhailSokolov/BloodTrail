// SPDX-License-Identifier: Apache-2.0

//go:build integration

package bloodtrail

import (
	"context"
	"testing"

	"github.com/specterops/dawgs/graph"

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
