// SPDX-License-Identifier: Apache-2.0

package recognize

import (
	"math"
	"testing"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
)

// TestIDsAboveInt64AreNotRecognized pins that a graph.ID or uint64 id above
// math.MaxInt64 -- BloodHound's only way to one is a negative int64 id
// converted to graph.ID -- makes every recognizer decline. PostgreSQL's
// query cannot even be sent for it (pgx refuses to encode such a value as an
// int8 parameter, and the call fails), while the engine would have treated
// the id as one no node has and served an empty or partial answer. An int64
// id is sent as it is, negative or not, and matches no row in PostgreSQL
// just as it matches no node in the replica, so it stays recognized; so does
// the largest id that fits.
func TestIDsAboveInt64AreNotRecognized(t *testing.T) {
	huge := graph.ID(math.MaxUint64)
	largest := graph.ID(math.MaxInt64)
	kind := graph.StringKind("User")

	for _, tc := range []struct {
		name string
		crit graph.Criteria
		want bool
	}{
		{"node id = huge", query.And(query.Kind(query.Node(), kind), query.Equals(query.NodeID(), huge)), false},
		{"node id = uint64 huge", query.And(query.Kind(query.Node(), kind), query.Equals(query.NodeID(), uint64(math.MaxUint64))), false},
		{"node id in [huge, 1]", query.And(query.Kind(query.Node(), kind), query.InIDs(query.NodeID(), huge, 1)), false},
		{"node id in uint64 [huge]", query.And(query.Kind(query.Node(), kind), query.In(query.NodeID(), []uint64{math.MaxUint64})), false},
		{"node id in []any [huge]", query.And(query.Kind(query.Node(), kind), query.In(query.NodeID(), []any{huge})), false},
		{"node id = largest", query.And(query.Kind(query.Node(), kind), query.Equals(query.NodeID(), largest)), true},
		{"node id = int64 -1", query.And(query.Kind(query.Node(), kind), query.Equals(query.NodeID(), int64(-1))), true},
		{"node id in int64 [-1]", query.And(query.Kind(query.Node(), kind), query.In(query.NodeID(), []int64{-1})), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := FromNodeCriteria(tc.crit); ok != tc.want {
				t.Fatalf("FromNodeCriteria ok = %v, want %v", ok, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name string
		crit graph.Criteria
		want bool
	}{
		{"start id = huge", query.Equals(query.StartID(), huge), false},
		{"end id in [1, huge]", query.InIDs(query.EndID(), 1, huge), false},
		{"start id = largest", query.Equals(query.StartID(), largest), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := FromRelCriteria(tc.crit); ok != tc.want {
				t.Fatalf("FromRelCriteria ok = %v, want %v", ok, tc.want)
			}
		})
	}

	path := func(start graph.ID) graph.Criteria {
		return query.And(query.Equals(query.StartID(), start), query.Equals(query.EndID(), graph.ID(2)))
	}
	if _, ok := FromCriteria(path(huge)); ok {
		t.Fatal("FromCriteria recognized a path query from an id above int64")
	}
	if _, ok := FromCriteria(path(largest)); !ok {
		t.Fatal("FromCriteria declined a path query from the largest int64 id")
	}

	if _, ok := literalToID(&cypher.Literal{Value: huge}); ok {
		t.Fatal("literalToID accepted an id above int64")
	}
}
