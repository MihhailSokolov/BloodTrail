// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/drivers/pg/query"
	"github.com/specterops/dawgs/graph"
)

// TestIdentityArbiterProbesDawgsOwnUpsert pins what identityArbiter rests on
// against the linked dawgs: its upsert of a node identified by one property
// inserts into the graph's node partition with exactly the ON CONFLICT target
// the probe plans. A dawgs that identified nodes some other way would fail
// here, before the probe could answer a question dawgs no longer asks.
func TestIdentityArbiterProbesDawgsOwnUpsert(t *testing.T) {
	g := model.Graph{ID: 3, Name: "g", Partitions: model.GraphPartitions{Node: model.GraphPartition{Name: "node_3"}}}
	for _, property := range []string{"distinguishedname", "objectid"} {
		statement := strings.ToLower(query.FormatNodeUpsert(g, []string{property}))
		if !strings.HasPrefix(statement, "insert into node_3 ") {
			t.Fatalf("dawgs' upsert by %s does not insert into the node partition: %s", property, statement)
		}
		if target := strings.ToLower(identityConflictTarget(property)); !strings.Contains(statement, target+" ") {
			t.Fatalf("dawgs' upsert by %s does not carry the conflict target %q: %s", property, target, statement)
		}
	}
}

// TestDawgsRefusesMixedIdentitySetsInOneUpsert pins the other half of what
// identityArbiter rests on: dawgs upserts every node of a flush in one
// statement with one conflict target, so it refuses to batch upserts that
// name different identity properties. Without that refusal one statement
// could carry nodes identified by another property than the one probed.
func TestDawgsRefusesMixedIdentitySetsInOneUpsert(t *testing.T) {
	kind := graph.StringKind("K")
	byObjectID := graph.NodeUpdate{
		Node:               graph.NewNode(0, graph.NewProperties().Set("objectid", "S-1"), kind),
		IdentityKind:       kind,
		IdentityProperties: []string{"objectid"},
	}
	byDN := graph.NodeUpdate{
		Node:               graph.NewNode(0, graph.NewProperties().Set("distinguishedname", "CN=X"), kind),
		IdentityKind:       kind,
		IdentityProperties: []string{"distinguishedname"},
	}
	for _, order := range [][2]graph.NodeUpdate{{byObjectID, byDN}, {byDN, byObjectID}} {
		batch := query.NewNodeUpdateBatch()
		if _, err := batch.Add(order[0]); err != nil {
			t.Fatalf("Add(%v): %v, want the first update accepted", order[0].IdentityProperties, err)
		}
		if _, err := batch.Add(order[1]); err == nil {
			t.Fatalf("Add(%v) after Add(%v) succeeded, want dawgs to refuse mixed identity properties",
				order[1].IdentityProperties, order[0].IdentityProperties)
		}
	}
}

// TestIsIdentityProperty pins the names read-back may write into its SQL.
func TestIsIdentityProperty(t *testing.T) {
	for name, want := range map[string]bool{
		"objectid": true, "distinguishedname": true, "a_1": true,
		"": false, "distinguishedName": false, "a'b": false, "a b": false, "a-b": false,
		strings.Repeat("a", 64): true, strings.Repeat("a", 65): false,
	} {
		if got := IsIdentityProperty(name); got != want {
			t.Errorf("IsIdentityProperty(%q) = %v, want %v", name, got, want)
		}
	}
}

// TestIdentityTripleKeysSortsByWhatResolved pins identityTripleKeys' three
// answers and that its fan-outs merge with rekeyedTripleKeys' into one query
// per (side, kind).
func TestIdentityTripleKeysSortsByWhatResolved(t *testing.T) {
	a := NodeIdentity{Property: "objectid", JSON: `"a"`}
	b := NodeIdentity{Property: "objectid", JSON: `"b"`}
	dn := NodeIdentity{Property: "distinguishedname", JSON: `"dn"`}
	dn2 := NodeIdentity{Property: "distinguishedname", JSON: `"dn2"`}
	identToIDs := map[NodeIdentity][]uint64{a: {1}, b: {2}}
	kinds := map[string]int16{"K": 7}
	k, unknown := graph.StringKind("K"), graph.StringKind("Unknown")

	pending := map[edgeKey]struct{}{}
	absent := map[tripleKey]struct{}{}
	fanouts, unnameable := identityTripleKeys(identToIDs, kinds, []EdgeTripleIdentityRef{
		{Start: a, End: b, Kind: k},        // both resolved: queried
		{Start: a, End: b, Kind: unknown},  // both resolved, kind never asserted: absent
		{Start: dn, End: b, Kind: k},       // end resolved: fan-out on end
		{Start: dn, End: dn2, Kind: k},     // neither: unnameable
		{Start: dn, End: b, Kind: unknown}, // one resolved, kind never asserted: unnameable
	}, pending, absent)

	if _, ok := pending[edgeKey{start: 1, end: 2, kind: 7}]; !ok || len(pending) != 1 {
		t.Fatalf("pending = %v, want the one resolved triple", pending)
	}
	if _, ok := absent[tripleKey{start: 1, end: 2, kindID: unresolvedTripleKind}]; !ok || len(absent) != 1 {
		t.Fatalf("absentTriples = %v, want the unresolved-kind triple", absent)
	}
	if want := []endpointFanout{{side: edgeEndSide, kindID: 7, ids: []uint64{2}}}; !reflect.DeepEqual(fanouts, want) {
		t.Fatalf("fanouts = %+v, want %+v", fanouts, want)
	}
	if unnameable != 2 {
		t.Fatalf("unnameable = %d, want 2", unnameable)
	}

	merged := mergeFanouts([]endpointFanout{{side: edgeEndSide, kindID: 7, ids: []uint64{5}}, {side: edgeStartSide, kindID: 7, ids: []uint64{9}}}, fanouts)
	want := []endpointFanout{{side: edgeStartSide, kindID: 7, ids: []uint64{9}}, {side: edgeEndSide, kindID: 7, ids: []uint64{2, 5}}}
	if !reflect.DeepEqual(merged, want) {
		t.Fatalf("mergeFanouts = %+v, want %+v", merged, want)
	}
}
