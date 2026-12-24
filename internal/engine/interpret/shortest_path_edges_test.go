// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"fmt"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// shortestPathHub is root -E-> hub -E-> n terminals, preceded in the hub's
// adjacency by one edge of another kind to each terminal, so a lookup by
// target alone finds the wrong edge. Edge ids are 1 for the root's and
// 1000000+i (F) and 2000000+i (E) for terminal i's.
func shortestPathHub(t *testing.T, n int, overlay bool) *snapshot.View {
	t.Helper()
	const (
		root, hub, term snapshot.KindID = 1, 2, 3
		relF, relE      snapshot.KindID = 10, 11
	)
	kinds := map[snapshot.KindID]string{root: "Root", hub: "Hub", term: "Term", relF: "F", relE: "E"}
	nodes := []execNodeSpec{{1, []snapshot.KindID{root}, nil}, {2, []snapshot.KindID{hub}, nil}}
	edges := []execEdgeSpec{{1, 1, 2, relE}}
	for i := 0; i < n; i++ {
		id := uint64(10 + i)
		nodes = append(nodes, execNodeSpec{id, []snapshot.KindID{term}, nil})
		edges = append(edges, execEdgeSpec{uint64(1000000 + i), 2, id, relF}, execEdgeSpec{uint64(2000000 + i), 2, id, relE})
	}
	view := buildExecSnapshot(t, kinds, nodes, edges)
	if !overlay {
		return view
	}
	// One more F edge is enough to put the whole view behind the overlay.
	var segment snapshot.SegmentBuilder
	for id, name := range kinds {
		segment.AddKind(id, name)
	}
	segment.AddEdgeState(3000000, 1, 10, relF)
	return view.WithSegment(segment.Build())
}

// TestShortestPathEdgesAreResolvedOnce: returning a shortest path looks up
// the edge behind each of its hops in the source's adjacency. Every path
// below leaves the same hub, so a scan per path costs the square of the hub's
// fan-out. The scan is shared, and charged: naming the path adds at least the
// slots of the two nodes the paths leave, and no more than a few times that.
func TestShortestPathEdgesAreResolvedOnce(t *testing.T) {
	const terminals = 3000
	const slots = 1 + 2*terminals // the root's edge and the hub's
	for _, overlay := range []bool{false, true} {
		t.Run(fmt.Sprintf("overlay=%v", overlay), func(t *testing.T) {
			snap := shortestPathHub(t, terminals, overlay)
			env := &Env{Dialect: dialect.V1, Snap: snap}
			run := func(query string) (*ResultSet, int64) {
				t.Helper()
				meter := &workMeter{budget: engineBudgets}
				rs, err := runQuery(env, planUnder(t, snap, dialect.V1, query), meter)
				if err != nil {
					t.Fatalf("runQuery(%q): %v", query, err)
				}
				if len(rs.Rows) != terminals {
					t.Fatalf("runQuery(%q): %d rows, want %d", query, len(rs.Rows), terminals)
				}
				return rs, meter.work
			}

			_, unnamed := run(`MATCH shortestPath((u:Root)-[:E*1..]->(c:Term)) RETURN c`)
			rs, named := run(`MATCH p = shortestPath((u:Root)-[:E*1..]->(c:Term)) RETURN p`)
			if added := named - unnamed; added < slots || added > 3*slots {
				t.Errorf("naming the path added %d work units, want between %d (the slots scanned) and %d", added, slots, 3*slots)
			}

			for _, row := range rs.Rows {
				path := row[0].Path
				if path == nil || len(path.Edges) != 2 {
					t.Fatalf("row %v is not a two-hop path", row)
				}
				terminal := snap.GraphID(path.Nodes[2])
				first, second := path.Edges[0].DatabaseID(snap), path.Edges[1].DatabaseID(snap)
				if want := 2000000 + terminal - 10; first != 1 || second != want {
					t.Fatalf("path to node %d walks edges %d, %d, want 1, %d", terminal, first, second, want)
				}
			}
		})
	}
}
