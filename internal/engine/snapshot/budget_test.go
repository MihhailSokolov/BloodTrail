// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"
)

// budgetGraph is one graph as a load meets it: rows to stage.
type budgetGraph struct {
	name  string
	kinds map[KindID]string
	nodes []budgetNode
	edges []stagedEdge
}

type budgetNode struct {
	id    uint64
	kinds []KindID
	props string
}

// budgetGraphs are graphs whose finished size differs from the sum of their
// rows in every way it can: edges that are dropped, objectids that repeat,
// kinds in number, properties in number or in size, and nothing at all.
func budgetGraphs() []budgetGraph {
	rng := rand.New(rand.NewPCG(6, 2))
	node := func(id int, props string, kinds ...KindID) budgetNode {
		return budgetNode{id: uint64(id), kinds: kinds, props: props}
	}
	graphs := []budgetGraph{{name: "empty"}, {name: "one node", nodes: []budgetNode{node(7, "")}}}

	plain := budgetGraph{name: "plain", kinds: map[KindID]string{1: "User", 2: "Group", 3: "MemberOf"}}
	bare := budgetGraph{name: "no properties, no kinds"}
	dangling := budgetGraph{name: "most edges dangle", kinds: plain.kinds}
	repeated := budgetGraph{name: "one objectid for all"}
	manyKinds := budgetGraph{name: "a kind per node", kinds: map[KindID]string{}}
	manyNames := budgetGraph{name: "a property name per node"}
	large := budgetGraph{name: "large values"}
	for i := 1; i <= 400; i++ {
		plain.nodes = append(plain.nodes, node(i*3, fmt.Sprintf(`{"objectid":"S-1-5-21-%d","name":"USER%d","enabled":true,"spns":["a","b"]}`, i, i), KindID(1+i%2)))
		bare.nodes = append(bare.nodes, node(i, ""))
		dangling.nodes = append(dangling.nodes, node(i*3, `{"objectid":"x"}`, 1))
		repeated.nodes = append(repeated.nodes, node(i, `{"objectid":"same"}`))
		manyKinds.nodes = append(manyKinds.nodes, node(i, "", KindID(i)))
		manyKinds.kinds[KindID(i)] = fmt.Sprintf("Kind%d", i)
		manyNames.nodes = append(manyNames.nodes, node(i, fmt.Sprintf(`{"property-%d":1}`, i)))
		large.nodes = append(large.nodes, node(i, `{"description":"`+strings.Repeat("d", 2000)+`"}`))
	}
	for i := 1; i <= 3000; i++ {
		start, end := uint64(3*(1+rng.IntN(400))), uint64(3*(1+rng.IntN(400)))
		plain.edges = append(plain.edges, stagedEdge{id: uint64(i), start: start, end: end, kind: 3})
		bare.edges = append(bare.edges, stagedEdge{id: uint64(i), start: start / 3, end: end / 3, kind: 3})
		// Nine in ten name a node that does not exist, at either end or both.
		switch i % 10 {
		case 0:
		case 1, 2, 3:
			start++
		case 4, 5, 6:
			end++
		default:
			start, end = start+1, end+1
		}
		dangling.edges = append(dangling.edges, stagedEdge{id: uint64(i), start: start, end: end, kind: 3})
	}
	return append(graphs, plain, bare, dangling, repeated, manyKinds, manyNames, large)
}

// load stages g under a limit, as a load does, and builds it unless the budget
// ended it first.
func (g budgetGraph) load(t *testing.T, limit uint64) (*Snapshot, *BudgetError) {
	t.Helper()
	over := func(err error) *BudgetError {
		var budgetErr *BudgetError
		if err != nil && !errors.As(err, &budgetErr) {
			t.Fatalf("%s: %v is no *BudgetError", g.name, err)
		}
		return budgetErr
	}
	b := NewBuilder(1)
	b.SetKinds(g.kinds)
	budget := NewBudget(b, limit)
	for _, n := range g.nodes {
		if err := b.AddNode(n.id, n.kinds, []byte(n.props)); err != nil {
			t.Fatalf("%s: AddNode: %v", g.name, err)
		}
		if err := over(budget.NodeStaged()); err != nil {
			return nil, err
		}
	}
	for _, e := range g.edges {
		b.AddEdge(e.id, e.start, e.end, e.kind)
		if err := over(budget.EdgeStaged()); err != nil {
			return nil, err
		}
	}
	s, err := b.Build()
	if err != nil {
		t.Fatalf("%s: Build: %v", g.name, err)
	}
	return s, nil
}

// TestBudgetNeverEndsALoadThatFits: whatever the graph, a limit of exactly
// what the finished snapshot needs lets the load finish, and so does every
// larger one and no limit at all. Where the budget does end a load, the
// finished snapshot would have been over the limit.
func TestBudgetNeverEndsALoadThatFits(t *testing.T) {
	for _, g := range budgetGraphs() {
		s, err := g.load(t, 0)
		if err != nil {
			t.Fatalf("%s: ended without a limit: %v", g.name, err)
		}
		need := s.NeededBytes()
		for _, limit := range []uint64{need, need + 1, 2 * need} {
			if _, err := g.load(t, limit); err != nil {
				t.Errorf("%s needs %d bytes, but a limit of %d ended its load: %v", g.name, need, limit, err)
			}
		}
		for _, share := range []uint64{1, 10, 50, 90, 99} {
			limit := need * share / 100
			if _, err := g.load(t, limit); err != nil && (err.AtLeast <= limit || err.AtLeast > need || err.Limit != limit) {
				t.Errorf("%s needs %d bytes; under a limit of %d the budget reported %+v", g.name, need, limit, err)
			}
		}
	}
}

// TestBudgetEndsALoadEarly: the point of the budget is to stop reading long
// before the end. An ordinary graph is stopped soon after the rows staged are
// worth the limit, in the nodes or in the edges, whichever comes first. The
// graph with a kind per node is left out: much of its size is the kinds' node
// sets, which the budget does not count.
func TestBudgetEndsALoadEarly(t *testing.T) {
	for _, g := range budgetGraphs() {
		if len(g.nodes) < 2 || g.name == "a kind per node" {
			continue
		}
		s, _ := g.load(t, 0)
		need := s.NeededBytes()
		_, err := g.load(t, need/4)
		if err == nil {
			t.Errorf("%s: a limit of a quarter of the %d bytes needed did not end the load", g.name, need)
			continue
		}
		if err.Nodes+err.Edges > (len(g.nodes)+s.EdgeCount())*3/4 {
			t.Errorf("%s: a limit of a quarter of the need ended the load only after %d of %d nodes and %d of %d edges", g.name, err.Nodes, len(g.nodes), err.Edges, s.EdgeCount())
		}
	}
}

// TestSnapshotFileFloor: the bound read off a file is at most what the
// snapshot in it needs, and near it for an ordinary graph.
func TestSnapshotFileFloor(t *testing.T) {
	for _, g := range budgetGraphs() {
		s, _ := g.load(t, 0)
		path := filepath.Join(t.TempDir(), "graph.btsnap")
		if err := WriteSnapshotFile(path, s, Stamp{}); err != nil {
			t.Fatalf("%s: WriteSnapshotFile: %v", g.name, err)
		}
		floor, err := SnapshotFileFloor(path)
		if err != nil {
			t.Fatalf("%s: SnapshotFileFloor: %v", g.name, err)
		}
		read, _, err := ReadSnapshotFile(path)
		if err != nil {
			t.Fatalf("%s: ReadSnapshotFile: %v", g.name, err)
		}
		if need := read.NeededBytes(); floor > need || g.name == "plain" && floor < need*8/10 {
			t.Errorf("%s: the file promises %d bytes, the snapshot in it needs %d", g.name, floor, need)
		}
	}
}

// TestMinOverlayBytes ties the room kept for one write to what View.ApproxBytes
// charges for one: no write, whatever it does, is charged less, and the
// smallest is charged hardly more.
func TestMinOverlayBytes(t *testing.T) {
	for _, n := range []int{1, 63, 64, 1000, 20_000} {
		snap := approxChainBase(t, n)
		smallest := ^uint64(0)
		for name, write := range map[string]func(*SegmentBuilder){
			"an edge that was never there is gone": func(sb *SegmentBuilder) { sb.TombstoneEdge(1 << 40) },
			"an edge is gone":                      func(sb *SegmentBuilder) { sb.TombstoneEdge(1) },
			"a new edge":                           func(sb *SegmentBuilder) { sb.AddEdgeState(1<<40, 1, 1, 10) },
			"a node is gone":                       func(sb *SegmentBuilder) { sb.TombstoneNode(1) },
			"a node that was never there is gone":  func(sb *SegmentBuilder) { sb.TombstoneNode(1 << 40) },
			"a new node": func(sb *SegmentBuilder) {
				if err := sb.AddNodeState(1<<40, nil, nil); err != nil {
					t.Fatal(err)
				}
			},
			"a node changed": func(sb *SegmentBuilder) {
				if err := sb.AddNodeState(1, []KindID{1}, []byte(`{"a":1}`)); err != nil {
					t.Fatal(err)
				}
			},
		} {
			sb := &SegmentBuilder{}
			write(sb)
			grown := NewView(snap).WithSegment(sb.Build()).ApproxBytes() - snap.ApproxBytes()
			if grown < MinOverlayBytes(n) {
				t.Errorf("%d nodes, %s: the write is charged %d bytes, less than the %d kept for it", n, name, grown, MinOverlayBytes(n))
			}
			smallest = min(smallest, grown)
		}
		if smallest > MinOverlayBytes(n)*11/10 {
			t.Errorf("%d nodes: the smallest write is charged %d bytes, but only %d are kept for it", n, smallest, MinOverlayBytes(n))
		}
	}
}
