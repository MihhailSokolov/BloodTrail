// SPDX-License-Identifier: Apache-2.0
package traverse

import (
	"errors"
	"math"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// chainView builds a straight 0->1->...->hops chain of one kind, the shape
// that makes a traversal's depth equal to its length.
func chainView(t *testing.T, hops int) *snapshot.View {
	t.Helper()
	b := snapshot.NewBuilder(1)
	for i := 0; i <= hops; i++ {
		if err := b.AddNode(uint64(i+1), []snapshot.KindID{1}, nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < hops; i++ {
		b.AddEdge(uint64(i+1), uint64(i+1), uint64(i+2), 1)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot.NewView(snap)
}

// TestDepthBeyondTheDistanceBufferDeclines pins that a search the bound lets
// run past what scratch.dist can represent is declined rather than answered.
// An int8 distance wraps negative past 127, and both strategies then produced
// wrong results rather than incomplete ones: strategy A pruned at the first
// hop and returned no path at all for a 128-hop chain that has one, and
// strategy B read a wrapped 0 as the seed's own distance and emitted paths
// beginning at an unrelated node. ErrTooLarge sends the query to PostgreSQL,
// which honors the bound.
func TestDepthBeyondTheDistanceBufferDeclines(t *testing.T) {
	view := chainView(t, 130)

	for _, depth := range []int{MaxRepresentableDepth + 1, 200, 1000, math.MaxInt32} {
		if _, err := AllShortestPaths(view, Query{
			Roots:     Endpoint{IDs: []snapshot.NodeID{0}},
			Terminals: Endpoint{IDs: []snapshot.NodeID{130}},
			MaxDepth:  depth,
			Limit:     10,
		}); !errors.Is(err, ErrTooLarge) {
			t.Errorf("MaxDepth %d: err = %v, want ErrTooLarge", depth, err)
		}
		// Strategy B (one unconstrained side) has to decline on the same
		// bound: this is where the wrapped distances fabricated paths.
		if _, err := AllShortestPaths(view, Query{
			Roots:    Endpoint{IDs: []snapshot.NodeID{0}},
			MaxDepth: depth,
			Limit:    10,
		}); !errors.Is(err, ErrTooLarge) {
			t.Errorf("MaxDepth %d, unconstrained terminals: err = %v, want ErrTooLarge", depth, err)
		}
	}

	// The deepest representable bound is still served, and correctly.
	paths, err := AllShortestPaths(view, Query{
		Roots:     Endpoint{IDs: []snapshot.NodeID{0}},
		Terminals: Endpoint{IDs: []snapshot.NodeID{127}},
		MaxDepth:  MaxRepresentableDepth,
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("MaxDepth %d: %v", MaxRepresentableDepth, err)
	}
	if len(paths) != 1 || len(paths[0].Nodes) != 128 || paths[0].Nodes[0] != 0 {
		t.Fatalf("deepest representable chain: got %d paths, first of %d nodes", len(paths), len(paths[0].Nodes))
	}
}

// TestEveryReturnedPathStartsAtARoot is the invariant the wrapped distances
// broke, checked over the depth range the engine actually serves: hydrate and
// interpret's path conversion both trust that a returned path begins at a node
// the query asked about.
func TestEveryReturnedPathStartsAtARoot(t *testing.T) {
	for _, hops := range []int{2, 15, 100, MaxRepresentableDepth} {
		view := chainView(t, hops)
		// Per pair, so every node down the chain is a terminal with a path
		// of its own; ModeAll would stop at the first hop.
		paths, err := AllShortestPaths(view, Query{
			Roots:    Endpoint{IDs: []snapshot.NodeID{0}},
			Mode:     ModeAllPerPair,
			MaxDepth: hops,
			Limit:    10000,
		})
		if err != nil {
			t.Fatalf("hops=%d: %v", hops, err)
		}
		if len(paths) != hops {
			t.Errorf("hops=%d: got %d paths, want %d", hops, len(paths), hops)
		}
		for _, p := range paths {
			if p.Nodes[0] != 0 {
				t.Fatalf("hops=%d: path starts at %d, not at the root: %v", hops, p.Nodes[0], p.Nodes)
			}
		}
	}
}

// TestUnboundedDepthSearchesTheWholeGraph: dawgs v1.0 has no hop cap, so the
// engine passes math.MaxInt32, and a bound past MaxRepresentableDepth is no
// reason to decline a search that ends sooner on its own. Over chains short
// enough, every strategy and mode answers exactly what a bound of the
// chain's own length does; over a cycle, the search still ends. (A BFS that
// still holds nodes at depth MaxRepresentableDepth declines whether or not
// they lead further, so the chains stop one hop short of it.)
func TestUnboundedDepthSearchesTheWholeGraph(t *testing.T) {
	for _, hops := range []int{17, 100, MaxRepresentableDepth - 1} {
		view := chainView(t, hops)
		for _, mode := range []Mode{ModeOne, ModeAll, ModeAllPerPair} {
			pair, err := AllShortestPaths(view, Query{
				Roots:     Endpoint{IDs: []snapshot.NodeID{0}},
				Terminals: Endpoint{IDs: []snapshot.NodeID{snapshot.NodeID(hops)}},
				Mode:      mode,
				MaxDepth:  math.MaxInt32,
			})
			if err != nil || len(pair) != 1 || len(pair[0].Nodes) != hops+1 {
				t.Fatalf("hops=%d mode=%v pair: %d paths, err %v; want the one %d-hop path", hops, mode, len(pair), err, hops)
			}
		}
		// Strategy B: one BFS from the root reaches every node.
		paths, err := AllShortestPaths(view, Query{
			Roots:    Endpoint{IDs: []snapshot.NodeID{0}},
			Mode:     ModeAllPerPair,
			MaxDepth: math.MaxInt32,
			Limit:    10000,
		})
		if err != nil || len(paths) != hops {
			t.Fatalf("hops=%d unconstrained terminals: %d paths, err %v; want %d", hops, len(paths), err, hops)
		}
	}

	// A 200-node cycle: the BFS settles every node once and stops at 199 hops
	// from the root, past what an int8 holds, so it declines; a 100-node one
	// is answered, every node at its distance along the cycle.
	cycle := func(n int) *snapshot.View {
		b := snapshot.NewBuilder(1)
		for i := 0; i < n; i++ {
			if err := b.AddNode(uint64(i+1), []snapshot.KindID{1}, nil); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < n; i++ {
			b.AddEdge(uint64(i+1), uint64(i+1), uint64((i+1)%n+1), 1)
		}
		snap, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		return snapshot.NewView(snap)
	}
	if _, err := AllShortestPaths(cycle(200), Query{Roots: Endpoint{IDs: []snapshot.NodeID{0}}, MaxDepth: math.MaxInt32}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("200-node cycle: err = %v, want ErrTooLarge", err)
	}
	paths, err := AllShortestPaths(cycle(100), Query{Roots: Endpoint{IDs: []snapshot.NodeID{0}}, Mode: ModeAllPerPair, MaxDepth: math.MaxInt32})
	if err != nil || len(paths) != 99 {
		t.Fatalf("100-node cycle: %d paths, err %v; want 99", len(paths), err)
	}
}

// TestPairSearchCutAtTheDistanceBufferDeclines covers strategy A's
// per-pair search (pairPaths, behind ModeOne and ModeAllPerPair) and its
// ModeAll search: with the bound past MaxRepresentableDepth, a pair whose
// shortest path is longer than that is not answered "no path" -- the search
// stopped at what scratch.dist holds, not at the bound -- but declined. A
// pair exactly MaxRepresentableDepth hops apart is still served.
func TestPairSearchCutAtTheDistanceBufferDeclines(t *testing.T) {
	long := chainView(t, 130)
	edge := chainView(t, MaxRepresentableDepth)

	for _, mode := range []Mode{ModeOne, ModeAllPerPair, ModeAll} {
		for _, bound := range []int{MaxRepresentableDepth + 1, math.MaxInt32} {
			if paths, err := AllShortestPaths(long, Query{
				Roots:     Endpoint{IDs: []snapshot.NodeID{0}},
				Terminals: Endpoint{IDs: []snapshot.NodeID{130}},
				Mode:      mode,
				MaxDepth:  bound,
			}); !errors.Is(err, ErrTooLarge) {
				t.Errorf("mode %v, bound %d, 130 hops: (%d paths, %v), want ErrTooLarge", mode, bound, len(paths), err)
			}

			paths, err := AllShortestPaths(edge, Query{
				Roots:     Endpoint{IDs: []snapshot.NodeID{0}},
				Terminals: Endpoint{IDs: []snapshot.NodeID{MaxRepresentableDepth}},
				Mode:      mode,
				MaxDepth:  bound,
			})
			if err != nil || len(paths) != 1 || len(paths[0].Nodes) != MaxRepresentableDepth+1 {
				t.Errorf("mode %v, bound %d, %d hops: (%d paths, %v), want the one path", mode, bound, MaxRepresentableDepth, len(paths), err)
			}
		}
	}
}
