// SPDX-License-Identifier: Apache-2.0
package traverse

import "github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"

// bfsFrom runs a full kind-filtered BFS from seed over the chosen direction
// (forward = Out-CSR, !forward = In-CSR), capped at maxDepth and never past
// MaxRepresentableDepth, writing distances into sc. It resets sc first, so sc
// holds exactly this run's distances on return: dist[seed] == 0, and every
// reached node's distance is its hop count from seed. Returns the deepest
// level reached (0 if nothing beyond seed was reached): when that equals the
// depth the search stopped at, nodes were still left to expand.
//
// kinds nil means every kind is allowed (Query.Kinds' own doc) -- every
// kinds.Has(k) consumption site in this file (there are five, across
// bfsFrom, enumerate, pairShortest, and pairEnumerate) guards it with
// kinds != nil first, rather than requiring a fully-populated SetAll mask
// sized to some ceiling: a ceiling sized off the base snapshot alone cannot
// represent a kind a delta segment introduces after the base was built (see
// AllShortestPaths' own doc for the bug this used to cause).
//
// Each level is charged to work once it is expanded: one unit per node
// expanded and one per adjacency slot inspected. A charge past the limit
// stops the search there, so sc then holds a partial BFS, and the caller
// must check work.err() before reading it.
func bfsFrom(s *snapshot.View, seed snapshot.NodeID, forward bool, kinds *snapshot.KindMask, maxDepth int, sc *scratch, work *searchWork) int {
	deepest, _ := bfsFromFrontier(s, seed, forward, kinds, maxDepth, sc, work)
	return deepest
}

// bfsFromFrontier is bfsFrom that also returns the last level it reached:
// the nodes first found at depth deepest, in the order the search found them
// (empty when nothing beyond seed was reached). When deepest is below the
// depth the search was capped at, the graph ran out first and nothing lies
// deeper. strategyLevels reads one level at a time off it.
func bfsFromFrontier(s *snapshot.View, seed snapshot.NodeID, forward bool, kinds *snapshot.KindMask, maxDepth int, sc *scratch, work *searchWork) (int, []snapshot.NodeID) {
	sc.reset()
	sc.set(seed, 0)

	frontier := []snapshot.NodeID{seed}
	last := []snapshot.NodeID(nil)
	deepest := 0
	if maxDepth > MaxRepresentableDepth {
		maxDepth = MaxRepresentableDepth
	}

	for d := 0; d < maxDepth && len(frontier) > 0; d++ {
		var next []snapshot.NodeID
		spent := int64(len(frontier))
		for _, u := range frontier {
			visit := func(w snapshot.NodeID, k snapshot.KindID) {
				if kinds != nil && !kinds.Has(k) {
					return
				}
				if _, seen := sc.get(w); seen {
					return
				}
				sc.set(w, int8(d+1))
				next = append(next, w)
			}
			if ns, ks, ok := cleanAdjacency(s, u, forward); ok {
				spent += int64(len(ns))
				for i, w := range ns {
					visit(w, ks[i])
				}
			} else {
				spent += int64(walkAdjacency(s, u, forward, visit))
			}
		}
		if len(next) > 0 {
			deepest = d + 1
			last = next
		}
		frontier = next
		if work.charge(spent) != nil {
			break
		}
	}

	return deepest, last
}

// enumerate collects every path whose every hop satisfies the strictly-
// decreasing distance requirement against distBuf, ending at distance 0.
// Direction is controlled by forward:
//
//   - forward == true: `from` is the path's root. distBuf must hold
//     distances TO the destination (produced by a reverse bfsFrom over the
//     In-CSR). The walk follows Out-adjacency from `from`, requiring
//     distBuf.get(w) == distBuf.get(u)-1 at each hop u -> w, so nodes are
//     visited in root-to-destination order and appended to the output
//     as-is.
//   - forward == false: `from` is the path's destination. distBuf must hold
//     distances FROM the root (produced by a forward bfsFrom over the
//     Out-CSR). The walk follows In-adjacency from `from` — i.e. it walks
//     the graph's real edges backward, from destination toward root — so
//     nodes are visited in destination-to-root order; each completed walk is
//     reversed as it is stored so the emitted Path is always
//     root-to-destination.
//
// Adds to sink, stopping when the sink holds cap paths (cap<=0: unbounded)
// or budget.add fails. cap is an absolute target against the sink's
// cumulative path count across every call a strategy makes into it, not a
// per-call delta -- see pathCap.
//
// It walks the chosen adjacency with an explicit stack in place of
// recursion; the strictly-decreasing distance requirement makes the
// explored state space acyclic even when the underlying graph has cycles,
// so no separate visited-set is needed. Parallel edges admitted under
// different allowed kinds are pushed as distinct stack entries and so
// produce distinct output paths. A stack entry is one frame -- a node, the
// kind that reached it, its depth -- rather than a copy of the partial path
// it ends: walk/walkKinds hold that path, truncated back to the popped
// frame's depth (see frame).
//
// Each popped frame is charged to work, one unit plus one per adjacency slot
// inspected from it, in workTally's batches; past the limit the walk stops
// with ErrWorkLimit.
func enumerate(s *snapshot.View, from snapshot.NodeID, distBuf *scratch, kinds *snapshot.KindMask, cap int, budget *memBudget, sink *pathSink, forward bool, work *searchWork) error {
	stack := append(sink.stack[:0], frame{node: from})
	walk, walkKinds := sink.walk[:0], sink.walkKinds[:0]
	tally := workTally{w: work}
	var err error

	for len(stack) > 0 {
		if err = tally.add(1); err != nil {
			break
		}
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		d := int(cur.depth)
		walk = append(walk[:d], cur.node)
		if d > 0 {
			walkKinds = append(walkKinds[:d-1], cur.kind)
		} else {
			walkKinds = walkKinds[:0]
		}

		u := cur.node
		du, ok := distBuf.get(u)
		if !ok {
			continue
		}

		if du == 0 {
			if len(walk) < 2 {
				// from == the other endpoint: no zero-length path is produced.
				continue
			}
			if err = budget.add(uint64(len(walk))*12 + 48); err != nil {
				break
			}
			sink.add(walk, walkKinds, !forward)
			if cap > 0 && sink.n == cap {
				break
			}
			continue
		}

		visit := func(w snapshot.NodeID, k snapshot.KindID) {
			if kinds != nil && !kinds.Has(k) {
				return
			}
			dw, ok := distBuf.get(w)
			if !ok || dw != du-1 {
				return
			}
			stack = append(stack, frame{node: w, kind: k, depth: uint16(d + 1)})
		}
		var slots int
		if ns, ks, ok := cleanAdjacency(s, u, forward); ok {
			slots = len(ns)
			for i, w := range ns {
				visit(w, ks[i])
			}
		} else {
			slots = walkAdjacency(s, u, forward, visit)
		}
		if err = tally.add(int64(slots)); err != nil {
			break
		}
	}
	if ferr := tally.flush(); err == nil {
		err = ferr
	}

	sink.stack, sink.walk, sink.walkKinds = stack, walk, walkKinds
	return err
}

// reverseNodes reverses ns in place.
func reverseNodes(ns []snapshot.NodeID) {
	for i, j := 0, len(ns)-1; i < j; i, j = i+1, j-1 {
		ns[i], ns[j] = ns[j], ns[i]
	}
}

// reverseKinds reverses ks in place.
func reverseKinds(ks []snapshot.KindID) {
	for i, j := 0, len(ks)-1; i < j; i, j = i+1, j-1 {
		ks[i], ks[j] = ks[j], ks[i]
	}
}

// pairShortest finds D = length of the shortest r->t path (kind-filtered),
// or -1 if none exists within maxDepth. r == t always yields -1: like
// enumerate, this package never produces zero-length paths, even when r
// sits on a cycle back to itself.
//
// The search never goes past MaxRepresentableDepth. cut reports that it
// stopped there with no path found, both frontiers still holding nodes and
// maxDepth past it: the answer is then unknown rather than -1, and the
// caller must decline (ErrTooLarge).
//
// Phase 1 is a bidirectional meet-in-the-middle search that alternately
// expands whichever frontier is currently smaller — forward from r over
// Out-CSR, backward from t over In-CSR — one level at a time. It keeps its
// own two scratches for this: scF for forward distances, scTmp for
// backward distances, so it never touches scT. Whenever a level's
// expansion settles a node the other side had already marked, the two
// sides' distances sum to a candidate for D. After finishing a level, the
// search keeps going only while the levels explored so far
// (levelsF+levelsB) are still less than min(D, maxDepth): once that sum
// reaches D, every node on a path shorter than D has necessarily already
// been settled by both sides (its position along any such path splits into
// a forward part and a backward part that together sum to less than D, so
// each part individually fits within the levels already expanded), so no
// further expansion can improve on D. The search also stops early if
// either frontier empties out (no path exists within maxDepth).
//
// Phase 2 runs only once D is known: it reruns a full, D-capped bfsFrom
// from r (forward, into scF) and from t (backward, into scT), discarding
// phase 1's partial exploration. This is what makes the caller's
// enumeration simple and duplicate-free (see pairEnumerate): with complete
// distance data on both sides, "lies on a shortest path" reduces to a
// local two-buffer check at each hop, rather than having to reconstruct
// which of phase 1's partially-explored nodes actually mattered.
//
// Both phases are charged to work, per level, as bfsFrom charges: one unit
// per node expanded and one per adjacency slot inspected. A charge past the
// limit ends the search with D = -1, and the caller must check work.err()
// before trusting that or the buffers.
func pairShortest(s *snapshot.View, r, t snapshot.NodeID, kinds *snapshot.KindMask, maxDepth int, scF, scT, scTmp *scratch, work *searchWork) (D int, cut bool) {
	if r == t {
		return -1, false
	}
	bound := maxDepth
	if maxDepth > MaxRepresentableDepth {
		maxDepth = MaxRepresentableDepth
	}

	scF.reset()
	scTmp.reset()
	scF.set(r, 0)
	scTmp.set(t, 0)

	frontF := []snapshot.NodeID{r}
	frontB := []snapshot.NodeID{t}
	levelsF, levelsB := 0, 0
	D = -1

	for len(frontF) > 0 && len(frontB) > 0 {
		limit := maxDepth
		if D >= 0 && D < limit {
			limit = D
		}
		if levelsF+levelsB >= limit {
			break
		}

		spent := int64(0)
		if len(frontF) <= len(frontB) {
			spent += int64(len(frontF))
			var next []snapshot.NodeID
			visit := func(w snapshot.NodeID, k snapshot.KindID) {
				if kinds != nil && !kinds.Has(k) {
					return
				}
				if _, seen := scF.get(w); seen {
					return
				}
				nd := int8(levelsF + 1)
				scF.set(w, nd)
				next = append(next, w)
				if db, seen := scTmp.get(w); seen {
					if cand := int(nd) + int(db); D < 0 || cand < D {
						D = cand
					}
				}
			}
			for _, u := range frontF {
				if ns, ks, ok := cleanAdjacency(s, u, true); ok {
					spent += int64(len(ns))
					for i, w := range ns {
						visit(w, ks[i])
					}
				} else {
					spent += int64(walkAdjacency(s, u, true, visit))
				}
			}
			levelsF++
			frontF = next
		} else {
			spent += int64(len(frontB))
			var next []snapshot.NodeID
			visit := func(w snapshot.NodeID, k snapshot.KindID) {
				if kinds != nil && !kinds.Has(k) {
					return
				}
				if _, seen := scTmp.get(w); seen {
					return
				}
				nd := int8(levelsB + 1)
				scTmp.set(w, nd)
				next = append(next, w)
				if df, seen := scF.get(w); seen {
					if cand := int(df) + int(nd); D < 0 || cand < D {
						D = cand
					}
				}
			}
			for _, u := range frontB {
				if ns, ks, ok := cleanAdjacency(s, u, false); ok {
					spent += int64(len(ns))
					for i, w := range ns {
						visit(w, ks[i])
					}
				} else {
					spent += int64(walkAdjacency(s, u, false, visit))
				}
			}
			levelsB++
			frontB = next
		}
		if work.charge(spent) != nil {
			return -1, false
		}
	}

	if D < 0 {
		// With no path found, the loop ended either because a frontier ran
		// out (no path at all) or because the levels reached maxDepth; only
		// the latter, with the bound past the clamp, leaves the answer open.
		return -1, bound > maxDepth && len(frontF) > 0 && len(frontB) > 0
	}

	bfsFrom(s, r, true, kinds, D, scF, work)
	if work.err() != nil {
		return -1, false
	}
	bfsFrom(s, t, false, kinds, D, scT, work)
	if work.err() != nil {
		return -1, false
	}

	return D, false
}

// pairPaths adds r->t shortest paths to sink, stopping once the sink's
// cumulative path count reaches cap (cap<=0: unbounded). cap is an absolute
// target against that cumulative count, not a per-call delta — see pathCap,
// which callers use to compute it (accounting for both Query.Limit and
// ModeOne's "one path per pair"). It runs pairShortest to find D and
// populate scF/scT, then hands off to pairEnumerate; if no path exists
// within maxDepth, the sink is left unchanged and no error is produced
// (absence of a path is not a failure); a search pairShortest cut short at
// MaxRepresentableDepth is ErrTooLarge, and one the work limit stopped is
// ErrWorkLimit.
func pairPaths(s *snapshot.View, r, t snapshot.NodeID, kinds *snapshot.KindMask, maxDepth, cap int, budget *memBudget, scF, scT, scTmp *scratch, sink *pathSink, work *searchWork) error {
	D, cut := pairShortest(s, r, t, kinds, maxDepth, scF, scT, scTmp, work)
	if err := work.err(); err != nil {
		return err
	}
	if cut {
		return ErrTooLarge
	}
	if D < 0 {
		return nil
	}

	return pairEnumerate(s, r, t, D, kinds, cap, budget, scF, scT, sink, work)
}

// pairEnumerate collects every shortest r->t path of length D, using the
// scF/scT distance buffers pairShortest's phase 2 populated: scF holds
// forward distances from r, scT holds backward distances from t, both
// capped at D. A hop u -> w (kind allowed) lies on some shortest path iff
// scF.get(w) == scF.get(u)+1 and scT.get(w) == D-scF.get(w): the first
// clause keeps the walk advancing at r's pace, the second confirms w still
// has exactly enough room left to reach t within the D-hop budget. Both
// clauses are needed together — unlike enumerate's single distTo buffer,
// scF and scT come from two independent BFS runs, so a node can satisfy
// one without the other (e.g. be reachable from r in scF.get(w) hops along
// a walk that overshoots t, or be close to t but only via a longer detour
// from r). Because phase 2 reran full BFS from both ends rather than
// reusing phase 1's partial data, every node satisfying both clauses truly
// sits on some shortest r->t path, so this DFS enumerates each such path
// exactly once (per distinct edge-kind choice, as with enumerate) and
// completes as soon as it reaches w == t rather than continuing past it.
//
// Its work is charged as enumerate's is.
func pairEnumerate(s *snapshot.View, r, t snapshot.NodeID, D int, kinds *snapshot.KindMask, cap int, budget *memBudget, scF, scT *scratch, sink *pathSink, work *searchWork) error {
	stack := append(sink.stack[:0], frame{node: r})
	walk, walkKinds := sink.walk[:0], sink.walkKinds[:0]
	tally := workTally{w: work}
	var err error

	for len(stack) > 0 {
		if err = tally.add(1); err != nil {
			break
		}
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		d := int(cur.depth)
		walk = append(walk[:d], cur.node)
		if d > 0 {
			walkKinds = append(walkKinds[:d-1], cur.kind)
		} else {
			walkKinds = walkKinds[:0]
		}

		u := cur.node
		if u == t {
			if err = budget.add(uint64(len(walk))*12 + 48); err != nil {
				break
			}
			sink.add(walk, walkKinds, false)
			if cap > 0 && sink.n == cap {
				break
			}
			continue
		}

		du, ok := scF.get(u)
		if !ok {
			continue
		}

		visit := func(w snapshot.NodeID, k snapshot.KindID) {
			if kinds != nil && !kinds.Has(k) {
				return
			}
			dw, ok := scF.get(w)
			if !ok || dw != du+1 {
				return
			}
			dtw, ok := scT.get(w)
			if !ok || int(dtw) != D-int(dw) {
				return
			}

			stack = append(stack, frame{node: w, kind: k, depth: uint16(d + 1)})
		}
		var slots int
		if ns, ks, ok := cleanAdjacency(s, u, true); ok {
			slots = len(ns)
			for i, w := range ns {
				visit(w, ks[i])
			}
		} else {
			slots = walkAdjacency(s, u, true, visit)
		}
		if err = tally.add(int64(slots)); err != nil {
			break
		}
	}
	if ferr := tally.flush(); err == nil {
		err = ferr
	}

	sink.stack, sink.walk, sink.walkKinds = stack, walk, walkKinds
	return err
}

// cleanAdjacency returns u's neighbours on one side as slices, exact for the
// View: the base CSR for a node the delta leaves alone, a merged copy built
// once per View for one it touches (snapshot.View.OutSlices owns both).
// ok=false -- an id outside the View -- sends the caller to walkAdjacency.
//
// The previous rule was all or nothing: any overlay at all sent every node
// through OutEdges, so a delta of 90k edges nowhere near a path search still
// cost it an indirect call and a set of membership tests per edge, and the
// shipped "Shortest paths from Entra Users to Tier Zero" prebuilt ran at three
// times its no-overlay cost.
//
// It hands back SLICES rather than taking a visit callback, deliberately. Each
// call site defines its visit closure locally and calls it in a plain loop,
// which lets the compiler inline the closure body into that loop. Routing the
// loop through a helper that took the closure turned every edge into an
// indirect call and made the no-overlay path 40% slower (37ms to 52ms on the
// same prebuilt) while fixing the overlay one.
//
// The walks here yield (neighbour, kind) and never an edge id, which is what
// makes mixing the two sources within one search safe.
func cleanAdjacency(s *snapshot.View, u snapshot.NodeID, forward bool) ([]snapshot.NodeID, []snapshot.KindID, bool) {
	if forward {
		return s.OutSlices(u)
	}
	return s.InSlices(u)
}

// walkAdjacency is cleanAdjacency's fallback for a node the delta touches.
// It returns how many adjacency slots it visited, the count cleanAdjacency's
// callers read off the slice length, so the work charged for a node is the
// same whichever source served it.
func walkAdjacency(s *snapshot.View, u snapshot.NodeID, forward bool, visit func(snapshot.NodeID, snapshot.KindID)) int {
	n := 0
	if forward {
		s.OutEdges(u, func(w snapshot.NodeID, k snapshot.KindID, _ uint64) bool {
			n++
			visit(w, k)
			return true
		})
		return n
	}
	s.InEdges(u, func(w snapshot.NodeID, k snapshot.KindID, _ uint64) bool {
		n++
		visit(w, k)
		return true
	})
	return n
}
