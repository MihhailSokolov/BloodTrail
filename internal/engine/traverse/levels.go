// SPDX-License-Identifier: Apache-2.0
package traverse

import "github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"

// strategyLevels implements strategy D: ModeOne (one shortest path per
// pair) for endpoint sets too large for strategies A and B, level by level.
// It searches from whichever side seedIsRoots names -- the smaller
// constrained one -- one seed at a time with a single scratch buffer: round
// d runs, for every seed still expanding, in ascending id order, a BFS
// capped at d hops, and emits one path for each node first found at exactly
// depth d that belongs to the other side. A seed whose search ran out before
// depth d is dropped from later rounds. The strategy stops as soon as Limit
// paths exist, in the middle of a round if need be.
//
// So the answer is every pair shorter than the depth where Limit is reached
// plus as many pairs at that depth as fit, in (depth, seed, discovery)
// order. That is exactly the shape of the answer dawgs v0.x's
// unidirectional_sp_harness gives when the translator pushes the LIMIT into
// it (path_limit): the harness expands every seed one level at a time,
// copies each level's newly reached pairs into its result with `limit
// path_limit - paths_count`, and stops at the first level that fills it, so
// every pair below that level is in its answer and the pairs of that level
// it keeps are arbitrary. Depth is symmetric, so this holds whichever side
// either search starts from. dawgs v1.0's harness takes no path_limit and
// materializes every pair before the LIMIT, which then keeps arbitrary rows:
// any LIMIT-sized set of pairs is an answer it can give, this one included.
// Without a Limit (or below it), every pair within maxDepth is returned.
//
// Each pair's path comes from enumerate over the seed's own distances, as in
// strategy B: from a terminal seed, the root's path forward along strictly
// decreasing distance-to-terminal (as mergeSmallTerminals); from a root seed,
// backward from the terminal along decreasing distance-from-root (as
// mergeSmallRoots). The distances up to depth d are the same whether the BFS
// stopped at d or ran on, so every pair gets the same path strategy B would
// give it.
//
// Rounds repeat the shallower levels: the work is at most the deepest round's
// times its depth, and far less when the searches widen as they go, which is
// what makes it cheap where it is meant to run -- a LIMIT reached within a
// few hops of a few hundred seeds, against a side of every node, where every
// node a search reaches is a pair. Against a side narrowed far below every
// node, few reached nodes are pairs and the LIMIT may never fill; then it is
// the work limit that stops it, after up to that whole budget. That limit
// (the dispatch requires one) is charged per BFS level, per level node
// looked up and per enumeration step; the one scratch buffer is reserved
// against the memory limit before it is taken. The request's context is
// checked once per seed per round.
//
// As in the other strategies, a bound past MaxRepresentableDepth is searched
// to that depth and the query declines (ErrTooLarge) if a seed was still
// expanding there and Limit had not been reached; rows found before it are
// exact whatever lies deeper. With q.LimitIsCap set, the strategy fails
// (ErrTooLarge) as soon as one seed's level shows the pairs found would
// reach Limit, before building their paths.
func strategyLevels(s *snapshot.View, q Query, kinds *snapshot.KindMask, maxDepth int, budget *memBudget, seedIsRoots bool, work *searchWork) ([]Path, error) {
	seedSide, other := q.Terminals, q.Roots
	if seedIsRoots {
		seedSide, other = q.Roots, q.Terminals
	}
	n := s.NodeCount()
	if !budget.reserve(scratchBytes(n)) {
		return nil, ErrTooLarge
	}
	live := materialize(seedSide, s)
	sc := getScratch(n)
	defer putScratch(sc)

	cancel := &cancelCheck{ctx: q.Ctx}
	tally := &workTally{w: work}
	sink := &pathSink{}
	finish := func(err error) ([]Path, error) {
		if ferr := tally.flush(); err == nil {
			err = ferr
		}
		if err != nil {
			return nil, err
		}
		return sink.paths(), nil
	}
	full := func() bool { return q.Limit > 0 && sink.n >= q.Limit }

	depthCap := maxDepth
	if depthCap > MaxRepresentableDepth {
		depthCap = MaxRepresentableDepth
	}

	for d := 1; d <= depthCap && len(live) > 0; d++ {
		kept := live[:0]
		for _, seed := range live {
			if full() {
				return finish(nil)
			}
			if err := cancel.err(); err != nil {
				return finish(err)
			}
			deepest, level := bfsFromFrontier(s, seed, seedIsRoots, kinds, d, sc, work)
			if err := work.err(); err != nil {
				return finish(err)
			}
			if deepest < d {
				// Nothing at depth d, so nothing deeper either.
				continue
			}
			kept = append(kept, seed)

			// Keep the level's nodes of the other side, in place: level is
			// this BFS's own slice, and its distances are already in sc.
			// level never holds seed itself (depth 0), so no pair here is a
			// node paired with itself, ExcludeSelf or not.
			if err := tally.add(int64(len(level))); err != nil {
				return finish(err)
			}
			pairs := level[:0]
			for _, x := range level {
				if other.Has(x) {
					pairs = append(pairs, x)
				}
			}
			if q.LimitIsCap && sink.n+len(pairs) >= q.Limit {
				return finish(ErrTooLarge)
			}
			for _, x := range pairs {
				limit, done := pathCap(q.Limit, sink.n, true)
				if done {
					return finish(nil)
				}
				if err := enumerate(s, x, sc, kinds, limit, budget, sink, !seedIsRoots, work); err != nil {
					return finish(err)
				}
			}
		}
		live = kept
	}

	if !full() && len(live) > 0 && maxDepth > MaxRepresentableDepth {
		// A seed still had nodes at MaxRepresentableDepth: the search stopped
		// at what scratch.dist can hold, not at the bound.
		return finish(ErrTooLarge)
	}
	return finish(nil)
}
