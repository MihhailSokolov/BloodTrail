// SPDX-License-Identifier: Apache-2.0

// expand.go implements the two
// seams exec.go left open (see its own file comment and
// runComponent's dispatch, below): variable-length relationship-pattern
// expansion (`*min..max`) and shortestPath()/allShortestPaths() step
// execution, both driven directly off one snapshot.View rather than a
// live PostgreSQL round trip.
//
// --- Var-length trail semantics -------------------------------------------
//
// This is pinned, deliberately, to reproduce dawgs' own pg driver's
// recursive-CTE expansion exactly (verified by reading dawgs@v0.8.0
// cypher/models/pgsql/translate/expansion.go and its golden SQL in
// cypher/models/pgsql/test/translation_cases/pattern_expansion.sql):
//
//   - TRAIL semantics: an edge id may not repeat within one emitted path
//     (pattern_expansion.sql's recursive member carries `not (e0.id = any
//     (path.edge_ids))` in every shape); NODES may be revisited via distinct
//     edges (no equivalent node-id check exists anywhere in that file).
//   - Depth counts EDGES, not nodes: the recursive member's join condition
//     is `path.depth < $max_depth` (checked BEFORE taking the next edge),
//     so the deepest row a recursive CTE like this ever emits carries
//     exactly max_depth edges. max_depth is Step.Range.Max: the explicit
//     upper bound when the relationship pattern carried one (even past 15),
//     else the dialect's cap, which buildStep resolved (a bare
//     `*`/`*1..`/`*..`) -- 15 under dawgs v0.x, none under v1.0, where the
//     walk is bounded by the work and live-row budgets instead (see
//     trailWalk's doc).
//   - Min-depth is a POST-FILTER: the recursive CTE has no way to "start
//     emitting only once N edges have been walked" (every recursion level
//     is a candidate row by construction); pg's translation instead adds a
//     plain `where path.depth >= $min_depth` over the CTE's complete output.
//     This file matches that exactly -- see expandVarLengthComponent's
//     unconditional per-depth emission, filtered only at the point of
//     appending to out.
//   - `*0..`: dawgs' translation special-cases Range.Min == 0 with a
//     separate zero-length arm of the seed query that selects the *same*
//     row for both pattern endpoints with an empty edge list, entirely
//     independent of the depth-1-and-up recursive member (which still only
//     ever fires for depth >= 1). This file mirrors that structurally: the
//     zero-length row is produced once per seed, before the trail DFS even
//     starts, never as a "depth 0" case inside the DFS itself. Its path
//     value is the one-node path of that node (ordered_edges_to_path over
//     the root and no edges), never an empty path.
//   - An upper bound of zero reaches this file only as dawgs v1.0's exactly
//     zero hops (`*0`, `*0..0`, dialect.V1): its primer is given a false
//     condition, so the zero-length row above is the whole answer and the
//     walk below never starts. buildStep declines every other zero bound,
//     because dawgs v0.x's primer emits the depth-1 rows regardless of it.
//   - SELF-LOOPS force a decline. pg's recursive CTE carries an `is_cycle`
//     guard on its SEED-side edge only (the seed arm computes `start = end`
//     and the recursive member requires `not is_cycle`, resetting it to
//     false for deeper edges): a trail whose seed-side edge is a self-loop
//     is emitted at depth 1 but never extended, while a deeper self-loop
//     recurses normally. Which PATTERN edge that guard lands on depends on
//     which side dawgs seeds the CTE from -- and that choice is made per
//     query by version-specific heuristics (optimize/direction.go's
//     InboundTraversalReversalRule, optimize/lowering_plan.go's
//     traversalDirectionDecisionForStep -- verified: a kinds-only terminal
//     with an unconstrained source seeds from the TERMINAL and walks
//     backward, `e0.end_id = seed.root_id` -- and translate's own baseline
//     OptimizePatternConstraintBalance). Mirroring those heuristics would
//     chain this engine's correctness to dawgs internals that can move
//     under any upstream bump, so it deliberately does not: when the
//     current view provably holds NO self-loop of an admitted kind
//     (View.SelfLoopHazard false -- the overwhelmingly common case in AD
//     graphs), the guard can never fire on either side and the seeding
//     choice is unobservable; otherwise every var-length route declines
//     (errUnsupportedStep -> delegate) rather than risk placing the rule on
//     the wrong edge.
//   - Multiplicity: no relationship-uniqueness or per-endpoint-pair dedup is
//     applied anywhere in dawgs' translation for this shape -- every
//     distinct trail (including two trails that use different parallel
//     edges of the same kind between the same two nodes) is a separate CTE
//     row, so this file enumerates all of them rather than collapsing by
//     (root, terminal) pair.
//   - CROSS-STEP uniqueness in a mixed fixed/var-length chain is asymmetric
//     under dawgs v0.x (pinned from translate/traversal.go's
//     previousRelationshipUniquenessConstraint /
//     expansionPreviousRelationshipUniquenessConstraint and verified against
//     generated SQL): a fixed step's edge is excluded from every
//     variable-length step's trail of the same pattern and vice versa
//     (`e_fixed != all (path)` is emitted whichever of the two comes first),
//     while two variable-length steps' trails may legally share an edge (the
//     constraint builders skip preceding expansions entirely). Implemented
//     via Row's two separate edge sets -- see Row.trailEdges' doc. dawgs
//     v1.0 keeps two trails apart too (`not s3.path && s0.ep0`), across the
//     whole MATCH clause (Step.EdgeScope), so under dialect.V1 a trail also
//     avoids the edges of earlier trails. A range v0.x unrolls into fixed
//     steps (Step.UnrolledRange) counts as fixed on both sides of the rule.
//   - Undirected var-length cannot occur: plan.go's buildStep already
//     rejects it at plan time, so Step.Direction is always
//     graph.DirectionOutbound whenever Step.Range != nil, and FromSym is
//     always the CTE's structural seed/root side.
//   - Far-endpoint NodeConstraints (Step.ToSym's Kinds/IDs/ObjectIDAnchor)
//     apply to the terminal binding only, exactly like min-depth: a plain
//     post-filter over whichever node the DFS is currently considering as
//     the trail's endpoint, never a prune of the DFS branch itself (an
//     intermediate node one hop short of the terminal keeps being extended
//     regardless of whether it happens to also satisfy ToSym's own
//     constraint -- there is no dawgs equivalent of "this row's kind
//     matched early, stop recursing").
//
// None of the rules above says anything about which DIRECTION the graph is
// walked in: every one of them is a property of the finished trail, not of the
// order its edges were discovered. That is what lets a standalone
// variable-length pattern whose far endpoint is far cheaper to resolve than
// its near one be enumerated backward over the snapshot's reverse CSR instead,
// seeded from that endpoint, producing the identical rows for a small fraction
// of the work -- see varLengthReverseEligible for when that swap is taken and
// expandVarLengthTrailsToSeed for the clause-by-clause argument that it
// preserves every rule above (the self-loop decline makes the one
// historically direction-sensitive rule moot: no served graph contains an
// admissible self-loop at all).
//
// Work accounting matches exec.go's documented model exactly: adjacency()
// already spends one work unit per adjacency slot inspected; this file adds
// exactly one more per row actually emitted (the same "inspect, then charge
// again for what survives" two-tier pattern expandStep/verifyClosingStep/
// scanAnchor already use). Both enumeration directions charge at the same
// points, so the reverse route's much lower total is a genuine reduction in
// graph visited, not a gap in accounting.
//
// --- shortestPath/allShortestPaths execution ------------------------------
//
// A shortestPath()/allShortestPaths() Step is not expanded by growing rows
// one adjacency hop at a time the way a tree Step is (see runComponent's
// dispatch below): both of its pattern endpoints are resolved to a
// traverse.Endpoint FIRST (resolveEndpoint), then handed to
// traverse.AllShortestPaths as one Roots x Terminals query. resolveEndpoint
// only actually materializes a concrete node-id set for a *narrowing* side
// (ids/objectid/predicates present -- reusing scanAnchor's own
// id/objectid/full-scan anchoring plus each endpoint's pushed, single-symbol
// WHERE predicates, the in-memory replacement for the live-PG endpoint
// resolution an earlier design used); a kinds-only side is instead handed
// to traverse as a lazy kind bitmap it can iterate/probe directly, and a
// truly unconstrained side as traverse's own "matches every node" sentinel
// -- neither ever visits a candidate node one at a time the way scanAnchor
// does, since traverse's own dispatch (below) already picks whichever side
// is cheapest to seed a search from without this package doing that work
// twice. This mirrors dawgs' own translation: a shortestPath()/
// allShortestPaths() call compiles to a single recursive-CTE search seeded
// from *two* resolved node sets, not a chain of per-row hops.

package interpret

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/traverse"
)

// ErrSelfEndpoint is returned by a shortestPath()/allShortestPaths() Step
// whose root and terminal endpoint sets share a node in a way PostgreSQL's
// answer depends on and this package does not reproduce:
//
//   - without an explicit endpoint inequality over the step's own two
//     endpoints (Step.HasExplicitEndpointInequality false), resolved sets
//     that intersect: PostgreSQL's own shortestPath implementation raises
//     SQLSTATE 22023 for exactly this shape (a root that is also a terminal
//     aborts its recursive seed query -- see
//     traverse.SelfEndpointConflict's doc comment for the in-depth
//     citation) -- and, since it may check before the seed's own conditions
//     apply, a node matching only the seed side's kinds (kindLevelSelfEndpoint);
//   - with one, an allShortestPaths answered at the overall shortest length
//     (traverse.ModeAll), whose length a cycle back to a shared node can set,
//     and a shortestPath searched pair by pair under a pushed LIMIT, which a
//     shared node's own pair counts toward (see expandShortestPathComponent).
//
// This package cannot raise pg's error or its answer itself, so it returns
// this sentinel instead, which the engine is expected to treat as "decline,
// delegate to PostgreSQL" so the caller still observes whatever pg itself
// returns.
//
// The ModeAll case above is a deliberately BROAD over-decline, not the exact
// divergence. The answers differ only when some shared node's shortest cycle
// over the step's own edge kinds is STRICTLY SHORTER than the shortest
// non-self pair: pg's harness answers at min(those two) and `s <> t` then
// drops the self pair, so a shorter cycle leaves pg with the non-self pairs
// at a depth this package would never have chosen (often none at all), while
// an equal or longer cycle leaves both answers identical. Any shared node
// at all declines here instead, because establishing the real condition
// means a shortest-cycle search per shared node -- and with one endpoint
// unconstrained, as in `allShortestPaths((s)-[:X*1..]->(t:Tag_Tier_Zero))
// WHERE s <> t`, every node of the other side is shared, so that is one BFS
// per terminal, more work than the query itself and exactly what
// traverse.SideBudget exists to bound. Declining is always safe, and this
// stays as it is until that cost is worth paying.
var ErrSelfEndpoint = errors.New("interpret: self endpoint")

// --- var-length trail expansion --------------------------------------------

// trailFrame is one entry on a trail walk's explicit DFS stack (both
// expandVarLengthTrailsForSeed's and expandVarLengthTrailsToSeed's): the node
// a hop reached, the edge it took, and how many hops into the trail it sits
// -- 0 for the walk's own start, which has no edge. A frame does not hold the
// trail that leads to it; the walk's one trailWalk does (see enter), the same
// shape traverse/bfs.go's enumerate uses.
type trailFrame struct {
	node  snapshot.NodeID
	edge  EdgeRef
	depth int
}

// trailWalk is the trail a walk is currently on: nodes[i] reached by
// edges[i-1], in the order the walk discovered them. Each frame used to carry
// its own copy of its trail, which made a frame cost O(depth) and pushing all
// of a node's neighbours cost O(depth * degree). That was harmless while dawgs
// capped an unbounded pattern at 15 hops; under dawgs v1.0 there is no cap,
// and over a dense graph the copies alone exhausted memory long before the
// work budget refused the walk.
//
// What the budgets were sized for is a trail of at most deepTrailHops-1 hops,
// so past that the walk pays for the length (trailDepthUnits): every
// candidate edge examined at depth d costs d/deepTrailHops more work units,
// since checking it against the trail scans d edges; a row emitted at depth d
// costs as much more work and holds as many live rows (workMeter.holdTrail),
// since it copies its trail; and each frame on the stack past that depth
// holds one live row until it is popped. Those live rows and the row set
// being built share the one MaxLiveRows bound (workMeter.checkLive). A row
// whose trails are shorter than that together costs nothing extra.
type trailWalk struct {
	nodes []snapshot.NodeID
	edges []EdgeRef
}

// enter makes f the end of the walk. The stack is LIFO, so when f is popped
// the first f.depth entries of nodes are still its ancestors: every frame
// popped since f was pushed sits at least as deep as f, so it overwrote only
// the positions from f.depth on.
func (w *trailWalk) enter(f trailFrame) {
	w.nodes = append(w.nodes[:f.depth], f.node)
	if f.depth == 0 {
		w.edges = w.edges[:0]
	} else {
		w.edges = append(w.edges[:f.depth-1], f.edge)
	}
}

// deepTrailHops is the trail length from which a walk pays for the length
// itself (see trailWalk's doc). It is one more than dawgs v0.x's 15-hop cap,
// so one range with no written upper bound costs nothing extra under Legacy.
const deepTrailHops = 16

// trailDepthUnits is what one candidate edge or emitted row at depth hops
// costs beyond its ordinary charge: one unit per deepTrailHops hops.
func trailDepthUnits(depth int) int64 {
	return int64(depth / deepTrailHops)
}

// holdTrailFrame accounts a frame pushed at depth hops: one live row once the
// trail is deepTrailHops long (see trailWalk's doc). releaseTrailFrame undoes
// it when the frame is popped.
func holdTrailFrame(meter *workMeter, depth int) error {
	if depth < deepTrailHops {
		return nil
	}
	return meter.holdTrail(1)
}

func releaseTrailFrame(meter *workMeter, depth int) {
	if depth >= deepTrailHops {
		meter.releaseTrail(1)
	}
}

// chargeTrailRow is the cost of emitting r: the one work unit every row costs,
// and for a deep trail the units of its copied trail, in work and in live
// rows. The trail is all of r's, an earlier step's included, since the walk
// copied that too.
func chargeTrailRow(meter *workMeter, r *Row) error {
	units := trailDepthUnits(len(r.trailEdges))
	if err := meter.spend(1 + units); err != nil {
		return err
	}
	if units == 0 {
		return nil
	}
	return meter.holdTrail(units)
}

// chargeTrailCandidates is the cost of checking n candidate edges at depth
// hops against the trail (containsFwd scans it): nothing extra for a trail
// shorter than deepTrailHops.
func chargeTrailCandidates(meter *workMeter, depth, n int) error {
	units := trailDepthUnits(depth)
	if units == 0 {
		return nil
	}
	return meter.spend(units * int64(n))
}

// containsFwd reports whether any edge in edges already carries c's own
// identity -- the TRAIL semantics check ("an edge id may not repeat within
// one path"). !env.Snap.Overlay(): c.fwd is a forward-CSR slot index, unique
// per physical directed edge in the snapshot (see EdgeRef's doc comment), so
// comparing fwd values here is exactly equivalent to comparing the database
// edge ids dawgs' own `e0.id != all(path.edge_ids)` guard compares.
// Overlay(): a forward-CSR slot doesn't cover a delta edge at all, so c's
// own database edge id (c.edgeID, exactly what adjacency yielded) is
// compared instead -- still unique per physical directed edge, since it IS
// the edge's own database id.
func containsFwd(env *Env, edges []EdgeRef, c adjCandidate) bool {
	if !env.Snap.Overlay() {
		for _, e := range edges {
			if e.Fwd == c.fwd {
				return true
			}
		}
		return false
	}
	for _, e := range edges {
		if e.EdgeID == c.edgeID {
			return true
		}
	}
	return false
}

// expandVarLengthComponent expands a single-Step component whose Step is a
// variable-length relationship pattern (`*min..max`, Step.Range != nil),
// producing one row per emitted trail (see this file's package doc for the
// exact pinned semantics). It is runComponent's dispatch target for
// exactly that shape -- see runComponent's own doc comment for why this
// package handles only a component consisting of one such Step in isolation.
//
// A named relationship variable on a variable-length pattern (`[r*1..3]`)
// binds `r` to a *list* of relationships in real Cypher -- a value shape
// nothing in this package's Row/EdgeRef model represents (EdgeRef is always
// exactly one edge) -- so that shape is declined outright (errUnsupportedStep)
// rather than silently binding something wrong; no shape in the required
// corpus needs it. A pattern reusing the same symbol for both
// endpoints (`(n)-[*1..3]->(n)`) is declined for the same "decline rather
// than guess" reason: it would need an identity constraint between the seed
// and every candidate terminal that this function does not implement (the
// required corpus achieves the same "same concrete node at both ends" shape
// via two distinct symbols each anchored to the same id() instead, which
// this function already handles correctly through the ordinary ToSym
// post-filter).
//
// Which of the pattern's two endpoints this function actually seeds from is
// decided by varLengthReverseEligible (below), NOT fixed at FromSym: a pattern
// whose far endpoint resolves to a handful of nodes while its near endpoint
// matches everything (`(s)-[:MemberOf*0..]->(g:Group) WHERE g.objectid ENDS
// WITH '-516'`) is dramatically cheaper to enumerate backward over the
// snapshot's reverse CSR, and produces exactly the same rows. See
// expandVarLengthTrailsToSeed's own doc comment for the trail-by-trail
// argument that the two routes agree, and varLengthReverseEligible for when
// the swap is taken at all.
//
// That decision deliberately lives HERE, in the full executor, and not in
// expandVarLengthComponentFrom -- the tail a chunked LIMIT driver calls once
// per batch of FromSym anchor rows it has already collected. Such a driver's
// whole mechanism is "scan a bounded chunk of the near endpoint, expand it,
// stop once enough rows survive"; a ToSym-seeded walk has no near-endpoint
// chunk to be handed, would ignore the anchor rows it was given, and would
// re-enumerate the entire pattern on every batch. Keeping the choice out of
// that tail also leaves the driver's own zero-cost eligibility probe (a call
// with no anchor rows at all) reading exactly the decline it always did.
// Combining early termination with constrained-side seeding is a separate
// piece of work needing its own stopping rule, not a variation on this one.
//
// User-visible consequence of that gap: a query eligible for the chunked
// LIMIT driver (limitEligibleComponent) always takes the forward route
// above and never reverse-seeds, even when its FromSym side is the
// expensive one -- so adding a LIMIT to an otherwise-identical query can
// make it budget-decline (interpret.ErrBudget) where the unlimited form
// serves fine via reverse seeding, purely because the LIMIT made it take
// the chunked path instead of this function's own dispatch.
func expandVarLengthComponent(env *Env, meter *workMeter, part *Part, step *Step) ([]*Row, error) {
	if step.EdgeSym != "" || step.FromSym == step.ToSym {
		return nil, errUnsupportedStep
	}

	if varLengthReverseEligible(env, part, step) {
		return expandVarLengthComponentReverse(env, meter, part, step)
	}
	return expandVarLengthComponentForward(env, meter, part, step)
}

// expandVarLengthComponentForward is the ordinary route: scan the pattern's
// own FromSym for seed rows, then grow each one forward across step. Split out
// of expandVarLengthComponent purely so the dispatch above reads as a choice
// between two named, independently testable routes -- the behavior here is
// exactly what expandVarLengthComponent always did, including the fact that
// the EdgeSym/FromSym==ToSym decline above happens BEFORE any anchor scan is
// charged for.
func expandVarLengthComponentForward(env *Env, meter *workMeter, part *Part, step *Step) ([]*Row, error) {
	// The step's own relationship kinds narrow the seed set: a node with no
	// admissible outgoing edge cannot start a trail of minimum length one, so
	// enumerating it is pure waste. This is what keeps
	// `(:AZBase)-[:AZGlobalAdmin*1..]->(:AZTenant)` from seeding all 84,481
	// AZBase nodes to reach the graph's single AZGlobalAdmin edge.
	seeds, err := scanAnchorHinted(env, meter, step.FromSym, part.Nodes[step.FromSym],
		newEdgeHint(env, step, step.FromSym))
	if err != nil {
		return nil, err
	}

	return expandVarLengthComponentFrom(env, meter, part, step, seeds)
}

// expandVarLengthComponentFrom is expandVarLengthComponent's own per-seed
// trail expansion (see its doc comment above), factored out so it can grow
// an anchorRows chunk a caller already collected for step.FromSym instead of
// always starting a scanAnchor of its own -- one call to
// expandVarLengthTrailsForSeed per seed row, exactly as expandVarLengthComponent
// itself always ran.
//
// The EdgeSym/FromSym==ToSym precondition expandVarLengthComponent checks
// before ever scanning an anchor is deliberately re-checked here too, not
// hoisted out and left solely to that caller: a future caller reaching this
// tail directly (e.g. a chunked LIMIT driver handed anchorRows for a step it
// never itself validated) must get the same errUnsupportedStep decline
// expandVarLengthComponent would have given it, rather than silently
// expanding a shape this package's Row/EdgeRef model cannot represent (see
// expandVarLengthComponent's own doc for why).
func expandVarLengthComponentFrom(env *Env, meter *workMeter, part *Part, step *Step, anchorRows []*Row) ([]*Row, error) {
	if step.EdgeSym != "" || step.FromSym == step.ToSym {
		return nil, errUnsupportedStep
	}

	toNC := part.Nodes[step.ToSym]
	if len(anchorRows) == 0 {
		return nil, nil
	}
	// The forward walk follows edges outward, so a node extends the trail
	// when it has an admissible OUTGOING edge.
	contIDs, err := varLengthWalkSetup(env, step, true)
	if err != nil {
		return nil, err
	}

	return growTrails(env, meter, step, toNC, anchorRows, step.PathSym, contIDs)
}

// growTrails grows every row of rows across step
// (expandVarLengthTrailsForSeed). The rows of the seeds already walked stay
// alive while the next seed's own set grows, so the two are bounded together.
// It consumes rows: each is let go once it has been walked from.
func growTrails(env *Env, meter *workMeter, step *Step, toNC *NodeConstraint, rows []*Row, pathArcKey string, contIDs []snapshot.NodeID) ([]*Row, error) {
	in, err := meter.hold(rows)
	defer in.release()
	if err != nil {
		return nil, err
	}
	done := heldRows{meter: meter}
	defer done.release()
	var out []*Row
	for i, seed := range rows {
		in.drop(seed)
		rows[i] = nil
		if err := meter.pass(0); err != nil {
			return nil, err
		}
		grown, err := expandVarLengthTrailsForSeed(env, meter, step, toNC, seed, pathArcKey, contIDs)
		if err != nil {
			return nil, err
		}
		if len(grown) == 0 {
			continue
		}
		out = append(out, grown...)
		if err := done.take(grown); err != nil {
			return nil, err
		}
	}
	return out, done.finish()
}

// expandVarLengthTrailsForSeed grows exactly one seed row across step (a
// variable-length Step), producing one output row per emitted trail --
// factored out of expandVarLengthComponent (the standalone single-var-step
// dispatch above, which calls this once per scanAnchor-produced seed) so
// exec.go's expandChainComponent (the mixed fixed/var-length chain
// executor) can reuse the identical trail-DFS semantics to grow a row that
// already carries earlier steps' own bindings, instead of a freshly scanned
// seed -- see this file's package doc for the exact pinned semantics
// (trail/depth/*0../first-edge-self-loop/multiplicity), all unchanged by
// this refactor.
//
// pathArcKey, when non-empty, additionally binds each output row's own
// per-step trail as a *PathVal under that key -- expandVarLengthComponent
// passes step.PathSym itself (preserving its standalone behavior:
// this is the whole standalone pattern's own path), while
// expandChainComponent passes a synthetic per-step key (pathStepArcKey,
// exec.go) instead, since a var-length step's own PathSym (when the whole
// chain is named) belongs to the WHOLE chain, not just this one step's
// segment -- see assembleChainPathVal's doc. "" skips binding entirely,
// matching a caller with no path to assemble.
// contIDs is the step's continuation set, resolved ONCE by the caller via
// varLengthWalkSetup rather than here -- see that function for why.
func expandVarLengthTrailsForSeed(env *Env, meter *workMeter, step *Step, toNC *NodeConstraint, seed *Row, pathArcKey string, contIDs []snapshot.NodeID) ([]*Row, error) {
	root, err := boundNode(seed, step.FromSym)
	if err != nil {
		return nil, err
	}
	minDepth, maxHops := step.Range.Min, step.Range.Max

	// Under dialect.V1 this trail may not share an edge with an earlier
	// variable-length step's trail of the same scope either: dawgs v1.0
	// enumerates the second trail on its own and keeps only the pairs that do
	// not overlap (`not s3.path && s0.ep0`), which drops exactly the trails
	// that pass through a used edge -- the ones this walk never extends. Each
	// candidate is then also checked against the seed's trail edges, so the
	// walk charges for scanning them as it does for its own trail. A range
	// dawgs v0.x unrolls into fixed steps avoids them as any fixed step does.
	trailsApart := env.Dialect == dialect.V1 || step.UnrolledRange
	seedTrailScan := 0
	if trailsApart {
		seedTrailScan = len(seed.trailEdges)
	}

	var out []*Row
	var size rowSize

	if minDepth == 0 && nodeSatisfiesConstraint(env, toNC, root) {
		nr := cloneRow(seed)
		nr.SetNode(step.ToSym, root)
		if pathArcKey != "" {
			// The zero-length trail is the one-node path of its start node,
			// as PostgreSQL returns it; one node reads the same in either
			// direction, so step.Reversed needs no flip here.
			nr.SetPathVar(pathArcKey, &PathVal{Nodes: []snapshot.NodeID{root}})
		}
		if err := meter.spend(1); err != nil {
			return nil, err
		}
		out = append(out, nr)
		if err := meter.grow(&size, nr); err != nil {
			return nil, err
		}
	}

	// Exactly zero hops (dialect.V1's `*0`): the zero-length row above is
	// the whole answer. buildStep declines every other bound below one.
	if maxHops <= 0 {
		return out, nil
	}

	var walk trailWalk
	stack := []trailFrame{{node: root}}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		releaseTrailFrame(meter, cur.depth)
		walk.enter(cur)

		depth := cur.depth
		curNode := cur.node

		if depth >= 1 && depth >= minDepth && nodeSatisfiesConstraint(env, toNC, curNode) {
			nr := cloneRow(seed)
			nr.SetNode(step.ToSym, curNode)
			// Record the trail's own edges so a later FIXED step of the same
			// chain cannot resolve to one of them (dawgs emits `e.id != all
			// (path)` for the expansion preceding a fixed step); a later
			// var-length step's own trail consults this set only under
			// dialect.V1 -- see Row.trailEdges' doc for the full pinned
			// contract.
			for _, e := range walk.edges {
				nr.markStepTrailEdge(step, edgeRefIdentity(env.Snap, e))
			}
			if pathArcKey != "" {
				pv := &PathVal{
					Nodes: append([]snapshot.NodeID(nil), walk.nodes...),
					Edges: append([]EdgeRef(nil), walk.edges...),
				}
				if step.Reversed {
					// This trail was walked FromSym (traversal source) to
					// curNode, but step.Reversed means FromSym is itself the
					// pattern's SECOND-written endpoint (buildStep's
					// inbound-arrow swap) -- so the path as built is in the
					// opposite order from what `RETURN pathArcKey` (a whole
					// standalone pattern's own PathSym; never a chain's
					// per-step segment -- see Step.Reversed's own doc) must
					// produce. Flip it back to pattern-written order.
					reversePathVal(pv)
				}
				nr.SetPathVar(pathArcKey, pv)
			}
			if err := chargeTrailRow(meter, nr); err != nil {
				return nil, err
			}
			out = append(out, nr)
			if err := meter.grow(&size, nr); err != nil {
				return nil, err
			}
		}

		if depth == maxHops {
			continue
		}

		cands, err := adjacency(env, meter, step, curNode, true)
		if err != nil {
			return nil, err
		}
		if err := chargeTrailCandidates(meter, depth+seedTrailScan, len(cands)); err != nil {
			return nil, err
		}
		for _, c := range cands {
			if !edgeKindOK(step.EdgeKinds, c.kind) {
				continue
			}
			if containsFwd(env, walk.edges, c) {
				continue
			}
			// An edge a FIXED step of the same scope already consumed is
			// off-limits to this trail (dawgs emits `e_fixed != all (path)`
			// regardless of which side of the expansion the fixed step sits
			// on); seed carries exactly those edges in usedEdges. Edges used
			// by ANOTHER var-length step's trail are excluded only where
			// trailsApart holds -- see Row.trailEdges' doc.
			if seed.edgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}
			if trailsApart && seed.trailEdgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}

			// Same pruning the reverse walker applies, for the same reason:
			// a neighbour that can neither carry the trail further nor be
			// the pattern's endpoint never becomes a frame. See
			// trailCanContinue.
			if depth+1 == maxHops || !trailCanContinue(contIDs, c.other) {
				if depth+1 < minDepth || !nodeSatisfiesConstraint(env, toNC, c.other) {
					continue
				}
			}

			if err := holdTrailFrame(meter, depth+1); err != nil {
				return nil, err
			}
			stack = append(stack, trailFrame{node: c.other, edge: edgeRefFor(env.Snap, c), depth: depth + 1})
		}
	}

	return out, nil
}

// --- var-length trail expansion, seeded from the constrained side ----------

// varLengthReverseEligible reports whether step -- a standalone
// variable-length pattern whose EdgeSym/self-pattern preconditions the caller
// has already checked -- is cheaper to enumerate backward from its far
// endpoint than forward from its near one.
//
// Both endpoints are priced on one scale, as the number of seeds each would
// start from (rankOfHinted's candidateEstimate, the step's own edge-kind
// endpoint set included), and the route reverses only when the near side is
// large in absolute terms (reverseMinNearSeeds) and the far side is cheaper
// by a wide margin (reverseSeedMargin). The near side must also not narrow
// (endpointNarrows): a pushed predicate there cuts its seeds by an amount the
// estimate cannot see, so it would be over-estimated -- the unsafe direction
// to be wrong in. The far side carries no such precondition; an estimate
// that misses how far its pushed predicates cut only shrinks the ratio,
// which errs toward the forward walk. The body explains each piece, and what
// this replaced: a tier comparison with structural preconditions (a far side
// that had to narrow, a near side that had to be scan-equivalent) that
// refused the route wherever the near side was merely large.
//
// What that leaves bounded, and what it does not:
//
//   - SEEDING is bounded. The far side's seed estimate is, by the margin, at
//     most a quarter of the near side's -- and its pushed single-symbol
//     predicates only cut it further -- so resolving the far side's seed set
//     costs no more than enumerating the candidate source the forward route
//     would have scanned anyway.
//   - TRAVERSAL is NOT bounded by this function at all. Once seeded, the
//     reverse walk fans out over the snapshot's reverse CSR by each seed's
//     actual in-degree and (across further hops) the in-degree of everything
//     it reaches; nothing computed here estimates or caps that. The only
//     backstop is the work meter shared with every other path in this
//     package: a walk that fans out too far spends past its remaining budget
//     and returns ErrBudget from meter.spend, which the caller treats exactly
//     like any other budget overrun -- a decline to PostgreSQL, never a wrong
//     or truncated answer. The point of the conditions above is to make that
//     decline RARE by only reversing when the far side is decisively cheaper
//     to seed from, not to make an oversized reverse walk impossible.
//
// And when this function declines, the forward route runs having spent
// nothing at all: every input to the decision is read from constraint
// metadata, live kind-bitmap populations and edge-kind endpoint sets, with no
// metered work of its own, so an ineligible pattern's row set, error
// behavior and work total are all exactly what they were before this route
// existed.
//
// The direction requirement is defensive rather than load-bearing: an
// undirected variable-length pattern is already rejected at plan time (a
// compiled Step with a Range always carries an outbound direction), but this
// route walks the reverse CSR unconditionally once chosen, so it states the
// precondition it actually relies on rather than inheriting it.
func varLengthReverseEligible(env *Env, part *Part, step *Step) bool {
	if step.Direction != graph.DirectionOutbound {
		return false
	}
	fromNC, toNC := part.Nodes[step.FromSym], part.Nodes[step.ToSym]

	// The near side must NOT narrow: a pushed predicate there makes it the
	// already-cheap side, and rankOf cannot see how much it narrows by, so
	// the near estimate would be an OVER-estimate and reversing away from it
	// would be a guess in the unsafe direction.
	//
	// There is deliberately no matching precondition on the far side. One
	// used to be here -- the far side had to narrow, on the reasoning that
	// seeding from a side that narrows nothing is a full scan -- and it was
	// both redundant and harmful. Redundant because the margin below already
	// refuses that case arithmetically: a far side that narrows nothing has
	// farN = |V|, and nearN can never exceed |V|, so the ratio cannot reach
	// reverseSeedMargin. Harmful because endpointNarrows deliberately
	// discounts kind tests, so a far side that is narrow purely BY KIND --
	// `WHERE (t:Tag_Tier_Zero)`, a handful of nodes out of a million -- read
	// as "narrows nothing" and had the route refused, which is the exact
	// shape this rule exists to catch. An over-estimated far side (one whose
	// pushed predicate cuts further than rankOf can see) only shrinks the
	// ratio, so it errs toward the forward walk, which is the safe direction.
	if endpointNarrows(fromNC) {
		return false
	}

	// Both ends priced on the same basis, INCLUDING the step's own
	// relationship-kind narrowing, and the route reverses only when the near
	// side is EXPENSIVE IN ABSOLUTE TERMS and the far side is cheaper by a
	// wide margin.
	//
	// The absolute part is what keeps this safe, and it is not a formality.
	// Seed count alone does not decide which route is cheaper, because a walk
	// fans out by the degree of what it seeds from: a one-node near side with
	// no admissible out-edges answers in zero work, while a one-node far side
	// that is a hub walks its way back through hundreds of predecessors. The
	// two look identical on seed count and could not be more different in
	// cost, which is exactly the shape TestVarLengthReverseRejectsHighInDegree
	// Hub pins. Requiring the near side to be genuinely large means the route
	// only ever switches away from work that is definitely being spent.
	//
	// What this REPLACED was a pair of structural preconditions -- the near
	// side had to narrow nothing, and had to be "scan-equivalent" (a full
	// scan, or a kind holding a MAJORITY of the graph). Those encoded
	// "reverse only when the near side is hopeless" rather than "reverse when
	// the far side is much cheaper", and they refused the route wherever the
	// near side was merely large. Measured against PostgreSQL on the
	// benchmark graph, shipped prebuilts lost to that: 84,481 near-side nodes
	// against twenty on the far side was refused because 84,481 is not a
	// majority of a million.
	//
	// Fan-out past the first hop is still not estimated here, by either
	// route. The work meter is the backstop, as it is forward: a walk that
	// fans out too far spends past its budget and declines to PostgreSQL,
	// never returning a truncated answer.
	near := rankOfHinted(env, fromNC, newEdgeHint(env, step, step.FromSym))
	far := rankOfHinted(env, toNC, newEdgeHint(env, step, step.ToSym))

	nearN, farN := near.candidateEstimate(env), far.candidateEstimate(env)
	if nearN < reverseMinNearSeeds {
		return false
	}
	if farN < 1 {
		farN = 1
	}
	return nearN/farN >= reverseSeedMargin
}

const (
	// reverseMinNearSeeds is how large the near side must be before switching
	// routes is worth considering at all. Below it the forward walk is cheap
	// whatever its shape, and reversing can only add risk. Small, because the
	// margin below is what actually does the work -- this suppresses the case
	// where BOTH sides are a handful, where the ratio between two small
	// numbers says nothing and the forward walk is cheap in absolute terms
	// whatever its shape.
	reverseMinNearSeeds = 16

	// reverseSeedMargin is how many times cheaper the far side must be.
	//
	// The near estimate is EXACT here rather than an upper bound, because the
	// precondition above already refused any near side carrying a pushed
	// predicate -- what is left is a kind bitmap or a full scan, both of
	// which rankOf counts exactly. So the margin is covering one unknown
	// rather than two: fan-out past the first hop, which neither route
	// estimates.
	reverseSeedMargin = 4
)

// endpointNarrows reports whether nc actually cuts its symbol's candidate set
// below whatever its candidate source already enumerates: explicit ids, an
// objectid anchor, or pushed single-symbol WHERE predicates. Kind labels alone
// do not count -- the kind bitmap IS the candidate source for a kinds-only
// constraint, so re-checking it filters nothing.
//
// That last rule applies to a kind test WHEREVER IT IS WRITTEN. BloodHound's
// shipped prebuilt queries spell their near-endpoint type filter as a WHERE
// label disjunction (`WHERE (a:User or a:Computer)`) rather than as a pattern
// label, and partBuilder.pushdown copies every single-symbol conjunct into
// Predicates regardless of its shape -- so without kindOnlyPredicate below,
// such a query counted as "narrowing" purely because of a type test, which
// disqualified the constrained-side route in varLengthReverseEligible and
// sent the whole query down a full scan of every node in the graph. That is
// what made the shipped "all Domain Admins" query 84x slower than PostgreSQL
// on a 1M-node graph (bench/shgen's 500k measurement); the kind test does not
// change which candidate SOURCE the symbol is enumerated from, which is the
// only thing this predicate is meant to be about.
func endpointNarrows(nc *NodeConstraint) bool {
	if nc == nil {
		return false
	}
	if len(nc.IDs) > 0 || nc.ObjectIDAnchor != nil {
		return true
	}
	for _, p := range nc.Predicates {
		if kindOnlyPredicate(p) || negatedPredicate(p) {
			continue
		}
		return true
	}
	return false
}

// pairFilterEndpoint reports whether nc carries a condition dawgs can put into
// a shortest-path pair filter: an id or objectid anchor, or any pushed
// predicate that reads more than the node's kinds -- a negation included,
// unlike endpointNarrows, because this is about which harness dawgs builds,
// not about cost. dawgs materializes a pair filter only when both endpoints
// have one (canMaterializeEndpointPairFilterForStep, translate/model.go), so
// both answering true is a superset of the shapes it searches pair by pair.
func pairFilterEndpoint(nc *NodeConstraint) bool {
	if nc == nil {
		return false
	}
	if len(nc.IDs) > 0 || nc.ObjectIDAnchor != nil {
		return true
	}
	for _, p := range nc.Predicates {
		if !kindOnlyPredicate(p) {
			return true
		}
	}
	return false
}

// negatedPredicate reports whether expr is a negation, which endpointNarrows
// treats as not narrowing at all.
//
// The reasoning is that a negation is the COMPLEMENT of whatever it wraps, so
// its selectivity is the complement's: the more selective `x ENDS WITH '-512'`
// is, the LESS selective `NOT x ENDS WITH '-512'` is. Counting one as a
// narrowing is backwards, and it is what kept the shipped "Nested groups
// within Tier Zero / High Value" prebuilt on the forward route -- its near
// side carries `NOT s.objectid ENDS WITH '-512' AND NOT s.objectid ENDS WITH
// '-519'`, which between them exclude two groups out of thousands, while its
// far side is the handful tagged admin_tier_0.
//
// Like kindOnlyPredicate, this only affects which end the route SEEDS from.
// The predicate itself stays in Part.Where and filters every row either way.
func negatedPredicate(expr cypher.Expression) bool {
	switch typed := unwrapParens(expr).(type) {
	case *cypher.Negation:
		return typed != nil
	case *cypher.Comparison:
		// `a <> b` is a negation written as an operator.
		if typed == nil || len(typed.Partials) != 1 || typed.Partials[0] == nil {
			return false
		}
		return typed.Partials[0].Operator == cypher.OperatorNotEquals
	default:
		return false
	}
}

// kindOnlyPredicate reports whether expr tests nothing but kind membership --
// a KindMatcher, or any and/or/not/parenthesised combination of them. Such a
// predicate filters exactly what a pattern label would, so endpointNarrows
// treats it the same way it treats pattern labels: as part of the candidate
// source rather than as a narrowing of it. Anything else (a property
// comparison, a function call, a bare truthiness test) returns false, so a
// genuinely selective predicate keeps its narrowing status.
func kindOnlyPredicate(expr cypher.Expression) bool {
	switch typed := unwrapParens(expr).(type) {
	case *cypher.KindMatcher:
		return typed != nil
	case *cypher.Negation:
		return typed != nil && kindOnlyPredicate(typed.Expression)
	case *cypher.Conjunction:
		return typed != nil && allKindOnly(typed.GetAll())
	case *cypher.Disjunction:
		return typed != nil && allKindOnly(typed.GetAll())
	default:
		return false
	}
}

func allKindOnly(exprs []cypher.Expression) bool {
	if len(exprs) == 0 {
		return false
	}
	for _, e := range exprs {
		if !kindOnlyPredicate(e) {
			return false
		}
	}
	return true
}

// expandVarLengthComponentReverse enumerates step's trails backward: it
// resolves the pattern's far endpoint (ToSym) to a concrete node-id set --
// including that endpoint's own pushed single-symbol predicates, exactly the
// way a shortestPath pattern's narrowing side is resolved -- and grows each of
// those nodes backward over the snapshot's reverse CSR, binding the pattern's
// near endpoint (FromSym) on every node it reaches.
//
// Applying ToSym's pushed predicates while seeding is what makes this route
// worth taking at all (they are usually the entire reason the far side is
// small), and it is safe because those predicates are a redundant copy of
// conjuncts the owning Part's complete WHERE still carries: every row this
// route declines to produce for failing one is a row the forward route
// produces and the pipeline's own WHERE pass then discards. The two routes
// therefore agree on exactly the quantity any caller observes -- the
// post-WHERE result -- while this one avoids walking the graph for rows
// destined to be thrown away.
func expandVarLengthComponentReverse(env *Env, meter *workMeter, part *Part, step *Step) ([]*Row, error) {
	fromNC := part.Nodes[step.FromSym]

	seedIDs, err := resolveEndpointSet(env, meter, step.ToSym, part.Nodes[step.ToSym])
	if err != nil {
		return nil, err
	}

	// This route is deliberately kept away from the chunked LIMIT driver
	// (componentPrefersReverseSeeding), because that driver can only walk
	// forward and forward is the expensive direction here. So the LIMIT has
	// to be honoured by the walk itself, or it is not honoured until after
	// every trail in the graph has been enumerated -- which is what the
	// shipped "Nested groups within Tier Zero / High Value" prebuilt was
	// paying: eight seeds, a LIMIT of 1000, and every nested-membership
	// trail materialized before the pipeline's own SKIP/LIMIT threw nearly
	// all of them away.
	cap := reverseTrailRowCap(meter, part, step)
	// The reverse walk follows edges backward, so a node extends the trail
	// when it has an admissible INCOMING edge.
	contIDs := trailContinuationSet(env, step, false)

	// As in growTrails, the rows of the seeds already walked are bounded
	// together with the next seed's own set.
	done := heldRows{meter: meter}
	defer done.release()
	var out []*Row
	for _, id := range seedIDs {
		if cap > 0 && len(out) >= cap {
			break
		}
		remaining := 0
		if cap > 0 {
			remaining = cap - len(out)
		}
		seed := NewRow()
		seed.SetNode(step.ToSym, id)
		rows, err := expandVarLengthTrailsToSeed(env, meter, step, fromNC, seed, step.PathSym, remaining, contIDs)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			continue
		}
		out = append(out, rows...)
		if err := done.take(rows); err != nil {
			return nil, err
		}
	}

	return out, done.finish()
}

// reverseTrailRowCap is how many rows the reverse walk may stop after, or 0
// for no cap.
//
// It is the whole query's own SKIP+LIMIT (limitTarget, which already refuses
// to produce a target for an ORDER BY or DISTINCT query -- both of which have
// to see every row before they can emit any). Truncating is sound only when
// nothing downstream can reject a row this walk produced, which is exactly
// what noResidualWhere establishes, given what this route enforces itself:
// every pushed predicate of BOTH endpoints -- the far one's through the seed
// set (resolveEndpointSet), the near one's through nearAdmits. The `a <> t`
// endpoint inequality is not among them: no var-length walk checks it, and
// a trail that cycles back to its own seed binds a == t, so it stays
// residual and keeps the cap off. With no residual filter, the first N rows
// are as good an answer as any other N -- the same latitude an unordered
// LIMIT already gives every other path in this package.
//
// The walk's component must also be the Part's only one, the rule the
// chunked LIMIT driver applies too (limitEligibleComponent). A WHERE is not
// the only thing downstream that can reject a row: under dialect.V1 the
// comma-separated patterns of one MATCH share an EdgeScope, so the join that
// merges a sibling component drops every pair whose rows use one edge
// (sharesScopedEdge), and which trails it drops depends on the sibling's
// rows, which this walk never sees. Capped at LIMIT, a walk whose first
// trails all ran through the sibling's edge handed the join nothing it could
// keep, and the query served no rows where PostgreSQL returns LIMIT of them.
// Under Legacy a scope never spans two components, but a sibling with no
// rows empties the answer anyway and one with rows multiplies it, so the
// cap buys little there and is not worth a dialect split.
func reverseTrailRowCap(meter *workMeter, part *Part, step *Step) int {
	if !meter.limitTargetSet || meter.limitTarget <= 0 {
		return 0
	}
	if len(groupComponents(part)) != 1 {
		return 0
	}
	if !noResidualWhere(part, step, enforcedConjuncts{fromPredicates: true, toPredicates: true}) {
		return 0
	}
	return int(meter.limitTarget)
}

// trailCanContinue reports whether n can extend a trail one more hop, by
// membership in the endpoint set for the walk's own direction. ids must be
// the sorted set EdgeKindEndpoints returns; a nil set means "unknown", which
// admits everything.
//
// This is what stops a trail walk from paying for nodes that cannot matter.
// Walking BACKWARD over MemberOf from a Tier Zero group reaches every member
// -- hundreds of thousands of users on a real graph -- and a user can neither
// continue the trail (nothing is a member OF a user, so it has no admissible
// incoming edge) nor be the pattern's endpoint (which is labelled Group). The
// shipped "Nested groups within Tier Zero / High Value" prebuilt answers with
// twelve paths and was allocating a stack frame, a node slice and an edge
// slice for each of those users on the way.
func trailCanContinue(ids []snapshot.NodeID, n snapshot.NodeID) bool {
	if ids == nil {
		return true
	}
	i := sort.Search(len(ids), func(i int) bool { return ids[i] >= n })
	return i < len(ids) && ids[i] == n
}

// varLengthWalkSetup resolves everything a trail walk needs that depends on
// the STEP rather than on the seed: whether the step is servable at all, and
// the endpoint set its walk can continue from.
//
// Both used to be resolved inside expandVarLengthTrailsForSeed, which the
// callers invoke once per seed row. On an overlay the continuation set is a
// merge of the base and delta endpoint sets, so a walk seeded from n nodes
// rebuilt the same set n times -- tens of thousands of times for one query on
// the benchmark graph, to compute the same answer. The reverse walker already
// hoisted it; this is the forward walker catching up.
//
// The callers invoke this only when they have at least one seed, so a step
// that would decline but never runs still does not decline -- exactly the
// behaviour of the per-seed check it replaces.
func varLengthWalkSetup(env *Env, step *Step, outgoing bool) ([]snapshot.NodeID, error) {
	// A self-loop of an admitted kind anywhere in the view makes pg's
	// seed-side is_cycle guard placement observable, and that placement
	// depends on dawgs heuristics this engine deliberately does not mirror
	// -- decline and delegate. See the package doc's SELF-LOOPS bullet and
	// View.SelfLoopHazard.
	if env.Snap.SelfLoopHazard(step.EdgeKinds) {
		return nil, errUnsupportedStep
	}
	return trailContinuationSet(env, step, outgoing), nil
}

// trailContinuationSet resolves the endpoint set a trail walk can continue
// from, or nil when the step declares no relationship kinds (every edge
// qualifies, so the set narrows nothing).
func trailContinuationSet(env *Env, step *Step, outgoing bool) []snapshot.NodeID {
	if len(step.EdgeKinds) == 0 {
		return nil
	}
	ids, ok := env.Snap.EdgeKindEndpoints(step.EdgeKinds, outgoing)
	if !ok {
		return nil
	}
	return ids
}

// expandVarLengthTrailsToSeed grows exactly one FAR-endpoint seed row backward
// across step, producing one output row per emitted trail -- the mirror image
// of expandVarLengthTrailsForSeed, and required to emit precisely the same set
// of trails the whole-pattern forward enumeration would.
//
// That equality is not an aspiration; it follows from the fact that the pinned
// forward semantics (see this file's package doc) characterize an emitted
// trail entirely by LOCAL properties of the trail itself, with no dependence
// on the order its edges were discovered in. A node sequence n0 -> ... -> nk
// joined by edges e0 .. e(k-1) is emitted exactly when:
//
//   - every ei is distinct (trail semantics; compared by forward-CSR slot,
//     which is unique per physical directed edge),
//   - every ei's kind is admitted by the pattern's edge-kind list,
//   - k is at most the resolved max depth and at least the min depth,
//   - the near endpoint's own constraint holds at n0 and the far endpoint's at
//     nk.
//
// Each clause is checked below on the same trail the forward walk would have
// checked it on. Two of them need care in this direction:
//
//   - Depth is counted in EDGES, identically either way, so the min/max bounds
//     transfer unchanged.
//   - The endpoint constraints swap roles: the seed set is chosen by the FAR
//     endpoint's constraint (plus its pushed predicates, see
//     expandVarLengthComponentReverse), and the NEAR endpoint's constraint
//     (plus ITS pushed predicates -- see nearAdmits below) is what each
//     reached node is tested against. Neither side's predicates are part of
//     the trail rule above: they are redundant copies of Part.Where
//     conjuncts, so the raw rows here are a subset of the forward walk's and
//     the two agree exactly once Part.Where has run.
//
// The historically direction-sensitive clause -- pg's seed-side self-loop
// dead-end guard -- no longer appears in either walker: both decline
// outright whenever the view holds any self-loop of an admitted kind (see
// the package doc's SELF-LOOPS bullet), so every trail either walker is
// ever allowed to enumerate contains no self-loop at all.
//
// pathArcKey behaves exactly as it does for the forward walk: when non-empty,
// each output row additionally binds its own trail as a *PathVal under that
// key.
// rowCap, when positive, stops the walk once it has produced that many rows;
// see reverseTrailRowCap for why truncating is sound and when it is offered.
func expandVarLengthTrailsToSeed(env *Env, meter *workMeter, step *Step, fromNC *NodeConstraint, seed *Row, pathArcKey string, rowCap int, contIDs []snapshot.NodeID) ([]*Row, error) {
	// Same self-loop hazard decline as the forward walker -- see its comment
	// and the package doc's SELF-LOOPS bullet.
	if env.Snap.SelfLoopHazard(step.EdgeKinds) {
		return nil, errUnsupportedStep
	}

	terminal, err := boundNode(seed, step.ToSym)
	if err != nil {
		return nil, err
	}
	minDepth, maxHops := step.Range.Min, step.Range.Max

	// The forward walker's trail-vs-trail rule and its charge (see
	// expandVarLengthTrailsForSeed): a no-op while a reverse seed is always a
	// fresh row with no trail edges.
	trailsApart := env.Dialect == dialect.V1 || step.UnrolledRange
	seedTrailScan := 0
	if trailsApart {
		seedTrailScan = len(seed.trailEdges)
	}

	// A node binds the near endpoint only if it satisfies fromNC COMPLETELY:
	// kinds, ids and objectid anchor, and every pushed single-symbol WHERE
	// predicate too -- the same admission scanAnchor applies to an anchor.
	// The predicates are a redundant copy of conjuncts Part.Where still
	// carries, so for an uncapped walk this only drops rows the pipeline
	// would drop anyway. For a capped one it is what makes the cap sound:
	// reverseTrailRowCap stops the walk after LIMIT rows on the promise that
	// Part.Where rejects none of them, and a near endpoint admitted on its
	// kinds alone broke that promise. `(t:Group)<-[:MemberOf*1..]-(a) WHERE
	// (a:User OR a:Computer) ... LIMIT 5` counted a nested group toward the
	// five, the WHERE then dropped it, and four rows came back where pg
	// returns five. An evaluation error declines, as it would in filterRows.
	var probe *Row
	nearAdmits := func(id snapshot.NodeID) (bool, error) {
		if !nodeSatisfiesConstraint(env, fromNC, id) {
			return false, nil
		}
		if fromNC == nil || len(fromNC.Predicates) == 0 {
			return true, nil
		}
		if probe == nil {
			probe = NewRow()
		}
		probe.SetNode(step.FromSym, id)
		return predicatesAdmit(env, probe, fromNC)
	}

	var out []*Row
	var size rowSize

	admitZero := false
	if minDepth == 0 {
		ok, err := nearAdmits(terminal)
		if err != nil {
			return nil, err
		}
		admitZero = ok
	}
	if admitZero {
		nr := cloneRow(seed)
		nr.SetNode(step.FromSym, terminal)
		if pathArcKey != "" {
			// The one-node path of the node both endpoints bind, exactly as
			// the forward walker builds it; neither the discovery-order flip
			// below nor reversePathVal would change a single node.
			nr.SetPathVar(pathArcKey, &PathVal{Nodes: []snapshot.NodeID{terminal}})
		}
		if err := meter.spend(1); err != nil {
			return nil, err
		}
		out = append(out, nr)
		if err := meter.grow(&size, nr); err != nil {
			return nil, err
		}
	}

	// Exactly zero hops (dialect.V1's `*0`): the zero-length row above is
	// the whole answer. buildStep declines every other bound below one.
	if maxHops <= 0 {
		return out, nil
	}

	if rowCap > 0 && len(out) >= rowCap {
		return out, nil
	}

	// The walk's trailWalk runs in BACKWARD-DISCOVERY order here: nodes[0] is
	// the walk's own seed (the pattern's FAR endpoint), the last node is the
	// one under consideration as the pattern's NEAR endpoint, and edges[i] is
	// the edge traversed from nodes[i+1] to nodes[i] -- the exact reverse of
	// the pattern's own FromSym-to-ToSym order.
	var walk trailWalk
	stack := []trailFrame{{node: terminal}}
	for len(stack) > 0 {
		if rowCap > 0 && len(out) >= rowCap {
			break
		}
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		releaseTrailFrame(meter, cur.depth)
		walk.enter(cur)

		depth := cur.depth
		curNode := cur.node

		emit := false
		if depth >= 1 && depth >= minDepth {
			ok, err := nearAdmits(curNode)
			if err != nil {
				return nil, err
			}
			emit = ok
		}
		if emit {
			nr := cloneRow(seed)
			nr.SetNode(step.FromSym, curNode)
			// Mirror of the forward walker's trail-edge recording -- see
			// Row.trailEdges' doc. Unreachable in a mixed chain today (only
			// standalone single-step components take this route), recorded
			// anyway so both walkers keep identical bookkeeping.
			for _, e := range walk.edges {
				nr.markStepTrailEdge(step, edgeRefIdentity(env.Snap, e))
			}
			if pathArcKey != "" {
				pv := &PathVal{
					Nodes: append([]snapshot.NodeID(nil), walk.nodes...),
					Edges: append([]EdgeRef(nil), walk.edges...),
				}
				if !step.Reversed {
					// The walk runs in backward-discovery order (the
					// far endpoint first), so pattern order -- which runs
					// FromSym to ToSym -- is their exact reverse. A step whose
					// original Cypher pattern used a backward arrow then needs
					// one FURTHER flip, back to the order the pattern was
					// written in (see reversePathVal's own doc); the two flips
					// cancel, which is why discovery order is kept verbatim for
					// exactly that case and flipped once for every other.
					reversePathVal(pv)
				}
				nr.SetPathVar(pathArcKey, pv)
			}
			if err := chargeTrailRow(meter, nr); err != nil {
				return nil, err
			}
			out = append(out, nr)
			if err := meter.grow(&size, nr); err != nil {
				return nil, err
			}
		}

		if depth == maxHops {
			continue
		}

		cands, err := adjacency(env, meter, step, curNode, false)
		if err != nil {
			return nil, err
		}
		if err := chargeTrailCandidates(meter, depth+seedTrailScan, len(cands)); err != nil {
			return nil, err
		}
		for _, c := range cands {
			if !edgeKindOK(step.EdgeKinds, c.kind) {
				continue
			}
			if containsFwd(env, walk.edges, c) {
				continue
			}
			// Mirror of the forward walker's fixed-edge exclusion, and where
			// trailsApart holds its trail-edge one -- see Row.trailEdges' doc. A
			// reverse seed is always a fresh row today (standalone components
			// only), so both are no-ops until a caller ever hands this walker
			// a row carrying earlier steps' edges.
			if seed.edgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}
			if trailsApart && seed.trailEdgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}

			// A neighbour that can neither carry the trail further nor be
			// the pattern's own endpoint cannot contribute anything, so it
			// never becomes a frame. The cheap index test comes first: a
			// node that CAN continue needs no constraint evaluation here,
			// and one that cannot is usually a leaf the constraint rejects.
			// Only the cheap part of the constraint is tested: a leaf that
			// passes it but fails a pushed predicate costs one frame and is
			// then refused by nearAdmits, never emitted.
			if depth+1 == maxHops || !trailCanContinue(contIDs, c.other) {
				if depth+1 < minDepth || !nodeSatisfiesConstraint(env, fromNC, c.other) {
					continue
				}
			}

			if err := holdTrailFrame(meter, depth+1); err != nil {
				return nil, err
			}
			stack = append(stack, trailFrame{node: c.other, edge: edgeRefFor(env.Snap, c), depth: depth + 1})
		}
	}
	// A walk the row cap stopped leaves frames behind; they hold nothing now.
	for _, f := range stack {
		releaseTrailFrame(meter, f.depth)
	}

	return out, nil
}

// --- shortestPath / allShortestPaths execution ------------------------------

// expandShortestPathComponent resolves a single-Step component whose Step is
// a shortestPath()/allShortestPaths() pattern into rows, one per path
// traverse.AllShortestPaths returns (see this file's package doc for the
// resolve-both-endpoint-sets-first design and the self-endpoint rule).
//
// Like expandVarLengthComponent, a named relationship-list variable is
// declined (errUnsupportedStep) for the same "no list-of-relationships value
// shape" reason, and an undirected pattern is declined too: traverse has no
// direction parameter at all (BloodHound path-finding is always directed),
// so there is nothing correct to reproduce graph.DirectionBoth with here --
// Plan's own acceptance surface does not appear to produce this shape for a
// shortestPath Step in practice (every migrated corpus shape is directed),
// but this function declines defensively rather than silently mis-serve it
// if it ever did.
func expandShortestPathComponent(env *Env, meter *workMeter, part *Part, step *Step) ([]*Row, error) {
	if step.EdgeSym != "" || step.Direction == graph.DirectionBoth {
		return nil, errUnsupportedStep
	}

	roots, rootsEnforced, err := resolveEndpoint(env, meter, step.FromSym, part.Nodes[step.FromSym])
	if err != nil {
		return nil, err
	}
	terminals, terminalsEnforced, err := resolveEndpoint(env, meter, step.ToSym, part.Nodes[step.ToSym])
	if err != nil {
		return nil, err
	}

	if !step.HasExplicitEndpointInequality && endpointsIntersect(env.Snap, roots, terminals) {
		return nil, ErrSelfEndpoint
	}
	// The guard behind that 22023 sits in the harness primer, beside the
	// seed's own conditions, and PostgreSQL may evaluate it before those
	// conditions have narrowed the seed -- then a node the seed side's
	// property predicates exclude still trips it, as long as it matches the
	// seed side's kinds, lies in the other side's (fully filtered) set and
	// has an edge the seed would walk.
	if !step.HasExplicitEndpointInequality && kindLevelSelfEndpoint(env, part, step, roots, terminals) {
		return nil, ErrSelfEndpoint
	}

	mode := traverse.ModeOne
	if step.Shortest == ShortestAll {
		mode = traverse.ModeAll
		if env.AllShortestPerPair {
			mode = traverse.ModeAllPerPair
		}
	}

	// ModeAll's answer is the paths of the overall shortest length over every
	// pair, so which pairs exist decides it: a root Part.Where drops later
	// can still set that length and hide every other pair's paths.
	// PostgreSQL's harness starts from endpoint sets its WHERE has already
	// filtered, so a side whose Endpoint leaves pushed predicates to
	// Part.Where (a kind bitmap under a negation, say) is resolved here as
	// its exact set instead. Per-pair answers need none of this: each pair's
	// paths are the same whichever other pairs exist.
	if mode == traverse.ModeAll {
		if !rootsEnforced {
			ids, err := resolveEndpointSet(env, meter, step.FromSym, part.Nodes[step.FromSym])
			if err != nil {
				return nil, err
			}
			roots, rootsEnforced = traverse.Endpoint{IDs: ids}, true
		}
		if !terminalsEnforced {
			ids, err := resolveEndpointSet(env, meter, step.ToSym, part.Nodes[step.ToSym])
			if err != nil {
				return nil, err
			}
			terminals, terminalsEnforced = traverse.Endpoint{IDs: ids}, true
		}

		// A node that is both a root and a terminal makes that length depend
		// on its own cycles. PostgreSQL's harness has no visited set, so a
		// trail back to such a root is a satisfied path like any other and
		// can fix the depth; `s <> t` only drops the self pair's paths
		// afterwards, leaving just the other pairs of that depth -- often
		// none. traverse never walks a pair back to itself, so it would
		// answer from the shortest OTHER pair's length instead. Declined
		// rather than emulating the self pair's cycle.
		if step.HasExplicitEndpointInequality && endpointsIntersect(env.Snap, roots, terminals) {
			return nil, ErrSelfEndpoint
		}
	}

	// shortestPath under a bare LIMIT has the same self-pair problem when
	// dawgs searches pair by pair: with a property or id condition on both
	// endpoints it builds bidirectional_sp_harness's pair filter as the plain
	// product of the two endpoint sets, so a shared node's own pair is in it,
	// and pushes the LIMIT into the harness (pushDownShortestPathLimit), which
	// resolves that pair around the node's cycle and counts it. `s <> t`
	// drops it afterwards and PostgreSQL returns fewer rows than LIMIT.
	// Without a pushed LIMIT the self pair's paths are simply filtered out,
	// and the unidirectional harness never revisits a root at all, so only
	// this combination declines. limitTargetSet covers every query dawgs
	// pushes a LIMIT into: it is set for a single-Part query's bare LIMIT
	// (SKIP included, which dawgs does not push -- declining it too is only
	// conservative) and never under ORDER BY, DISTINCT or an aggregate, which
	// dawgs does not push through either.
	if mode == traverse.ModeOne && step.HasExplicitEndpointInequality && meter.limitTargetSet &&
		pairFilterEndpoint(part.Nodes[step.FromSym]) && pairFilterEndpoint(part.Nodes[step.ToSym]) &&
		endpointsIntersect(env.Snap, roots, terminals) {
		return nil, ErrSelfEndpoint
	}

	// The hop bound is the pattern's own: buildStep resolved a missing upper
	// bound to the dialect's cap (15 under dawgs v0.x, none under v1.0).
	// traverse reads a zero MaxDepth as 15, so it is always set here, and a
	// bound that is not positive declines rather than meaning "no bound".
	maxDepth := env.Dialect.ExpansionDepthCap()
	if step.Range != nil {
		maxDepth = step.Range.Max
	}
	if maxDepth <= 0 {
		return nil, errUnsupportedStep
	}

	sideBudget, pairBudget := strategyBudgetOverrides(meter, env.Snap)
	if override := int(strategyBudgetOverrideForTest.Load()); override > 0 {
		sideBudget, pairBudget = override, override
	}

	q := traverse.Query{
		Roots:       roots,
		Terminals:   terminals,
		Kinds:       kindMaskFor(env, step.EdgeKinds),
		Mode:        mode,
		ExcludeSelf: step.HasExplicitEndpointInequality,
		MaxDepth:    maxDepth,
		SideBudget:  sideBudget,
		PairBudget:  pairBudget,
		// One AllShortestPaths call is a single, potentially long step
		// between two of the work meter's own context checks (exec.go's
		// workMeter), so the request's context goes in with it -- otherwise
		// a request cancelled during the traversal is still traversed in
		// full. See traverse.Query.Ctx for where the checks sit.
		Ctx: env.Ctx,
	}

	rowCap, memLimit, unbounded := shortestPathBudget(meter, maxDepth)
	if !unbounded {
		if rowCap <= 0 {
			return nil, ErrBudget
		}
		// The search's own traversal is work like any other walk's, so it
		// runs within what the query has left and is charged below. Before,
		// nothing reached the meter but the rows: PairBudget and SideBudget
		// decide only whether a strategy is tried, and strategy A at its
		// default of 4096 pairs walked hundreds of times MaxWork on a large
		// graph, served, with the meter none the wiser.
		q.WorkLimit = meter.budget.MaxWork - meter.work
		q.Limit = int(shortestPathLimit(rowCapPlusOne(rowCap), meter, part, step, enforcedConjuncts{
			fromPredicates: rootsEnforced,
			toPredicates:   terminalsEnforced,
			// traverse drops the self-pair itself (ExcludeSelf, above)
			// exactly when this conjunct is present.
			endpointInequality: step.HasExplicitEndpointInequality,
		}))
		// No LIMIT of the query's own was pushed in: reaching rowCap+1 paths
		// declines below, so a strategy may decline as soon as it knows.
		q.LimitIsCap = int64(q.Limit) == rowCapPlusOne(rowCap)
		// Sized by the deepest path the query can return, memLimit alone is
		// more than the query may hold at once for a long hop bound.
		q.MemoryLimit = min(memLimit, meter.liveBytesLeft())
		q.ScratchLimit = shortestPathScratchLimit(env.Dialect, rowCap, maxDepth)
	}

	dense, report, err := traverse.AllShortestPathsReported(env.Snap, q)
	work := report.Work
	meter.shortestStrategy = report.Strategy
	if err != nil {
		// ErrWorkLimit wraps ErrTooLarge; it is named for the reader.
		if errors.Is(err, traverse.ErrTooLarge) || errors.Is(err, traverse.ErrWorkLimit) ||
			errors.Is(err, traverse.ErrMemoryLimit) {
			return nil, ErrBudget
		}
		return nil, err
	}
	if err := meter.spend(work); err != nil {
		return nil, err
	}
	if !unbounded && len(dense) > rowCap {
		// traverse.Query.Limit only stops it from producing more than
		// rowCap+1 dense paths; the executor's own remaining budget can
		// admit at most rowCap of them, so more than that must decline
		// outright (ErrBudget) rather than silently serve the first rowCap
		// and drop the rest -- see shortestPathBudget's own doc comment on
		// the all-or-nothing materialization invariant this preserves.
		//
		// This still fires only when the BUDGET, not the user's own LIMIT,
		// is what cut enumeration short: whenever the pushdown above set
		// q.Limit to meter.limitTarget (<= rowCap by construction), dense can
		// never exceed rowCap in the first place, so this branch simply never
		// triggers for that case -- len(dense) == the user's target is a
		// success, served below, with no extra branch needed to say so.
		return nil, ErrBudget
	}

	var hopEdges map[pathHop]hopEdge
	if step.PathSym != "" {
		if hopEdges, err = resolvePathHops(env, meter, dense); err != nil {
			return nil, err
		}
	}
	// The dense paths stay alive until every one is converted.
	var denseBytes int64
	for _, p := range dense {
		denseBytes += densePathBytes(p)
	}
	defer meter.releaseBytes(denseBytes)
	if err := meter.holdBytes(denseBytes); err != nil {
		return nil, err
	}
	var out []*Row
	var size rowSize
	for _, p := range dense {
		nr := NewRow()
		nr.SetNode(step.FromSym, p.Nodes[0])
		nr.SetNode(step.ToSym, p.Nodes[len(p.Nodes)-1])
		if step.PathSym != "" {
			pv, err := convertPath(hopEdges, p)
			if err != nil {
				return nil, err
			}
			if step.Reversed {
				// p (and therefore pv) runs FromSym (roots) to ToSym
				// (terminals) in TRAVERSAL order, but step.Reversed means
				// FromSym is the pattern's SECOND-written endpoint
				// (buildStep's inbound-arrow swap) -- e.g.
				// `shortestPath((t:Group)<-[:R*1..]-(s))` swaps to
				// FromSym=s, ToSym=t internally, so p goes s->t while the
				// pattern was written t first. Flip pv back to
				// pattern-written order before it is ever handed to a
				// caller (RETURN p); see reversePathVal's own doc. Row's
				// own FromSym/ToSym node bindings above are untouched --
				// they are internal bookkeeping, not the displayed path.
				reversePathVal(pv)
			}
			nr.SetPathVar(step.PathSym, pv)
		}
		if err := meter.spend(1); err != nil {
			return nil, err
		}
		out = append(out, nr)
		if err := meter.grow(&size, nr); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// shortestPathBudget resolves meter's own remaining Budgets into the
// traverse.Query fields that bound how many dense Paths -- and how many
// bytes' worth of them -- traverse.AllShortestPaths is allowed to
// materialize before expandShortestPathComponent's own per-row meter.spend/
// ErrBudget check (above) ever gets a chance to inspect a single one of
// them. Without this, a ModeAll run over a high-fan-out region of the graph
// (many co-equal shortest paths per pair, or many pairs each with a few) can
// build a []Path far larger than any budget would ever admit entirely
// inside traverse's own strategy dispatch: PairBudget/SideBudget only cap
// how many *pairs*/BFS runs a strategy will attempt, not the total path
// count summed across all of them.
//
// rowCap is derived *only* from Budgets.MaxWork's remaining capacity, never
// from Budgets.MaxRows. dense (this function's return value bounds the size
// of, and the slice expandShortestPathComponent's caller loops over) is this
// component's raw, PRE-Part.Where output -- but Budgets.MaxRows counts
// rows admitted after Where filtering everywhere else in this package
// (workMeter.addFinalRow is only ever called on a row that has already
// survived Part.Where). Folding MaxRows' remaining count into this
// component's own cap would compare a post-filter unit against a pre-filter
// quantity: a shortestPath query carrying a residual cross-symbol WHERE
// conjunct that Plan cannot push into either endpoint's own
// NodeConstraint.Predicates (e.g. `s.prop = t.prop`, which touches both
// pattern variables and so can never be a single-symbol predicate) can
// produce a raw dense count well above MaxRows while its filtered result
// still fits comfortably under it -- mixing MaxRows in here would spuriously
// decline that query with ErrBudget (a safe but wasteful delegate) even
// though nothing downstream would ever actually overflow the row budget.
// MaxWork has no such mismatch: Budgets' own doc comment (exec.go) pins work
// as charged uniformly, "+1 per row produced anywhere" -- including this
// function's own per-row meter.spend call below -- so MaxWork's remaining
// capacity is a unit-correct bound on raw component rows regardless of how
// many of them Part.Where later discards. MaxRows enforcement stays exactly
// where it already lives: workMeter.addFinalRow, once a row has actually
// survived Where.
//
// Query.Limit is then set to rowCap+1, one more than the executor could
// actually use -- enough for traverse to stop enumerating (and accumulating
// memory) the moment it is clear the true result cannot fit the remaining
// work budget, while still letting the caller distinguish "the whole result
// fits" (len(dense) <= rowCap) from "it doesn't" (len(dense) == rowCap+1)
// without ever silently truncating a fitting result down to the budget or
// admitting a non-fitting one -- Query's own documented all-or-nothing
// materialization invariant applies here exactly as it does to every other
// evaluator error in this package.
//
// shortestPathLimit (below) additionally narrows that same rowCap+1 down
// to the query's own user-written LIMIT (when eligible -- see its own
// noResidualWhere gate) precisely because doing so sidesteps the exact
// pre/post-Where unit mismatch this comment just spent two paragraphs ruling
// MaxRows out over: MaxRows is unsafe to fold in here unconditionally
// because it counts POST-filter rows while dense is PRE-filter, and Plan can
// leave a residual cross-symbol conjunct (`s.prop = t.prop`) neither this
// function nor resolveEndpoint has any way to evaluate before Path
// materialization. The user's own LIMIT has no such mismatch ONLY when that
// same residual-conjunct case is absent (noResidualWhere's own check): with
// nothing left for Part.Where to filter, every dense Path this component
// produces is already guaranteed to survive into the final result, so
// stopping traversal once LIMIT many exist is equivalent to enumerating
// everything and truncating afterward -- exactly the property MaxRows
// cannot offer here without that same guarantee. This is why the two
// caps -- MaxRows (never used, mismatched by default) and the user's own
// LIMIT (used, but gated behind confirming the same mismatch cannot occur
// for this specific query) -- get such different treatment despite looking
// like the same "row count" idea at a glance.
//
// unbounded is true (rowCap and memLimit meaningless) when Budgets.MaxWork
// itself is unset, matching traverse.Query.Limit/MemoryLimit's own "0 =>
// unbounded" contract -- expandShortestPathComponent leaves both fields at
// their zero value in that case, preserving today's behavior for every
// caller that runs with no work budget, regardless of whether MaxRows is
// set (MaxRows alone bounds nothing about this component's own raw output,
// only what Execute admits afterward).
//
// memLimit derives from the same rowCap via the exact per-path byte formula
// traverse's own memBudget already applies internally (bfs.go's
// enumerate/pairEnumerate: 12 bytes per node plus 48 bytes overhead),
// scaled by the worst-case path length this query could ever produce (the
// resolved max-hop depth plus one node) -- a second, independent guard
// against a small number of very deep paths exhausting memory even in a
// query whose path *count* alone would fit under Limit.
func shortestPathBudget(meter *workMeter, maxDepth int) (rowCap int, memLimit uint64, unbounded bool) {
	if meter.budget.MaxWork <= 0 {
		return 0, 0, true
	}
	remaining := meter.budget.MaxWork - meter.work
	if remaining < 0 {
		remaining = 0
	}
	rowCap = int(remaining)

	// MaxLiveRows, not the remaining work, is the real ceiling on a dense set
	// this component can hand onward: the conversion loop below calls
	// meter.observeRows as `out` grows, and observeRows refuses any set
	// larger than MaxLiveRows (exec.go). A component with more paths than
	// that therefore declines ErrBudget whatever this function returns -- but
	// only AFTER traverse has materialized the whole []Path, since that loop
	// runs once AllShortestPaths has already returned. Capping here moves the
	// same decline in front of that materialization.
	//
	// Measured, because the reason this was parked was the absence of numbers.
	// On a 302-node, 20,200-edge fixture yielding 1,000,000 five-node paths
	// (103 MiB accounted), this whole function's downstream cost -- the dense
	// []Path plus the *Row and PathVal the loop below converts each path into
	// -- peaked at 443 MiB, about 465 bytes per path, and was then declined.
	// Roughly 85 of those bytes are the dense path itself (traverse's
	// pathSink, whose own allocation now sits at or below the charge
	// accounted here -- see internal/engine/traverse/allocation_test.go); the
	// rest is the row, which MaxLiveRows governs rather than this byte cap.
	// Left at the remaining work, MaxWork's 2^28 admits about 32 GiB
	// accounted and well over a hundred GB resident before anything refuses;
	// at MaxLiveRows the same arithmetic gives about 458 MiB accounted, a
	// 134x reduction. Nothing that serves today stops serving: the cap equals
	// the largest set the conversion loop will accept, so every component at
	// or below it is unaffected and every component above it already failed.
	//
	// A flat byte ceiling would not do: bytesPerPath scales with the query's
	// own resolved depth, so any fixed value tight enough to matter at depth
	// 15 would refuse a query carrying an explicit deep range (`*1..127`)
	// that works today. Deriving both caps from MaxLiveRows keeps them
	// consistent by construction -- and makes maxCypherLiveRows, not this
	// function, the single constant that governs the hazard.
	if live := meter.budget.MaxLiveRows; live > 0 && live < rowCap {
		rowCap = live
	}

	return rowCap, shortestPathBytes(rowCap, maxDepth), false
}

// shortestPathScratchLimit is the traverse.Query.ScratchLimit for a component
// whose shortestPathBudget is rowCap and whose hop bound is maxDepth: the room
// strategy B's distance buffers may reserve.
//
// The buffers are 5 bytes per node of the whole snapshot per small-side
// node, however long the paths, while memLimit is sized for output, by the
// deepest path the query can return. Under dawgs v1.0 that depth is the
// 127-hop clamp for an unbounded pattern, and an explicit `*1..N` can ask
// for as much: 6.6 times the room the same budgets give a path of 15 hops,
// so on a sparse graph the reservation refused nothing -- at the production
// budgets, up to about 1.3 GB of buffers. So under dialect.V1 the buffers
// get the room of a path of at most traverse.MaxDepth hops, the bound an
// unbounded pattern has under dawgs v0.x, or of the pattern's own bound when
// that is shallower. Path output keeps the bound's own room (memLimit).
//
// Under dialect.Legacy this is exactly memLimit, as it has always been: the
// reservation is taken before any output exists, so a scratch cap equal to
// the memory limit refuses precisely what the memory limit alone did.
func shortestPathScratchLimit(d dialect.Dialect, rowCap, maxDepth int) uint64 {
	if d == dialect.V1 && maxDepth > traverse.MaxDepth {
		maxDepth = traverse.MaxDepth
	}
	return shortestPathBytes(rowCap, maxDepth)
}

// rowCapPlusOne is rowCap+1, the enumeration cutoff shortestPathLimit narrows
// from, saturating at math.MaxInt64: with no live-row cap rowCap is the whole
// remaining work, and at math.MaxInt64 the plain sum wrapped negative, which
// traverse reads as no Limit and shortestPathLimit as no room for the query's
// own LIMIT -- so that LIMIT stopped being pushed into the search.
func rowCapPlusOne(rowCap int) int64 {
	if int64(rowCap) == math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(rowCap) + 1
}

// shortestPathBytes is what rowCap+1 paths of at most maxDepth hops are
// charged by traverse's memBudget (bfs.go's enumerate/pairEnumerate: 12
// bytes per node plus 48 per path).
//
// The bound is reckoned as traverse reads it: zero as traverse.MaxDepth
// (expandShortestPathComponent never passes zero; it declines a bound that
// is not positive), and no deeper than MaxRepresentableDepth, since no path
// traverse returns is longer than that whatever the bound (it declines a
// search that would need more). The bound of an unbounded pattern under V1,
// math.MaxInt32, is no path length at all.
//
// The product saturates at math.MaxUint64 rather than wrapping: with no
// live-row cap, rowCap is the remaining work, and a work budget near
// math.MaxInt64 wrapped it -- to zero, which traverse reads as no limit at
// all, or to a few hundred bytes, which declines everything.
func shortestPathBytes(rowCap, maxDepth int) uint64 {
	depth := maxDepth
	if depth <= 0 {
		depth = traverse.MaxDepth
	}
	if depth > traverse.MaxRepresentableDepth {
		depth = traverse.MaxRepresentableDepth
	}
	bytesPerPath := uint64(depth+1)*12 + 48
	paths := uint64(rowCap) + 1
	if paths > math.MaxUint64/bytesPerPath {
		return math.MaxUint64
	}
	return paths * bytesPerPath
}

// shortestPathLimit resolves the traverse.Query.Limit value for one
// shortestPath()/allShortestPaths() component: rowCapPlusOne
// (shortestPathBudget's own pre-existing enumeration cutoff) narrowed down
// to the query's own user-written LIMIT exactly when doing so is safe, and
// left unchanged otherwise. Pulled out of expandShortestPathComponent as its
// own function so each of the narrowing conditions below can be exercised
// directly -- traverse.AllShortestPaths' own memory-budget backstop
// (shortestPathBudget's memLimit doc) is calibrated off the query's
// worst-case possible path depth, not the depth paths in a given graph
// actually turn out to have, so it is frequently far looser than rowCap+1
// and can silently absorb a mistake here behind an identical-looking
// ErrBudget from a different cause, with no observable difference at that
// level between "narrowed correctly" and "narrowed wrong".
//
// The narrowing fires only when: a target is actually threaded in
// (limitTargetSet -- workMeter's own doc on why this, not limitTarget's
// zero value, is what "eligible at all" means), that target is strictly
// positive, it is smaller than rowCapPlusOne (never widen the cutoff -- a
// target the budget cannot afford must still decline exactly as an
// unlimited query would), and the component's Part carries no residual
// WHERE (noResidualWhere, told by enforced what this route itself enforces
// -- see shortestPathBudget's own doc for why that gate is what makes this
// safe at all, the same reason Budgets.MaxRows is never folded in here
// directly).
//
// enforced must say what the traversal ACTUALLY enforced, not what the
// query's endpoints carry: resolveEndpoint hands traverse a side that does
// not narrow as a kind bitmap (or as every node), evaluating none of its
// pushed predicates beyond the kind tests folded into that bitmap. A kind
// disjunction or a negation on such a side (`(t:Group OR t:Domain)`, `NOT
// t.name STARTS WITH 'X'`) is therefore applied only by Part.Where, after
// traverse has already stopped at LIMIT paths -- some of which Part.Where
// then drops. Counting those predicates as enforced served one path where pg
// returns three.
//
// limitTarget == 0 (a literal `LIMIT 0`) is deliberately excluded even
// though workMeter's own convention treats it as a "set" target like any
// other: traverse.Query.Limit's contract is "0 => unbounded" (traverse.go),
// the OPPOSITE of what forwarding a literal zero would need to mean here.
// The query's final answer comes out right either way -- the top-level
// SKIP/LIMIT pass empties the whole result for a literal LIMIT 0 regardless
// of how many rows this component itself produced -- but handing traverse
// limit == 0 would silently trade the tightest cutoff available
// (rowCapPlusOne) for no cutoff at all, enumerating up to whatever the much
// looser memory backstop allows before erroring out, purely wasted work
// this function exists to avoid paying.
func shortestPathLimit(rowCapPlusOne int64, meter *workMeter, part *Part, step *Step, enforced enforcedConjuncts) int64 {
	if meter.limitTargetSet && meter.limitTarget > 0 && meter.limitTarget < rowCapPlusOne && noResidualWhere(part, step, enforced) {
		return meter.limitTarget
	}
	return rowCapPlusOne
}

// strategyBudgetOverrides derives traverse.Query.SideBudget/PairBudget
// overrides from meter's own remaining Budgets.MaxWork, so a shortestPath
// component whose actual configured work budget can comfortably afford more
// preparatory search than traverse's own package-level PairBudget/SideBudget
// constants is not spuriously declined by AllShortestPaths' strategy
// dispatch purely because of those constants -- see traverse.Query's own
// doc for why PairBudget/SideBudget (how much *preparatory* pair/BFS work a
// strategy is willing to attempt before any row exists) is a different axis
// from Limit/MemoryLimit (shortestPathBudget's own concern, bounding
// *output*).
//
// This exists because of a genuine root-cause finding, not a guess: a
// shortestPath query with a fully unconstrained source symbol and a
// terminal kind matching more than traverse.SideBudget (16) nodes --
// exactly "shortestPath((s)-[:...*1..]->(t:Tag_Tier_Zero)) WHERE s<>t"
// against this project's own 300-node/18-Tag_Tier_Zero corpus fixture --
// declines with ErrBudget while meter.work sits at a few hundred against a
// 1<<28 MaxWork budget (confirmed by direct instrumentation, not inferred):
// the actual failure is traverse.AllShortestPaths itself returning
// ErrTooLarge, because neither strategy A (root count x terminal count
// exceeds PairBudget=4096, since the root side is effectively the whole
// snapshot) nor strategy B (18 > SideBudget=16 on the terminal side, and
// the root side is far larger than SideBudget too) accepts the shape --
// not a unit-mixing bug in shortestPathBudget's own rowCap
// arithmetic (that was already fixed in an earlier review pass; see its
// own doc). Wiring this component's traverse.Query exactly the way
// servePathQuery (engine.go) does -- leaving PairBudget/SideBudget at their
// package defaults -- reproduces the identical decline: servePathQuery
// would refuse this exact request too, since PairBudget/SideBudget are
// unconditional package constants no caller has ever been able to
// override. bench/adgen/README.md documents SideBudget=16 as a deliberate
// design constant for that pipeline's own 5M-node benchmark (capping
// synthetic Domain Admins groups at 16 to stay under it) -- raising the
// package constant itself would be a shared, cross-pipeline change this
// task has no scale-validated basis for, and would invalidate that
// documented calibration for servePathQuery/pathbench, which never sets
// these new Query fields and so keeps today's exact dispatch behavior
// unconditionally.
//
// Both overrides are floored at traverse's own current package constant
// (0 is returned -- "use the package default" -- whenever the computed
// affordance is not strictly greater than it), so this can only ever
// widen a strategy dispatch that used to decline, never narrow one that
// used to succeed. meter.budget.MaxWork <= 0 ("no work budget configured",
// a test-only convenience -- production callers always configure MaxWork,
// see serve_cypher.go's maxCypherWork) returns (0, 0): shortestPathBudget's
// own Limit/MemoryLimit are left unbounded in that case too, so this
// leaves traverse's package defaults as the only guard, matching today's
// behavior exactly for that scenario rather than guessing at an
// unconditionally large override with nothing to size it against.
//
// The per-run cost estimate is snap.NodeCount()+snap.EdgeCount() work
// units: a single strategySmallSide BFS run visits at most every node and
// every directed edge once (bfsFrom's own worst case), in the unit traverse
// counts its work in and meter.spend charges everywhere else in this
// package, so remaining MaxWork divided by that estimate is how many such
// runs the query's own budget can afford. strategyPairs' per-pair cost is
// estimated the same way, which is looser than it looks: pairShortest
// (bfs.go) runs a bidirectional meet-in-the-middle search (phase 1, worst
// case comparable to one full BFS) and then, once the distance is known, two
// more depth-capped BFS runs (phase 2) -- up to about three full-graph BFS
// runs a pair.
//
// Neither override bounds anything; they only decide which strategy is
// tried. What bounds the search is traverse.Query.WorkLimit, which
// expandShortestPathComponent sets to the same remaining MaxWork: traverse
// counts every node it expands and every adjacency slot it inspects, stops
// at its next check once past the limit (ErrWorkLimit, so ErrBudget here),
// and reports what it did, which the meter is then charged. Before that
// limit existed, nothing the search did reached the meter, and the floors
// below let strategy A search its default of 4096 pairs over any graph --
// hundreds of times MaxWork on a large one, served. That is also why the
// floors stay: narrowing PairBudget to the whole-graph runs MaxWork affords
// (about 80 on a graph of a million nodes) would decline every multi-pair
// query whose searches are local and cheap, which the work limit serves, in
// exchange only for declining an expensive one before its work rather than
// at the limit.
func strategyBudgetOverrides(meter *workMeter, snap *snapshot.View) (sideBudget, pairBudget int) {
	if meter.budget.MaxWork <= 0 {
		return 0, 0
	}
	remaining := meter.budget.MaxWork - meter.work
	if remaining <= 0 {
		return 0, 0
	}

	perRun := int64(snap.NodeCount() + snap.EdgeCount())
	if perRun <= 0 {
		return 0, 0
	}
	affordable := remaining / perRun

	if affordable > int64(traverse.SideBudget) {
		sideBudget = int(affordable)
	}
	if affordable > int64(traverse.PairBudget) {
		pairBudget = int(affordable)
	}
	return sideBudget, pairBudget
}

// strategyBudgetOverrideForTest, when positive, replaces both budgets
// strategyBudgetOverrides hands traverse, for every shortestPath component,
// with itself, smaller or larger. Zero (always, in production) leaves them
// alone. It exists for the PostgreSQL differentials, whose graphs are far
// too small for the production budgets ever to fall back past strategies A
// and B: a value of one sends any endpoint sets of two or more nodes to the
// strategy those budgets otherwise reserve for large graphs (traverse's
// strategyLevels). Set only through SetStrategyBudgetOverrideForTest, under
// the integration build tag.
var strategyBudgetOverrideForTest atomic.Int64

// resolveEndpointSet materializes every dense node id satisfying nc, in
// ascending order, exactly like scanAnchor's own candidate-source selection
// (id() anchor > objectid anchor > smallest kind bitmap > full scan) --
// reused directly rather than re-implemented -- with nc.Predicates
// additionally evaluated per candidate (EvalPredicate against a throwaway
// single-symbol Row) so a pushed single-symbol WHERE conjunct narrows the
// endpoint set exactly the way it would narrow pg's own seed query, instead
// of only being caught later by Execute's full Part.Where pass over the
// eventually-assembled row. An evaluator error aborts the whole query
// (returned as-is), per Query's documented all-or-nothing materialization
// invariant.
//
// The returned slice is never nil, even when nothing survives: an empty
// non-nil slice is a *constrained, empty* traverse.Endpoint ({IDs: []...}),
// whereas a nil IDs slice would make traverse.Endpoint.Unconstrained() true
// -- silently matching every node in the snapshot instead of none.
func resolveEndpointSet(env *Env, meter *workMeter, sym string, nc *NodeConstraint) ([]snapshot.NodeID, error) {
	rows, err := scanAnchor(env, meter, sym, nc)
	if err != nil {
		return nil, err
	}

	// scanAnchorVisit's admit already evaluated nc.Predicates per candidate
	// (predicatesAdmit) -- the per-row re-check this function used to carry
	// moved there so every anchor consumer narrows early, not just this one.
	ids := make([]snapshot.NodeID, 0, len(rows))
	for _, r := range rows {
		id, _ := r.Node(sym)
		ids = append(ids, id)
	}
	// traverse.Endpoint.IDs must ascend -- Has binary-searches them -- and
	// not every candidate source visits in id order: a plan-time property
	// anchor (PropCandidates) lists an IN list's matches in the order its
	// operands were written. Unsorted, `t.name IN ['c', 'b']` hid b from
	// endpointsIntersect, and a self-endpoint query PostgreSQL rejects with
	// SQLSTATE 22023 was served.
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// resolveEndpoint builds a traverse.Endpoint for one side (sym, constrained
// by nc) of a shortestPath()/allShortestPaths() pattern, materializing a
// concrete node-id set only when nc actually narrows the candidate set --
// see this file's package doc comment for why a wide side left unmaterialized
// is the whole point of this function existing instead of always calling
// resolveEndpointSet:
//
//   - nc == nil, or nc does not narrow (endpointNarrows: no ids or
//     objectid anchor, and every pushed predicate a kind test or a
//     negation) and carries no Kinds -> traverse.Endpoint{}, the same
//     "matches every node" sentinel traverse's own dispatch already
//     understands (traverse.Endpoint.Unconstrained doc).
//   - nc does not narrow but has one or more Kinds ->
//     traverse.Endpoint{Bits: ...}: a single kind reuses the snapshot's own
//     live per-kind bitmap directly (kindsEndpointBitmap), a multi-kind AND
//     intersects them into a freshly allocated one. Neither case visits
//     candidates one at a time the way scanAnchor does, so this is the fix
//     for the wide-kinds-only-side cost this file's package doc describes.
//     Neither evaluates a pushed predicate either -- only a kind test
//     folded into Kinds is enforced -- so the rest wait for Part.Where (see
//     predicatesEnforced below).
//   - anything that actually narrows the set (ids and/or an objectid anchor
//     and/or pushed single-symbol Predicates) -> exactly today's
//     materialized-IDs path (resolveEndpointSet), unchanged: a predicate
//     needs a real Row to evaluate EvalPredicate against, which traverse has
//     no hook for, so a predicate-bearing side must keep paying scanAnchor's
//     per-candidate cost regardless of how narrow the result ends up being.
//
// The empty-vs-unconstrained invariant resolveEndpointSet's own doc comment
// describes holds here too: a constrained side (kinds-only or narrowing)
// that matches zero nodes returns a non-nil-but-empty Bits/IDs value, never
// Endpoint{} -- an allocated zero-population Bitset and an empty non-nil
// []NodeID slice are both, correctly, "matches nothing", never "matches
// everything".
//
// predicatesEnforced reports whether the returned Endpoint admits only nodes
// satisfying EVERY one of nc's pushed predicates, as opposed to leaving some
// of them to Part.Where. A materialized side always does (scanAnchor
// evaluates them all per candidate); a kind bitmap does only when every
// predicate is a kind test folded into that bitmap (kindBitmapEnforces); an
// unconstrained side does only when there are none. A per-pair answer is
// correct either way -- each pair's paths do not depend on the others, and
// Part.Where filters whatever this leaves over -- but two callers must
// know: traverse.ModeAll, whose overall shortest length depends on every
// pair (expandShortestPathComponent resolves an unenforced side exactly for
// it), and a LIMIT pushed into traverse, which counts paths before
// Part.Where runs (shortestPathLimit).
func resolveEndpoint(env *Env, meter *workMeter, sym string, nc *NodeConstraint) (ep traverse.Endpoint, predicatesEnforced bool, err error) {
	if nc == nil {
		return traverse.Endpoint{}, true, nil
	}
	if !endpointNarrows(nc) {
		enforced := kindBitmapEnforces(env, sym, nc)
		if len(nc.Kinds) == 0 {
			// nc is non-nil but narrows nothing and names no kind: as a
			// candidate source it means the same thing nc == nil does
			// above, so it gets the same treatment -- any kind-test or
			// negated predicate it carries is left to Part.Where
			// (predicatesEnforced). Plan genuinely produces this shape --
			// a bare shortestPath endpoint with no label at all, e.g.
			// `shortestPath((s)-[:E*1..]->(t:Target)) WHERE s<>t`, gives s
			// exactly this &NodeConstraint{} (every field nil/empty), not a
			// nil *NodeConstraint -- so this is a real, reachable branch,
			// not dead code.
			//
			// Two behavior consequences follow from treating it as
			// unconstrained instead of materializing it (which is what this
			// function is for -- see its own doc):
			//
			//  1. Before this function existed, resolveEndpointSet's
			//     scanAnchorVisit fell through to its own default case for
			//     this exact shape (no ids/objectid/kinds) -- a full
			//     env.Snap.NodeCount() scan, admitting (and meter.spend-ing
			//     2 units for) every node in the snapshot. Returning
			//     Endpoint{} here instead means that pre-BFS charge drops to
			//     zero, so shortestPathBudget's rowCap and
			//     strategyBudgetOverrides' affordable are both computed
			//     against a larger remaining work budget than they would
			//     have been -- a real, intended effect of this fix (the
			//     same wide-side-must-not-be-materialized goal this file's
			//     package doc describes), not an oversight.
			//
			//  2. traverse.AllShortestPaths' strategyPairs dispatch case
			//     requires BOTH sides to report !Unconstrained() (its own
			//     switch, traverse.go). A bare endpoint that used to
			//     materialize as "every node in the snapshot, as an
			//     explicit IDs slice" satisfied that (a real, if maximal,
			//     constrained set); as Endpoint{} it no longer does, so
			//     strategyPairs is never reachable for a bare-endpoint
			//     query. On a small enough graph (root count * terminal
			//     count within PairBudget) that used to mean served by
			//     strategyPairs; now, with default budgets and a terminal
			//     side larger than SideBudget, a shortestPath goes to
			//     strategyLevels (traverse's strategy D, which this
			//     package's work limit makes available) and an
			//     allShortestPaths declines ErrTooLarge, mapped by this
			//     package to ErrBudget. That decline is safe -- the caller
			//     falls back to querying PostgreSQL directly -- but it is
			//     a genuine, user-visible change in which small-graph
			//     bare-endpoint queries the in-memory path engine itself
			//     can still serve, not something this comment gets to
			//     assert away.
			return traverse.Endpoint{}, enforced, nil
		}
		return traverse.Endpoint{Bits: kindsEndpointBitmap(env, nc.Kinds)}, enforced, nil
	}

	ids, err := resolveEndpointSet(env, meter, sym, nc)
	if err != nil {
		return traverse.Endpoint{}, false, err
	}
	return traverse.Endpoint{IDs: ids}, true, nil
}

// kindBitmapEnforces reports whether nc's kind bitmap -- all resolveEndpoint
// hands traverse for a side that does not narrow -- already enforces every
// one of nc's pushed predicates. That holds exactly when each is a kind test
// extractKindConjunct folded into nc.Kinds (`WHERE (t:Tag_Tier_Zero)`, which
// the shipped Tier Zero prebuilts are written with). A kind disjunction, a
// negation, or a property test is in no bitmap; with no kinds at all there
// is no bitmap either, so any predicate at all is left to Part.Where.
func kindBitmapEnforces(env *Env, sym string, nc *NodeConstraint) bool {
	for _, p := range nc.Predicates {
		km, ok := foldableKindConjunct(sym, p)
		if !ok {
			return false
		}
		for _, kind := range km.Kinds {
			id, ok := env.Snap.Kinds().ID(kind.String())
			if !ok || !containsKindID(nc.Kinds, id) {
				return false
			}
		}
	}
	return true
}

// kindsEndpointBitmap returns the traverse.Endpoint{Bits} value for a
// kinds-only NodeConstraint: kinds are AND-ed together (nodeSatisfiesConstraint
// requires every one of them, and so does this), so a single kind reuses the
// snapshot's own live per-kind bitmap directly (no copy -- neither this
// package nor traverse ever mutates an Endpoint's Bits), while more than one
// intersects them into a freshly allocated Bitset, iterating whichever input
// is smallest so the cost is proportional to the smallest candidate kind
// rather than the snapshot's total node count. Mirrors the servePathQuery
// path's own resolveKindsEndpoint/intersectBitmaps kind-intersection
// approach, reimplemented here (rather than imported) because that code
// lives in a package that already imports this one.
func kindsEndpointBitmap(env *Env, kinds []snapshot.KindID) *snapshot.Bitset {
	if len(kinds) == 1 {
		return env.Snap.NodesOfKind(kinds[0])
	}

	bitmaps := make([]*snapshot.Bitset, len(kinds))
	for i, k := range kinds {
		bitmaps[i] = env.Snap.NodesOfKind(k)
	}
	smallest := bitmaps[0]
	for _, bm := range bitmaps[1:] {
		if bm.Count() < smallest.Count() {
			smallest = bm
		}
	}

	result := snapshot.NewBitset(env.Snap.NodeCount())
	smallest.Iterate(func(id snapshot.NodeID) bool {
		for _, bm := range bitmaps {
			if bm != smallest && !bm.Has(id) {
				return true
			}
		}
		result.Set(id)
		return true
	})
	return result
}

// endpointsIntersect reports whether roots and terminals (snap gives
// Endpoint.Count/Iterate the "matches every node" default's own overlay-
// aware node count and Alive check) share at least one dense id -- the
// traverse.Endpoint-aware replacement for the old materialized-slice
// idsIntersect, preserving its exact semantics (a plain set-membership
// overlap test) rather than traverse.SelfEndpointConflict's additional
// out-degree>0 requirement: see ErrSelfEndpoint's own doc comment for why
// this package's self-endpoint rule must stay exactly what it always was.
// traverse.EndpointsIntersect does the work: it iterates whichever side
// Count(total) reports as smaller and probes it against the other via Has,
// so a Bits-vs-Bits or Bits-vs-IDs pair costs at most the smaller side's own
// population, and neither side is ever materialized purely to run this
// check.
func endpointsIntersect(snap *snapshot.View, roots, terminals traverse.Endpoint) bool {
	return traverse.EndpointsIntersect(snap, roots, terminals)
}

// kindLevelSelfEndpoint reports whether a node could trip dawgs' primer
// self-endpoint guard once the seed side is taken at the level of its kinds
// alone (an endpoint with no kinds admitting every node). dawgs seeds from
// either side, so both are checked: seeding from the roots walks outgoing
// edges and tests each edge's start against the terminals, seeding from the
// terminals walks incoming edges and tests each edge's end against the
// roots. roots and terminals are the resolved endpoint sets (a superset where
// a side was handed over as a kind bitmap). Edges of any kind count: the
// guard may run before the kind filter beside it.
func kindLevelSelfEndpoint(env *Env, part *Part, step *Step, roots, terminals traverse.Endpoint) bool {
	kindLevel := func(nc *NodeConstraint) traverse.Endpoint {
		if nc == nil || len(nc.Kinds) == 0 {
			return traverse.Endpoint{}
		}
		return traverse.Endpoint{Bits: kindsEndpointBitmap(env, nc.Kinds)}
	}
	return sharedNodeWithEdge(env, kindLevel(part.Nodes[step.FromSym]), terminals, true) ||
		sharedNodeWithEdge(env, kindLevel(part.Nodes[step.ToSym]), roots, false)
}

// sharedNodeWithEdge reports whether some node in both a and b has an
// outgoing (outgoing true) or incoming edge, iterating the smaller side and
// stopping at the first such node.
func sharedNodeWithEdge(env *Env, a, b traverse.Endpoint, outgoing bool) bool {
	total := env.Snap.NodeCount()
	if b.Count(total) < a.Count(total) {
		a, b = b, a
	}
	found := false
	hasEdge := func(snapshot.NodeID, snapshot.KindID, uint64) bool {
		found = true
		return false
	}
	a.Iterate(env.Snap, func(id snapshot.NodeID) bool {
		if !b.Has(id) {
			return true
		}
		if outgoing {
			env.Snap.OutEdges(id, hasEdge)
		} else {
			env.Snap.InEdges(id, hasEdge)
		}
		return !found
	})
	return found
}

// enforcedConjuncts names which of a Part's WHERE conjuncts one component
// route has already enforced on every row it produces, before the pipeline's
// own Part.Where pass -- the input noResidualWhere needs from its caller,
// since which conjuncts that is depends on the route, not the query.
type enforcedConjuncts struct {
	// fromPredicates/toPredicates: every pushed single-symbol predicate
	// (NodeConstraint.Predicates) of the step's FromSym/ToSym endpoint.
	fromPredicates, toPredicates bool
	// endpointInequality: the `s<>t`/`id(s)<>id(t)` conjunct over the step's
	// own two endpoints.
	endpointInequality bool
}

// noResidualWhere reports whether every conjunct of part.Where (Part's own
// doc: Where is always the Part's complete and sufficient WHERE expression,
// never merely "whatever pushdown left over") is one the calling route has
// already enforced -- enforced says which -- so Execute's post-executor
// Part.Where pass over this component's produced rows can never actually
// reject one of them. That is the precondition a LIMIT pushed into the route
// needs: a row it never got to produce (because production stopped at the
// user's own LIMIT) must never turn out to be one Part.Where would have kept
// while a row it DID produce gets filtered out, which would silently
// under-serve the query relative to full enumeration followed by filtering
// and LIMIT.
//
// plan.go's planPart flattens every WHERE conjunct (including inline-map-
// desugared equalities) into one slice, walks it once to populate both
// Part.Where (via rebuildConjunction, ANDing the same slice back together)
// and every single-symbol conjunct's NodeConstraint.Predicates entry
// (pushdown) -- the identical conjunct value, not a copy, ends up in both
// places. So re-flattening part.Where (flattenTopLevelConjuncts, the same
// function planPart itself used to build that slice in the first place) and
// checking each resulting conjunct for reference equality against an
// endpoint's own Predicates exactly recovers "did pushdown put this piece on
// that endpoint". The endpoint inequality is recognized the same structural
// way finalizeShortestPaths recognizes it (variableInequality/idInequality).
//
// Being pushed is not the same as being enforced, and conflating the two is
// what served short answers: the reverse var-length walk used to test its
// near endpoint on kinds alone, a shortestPath side that does not narrow is
// still handed to traverse as a bare kind bitmap (resolveEndpoint), and no
// var-length walk checks the endpoint inequality -- yet all three were
// counted as applied, so the route stopped at LIMIT rows and Part.Where then
// dropped some of them. Hence the caller states what it enforces.
//
// Any other conjunct -- one touching some other symbol entirely (a wholly
// separate MATCH pattern's own predicate sharing this Part), or one touching
// both of step's endpoints together (e.g. `s.group = t.group`, which cannot
// be a single-symbol Predicates entry for either) -- is never accounted for,
// correctly making this false: the pushdown must stay off whenever any such
// conjunct exists, regardless of how small or large its eventual filtering
// effect turns out to be.
func noResidualWhere(part *Part, step *Step, enforced enforcedConjuncts) bool {
	fromNC, toNC := part.Nodes[step.FromSym], part.Nodes[step.ToSym]
	for _, c := range flattenTopLevelConjuncts(part.Where) {
		if enforced.fromPredicates && predicateBelongsTo(fromNC, c) {
			continue
		}
		if enforced.toPredicates && predicateBelongsTo(toNC, c) {
			continue
		}
		if enforced.endpointInequality && (variableInequality(c, step.FromSym, step.ToSym) || idInequality(c, step.FromSym, step.ToSym)) {
			continue
		}
		return false
	}
	return true
}

// predicateBelongsTo reports whether c is, by reference (see
// noResidualWhere's own doc comment for why identity rather than structural
// equality is exactly right here), one of nc's own pushed single-symbol
// Predicates.
func predicateBelongsTo(nc *NodeConstraint, c cypher.Expression) bool {
	if nc == nil {
		return false
	}
	for _, p := range nc.Predicates {
		if p == c {
			return true
		}
	}
	return false
}

// kindMaskFor builds the *snapshot.KindMask traverse.Query.Kinds expects from
// a Step's EdgeKinds list, or nil (traverse's own "every kind allowed"
// sentinel, matching edgeKindOK's identical "empty = any" contract) when
// EdgeKinds is empty.
//
// The mask's own ceiling is max(env.Snap.MaxKindID(), every id in kinds),
// not env.Snap.MaxKindID() alone. Snap.MaxKindID() already raises the base
// snapshot's own MaxKindID (whichever kinds the BASE graph's own nodes and
// edges actually carry, snapshot.Builder.Build's doc) to also cover any kind
// a delta segment introduced later (snapshot.View.MaxKindID's own doc), so
// a step whose relationship pattern names a kind first introduced by a
// delta segment (kinds is resolved from the pattern's own kind names via
// snap.Kinds().ID, which is itself overlay-aware) is already covered without
// this function doing anything extra. The per-kinds loop below instead
// covers a second, independent gap that predates overlays entirely: kind
// NAMES are resolved against the database's whole global `kind` table
// (snapshot.KindTable's own doc), which can register more kinds than this
// one graph's nodes/edges ever used -- so a resolved KindID can still exceed
// even the merged Snap.MaxKindID() ceiling. Either gap left unfixed has the
// identical failure mode: snapshot.KindMask.Set/Has both silently no-op for
// any id above the mask's own ceiling, so every edge of that kind would be
// filtered out of the traversal as if the mask had never been given the
// kind in the first place -- not merely a missed optimization, but a query
// one path down this specific chain (a shortestPath()/allShortestPaths()
// step whose only admissible edges were all of that kind) silently
// under-answers, rather than over-answering, WHICH edges Query.Kinds admits.
func kindMaskFor(env *Env, kinds []snapshot.KindID) *snapshot.KindMask {
	if len(kinds) == 0 {
		return nil
	}
	maxKindID := env.Snap.MaxKindID()
	for _, k := range kinds {
		if k > maxKindID {
			maxKindID = k
		}
	}
	mask := snapshot.NewKindMask(maxKindID)
	for _, k := range kinds {
		mask.Set(k)
	}
	return mask
}

// errConvertPathEdgeNotFound is returned by convertPath when a traverse.Path
// hop has no matching (target, kind) slot anywhere in the source node's own
// forward-CSR segment. Per convertPath's own doc comment this should be
// unreachable for any Path traverse.AllShortestPaths actually returns against
// a real snapshot -- it exists only so convertPath can fail loudly (aborting
// the whole query, which the caller is expected to delegate to PostgreSQL --
// see expandShortestPathComponent's own error-handling doc) rather than
// silently synthesize a wrong EdgeRef, if that invariant is ever violated
// (e.g. by a hand-built test snapshot, or a future traverse.Path source this
// package doesn't control).
var errConvertPathEdgeNotFound = errors.New("interpret: convertPath: no forward-CSR edge found for path hop")

// pathHop names the edge behind one hop of a traverse.Path by everything the
// Path says about it.
type pathHop struct {
	from, to snapshot.NodeID
	kind     snapshot.KindID
}

// hopEdge is what resolvePathHops found for a pathHop; found is false when
// from's adjacency holds no such edge.
type hopEdge struct {
	ref   EdgeRef
	found bool
}

// resolvePathHops finds the edge behind every hop of paths, for convertPath.
// Paths out of one hub share its adjacency, so the distinct hops are gathered
// first and each node they leave has its outgoing edges read once, up to the
// last hop looked for: a lookup per path would read a hub's edges once for
// every path through it, the square of its fan-out. Every slot read is
// charged to meter.
//
// A hop resolves to the first slot matching its target and kind. The
// database's edge table enforces uniqueness on (start_id, end_id, kind_id)
// (see hydrate.go's doc comment on edgeKey), so in a real snapshot at most
// one slot can match a given hop -- the first match found is therefore *the*
// edge, not merely *an* edge, for every snapshot this package actually serves
// queries against. Only a hand-built test snapshot could stage two edges of
// the same kind between the same ordered pair (Builder.AddEdge performs no
// such uniqueness check), and traverse.Path itself carries no edge id to
// disambiguate between them in that degenerate case; the first match is the
// best available deterministic choice there.
func resolvePathHops(env *Env, meter *workMeter, paths []traverse.Path) (map[pathHop]hopEdge, error) {
	edges := map[pathHop]hopEdge{}
	unresolved := map[snapshot.NodeID]int{}
	var sources []snapshot.NodeID
	for _, p := range paths {
		for i, k := range p.Kinds {
			hop := pathHop{p.Nodes[i], p.Nodes[i+1], k}
			if _, seen := edges[hop]; seen {
				continue
			}
			edges[hop] = hopEdge{}
			if unresolved[hop.from] == 0 {
				sources = append(sources, hop.from)
			}
			unresolved[hop.from]++
		}
	}

	overlay := env.Snap.Overlay()
	for _, u := range sources {
		var slots int64
		left := unresolved[u]
		// visit reports whether u still has hops to resolve.
		visit := func(target snapshot.NodeID, kind snapshot.KindID, ref EdgeRef) bool {
			slots++
			hop := pathHop{u, target, kind}
			if e, wanted := edges[hop]; wanted && !e.found {
				edges[hop] = hopEdge{ref: ref, found: true}
				left--
			}
			return left > 0
		}
		if overlay {
			env.Snap.OutEdges(u, func(target snapshot.NodeID, kind snapshot.KindID, edgeID uint64) bool {
				return visit(target, kind, EdgeRef{EdgeID: edgeID})
			})
		} else {
			targets, kinds, _ := env.Snap.Out(u)
			lo := env.Snap.Base().OutOffsets[u]
			for j, target := range targets {
				if !visit(target, kinds[j], EdgeRef{Fwd: lo + uint64(j)}) {
					break
				}
			}
		}
		if err := meter.spend(slots); err != nil {
			return nil, err
		}
	}
	return edges, nil
}

// convertPath converts one traverse.Path (a node sequence plus one edge kind
// per hop) into a *PathVal (a node sequence plus one EdgeRef per hop), taking
// each hop's edge from edges (resolvePathHops).
//
// A hop with NO matching slot at all should never happen against a
// real snapshot: every traverse.Path this package ever converts was produced
// by traverse.AllShortestPaths walking that exact snapshot's own forward CSR
// one hop at a time (see bfs.go's enumerate/pairEnumerate, which only ever
// push a candidate hop after reading it straight off s.Out(u)), so the same
// (source, target, kind) triple resolvePathHops looks for is, by
// construction, a triple traverse itself just walked across in that CSR.
// Only a Path fabricated by hand (as this file's own unit test does, to
// exercise this branch at all) or a future caller handing convertPath a Path
// computed against a different snapshot than env.Snap could ever reach this
// case for real. Rather than fall back to a fabricated EdgeRef{Fwd: 0} (which
// would silently alias whatever real, unrelated edge happens to occupy
// forward-CSR slot 0), convertPath reports the mismatch as an error, which
// aborts the whole query -- exactly the same "decline and delegate" posture
// this package uses for every other evaluator error, and strictly safer than
// serving a corrupted PathVal.
func convertPath(edges map[pathHop]hopEdge, p traverse.Path) (*PathVal, error) {
	refs := make([]EdgeRef, len(p.Kinds))
	for i, k := range p.Kinds {
		u, w := p.Nodes[i], p.Nodes[i+1]
		e := edges[pathHop{u, w, k}]
		if !e.found {
			return nil, fmt.Errorf("interpret: convertPath: hop %d (node %d -> node %d, kind %d): %w", i, u, w, k, errConvertPathEdgeNotFound)
		}
		refs[i] = e.ref
	}
	return &PathVal{
		Nodes: append([]snapshot.NodeID(nil), p.Nodes...),
		Edges: refs,
	}, nil
}

// reversePathVal reverses pv's Nodes and Edges slices in place, turning a
// PathVal built in graph-TRAVERSAL order into one describing the identical
// path in the opposite node sequence -- needed for a step whose ORIGINAL
// Cypher pattern used a backward arrow (`<-`):
// buildStep normalizes such a step by swapping FromSym/ToSym so the
// recorded Step.Direction always matches the graph's own forward-CSR
// traversal direction (Step.Reversed's own doc), which means every PathVal
// this package assembles from a Reversed step's own expansion
// (expandVarLengthTrailsForSeed, expandShortestPathComponent) comes out
// with the far (traversal-source) endpoint first -- correct for a forward
// arrow, backward for one of these, relative to Cypher's (and pg's) own
// "a path's node sequence follows the pattern as WRITTEN" semantics. A
// live-pg differential probe confirmed this directly: `MATCH p =
// (t:Group)<-[:MemberOf*1..]-(a) RETURN p` renders p's first node as t (the
// pattern's own first-written variable) on both a real pg database and any
// correct engine, never a (the traversal source) -- this package's own
// PathVal construction got that backward until this fix.
//
// Reordering the slice alone is sufficient to re-describe the same path
// back-to-front: an EdgeRef's own start/end/kind are derived structurally
// from the snapshot's CSR data by materializeEdge, never from the edge's
// position within a path, so no edge itself needs touching, only which
// slot of Nodes/Edges it occupies.
func reversePathVal(pv *PathVal) {
	if pv == nil {
		return
	}
	for i, j := 0, len(pv.Nodes)-1; i < j; i, j = i+1, j-1 {
		pv.Nodes[i], pv.Nodes[j] = pv.Nodes[j], pv.Nodes[i]
	}
	for i, j := 0, len(pv.Edges)-1; i < j; i, j = i+1, j-1 {
		pv.Edges[i], pv.Edges[j] = pv.Edges[j], pv.Edges[i]
	}
}
