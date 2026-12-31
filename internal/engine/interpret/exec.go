// SPDX-License-Identifier: Apache-2.0

// exec.go implements the executor: turning one Plan-
// compiled Query into a fully materialized ResultSet by scanning/expanding
// each Part's pattern directly over the snapshot's CSR arrays and property
// bags, joining shared variables by binding identity, filtering by WHERE,
// and projecting the RETURN clause.
//
// This file provides the single-Part machinery every Query shape this
// package serves is built from: pattern matching within one Part
// (matchPart/runComponent, fixed-length Steps here, variable-length/
// shortestPath Steps dispatched out to expand.go), WHERE filtering, and
// RETURN projection. pipeline.go's runQuery is what actually drives
// Execute end to end -- chaining Part[0] and Part[1] across a WITH boundary
// via this file's own cartesianJoin/mergeRowInto row-merge primitives,
// applying WITH's grouping/aggregation, and finishing with RETURN DISTINCT/
// ORDER BY/SKIP/LIMIT -- reusing this file's per-Part machinery unchanged
// rather than duplicating it. Everything neither this file nor pipeline.go
// recognizes is declined via the unexported errUnsupportedStep sentinel
// rather than guessed at -- exactly like Plan's own default-deny posture,
// and for the same reason: a caller that receives errUnsupportedStep (or any
// other error out of Execute) is expected to delegate the whole query to
// PostgreSQL, which is always correct.
//
// projectItem has an explicit OutPath case for a bare path-variable RETURN
// item, reading whatever expand.go's variable-length expansion functions or
// this file's assembleChainPathVal bound via Row.SetPathVar (always a
// *PathVal in this package).

package interpret

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/traverse"
)

// ErrBudget is returned by Execute when a query's row or work budget (see
// Budgets) is exceeded during materialization.
var ErrBudget = errors.New("interpret: budget exceeded")

// ErrUnknownDialect is returned by Execute when Env.Dialect is
// dialect.Unknown: the linked dawgs version is not one the engine has vetted,
// so it does not know which answers PostgreSQL gives.
var ErrUnknownDialect = errors.New("interpret: unknown dawgs dialect")

// errUnsupportedStep marks a query shape this file itself does not handle:
// a var-length or shortestPath/allShortestPaths Step (expand.go's territory),
// or a WITH clause / ORDER BY / SKIP / LIMIT / RETURN DISTINCT (pipeline.go's).
// It is unexported deliberately -- a caller only needs to know Execute
// declined and must delegate the whole query to PostgreSQL, not which part of
// the package might later lift the restriction.
var errUnsupportedStep = errors.New("interpret: unsupported step")

// errUnboundSymbol reports a pattern symbol an expansion needs bound that the
// row does not bind. Every row a walk grows was seeded on some symbol, and a
// walk reaching for another one means the seed and the walk disagree about
// where the component starts -- an executor inconsistency. It fails the
// query, which then goes to PostgreSQL; reading the missing binding as the
// zero NodeID instead expanded from whatever dense node 0 is and served that.
var errUnboundSymbol = errors.New("interpret: pattern symbol not bound")

// Budgets caps one Execute call's cost. MaxRows caps the number of rows
// admitted into the final result (checked exactly, the moment a row would
// exceed it); MaxWork caps a generic work-unit counter accumulated across
// the whole materialization (+1 per node visited in a scan, +1 per
// adjacency slot inspected during expansion, +1 per row produced anywhere
// -- component rows, cartesian-joined rows, and final rows alike -- and more
// for a row wide enough that copying it costs more, and for a condition or
// projection evaluated on it: grow and evalUnits, row_size.go),
// rechecked every 1024 units for efficiency plus once, unconditionally,
// before Execute returns a successful ResultSet (so a query whose total
// work never crosses a 1024-unit boundary is still correctly bounded). A
// zero or negative field means "unlimited" for that dimension.
type Budgets struct {
	MaxRows int
	MaxWork int64

	// MaxLiveRows caps what the query holds at once, which is what actually
	// bounds this executor's memory. MaxWork cannot: it is a CUMULATIVE
	// counter over the whole query, charged +1 per row produced among much
	// cheaper events (adjacency slots, node visits), so a budget loose
	// enough to let a legitimate deep traversal inspect a hundred million
	// adjacency slots also lets a pathological one accumulate a hundred
	// million live rows -- tens of gigabytes, and an OOM-killed container
	// rather than a decline. Exceeding this is ErrBudget like any other
	// overrun, so the query delegates to PostgreSQL, which spills to disk
	// instead of dying.
	//
	// It caps two things: the rows held, at MaxLiveRows, and their bytes, at
	// MaxLiveRows * LiveRowBytes (row_size.go). Rows of a one- or two-step
	// pattern reach the first, whose rows are smaller than LiveRowBytes;
	// rows a query's text makes wider (more steps, columns, aggregates or
	// WITH items) reach the second sooner. Grouping keys, id sets, DISTINCT
	// and join keys and projected columns count among the bytes.
	//
	// Zero or negative means "unlimited", matching the other two fields.
	MaxLiveRows int
}

// OutKind discriminates OutVal's payload.
type OutKind uint8

const (
	OutNode OutKind = iota
	OutEdge
	OutPath
	OutScalar
)

// OutVal is one projected RETURN column's value for one result row. Exactly
// one of Node/Edge/Path/Scalar is meaningful, per Kind.
//
// ScalarAbsent (meaningful only when Kind == OutScalar) distinguishes an
// absent property lookup (EvalValue's ok == false; Scalar left at its zero
// value, nil) from a genuinely PRESENT JSON null (EvalValue's (nil, true) --
// PropStore's own "stored null, distinguishable from absence" contract,
// still nil here but ScalarAbsent == false). Both render identically as
// null in the projected VALUE, so this flag exists purely for row-identity
// purposes -- RETURN DISTINCT's dedup key and WITH grouping's group key
// (pipeline.go's outValKey/appendSymbolKey) -- because PostgreSQL itself
// treats them as different jsonb values for exactly those purposes: an
// absent property renders as SQL NULL (jsonb's `->` on a missing key), and
// SQL NULL groups/dedups together with every other SQL NULL; a stored JSON
// null renders as the non-NULL value 'null'::jsonb, which groups/dedups
// only with other 'null'::jsonb values, never with SQL NULL. Collapsing the
// two into one dedup bucket (this package's original behavior, before this
// field existed) under-counts DISTINCT/grouped rows relative to pg whenever
// a query's result mixes both across different rows.
type OutVal struct {
	Kind         OutKind
	Node         snapshot.NodeID
	Edge         EdgeRef
	Path         *PathVal
	Scalar       any
	ScalarAbsent bool
}

// PathVal is a materialized path value: an alternating node/edge sequence,
// Nodes[i] connected to Nodes[i+1] by Edges[i]. Declared here because
// ResultSet/OutVal need the type; this file's assembleChainPathVal
// constructs them for named paths in mixed fixed/variable-length chains, while
// expand.go's expansion functions construct them for standalone
// variable-length and shortest-path patterns. A zero-length `*0..` path is
// the one-node path of its start node (one Nodes entry, no Edges), exactly as
// PostgreSQL returns it.
type PathVal struct {
	Nodes []snapshot.NodeID
	Edges []EdgeRef
}

// ResultSet is Execute's fully materialized output: Keys are the RETURN
// column names in projection order, and each Rows[i] has exactly
// len(Keys) entries, aligned with Keys.
type ResultSet struct {
	Keys []string
	Rows [][]OutVal

	// ShortestPathStrategy names the strategy traverse ran for the query's
	// shortestPath/allShortestPaths pattern, empty when it has none (or it
	// never reached the search). A query Plan accepts has at most one such
	// pattern (countShortestSteps), run once, so this is its search's
	// strategy. The engine's served log line reports it.
	ShortestPathStrategy traverse.Strategy
}

// --- work accounting ---------------------------------------------------

// workMeter accumulates Budgets.MaxWork's generic work-unit counter and
// Budgets.MaxRows' exact final-row count over the course of one Execute
// call. See Budgets' doc comment for the exact accounting/checking policy.
//
// limitTarget/limitTargetSet thread runQuery's own LIMIT-early-termination
// target (pipeline.go's limitTarget(q)) down to a component executor that
// has no direct access to the Query itself -- expandShortestPathComponent
// (expand.go) receives only (env, meter, part, step), several calls below
// runQuery, so the meter (which already reaches every producer) carries
// this instead of widening that call chain's signatures. runQuery sets both
// fields exactly once, near the top of its own body, but ONLY for a
// single-Part query (see its own comment on that gate: a 2-Part query's
// final LIMIT target counts WITH-stage output rows, an entirely different
// quantity from how many rows Part[0]'s own shortestPath component needs to
// produce, so threading it through for a 2-Part query would be wrong, not
// merely unnecessary). Every other case -- a 2-Part query, and every test
// that builds a workMeter directly without going through runQuery at all --
// leaves limitTargetSet at its zero value (false), which every reader of
// these fields must treat identically to pipeline.go's own limitTarget(q)
// returning -1: "no LIMIT pushdown here, run the unlimited path". Do NOT
// repurpose limitTarget's zero value (0) as that sentinel -- 0 is a value
// the meter must still be able to represent faithfully (a literal
// `LIMIT 0`, which is set, not absent), so only limitTargetSet distinguishes
// "unset" from "set, whatever the target turns out to be". This does NOT
// mean every reader treats limitTarget == 0 the same as a positive target,
// though: traverse.Query.Limit's own contract is "0 => unbounded" (the
// opposite of a cutoff), so expand.go's shortestPathLimit further excludes
// limitTarget == 0 from ever narrowing its own cap, even when
// limitTargetSet is true -- see that function's own doc comment.
//
// ctx is the request's context (Env.Ctx), nil for none; check -- run every
// 1024 work units and once before a result is returned -- fails with its
// error once it is done, so a cancelled request stops within a bounded
// amount of work instead of running to its budgets.
type workMeter struct {
	budget         Budgets
	ctx            context.Context
	work           int64
	unchecked      int64
	limitTarget    int64
	limitTargetSet bool
	finalRows      int
	peakRows       int

	// live is the size of the row set last observed (observeRows), the one
	// being built. held is what the query keeps alive beside it: the input
	// rows of the operator building it, rows matched for other parts of the
	// query, and the keys, id sets and projected columns kept with them
	// (hold, holdBytes). trailRows is the live rows' worth of deep trail
	// state a trail walk holds (holdTrail): frames on its stack, and rows it
	// copied a long trail into; zero for every trail shorter than
	// deepTrailHops. The three are bounded together (checkLive).
	live      rowSize
	held      rowSize
	trailRows int64

	// shortestStrategy is the strategy the query's shortest-path search ran
	// (expandShortestPathComponent), handed to ResultSet by Execute.
	shortestStrategy traverse.Strategy
}

// ShortestPathStrategy is the strategy the query's shortest-path search ran,
// empty when it ran none.
func (m *workMeter) ShortestPathStrategy() traverse.Strategy {
	return m.shortestStrategy
}

// observeRows reports the current size of a materialized intermediate row
// set. Called as such a set grows -- not after it is finished -- so a
// runaway expansion is refused while it is still small enough to refuse,
// rather than after the allocation that would have killed the process.
//
// Checked exactly rather than sampled: unlike work units, where an
// outstanding balance below the 1024 threshold is immaterial, a single
// oversized row set IS the failure being prevented.
//
// size replaces what was last observed. A caller whose input rows are still
// alive holds them first (hold); grow adds one row to a set being built.
func (m *workMeter) observeRows(size rowSize) error {
	if size.rows > m.peakRows {
		m.peakRows = size.rows
	}
	m.live = size
	return m.checkLive()
}

// checkLive fails with ErrBudget once the row set last observed, what is held
// beside it and the deep trail state together exceed MaxLiveRows, in rows or
// in bytes (LiveRowBytes). A row of deep trail state counts as a whole live
// row on both sides.
func (m *workMeter) checkLive() error {
	if m.budget.MaxLiveRows <= 0 {
		return nil
	}
	left := int64(m.budget.MaxLiveRows) - m.trailRows
	if int64(m.live.rows+m.held.rows) > left || m.live.bytes+m.held.bytes > left*LiveRowBytes {
		return ErrBudget
	}
	return nil
}

// liveBytesLeft is how many bytes the query may still hold, math.MaxUint64
// without a live-row budget.
func (m *workMeter) liveBytesLeft() uint64 {
	if m.budget.MaxLiveRows <= 0 {
		return math.MaxUint64
	}
	left := (int64(m.budget.MaxLiveRows)-m.trailRows)*LiveRowBytes - m.live.bytes - m.held.bytes
	return uint64(max(left, 1))
}

// holdTrail accounts units more live rows of deep trail state (see expand.go's
// trailWalk) and fails with ErrBudget once that state and the row set last
// observed together exceed MaxLiveRows (checkLive). observeRows cannot see
// the frames of a trail walk's stack, which under dawgs v1.0 -- no cap on an
// unbounded pattern -- grow with the depth, and rowBytes leaves the edges of a
// row's long trail to it. releaseTrail returns units when a frame is popped.
func (m *workMeter) holdTrail(units int64) error {
	m.trailRows += units
	return m.checkLive()
}

func (m *workMeter) releaseTrail(units int64) {
	m.trailRows -= units
}

// spend adds units to the work counter, checking it against
// budget.MaxWork every 1024 units (an outstanding balance below that
// threshold is caught by the mandatory final check instead -- see check).
func (m *workMeter) spend(units int64) error {
	m.work += units
	m.unchecked += units
	if m.unchecked < 1024 {
		return nil
	}
	m.unchecked = 0
	return m.check()
}

// pass is spend for a loop over rows that were charged when they were
// produced: units is what this pass costs beyond that, often nothing, and the
// row counts towards the next check all the same, so a request cancelled
// inside the loop stops it.
func (m *workMeter) pass(units int64) error {
	m.unchecked++
	return m.spend(units)
}

// spendProduct charges the whole size of a row product up front, so a join
// too large to build is refused before anything is allocated for it. The
// multiplication is done in float64 first: left*right as int64 can itself
// overflow at these sizes (a 3-billion-row product squared does not fit),
// and an overflowed product could wrap to something small enough to look
// affordable.
//
// A product beyond either budget is ErrBudget, exactly as reaching the same
// total one row at a time would be, so the caller delegates to PostgreSQL
// instead of trying to hold the result.
func (m *workMeter) spendProduct(left, right int) error {
	if left == 0 || right == 0 {
		return nil
	}
	product := float64(left) * float64(right)
	if m.budget.MaxWork > 0 && product > float64(m.budget.MaxWork) {
		return ErrBudget
	}
	if m.budget.MaxRows > 0 && product > float64(m.budget.MaxRows) {
		return ErrBudget
	}
	// Within budget, so the exact total is representable and is charged
	// through the ordinary counter.
	return m.spend(int64(left) * int64(right))
}

// check compares the accumulated work total against budget.MaxWork
// unconditionally, regardless of the 1024-unit batching spend applies.
// Execute calls this once, unconditionally, right before returning a
// successful ResultSet, so a query whose total work never reaches 1024 is
// still correctly bounded. It fails first with the request context's error
// once that context is done (see workMeter's ctx).
func (m *workMeter) check() error {
	if err := m.contextErr(); err != nil {
		return err
	}
	if m.budget.MaxWork > 0 && m.work > m.budget.MaxWork {
		return ErrBudget
	}
	return nil
}

// contextErr is the request context's error: nil while it is live, or when
// the query runs under none.
func (m *workMeter) contextErr() error {
	if m.ctx == nil {
		return nil
	}
	return m.ctx.Err()
}

// addFinalRow accounts for one row admitted into the query's final result
// (after WHERE filtering, before projection): it enforces budget.MaxRows
// exactly (no batching -- a row cap is meant to stop enumeration the moment
// it is reached) and spends one generic work unit for it.
func (m *workMeter) addFinalRow() error {
	m.finalRows++
	if m.budget.MaxRows > 0 && m.finalRows > m.budget.MaxRows {
		return ErrBudget
	}
	return m.spend(1)
}

// --- Execute -------------------------------------------------------------

// Execute runs q (a Plan-compiled Query) against env's snapshot, fully
// materializing every result row before returning -- per Query's own
// documented execution invariant, any evaluator error anywhere during
// materialization aborts the whole call. b bounds the work Execute is
// willing to spend; see Budgets.
//
// The actual multi-part/WITH/DISTINCT/ORDER BY/SKIP/LIMIT pipeline lives in
// pipeline.go's runQuery; this function is left as the package's
// stable public entry point plus its own nil-defensiveness.
//
// env.Ctx, when set, is honoured the way the PostgreSQL read this stands in
// for honours it: a context already done fails the call before any work,
// and one that ends mid-query fails it at the work meter's next check (see
// workMeter), with the context's own error in both cases. Without that a
// cancelled request was computed in full and answered, where PostgreSQL
// answers it with the cancellation.
//
// env.Dialect must be a known dialect; under dialect.Unknown Execute does no
// work and returns ErrUnknownDialect.
func Execute(env *Env, q *Query, b Budgets) (*ResultSet, error) {
	if env != nil && env.Dialect == dialect.Unknown {
		return nil, ErrUnknownDialect
	}
	if env == nil || env.Snap == nil || q == nil {
		return nil, errUnsupportedStep
	}
	// No case mapping can be vouched for (see CaseMapping): one the query
	// would compute at plan time or run time is not computed at all.
	if q.CaseMapped && env.CaseMapping == CaseMappingNone {
		return nil, ErrCaseMapping
	}
	meter := &workMeter{budget: b, ctx: env.Ctx}
	env.meter = meter
	if err := meter.contextErr(); err != nil {
		return nil, err
	}
	rs, err := runQuery(env, q, meter)
	if rs != nil {
		rs.ShortestPathStrategy = meter.shortestStrategy
	}
	return rs, err
}

// --- pattern matching: components and joins -------------------------------

// matchPart matches every pattern in part against env's snapshot, joining
// disjoint pattern components by cartesian product and connected ones by
// shared node-symbol identity (see groupComponents), and returns every
// fully-bound row -- WHERE is not applied here; Execute does that once over
// the complete row set.
//
// A part with no node patterns at all -- part.Nodes is empty -- is a
// legitimate, Plan-accepted shape: a whole query with no MATCH clause at all
// (a bare `RETURN <expr>`), or, in a 2-Part (one-WITH-boundary) query,
// Part[0] itself being nothing but a leading `WITH <expr> AS x` with no
// MATCH before it (planPart returns Part{Nodes: map[string]*NodeConstraint{}}
// -- empty, not nil -- for an empty ReadingClauses list; see its own doc).
// Either way, the query has exactly one solution at this point: the empty
// binding, satisfied trivially with no constraints to check -- mirroring
// pg's own "a WITH/RETURN with nothing to match still runs its expressions
// exactly once, not zero times" semantics, and exactly the same treatment
// runCarriedPart (pipeline.go) already gives Part[1] under the identical
// condition. Falling through to groupComponents below would instead find
// zero components (groupComponents iterates part.Nodes' keys, of which
// there are none) and this function would return zero rows -- silently
// discarding the query's one and only solution instead of serving it, e.g.
// dropping every row of `WITH 365 AS max_days MATCH (n:User) WHERE
// n.x < max_days RETURN n` before Part[1] (the MATCH) ever runs.
func matchPart(env *Env, part *Part, meter *workMeter) ([]*Row, error) {
	if len(part.Nodes) == 0 {
		return []*Row{NewRow()}, nil
	}
	if partCannotMatch(env, part) {
		return nil, nil
	}

	comps := groupComponents(part)
	var merged []*Row
	var mergedSyms []string
	first := true
	// Two components can belong to one EdgeScope only under dialect.V1, where
	// the scope is a whole MATCH clause (`MATCH (a)-[:E]->(b), (c)-[:E]->(d)`
	// is two components of one clause): their rows must not share an edge
	// there. Under Legacy a scope is one pattern part, which is connected,
	// so it never spans two components. Even under V1 the check runs only for
	// a join whose two sides hold a step of one scope: components of
	// different clauses, or one with no step at all, cannot share an edge, and
	// checking them would only cost the comparisons.
	scopeAware := env.Dialect == dialect.V1
	var mergedScopes map[int]bool
	for _, comp := range comps {
		// The rows merged so far stay alive while the next component is
		// matched, and both are held at once going into the join, so the
		// component's own row sets are bounded together with them.
		rows, err := runComponentHolding(env, meter, part, comp, merged)
		if err != nil {
			return nil, err
		}
		if first {
			merged, mergedSyms, first = rows, append([]string(nil), comp.syms...), false
			if scopeAware {
				mergedScopes = addStepScopes(nil, part, comp.stepIdxs)
			}
			continue
		}
		distinctEdges := scopeAware && stepsShareScope(mergedScopes, part, comp.stepIdxs)
		if scopeAware {
			mergedScopes = addStepScopes(mergedScopes, part, comp.stepIdxs)
		}
		// A WHERE equality linking the two sides turns what would be a
		// cartesian product into an equi-join. Cypher writes cross-cloud
		// correlations exactly this way -- `MATCH (E:AZBase) MATCH (A:Base)
		// WHERE E.onpremid = A.objectid` -- and the product of those two
		// components on a real graph is ~60k x 920k rows, which no budget
		// can afford and which spendProduct correctly refuses. Hashing one
		// side on the join value answers the same query in one pass.
		if left, right, ok := equiJoinKeys(part.Where, mergedSyms, comp.syms); ok {
			merged, err = hashJoin(env, meter, merged, rows, left, right, distinctEdges)
		} else {
			merged, err = cartesianJoin(env, meter, merged, rows, distinctEdges)
		}
		if err != nil {
			return nil, err
		}
		mergedSyms = append(mergedSyms, comp.syms...)
	}
	return merged, nil
}

// runComponentHolding runs one component of matchPart while the rows merged
// so far are charged beside the component's own row sets (workMeter.hold),
// and observes the two together once it is done.
func runComponentHolding(env *Env, meter *workMeter, part *Part, comp component, merged []*Row) ([]*Row, error) {
	held, err := meter.hold(merged)
	defer held.release()
	if err != nil {
		return nil, err
	}
	rows, err := runComponent(env, meter, part, comp.syms, comp.stepIdxs)
	if err != nil {
		return nil, err
	}
	return rows, held.finishWith(rows)
}

// holdJoinSides holds both inputs of a join. The join drops each left row as
// it takes it up, and the right side stays alive to its end.
func holdJoinSides(meter *workMeter, left, right []*Row) (l, r heldRows, err error) {
	if l, err = meter.hold(left); err != nil {
		return l, r, err
	}
	r, err = meter.hold(right)
	return l, r, err
}

// addStepScopes adds the EdgeScope of every step in stepIdxs to scopes,
// allocating it on first use, and returns it.
func addStepScopes(scopes map[int]bool, part *Part, stepIdxs []int) map[int]bool {
	for _, idx := range stepIdxs {
		if scopes == nil {
			scopes = map[int]bool{}
		}
		scopes[part.Chains[idx].EdgeScope] = true
	}
	return scopes
}

// stepsShareScope reports whether any step in stepIdxs has an EdgeScope in
// scopes: whether rows of that component can share an edge with rows built
// from the steps scopes came from.
func stepsShareScope(scopes map[int]bool, part *Part, stepIdxs []int) bool {
	for _, idx := range stepIdxs {
		if scopes[part.Chains[idx].EdgeScope] {
			return true
		}
	}
	return false
}

// equiJoinKeys finds a top-level WHERE conjunct of the form
// `<leftExpr> = <rightExpr>` whose two sides reference symbols from
// DIFFERENT components -- the join condition hiding in a cartesian product.
// The returned expressions are oriented to match the caller's (left, right)
// row sets.
//
// Only a property lookup per side qualifies, and only `=`: this exists to
// replace a product that cannot be afforded, not to build a general join
// planner, and any conjunct it does not recognize simply leaves the product
// in place -- still correct, and still refused by the budget when it is too
// large.
//
// Recognizing a conjunct that does NOT hold for every result row is the one
// way this can be wrong, which is why the search is restricted to top-level
// conjuncts: matchPart does not apply WHERE (Execute does, over the complete
// row set), so the join only has to avoid DROPPING a row that WHERE would
// keep. Every such row satisfies every top-level conjunct, this one
// included, so hashing on it drops nothing. A conjunct under an OR or a NOT
// carries no such guarantee, and flattenTopLevelConjuncts hands those back
// whole rather than descending into them.
func equiJoinKeys(where cypher.Expression, leftSyms, rightSyms []string) (left, right cypher.Expression, ok bool) {
	if where == nil {
		return nil, nil, false
	}
	inSet := func(syms []string, sym string) bool {
		for _, s := range syms {
			if s == sym {
				return true
			}
		}
		return false
	}
	for _, conjunct := range flattenTopLevelConjuncts(where) {
		op, a, b, isCmp := asSingleComparison(conjunct)
		if !isCmp || op != cypher.OperatorEquals {
			continue
		}
		aSym, aOK := propertyLookupSymbol(a)
		bSym, bOK := propertyLookupSymbol(b)
		if !aOK || !bOK || aSym == bSym {
			continue
		}
		switch {
		case inSet(leftSyms, aSym) && inSet(rightSyms, bSym):
			return a, b, true
		case inSet(leftSyms, bSym) && inSet(rightSyms, aSym):
			return b, a, true
		}
	}
	return nil, nil, false
}

// propertyLookupSymbol returns the variable a property lookup reads, or
// false for any other expression shape.
func propertyLookupSymbol(expr cypher.Expression) (string, bool) {
	pl, isProp := unwrapParens(expr).(*cypher.PropertyLookup)
	if !isProp || pl == nil || pl.Symbol == "" {
		return "", false
	}
	v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
	if !isVar || v == nil || v.Symbol == "" {
		return "", false
	}
	return v.Symbol, true
}

// hashJoin joins left and right on leftExpr == rightExpr, hashing the RIGHT
// side and probing with the left. Row cost is charged per emitted row, the
// same accounting cartesianJoin uses, so a join whose output is genuinely
// enormous is still refused -- what changes is that a SELECTIVE join no
// longer has to pay for the product it would have built.
//
// Only an ABSENT property is skipped, because absence is the sole source of
// NULL in PropEq -- the predicate this join has to agree with. A PRESENT
// JSON null is a value like any other here and joins with another present
// JSON null, because pg's jsonb `=` says `'null'::jsonb = 'null'::jsonb` is
// true and PropEq (via jsonbEqual) reproduces that. appendScalarKey already
// encodes present null as its own key, so this needs no special case -- but
// it does need the skip to test presence, NOT nil-ness: skipping nil would
// drop rows the WHERE that follows would have kept.
//
// That is dialect.Legacy. dawgs v1.0 compares `nullif(p -> 'k', 'null')` of
// each side (evalEquality, nullifPropertyV1), so under dialect.V1 a JSON null
// is NULL too and is skipped like an absent key: the WHERE would drop every
// pair it joins.
//
// distinctEdges drops a pair whose rows used one edge within one EdgeScope,
// as cartesianJoin does. A dropped pair is charged one unit, like an emitted
// one: cartesianJoin pays for every pair up front (spendProduct), but here the
// pairs are found bucket by bucket, and a left row whose edge every row of its
// bucket shares would otherwise walk the whole bucket uncharged --
// |left| x |bucket| comparisons, where the buckets and probes cost only
// |left| + |right|.
//
// Like cartesianJoin it consumes left.
func hashJoin(env *Env, meter *workMeter, left, right []*Row, leftExpr, rightExpr cypher.Expression, distinctEdges bool) ([]*Row, error) {
	leftHeld, rightHeld, err := holdJoinSides(meter, left, right)
	defer leftHeld.release()
	defer rightHeld.release()
	if err != nil {
		return nil, err
	}
	var keyBytes int64
	defer func() { meter.releaseBytes(keyBytes) }()
	buckets := make(map[string][]*Row, len(right))
	for _, r := range right {
		v, present, err := EvalValue(env, r, rightExpr)
		if err != nil {
			return nil, err
		}
		if env.Dialect == dialect.V1 {
			v, present = nullifPropertyV1(rightExpr, v, present)
		}
		if !present {
			continue
		}
		key := string(appendScalarKey(nil, v))
		bucket, known := buckets[key]
		buckets[key] = append(bucket, r)
		held := int64(8)
		if !known {
			held += mapEntryBytes + sliceBytes + int64(len(key))
		}
		keyBytes += held
		if err := meter.holdBytes(held); err != nil {
			return nil, err
		}
		if err := meter.spend(1); err != nil {
			return nil, err
		}
	}

	var out []*Row
	var size rowSize
	for i, l := range left {
		leftHeld.drop(l)
		left[i] = nil
		v, present, err := EvalValue(env, l, leftExpr)
		if err != nil {
			return nil, err
		}
		if err := meter.spend(1); err != nil {
			return nil, err
		}
		if env.Dialect == dialect.V1 {
			v, present = nullifPropertyV1(leftExpr, v, present)
		}
		if !present {
			continue
		}
		for _, r := range buckets[string(appendScalarKey(nil, v))] {
			if distinctEdges {
				if shared, err := sharesScopedEdge(meter, l, r); err != nil {
					return nil, err
				} else if shared {
					if err := meter.spend(1); err != nil {
						return nil, err
					}
					continue
				}
			}
			nr, err := joinRows(meter, l, r)
			if err != nil {
				return nil, err
			}
			out = append(out, nr)
			if err := meter.grow(&size, nr); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// partCannotMatch reports whether part contains a Step that requires at least
// one edge whose kind the snapshot provably does not contain -- in which case
// the pattern match has no solutions at all and every executor below can skip
// straight to zero rows without walking anything.
//
// Only a step that MANDATES a hop counts. A `*0..` range is satisfied by a
// zero-length match (start == end) that traverses no edge, so an absent kind
// says nothing about whether it matches; those steps are skipped here.
//
// Safety comes from this returning exactly what the full walk would have
// returned -- zero rows -- not from anything about the caller, because it
// replaces the WALK and not the pipeline stage above it. That is also why it
// lives here rather than at the top of Execute: a stage above a zero-row
// match does not necessarily produce zero rows itself (an aggregate over no
// matches still has one row to emit), so only the match may short-circuit.
// This package declines aggregates today, so that distinction costs nothing
// to honor and stops the placement from becoming wrong if it ever serves one.
//
// This is what keeps a deployment's unused-feature prebuilts cheap: on
// AD-only data every shipped ADCS, Entra and NTLM-relay query names a
// relationship kind with no edges, and each one previously scanned the whole
// graph to find that out. See View.EdgeKindPresent for the measurement.
func partCannotMatch(env *Env, part *Part) bool {
	for i := range part.Chains {
		step := &part.Chains[i]
		if step.Range != nil && step.Range.Min == 0 {
			continue
		}
		if !env.Snap.EdgeKindPresent(step.EdgeKinds) {
			return true
		}
	}
	return false
}

// component is one connected piece of a Part's pattern graph: every node
// symbol union-find-linked by a chain of Steps (or, for an isolated node
// pattern, a single symbol with no Steps at all), plus the indices into
// Part.Chains that belong to it.
type component struct {
	syms     []string
	stepIdxs []int
}

// groupComponents partitions part's node symbols (and the Steps touching
// them) into connected components via union-find over Part.Chains' FromSym/
// ToSym edges. Two symbols end up in the same component exactly when a
// chain of Steps connects them, directly implementing "shared variables
// join by binding equality" (same component => joined during the walk) vs.
// "cartesian product" (disjoint components => matchPart's plain merge).
// Both the returned component order and each component's syms are sorted,
// so the whole pipeline (anchor choice included) is deterministic.
func groupComponents(part *Part) []component {
	parent := make(map[string]string, len(part.Nodes))
	var find func(string) string
	find = func(s string) string {
		if parent[s] != s {
			parent[s] = find(parent[s])
		}
		return parent[s]
	}
	union := func(a, b string) {
		ra, rb := find(a), find(b)
		if ra != rb {
			parent[ra] = rb
		}
	}

	syms := make([]string, 0, len(part.Nodes))
	for s := range part.Nodes {
		parent[s] = s
		syms = append(syms, s)
	}
	sort.Strings(syms)

	for i := range part.Chains {
		st := &part.Chains[i]
		union(st.FromSym, st.ToSym)
	}

	byRoot := map[string]*component{}
	var order []string
	for _, s := range syms {
		root := find(s)
		c, ok := byRoot[root]
		if !ok {
			c = &component{}
			byRoot[root] = c
			order = append(order, root)
		}
		c.syms = append(c.syms, s)
	}
	for i := range part.Chains {
		root := find(part.Chains[i].FromSym)
		byRoot[root].stepIdxs = append(byRoot[root].stepIdxs, i)
	}

	out := make([]component, 0, len(order))
	for _, root := range order {
		out = append(out, *byRoot[root])
	}
	return out
}

// cartesianJoin merges every row of left with every row of right into a
// fresh row carrying both sides' bindings. Callers only ever combine rows
// from two different components (see groupComponents), which by
// construction never bind the same symbol, so this is a plain merge with no
// equality check to perform.
//
// The product is charged to the meter BEFORE any of it is built, and the
// output slice is grown by append rather than reserved up front. Both
// matter: a reserved len(left)*len(right) is one allocation that no budget
// has approved yet, and on a multi-component pattern over a real graph it
// is enormous -- two disjoint `(a:User), (b:User)` components over 300k
// users reserve 300k x 300k x 8 bytes, 720 GB. That is under the size at
// which Go panics on a slice length, so it arrives as `fatal error:
// runtime: out of memory`, which no recover() can catch: the API process
// dies where declining would have handed the query to PostgreSQL.
//
// distinctEdges (matchPart sets it under dialect.V1 when the two sides hold
// steps of one EdgeScope) drops a pair whose rows used one edge within one
// EdgeScope (sharesScopedEdge): dawgs v1.0 keeps every relationship of a
// MATCH clause distinct, its disjoint comma-separated patterns included, so
// `MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(d)` never pairs an edge with itself.
// Every merged row that copies a deep trail also holds it (holdMergedTrail).
//
// A join consumes left: each of its rows is let go once it has been paired.
func cartesianJoin(env *Env, meter *workMeter, left, right []*Row, distinctEdges bool) ([]*Row, error) {
	if err := meter.spendProduct(len(left), len(right)); err != nil {
		return nil, err
	}
	leftHeld, rightHeld, err := holdJoinSides(meter, left, right)
	defer leftHeld.release()
	defer rightHeld.release()
	if err != nil {
		return nil, err
	}
	var out []*Row
	var size rowSize
	for i, l := range left {
		leftHeld.drop(l)
		left[i] = nil
		for _, r := range right {
			if distinctEdges {
				if shared, err := sharesScopedEdge(meter, l, r); err != nil {
					return nil, err
				} else if shared {
					continue
				}
			}
			nr, err := joinRows(meter, l, r)
			if err != nil {
				return nil, err
			}
			out = append(out, nr)
			if err := meter.grow(&size, nr); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// joinRows merges left and right, which bind different symbols, into a fresh
// row, and charges it: one unit, and more for what merging wide rows costs
// (mergeUnits, holdMergedTrail). The caller accounts its size (grow).
func joinRows(meter *workMeter, left, right *Row) (*Row, error) {
	if err := meter.spend(1 + mergeUnits(left, right)); err != nil {
		return nil, err
	}
	nr := cloneRow(left)
	mergeRowInto(nr, right)
	return nr, holdMergedTrail(meter, nr, right)
}

// cloneRow returns a shallow copy of r's bindings on a fresh Row. Reaches
// into Row's unexported binding slices directly (same package) rather than
// adding a new exported Row method purely for this internal need.
//
// The destination is empty by construction, so every binding is new and the
// slices copy wholesale -- no per-binding "is this symbol already bound"
// scan, which is what mergeRowInto has to do and what this used to pay for
// by routing through it. cloneRow runs once per emitted row on the hot
// expansion paths, so the difference is worth the duplication. The node, edge
// and used-edge slices get room for the one entry an expansion step adds.
func cloneRow(r *Row) *Row {
	nr := NewRow()
	if len(r.nodes) > 0 {
		nr.nodes = append(make([]nodeBinding, 0, len(r.nodes)+1), r.nodes...)
	}
	if len(r.edges) > 0 {
		nr.edges = append(make([]edgeBinding, 0, len(r.edges)+1), r.edges...)
	}
	if len(r.scalars) > 0 {
		nr.scalars = append(make([]anyBinding, 0, len(r.scalars)), r.scalars...)
	}
	if len(r.paths) > 0 {
		nr.paths = append(make([]anyBinding, 0, len(r.paths)), r.paths...)
	}
	if len(r.usedEdges) > 0 {
		nr.usedEdges = append(make([]patternEdge, 0, len(r.usedEdges)+1), r.usedEdges...)
	}
	// trailEdges is as long as the trails the row walked, which under dawgs
	// v1.0 -- no cap on an unbounded pattern -- is not short, and a fixed
	// step clones the row once per edge it fans out to. The clone shares the
	// entries instead of copying them: they are only ever appended to
	// (markTrailEdge, mergeRowInto), and capping the shared slice's capacity
	// at its length makes the clone's first append copy before it writes.
	if len(r.trailEdges) > 0 {
		nr.trailEdges = r.trailEdges[:len(r.trailEdges):len(r.trailEdges)]
	}
	return nr
}

// mergeRowInto copies every binding from src into dst, usedEdges (see Row's
// own doc) included: two cartesian-joined or WITH-carried rows' used-edge
// sets union together, so a closing Step evaluated after the merge still
// sees every edge its own scope already consumed. Each entry keeps its
// Step.EdgeScope, so the union never makes one scope's edge off-limits to
// another's: scopes are unique across the Query, and a WITH, an OPTIONAL
// MATCH and every MATCH clause under dialect.V1 start a new one.
func mergeRowInto(dst, src *Row) {
	for _, b := range src.nodes {
		dst.SetNode(b.sym, b.id)
	}
	for _, b := range src.edges {
		dst.SetEdge(b.sym, b.ref)
	}
	for _, b := range src.scalars {
		dst.SetScalar(b.sym, b.val)
	}
	for _, b := range src.paths {
		dst.SetPathVar(b.sym, b.val)
	}
	dst.usedEdges = append(dst.usedEdges, src.usedEdges...)
	dst.trailEdges = append(dst.trailEdges, src.trailEdges...)
}

// holdMergedTrail accounts the trail edges a join just copied into merged by
// mergeRowInto(merged, src). When src carries any, the append gives merged
// its own copy of both rows' entries, and a join makes such a copy for every
// row src is paired with: a node-only component joined with deep-trail rows
// multiplies the trail memory by the node rows. The copy is charged and held
// as a trail row the walk emits is (chargeTrailRow, less the unit the merged
// row already cost), so the one live-row bound covers it: nothing below
// deepTrailHops entries. A src without trail edges copies nothing -- merged
// still shares its clone source's entries (cloneRow).
func holdMergedTrail(meter *workMeter, merged, src *Row) error {
	if len(src.trailEdges) == 0 {
		return nil
	}
	units := trailDepthUnits(len(merged.trailEdges))
	if units == 0 {
		return nil
	}
	if err := meter.spend(units); err != nil {
		return err
	}
	return meter.holdTrail(units)
}

// sharesScopedEdge reports whether some edge b consumed, by a fixed step or a
// trail, a consumed too within the same EdgeScope -- the pair cartesianJoin
// and hashJoin drop under dialect.V1. Each of b's k entries is checked against
// all of a's m, m*k comparisons, charged at the rate a trail walk pays for
// scanning its trail (trailDepthUnits): one unit per deepTrailHops
// comparisons. A pair of short rows costs nothing extra, and a row carrying a
// deep trail pays for the scan whichever side of the pair it is on. The pair
// itself is charged by the caller.
func sharesScopedEdge(meter *workMeter, a, b *Row) (bool, error) {
	m := len(a.usedEdges) + len(a.trailEdges)
	k := len(b.usedEdges) + len(b.trailEdges)
	if m == 0 || k == 0 {
		return false, nil
	}
	if err := meter.spend(int64(m) * int64(k) / deepTrailHops); err != nil {
		return false, err
	}
	for _, sets := range [2][]patternEdge{b.usedEdges, b.trailEdges} {
		for _, e := range sets {
			if a.edgeUsed(e.scope, e.identity) || a.trailEdgeUsed(e.scope, e.identity) {
				return true, nil
			}
		}
	}
	return false, nil
}

// --- one component: anchor scan + BFS expansion + closing-edge checks ----

// runComponent matches one connected pattern component: it scans the
// component's most-anchored symbol (chooseAnchor), then walks the
// component's Steps breadth-first from that symbol, expanding a fresh
// binding across each first-visited ("tree") Step and deferring any Step
// whose both endpoints are already bound by the time it is reached (a
// "closing" Step -- a cycle in the pattern's own symbol graph, e.g.
// `(a)-->(b), (b)-->(a)` reusing "a"/"b", or a self-loop pattern
// `(a)-->(a)`) to a verification pass once the whole tree has been walked.
//
// Dispatch, in order:
//
//  1. Every Step in the component must agree on PathSym (uniformPathSym) --
//     a mix of a named-path Step with an unnamed one (or two differently
//     named ones) can only arise from a comma-joined pattern part sharing a
//     symbol with a named `MATCH p = ...` part, a shape no required corpus
//     query needs; declined outright.
//  2. A component containing a shortestPath/allShortestPaths Step
//     (Shortest != ShortestNone) must consist of exactly that one Step --
//     see plan.go's shortestStepsAreIsolated, which also rejects this
//     shape at plan time -- and dispatches to
//     expandShortestPathComponent, which resolves both endpoints as
//     complete, pre-adjacency node sets and has no way to honor a further
//     chain hanging off either one.
//  3. A component consisting of exactly one variable-length Step (Range !=
//     nil) dispatches to expandVarLengthComponent.
//  4. A component with two or more Steps, at least one variable-length, no
//     shortestPath: the mixed fixed/var-length chain shape (e.g.
//     `(c:Computer)-[:HasSession]->(u:User)-[:MemberOf*1..]->(g:Group)`).
//     Dispatches to expandChainComponent, which requires the component to
//     be a strict left-to-right chain (isStrictLinearChain) -- declining
//     anything else (a cycle, a "star" from one bound symbol) rather than
//     guess, since a variable-length Step can only ever be expanded forward
//     from its own FromSym (Direction is always Outbound for Range != nil).
//  5. Otherwise: every Step is fixed-length. A named path (PathSym != "")
//     also requires isStrictLinearChain and dispatches to
//     expandChainComponent (so RETURN p's PathVal assembly logic lives in
//     one place); an unnamed pure-fixed component falls through to this
//     function's own general BFS/closing-edge walk below, exactly as
//     before named-path chain support was added -- zero behavior change
//     for every pre-existing shape.
func runComponent(env *Env, meter *workMeter, part *Part, syms []string, stepIdxs []int) ([]*Row, error) {
	pathSym, pathUniform := uniformPathSym(part, stepIdxs)
	if !pathUniform {
		return nil, errUnsupportedStep
	}

	if hasSpecialStep(part, stepIdxs) {
		if hasShortestStep(part, stepIdxs) {
			if len(stepIdxs) != 1 {
				return nil, errUnsupportedStep
			}
			return expandShortestPathComponent(env, meter, part, &part.Chains[stepIdxs[0]])
		}
		if len(stepIdxs) == 1 {
			return expandVarLengthComponent(env, meter, part, &part.Chains[stepIdxs[0]])
		}
		if !isStrictLinearChain(part, stepIdxs) {
			return nil, errUnsupportedStep
		}
		return expandChainComponent(env, meter, part, stepIdxs, pathSym)
	}

	hintFor := func(sym string) *edgeHint { return hintForAnchor(env, part, stepIdxs, sym) }

	if pathSym != "" {
		if isStrictLinearChain(part, stepIdxs) {
			return expandChainComponent(env, meter, part, stepIdxs, pathSym)
		}
		seq, ok := patternLinearChain(part, stepIdxs)
		if !ok {
			return nil, errUnsupportedStep
		}
		anchor := chooseAnchorHinted(env, part.Nodes, syms, hintFor)
		rows, err := scanAnchorHinted(env, meter, anchor, part.Nodes[anchor], hintFor(anchor))
		if err != nil {
			return nil, err
		}
		est, ok, err := treeRowEstimate(env, meter, part, stepIdxs, anchor, rows)
		if err != nil {
			return nil, err
		}
		if ok && meter.budget.MaxRows > 0 && est > int64(meter.budget.MaxRows) {
			// Provably past the row budget: say so now rather than expanding
			// forty billion paths to find out. See treeRowEstimate.
			return nil, ErrBudget
		}
		rows, err = runComponentTreeFrom(env, meter, part, stepIdxs, anchor, rows, true)
		if err != nil {
			return nil, err
		}
		return rows, bindPatternPathVal(meter, rows, part, stepIdxs, seq, pathSym)
	}

	anchor := chooseAnchorHinted(env, part.Nodes, syms, hintFor)
	rows, err := scanAnchorHinted(env, meter, anchor, part.Nodes[anchor], hintFor(anchor))
	if err != nil {
		return nil, err
	}
	return runComponentTreeFrom(env, meter, part, stepIdxs, anchor, rows, false)
}

// runComponentTreeFrom is runComponent's own tree-walk/closing-edge
// expansion (see its doc comment above) factored out so it can run over an
// anchorRows chunk a caller already collected for anchor -- via scanAnchor
// (runComponent's own use, below) or, for the chunked LIMIT driver, via
// scanAnchorVisit stopped early with errStopScan -- instead of always
// starting a scan of its own. anchor must be the same symbol anchorRows is
// keyed on (chooseAnchor's pick when the caller is runComponent itself,
// componentAnchorSym's when it is runComponentFrom); a walk that reaches
// for a symbol its rows do not bind fails with errUnboundSymbol. stepIdxs is
// the component's Steps, unfiltered -- runComponentTreeFrom rediscovers
// which of them are "tree" vs. "closing" itself via the same BFS
// runComponent always ran.
func runComponentTreeFrom(env *Env, meter *workMeter, part *Part, stepIdxs []int, anchor string, anchorRows []*Row, bindArcs bool) ([]*Row, error) {
	rows := anchorRows
	if len(stepIdxs) == 0 {
		return rows, nil
	}

	adjBySym := map[string][]int{}
	for _, idx := range stepIdxs {
		st := &part.Chains[idx]
		adjBySym[st.FromSym] = append(adjBySym[st.FromSym], idx)
		adjBySym[st.ToSym] = append(adjBySym[st.ToSym], idx)
	}

	visited := map[string]bool{anchor: true}
	queue := []string{anchor}
	processed := make(map[int]bool, len(stepIdxs))
	var closing []int
	var err error

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		for _, idx := range adjBySym[cur] {
			if processed[idx] {
				continue
			}
			processed[idx] = true
			st := &part.Chains[idx]

			other, boundIsFrom := st.ToSym, true
			if cur == st.ToSym && cur != st.FromSym {
				other, boundIsFrom = st.FromSym, false
			}

			if visited[other] {
				closing = append(closing, idx)
				continue
			}
			visited[other] = true

			boundSym, unboundSym := st.FromSym, st.ToSym
			if !boundIsFrom {
				boundSym, unboundSym = st.ToSym, st.FromSym
			}

			arcKey := ""
			if bindArcs {
				// A named path has to name the specific edge each step
				// traversed, and an anonymous relationship binds no EdgeSym
				// of its own -- so the step records it under its own arc key,
				// exactly as the linear-chain executor does.
				arcKey = pathStepArcKey(idx)
			}
			rows, err = expandStep(env, meter, rows, st, boundSym, unboundSym, boundIsFrom, part.Nodes[unboundSym], arcKey)
			if err != nil {
				return nil, err
			}
			queue = append(queue, other)
		}
	}

	for _, idx := range closing {
		rows, err = verifyClosingStep(env, meter, rows, &part.Chains[idx])
		if err != nil {
			return nil, err
		}
	}

	return rows, nil
}

// runComponentFrom replays runComponent's own dispatch (see its doc comment
// above -- every numbered branch there except #2) over anchorRows, a chunk
// of comp's own anchor rows a caller already collected (via scanAnchor or,
// for the chunked LIMIT driver and the DISTINCT streamer, scanAnchorVisit),
// instead of running a scanAnchor of its own: the single entry point those
// drivers need per chunk, covering all three non-shortestPath component
// executors (fixed-length/BFS, chain, var-length) behind one call.
//
// anchorRows must bind componentAnchorSym(env, part, comp) -- the symbol the
// caller scanned. Every branch below walks from exactly that symbol, because
// the tree walks take their root from componentAnchorSym itself and the
// chain walks are what componentAnchorSym mirrors, so the two can never pick
// different ends of the same component. They once did: the scan took the
// chain end chainAnchorSym picks for any named path while the named
// branching-chain walk below rooted at chooseAnchor's symbol, and `MATCH p =
// (g:Group {objectid: 'G'})<-[:MemberOf]-(u)-[:AdminTo]->(c) RETURN p LIMIT
// 10` expanded from a symbol no row bound and served nothing.
//
// Branch #2 (a shortestPath/allShortestPaths component) is deliberately
// NOT reproduced here: expandShortestPathComponent resolves both pattern
// endpoints as complete node sets up front (see its own doc) rather than
// growing rows from one symbol's anchor scan, so it has no "given anchor
// rows" tail to dispatch to at all -- callers must route that shape through
// runComponent/expandShortestPathComponent directly, exactly as matchPart
// already does.
func runComponentFrom(env *Env, meter *workMeter, part *Part, comp component, anchorRows []*Row) ([]*Row, error) {
	stepIdxs := comp.stepIdxs
	pathSym, pathUniform := uniformPathSym(part, stepIdxs)
	if !pathUniform {
		return nil, errUnsupportedStep
	}

	if hasSpecialStep(part, stepIdxs) {
		if hasShortestStep(part, stepIdxs) {
			return nil, errUnsupportedStep
		}
		if len(stepIdxs) == 1 {
			return expandVarLengthComponentFrom(env, meter, part, &part.Chains[stepIdxs[0]], anchorRows)
		}
		if !isStrictLinearChain(part, stepIdxs) {
			return nil, errUnsupportedStep
		}
		return expandChainComponentFrom(env, meter, part, stepIdxs, pathSym, anchorRows)
	}

	if pathSym != "" {
		if isStrictLinearChain(part, stepIdxs) {
			return expandChainComponentFrom(env, meter, part, stepIdxs, pathSym, anchorRows)
		}
		seq, ok := patternLinearChain(part, stepIdxs)
		if !ok {
			return nil, errUnsupportedStep
		}
		anchor := componentAnchorSym(env, part, comp)
		est, ok, err := treeRowEstimate(env, meter, part, stepIdxs, anchor, anchorRows)
		if err != nil {
			return nil, err
		}
		if ok && meter.budget.MaxRows > 0 && est > int64(meter.budget.MaxRows) {
			// See treeRowEstimate: the degrees already settle it. Declining
			// here also stops the chunked driver from asking again per chunk.
			return nil, ErrBudget
		}
		rows, err := runComponentTreeFrom(env, meter, part, stepIdxs, anchor, anchorRows, true)
		if err != nil {
			return nil, err
		}
		return rows, bindPatternPathVal(meter, rows, part, stepIdxs, seq, pathSym)
	}

	anchor := componentAnchorSym(env, part, comp)
	return runComponentTreeFrom(env, meter, part, stepIdxs, anchor, anchorRows, false)
}

// hasSpecialStep reports whether any of part.Chains[stepIdxs] is a
// variable-length or shortestPath/allShortestPaths Step -- the condition on
// which runComponent dispatches out to expand.go instead of walking the
// component itself.
func hasSpecialStep(part *Part, stepIdxs []int) bool {
	for _, idx := range stepIdxs {
		st := &part.Chains[idx]
		if st.Range != nil || st.Shortest != ShortestNone {
			return true
		}
	}
	return false
}

// hasShortestStep reports whether any of part.Chains[stepIdxs] is a
// shortestPath/allShortestPaths Step.
func hasShortestStep(part *Part, stepIdxs []int) bool {
	for _, idx := range stepIdxs {
		if part.Chains[idx].Shortest != ShortestNone {
			return true
		}
	}
	return false
}

// uniformPathSym reports the single PathSym value every Step in stepIdxs
// agrees on (possibly "", meaning none of them are part of a named path),
// and false if they disagree (a mix of "" and a name, or two different
// names) -- a shape that can only arise from a comma-joined pattern part
// sharing a symbol with a named `MATCH p = ...` part, which addPatternPart
// never produces on its own (PathSym is set uniformly across every Step of
// one named PatternPart). An empty stepIdxs (an isolated node component)
// trivially agrees on "".
func uniformPathSym(part *Part, stepIdxs []int) (string, bool) {
	if len(stepIdxs) == 0 {
		return "", true
	}
	sym := part.Chains[stepIdxs[0]].PathSym
	for _, idx := range stepIdxs[1:] {
		if part.Chains[idx].PathSym != sym {
			return "", false
		}
	}
	return sym, true
}

// isStrictLinearChain reports whether stepIdxs (already in ascending
// Part.Chains order -- ie. pattern order, see groupComponents' doc) forms a
// SIMPLE, LEFT-TO-RIGHT chain with no branching and no repeated symbol: the
// component's own seed symbol is part.Chains[stepIdxs[0]].FromSym, and every
// step's own ToSym must be a symbol never seen before (ruling out both a
// same-step self-loop and a cycle back to an earlier symbol), while every
// step after the first must start exactly where the previous one ended
// (part.Chains[stepIdxs[i-1]].ToSym == part.Chains[stepIdxs[i]].FromSym).
//
// This is deliberately NOT a general "is this pattern graph a simple path"
// test up to reordering/reorientation: buildStep normalizes an inbound
// arrow (`<-`) by swapping FromSym/ToSym so the recorded Step direction
// always matches the *traversal* direction, which means a chain written
// with a backward arrow (`(a)<-[:X]-(b)-->(c)`) does NOT satisfy
// step[i].ToSym == step[i+1].FromSym even though it is, structurally, still
// a linear a-b-c pattern -- both of that shape's Steps end up with FromSym
// "b". expandChainComponent's own anchoring (always scan
// stepIdxs[0].FromSym, then walk strictly forward) has no way to compose a
// variable-length Step's forward-only expansion with such a shape anyway
// (see expandChainComponent's own doc), so this check declines it outright
// rather than attempt a general chain-reordering algorithm no required
// corpus shape (every migrated BloodHound pattern chain is written with
// only forward arrows) needs.
func isStrictLinearChain(part *Part, stepIdxs []int) bool {
	if len(stepIdxs) == 0 {
		return true
	}
	seen := map[string]bool{part.Chains[stepIdxs[0]].FromSym: true}
	for i, idx := range stepIdxs {
		step := &part.Chains[idx]
		if step.FromSym == step.ToSym {
			return false
		}
		if i > 0 && part.Chains[stepIdxs[i-1]].ToSym != step.FromSym {
			return false
		}
		if seen[step.ToSym] {
			return false
		}
		seen[step.ToSym] = true
	}
	return len(seen) == len(stepIdxs)+1
}

// pathStepArcKey returns the internal-only Row binding key
// expandChainComponent/expandStep/expandVarLengthTrailsForSeed use to
// recover step index idx's own specific contribution to a named path once
// every step of the chain has bound its own piece (see
// assembleChainPathVal): a single EdgeRef for a fixed step (used only when
// that step's own relationship is anonymous -- an anonymous relationship
// binds no EdgeSym at all, so there would otherwise be no way to recover
// exactly which of possibly several parallel edges produced this particular
// row), or a whole per-step trail *PathVal for a variable-length step (a
// var-length step's OWN PathSym, when it has one, names the path for the
// WHOLE chain, not this one step's own segment, so a separate key is needed
// regardless of whether the step is named). "$" can never collide with a
// real Cypher identifier -- see partBuilder.symbolFor's identical reasoning
// at plan time.
func pathStepArcKey(stepIdx int) string {
	return pathStepArcPrefix + itoa(stepIdx)
}

const pathStepArcPrefix = "$patharc"

// expandChainComponent executes a component of one or more Steps -- none
// shortestPath -- that isStrictLinearChain has already confirmed forms a
// simple left-to-right chain: runComponent's dispatch target for
// both a mixed fixed/var-length multi-step chain (e.g.
// `(c:Computer)-[:HasSession]->(u:User)-[:MemberOf*1..]->(g:Group)`) and,
// when pathSym != "", a chain that needs its whole traversal-order PathVal
// assembled for a `RETURN p` projection (see assembleChainPathVal) --
// including a PURE fixed-length named-path chain, so path assembly lives in
// exactly one place rather than being duplicated into runComponent's
// general BFS/closing-edge walk below.
//
// Anchoring: this deliberately takes the simplest correct approach, and does
// NOT run runComponent's general
// BFS-from-cost-optimal-anchor algorithm. A variable-length Step can only
// ever be expanded forward from its own FromSym (buildStep: Direction is
// always Outbound for Range != nil; expandVarLengthTrailsForSeed/adjacency
// always walk boundIsFrom == true), so composing it with an
// arbitrary-direction BFS would be unneeded complexity no required shape
// needs. Instead, this function always scans stepIdxs[0]'s own FromSym --
// the chain's own leftmost symbol -- as the sole anchor (via scanAnchor, so
// the existing id/objectid/kind/full-scan cost-tiered heuristic still
// applies to *how* that one symbol is scanned, just not to *which* symbol is
// chosen), then walks every step of the chain, in order, growing every row
// by exactly one step at a time: a fixed step via expandStep, a
// variable-length step via expandVarLengthTrailsForSeed (expand.go, factored
// out of expandVarLengthComponent so both dispatch paths share the identical
// trail-DFS semantics). Trail-edge uniqueness within one trail stays scoped
// to each variable-length step's own call (a fresh DFS per step, per row) --
// under dialect.Legacy distinct variable-length steps of the same chain may
// legally reuse the same physical edge in their own trails, mirroring dawgs
// v0.x's per-expansion recursive CTE, and under dialect.V1 they may not --
// while a FIXED step's edge and a trail's edges mutually exclude each other
// across the whole chain, in both orders (see expand.go's package doc's
// CROSS-STEP bullet and Row.trailEdges' doc).
func expandChainComponent(env *Env, meter *workMeter, part *Part, stepIdxs []int, pathSym string) ([]*Row, error) {
	startSym := chainAnchorSym(env, part, stepIdxs)
	rows, err := scanAnchorHinted(env, meter, startSym, part.Nodes[startSym],
		hintForAnchor(env, part, stepIdxs, startSym))
	if err != nil {
		return nil, err
	}
	return expandChainComponentFrom(env, meter, part, stepIdxs, pathSym, rows)
}

// chainWalkReversed reports whether a strict chain should be walked from its
// RIGHTMOST symbol leftward instead of the default left-to-right order:
// every step is fixed-length (a variable-length step can only ever expand
// forward from its own FromSym -- expandChainComponent's doc), and the
// rightmost endpoint's candidate source ranks strictly better than the
// leftmost's.
//
// Why this exists: BloodHound writes many prebuilts as named-path chains
// whose SELECTIVE end is on the right -- `MATCH p = (:User)-
// [:SyncedToEntraUser]->(:AZUser)-[:AZRoleEligible]->(:AZRole) RETURN p` --
// and arrow normalization (buildStep's inbound swap) means even a query
// WRITTEN right-to-left still puts the wide symbol in stepIdxs[0].FromSym.
// Anchoring left walked 450k Users to reach 20 roles: 284ms measured on the
// hybrid benchmark graph, against 8.6ms for the identical pattern executed
// through the general BFS (which already anchors cost-optimally, but only
// serves unnamed patterns). A fixed step expands equally well in either
// direction (expandStep's boundIsFrom, the same primitive runComponent's
// BFS uses), and path assembly reads each row's BINDINGS in written order
// (assembleChainPathVal), not the walk order, so the reversed walk changes
// which rows exist at each intermediate stage and nothing about the rows
// that come out.
//
// Both the direct executor and the chunked LIMIT driver derive the walk
// direction from this one deterministic function (componentAnchorSym scans
// the same end this walks from), so a chunk of anchor rows always meets the
// loop that expects them.
func chainWalkReversed(env *Env, part *Part, stepIdxs []int) bool {
	for _, idx := range stepIdxs {
		if part.Chains[idx].Range != nil {
			return false
		}
	}
	first := part.Chains[stepIdxs[0]].FromSym
	last := part.Chains[stepIdxs[len(stepIdxs)-1]].ToSym
	return rankOf(env, part.Nodes[last]).better(rankOf(env, part.Nodes[first]))
}

// chainAnchorSym is the symbol expandChainComponent scans as the chain's
// sole anchor: the rightmost endpoint when chainWalkReversed says to walk
// backward, the leftmost otherwise.
func chainAnchorSym(env *Env, part *Part, stepIdxs []int) string {
	if chainWalkReversed(env, part, stepIdxs) {
		return part.Chains[stepIdxs[len(stepIdxs)-1]].ToSym
	}
	return part.Chains[stepIdxs[0]].FromSym
}

// expandChainComponentFrom is expandChainComponent's own step-by-step
// expansion (see its doc comment above), factored out so it can grow an
// anchorRows chunk a caller already collected for the chain's own leftmost
// symbol (part.Chains[stepIdxs[0]].FromSym) instead of always starting a
// scanAnchor of its own. Each step still runs through the same fixed
// (expandStep) or variable-length (expandVarLengthTrailsForSeed) expansion
// in chain order, and pathSym's PathVal assembly (assembleChainPathVal)
// still runs last, over the fully-grown rows -- unchanged by this split.
func expandChainComponentFrom(env *Env, meter *workMeter, part *Part, stepIdxs []int, pathSym string, anchorRows []*Row) ([]*Row, error) {
	// A pure-fixed chain whose rightmost end ranks better is walked from
	// that end leftward (chainWalkReversed); anchorRows are then rows of the
	// RIGHTMOST symbol (chainAnchorSym scans the same end). Each step still
	// expands through expandStep -- just bound on its ToSym -- and the
	// bindings that come out are identical to a forward walk's, so the
	// pathSym assembly below is untouched.
	if chainWalkReversed(env, part, stepIdxs) {
		rows := anchorRows
		var err error
		for i := len(stepIdxs) - 1; i >= 0; i-- {
			idx := stepIdxs[i]
			step := &part.Chains[idx]
			arcKey := ""
			if pathSym != "" {
				arcKey = pathStepArcKey(idx)
			}
			rows, err = expandStep(env, meter, rows, step, step.ToSym, step.FromSym, false, part.Nodes[step.FromSym], arcKey)
			if err != nil {
				return nil, err
			}
		}
		return rows, bindChainPaths(meter, rows, part, stepIdxs, pathSym)
	}

	rows := anchorRows
	var err error

	for _, idx := range stepIdxs {
		step := &part.Chains[idx]
		toNC := part.Nodes[step.ToSym]
		arcKey := ""
		if pathSym != "" {
			arcKey = pathStepArcKey(idx)
		}

		if step.Range == nil {
			rows, err = expandStep(env, meter, rows, step, step.FromSym, step.ToSym, true, toNC, arcKey)
			if err != nil {
				return nil, err
			}
			continue
		}

		if step.EdgeSym != "" {
			return nil, errUnsupportedStep
		}

		if len(rows) == 0 {
			continue
		}
		contIDs, err := varLengthWalkSetup(env, step, true)
		if err != nil {
			return nil, err
		}

		if rows, err = growTrails(env, meter, step, toNC, rows, arcKey, contIDs); err != nil {
			return nil, err
		}
	}

	return rows, bindChainPaths(meter, rows, part, stepIdxs, pathSym)
}

// bindChainPaths assembles and binds each row's named path once its chain is
// fully walked (assembleChainPathVal), a no-op for an unnamed one. The
// per-step trails the path was assembled from have no other reader, so they
// are dropped: a row then holds its path's hops once.
func bindChainPaths(meter *workMeter, rows []*Row, part *Part, stepIdxs []int, pathSym string) error {
	if pathSym == "" {
		return nil
	}
	return meter.editRows(rows, pathAssemblyUnits(stepIdxs), func(r *Row) error {
		pv, err := assembleChainPathVal(r, part, stepIdxs)
		if err != nil {
			return err
		}
		r.paths = slices.DeleteFunc(r.paths, func(b anyBinding) bool {
			return strings.HasPrefix(b.sym, pathStepArcPrefix)
		})
		r.SetPathVar(pathSym, pv)
		return nil
	})
}

// pathAssemblyUnits is the work of assembling a row's path: two of the row's
// bindings searched for per step, nothing extra for a short pattern.
func pathAssemblyUnits(stepIdxs []int) func(r *Row) int64 {
	return func(r *Row) int64 { return scanUnits(2*len(stepIdxs), r.bindings()) }
}

// assembleChainPathVal builds one fully matched row's whole named-path
// PathVal from stepIdxs (already confirmed by isStrictLinearChain to be a
// simple left-to-right chain, in pattern order): the chain's own leftmost
// node (part.Chains[stepIdxs[0]].FromSym) seeds Nodes[0], and each
// subsequent step's own segment -- a fixed step's single edge (its EdgeSym
// binding if the relationship is named, else the internal pathStepArcKey
// binding expandStep left for exactly this purpose), or a variable-length
// step's whole per-row trail (bound under pathStepArcKey by
// expandVarLengthTrailsForSeed) -- appends only its own NEW node(s) (the
// node it starts from is already the path's current last node) plus its own
// edge(s), in order. A zero-length `*0..` segment's trail carries no nodes
// at all (PathVal's own doc: both slices nil for the zero-length case), so
// it appends nothing -- "the path skips the step", exactly like the two
// endpoints it merged were the same node all along.
//
// The loop below always walks stepIdxs in TRAVERSAL order (each step's own
// FromSym/ToSym, which buildStep normalizes to match graph traversal
// direction, not necessarily the order the pattern was WRITTEN in -- see
// Step.Reversed's own doc). For a plain forward chain those two orders
// coincide and the loop's output is already correct. A single-step chain
// whose one step is Reversed (`MATCH p = (t)<-[:R]-(s) RETURN p`, a
// one-step chain that trivially satisfies isStrictLinearChain -- see its
// own doc) is the one shape where they diverge: the loop below would
// otherwise emit [s, t] (traversal order) where Cypher's (and pg's) own
// "node sequence follows the pattern as written" semantics require [t, s].
// This is corrected below by reusing reversePathVal (expand.go), exactly
// the same fix expandVarLengthTrailsForSeed/expandShortestPathComponent
// already apply for a standalone Reversed step.
//
// A Reversed step at any OTHER position -- i.e. a multi-step chain
// (len(stepIdxs) > 1) carrying a Reversed step anywhere in it -- can never
// actually reach here: isStrictLinearChain's own continuity test
// (stepIdxs[i-1].ToSym == stepIdxs[i].FromSym) requires a Reversed step's
// FromSym (always that step's own freshly-introduced pattern variable, per
// Step.Reversed's doc) to equal the previous step's ToSym, which cannot
// happen for a genuinely continuing chain -- so no required corpus shape,
// nor any shape isStrictLinearChain actually admits, needs multi-step
// splicing to account for per-step reversal at all. The guard below makes
// that structural fact an explicit, checked precondition instead of an
// emergent property of isStrictLinearChain's own logic (which could
// silently stop holding under a future change to it): without this guard, a
// var-length Reversed step's own per-step trail -- already flipped into
// pattern-written order by expandVarLengthTrailsForSeed's own
// step.Reversed handling before this function ever reads it back out via
// pathStepArcKey -- would be spliced in assuming TRAVERSAL order (this
// function's segPV.Nodes[1:]/segPV.Edges append below), silently corrupting
// the assembled path rather than failing loudly.
func assembleChainPathVal(r *Row, part *Part, stepIdxs []int) (*PathVal, error) {
	if len(stepIdxs) > 1 {
		for _, idx := range stepIdxs {
			if part.Chains[idx].Reversed {
				return nil, errUnsupportedStep
			}
		}
	}

	startSym := part.Chains[stepIdxs[0]].FromSym
	startID, ok := r.Node(startSym)
	if !ok {
		return nil, fmt.Errorf("interpret: assembleChainPathVal: symbol %q not bound", startSym)
	}
	hops := 0
	for _, idx := range stepIdxs {
		if part.Chains[idx].Range == nil {
			hops++
		} else if seg, ok := r.PathVar(pathStepArcKey(idx)); ok {
			if segPV, ok := seg.(*PathVal); ok && segPV != nil {
				hops += len(segPV.Edges)
			}
		}
	}
	pv := &PathVal{
		Nodes: append(make([]snapshot.NodeID, 0, hops+1), startID),
		Edges: make([]EdgeRef, 0, hops),
	}

	for _, idx := range stepIdxs {
		step := &part.Chains[idx]

		if step.Range == nil {
			toID, ok := r.Node(step.ToSym)
			if !ok {
				return nil, fmt.Errorf("interpret: assembleChainPathVal: symbol %q not bound", step.ToSym)
			}
			edgeKey := step.EdgeSym
			if edgeKey == "" {
				edgeKey = pathStepArcKey(idx)
			}
			edge, ok := r.Edge(edgeKey)
			if !ok {
				return nil, fmt.Errorf("interpret: assembleChainPathVal: step %d edge %q not bound", idx, edgeKey)
			}
			pv.Nodes = append(pv.Nodes, toID)
			pv.Edges = append(pv.Edges, edge)
			continue
		}

		seg, ok := r.PathVar(pathStepArcKey(idx))
		if !ok {
			return nil, fmt.Errorf("interpret: assembleChainPathVal: step %d trail not bound", idx)
		}
		segPV, ok := seg.(*PathVal)
		if !ok || segPV == nil {
			return nil, fmt.Errorf("interpret: assembleChainPathVal: step %d trail has unexpected type %T", idx, seg)
		}
		if len(segPV.Nodes) == 0 {
			continue
		}
		pv.Nodes = append(pv.Nodes, segPV.Nodes[1:]...)
		pv.Edges = append(pv.Edges, segPV.Edges...)
	}

	if len(stepIdxs) == 1 && part.Chains[stepIdxs[0]].Reversed {
		// The one-step-chain, Reversed==true case this function's own doc
		// comment above flags: pv was just built in traversal order (this
		// step's FromSym first); flip it to pattern-written order, exactly
		// like expandVarLengthTrailsForSeed/expandShortestPathComponent
		// already do for a standalone Reversed step.
		reversePathVal(pv)
	}

	return pv, nil
}

// --- anchor selection ------------------------------------------------------

// anchorTier ranks the four anchoring strategies, best (lowest) first: id
// anchor, objectid anchor, smallest kind bitmap, full scan. Correctness
// never depends on this order -- see the package doc -- only cost does.
type anchorTier int

const (
	tierID anchorTier = iota
	tierObjectID
	tierKind
	tierScan
)

// anchorRank is one symbol's anchoring cost estimate: tier first, then
// (within tierKind only) the smallest candidate-set size, smaller better.
type anchorRank struct {
	tier anchorTier
	size int
}

// candidateEstimate is how many candidates this rank expects to enumerate,
// on one scale across every tier -- what a cost COMPARISON needs, as opposed
// to better()'s tier-first ordering, which deliberately prefers an id lookup
// over any bitmap regardless of size.
//
// An id or objectid anchor resolves to a handful; both are reported as one,
// since the distinction between one and three candidates never decides
// anything a caller of this asks.
func (r anchorRank) candidateEstimate(env *Env) int {
	switch r.tier {
	case tierID, tierObjectID:
		return 1
	case tierScan:
		if r.size > 0 {
			return r.size
		}
		return env.Snap.NodeCount()
	default:
		return r.size
	}
}

// better reports whether r is a strictly cheaper anchor than o.
func (r anchorRank) better(o anchorRank) bool {
	if r.tier != o.tier {
		return r.tier < o.tier
	}
	return r.size < o.size
}

// rankOf computes sym's anchorRank from its NodeConstraint, per the fixed
// heuristic: an id() anchor (at most one distinct value survives Plan, see
// NodeConstraint's doc) beats an objectid anchor beats the smallest single
// kind bitmap among every AND-ed kind label beats an unconstrained full
// scan.
// rankOfHinted is rankOf with a step's edge-kind endpoint set available as an
// additional candidate source -- see edgeHint. rankOf itself is this with no
// hint, so every existing caller keeps its exact previous behavior.
func rankOfHinted(env *Env, nc *NodeConstraint, h *edgeHint) anchorRank {
	base := rankOf(env, nc)
	if !edgeHintPreferred(env, nc, h) {
		return base
	}
	// Same tier as a kind bitmap, for the same reason PropCandidates is: it
	// is a bounded enumerable set that competes on size, not a lookup that
	// outranks one.
	if r := (anchorRank{tier: tierKind, size: h.size()}); r.better(base) {
		return r
	}
	return base
}

func rankOf(env *Env, nc *NodeConstraint) anchorRank {
	if nc != nil && len(nc.IDs) > 0 {
		return anchorRank{tier: tierID}
	}
	if nc != nil && nc.ObjectIDAnchor != nil {
		return anchorRank{tier: tierObjectID}
	}
	// A plan-time-resolved string-index candidate set (NodeConstraint's
	// PropCandidates) is a bounded enumerable candidate source exactly like
	// a kind bitmap, so it competes at the SAME tier and wins or loses on
	// size alone. Ranking it as its own better tier would be wrong: an
	// unselective `name CONTAINS 'A'` can resolve to most of the graph and
	// must not outrank a five-node kind bitmap.
	if nc != nil && nc.PropIndexed {
		size := len(nc.PropCandidates)
		if len(nc.Kinds) > 0 {
			if kindSize := smallestKindBitmap(env, nc.Kinds).Count(); kindSize < size {
				size = kindSize
			}
		}
		return anchorRank{tier: tierKind, size: size}
	}
	if nc != nil && len(nc.Kinds) > 0 {
		return anchorRank{tier: tierKind, size: smallestKindBitmap(env, nc.Kinds).Count()}
	}
	return anchorRank{tier: tierScan, size: env.Snap.NodeCount()}
}

// edgeHint is a resolved "this symbol must have an admissible edge" candidate
// source: the endpoint set of a step's declared relationship kinds, on the
// side the symbol sits.
//
// It exists because PostgreSQL has an access path this engine did not.
// BloodHound's schema indexes `edge` by kind_id alone, so pg answers a
// pattern anchored on a rare relationship with one btree probe, while this
// engine's candidate sources knew only about node kinds, ids, objectids and
// property values. The shipped "All Global Administrators" prebuilt is the
// extreme case: `(:AZBase)-[:AZGlobalAdmin*1..]->(:AZTenant)` seeded from all
// 84,481 AZBase nodes to find the ONE AZGlobalAdmin edge in the graph.
//
// Resolved ONCE by the caller rather than per rank/scan call, because a
// kind alternation (the shipped shortest-path prebuilts name upwards of sixty
// relationship kinds) costs a union to materialize.
type edgeHint struct {
	ids []snapshot.NodeID
	ok  bool
}

// newEdgeHint resolves the endpoint set sym must belong to in order to take
// part in step.
//
// Unusable, rather than wrong, for every shape where that set is not a
// superset of the matches:
//
//   - a step that does NOT mandate a hop (`*0..`), which a zero-length match
//     satisfies without traversing any edge, so a node with no admissible
//     edge still matches and must not be skipped;
//   - an undirected step, where an edge on either side qualifies and the
//     endpoint set would have to be the union of both directions;
//   - a step with no declared relationship kinds, which every edge satisfies.
func newEdgeHint(env *Env, step *Step, sym string) *edgeHint {
	if step == nil || len(step.EdgeKinds) == 0 || sym == "" {
		return &edgeHint{}
	}
	if step.Range != nil && step.Range.Min == 0 {
		return &edgeHint{}
	}

	var outgoing bool
	switch {
	case step.Direction == graph.DirectionOutbound && sym == step.FromSym:
		outgoing = true
	case step.Direction == graph.DirectionOutbound && sym == step.ToSym:
		outgoing = false
	case step.Direction == graph.DirectionInbound && sym == step.FromSym:
		outgoing = false
	case step.Direction == graph.DirectionInbound && sym == step.ToSym:
		outgoing = true
	default:
		// Undirected, or a symbol this step does not touch.
		return &edgeHint{}
	}

	ids, ok := env.Snap.EdgeKindEndpoints(step.EdgeKinds, outgoing)
	if !ok {
		return &edgeHint{}
	}
	return &edgeHint{ids: ids, ok: true}
}

// hintForAnchor picks the most selective edge hint anchor can take from any
// step of the component it seeds. Every step the anchor is an endpoint of
// must be satisfied by a matching row, so any one of their endpoint sets is a
// valid superset; the smallest is the cheapest to enumerate.
//
// Shared by every path that seeds a component -- the ordinary scan, the chain
// walk, the variable-length route and the chunked LIMIT driver -- so all of
// them enumerate the same candidates and charge the same work. A path that
// seeded without it would silently spend more than the one beside it, which
// is exactly the inconsistency TestRunComponentFromDispatchMatchesRunComponent
// exists to catch.
func hintForAnchor(env *Env, part *Part, stepIdxs []int, anchor string) *edgeHint {
	best := &edgeHint{}
	for _, idx := range stepIdxs {
		if idx < 0 || idx >= len(part.Chains) {
			continue
		}
		h := newEdgeHint(env, &part.Chains[idx], anchor)
		if h.usable() && h.size() < best.size() {
			best = h
		}
	}
	return best
}

// usable reports whether h resolved to a real candidate set.
func (h *edgeHint) usable() bool { return h != nil && h.ok }

// size is h's candidate count, or a value no source can beat when unusable.
func (h *edgeHint) size() int {
	if !h.usable() {
		return math.MaxInt
	}
	return len(h.ids)
}

// edgeHintPreferred reports whether h is the cheapest enumerable source for
// nc -- strictly smaller than whatever nc would otherwise enumerate. rankOf
// and scanAnchorVisit agree by both asking this, so the cost the planner
// priced is the one the executor pays.
//
// It deliberately does NOT compete with an id or objectid anchor: those
// resolve to at most a handful of nodes already, and preferring a hint over
// them could only ever cost more.
func edgeHintPreferred(env *Env, nc *NodeConstraint, h *edgeHint) bool {
	if !h.usable() {
		return false
	}
	if nc != nil && (len(nc.IDs) > 0 || nc.ObjectIDAnchor != nil) {
		return false
	}
	return h.size() < otherwiseEnumerated(env, nc)
}

// otherwiseEnumerated is the size of the candidate source nc would use with
// no hint at all -- its property-index candidates, its smallest kind bitmap,
// or the whole graph.
func otherwiseEnumerated(env *Env, nc *NodeConstraint) int {
	best := env.Snap.NodeCount()
	if nc == nil {
		return best
	}
	if len(nc.Kinds) > 0 {
		if n := smallestKindBitmap(env, nc.Kinds).Count(); n < best {
			best = n
		}
	}
	if nc.PropIndexed && len(nc.PropCandidates) < best {
		best = len(nc.PropCandidates)
	}
	return best
}

// propIndexPreferred reports whether nc's resolved string-index candidate
// set is the cheapest enumerable source for the symbol -- i.e. it exists and
// no kind bitmap it also carries is smaller. scanAnchorVisit and rankOf
// agree by both asking this, so the cost the planner priced is the one the
// executor pays.
func propIndexPreferred(env *Env, nc *NodeConstraint) bool {
	if nc == nil || !nc.PropIndexed {
		return false
	}
	if len(nc.Kinds) == 0 {
		return true
	}
	return len(nc.PropCandidates) <= smallestKindBitmap(env, nc.Kinds).Count()
}

// chooseAnchor picks the best (chooseAnchor.better) ranked symbol among
// syms, which the caller supplies already sorted (see groupComponents) so
// that a tie breaks toward the lexicographically first symbol name
// deterministically.
func chooseAnchor(env *Env, nodes map[string]*NodeConstraint, syms []string) string {
	return chooseAnchorHinted(env, nodes, syms, nil)
}

// chooseAnchorHinted is chooseAnchor with each candidate symbol priced
// against the edge-kind endpoint set it could seed from (see edgeHint), so
// the symbol the executor scans is chosen on the same cost basis the scan
// will actually pay.
//
// Without this the choice ignores relationship selectivity entirely: for
// `(a:Wide)-[:Rare]->(b:Narrow)` it compares two kind bitmaps and never sees
// that the step's own relationship kind narrows either end to a handful.
// hint may be nil, which reproduces chooseAnchor exactly.
func chooseAnchorHinted(env *Env, nodes map[string]*NodeConstraint, syms []string, hint func(string) *edgeHint) string {
	rank := func(sym string) anchorRank {
		if hint == nil {
			return rankOf(env, nodes[sym])
		}
		return rankOfHinted(env, nodes[sym], hint(sym))
	}
	best := syms[0]
	bestRank := rank(best)
	for _, s := range syms[1:] {
		if r := rank(s); r.better(bestRank) {
			best, bestRank = s, r
		}
	}
	return best
}

// smallestKindBitmap returns the smallest-cardinality kind bitmap among
// kinds (a node symbol's Kinds list is AND-ed together -- see
// NodeConstraint's doc -- so scanning whichever named kind has the fewest
// members, then verifying the full AND-list per candidate, is the standard
// smallest-set-first intersection strategy).
func smallestKindBitmap(env *Env, kinds []snapshot.KindID) *snapshot.Bitset {
	best := env.Snap.NodesOfKind(kinds[0])
	for _, k := range kinds[1:] {
		if bm := env.Snap.NodesOfKind(k); bm.Count() < best.Count() {
			best = bm
		}
	}
	return best
}

// errStopScan tells scanAnchorVisit to stop producing anchor rows. It is
// a control-flow sentinel, not a failure: scanAnchorVisit returns it
// unchanged so callers can distinguish a deliberate stop from an error.
var errStopScan = errors.New("interpret: stop anchor scan")

// scanAnchorVisit streams sym's initial row set through visit, one row per
// node id nodeSatisfiesConstraint(nc) admits, drawn from whichever candidate
// source rankOf picked (a single id() lookup, a single objectid lookup, the
// smallest AND-ed kind bitmap, or every node in the snapshot). Every
// candidate visited -- regardless of source -- spends one work unit and is
// independently checked against the *complete* nc (not just whatever
// narrowed the candidate source), since e.g. an id() anchor does not by
// itself guarantee the same symbol's kind labels also hold. Per Budgets'
// documented "+1 per row produced anywhere -- component rows,
// cartesian-joined rows, and final rows alike", a candidate that survives
// nc also spends a second, separate work unit for the row it produces --
// exactly the two-tier charge expandStep/verifyClosingStep already apply
// (inspect the candidate, then charge again for each one that becomes a
// row) -- so the anchor scan that seeds a component is not a silent
// exception to that accounting.
//
// visit returning errStopScan stops the scan cleanly -- e.g. a chunked
// caller that only wants the next N anchor rows -- and scanAnchorVisit
// returns that sentinel unchanged rather than wrapping or swallowing it, so
// the caller can tell a deliberate stop apart from a genuine evaluator
// error (any other non-nil return from visit aborts the scan the same way
// and is likewise returned unchanged).
//
// hint, when not nil, offers a step's edge-kind endpoint set as an
// additional candidate source (see edgeHint). It is used only when it is
// strictly cheaper than what nc would otherwise enumerate, and admit
// re-verifies every candidate against the COMPLETE nc either way -- so a
// hint can only change how many candidates are inspected, never which rows
// come out.
func scanAnchorVisit(env *Env, meter *workMeter, sym string, nc *NodeConstraint, hint *edgeHint, visit func(*Row) error) error {
	return scanAnchorVisitReusing(env, meter, sym, nc, hint, nil, visit)
}

// scanAnchorVisitReusing is scanAnchorVisit with one addition: when
// reuse is non-nil, every candidate is bound into THAT row instead of a fresh
// one.
//
// A caller may pass a row only if it does not retain what it is handed --
// the next candidate overwrites it. That is worth the constraint because the
// allocation is paid per CANDIDATE, not per result: `MATCH (u:User) RETURN
// DISTINCT u.enabled` binds a row for every user in the graph to keep two
// tuples, and profiling put Row construction and the memory churn behind it
// at 97% of that query.
func scanAnchorVisitReusing(env *Env, meter *workMeter, sym string, nc *NodeConstraint, hint *edgeHint, reuse *Row, visit func(*Row) error) error {
	overlay := env.Snap.Overlay()
	// probe is the scratch row rejected candidates are tested on; it is
	// reused until one survives and claims it. nil when the caller supplied
	// its own reusable row.
	var probe *Row
	admit := func(id snapshot.NodeID) error {
		// A tombstoned base node's dense id still resolves through Dense
		// (snapshot.View.Alive's own doc) and still occupies a slot in
		// [0, NodeCount()) (snapshot.View.NodeCount's doc), so every
		// candidate source below -- not just the unconstrained full-scan
		// default -- can hand admit a dead id once Overlay() is true: an
		// id() anchor (case below) resolves through Dense with no liveness
		// check of its own, and the unconstrained default scans every dense
		// id in range regardless of whether it is still alive. The
		// ObjectIDAnchor and kind-bitmap candidate sources are already
		// alive-correct by construction (NodesByObjectID/NodesOfKind's own
		// overlay doc), so this is a no-op for them, not a second filter.
		if overlay && !env.Snap.Alive(id) {
			return nil
		}
		if err := meter.spend(1); err != nil {
			return err
		}
		if !nodeSatisfiesConstraint(env, nc, id) {
			return nil
		}
		// The candidate is tested on a SCRATCH row, and a row of its own is
		// allocated only once it survives. A pushed predicate is usually
		// what makes an anchor worth scanning at all -- `MATCH (u:User)
		// WHERE u.name CONTAINS 'ADMIN'` tests a million users to keep four
		// -- so allocating before the test meant a million rows built and
		// immediately dropped.
		r := reuse
		if r == nil {
			if probe == nil {
				probe = NewRow()
			}
			r = probe
		}
		r.SetNode(sym, id)
		// Pushed single-symbol predicates are applied HERE, not only in the
		// eventual Part.Where pass (where they remain and run again,
		// redundantly but harmlessly, over what survives). Filtering at the
		// anchor is what keeps a selective predicate from amplifying:
		// `(s:Group)-[:AdminTo]->(c) WHERE s.objectid ENDS WITH '-513'`
		// anchors on the 25k-strong Group bitmap, and without this check
		// every one of those groups became a row and was EXPANDED, with the
		// WHERE only mopping up afterwards -- the row set was 25,000x larger
		// than the answer for the whole middle of the pipeline. Semantics
		// are unchanged by construction: a single-symbol conjunct references
		// nothing but sym, its evaluation on this one-binding row is exactly
		// its evaluation on any later superset row, and only TriTrue admits
		// -- the same bar filterRows applies. An evaluation error declines
		// the query, exactly as it would have in filterRows.
		ok, err := predicatesAdmit(env, r, nc)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if err := meter.spend(1); err != nil {
			return err
		}
		if r == probe {
			// Survived: give it a row the caller may keep, and start a fresh
			// probe, since this one is now the caller's.
			probe = nil
			out := NewRow()
			out.SetNode(sym, id)
			r = out
		}
		return visit(r)
	}

	switch {
	case nc != nil && len(nc.IDs) > 0:
		if id, ok := env.Snap.Dense(nc.IDs[0]); ok {
			if err := admit(id); err != nil {
				return err
			}
		}

	case nc != nil && nc.ObjectIDAnchor != nil:
		// PostgreSQL enforces no uniqueness constraint on objectid, so more
		// than one node can carry the same value; visit every one of them
		// (NodesByObjectID), not just an arbitrary witness -- see its doc.
		if ids, ok := env.Snap.NodesByObjectID(*nc.ObjectIDAnchor); ok {
			for _, id := range ids {
				if err := admit(id); err != nil {
					return err
				}
			}
		}

	case edgeHintPreferred(env, nc, hint):
		// Nodes carrying an admissible edge for the step this symbol
		// anchors. A superset by contract, like every source here: admit
		// re-verifies kinds and every pushed predicate. Valid only because
		// the caller resolved the hint from a step that MANDATES a hop --
		// see newEdgeHint.
		for _, id := range hint.ids {
			if err := admit(id); err != nil {
				return err
			}
		}

	case propIndexPreferred(env, nc):
		// Resolved at plan time from the snapshot's per-property string
		// index (extractStringAnchor). A superset by contract -- admit
		// re-verifies kinds and every pushed predicate, including the one
		// that produced this set.
		for _, id := range nc.PropCandidates {
			if err := admit(id); err != nil {
				return err
			}
		}

	case nc != nil && len(nc.Kinds) > 0:
		var iterErr error
		smallestKindBitmap(env, nc.Kinds).Iterate(func(id snapshot.NodeID) bool {
			if err := admit(id); err != nil {
				iterErr = err
				return false
			}
			return true
		})
		if iterErr != nil {
			return iterErr
		}

	default:
		n := env.Snap.NodeCount()
		for i := 0; i < n; i++ {
			if err := admit(snapshot.NodeID(i)); err != nil {
				return err
			}
		}
	}

	return nil
}

// scanAnchor produces sym's initial row set (see scanAnchorVisit's doc for
// the exact candidate-source/work-accounting contract). A thin
// append-collecting wrapper over scanAnchorVisit: its own visit callback
// returns errStopScan never, and ErrBudget once the rows it has collected
// exceed MaxLiveRows (observeRows, as each row is kept), so scanAnchorVisit's
// return value here is nil, a budget refusal or a genuine evaluator error,
// never the sentinel.
//
// The collected set is a materialized intermediate row set like any other:
// `MATCH (a:User), (b:Group) WHERE a.name = b.name` holds both kinds' rows
// whole before it joins them. The streaming scanAnchorVisit callers (the
// chunked LIMIT driver, the DISTINCT streamer, a reusing scan) do not keep
// a row per candidate scanned, and charge what they do keep themselves (the
// LIMIT driver its batches).
func scanAnchorHinted(env *Env, meter *workMeter, sym string, nc *NodeConstraint, hint *edgeHint) ([]*Row, error) {
	var rows []*Row
	var size rowSize
	if err := scanAnchorVisit(env, meter, sym, nc, hint, func(r *Row) error {
		rows = append(rows, r)
		return meter.grow(&size, r)
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

func scanAnchor(env *Env, meter *workMeter, sym string, nc *NodeConstraint) ([]*Row, error) {
	return scanAnchorHinted(env, meter, sym, nc, nil)
}

// predicatesAdmit evaluates nc's pushed single-symbol predicates against r,
// admitting only a row every predicate holds TriTrue for -- the same bar
// filterRows applies to Part.Where, where these conjuncts also still live
// and run again over the survivors. An evaluation error is returned as-is
// (the caller declines the query, exactly as filterRows would have); an
// unknown (TriNull) result drops the candidate, Cypher's WHERE semantics.
//
// PostgreSQL sorts a scan's quals by estimated cost (order_qual_clauses) and
// stops at the first that is not true, so it fails a query on a row only if
// it reaches the qual that fails there, whatever order the query wrote. The
// cost order differs from the written one under both dawgs dialects:
//
//   - dawgs v0.x writes `n.x IN [1, 2, 3] AND n.y < 5` as `(p ->> 'x')::int8
//     = any(array[1, 2, 3]) and (p ->> 'y')::int8 < 5`, and PostgreSQL runs
//     the `< 5` cast first, an ANY over three or more elements costing more,
//     so a row the IN rejects can still fail the query on the cast;
//   - dawgs v1.0's cypher_compare, cypher_size and the other plpgsql helpers
//     cost 100 each and a cast next to nothing, and its comparisons are NULL
//     where v0.x's casts failed: in `n.x < 5 AND NOT n.x IN [-1.0, 0.0]` the
//     comparison is only NULL for a list, while the IN's cast, which
//     PostgreSQL runs first, raises an error.
//
// So a row rejected by one predicate still has its remaining predicates
// evaluated, under both dialects, and an error in any of them declines the
// query. Evaluating everything raises a superset of PostgreSQL's errors,
// which only ever adds declines, and needs no model of either cost order.
// The extra evaluations are paid for like the first ones: every caller
// charges a candidate before its predicates run (the anchor scan in
// scanAnchorVisitReusing, adjacency for an expansion's far endpoint, the
// trail walk for a reverse walk's near endpoint), a pattern predicate
// charges each edge it examines (chargePatternEdge), and a candidate has
// only as many predicates as the query wrote.
func predicatesAdmit(env *Env, r *Row, nc *NodeConstraint) (bool, error) {
	if nc == nil {
		return true, nil
	}
	admit := true
	for _, pred := range nc.Predicates {
		t, err := EvalPredicate(env, r, pred)
		if err != nil {
			return false, err
		}
		if t != TriTrue {
			admit = false
		}
	}
	return admit, nil
}

// nodeSatisfiesConstraint reports whether id carries every one of nc's kind
// labels (AND-ed) and, redundantly with Part.Where (see NodeConstraint's own
// doc comment), matches nc's id()/objectid anchor if either is set. A nil nc
// (a node symbol this executor did not look up a constraint for -- never
// actually produced by Plan, but harmless) admits everything.
func nodeSatisfiesConstraint(env *Env, nc *NodeConstraint, id snapshot.NodeID) bool {
	if nc == nil {
		return true
	}
	if len(nc.Kinds) > 0 {
		have := env.Snap.KindIDsOf(id)
		for _, k := range nc.Kinds {
			if !containsKindID(have, k) {
				return false
			}
		}
	}
	if len(nc.IDs) > 0 {
		dbID := env.Snap.GraphID(id)
		found := false
		for _, want := range nc.IDs {
			if want == dbID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if nc.ObjectIDAnchor != nil {
		ids, ok := env.Snap.NodesByObjectID(*nc.ObjectIDAnchor)
		if !ok || !containsNodeID(ids, id) {
			return false
		}
	}
	return true
}

// containsNodeID reports whether id appears anywhere in ids, used to test
// node-id membership against a possibly-multi-valued objectid match set
// (see NodesByObjectID).
func containsNodeID(ids []snapshot.NodeID, id snapshot.NodeID) bool {
	for _, h := range ids {
		if h == id {
			return true
		}
	}
	return false
}

// --- Step expansion ---------------------------------------------------------

// adjCandidate is one adjacency hit: the node at the other end, the edge's
// kind, and its identity -- fwd (a forward-CSR index; Snap.OutTargets[fwd]/
// Snap.OutKinds[fwd]/Snap.OutEdgeIDs[fwd] all describe it, per EdgeRef's
// doc) when adjacency walked env.Snap.Out/In (!Overlay()), or edgeID (the
// edge's own database id, as yielded by OutEdges/InEdges -- a delta edge has
// no forward-CSR slot to name at all) when it walked OutEdges/InEdges
// (Overlay()). Exactly one of fwd/edgeID is meaningful for a given
// adjCandidate, decided the same way EdgeRef's own two fields are -- see its
// doc. edgeRefFor/containsFwd (expand.go) are the two places that read
// whichever one applies.
type adjCandidate struct {
	other  snapshot.NodeID
	kind   snapshot.KindID
	fwd    uint64
	edgeID uint64
}

// edgeRefFor converts c into the EdgeRef a Row binds it under, resolving
// which of EdgeRef's two fields to populate the same way adjCandidate's own
// doc decides which of fwd/edgeID is meaningful: c was produced by
// adjacency() against snap, so snap.Overlay() is exactly the discriminant
// that decided which field adjacency itself populated.
func edgeRefFor(snap *snapshot.View, c adjCandidate) EdgeRef {
	if snap.Overlay() {
		return EdgeRef{EdgeID: c.edgeID}
	}
	return EdgeRef{Fwd: c.fwd}
}

// candidateIdentity returns c's own overlay-aware edge identity value, for
// callers (Row.markEdgeUsed/edgeUsed) that need a single uint64 to record or
// test "is this the same physical edge another Step already consumed" --
// see adjCandidate's own doc for why fwd and edgeID are never mixed within
// one query's Row bookkeeping (a single execution runs against one
// snap.Overlay()-ness throughout).
func candidateIdentity(snap *snapshot.View, c adjCandidate) uint64 {
	if snap.Overlay() {
		return c.edgeID
	}
	return c.fwd
}

// edgeRefIdentity returns ref's overlay-aware edge identity, the EdgeRef
// counterpart of candidateIdentity: the same discriminant (snap.Overlay())
// that decided which of EdgeRef's two fields edgeRefFor populated decides
// which one names the physical edge here. Used to record a finished trail's
// edges into Row.trailEdges (see that field's doc).
func edgeRefIdentity(snap *snapshot.View, ref EdgeRef) uint64 {
	if snap.Overlay() {
		return ref.EdgeID
	}
	return ref.Fwd
}

// adjacency enumerates every edge incident to bound that step's shape
// admits, spending one work unit per adjacency slot inspected (whether or
// not it survives any filter -- edge-kind filtering happens in the caller,
// see expandStep/verifyClosingStep):
//
//   - Direction == Outbound: Out(bound) if boundIsFrom (bound is the
//     pattern's structural "from" side, so its forward CSR gives the "to"
//     candidates directly), else In(bound) (bound is the "to" side, so its
//     reverse CSR gives the "from" candidates that would traverse forward
//     into it).
//   - Direction == Both, step.FromSym != step.ToSym (two distinct pattern
//     symbols joined by an undirected step -- the common case, and the only
//     shape expandStep's tree-edge calls ever produce): both Out(bound) and
//     In(bound), each candidate guarded by other != bound -- the "start.id
//     != end.id" rule pinned from dawgs' traversal_directionless.go
//     leftNodeConstraint/terminalNodeConstraint, applied only when the two
//     endpoint *identifiers* differ, mirroring
//     buildPairwiseDirectionlessTraversalPatternRoot's own "Only apply
//     endpoint inequality when the bound nodes are different" comment: a
//     non-self-loop edge satisfies exactly one of pg's `id = start_id`/`id =
//     end_id` disjuncts from bound's perspective, so Out and In never
//     double-count the same physical edge here, and a genuine self-loop
//     (which would satisfy both) is excluded from both instead. The guard
//     is keyed on the step's *symbols*, not a runtime id comparison: pg
//     decides this branch statically from the identifiers at translate
//     time, never from a runtime value, so two distinct symbols that happen
//     to alias to the same node at runtime (e.g. bound earlier via an
//     unrelated self-loop elsewhere in the pattern) must still be excluded
//     here exactly as they would be in pg's generated SQL -- see
//     TestExecUndirectedDifferentSymbolClosingStepExcludesRuntimeSelfLoop.
//     That is dialect.Legacy. dawgs v1.0 drops the inequality and requires
//     `(n0.id = e0.start_id and n1.id = e0.end_id) or (n1.id = e0.start_id
//     and n0.id = e0.end_id)`, which a self-loop on bound satisfies with
//     the far node bound too, once per edge (one edge row joined to one
//     node on each side). So under dialect.V1 Out(bound) keeps the
//     self-loop and In(bound), where the same edge appears a second time,
//     drops it: x->x and x->y give (x,x) once and (x,y), and a closing step
//     whose two symbols are bound to one node matches its self-loops once
//     each.
//   - Direction == Both, step.FromSym == step.ToSym (a literal same-symbol
//     pattern, e.g. `(n)-[:E]-(n)`): the inequality guard above does not
//     apply -- excluding other == bound here would make every such pattern
//     deterministically match nothing, silently diverging from pg, which
//     does match self-loops for this shape. This mirrors dawgs'
//     buildSelfReferentialDirectionlessTraversalRoot, the branch reached for
//     exactly this shape, which applies no equivalent inequality guard
//     (its comment: "push the right-node join condition into WHERE so that
//     start_id and end_id both reference the same node"). Only Out(bound)
//     is walked, not also In(bound): a self-loop's start and end are the
//     same node, so it already appears in Out(bound) once; walking
//     In(bound) too would find the identical edge a second time via the
//     reverse index and double-count it. Multiplicity was pinned by
//     generating dawgs@v0.8.0's actual SQL for `match (u)-[]-(u) return u`
//     (via translate.Translate/Translated): the self-referential root joins
//     the edge table to a single node table once, with the *same*
//     OR-condition `(n0.id = e.end_id or n0.id = e.start_id)` appearing in
//     both the JOIN's ON and the WHERE clause -- a single INNER JOIN, not a
//     union of a forward and a reverse traversal, so it emits exactly ONE
//     row per matching self-loop edge, never two. Walking only Out(bound)
//     here reproduces that multiplicity exactly.
//
// buildStep only ever normalizes a compiled Step's Direction to Outbound or
// Both (an inbound arrow is swapped into an outbound one at plan time), so
// this is exhaustive over what a Step can actually carry.
func adjacency(env *Env, meter *workMeter, step *Step, bound snapshot.NodeID, boundIsFrom bool) ([]adjCandidate, error) {
	sameSymbol := step.FromSym == step.ToSym
	// Which walk drops a self-loop of an undirected step between two symbols:
	// both under dialect.Legacy, only the In walk under dialect.V1 (see the
	// doc comment above).
	undirectedPair := step.Direction == graph.DirectionBoth && !sameSymbol
	dropLoopOut := undirectedPair && env.Dialect != dialect.V1
	dropLoopIn := undirectedPair

	// Sized up front from the node's own degree rather than grown from nil.
	// This is called once per bound node of an expansion, and on an overlay
	// the neighbours arrive through a callback that offers nothing to size
	// by -- which put 42% of a profiled prebuilt in runtime.growslice,
	// zeroing and copying the same slice through every doubling.
	capHint := 0
	switch step.Direction {
	case graph.DirectionOutbound:
		capHint = env.Snap.DegreeHint(bound, boundIsFrom)
	case graph.DirectionInbound:
		capHint = env.Snap.DegreeHint(bound, !boundIsFrom)
	default:
		capHint = env.Snap.DegreeHint(bound, true) + env.Snap.DegreeHint(bound, false)
	}
	out := make([]adjCandidate, 0, capHint)

	visitOut := func() error {
		if !env.Snap.Overlay() {
			targets, kinds, _ := env.Snap.Out(bound)
			lo := env.Snap.Base().OutOffsets[bound]
			for i, other := range targets {
				if err := meter.spend(1); err != nil {
					return err
				}
				if dropLoopOut && other == bound {
					continue
				}
				out = append(out, adjCandidate{other: other, kind: kinds[i], fwd: lo + uint64(i)})
			}
			return nil
		}
		// An overlay does not make every node's adjacency uncertain, only the
		// nodes its delta touches. For the rest the base CSR is still exact,
		// and reading it costs a slice index per edge where OutEdges costs an
		// indirect call and a set of membership tests. Measured: the shipped
		// "All Global Administrators" prebuilt answered in 1.6ms with no
		// overlay and 4.4ms beside 90k delta edges it never traverses.
		//
		// edgeID is taken from the base slot, which is exactly what OutEdges
		// yields for the same edge, so a trail's edge-uniqueness key is the
		// same whichever branch produced the candidate.
		if lo, hi, ok := env.Snap.CleanOutSlots(bound); ok {
			base := env.Snap.Base()
			for i := lo; i < hi; i++ {
				if err := meter.spend(1); err != nil {
					return err
				}
				other := base.OutTargets[i]
				if dropLoopOut && other == bound {
					continue
				}
				out = append(out, adjCandidate{other: other, kind: base.OutKinds[i], edgeID: base.OutEdgeIDs[i]})
			}
			return nil
		}
		var spendErr error
		env.Snap.OutEdges(bound, func(other snapshot.NodeID, kind snapshot.KindID, edgeID uint64) bool {
			if err := meter.spend(1); err != nil {
				spendErr = err
				return false
			}
			if dropLoopOut && other == bound {
				return true
			}
			out = append(out, adjCandidate{other: other, kind: kind, edgeID: edgeID})
			return true
		})
		return spendErr
	}
	visitIn := func() error {
		if !env.Snap.Overlay() {
			sources, kinds := env.Snap.In(bound)
			lo := env.Snap.Base().InOffsets[bound]
			for i, other := range sources {
				if err := meter.spend(1); err != nil {
					return err
				}
				if dropLoopIn && other == bound {
					continue
				}
				out = append(out, adjCandidate{other: other, kind: kinds[i], fwd: uint64(env.Snap.Base().InEdgeIdx[lo+uint64(i)])})
			}
			return nil
		}
		// The same reduction as visitOut, over the reverse CSR: an in-slot's
		// edge id lives at OutEdgeIDs[InEdgeIdx[i]].
		if lo, hi, ok := env.Snap.CleanInSlots(bound); ok {
			base := env.Snap.Base()
			for i := lo; i < hi; i++ {
				if err := meter.spend(1); err != nil {
					return err
				}
				other := base.InTargets[i]
				if dropLoopIn && other == bound {
					continue
				}
				out = append(out, adjCandidate{
					other:  other,
					kind:   base.InKinds[i],
					edgeID: base.OutEdgeIDs[base.InEdgeIdx[i]],
				})
			}
			return nil
		}
		var spendErr error
		env.Snap.InEdges(bound, func(other snapshot.NodeID, kind snapshot.KindID, edgeID uint64) bool {
			if err := meter.spend(1); err != nil {
				spendErr = err
				return false
			}
			if dropLoopIn && other == bound {
				return true
			}
			out = append(out, adjCandidate{other: other, kind: kind, edgeID: edgeID})
			return true
		})
		return spendErr
	}

	if step.Direction == graph.DirectionBoth {
		if err := visitOut(); err != nil {
			return nil, err
		}
		if sameSymbol {
			// Same-symbol undirected step: only a self-loop on bound can
			// ever match (the caller reduces every candidate to other ==
			// bound anyway), and Out(bound) already lists each self-loop
			// exactly once -- see the doc comment above for the pg-matching
			// multiplicity this preserves.
			return out, nil
		}
		if err := visitIn(); err != nil {
			return nil, err
		}
		return out, nil
	}

	if boundIsFrom {
		if err := visitOut(); err != nil {
			return nil, err
		}
	} else {
		if err := visitIn(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// boundNode returns the node r binds sym to, or errUnboundSymbol when r
// binds none: the zero NodeID Row.Node reports for a missing binding is a
// real node, dense node 0, and must never be walked from.
func boundNode(r *Row, sym string) (snapshot.NodeID, error) {
	id, ok := r.Node(sym)
	if !ok {
		return 0, fmt.Errorf("%w: %q", errUnboundSymbol, sym)
	}
	return id, nil
}

// edgeKindOK reports whether have is admitted by want (Step.EdgeKinds'
// documented "empty = any" contract, and Cypher's OR-of-types semantics for
// a relationship pattern's `[:A|B]` disjunction when want is non-empty).
func edgeKindOK(want []snapshot.KindID, have snapshot.KindID) bool {
	if len(want) == 0 {
		return true
	}
	for _, k := range want {
		if k == have {
			return true
		}
	}
	return false
}

// chargeFixedStepTrailScan charges a fixed step for checking n candidate
// edges against r's used and trail edges (edgeUsed and trailEdgeUsed scan all
// of them), at the rate a trail walk pays for its own scan
// (chargeTrailCandidates): nothing below deepTrailHops entries.
func chargeFixedStepTrailScan(meter *workMeter, r *Row, n int) error {
	return chargeTrailCandidates(meter, len(r.usedEdges)+len(r.trailEdges), n)
}

// expandStep grows rows across a "tree" Step (see runComponent's doc): for
// every row, it enumerates boundSym's adjacency, keeps candidates whose edge
// kind step admits and whose far endpoint unboundNC admits (a required,
// structural check -- see NodeConstraint's doc comment on why pattern-
// position kind labels have no WHERE-clause counterpart to fall back on),
// and emits one new row per surviving candidate binding unboundSym (and, if
// named, step.EdgeSym). pathArcKey, when non-empty, additionally binds the
// surviving candidate's own specific edge under that key too (see
// pathStepArcKey's doc) -- expandChainComponent's own mechanism for
// recovering an anonymous fixed step's exact edge instance once the whole
// chain has been walked; "" (every call site outside expandChainComponent)
// skips this entirely, matching a caller with no path to assemble.
//
// A row that does not bind boundSym fails with errUnboundSymbol. It consumes
// rows: each is let go once it has been expanded.
func expandStep(env *Env, meter *workMeter, rows []*Row, step *Step, boundSym, unboundSym string, boundIsFrom bool, unboundNC *NodeConstraint, pathArcKey string) ([]*Row, error) {
	in, err := meter.hold(rows)
	defer in.release()
	if err != nil {
		return nil, err
	}
	var out []*Row
	var size rowSize
	for i, r := range rows {
		in.drop(r)
		rows[i] = nil
		if err := meter.pass(0); err != nil {
			return nil, err
		}
		boundID, err := boundNode(r, boundSym)
		if err != nil {
			return nil, err
		}
		cands, err := adjacency(env, meter, step, boundID, boundIsFrom)
		if err != nil {
			return nil, err
		}
		if err := chargeFixedStepTrailScan(meter, r, len(cands)); err != nil {
			return nil, err
		}
		for _, c := range cands {
			if !edgeKindOK(step.EdgeKinds, c.kind) {
				continue
			}
			if !nodeSatisfiesConstraint(env, unboundNC, c.other) {
				continue
			}
			// Cypher's relationship-uniqueness rule, the same one
			// verifyClosingStep applies: no two Steps of one EdgeScope (one
			// pattern under Legacy, one MATCH clause under V1) may resolve
			// to the identical relationship. This step marks its edge used
			// just below, but used to consume one already taken
			// by an earlier step of the same pattern without objecting --
			// so a two-step chain over a single edge matched it twice.
			// dawgs emits `e1.id != e0.id` for every step past the first,
			// so `MATCH (a)-[:E]->(b)<-[:E]-(c)` over one edge returns no
			// rows from PostgreSQL and returned one here, and the
			// co-membership shape
			// `(u1:User)-[:MemberOf]->(g)<-[:MemberOf]-(u2:User)` paired
			// every user with themselves through a single membership edge.
			if r.edgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}
			// The other half of the same rule for a mixed fixed/var-length
			// chain: a fixed step may not resolve to an edge a preceding
			// variable-length step's trail already consumed either -- dawgs
			// emits `e1.id != all (path)` for every expansion preceding a
			// fixed step (see Row.trailEdges' doc for the full asymmetric
			// contract, incl. why the trail DFS itself does NOT check this
			// set).
			if r.trailEdgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}
			nr := cloneRow(r)
			nr.SetNode(unboundSym, c.other)
			// The far endpoint's own pushed predicates gate expansion the
			// same way they gate the anchor scan (scanAnchorVisit's admit):
			// a candidate whose target fails its single-symbol WHERE
			// conjuncts would only ever be deleted by filterRows later, and
			// in the meantime each one is a row the rest of the component
			// pays to carry. Same bar, same error semantics, evaluated on
			// the row the candidate would otherwise become.
			if ok, err := predicatesAdmit(env, nr, unboundNC); err != nil {
				return nil, err
			} else if !ok {
				if err := meter.spend(copyUnits(rowBytes(nr))); err != nil {
					return nil, err
				}
				continue
			}
			if step.EdgeSym != "" {
				nr.SetEdge(step.EdgeSym, edgeRefFor(env.Snap, c))
			}
			if pathArcKey != "" {
				nr.SetEdge(pathArcKey, edgeRefFor(env.Snap, c))
			}
			// Recorded regardless of EdgeSym/pathArcKey -- an anonymous
			// relationship pattern (no variable name at all) still consumes
			// a real, specific edge, and verifyClosingStep needs to know
			// that just as much as it would for a named one. See Row's
			// usedEdges doc.
			nr.markEdgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c))
			if err := meter.spend(1); err != nil {
				return nil, err
			}
			out = append(out, nr)
			if err := meter.grow(&size, nr); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// verifyClosingStep checks a "closing" Step (see runComponent's doc) whose
// two endpoints are already bound in every row: for each row it looks for a
// matching edge between the two bound ids, fanning out one row per matching
// edge (parallel qualifying edges, like a fresh tree-edge expansion, each
// produce a distinct row) and binding step.EdgeSym (if named) to whichever
// edge matched. A row with no matching edge at all is dropped.
//
// A candidate edge already recorded in the row's own usedEdges (r.edgeUsed)
// is skipped -- Cypher's relationship-uniqueness rule: no two Steps of the
// same Step.EdgeScope may resolve to the identical relationship. Without this
// check, a self-loop node (its one outgoing edge simultaneously satisfying
// both "the tree Step that reached it" and "the closing Step verifying the
// cycle") would silently double-count that single edge as two distinct
// hops -- exactly the shape the dawgs conformance corpus's own "self_cycles"
// dataset catches (`MATCH (a)-[]->(b)-[]->(a)` over a node with a single
// self-loop edge must not itself count as a valid two-hop round trip, since
// there is no second, distinct edge to close the cycle with). This is the
// one place in this package such a coincidence can arise undetected: a
// strict linear chain (expandChainComponent) never revisits an
// already-bound symbol at all (isStrictLinearChain's own "no repeated
// ToSym" check), so it can never produce a closing Step in the first place,
// and every *other* reuse of the same relationship variable name is already
// rejected outright at plan time (buildStep's declareEdgeSymbol) -- neither
// of those two guards, though, has anything to say about two *anonymous* (or
// differently named) relationship patterns that just happen, for this one
// row, to resolve to the same physical edge.
//
// A row that does not bind both endpoints fails with errUnboundSymbol. Like
// expandStep, it consumes rows.
func verifyClosingStep(env *Env, meter *workMeter, rows []*Row, step *Step) ([]*Row, error) {
	in, err := meter.hold(rows)
	defer in.release()
	if err != nil {
		return nil, err
	}
	var out []*Row
	var size rowSize
	for i, r := range rows {
		in.drop(r)
		rows[i] = nil
		if err := meter.pass(0); err != nil {
			return nil, err
		}
		fromID, err := boundNode(r, step.FromSym)
		if err != nil {
			return nil, err
		}
		toID, err := boundNode(r, step.ToSym)
		if err != nil {
			return nil, err
		}

		cands, err := adjacency(env, meter, step, fromID, true)
		if err != nil {
			return nil, err
		}
		if err := chargeFixedStepTrailScan(meter, r, len(cands)); err != nil {
			return nil, err
		}
		for _, c := range cands {
			if c.other != toID {
				continue
			}
			if !edgeKindOK(step.EdgeKinds, c.kind) {
				continue
			}
			if r.edgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}
			// Same trail-edge exclusion expandStep applies (see Row.trailEdges'
			// doc): unreachable today -- a component containing a
			// variable-length Step is always a strict linear chain, which
			// never produces a closing Step -- but checked anyway so the two
			// fixed-step expanders enforce one rule, not two.
			if r.trailEdgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c)) {
				continue
			}
			nr := cloneRow(r)
			if step.EdgeSym != "" {
				nr.SetEdge(step.EdgeSym, edgeRefFor(env.Snap, c))
			}
			nr.markEdgeUsed(step.EdgeScope, candidateIdentity(env.Snap, c))
			if err := meter.spend(1); err != nil {
				return nil, err
			}
			out = append(out, nr)
			// Parallel qualifying edges (one per kind between the pair) fan a
			// row out here exactly as a tree step's adjacency does, so the
			// rows are charged the same way.
			if err := meter.grow(&size, nr); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// --- RETURN projection -----------------------------------------------------

// projectionKeys returns proj's RETURN column names in projection order --
// the caller-observable names PostgreSQL reports under dialect d
// (ProjectionOutput.OutputName under dialect.Legacy, OutputNameV1 under
// dialect.V1), not the Cypher-side aliases planning resolves against. proj
// must have been planned under d.
func projectionKeys(proj Projection, d dialect.Dialect) []string {
	keys := make([]string, len(proj.Items))
	for i, item := range proj.Items {
		if d == dialect.V1 {
			keys[i] = item.OutputNameV1
		} else {
			keys[i] = item.OutputName
		}
	}
	return keys
}

// projectRow evaluates every RETURN item in proj against r, in order.
func projectRow(env *Env, proj Projection, r *Row) ([]OutVal, error) {
	out := make([]OutVal, len(proj.Items))
	if err := projectRowInto(env, proj, r, out); err != nil {
		return nil, err
	}
	return out, nil
}

// projectRowInto is projectRow writing into a caller-owned slice, so a caller
// projecting millions of rows to keep a handful -- runDistinctStreaming --
// can reuse one buffer instead of allocating per row. dst must have exactly
// one slot per projection item.
func projectRowInto(env *Env, proj Projection, r *Row, dst []OutVal) error {
	for i, item := range proj.Items {
		v, err := projectItem(env, r, item)
		if err != nil {
			return err
		}
		dst[i] = v
	}
	return nil
}

// projectItem evaluates one RETURN item. A bare node, edge, or path variable
// projects as OutNode/OutEdge/OutPath directly from the row's own binding
// (EvalValue would otherwise materialize a node's full property map, reject
// an edge variable outright, or (having no path-value model at all) report
// ErrUnsupported for a path variable -- see evalVariableValue's doc
// comment); everything else -- a property lookup, a function call,
// arithmetic, or a literal -- goes through EvalValue and projects as
// OutScalar.
func projectItem(env *Env, r *Row, item ProjectionOutput) (OutVal, error) {
	if v, isVar := unwrapParens(item.Expr).(*cypher.Variable); isVar && v != nil {
		if nodeID, ok := r.Node(v.Symbol); ok {
			return OutVal{Kind: OutNode, Node: nodeID}, nil
		}
		if edgeRef, ok := r.Edge(v.Symbol); ok {
			return OutVal{Kind: OutEdge, Edge: edgeRef}, nil
		}
		if pv, ok := r.PathVar(v.Symbol); ok {
			// Every path value this package ever binds (see expand.go) is a
			// *PathVal; Row.PathVar's `any` shape exists only because it
			// predates that task, per its own doc comment.
			return OutVal{Kind: OutPath, Path: pv.(*PathVal)}, nil
		}
		if item.Optional {
			// An OPTIONAL MATCH symbol this row did not match: a null
			// column. Falling through would reach EvalValue, which reports
			// an unbound variable as an unsupported expression and would
			// decline the whole query on the first null-padded row.
			//
			// ScalarAbsent, not a present JSON null: the column has no
			// value at all, which is what PostgreSQL returns here (verified
			// against the live oracle -- a plain nil).
			return OutVal{Kind: OutScalar, Scalar: nil, ScalarAbsent: true}, nil
		}
	}

	val, ok, err := EvalValue(env, r, item.Expr)
	if err != nil {
		return OutVal{}, err
	}
	if !ok {
		// Absent, not a present JSON null -- see OutVal.ScalarAbsent's doc.
		return OutVal{Kind: OutScalar, Scalar: nil, ScalarAbsent: true}, nil
	}
	return OutVal{Kind: OutScalar, Scalar: val}, nil
}

// patternLinearChain reports the sequence of node symbols a component's steps
// trace through the pattern AS WRITTEN, for a component that is a simple path
// once each step is allowed its own orientation -- and false for anything
// else.
//
// isStrictLinearChain answers a narrower question: it requires every step to
// be traversed left to right, because buildStep normalizes an inbound arrow
// by swapping FromSym/ToSym so a recorded Step always points the way the
// executor walks it. That makes a converging pattern
//
//	MATCH p = (a:User)-[:MemberOf]->(g:Group)<-[:MemberOf]-(b:User)
//
// fail the test -- both its steps end at `g` -- even though it is, as
// written, the plain three-node path a-g-b. The rows come out correctly
// either way (the tree walk in runComponentTreeFrom has no trouble with it);
// what used to be impossible was naming it, so the shipped shape above was
// declined to PostgreSQL purely for the `p =`.
//
// Restricted to FIXED-length steps. A variable-length step contributes a
// whole trail rather than one edge, and splicing a trail into a chain
// depends on knowing which end it was grown from -- the reasoning
// assembleChainPathVal's own doc sets out, which this function deliberately
// does not try to generalize.
func patternLinearChain(part *Part, stepIdxs []int) ([]string, bool) {
	if len(stepIdxs) < 2 {
		return nil, false
	}
	for _, idx := range stepIdxs {
		st := &part.Chains[idx]
		if st.Range != nil || st.Shortest != ShortestNone || st.FromSym == st.ToSym {
			return nil, false
		}
	}

	// The first step's own starting symbol is whichever of its endpoints the
	// SECOND step does not also touch.
	first, second := &part.Chains[stepIdxs[0]], &part.Chains[stepIdxs[1]]
	touches := func(st *Step, sym string) bool { return st.FromSym == sym || st.ToSym == sym }
	var start string
	switch {
	case !touches(second, first.FromSym):
		start = first.FromSym
	case !touches(second, first.ToSym):
		start = first.ToSym
	default:
		// Both endpoints shared: a two-step cycle, not a path.
		return nil, false
	}

	seq := make([]string, 0, len(stepIdxs)+1)
	seq = append(seq, start)
	seen := map[string]bool{start: true}
	cur := start
	for _, idx := range stepIdxs {
		st := &part.Chains[idx]
		var next string
		switch cur {
		case st.FromSym:
			next = st.ToSym
		case st.ToSym:
			next = st.FromSym
		default:
			// This step does not continue from where the last one ended, so
			// the component branches rather than forming a single path.
			return nil, false
		}
		if seen[next] {
			return nil, false
		}
		seen[next] = true
		seq = append(seq, next)
		cur = next
	}
	return seq, true
}

// bindPatternPathVal binds each row's named path for a component
// patternLinearChain accepted: the nodes in pattern order, and the edge each
// step contributed, in the order the pattern writes them.
//
// Orientation is already accounted for by seq -- seq[i] and seq[i+1] are
// step i's endpoints in WRITTEN order, whichever way the executor happened to
// traverse it -- so the path reads the way the query wrote it, which is the
// order PostgreSQL returns too.
func bindPatternPathVal(meter *workMeter, rows []*Row, part *Part, stepIdxs []int, seq []string, pathSym string) error {
	return meter.editRows(rows, pathAssemblyUnits(stepIdxs), func(r *Row) error {
		pv := &PathVal{Nodes: make([]snapshot.NodeID, 0, len(seq)), Edges: make([]EdgeRef, 0, len(stepIdxs))}
		for _, sym := range seq {
			id, ok := r.Node(sym)
			if !ok {
				return fmt.Errorf("interpret: bindPatternPathVal: symbol %q not bound", sym)
			}
			pv.Nodes = append(pv.Nodes, id)
		}
		for _, idx := range stepIdxs {
			edgeKey := part.Chains[idx].EdgeSym
			if edgeKey == "" {
				edgeKey = pathStepArcKey(idx)
			}
			edge, ok := r.Edge(edgeKey)
			if !ok {
				return fmt.Errorf("interpret: bindPatternPathVal: step %d edge %q not bound", idx, edgeKey)
			}
			pv.Edges = append(pv.Edges, edge)
		}
		r.SetPathVar(pathSym, pv)
		return nil
	})
}

// treeRowEstimate bounds how many rows a component anchored at `anchor` will
// produce, for the shape where every step is incident to the anchor -- a
// converging or diverging fan, whose row count is the PRODUCT of the anchor
// node's degrees rather than a sum. Returns false when the shape is not that,
// and no estimate is attempted.
//
// This exists because such a fan can be astronomically larger than the graph.
// BloodHound's shipped two-hop shape
//
//	MATCH p = (a:User)-[:MemberOf]->(g:Group)<-[:MemberOf]-(b:User)
//	WHERE g.objectid ENDS WITH '-513'
//
// anchors on Domain Users, which every account in the domain belongs to: two
// hundred thousand members on the benchmark graph, and therefore forty
// billion paths. No budget serves that, and the engine's answer is to decline
// -- but it should decline having spent nothing, not after expanding its way
// to the same conclusion. Measured, the difference was a 705ms query against
// a 105ms one, all of it spent discovering what the degrees said up front.
//
// Degrees come from the base CSR (DegreeHint), which ignores relationship
// kind and any overlay. Ignoring the kind only ever makes the fan look
// larger. Ignoring the overlay can make it look smaller: edges the delta
// added are not counted, and a node it added has degree 0. So a component
// this clears is not proved small, and one it misjudges is expanded until the
// row budget itself declines it, at the cost this check exists to avoid.
func treeRowEstimate(env *Env, meter *workMeter, part *Part, stepIdxs []int, anchor string, rows []*Row) (int64, bool, error) {
	for _, idx := range stepIdxs {
		st := &part.Chains[idx]
		if st.FromSym != anchor && st.ToSym != anchor {
			return 0, false, nil
		}
	}
	var total int64
	for _, r := range rows {
		if err := meter.pass(int64(len(stepIdxs)) / 8); err != nil {
			return 0, false, err
		}
		id, ok := r.Node(anchor)
		if !ok {
			return 0, false, nil
		}
		product := int64(1)
		for _, idx := range stepIdxs {
			st := &part.Chains[idx]
			// Walking away from the anchor along this step uses the side the
			// anchor sits on: an edge INTO the anchor is followed backward.
			d := int64(env.Snap.DegreeHint(id, st.FromSym == anchor))
			if d == 0 {
				product = 0
				break
			}
			product *= d
			if product > math.MaxInt32 {
				return math.MaxInt32, true, nil
			}
		}
		total += product
		if total > math.MaxInt32 {
			return math.MaxInt32, true, nil
		}
	}
	return total, true, nil
}
