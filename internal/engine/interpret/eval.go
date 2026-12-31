// SPDX-License-Identifier: Apache-2.0

// eval.go implements the expression evaluator itself,
// walking the dawgs Cypher AST (github.com/specterops/dawgs@v0.8.0
// cypher/models/cypher) directly against one snapshot.View and one bound
// Row, and routing every comparison through value.go's own primitives
// (Tri, StringEq/StringNeq/ScalarEq/PropEq, StringPredicate, In, OrderCompare,
// IsNull/IsNotNull) rather than re-deriving pg's semantics here.
//
// Two entry points are exported: EvalPredicate for boolean (WHERE-clause)
// context, returning a Tri, and EvalValue for scalar/projection context,
// returning a (value, present, error) triple in the same post-JSON value
// model value.go's own package doc comment describes (nil | string | float64 | bool |
// []any | map[string]any, with a separate present/ok flag distinguishing
// absence from a stored JSON null).

package interpret

import (
	"context"
	"errors"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// ErrUnsupported is returned for an AST shape this evaluator does not
// recognize -- a construct the planner/gate is expected to
// have already rejected before a query ever reaches interpretation. It is
// exported so callers can distinguish "genuinely can't do this locally"
// (this, or ErrCollation) from an outright bug, but reaching it in
// production is a gate bug, not an expected runtime outcome: this package
// never panics on an unrecognized node, it returns ErrUnsupported instead.
var ErrUnsupported = errors.New("interpret: unsupported expression")

// EdgeRef identifies one directed edge instance bound to a Row. Exactly one
// of its two fields is ever meaningful for a given EdgeRef, decided by
// whichever mode the producing Env.Snap was in at the moment the EdgeRef was
// built (a single query execution runs against one Env.Snap throughout, so
// this never varies mid-row):
//
//   - Fwd is a forward-CSR slot: Snap.OutTargets[Fwd]/Snap.OutKinds[Fwd]/
//     Snap.OutEdgeIDs[Fwd] all describe the same edge. Meaningful whenever
//     Env.Snap.Overlay() was false. A reverse-CSR-discovered edge (e.g.
//     found while walking In(n)) is expected to have already been
//     translated to its forward index via Snap.InEdgeIdx by whatever
//     produced the Row -- this package always reads a !Overlay() edge
//     through the forward arrays.
//   - EdgeID is the edge's own database id, used whenever Env.Snap.Overlay()
//     was true: a delta-added or delta-upserted edge has no forward-CSR
//     slot to name at all (snapshot.View.EdgeByID's own doc), so the
//     adjacency walk that discovers it (exec.go's adjacency,
//     expand.go's convertPath) carries the id snapshot.View.OutEdges/
//     InEdges already yielded, rather than recomputing a slot that may not
//     exist.
//
// DatabaseID and Kind below resolve either representation transparently,
// given the same Env.Snap the EdgeRef was produced against; every other
// reader of an EdgeRef in this package and in package engine (serve_cypher.go)
// goes through one of them (or repeats the same Overlay()-guarded pair
// inline, for the one case -- evalIdentityEquality's edge-equality branch --
// where the original field comparison needed to survive unchanged for
// !Overlay() rather than route through a shared helper).
type EdgeRef struct {
	Fwd    uint64
	EdgeID uint64
}

// DatabaseID returns e's database edge id, resolved against snap -- see
// EdgeRef's own doc for which field that means reading.
func (e EdgeRef) DatabaseID(snap *snapshot.View) uint64 {
	if snap.Overlay() {
		return e.EdgeID
	}
	return snap.Base().OutEdgeIDs[e.Fwd]
}

// Kind returns e's edge kind, resolved against snap the same overlay-aware
// way DatabaseID does. Under Overlay(), this resolves through
// snap.EdgeStateByID(e.EdgeID) -- always a hit for an EdgeRef this package
// itself produced (e was minted from a live OutEdges/InEdges yield against
// this exact snap, so the edge is by construction still live and
// resolvable); the zero KindID a miss would otherwise return is left
// unguarded here for the same reason convertPath's own doc gives for not
// defending against a case that cannot arise from this package's own
// production.
func (e EdgeRef) Kind(snap *snapshot.View) snapshot.KindID {
	if snap.Overlay() {
		_, _, kind, _ := snap.EdgeStateByID(e.EdgeID)
		return kind
	}
	return snap.Base().OutKinds[e.Fwd]
}

// Row binds one MATCH solution's pattern variables to concrete snapshot
// values: dense node ids, edge references, path values (a seam left open
// deliberately -- nothing materialized paths when this was written, so
// PathVar's value type is just `any`), and plain scalars (e.g. bound by a
// future UNWIND/WITH implementation, or by a caller pre-seeding a computed
// value). All four namespaces are separate maps rather than one
// `map[string]any`, matching how a Cypher planner would keep them: which
// namespace a symbol lives in is a property of the query's pattern, not
// something this package needs to infer from the stored value's shape.
type Row struct {
	// The four binding namespaces are association SLICES, not maps, for the
	// reason usedEdges below already gives for itself: a row binds the
	// symbols of one pattern, which is a handful, and at that size a linear
	// scan over contiguous memory beats hashing. The difference that made
	// this worth changing is allocation, not lookup -- a lazily-created map
	// costs a header plus its first bucket, so a freshly bound one-symbol
	// row cost three allocations where it now costs one.
	//
	// That cost is paid per CANDIDATE, not per result: scanAnchorVisit binds
	// a row for every node a candidate source yields, and a wide anchor
	// feeding a selective step discards nearly all of them. Measured on the
	// benchmark graph's "All Global Administrators" shape -- 84k AZBase
	// nodes seeding a step whose edge kind has exactly ONE edge in the whole
	// graph -- Row construction was 76% of the query's allocations.
	//
	// Set overwrites in place when the symbol is already bound, so these
	// carry the same one-value-per-symbol semantics a map did. Iteration
	// order is now insertion order rather than random; nothing depends on
	// it (cloneRow and mergeRowInto are this package's only iterators, and
	// both build a complete copy).
	nodes   []nodeBinding
	edges   []edgeBinding
	paths   []anyBinding
	scalars []anyBinding

	// usedEdges records the forward-CSR index of every edge any Step has
	// bound while constructing this row, regardless of whether that Step
	// named it (SetEdge above is keyed by symbol, purely for RETURN/WHERE
	// value lookup, and is never populated for an anonymous relationship
	// pattern at all) -- markEdgeUsed/edgeUsed below serve a different,
	// narrower purpose: exec.go's expandStep and verifyClosingStep consult
	// this to enforce dawgs' relationship-uniqueness rule (no two Steps of
	// one Step.EdgeScope may resolve to the identical relationship), which a
	// later Step reaching an edge an earlier one already took would
	// otherwise silently violate (see verifyClosingStep's own doc for the
	// closing-Step case). A plain slice, not a map: only fixed
	// Steps record here, one edge each, and the ranges dawgs v0.x unrolls
	// into fixed steps, at most two each (markStepTrailEdge), so the slice is
	// about as short as the pattern, and a linear scan in edgeUsed costs less
	// than a map's hashing overhead would, and a plain append in markEdgeUsed
	// needs no lazy-allocate-on-first-use dance the way the map-valued fields
	// above do.
	usedEdges []patternEdge

	// trailEdges records the same overlay-aware edge identities as usedEdges
	// (see candidateIdentity), but for edges consumed by a variable-length
	// step's own emitted trail rather than by a fixed step. The two sets are
	// deliberately separate because dawgs' cross-step relationship-uniqueness
	// constraints are asymmetric (pinned from dawgs@v0.8.0
	// translate/traversal.go's previousRelationshipUniquenessConstraint /
	// expansionPreviousRelationshipUniquenessConstraint, and verified against
	// its generated SQL): a fixed step may reuse neither another fixed step's
	// edge (`e1.id != e0.id`) nor any edge inside a variable-length step's
	// trail (`e1.id != all (path)`), and a trail may not reuse a fixed step's
	// edge (`e0 != all (path)` emitted from the fixed step's side in both
	// orders) -- but two variable-length steps' trails MAY share an edge (the
	// constraint builders skip a preceding expansion entirely). So fixed-step
	// expansion checks BOTH sets, while the trail DFS checks only usedEdges
	// and records into trailEdges. That is dialect.Legacy. dawgs v1.0 also
	// keeps two trails apart (`not s3.path && s0.ep0`), so under dialect.V1
	// the trail DFS checks trailEdges too (expandVarLengthTrailsForSeed);
	// the sets stay separate for Legacy's sake. A range dawgs v0.x unrolls
	// into fixed steps (Step.UnrolledRange) follows the fixed step's side of
	// the rule: its walk checks both sets and records into usedEdges.
	trailEdges []patternEdge
}

// patternEdge is one edge a row's Step consumed, tagged with that Step's
// Step.EdgeScope: relationship uniqueness holds only among the Steps of one
// scope (one pattern part under dialect.Legacy, one MATCH clause under
// dialect.V1), so an edge counts as used only for that scope's later Steps.
type patternEdge struct {
	scope    int
	identity uint64
}

// nodeBinding, edgeBinding and anyBinding are one symbol's entry in a Row's
// corresponding namespace -- see Row's own doc for why these are slices.
type nodeBinding struct {
	sym string
	id  snapshot.NodeID
}

type edgeBinding struct {
	sym string
	ref EdgeRef
}

type anyBinding struct {
	sym string
	val any
}

// NewRow returns an empty Row ready for SetNode/SetEdge/SetPathVar/
// SetScalar.
func NewRow() *Row {
	return &Row{}
}

// SetNode binds sym to a node's dense NodeID, replacing any previous
// binding for sym.
func (r *Row) SetNode(sym string, id snapshot.NodeID) {
	for i := range r.nodes {
		if r.nodes[i].sym == sym {
			r.nodes[i].id = id
			return
		}
	}
	r.nodes = append(r.nodes, nodeBinding{sym: sym, id: id})
}

// Node returns the dense NodeID bound to sym, and whether sym is bound as a
// node variable at all.
func (r *Row) Node(sym string) (snapshot.NodeID, bool) {
	for i := range r.nodes {
		if r.nodes[i].sym == sym {
			return r.nodes[i].id, true
		}
	}
	return 0, false
}

// SetEdge binds sym to an edge reference, replacing any previous binding
// for sym.
func (r *Row) SetEdge(sym string, ref EdgeRef) {
	for i := range r.edges {
		if r.edges[i].sym == sym {
			r.edges[i].ref = ref
			return
		}
	}
	r.edges = append(r.edges, edgeBinding{sym: sym, ref: ref})
}

// Edge returns the EdgeRef bound to sym, and whether sym is bound as an edge
// variable at all.
func (r *Row) Edge(sym string) (EdgeRef, bool) {
	for i := range r.edges {
		if r.edges[i].sym == sym {
			return r.edges[i].ref, true
		}
	}
	return EdgeRef{}, false
}

// SetPathVar binds sym to a path value, replacing any previous binding for
// sym. Nothing produced a path value when this was written, so v's shape is
// not defined by anything other than the caller; this exists purely so
// Row's namespace shape already carries the path slot, ahead of the code
// that populates it.
func (r *Row) SetPathVar(sym string, v any) {
	r.paths = setAnyBinding(r.paths, sym, v)
}

// PathVar returns the path value bound to sym, and whether sym is bound as a
// path variable at all.
func (r *Row) PathVar(sym string) (any, bool) {
	return getAnyBinding(r.paths, sym)
}

// SetScalar binds sym to a plain computed/bound value (e.g. an UNWIND
// element), in the same post-JSON value model as everything else in this
// package, replacing any previous binding for sym.
func (r *Row) SetScalar(sym string, v any) {
	r.scalars = setAnyBinding(r.scalars, sym, v)
}

// Scalar returns the scalar value bound to sym, and whether sym is bound as
// a scalar variable at all.
func (r *Row) Scalar(sym string) (any, bool) {
	return getAnyBinding(r.scalars, sym)
}

// setAnyBinding and getAnyBinding are the paths/scalars namespaces' shared
// bodies -- both are []anyBinding, so the scan is written once.
func setAnyBinding(bs []anyBinding, sym string, v any) []anyBinding {
	for i := range bs {
		if bs[i].sym == sym {
			bs[i].val = v
			return bs
		}
	}
	return append(bs, anyBinding{sym: sym, val: v})
}

func getAnyBinding(bs []anyBinding, sym string) (any, bool) {
	for i := range bs {
		if bs[i].sym == sym {
			return bs[i].val, true
		}
	}
	return nil, false
}

// markEdgeUsed records fwd (a forward-CSR index) as consumed by some Step
// while constructing this row -- see usedEdges' own doc for why this exists
// separately from SetEdge. Marking the same fwd more than once is harmless
// (edgeUsed only ever needs a yes/no answer, never a count).
func (r *Row) markEdgeUsed(scope int, fwd uint64) {
	r.usedEdges = append(r.usedEdges, patternEdge{scope, fwd})
}

// edgeUsed reports whether fwd was already recorded via markEdgeUsed, by a
// Step of the same Step.EdgeScope, on this row or on whichever row it was
// cloned/merged from (cloneRow/mergeRowInto carry usedEdges forward like
// every other Row field). An edge another scope consumed does not count:
// under dialect.Legacy dawgs emits `e1.id != e0.id` only between the Steps
// of one pattern, so `MATCH (a)-[:E]->(g), (b)-[:E]->(g)` -- two patterns,
// two scopes -- pairs every edge with itself too; under dialect.V1 the two
// patterns share their MATCH clause's scope and it does not.
func (r *Row) edgeUsed(scope int, fwd uint64) bool {
	for _, used := range r.usedEdges {
		if used.scope == scope && used.identity == fwd {
			return true
		}
	}
	return false
}

// markTrailEdge records identity (the same overlay-aware value
// candidateIdentity produces) as consumed by a variable-length step's trail
// on this row -- see trailEdges' own doc for why this is a separate set from
// usedEdges. Like markEdgeUsed, re-marking the same identity is harmless.
func (r *Row) markTrailEdge(scope int, identity uint64) {
	r.trailEdges = append(r.trailEdges, patternEdge{scope, identity})
}

// markStepTrailEdge records an edge of step's own trail in the set step's
// edges belong to: usedEdges for a range dawgs unrolls into fixed steps
// (Step.UnrolledRange), at most two edges, and trailEdges for any other.
func (r *Row) markStepTrailEdge(step *Step, identity uint64) {
	if step.UnrolledRange {
		r.markEdgeUsed(step.EdgeScope, identity)
		return
	}
	r.markTrailEdge(step.EdgeScope, identity)
}

// trailEdgeUsed reports whether identity was recorded via markTrailEdge on
// this row or on whichever row it was cloned/merged from. A linear scan, as
// in edgeUsed. Under dawgs v0.x a trail is at most 15 hops unless the query
// writes a longer bound; under v1.0 it can be longer, and the walk that built
// it charged for its length (expand.go's trailWalk), which bounds how many
// such rows there are. Under dialect.V1 each caller also pays for its scans:
// a trail walk in its candidate charge, a fixed step through
// chargeFixedStepTrailScan.
func (r *Row) trailEdgeUsed(scope int, identity uint64) bool {
	for _, used := range r.trailEdges {
		if used.scope == scope && used.identity == identity {
			return true
		}
	}
	return false
}

// Env carries the state one query's evaluation needs beyond the AST and the
// current Row: the snapshot to read node/edge/property data from, and Now --
// fixed once per query so every datetime().epochseconds/epochmillis call
// within the same query (across every row it evaluates) sees the same
// instant, exactly like a single pg statement's now().
//
// Env also owns a small regex compilation cache (regexCache, guarded by
// regexMu), populated lazily by evalRegexPredicate. See that function's doc
// comment for why this exists: without it, a `=~` predicate evaluated over
// many rows (the normal case -- one Env is constructed once per query and
// then handed to EvalPredicate/EvalValue once per candidate row) would
// recompile the same regexp.Regexp from source text on every single row.
// Both fields are safe to leave at their zero value; a nil map is treated as
// empty and lazily allocated on first use.
//
// AllShortestPerPair selects how allShortestPaths() resolves a query with
// more than one root/terminal pair: false (the default) returns only the
// paths of the query's overall shortest length, true returns every pair's
// shortest paths at that pair's own length. dawgs' pg driver does the latter
// only when its translation resolves pairs through a pair filter, so a
// caller serving on PostgreSQL's behalf must set it from that translation
// (engine.translateGate).
//
// Dialect is the dawgs dialect whose answers the query must reproduce, the
// one it was planned under. Execute refuses to run under dialect.Unknown
// (ErrUnknownDialect).
type Env struct {
	Snap    *snapshot.View
	Now     time.Time
	Dialect dialect.Dialect

	// CaseMapping is the database ctype's verdict on toLower()/toUpper()
	// and `(?i)` (see CaseMapping). The zero value computes nothing
	// case-mapped.
	CaseMapping CaseMapping

	AllShortestPerPair bool

	// Ctx, when set, is the context of the request the query serves: Execute
	// refuses to start once it is done, and a query already running stops at
	// its next work-budget check after it is cancelled, returning its error
	// (context.Canceled, context.DeadlineExceeded). nil means no context.
	Ctx context.Context

	// meter is the running Execute's work meter, for evaluator work that
	// walks adjacency: a pattern predicate's edge scan under dialect.V1
	// (hasKindedNeighbor, hasAdjacentEdge). nil outside Execute, which
	// charges nothing.
	meter *workMeter

	regexMu    sync.Mutex
	regexCache map[string]*RegexMatcher
	likeCache  map[string]*regexp.Regexp // compiledLike, under regexMu

	// litMu guards litCache, the decoded form of each string literal the
	// query mentions -- see literalValue.
	litMu    sync.Mutex
	litCache map[*cypher.Literal]any
}

// literalValue is evalLiteralValue memoized per Env, which is per query.
//
// The frontend hands string literals over in SOURCE form -- quotes intact,
// escapes un-decoded -- so reading one means decoding it, and decoding it
// means allocating a string. Predicates are evaluated once per ROW, and the
// literal on the right-hand side never changes between them: `MATCH (u:User)
// WHERE u.name CONTAINS 'ADMIN'` decoded 'ADMIN' once per user in the graph,
// which profiling put at a tenth of that query's whole cost.
//
// Keyed by the literal node's identity rather than its text, so two different
// literals that happen to share a spelling stay separate and no hashing of
// the token is needed.
func (e *Env) literalValue(lit *cypher.Literal) (any, bool, error) {
	if lit == nil {
		return nil, false, ErrUnsupported
	}
	e.litMu.Lock()
	if v, ok := e.litCache[lit]; ok {
		e.litMu.Unlock()
		return v, true, nil
	}
	e.litMu.Unlock()

	v, ok, err := evalLiteralValue(lit)
	if err != nil || !ok {
		return v, ok, err
	}
	e.litMu.Lock()
	if e.litCache == nil {
		e.litCache = make(map[*cypher.Literal]any)
	}
	e.litCache[lit] = v
	e.litMu.Unlock()
	return v, true, nil
}

// compiledRegex returns a compiled, cached *regexp.Regexp for pattern,
// compiling and caching it on first use. See Env's doc comment for why this
// cache exists instead of compiling on every call the way value.go's own
// matchString (used for the STARTS WITH/ENDS WITH/CONTAINS operators, which
// have no compilation cost to amortize) deliberately still does.
func (e *Env) compiledRegex(pattern string) (*RegexMatcher, error) {
	e.regexMu.Lock()
	defer e.regexMu.Unlock()

	if re, ok := e.regexCache[pattern]; ok {
		return re, nil
	}
	re, err := NewRegexMatcher(pattern)
	if err != nil {
		return nil, err
	}
	if e.regexCache == nil {
		e.regexCache = make(map[string]*RegexMatcher)
	}
	e.regexCache[pattern] = re
	return re, nil
}

// compiledLike returns the matcher for a PostgreSQL LIKE pattern, compiled
// once per query (see compiledRegex), or ErrLikePattern.
func (e *Env) compiledLike(pattern string) (*regexp.Regexp, error) {
	e.regexMu.Lock()
	defer e.regexMu.Unlock()

	if re, ok := e.likeCache[pattern]; ok {
		return re, nil
	}
	lp, err := parseLikePattern(pattern)
	if err != nil {
		return nil, err
	}
	re := lp.regexp()
	if e.likeCache == nil {
		e.likeCache = make(map[string]*regexp.Regexp)
	}
	e.likeCache[pattern] = re
	return re, nil
}

// --- EvalPredicate: boolean (WHERE-clause) context --------------------------

// EvalPredicate evaluates expr against row under env, returning Cypher's
// three-valued boolean result. Every AST shape this
// package documents itself as consuming is handled explicitly; anything else returns
// ErrUnsupported rather than panicking (see that sentinel's doc comment).
func EvalPredicate(env *Env, row *Row, expr cypher.Expression) (Tri, error) {
	switch typed := expr.(type) {
	case nil:
		return TriNull, nil

	case *cypher.Parenthetical:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return EvalPredicate(env, row, typed.Expression)

	case *cypher.Negation:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalNegation(env, row, typed.Expression)

	case *cypher.Conjunction:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalConjunction(env, row, typed.GetAll())

	case *cypher.Disjunction:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalDisjunction(env, row, typed.GetAll())

	case *cypher.ExclusiveDisjunction:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalExclusiveDisjunction(env, row, typed.GetAll())

	case *cypher.Comparison:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalComparison(env, row, typed)

	case *cypher.KindMatcher:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalKindMatcher(env, row, typed)

	case *cypher.PatternPredicate:
		if typed == nil {
			return TriNull, ErrUnsupported
		}
		return evalPatternPredicate(env, row, typed)

	default:
		// Anything else (a bare PropertyLookup, Variable, FunctionInvocation,
		// or Literal used directly as a WHERE conjunct, e.g. `WHERE n.flag`)
		// falls through to plain value truthiness: evaluate it as a value and
		// cast to boolean under pg's `(->>)::bool` rules -- see
		// evalValueTruthiness.
		return evalValueTruthiness(env, row, expr)
	}
}

// evalValueTruthiness implements the "bare property/expression as a WHERE
// conjunct" case: pg runs `(properties ->> 'flag')::bool`, which is NULL for
// an absent (or present-JSON-null) property, the property's own value for a
// present JSON boolean, and a genuine runtime cast error -- reproduced here
// as ErrRuntimeCast -- for any other present value (a number, string, array,
// or object never parses as a pg boolean).
func evalValueTruthiness(env *Env, row *Row, expr cypher.Expression) (Tri, error) {
	val, ok, err := EvalValue(env, row, expr)
	if err != nil {
		return TriNull, err
	}
	if !ok || val == nil {
		return TriNull, nil
	}
	b, isBool := val.(bool)
	if !isBool {
		return TriNull, ErrRuntimeCast
	}
	return boolToTri(b), nil
}

// evalConjunction folds AND over exprs starting from TriTrue (AND's
// identity), so an empty conjunction -- never produced by a real WHERE
// clause, but harmless to define -- is vacuously true.
func evalConjunction(env *Env, row *Row, exprs []cypher.Expression) (Tri, error) {
	result := TriTrue
	for _, e := range exprs {
		t, err := EvalPredicate(env, row, e)
		if err != nil {
			return TriNull, err
		}
		result = result.And(t)
	}
	return result, nil
}

// evalDisjunction folds OR over exprs starting from TriFalse (OR's
// identity).
func evalDisjunction(env *Env, row *Row, exprs []cypher.Expression) (Tri, error) {
	result := TriFalse
	for _, e := range exprs {
		t, err := EvalPredicate(env, row, e)
		if err != nil {
			return TriNull, err
		}
		result = result.Or(t)
	}
	return result, nil
}

// evalExclusiveDisjunction folds Cypher's XOR left-associatively:
// ((a XOR b) XOR c) XOR ..., matching Tri.Xor's own NULL-propagation (any
// NULL operand anywhere in the chain makes the whole fold sticky-NULL from
// that point on, which is what "XOR is a boolean (not SQL-total) operator"
// requires).
func evalExclusiveDisjunction(env *Env, row *Row, exprs []cypher.Expression) (Tri, error) {
	if len(exprs) == 0 {
		return TriFalse, nil
	}
	result, err := EvalPredicate(env, row, exprs[0])
	if err != nil {
		return TriNull, err
	}
	for _, e := range exprs[1:] {
		t, err := EvalPredicate(env, row, e)
		if err != nil {
			return TriNull, err
		}
		result = result.Xor(t)
	}
	return result, nil
}

// evalNegation implements NOT. Its one special case is
// evalLegacyNegatedStringPredicate's; every other predicate shape negates the
// ordinary way: evaluate positively, then Tri.Not().
func evalNegation(env *Env, row *Row, expr cypher.Expression) (Tri, error) {
	if t, handled, err := evalLegacyNegatedStringPredicate(env, row, expr); handled {
		return t, err
	}
	t, err := EvalPredicate(env, row, expr)
	if err != nil {
		return TriNull, err
	}
	return t.Not(), nil
}

// evalLegacyNegatedStringPredicate is NOT's special case, shared by
// evalNegation and pipeline.go's evalNegationWithMembership so the two cannot
// drift apart. Under dialect.Legacy, dawgs v0.x rewrites a negated STARTS
// WITH/ENDS WITH/CONTAINS by coalescing the operand with the empty string, and
// only for a PLAIN property operand (rewriteNegatedStringPredicateExpression
// coalesces bare property lookups and nothing else), and never a regex: `NOT
// n.v =~ 'a'`, `NOT toLower(n.v) STARTS WITH 'a'` and `NOT (n.v) STARTS WITH
// 'a'` stay plain NOT, NULL over a missing or null value. For the rewritten
// shape `NOT x STARTS WITH y` is not `Tri.Not(x STARTS WITH y)` -- negating a
// NULL result would still be NULL, but the coalesce makes a missing/NULL value
// satisfy the negation (value.go's StringPredicate doc) -- so it is evaluated
// with StringPredicate's own negated=true branch. dawgs v1.0 rewrites none of
// them (stringPredicateV1). handled is false for every other expression, which
// the caller negates the ordinary way.
func evalLegacyNegatedStringPredicate(env *Env, row *Row, expr cypher.Expression) (t Tri, handled bool, err error) {
	if env.Dialect == dialect.V1 {
		return TriNull, false, nil
	}
	cmp, isCmp := unwrapParens(expr).(*cypher.Comparison)
	if !isCmp || cmp == nil || len(cmp.Partials) != 1 {
		return TriNull, false, nil
	}
	partial := cmp.Partials[0]
	if partial == nil || !isPlainPropertyLookup(cmp.Left) {
		return TriNull, false, nil
	}
	switch partial.Operator {
	case cypher.OperatorStartsWith, cypher.OperatorEndsWith, cypher.OperatorContains:
		t, err := evalStringPredicate(env, row, cmp.Left, partial.Operator, partial.Right, true)
		return t, true, err
	}
	return TriNull, false, nil
}

// unwrapParens peels away every layer of *cypher.Parenthetical wrapping
// expr, returning the first non-Parenthetical expression found (or expr
// itself, unchanged, if it's nil or already bare). Mirrors
// recognize/cypher.go's classifyConjunct.
func unwrapParens(expr cypher.Expression) cypher.Expression {
	for {
		paren, isParen := expr.(*cypher.Parenthetical)
		if !isParen || paren == nil {
			return expr
		}
		expr = paren.Expression
	}
}

// evalComparison evaluates a (possibly chained) Comparison: `a op1 b op2 c`
// desugars to `(a op1 b) AND (b op2 c)`, matching openCypher's chained
// comparison semantics. The overwhelmingly common case is a single Partial,
// for which this is exactly evalPartialComparison(cmp.Left, ...).
func evalComparison(env *Env, row *Row, cmp *cypher.Comparison) (Tri, error) {
	if len(cmp.Partials) == 0 {
		return TriNull, ErrUnsupported
	}

	result := TriTrue
	left := cmp.Left
	for _, partial := range cmp.Partials {
		if partial == nil {
			return TriNull, ErrUnsupported
		}
		t, err := evalPartialComparison(env, row, left, partial.Operator, partial.Right)
		if err != nil {
			return TriNull, err
		}
		result = result.And(t)
		left = partial.Right
	}
	return result, nil
}

// evalPartialComparison dispatches one `left op right` step to the value.go
// primitive its operator calls for, per this package's pinned routing table.
func evalPartialComparison(env *Env, row *Row, leftExpr cypher.Expression, op cypher.Operator, rightExpr cypher.Expression) (Tri, error) {
	switch op {
	case cypher.OperatorEquals, cypher.OperatorNotEquals:
		return evalEquality(env, row, leftExpr, op, rightExpr)

	case cypher.OperatorLessThan, cypher.OperatorLessThanOrEqualTo, cypher.OperatorGreaterThan, cypher.OperatorGreaterThanOrEqualTo:
		return evalOrder(env, row, leftExpr, op, rightExpr)

	case cypher.OperatorStartsWith, cypher.OperatorEndsWith, cypher.OperatorContains:
		return evalStringPredicate(env, row, leftExpr, op, rightExpr, false)

	case cypher.OperatorRegexMatch:
		return evalRegexComparison(env, row, leftExpr, rightExpr)

	case cypher.OperatorIn:
		return evalIn(env, row, leftExpr, rightExpr)

	case cypher.OperatorIs:
		val, ok, err := EvalValue(env, row, leftExpr)
		if err != nil {
			return TriNull, err
		}
		return IsNull(val, ok), nil

	case cypher.OperatorIsNot:
		val, ok, err := EvalValue(env, row, leftExpr)
		if err != nil {
			return TriNull, err
		}
		return IsNotNull(val, ok), nil

	default:
		return TriNull, ErrUnsupported
	}
}

// asLiteral reports whether expr (after unwrapping any Parentheticals) is a
// *cypher.Literal, per DAWGS' pgsql translator: whether a comparison's
// operand is syntactically a literal (vs. a property lookup or any other
// expression) is exactly what decides which equality primitive
// applies (StringEq/StringNeq for a string-literal counterpart, ScalarEq for
// any other literal, PropEq when neither side is a literal) -- not the
// runtime type of what it evaluates to.
func asLiteral(expr cypher.Expression) (*cypher.Literal, bool) {
	lit, ok := unwrapParens(expr).(*cypher.Literal)
	return lit, ok
}

// evalEquality implements `=`/`<>` per that same routing table:
// literal-vs-anything routes through evalLiteralComparison (which further
// splits on the literal's own type), a bare `<node var> op <node var>` (or
// the analogous edge-variable shape) routes through evalIdentityEquality
// (see its own doc comment for why), and anything else (property vs
// property, or either/both sides a computed function/arithmetic result)
// routes through PropEq, which NULLs on either side's absence and otherwise
// does raw structural equality -- correct for two computed values just as
// much as for two raw property lookups, since a computed value is never
// "absent" in the JSONB-column sense PropEq's ok flags exist for.
func evalEquality(env *Env, row *Row, leftExpr cypher.Expression, op cypher.Operator, rightExpr cypher.Expression) (Tri, error) {
	if rightLit, ok := asLiteral(rightExpr); ok {
		return evalLiteralComparison(env, row, leftExpr, op, rightLit)
	}
	if leftLit, ok := asLiteral(leftExpr); ok {
		return evalLiteralComparison(env, row, rightExpr, op, leftLit)
	}

	if t, ok := evalIdentityEquality(env, row, leftExpr, rightExpr); ok {
		if op == cypher.OperatorNotEquals {
			t = t.Not()
		}
		return t, nil
	}

	// A plain property against a typed list literal or a text
	// concatenation: dawgs compares the property's text there, not its
	// jsonb value (plan.go's equalityShapeServed).
	propExpr, otherExpr := leftExpr, rightExpr
	if !isPlainPropertyLookup(propExpr) {
		propExpr, otherExpr = rightExpr, leftExpr
	}
	if isPlainPropertyLookup(propExpr) {
		if kind, typed := literalListCastKind(otherExpr); typed {
			t, err := evalListLiteralEquality(env, row, propExpr, otherExpr, kind)
			if err != nil {
				return TriNull, err
			}
			if op == cypher.OperatorNotEquals {
				t = t.Not()
			}
			return t, nil
		}
		if textConcatenation(otherExpr) {
			t, err := evalPropertyTextEquality(env, row, propExpr, otherExpr)
			if err != nil {
				return TriNull, err
			}
			if op == cypher.OperatorNotEquals {
				t = t.Not()
			}
			return t, nil
		}
	}

	aVal, aOk, err := EvalValue(env, row, leftExpr)
	if err != nil {
		return TriNull, err
	}
	bVal, bOk, err := EvalValue(env, row, rightExpr)
	if err != nil {
		return TriNull, err
	}
	// Against a list literal -- only `n.p = []`, see plan.go's
	// equalityShapeServed -- dawgs adds `or (p -> 'p') = 'null' and null`,
	// which makes a stored JSON null NULL rather than unequal.
	if _, isList := unwrapParens(leftExpr).(*cypher.ListLiteral); isList && bOk && bVal == nil {
		return TriNull, nil
	}
	if _, isList := unwrapParens(rightExpr).(*cypher.ListLiteral); isList && aOk && aVal == nil {
		return TriNull, nil
	}
	if env.Dialect == dialect.V1 {
		// Two plain properties -- the only property operands that get
		// this far (equalityShapeServed) -- are `nullif(p -> 'k', 'null')`
		// each under dawgs v1.0, so a JSON null is NULL, not a value.
		aVal, aOk = nullifPropertyV1(leftExpr, aVal, aOk)
		bVal, bOk = nullifPropertyV1(rightExpr, bVal, bOk)
	}
	t := PropEq(aVal, aOk, bVal, bOk)
	if op == cypher.OperatorNotEquals {
		t = t.Not()
	}
	return t, nil
}

// evalListLiteralEquality implements `n.p = [<literals>]` the way dawgs
// lowers it: `jsonb_to_text_array(p -> 'p')::<type>[] = array [...]`. The
// stored value must be a list -- a scalar or an object is PostgreSQL's
// "cannot extract elements" error, and a missing value or a JSON null is
// NULL -- and its elements are compared as the array type's values: a string
// by itself and a number or boolean by its text against a string list, each
// element cast (castPropertyForOrder, every element before any comparison,
// as the array cast does) against a numeric one. A JSON null element is a
// NULL element, never equal to a literal.
func evalListLiteralEquality(env *Env, row *Row, propExpr, listExpr cypher.Expression, kind coalesceKind) (Tri, error) {
	val, ok, err := EvalValue(env, row, propExpr)
	if err != nil {
		return TriNull, err
	}
	listVal, _, err := EvalValue(env, row, listExpr)
	if err != nil {
		return TriNull, err
	}
	lits, isList := listVal.([]any)
	if !isList {
		return TriNull, ErrUnsupported
	}
	if !ok || val == nil {
		return TriNull, nil
	}
	elems, isList := val.([]any)
	if !isList {
		return TriNull, ErrRuntimeCast
	}
	cast := make([]any, len(elems))
	for i, e := range elems {
		if e == nil {
			continue
		}
		if kind != coalesceText {
			c, err := castPropertyForOrder(e, kind == coalesceFloat8)
			if err != nil {
				return TriNull, err
			}
			cast[i] = c
			continue
		}
		switch x := e.(type) {
		case string:
			cast[i] = x
		case []any, map[string]any:
			// jsonb's own text for a nested container, which this package
			// does not reproduce.
			return TriNull, ErrUnsupported
		default:
			text, ok := jsonText(x)
			if !ok {
				return TriNull, ErrUnsupported
			}
			cast[i] = text
		}
	}
	if len(cast) != len(lits) {
		return TriFalse, nil
	}
	for i := range cast {
		if cast[i] == nil || cast[i] != lits[i] {
			return TriFalse, nil
		}
	}
	return TriTrue, nil
}

// textConcatenation reports whether expr is a `+` dawgs lowers to text
// concatenation (`||`) over at least one operand that is not a literal --
// `'CN=X,' + n.dn`. A concatenation of literals alone takes the cast
// route checkComparison declines (isNonBareScalarLiteral).
func textConcatenation(expr cypher.Expression) bool {
	ae, ok := expr.(*cypher.ArithmeticExpression)
	if !ok || ae == nil || len(ae.Partials) == 0 || isScalarLiteralTree(ae) {
		return false
	}
	text := classifyAddOperand(ae.Left) == addStaticText
	for _, p := range ae.Partials {
		if p == nil || p.Operator != cypher.OperatorAdd {
			return false
		}
		if classifyAddOperand(p.Right) == addStaticText {
			text = true
		}
	}
	return text
}

// evalPropertyTextEquality implements `n.p = <text concatenation>`: dawgs
// lowers it to `(p ->> 'p') = 'x' || ...`, a plain text comparison with no
// jsonb_typeof guard, so a number or boolean compares by its text, and a
// missing value, a JSON null or a NULL concatenation is NULL.
func evalPropertyTextEquality(env *Env, row *Row, propExpr, textExpr cypher.Expression) (Tri, error) {
	val, ok, err := EvalValue(env, row, propExpr)
	if err != nil {
		return TriNull, err
	}
	other, otherOK, err := EvalValue(env, row, textExpr)
	if err != nil {
		return TriNull, err
	}
	if !ok || val == nil || !otherOK || other == nil {
		return TriNull, nil
	}
	want, isString := other.(string)
	if !isString {
		return TriNull, ErrUnsupported
	}
	var got string
	switch x := val.(type) {
	case string:
		got = x
	case []any, map[string]any:
		return TriNull, ErrUnsupported
	default:
		text, ok := jsonText(x)
		if !ok {
			return TriNull, ErrUnsupported
		}
		got = text
	}
	return boolToTri(got == want), nil
}

// evalIdentityEquality special-cases `<bound node var> = <bound node var>`
// (and the analogous edge-variable shape) as a NodeID/EdgeRef identity
// comparison, pre-empting evalEquality's generic PropEq path for exactly
// this shape. This matters because evalVariableValue's EvalValue result for
// a bare node variable is its full property map (needed for `RETURN n`'s own
// value shape -- see that function's doc comment), which has no defined
// equality semantics of its own and, critically, discards identity entirely:
// two textually distinct nodes that happen to carry identical property bags
// (the common case for a bare/property-less node, and not even a rare one
// for two real nodes that share every property) would otherwise compare
// "equal" via PropEq's structural jsonbEqual, when real Cypher/pg compares
// two node (or relationship) values by identity. This is exactly the shape
// shortestPath's own self-pair rule depends on (`WHERE s<>t`, s and t both
// bare node variables) -- and, like the identical "COLLECT-membership
// execution gap" pipeline.go documents, an instance of a pattern this
// codebase already flags: identity-based semantics over a node variable
// must be special-cased structurally before falling through to generic
// property-value comparison.
//
// ok is false (deferring to the generic PropEq path, unchanged) for every
// other shape -- either operand not a bare Variable, either operand not
// resolving to the same value namespace (both nodes, or both edges) in row,
// or a node compared against an edge.
func evalIdentityEquality(env *Env, row *Row, leftExpr, rightExpr cypher.Expression) (t Tri, ok bool) {
	lv, lIsVar := unwrapParens(leftExpr).(*cypher.Variable)
	rv, rIsVar := unwrapParens(rightExpr).(*cypher.Variable)
	if !lIsVar || !rIsVar || lv == nil || rv == nil {
		return TriFalse, false
	}
	if ln, lIsNode := row.Node(lv.Symbol); lIsNode {
		rn, rIsNode := row.Node(rv.Symbol)
		return boolToTri(rIsNode && ln == rn), rIsNode
	}
	if le, lIsEdge := row.Edge(lv.Symbol); lIsEdge {
		re, rIsEdge := row.Edge(rv.Symbol)
		if !env.Snap.Overlay() {
			return boolToTri(rIsEdge && le.Fwd == re.Fwd), rIsEdge
		}
		return boolToTri(rIsEdge && le.EdgeID == re.EdgeID), rIsEdge
	}
	return TriFalse, false
}

// evalLiteralComparison implements `otherExpr op lit` (or `lit op otherExpr`,
// pre-normalized by evalEquality so lit is always the literal side): a
// comparison against the literal `null` is always NULL under Cypher's
// three-valued logic regardless of otherExpr (there is no bare-`=` shortcut
// to IS NULL); a string literal routes through StringEq/StringNeq's
// jsonb_typeof guard; any other literal (number, bool, list, map) routes
// through ScalarEq, complemented for `<>` since pg's jsonb `=`/`<>` are
// simple complements of each other once collation isn't in play (ScalarEq is
// already total over present values -- see its doc comment).
//
// A NUMBER literal used to be a known, deliberately *not* handled, edge
// case here -- now guarded upstream instead (see below). dawgs' own pgsql
// translator compiles a *direct* `n.prop = <literal>`/`n.prop <> <literal>`
// via native jsonb comparison (`(n.properties -> 'prop')::jsonb = to_jsonb
// (<literal>)::jsonb`, matching ScalarEq's present-JSON-null-is-a-definite-
// value semantics) when <literal> is a bare positive numeric literal, but via
// text-extraction-then-cast (`(n.properties ->> 'prop')::float8 = <literal>`,
// which nulls out on a present JSON null exactly like a missing property)
// when <literal> is *negative* (a cypher.UnaryAddOrSubtractExpression
// wrapping the positive literal, not a plain cypher.Literal) -- confirmed by
// dumping translate.Translate's own generated SQL for both shapes. `<`/`<=`/
// `>`/`>=`/IN are unaffected (always the cast route, any sign -- see
// evalOrder/In's own already-correct null handling), and wrapping the
// property in a function call (coalesce()/size()/...) is unaffected too
// (verified the same way -- see plan.go's checkComparison doc).
//
// Note this function is never even reached for the negative-literal shape
// in the first place: a negative literal is a
// *cypher.UnaryAddOrSubtractExpression, which asLiteral above does not
// recognize, so evalEquality's generic PropEq/EvalValue path handles it
// instead -- a path that shares ScalarEq's same jsonbEqual primitive and
// therefore the same present-JSON-null-is-a-value semantics that only match
// pg's *positive*-literal (native jsonb) route. Reproducing dawgs' own
// sign-dependent split correctly in this evaluator would mean threading
// "was the literal AST a bare cypher.Literal or a Negation" all the way
// through evalEquality, just to imitate what looks like an accidental
// inconsistency in dawgs' own translator/optimizer rather than a real
// Cypher semantic.
//
// Fixed instead at plan time: interpret/plan.go's checkComparison rejects
// (delegates) any `=`/`<>` between a bare property lookup and a negative
// numeric literal, on either side, so this evaluator never actually sees
// the dangerous combination -- see that function's doc comment for the full
// derivation. random_cypher_differential_integration_test.go (repo root)
// originally discovered this comparing `n.val <> -100.0` against a fixture
// property deliberately mixing numbers with an explicit JSON null, and
// worked around it at the test-generator level (restricting `=`/`<>` to
// non-negative literals) before this plan-time reject existed; the
// generator now draws negative literals freely again, relying on
// delegation to make the differential assertion hold by construction.
func evalLiteralComparison(env *Env, row *Row, otherExpr cypher.Expression, op cypher.Operator, lit *cypher.Literal) (Tri, error) {
	if lit.Null {
		return TriNull, nil
	}
	// A null literal on the other side is SQL NULL too -- `null <> 0` is
	// NULL. EvalValue gives it the present-JSON-null shape a stored null
	// has, which ScalarEq would call unequal to 0.
	if other, isLit := asLiteral(otherExpr); isLit && other != nil && other.Null {
		return TriNull, nil
	}

	var (
		val any
		ok  bool
		err error
	)
	if fi, untyped := untypedCoalesce(otherExpr); untyped {
		// dawgs casts the whole call to the literal's type: `coalesce(n.a,
		// n.b) = 1` compares `coalesce(...)::int8` with 1, so the text the
		// call picks is cast first (castTextAs), and a text the cast rejects
		// is pg's error, not a mismatch. Left as text, 1 never equalled '1'
		// and every numeric or boolean comparison came back FALSE.
		kind, known := literalCastKind(lit)
		if !known {
			return TriNull, ErrUnsupported
		}
		val, ok, err = evalCoalesceAs(env, row, fi, kind)
	} else {
		val, ok, err = EvalValue(env, row, otherExpr)
	}
	if err != nil {
		return TriNull, err
	}
	litVal, _, err := env.literalValue(lit)
	if err != nil {
		return TriNull, err
	}

	if s, isString := litVal.(string); isString {
		if op == cypher.OperatorEquals {
			return StringEq(val, ok, s), nil
		}
		return StringNeq(val, ok, s), nil
	}

	t := ScalarEq(val, ok, litVal)
	if op == cypher.OperatorNotEquals {
		t = t.Not()
	}
	return t, nil
}

// evalOrder implements `<`/`<=`/`>`/`>=`: an absent operand on either side is
// TriNull (pg: a comparison against SQL NULL is NULL) before OrderCompare is
// even consulted, since OrderCompare itself has no presence/absence concept
// (see its doc comment); otherwise OrderCompare decides, and any error it
// returns declines the query -- ErrCollation because string ordering is
// pg's collation, ErrNotComparable because PostgreSQL never answers NULL for
// a pair it cannot order: it casts, and the cast raises an error
// (castPropertyForOrder), or it compares two jsonb values by type rank.
// Neither reaches here for a served shape (relationalComparisonSafe), so
// answering NULL for one would be a guess.
//
// That is dialect.Legacy, and dialect.V1 for two statically numeric
// operands, which dawgs v1.0 still compares natively (`n0.id < 5`). Under
// dialect.V1 a comparison with a property operand is cypher_compare instead
// (cypher_compare.go): no cast, the stored JSON value compared as it is.
func evalOrder(env *Env, row *Row, leftExpr cypher.Expression, op cypher.Operator, rightExpr cypher.Expression) (Tri, error) {
	aVal, aOk, err := EvalValue(env, row, leftExpr)
	if err != nil {
		return TriNull, err
	}
	bVal, bOk, err := EvalValue(env, row, rightExpr)
	if err != nil {
		return TriNull, err
	}
	if env.Dialect == dialect.V1 && (typedOrderingOperand(leftExpr) || typedOrderingOperand(rightExpr)) {
		return evalTypedOrder(aVal, aOk, op, bVal, bOk)
	}
	// A bare property against a numeric operand (the only property shape
	// relationalComparisonSafe admits) is `(properties ->> 'x')::int8 < ...`
	// in pg -- a CAST of the property's text, not a jsonb comparison, to the
	// type dawgs infers for the other side: `::int` next to size(),
	// `::float8` next to a float literal, `::numeric` next to datetime().
	// See castPropertyAs. pg casts before it compares, so a value the cast
	// rejects fails the statement beside a NULL operand too -- the size() of
	// a node without the list.
	leftProp, rightProp := isBarePropertyLookup(leftExpr), isBarePropertyLookup(rightExpr)
	if leftProp && !rightProp {
		_, h := operandTyping(rightExpr)
		if aVal, _, err = castPropertyForPartner(aVal, h); err != nil {
			return TriNull, err
		}
	} else if rightProp && !leftProp {
		_, h := operandTyping(leftExpr)
		if bVal, _, err = castPropertyForPartner(bVal, h); err != nil {
			return TriNull, err
		}
	}
	if !aOk || !bOk || aVal == nil || bVal == nil {
		return TriNull, nil // a stored JSON null extracts to SQL NULL
	}

	c, err := OrderCompare(aVal, bVal)
	if err != nil {
		return TriNull, err
	}
	return orderResult(op, c)
}

// orderResult is `a op b` for a and b whose order is c (negative, zero or
// positive).
func orderResult(op cypher.Operator, c int) (Tri, error) {
	switch op {
	case cypher.OperatorLessThan:
		return boolToTri(c < 0), nil
	case cypher.OperatorLessThanOrEqualTo:
		return boolToTri(c <= 0), nil
	case cypher.OperatorGreaterThan:
		return boolToTri(c > 0), nil
	case cypher.OperatorGreaterThanOrEqualTo:
		return boolToTri(c >= 0), nil
	default:
		return TriNull, ErrUnsupported
	}
}

// maxExactInt is the largest integer magnitude a float64 holds exactly.
const maxExactInt = 1 << 53

// castPropertyForOrder reproduces pg's `(properties ->> 'x')::int8` (or
// `::float8` when floatCast) over this package's value model; castPropertyAs
// picks the cast the way dawgs does, from the other operand's type.
//
// The cast is what decides the row, not jsonb typing: the STRING '7' casts to
// 7 and matches `x > 5`, where OrderCompare -- which refuses to order a
// string against a number -- used to drop it. And every value the cast
// rejects ('abc', true, a list, 7.5 under int8) is a PostgreSQL ERROR that
// aborts the whole query, so it declines here (ErrRuntimeCast) rather than
// quietly dropping the row, which was once an accepted divergence and served
// an answer for a query pg refuses.
//
// A stored number of magnitude 2^53 or more declines under the integer cast
// as well: the float64 cannot say which integer was stored -- JSON
// 9007199254740993 decodes to 9007199254740992 -- while the cast reads the
// exact text.
//
// The two branches below therefore bound 2^53 differently, deliberately: a
// stored NUMBER declines at >= 2^53, a stored STRING only at > 2^53, so the
// string "9007199254740992" is served where the number 9007199254740992 is
// not. The asymmetry is the difference in what each branch knows, not an
// oversight. jsonb keeps an integer exactly and `->>` hands PostgreSQL its
// exact text either way (confirmed against the server), but this package
// only ever sees a stored number AFTER json.Unmarshal has rounded it to a
// float64 -- at exactly 2^53 that float could have come from the text
// 9007199254740992 or 9007199254740993, two values PostgreSQL's cast
// separates and this one cannot, so serving it risks the wrong answer. A
// stored string is never rounded: its exact text is still here, 2^53 parses
// into a float64 exactly, and only 2^53+1 and beyond lose a digit -- which
// is what the string branch declines. Widening the number branch to match
// the string one would turn a safe decline into a wrong serve; narrowing
// the string branch to match the number one would decline a row PostgreSQL
// answers, for no reason. Pinned by TestCastPropertyForOrderBoundsAtTwoPow53.
//
// A nil (stored JSON null) passes through: it extracts to SQL NULL.
func castPropertyForOrder(v any, floatCast bool) (any, error) {
	switch val := v.(type) {
	case nil:
		return nil, nil
	case float64:
		if floatCast {
			return val, nil
		}
		if val != math.Trunc(val) || math.Abs(val) >= maxExactInt {
			return nil, ErrRuntimeCast
		}
		return val, nil
	case string:
		if pgInt8Text.MatchString(val) {
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n > maxExactInt || n < -maxExactInt {
				return nil, ErrRuntimeCast
			}
			if floatCast && n == 0 {
				return parseFloat8Text(val) // '-0' is a negative zero
			}
			return float64(n), nil
		}
		if floatCast && pgFloat8Text.MatchString(val) {
			f, err := parseFloat8Text(val)
			if err != nil {
				return nil, err
			}
			return f, nil
		}
		return nil, ErrRuntimeCast
	default:
		return nil, ErrRuntimeCast
	}
}

// evalStringPredicate implements STARTS WITH/ENDS WITH/CONTAINS, routing
// straight through value.go's StringPredicate: these three ops match via
// plain strings.HasPrefix/HasSuffix/Contains, with no per-call compilation
// cost to amortize the way regex has, so there is no need for the
// evalRegexPredicate/Env-cache treatment below.
func evalStringPredicate(env *Env, row *Row, leftExpr cypher.Expression, op cypher.Operator, rightExpr cypher.Expression, negated bool) (Tri, error) {
	val, ok, err := EvalValue(env, row, leftExpr)
	if err != nil {
		return TriNull, err
	}
	needle, err := literalStringValue(env, row, rightExpr)
	if err != nil {
		return TriNull, err
	}

	sop, known := stringOpFor(op)
	if !known {
		return TriNull, ErrUnsupported
	}
	if env.Dialect == dialect.V1 {
		t := stringPredicateV1(val, ok, func(s string) bool { return matchString(sop, s, needle) })
		if negated {
			t = t.Not()
		}
		return t, nil
	}
	if likeNeedle(env.Dialect, leftExpr, rightExpr) {
		re, err := env.compiledLike(likePatternFor(sop, needle))
		if err != nil {
			return TriNull, err
		}
		return RegexPredicate(re, val, ok, negated)
	}
	return StringPredicate(sop, val, ok, needle, negated)
}

// stringOpFor maps a STARTS WITH/ENDS WITH/CONTAINS operator to its
// StringOp.
func stringOpFor(op cypher.Operator) (StringOp, bool) {
	switch op {
	case cypher.OperatorStartsWith:
		return OpStartsWith, true
	case cypher.OperatorEndsWith:
		return OpEndsWith, true
	case cypher.OperatorContains:
		return OpContains, true
	}
	return 0, false
}

// likeNeedle reports whether dawgs hands needle to PostgreSQL as an
// unescaped LIKE pattern: a bare string literal against a subject that is
// not a plain property. `toLower(n.v) STARTS WITH 'a%'` is `like 'a%%'`,
// where % and _ are wildcards; a plain property gets its needle escaped
// (`like 'a\%%'`), and a needle that is not a bare literal goes through
// cypher_starts_with() or, from dawgs v0.9.2 when it reads no row, a LIKE
// pattern cypher_like_escape() escapes; both compare text. See plan.go's
// likeNeedleServed.
//
// That is dialect.Legacy. dawgs v1.0 escapes every literal needle, whatever
// the subject (stringPredicateV1), so under dialect.V1 no needle is a LIKE
// pattern: the evaluator, the planner's pattern check and the string-index
// anchors all take it literally.
func likeNeedle(d dialect.Dialect, subject, needle cypher.Expression) bool {
	if d == dialect.V1 {
		return false
	}
	lit, bare := needle.(*cypher.Literal)
	if !bare || lit == nil || lit.Null {
		return false
	}
	if _, isString := lit.Value.(string); !isString {
		return false
	}
	return !isPlainPropertyLookup(subject)
}

// evalRegexComparison implements `=~`. See evalRegexPredicate for why this
// does not route through value.go's StringPredicate the way the other three
// string predicates do.
func evalRegexComparison(env *Env, row *Row, leftExpr, rightExpr cypher.Expression) (Tri, error) {
	val, ok, err := EvalValue(env, row, leftExpr)
	if err != nil {
		return TriNull, err
	}
	pattern, err := literalStringValue(env, row, rightExpr)
	if err != nil {
		return TriNull, err
	}
	if env.Dialect == dialect.V1 {
		// The string type check of stringPredicateV1 guards `~` too; the
		// pattern itself reaches PostgreSQL as written under both dialects
		// for every pattern PgRegexCompatible admits.
		m, compileErr := env.compiledRegex(pattern)
		if compileErr != nil {
			m = nil
		}
		return stringPredicateV1(val, ok, m.MatchString), nil
	}
	return evalRegexPredicate(env, val, ok, pattern)
}

// evalRegexPredicate is StringPredicate's regex case, called against a
// compiled pattern from Env's cache instead of a needle string that would be
// recompiled via regexp.Compile on every call.
//
// Design note (regex compilation seam): value.go's StringPredicate takes a
// needle string, not a compiled pattern, and recompiles via
// regexp.Compile on every call for OpRegex -- its own doc comment already
// flags this as "a performance concern for a future plan-execution loop"
// and explicitly declines to fix it there, since StringPredicate is a
// frozen, already-reviewed API and changing its signature would ripple into
// value_test.go for no change in observable behavior. But Env is exactly
// the object a real query's row loop constructs once and then threads
// through every row's EvalPredicate/EvalValue call, which makes it the
// natural place to cache
// a compiled pattern across that whole loop without needing a separate
// plan/prepare pass: the first row for a given regex literal compiles and
// caches it (keyed by source pattern text, via Env.compiledRegex), and every
// subsequent row -- for that predicate, or any other predicate in the same
// query reusing the same pattern text -- reuses the cached *regexp.Regexp.
// A future planner can still replace this with a prepare-once
// artifact attached to the plan node instead of a live cache keyed by
// pattern text; until then, this is the seam that avoids the unacceptable
// "compile once per row" cost.
//
// The null/absent/non-string/negation policy itself is NOT duplicated here:
// it lives in exactly one place, value.go's stringPredicateCore, shared by
// both StringPredicate (needle-string matching) and value.RegexPredicate
// (pre-compiled-matcher matching, which this function delegates to). A
// pattern that fails to compile yields a nil *regexp.Regexp, which
// RegexPredicate treats as unconditional no-match, exactly like
// value.go's matchString does for an uncompilable OpRegex needle -- Cypher
// regex literals are expected to be validated before a query reaches
// interpretation.
func evalRegexPredicate(env *Env, val any, ok bool, pattern string) (Tri, error) {
	re, compileErr := env.compiledRegex(pattern)
	if compileErr != nil {
		re = nil
	}
	return RegexMatcherPredicate(re, val, ok, false)
}

// literalStringValue evaluates expr and requires the result to be a present
// string, as STARTS WITH/ENDS WITH/CONTAINS/=~'s right-hand needle/pattern
// always is by the time a query reaches this evaluator (the future gate is
// expected to reject anything else at plan time) -- so anything other than a
// present string here is ErrUnsupported, not a runtime cast error.
func literalStringValue(env *Env, row *Row, expr cypher.Expression) (string, error) {
	val, ok, err := EvalValue(env, row, expr)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", ErrUnsupported
	}
	s, isString := val.(string)
	if !isString {
		return "", ErrUnsupported
	}
	return s, nil
}

// evalIn implements Cypher's `x IN list`, evaluating both operands to values
// via EvalValue -- so list may be a literal ListLiteral or a list-valued
// property lookup equally well -- and delegating the membership decision to
// value.go's In. An absent (or present-JSON-null) right-hand side is not a
// shape In() itself models (it always receives a concrete []any), so it is
// handled here: pg's `x = ANY(NULL::anyarray)` is NULL, mirrored as TriNull.
func evalIn(env *Env, row *Row, leftExpr, rightExpr cypher.Expression) (Tri, error) {
	val, ok, err := EvalValue(env, row, leftExpr)
	if err != nil {
		return TriNull, err
	}
	listVal, listOk, err := EvalValue(env, row, rightExpr)
	if err != nil {
		return TriNull, err
	}
	if !listOk || listVal == nil {
		return TriNull, nil
	}
	list, isList := listVal.([]any)
	if !isList {
		return TriNull, ErrUnsupported
	}
	if inListIsJSONValue(rightExpr) {
		lit, isLit := asLiteral(leftExpr)
		if !isLit {
			return TriNull, ErrUnsupported // checkInOperands admits only a literal here
		}
		return inTextElements(lit, list)
	}
	// A parenthesised property is `->>` text here too -- `(n.p) IN ['a']` is
	// `(p ->> 'p') = any(...)` exactly as the plain form is -- so it takes
	// the same text comparison; against a numeric list it never gets this far
	// (checkInOperands).
	if kind, typed := inListLiteralKind(rightExpr); typed &&
		(isPlainPropertyLookup(leftExpr) || (kind == coalesceText && parenthesisedPropertyLookup(leftExpr))) {
		return inCastProperty(val, ok, list, kind)
	}
	return In(val, ok, list)
}

// literalListCastKind reports the element type dawgs gives a non-empty list
// literal of non-null literals that all share one: text, int8 or float8.
// Anything else -- a mixed list, a boolean one -- fails to translate.
func literalListCastKind(expr cypher.Expression) (coalesceKind, bool) {
	list, ok := unwrapParens(expr).(*cypher.ListLiteral)
	if !ok || list == nil || len(*list) == 0 {
		return 0, false
	}
	var kind coalesceKind
	for i, el := range *list {
		lit, isLit := asLiteral(el)
		if !isLit {
			return 0, false
		}
		k, known := literalCastKind(lit)
		if !known || k == coalesceBool || (i > 0 && k != kind) {
			return 0, false
		}
		kind = k
	}
	return kind, true
}

// inListLiteralKind is literalListCastKind for the right-hand side of IN,
// where dawgs also takes a number literal under one sign as a literal of its
// type: the pre-built `NOT u.pwdlastset IN [-1.0, 0.0]` is `::float8 =
// any(array [- 1, 0]::float8[])`. Every element must be such a literal, of
// one type -- a list with any other element is typed by dawgs from its
// literals alone and does not reach this evaluator (checkInOperands).
func inListLiteralKind(expr cypher.Expression) (coalesceKind, bool) {
	list, ok := unwrapParens(expr).(*cypher.ListLiteral)
	if !ok || list == nil || len(*list) == 0 {
		return 0, false
	}
	var kind coalesceKind
	for i, el := range *list {
		lit, isLit := signedNumberOrLiteral(el)
		if !isLit {
			return 0, false
		}
		k, known := literalCastKind(lit)
		if !known || k == coalesceBool || (i > 0 && k != kind) {
			return 0, false
		}
		kind = k
	}
	return kind, true
}

// signedNumberOrLiteral returns expr's literal, parentheses aside, or the
// number literal under a single unary sign (`-1.0`, which the frontend parses
// as a sign over an operator-less arithmetic expression).
func signedNumberOrLiteral(expr cypher.Expression) (*cypher.Literal, bool) {
	if lit, ok := asLiteral(expr); ok {
		return lit, lit != nil
	}
	u, ok := unwrapParens(expr).(*cypher.UnaryAddOrSubtractExpression)
	if !ok || u == nil {
		return nil, false
	}
	lit, ok := unwrapBareArithmetic(u.Right).(*cypher.Literal)
	if !ok || lit == nil || lit.Null {
		return nil, false
	}
	switch lit.Value.(type) {
	case int64, uint64, float64:
		return lit, true
	}
	return nil, false
}

// inCastProperty implements `n.p IN [<literals>]` as dawgs translates it
// for a plain property on the left: the property's `->>` text, cast to the
// list's element type, `= any(array[...])` -- `(p ->> 'p')::int8 =
// any(array[1, 2]::int8[])`, or plain text equality for a list of strings.
//
//   - A numeric list casts as PostgreSQL does (castPropertyForOrder): '1'
//     is 1, while '1.0', '1e0', 1.5 under int8, true, a list or an object
//     are a pg error, which declines here too. In ParseFloat-ed the text
//     instead, matching '1.0' and '1e0' and answering FALSE for 1.5.
//   - A string list compares a string, number or boolean by its text, and a
//     list or object by its jsonb rendering. That rendering begins with '['
//     or '{', so it equals none of the elements unless one of them begins
//     that way too -- and then the answer turns on a rendering this package
//     does not reproduce, so it declines. In answered NULL for an object,
//     which `NOT n.p IN ['a']` then dropped where pg keeps it, and FALSE for
//     any list, missing `n.p IN ['[1]']` over [1].
func inCastProperty(val any, present bool, list []any, kind coalesceKind) (Tri, error) {
	if len(list) == 0 {
		return TriFalse, nil
	}
	if !present || val == nil {
		return TriNull, nil
	}
	switch kind {
	case coalesceText:
		text, scalar := jsonText(val)
		for _, el := range list {
			s, isStr := el.(string)
			if !isStr {
				return TriNull, ErrUnsupported
			}
			if !scalar {
				if strings.HasPrefix(s, "[") || strings.HasPrefix(s, "{") {
					return TriNull, ErrUnsupported
				}
				continue
			}
			if s == text {
				return TriTrue, nil
			}
		}
		return TriFalse, nil
	case coalesceInt8, coalesceFloat8:
		cast, err := castPropertyForOrder(val, kind == coalesceFloat8)
		if err != nil {
			return TriNull, err
		}
		for _, el := range list {
			if f, isNum := el.(float64); isNum && cast == f {
				return TriTrue, nil
			}
		}
		return TriFalse, nil
	}
	return TriNull, ErrUnsupported
}

// inListIsJSONValue reports whether the right-hand side of an IN is a list
// that comes out of a stored JSON value -- a property, or a function over one
// -- rather than a list literal or a parameter. dawgs translates that shape
// as `<lit> = any(jsonb_to_text_array(<value>)::<lit type>[])`, which is not
// In's semantics: see inTextElements.
func inListIsJSONValue(rightExpr cypher.Expression) bool {
	switch unwrapParens(rightExpr).(type) {
	case *cypher.ListLiteral, *cypher.Parameter:
		return false
	}
	return true
}

// inTextElements implements `<literal> IN <stored list>` as dawgs translates
// it: `<lit> = any(jsonb_to_text_array(p)::<lit type>[])`.
// jsonb_to_text_array is `array(select jsonb_array_elements_text(p))`, so
// every element is compared as its TEXT -- the number 1 is '1', true is
// 'true' -- and for a numeric literal the whole array is first cast to
// int8[]/float8[], so ANY element that is not a number's text is a pg error,
// matched or not. In types the comparison by the LIST's elements instead,
// which answered `'true' IN [true]` FALSE and `'1.0' IN [1]` TRUE, both the
// opposite of pg.
//
// A JSON null element is SQL NULL: never equal, but it turns a miss into
// NULL rather than FALSE (`= any` semantics). A nested list or object
// element renders as JSON source this package does not reproduce, so it
// declines.
func inTextElements(lit *cypher.Literal, list []any) (Tri, error) {
	if lit == nil || lit.Null {
		return TriNull, ErrUnsupported
	}
	kind := coalesceText
	switch lit.Value.(type) {
	case string:
	case int64, uint64:
		kind = coalesceInt8
	case float64:
		kind = coalesceFloat8
	default:
		return TriNull, ErrUnsupported // dawgs cannot translate a bool/other literal here
	}
	want, _, err := evalLiteralValue(lit)
	if err != nil {
		return TriNull, err
	}

	// Cast every element first: pg casts the whole array before comparing,
	// so a bad element is an error even when an earlier one matches.
	cast := make([]any, len(list))
	for i, el := range list {
		if el == nil {
			continue
		}
		text, present := jsonText(el)
		if !present {
			return TriNull, ErrUnsupported
		}
		v, err := castTextAs(text, kind)
		if err != nil {
			return TriNull, err
		}
		cast[i] = v
	}
	sawNull := false
	for i, v := range cast {
		if list[i] == nil {
			sawNull = true
			continue
		}
		if v == want {
			return TriTrue, nil
		}
	}
	if sawNull {
		return TriNull, nil
	}
	return TriFalse, nil
}

// evalKindMatcher implements `n:Kind` (and edge kind matchers, `r:TYPE`,
// which the frontend parses the same way).
//
// On a node, the node's kind list is compared against km.Kinds per
// km.IsExclusive -- true (the shape the frontend always produces for a
// source-level `:A:B` matcher, see dawgs@v0.8.0
// cypher/frontend/expression.go's KindMatcher construction) means "has ALL
// of these kinds" (Cypher's (n:A:B) semantics, dawgs' `kind_ids @>
// array[A, B]`), false means "has ANY of these kinds" (the KindMatcher
// type's general PG @>-vs-&& contract, for a matcher this package might
// synthesize itself later).
//
// On an edge it is always "ANY of these kinds", whatever IsExclusive says:
// an edge has exactly one kind, and every dawgs release lowers `r:A:B` to
// `e.kind_id = any(array[A, B])`, true for an edge of either kind. Read as
// "all of", the matcher could only ever hold for a single distinct kind, so
// `r:A:B` matched nothing and `NOT r:A:B` everything.
//
// A kind name absent from Snap.Kinds is documented as unreachable post-plan
// (checkKindMatcher rejects an unknown name at plan time); reached anyway,
// it is simply treated as "this node/edge does not have that kind" rather
// than erroring, since KindMatcher's job is total over any well-formed node.
func evalKindMatcher(env *Env, row *Row, km *cypher.KindMatcher) (Tri, error) {
	v, isVar := unwrapParens(km.Reference).(*cypher.Variable)
	if !isVar || v == nil {
		return TriNull, ErrUnsupported
	}

	if nodeID, ok := row.Node(v.Symbol); ok {
		return matchKinds(env, env.Snap.KindIDsOf(nodeID), km.Kinds, km.IsExclusive), nil
	}
	if edgeRef, ok := row.Edge(v.Symbol); ok {
		return matchKinds(env, []snapshot.KindID{edgeRef.Kind(env.Snap)}, km.Kinds, false), nil
	}
	return TriNull, ErrUnsupported
}

// matchKinds reports whether have (a node's or edge's own kind list)
// satisfies want under exclusive's ALL-vs-ANY semantics; see
// evalKindMatcher's doc comment.
func matchKinds(env *Env, have []snapshot.KindID, want graph.Kinds, exclusive bool) Tri {
	matched := 0
	for _, k := range want {
		kindID, found := env.Snap.Kinds().ID(k.String())
		if found && containsKindID(have, kindID) {
			matched++
		} else if exclusive {
			return TriFalse
		}
	}
	if exclusive {
		return TriTrue
	}
	return boolToTri(matched > 0)
}

func containsKindID(have []snapshot.KindID, k snapshot.KindID) bool {
	for _, h := range have {
		if h == k {
			return true
		}
	}
	return false
}

// evalPatternPredicate evaluates a WHERE-clause bare relationship pattern
// used as a boolean predicate -- `(n)-[:K]->(m)`, or negated via evalNegation's
// own generic "evaluate positively, then Tri.Not()" path -- as a pure
// existence check: does at least one edge whose kind is in rel.Kinds (empty
// meaning "any kind", edgeKindOK's own convention) connect the two
// row-bound endpoints in the pattern's declared direction?
//
// checkPatternPredicate (plan.go) has already validated pp's shape at plan
// time -- exactly one fixed-length step between two already-bound node
// variables, every named kind resolvable against this same snapshot or, under
// dialect.V1, reported in Query.UnregisteredEdgeKinds -- so every failure mode below (a type assertion failing, row.Node missing a
// symbol, a kind name not resolving) is expected to be unreachable against
// any Query this package's own Plan produced; each still returns
// ErrUnsupported defensively (delegate to PostgreSQL) rather than panic,
// matching this file's own established convention (e.g. evalKindMatcher)
// of never trusting an unconditional type assertion in evaluator code.
//
// The result is always TriTrue or TriFalse, never TriNull: a pattern
// predicate's existence check has nothing to be NULL about (no property
// lookup is ever involved -- only
// row-bound node identity and a snapshot-resolved kind mask), matching
// pg's own translation, which lowers this to `EXISTS(SELECT 1 FROM edge
// WHERE ...)` -- a SQL boolean, never SQL NULL.
func evalPatternPredicate(env *Env, row *Row, pp *cypher.PatternPredicate) (Tri, error) {
	if len(pp.PatternElements) != 3 {
		return TriNull, ErrUnsupported
	}
	fromNode, isNode := pp.PatternElements[0].Element.(*cypher.NodePattern)
	rel, isRel := pp.PatternElements[1].Element.(*cypher.RelationshipPattern)
	toNode, isNode2 := pp.PatternElements[2].Element.(*cypher.NodePattern)
	if !isNode || !isRel || !isNode2 || fromNode == nil || rel == nil || toNode == nil {
		return TriNull, ErrUnsupported
	}
	kinds, unregistered := resolveEdgeKinds(env.Snap, rel.Kinds)
	if len(unregistered) > 0 && env.Dialect != dialect.V1 {
		return TriNull, ErrUnsupported
	}

	// One endpoint may be an ANONYMOUS node carrying kind labels -- the
	// `(:Group)` in `WHERE NOT (u)-[:MemberOf]->(:Group)`. It binds nothing,
	// so the predicate is the existential pg lowers it to ("is there an edge
	// from u to SOME node labelled Group"), reached by walking the bound
	// side's adjacency and testing each neighbour's labels instead of
	// probing one already-known pair. A NAMED fresh variable is still
	// rejected at plan time, because that one really would have to bind.
	//
	// A NAMED endpoint this row does not bind is therefore never a fresh
	// variable -- it is an OPTIONAL MATCH symbol the row left null (`OPTIONAL
	// MATCH (u)-[:MemberOf]->(g:Group) WITH u, g MATCH (c:Computer) WHERE
	// (g)-[:MemberOf]->(c)`). Reading it as "not bound" sent it down the
	// anonymous branch below, which asks whether SOME node fits, so a null g
	// behaved as a wildcard: 4 rows served where pg answers 0, and 3 under
	// NOT where pg answers 7. The answer pg gives for a null endpoint is a
	// dawgs lowering detail this evaluator has no parity evidence for, so it
	// declines rather than pick one.
	fromBound, fromOK, fromErr := patternEndpointNode(row, fromNode)
	toBound, toOK, toErr := patternEndpointNode(row, toNode)
	if fromErr != nil || toErr != nil {
		return TriNull, ErrUnsupported
	}

	var (
		found bool
		err   error
	)
	switch {
	case fromOK && toOK:
		found, err = adjacentInDirection(env, rel.Direction, fromBound, toBound, kinds)
	case fromOK:
		found, err = hasKindedNeighbor(env, fromBound, rel.Direction, nodeKindIDs(env, toNode), kinds)
	case toOK:
		found, err = hasKindedNeighbor(env, toBound, reverseDirection(rel.Direction), nodeKindIDs(env, fromNode), kinds)
	default:
		return TriNull, ErrUnsupported
	}
	if err != nil {
		return TriNull, err
	}
	return boolToTri(found), nil
}

// chargePatternEdge charges one edge a pattern predicate's scan examines,
// the way adjacency charges every candidate edge of an expansion.
// predicatesAdmit evaluates every pushed predicate of every candidate, a
// pattern predicate included, under both dialects, so its edge scans are
// never cut short by an earlier predicate and are paid for. An evaluation
// outside Execute (no meter) charges nothing.
func chargePatternEdge(env *Env) error {
	if env.meter == nil {
		return nil
	}
	return env.meter.spend(1)
}

// patternEndpointNode resolves a pattern-predicate endpoint to the node the
// row already bound it to. bound is false only for an ANONYMOUS endpoint; a
// named endpoint the row does not bind as a node -- a null OPTIONAL MATCH
// symbol -- is ErrUnsupported, never "anonymous" (see evalPatternPredicate).
func patternEndpointNode(row *Row, np *cypher.NodePattern) (id snapshot.NodeID, bound bool, err error) {
	if np.Variable == nil || np.Variable.Symbol == "" {
		return 0, false, nil
	}
	id, bound = row.Node(np.Variable.Symbol)
	if !bound {
		return 0, false, ErrUnsupported
	}
	return id, true, nil
}

// nodeKindIDs resolves a pattern node's kind labels to snapshot ids. A label
// this snapshot has never interned yields the sentinel "no node can match"
// value, which is correct rather than an error: nothing carries a kind that
// does not exist. nil (no labels at all) means "any node".
func nodeKindIDs(env *Env, np *cypher.NodePattern) []snapshot.KindID {
	if len(np.Kinds) == 0 {
		return nil
	}
	out := make([]snapshot.KindID, 0, len(np.Kinds))
	for _, k := range np.Kinds {
		id, found := env.Snap.Kinds().ID(k.String())
		if !found {
			return []snapshot.KindID{kindIDNoMatch}
		}
		out = append(out, id)
	}
	return out
}

// resolveEdgeKinds returns the ids of the kinds a relationship pattern names
// that snap's kind table holds, and the names it does not. When kinds names
// some and snap holds none, ids is {kindIDNoMatch}: an empty list is how a
// pattern that names no kind says "any kind".
func resolveEdgeKinds(snap *snapshot.View, kinds graph.Kinds) (ids []snapshot.KindID, unregistered []string) {
	for _, k := range kinds {
		if id, found := snap.Kinds().ID(k.String()); found {
			ids = append(ids, id)
		} else {
			unregistered = append(unregistered, k.String())
		}
	}
	if len(ids) == 0 && len(unregistered) > 0 {
		ids = []snapshot.KindID{kindIDNoMatch}
	}
	return ids, unregistered
}

// kindIDNoMatch is a kind id no node or edge can carry, used to represent a pattern
// label this snapshot never interned. Kind ids are assigned densely upward
// from zero, so a negative one is unreachable by construction.
const kindIDNoMatch = snapshot.KindID(-1)

// reverseDirection flips a relationship direction so a predicate anchored on
// its OTHER endpoint walks the correct adjacency. DirectionBoth is its own
// reverse.
func reverseDirection(d graph.Direction) graph.Direction {
	switch d {
	case graph.DirectionOutbound:
		return graph.DirectionInbound
	case graph.DirectionInbound:
		return graph.DirectionOutbound
	default:
		return d
	}
}

// adjacentInDirection is the both-endpoints-bound probe, unchanged: does an
// admissible edge connect these two specific nodes the declared way round?
func adjacentInDirection(env *Env, dir graph.Direction, from, to snapshot.NodeID, kinds []snapshot.KindID) (bool, error) {
	switch dir {
	case graph.DirectionOutbound:
		return hasAdjacentEdge(env, from, to, kinds)
	case graph.DirectionInbound:
		return hasAdjacentEdge(env, to, from, kinds)
	case graph.DirectionBoth:
		found, err := hasAdjacentEdge(env, from, to, kinds)
		if err != nil || found {
			return found, err
		}
		return hasAdjacentEdge(env, to, from, kinds)
	default:
		return false, nil
	}
}

// hasKindedNeighbor reports whether src has at least one edge, in dir and of
// an admissible edge kind, to a node carrying every label in nodeKinds (nil
// nodeKinds admitting any node). It stops at the first hit, so the common
// answer on a dense graph costs one edge.
//
// Undirected with labels, `(a)-[:R]-(:Z)`, under dialect.Legacy the neighbour
// must be another node: dawgs v0.x joins the labelled end to either endpoint
// of the edge and requires `(s0.n0).id <> n1.id`, so src's own self-loop is
// no witness. dawgs v1.0 requires the edge to join src and the labelled end
// in either direction (`(s0.n0).id = e0.start_id and n1.id = e0.end_id` or
// the reverse), which src's self-loop does, so under dialect.V1 it counts. An
// unlabelled end is a plain EXISTS over the edges there, and a directed one
// joins the far endpoint only; both count the self-loop under both.
//
// Each edge examined is charged (chargePatternEdge); an exhausted budget
// stops the scan with its error.
func hasKindedNeighbor(env *Env, src snapshot.NodeID, dir graph.Direction, nodeKinds, edgeKinds []snapshot.KindID) (bool, error) {
	otherNodeOnly := dir == graph.DirectionBoth && len(nodeKinds) > 0 && env.Dialect != dialect.V1
	match := func(n snapshot.NodeID, k snapshot.KindID) bool {
		if otherNodeOnly && n == src {
			return false
		}
		return edgeKindOK(edgeKinds, k) && nodeHasAllKinds(env, n, nodeKinds)
	}
	found := false
	var err error
	visit := func(n snapshot.NodeID, k snapshot.KindID, _ uint64) bool {
		if err = chargePatternEdge(env); err != nil {
			return false
		}
		if match(n, k) {
			found = true
			return false
		}
		return true
	}
	if dir == graph.DirectionOutbound || dir == graph.DirectionBoth {
		env.Snap.OutEdges(src, visit)
	}
	if err == nil && !found && (dir == graph.DirectionInbound || dir == graph.DirectionBoth) {
		env.Snap.InEdges(src, visit)
	}
	if err != nil {
		return false, err
	}
	return found, nil
}

// nodeHasAllKinds reports whether n carries every kind in kinds -- Cypher's
// `(n:A:B)` AND semantics. An empty list admits every node.
func nodeHasAllKinds(env *Env, n snapshot.NodeID, kinds []snapshot.KindID) bool {
	if len(kinds) == 0 {
		return true
	}
	have := env.Snap.KindIDsOf(n)
	for _, want := range kinds {
		ok := false
		for _, h := range have {
			if h == want {
				ok = true
				break
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

// hasAdjacentEdge reports whether src has at least one outgoing edge to dst
// whose kind is in kinds (edgeKindOK's own "empty means any" convention,
// reused directly so this file and exec.go's adjacency() never disagree on
// what "kind matches" means): the same (start, end, kind) forward-CSR data
// adjacency() walks to grow a row's candidate set, but read directly here
// as a targeted probe against one already-known (src, dst) pair rather than
// a full candidate enumeration -- a pattern predicate never produces a new,
// unbound row the way a MATCH step's own adjacency walk does, so
// adjacency()'s row-growing machinery does not apply. Each edge examined is
// charged all the same (chargePatternEdge): predicatesAdmit evaluates the
// probe for every candidate.
func hasAdjacentEdge(env *Env, src, dst snapshot.NodeID, kinds []snapshot.KindID) (bool, error) {
	if !env.Snap.Overlay() {
		targets, edgeKinds, _ := env.Snap.Out(src)
		for i, t := range targets {
			if err := chargePatternEdge(env); err != nil {
				return false, err
			}
			if t == dst && edgeKindOK(kinds, edgeKinds[i]) {
				return true, nil
			}
		}
		return false, nil
	}

	found := false
	var err error
	env.Snap.OutEdges(src, func(t snapshot.NodeID, k snapshot.KindID, _ uint64) bool {
		if err = chargePatternEdge(env); err != nil {
			return false
		}
		if t == dst && edgeKindOK(kinds, k) {
			found = true
			return false
		}
		return true
	})
	if err != nil {
		return false, err
	}
	return found, nil
}

// --- EvalValue: scalar/projection context -----------------------------------

// EvalValue evaluates expr to a value in this package's post-JSON value
// model. ok is false only when expr denotes an absent property lookup (or an
// expression that itself bottoms out in one, e.g. tolower() of an absent
// property); a present JSON null is (nil, true, nil), matching PropStore's
// own contract.
func EvalValue(env *Env, row *Row, expr cypher.Expression) (val any, ok bool, err error) {
	switch typed := expr.(type) {
	case nil:
		return nil, false, nil

	case *cypher.Literal:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return env.literalValue(typed)

	case *cypher.Parenthetical:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return EvalValue(env, row, typed.Expression)

	case *cypher.Variable:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return evalVariableValue(env, row, typed)

	case *cypher.PropertyLookup:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return evalPropertyLookup(env, row, typed)

	case *cypher.ListLiteral:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return evalListLiteral(env, row, typed)

	case *cypher.FunctionInvocation:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return evalFunction(env, row, typed)

	case *cypher.ArithmeticExpression:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return evalArithmetic(env, row, typed)

	case *cypher.UnaryAddOrSubtractExpression:
		if typed == nil {
			return nil, false, ErrUnsupported
		}
		return evalUnary(env, row, typed)

	default:
		return nil, false, ErrUnsupported
	}
}

// evalLiteralValue converts a parsed *cypher.Literal into this package's
// value model. The frontend hands string literals to us in Cypher source
// form -- the raw token including surrounding quotes, with escape sequences
// left un-decoded (see cypher.Literal's doc comment in
// dawgs@v0.8.0/cypher/models/cypher/model.go) -- so a string value is
// decoded via decodeCypherStringLiteral first. Integers arrive as int64,
// doubles as float64 (dawgs@v0.8.0 cypher/frontend/literal.go); both become
// float64 here so a literal number compares equal (via ScalarEq/PropEq's
// jsonbEqual) to a PropStore-decoded JSON number regardless of which Go
// numeric type produced it, matching pg's own scale-insensitive numeric
// equality. An integer past 2^53 has no exact float64 -- 9007199254740993
// would become 9007199254740992 and match that stored number, which
// PostgreSQL's exact int8 does not -- so it declines (ErrUnsupported).
func evalLiteralValue(lit *cypher.Literal) (any, bool, error) {
	if lit.Null {
		return nil, true, nil
	}
	switch v := lit.Value.(type) {
	case string:
		s, err := decodeCypherStringLiteral(v)
		if err != nil {
			return nil, false, err
		}
		return s, true, nil
	case int64:
		if v > maxExactInt || v < -maxExactInt {
			return nil, false, ErrUnsupported
		}
		return float64(v), true, nil
	case uint64:
		if v > maxExactInt {
			return nil, false, ErrUnsupported
		}
		return float64(v), true, nil
	case float64:
		return v, true, nil
	case bool:
		return v, true, nil
	default:
		return nil, false, ErrUnsupported
	}
}

// decodeCypherStringLiteral decodes a Cypher string literal from the raw
// source-form token the frontend stores in Literal.Value (surrounding quote
// characters intact, escape sequences un-decoded) into the literal string
// value it denotes.
//
// This is a deliberate port of dawgs@v0.8.0
// cypher/models/pgsql/translate/translator.go's own unexported
// decodeCypherStringLiteral, line for line: that function is what DAWGS'
// own pgsql translator calls on exactly this same raw Literal.Value before
// embedding a string literal into generated SQL, so reproducing it here
// (rather than writing an independent decoder that might disagree on some
// escape) is what makes this package's answer match what pg would have
// computed from the same query text. It is unexported in that package, so it
// cannot be imported directly.
func decodeCypherStringLiteral(raw string) (string, error) {
	if len(raw) < 2 {
		return "", ErrUnsupported
	}
	quote := raw[0]
	if (quote != '\'' && quote != '"') || raw[len(raw)-1] != quote {
		return "", ErrUnsupported
	}

	body := raw[1 : len(raw)-1]
	var b strings.Builder
	b.Grow(len(body))

	for i := 0; i < len(body); i++ {
		if body[i] != '\\' {
			b.WriteByte(body[i])
			continue
		}
		if i+1 >= len(body) {
			return "", ErrUnsupported
		}
		switch c := body[i+1]; c {
		case '\\', '\'', '"':
			b.WriteByte(c)
			i++
		case 'b', 'B':
			b.WriteByte('\b')
			i++
		case 'f', 'F':
			b.WriteByte('\f')
			i++
		case 'n', 'N':
			b.WriteByte('\n')
			i++
		case 'r', 'R':
			b.WriteByte('\r')
			i++
		case 't', 'T':
			b.WriteByte('\t')
			i++
		default:
			return "", ErrUnsupported
		}
	}
	return b.String(), nil
}

// evalVariableValue evaluates a bare Variable used as a value (as opposed to
// via a PropertyLookup): a scalar binding (e.g. from a future UNWIND) wins
// first if present, then a node variable materializes to its full property
// map (the shape a Cypher RETURN n would need). Edge and path variables have
// no defined "materialize as a value" shape here (no edge-property store
// exists in the snapshot, and no path type existed when this was written),
// so both are ErrUnsupported for now.
func evalVariableValue(env *Env, row *Row, v *cypher.Variable) (any, bool, error) {
	if val, ok := row.Scalar(v.Symbol); ok {
		return val, true, nil
	}
	if nodeID, ok := row.Node(v.Symbol); ok {
		return env.Snap.PropNodeMap(nodeID), true, nil
	}
	return nil, false, ErrUnsupported
}

// evalPropertyLookup evaluates `atom.prop`. Two atom shapes are recognized:
// datetime().epochseconds/.epochmillis (see below), and a plain node
// variable's property, read from Snap.Props. An edge variable's property
// lookup is ErrUnsupported: the snapshot's PropStore only models node
// property bags (see props.go), and nothing in this package's supported
// query set calls for relationship properties, so there is nowhere to read r.prop from yet.
func evalPropertyLookup(env *Env, row *Row, pl *cypher.PropertyLookup) (any, bool, error) {
	atom := unwrapParens(pl.Atom)

	if fi, isFunc := atom.(*cypher.FunctionInvocation); isFunc && fi != nil && strings.ToLower(fi.Name) == cypher.DateTimeFunction {
		return evalDateTimeComponent(env, pl.Symbol)
	}

	v, isVar := atom.(*cypher.Variable)
	if !isVar || v == nil {
		return nil, false, ErrUnsupported
	}

	if nodeID, ok := row.Node(v.Symbol); ok {
		// Resolved BY NAME, deliberately, rather than through the
		// PropIDByName+PropValue pair: a PropID only ever names something the
		// BASE snapshot's own PropStore interned at load time, so a property
		// name that first appears in a delta segment -- a brand-new key a
		// written-through update added to a node -- has no PropID at all and
		// would read back as absent (View.PropIDByName's own doc). Resolving
		// by name answers correctly for both, and costs the same single map
		// lookup on the base path.
		val, ok := env.Snap.PropValueByName(nodeID, pl.Symbol)
		return val, ok, nil
	}

	if _, ok := row.Edge(v.Symbol); ok {
		return nil, false, ErrUnsupported
	}

	return nil, false, ErrUnsupported
}

// evalDateTimeComponent implements datetime().epochseconds/.epochmillis:
// the only two ITTC (instant-type/temporal-component) accessors this
// package supports, since the gate is expected to reject any other
// datetime() component at plan time (before it ever reaches this
// evaluator). Both derive from Env.Now, fixed once per query.
//
// Numeric representation note: dawgs renders these as `extract(epoch from
// now())::numeric` (times 1000 for millis), a numeric with the transaction
// clock's microseconds, where this returns whole seconds/millis as a
// float64. Inside WHERE that difference is invisible -- the value is only
// compared against or combined with other numbers, and the engine's clock
// is not pg's transaction clock to begin with -- but as a projected column
// the type and digits would be, so Plan declines that shape
// (projectionTypingOK). Why float64 and not an integer type: this package's
// value model (value.go's own doc comment) is "every JSON number is
// float64", which is what lets a single set of primitives (ScalarEq/PropEq/
// OrderCompare/In, all value.go code that only type-switches on float64)
// work uniformly over every numeric value regardless of where it came from.
// Handing back a literal Go int64 here would silently opt these two
// accessors out of that model --
// e.g. `n.lastlogontimestamp < (datetime().epochseconds - (60 * 86400))`,
// one of this package's own named test scenarios, requires the epochseconds
// value to flow through evalArithmetic and then OrderCompare, both of which
// only recognize float64. So this returns float64, trading away exact int64
// precision above 2^53 (~9e15) for internal consistency; Unix epoch
// seconds/millis are nowhere near that range within any plausible use of
// this system, so nothing meaningful is lost in practice.
func evalDateTimeComponent(env *Env, symbol string) (any, bool, error) {
	switch strings.ToLower(symbol) {
	case cypher.ITTCEpochSeconds:
		return float64(env.Now.Unix()), true, nil
	case cypher.ITTCEpochMilliseconds:
		return float64(env.Now.UnixMilli()), true, nil
	default:
		return nil, false, ErrUnsupported
	}
}

// evalListLiteral evaluates each element of a ListLiteral via EvalValue. An
// absent element (only possible if a list literal somehow embedded a
// property lookup, e.g. `[n.a, n.b]`) is represented as JSON null in the
// resulting slice -- there is no per-element presence flag in a materialized
// list's own value-model shape (a []any element is always "present", it can
// just be nil).
func evalListLiteral(env *Env, row *Row, list *cypher.ListLiteral) (any, bool, error) {
	out := make([]any, 0, len(*list))
	for _, e := range *list {
		v, ok, err := EvalValue(env, row, e)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			v = nil
		}
		out = append(out, v)
	}
	return out, true, nil
}

// evalFunction dispatches a FunctionInvocation by its lower-cased name,
// mirroring pg (Cypher function names are case-insensitive; DAWGS' own
// translator lower-cases before matching against the same
// cypher.XxxFunction name constants used below -- see
// dawgs@v0.8.0/cypher/models/cypher/functions.go). Any function not in the
// package's supported list is ErrUnsupported: the future gate is expected to
// have already rejected it (or, for size(string) specifically, to delegate
// the whole query to pg instead -- see evalSizeFunction).
func evalFunction(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	switch strings.ToLower(fi.Name) {
	case cypher.IdentityFunction:
		return evalIDFunction(env, row, fi)
	case cypher.NodeLabelsFunction:
		return evalLabelsFunction(env, row, fi)
	case cypher.EdgeTypeFunction:
		return evalTypeFunction(env, row, fi)
	case cypher.ToLowerFunction:
		return evalCaseFunction(env, row, fi, false)
	case cypher.ToUpperFunction:
		return evalCaseFunction(env, row, fi, true)
	case cypher.CoalesceFunction:
		return evalCoalesce(env, row, fi)
	case cypher.ListSizeFunction:
		return evalSizeFunction(env, row, fi)
	case cypher.StringSplitToArrayFunction:
		return evalSplitFunction(env, row, fi)
	default:
		return nil, false, ErrUnsupported
	}
}

// singleVariableArg extracts fi's sole argument as a *cypher.Variable, for
// the functions (id, labels, type) that only ever take one bare pattern
// variable.
func singleVariableArg(fi *cypher.FunctionInvocation) (*cypher.Variable, bool) {
	if len(fi.Arguments) != 1 {
		return nil, false
	}
	v, isVar := unwrapParens(fi.Arguments[0]).(*cypher.Variable)
	if !isVar || v == nil {
		return nil, false
	}
	return v, true
}

// evalIDFunction implements id(): a node variable's id is its database node
// id (Snap.GraphIDs[dense id]); an edge variable's id is its database edge
// id (Snap.OutEdgeIDs[forward slot]).
//
// Numeric representation note (a deliberate deviation): id() is naturally
// read as returning "int64". This evaluator
// instead returns float64, deliberately keeping id() inside this package's
// one uniform numeric representation -- value.go's doc comment states the
// value model is "exactly one of nil, string, float64, bool, []any, or
// map[string]any", and every comparison/arithmetic primitive in that file
// (ScalarEq, PropEq, OrderCompare, In, jsonbEqual) type-switches on float64
// for numbers, with no int64 case. Returning a real int64 here would make
// `WHERE id(n) = 5` silently fail (jsonbEqual's default case returns false
// for an unrecognized dynamic type, since int64 isn't float64) and would
// make id(n) unusable in arithmetic -- caught concretely by this package's
// own `datetime().epochseconds - ...` test scenario needing the same
// treatment.
// So id() and datetime()'s epoch accessors both normalize to float64,
// trading exact precision above 2^53 (~9e15) for correctness everywhere
// else in the package; no realistic BloodHound database id gets close to
// that range.
func evalIDFunction(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	v, ok := singleVariableArg(fi)
	if !ok {
		return nil, false, ErrUnsupported
	}
	if nodeID, ok := row.Node(v.Symbol); ok {
		return float64(env.Snap.GraphID(nodeID)), true, nil
	}
	if edgeRef, ok := row.Edge(v.Symbol); ok {
		return float64(edgeRef.DatabaseID(env.Snap)), true, nil
	}
	return nil, false, ErrUnsupported
}

// evalLabelsFunction implements labels(n): the node's kind ids, resolved to
// names via Snap.Kinds, in the same order they appear in the node's own
// kind_ids slice (Snap.NodeKinds[lo:hi]) -- no sorting or deduplication, so
// the result's order matches whatever order the node was originally built
// with (see snapshot.Builder.AddNode's kinds argument).
func evalLabelsFunction(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	v, ok := singleVariableArg(fi)
	if !ok {
		return nil, false, ErrUnsupported
	}
	nodeID, ok := row.Node(v.Symbol)
	if !ok {
		return nil, false, ErrUnsupported
	}

	kinds := env.Snap.KindIDsOf(nodeID)
	out := make([]any, 0, len(kinds))
	for _, k := range kinds {
		if name, found := env.Snap.Kinds().Name(k); found {
			out = append(out, name)
		}
	}
	return out, true, nil
}

// evalTypeFunction implements type(r): the edge's single kind, resolved to
// its name via Snap.Kinds.
func evalTypeFunction(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	v, ok := singleVariableArg(fi)
	if !ok {
		return nil, false, ErrUnsupported
	}
	edgeRef, ok := row.Edge(v.Symbol)
	if !ok {
		return nil, false, ErrUnsupported
	}
	name, found := env.Snap.Kinds().Name(edgeRef.Kind(env.Snap))
	if !found {
		return nil, false, ErrUnsupported
	}
	return name, true, nil
}

// evalCaseFunction implements toLower()/toUpper() per the controller's
// amendment to the original brief: these serve STRING values only. An
// absent property, or a *present* JSON null, is NULL (ok=false) -- JSON null
// is explicitly carved out from the "present non-string" error case below,
// since pg's `->>` extraction of a JSON null is itself SQL NULL, not a
// non-string value to choke on. Any other present non-string (a number,
// bool, array, or object) is ErrRuntimeCast: reproducing pg's own
// lower()/upper() applied to a non-text `->>` rendering would require
// reproducing pg's numeric/boolean text rendering in Go, which this package
// declines to do for the same reason value.go's StringPredicate declines to
// (see its doc comment) -- so the caller bails to delegation instead of
// risking a silently-wrong answer.
//
// A string is mapped by Go's tables, which are PostgreSQL's only so far as
// env.CaseMapping vouches for them (caseMappingServed); a mapping it does
// not cover -- any, under CaseMappingNone; a non-ASCII one under
// CaseMappingASCII; one with a character Unicode 14.0 had not assigned under
// CaseMappingUnicode -- is ErrCaseMapping, and the query declines. Only the
// values the evaluator actually maps are checked, which is enough: a value
// it never computes cannot be in its answer.
func evalCaseFunction(env *Env, row *Row, fi *cypher.FunctionInvocation, upper bool) (any, bool, error) {
	if len(fi.Arguments) != 1 {
		return nil, false, ErrUnsupported
	}
	val, ok, err := EvalValue(env, row, fi.Arguments[0])
	if err != nil {
		return nil, false, err
	}
	if !ok || val == nil {
		return nil, false, nil
	}
	s, isString := val.(string)
	if !isString {
		return nil, false, ErrRuntimeCast
	}
	mapped := strings.ToLower(s)
	if upper {
		mapped = strings.ToUpper(s)
	}
	if !caseMappingServed(env.CaseMapping, s, mapped) {
		return nil, false, ErrCaseMapping
	}
	return mapped, true, nil
}

// evalCoalesce implements coalesce() as dawgs translates it, which is NOT a
// plain "first non-null jsonb value": every property argument is extracted as
// `->>` TEXT and cast to the type of the call's literal arguments --
// `coalesce(n.x, 0)` is `coalesce((properties ->> 'x')::int8, 0)::int8`,
// `coalesce(n.x, 'none')` is `coalesce(properties ->> 'x', 'none')::text`,
// and with no literal at all the result is the text. So the number 5 under a
// string default is '5', the string '5' under a numeric default is 5, and a
// value the cast rejects is a PostgreSQL error. Returning the raw jsonb
// value, as this once did, made `coalesce(n.x, 'none') = '5'` miss a numeric
// 5 and `coalesce(n.x, 0) = 5` miss a string '5'. That is dawgs v0.x; v1.0
// does return the raw jsonb value (evalCoalesceV1).
//
// coalesceCastKind (checked at plan time too) admits only property lookups
// and literals of one kind; anything else, and any value this cannot cast
// exactly as pg would, declines.
func evalCoalesce(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	kind, ok := coalesceCastKind(fi)
	if !ok {
		return nil, false, ErrUnsupported
	}
	return evalCoalesceAs(env, row, fi, kind)
}

// evalCoalesceAs is evalCoalesce with the cast kind supplied by the caller:
// the kind of the call itself for evalCoalesce, or -- for an untyped call,
// which dawgs types by its context (untypedCoalesce) -- the kind of the
// literal it is compared against. The caller has already checked fi's shape
// with coalesceCastKind.
//
// Under dialect.V1 there is no cast to apply: see evalCoalesceV1.
func evalCoalesceAs(env *Env, row *Row, fi *cypher.FunctionInvocation, kind coalesceKind) (any, bool, error) {
	if env.Dialect == dialect.V1 {
		return evalCoalesceV1(env, row, fi)
	}
	for _, arg := range fi.Arguments {
		if lit, isLit := asLiteral(arg); isLit {
			val, _, err := evalLiteralValue(lit)
			if err != nil {
				return nil, false, err
			}
			return val, true, nil
		}
		val, ok, err := EvalValue(env, row, arg)
		if err != nil {
			return nil, false, err
		}
		if !ok || val == nil {
			continue
		}
		text, present := jsonText(val)
		if !present {
			// A list or object: `->>` renders its JSON source, whose exact
			// spelling (spacing, key order, number format) this package does
			// not reproduce.
			return nil, false, ErrUnsupported
		}
		cast, err := castTextAs(text, kind)
		if err != nil {
			return nil, false, err
		}
		return cast, true, nil
	}
	return nil, false, nil
}

// evalCoalesceV1 implements coalesce() as dawgs v1.0 translates it, over
// jsonb, in every position (RETURN, WITH, a comparison):
//
//	coalesce(nullif(nullif(properties -> 'x', 'null'::jsonb), 'null'::jsonb),
//	         nullif(to_jsonb('none'::text), 'null'::jsonb))::jsonb
//
// Absent and JSON null both drop out, and the first argument left is the
// answer as stored -- the number 0 under a string default is the number 0,
// a list is the list -- with no cast to the literal's type; a literal is
// to_jsonb of itself. The column is jsonb, so the engine types its numbers
// as dawgs v1.0's codec does.
//
// One answer has no faithful value here: an integral float literal. dawgs
// writes 2.0 as `to_jsonb(2.0::numeric + 0.0)`, the jsonb 2.0, which the
// codec decodes as a float64 by its spelling; the value model holds the
// float64 2, which a jsonb column gives back as the integer 2. So choosing
// one declines. (A property holding 2.0 is refused at plan time:
// View.NumbersCanonical.)
func evalCoalesceV1(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	for _, arg := range fi.Arguments {
		if lit, isLit := asLiteral(arg); isLit {
			val, _, err := evalLiteralValue(lit)
			if err != nil {
				return nil, false, err
			}
			if f, isFloat := lit.Value.(float64); isFloat && f == math.Trunc(f) {
				return nil, false, ErrUnsupported
			}
			return val, true, nil
		}
		val, ok, err := EvalValue(env, row, arg)
		if err != nil {
			return nil, false, err
		}
		if !ok || val == nil {
			continue
		}
		return val, true, nil
	}
	return nil, false, nil
}

// coalesceKind is the SQL type dawgs gives a coalesce() call.
type coalesceKind uint8

const (
	coalesceText coalesceKind = iota
	coalesceInt8
	coalesceFloat8
	coalesceBool
)

// coalesceCastKind reports the type dawgs casts a coalesce() call to, and
// whether this package can evaluate the call at all: every argument must be
// a bare property lookup or a non-null literal, and the literals must agree
// on one kind (pg rejects a mix at translation time). No literal means text.
func coalesceCastKind(fi *cypher.FunctionInvocation) (coalesceKind, bool) {
	if fi == nil || len(fi.Arguments) == 0 {
		return 0, false
	}
	kind, seen := coalesceText, false
	for _, arg := range fi.Arguments {
		if lit, isLit := asLiteral(arg); isLit {
			k, ok := literalCastKind(lit)
			if !ok {
				return 0, false
			}
			if seen && k != kind {
				return 0, false
			}
			kind, seen = k, true
			continue
		}
		pl, isProp := unwrapParens(arg).(*cypher.PropertyLookup)
		if !isProp || pl == nil {
			return 0, false
		}
		if v, isVar := unwrapParens(pl.Atom).(*cypher.Variable); !isVar || v == nil {
			return 0, false
		}
	}
	return kind, true
}

// literalCastKind is the SQL type dawgs gives a non-null literal: text for a
// string, int8 for an integer, float8 for a float, bool for a boolean.
func literalCastKind(lit *cypher.Literal) (coalesceKind, bool) {
	if lit == nil || lit.Null {
		return 0, false
	}
	switch lit.Value.(type) {
	case string:
		return coalesceText, true
	case int64, uint64:
		return coalesceInt8, true
	case float64:
		return coalesceFloat8, true
	case bool:
		return coalesceBool, true
	}
	return 0, false
}

// untypedCoalesce reports whether expr, exactly as written -- parentheses
// NOT unwrapped -- is a coalesce() call with no literal argument, only
// property lookups (`coalesce(n.a, n.b)`). dawgs gives such a call no type of
// its own. As the immediate operand of a comparison or arithmetic operator
// it takes the OTHER operand's type (applyTypeFunctionLikeTypeHints):
// `coalesce(n.a, n.b) = 1` is `coalesce(p ->> 'a', p ->> 'b')::int8 = 1`,
// `= true` casts to bool, `= '1'` to text. Parenthesised it takes nothing
// and stays text, so `(coalesce(n.a, n.b)) = 1` is `text = integer`, which
// PostgreSQL rejects outright -- hence the exact, unwrapped match here.
func untypedCoalesce(expr cypher.Expression) (*cypher.FunctionInvocation, bool) {
	fi, ok := expr.(*cypher.FunctionInvocation)
	if !ok || fi == nil || !strings.EqualFold(fi.Name, cypher.CoalesceFunction) {
		return nil, false
	}
	if _, ok := coalesceCastKind(fi); !ok {
		return nil, false
	}
	for _, arg := range fi.Arguments {
		if _, isLit := asLiteral(arg); isLit {
			return nil, false
		}
	}
	return fi, true
}

// CoalesceIsInt8 reports whether expr is a coalesce() call dawgs types as
// int8 -- the one coalesce result whose projected Go type (int64) differs
// from this package's float64 number model.
func CoalesceIsInt8(expr cypher.Expression) bool {
	fi, ok := unwrapParens(expr).(*cypher.FunctionInvocation)
	if !ok || fi == nil || !strings.EqualFold(fi.Name, cypher.CoalesceFunction) {
		return false
	}
	kind, ok := coalesceCastKind(fi)
	return ok && kind == coalesceInt8
}

var (
	pgInt8Text   = regexp.MustCompile(`^[+-]?[0-9]+$`)
	pgFloat8Text = regexp.MustCompile(`^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$`)
)

// parseFloat8Text parses a spelling pgFloat8Text admits the way PostgreSQL's
// float8in does, failing (ErrRuntimeCast) wherever float8in raises "is out of
// range for type double precision". strconv.ParseFloat reports an overflow,
// but rounds an underflow to zero without an error -- '1e-400' and '2e-324'
// both come back as 0 -- where float8in refuses any zero it did not read as a
// zero: a mantissa with a non-zero digit. A denormal survives both ('1e-310').
func parseFloat8Text(text string) (float64, error) {
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, ErrRuntimeCast
	}
	if f == 0 && nonZeroMantissa(text) {
		return 0, ErrRuntimeCast
	}
	return f, nil
}

// nonZeroMantissa reports whether a decimal spelling has a non-zero digit
// before its exponent, if any.
func nonZeroMantissa(text string) bool {
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == 'e' || c == 'E':
			return false
		case c >= '1' && c <= '9':
			return true
		}
	}
	return false
}

// castTextAs casts a `->>` text value to kind the way PostgreSQL's input
// functions would, accepting only the spellings it is certain pg accepts
// identically. Anything else is ErrRuntimeCast: pg would either raise the
// same error or accept a spelling this does not model (' 5', '1_000',
// 'yes'), and declining is correct in both cases.
func castTextAs(text string, kind coalesceKind) (any, error) {
	switch kind {
	case coalesceText:
		return text, nil
	case coalesceInt8:
		if !pgInt8Text.MatchString(text) {
			return nil, ErrRuntimeCast
		}
		// Past maxExactInt the float64 value model would round the integer,
		// and a comparison could then match a neighbour: declined, as
		// castPropertyForOrder does.
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || n > maxExactInt || n < -maxExactInt {
			return nil, ErrRuntimeCast
		}
		return float64(n), nil
	case coalesceFloat8:
		if !pgFloat8Text.MatchString(text) {
			return nil, ErrRuntimeCast
		}
		f, err := parseFloat8Text(text)
		if err != nil {
			return nil, err
		}
		return f, nil
	case coalesceBool:
		switch text {
		case "true":
			return true, nil
		case "false":
			return false, nil
		}
		return nil, ErrRuntimeCast
	}
	return nil, ErrUnsupported
}

// evalSizeFunction implements size(list-property) -> list length, returned
// as a float64 -- NOT a Go int32 -- because this package's entire value
// model is float64-only for numbers (see value.go's doc comment: "exactly
// one of nil, string, float64, bool, []any, or map[string]any"). Every
// comparison/arithmetic primitive this evaluator routes through
// (ScalarEq/PropEq/OrderCompare/In, and evalArithmetic's own float64 type
// assertions) type-switches on float64 with no int32 case, so a bare int32
// result here would silently break `WHERE size(n.spns) = 3`,
// `size(n.spns) > 2`, and `size(n.spns) IN [3, 4]` -- each would compare an
// int32 against a float64 literal and always come out false/no-match rather
// than erroring loudly. The serve layer converts a bare, top-level size()
// result at the output boundary (engine's projectionValueKindsAs): to the
// int32 of dawgs v0.x's `jsonb_array_length(...)::int`, or to the int64 of
// dawgs v1.0's `cypher_size(...)::int8` -- this function's job is only to
// make size() compose correctly with every other primitive inside
// WHERE/comparison/arithmetic evaluation, which requires float64 here.
//
// size() of a string is a different pg rendering (character length, not
// array length) that this evaluator does not attempt to
// reproduce -- the future gate is expected to route
// size(<string-typed operand>) to delegation at plan time rather than ever
// construct a call this function would see, so a non-list, non-absent
// argument here is ErrUnsupported rather than a silent wrong answer.
//
// That is dialect.Legacy. Under dialect.V1 dawgs lowers size() to
// cypher_size(), which answers a JSON null (NULL) and a string (its character
// count) too: cypherSizeV1. The planner admits only a property argument
// (checkFunction), whose SQL that is.
func evalSizeFunction(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	if len(fi.Arguments) != 1 {
		return nil, false, ErrUnsupported
	}
	val, ok, err := EvalValue(env, row, fi.Arguments[0])
	if err != nil {
		return nil, false, err
	}
	if env.Dialect == dialect.V1 {
		return cypherSizeV1(val, ok)
	}
	if !ok {
		// Absent: pg's `->` yields SQL NULL and jsonb_array_length(NULL)
		// is NULL, so NULL here matches.
		return nil, false, nil
	}
	if val == nil {
		// Present, and the value is JSON null -- a different thing from
		// absent, and PropStore keeps them apart. pg's `-> 'k'` yields
		// 'null'::jsonb rather than SQL NULL for this row, and
		// jsonb_array_length('null'::jsonb) raises "cannot get array
		// length of a scalar", which aborts the whole delegated query.
		// Answering NULL would quietly drop a row (or emit a column)
		// PostgreSQL never produces at all, so the query delegates and
		// fails the same way stock BloodHound does.
		return nil, false, ErrRuntimeCast
	}
	list, isList := val.([]any)
	if !isList {
		return nil, false, ErrUnsupported
	}
	return float64(len(list)), true, nil
}

// evalSplitFunction implements split(str, sep) -> []any of string, as
// PostgreSQL's string_to_array(str, sep), which is what dawgs emits. An
// absent/null str yields NULL; an absent/null separator does NOT --
// string_to_array(str, NULL) splits str into its characters, so `'a' IN
// split(n.s, n.sep)` matches 'abc' when the node carries no sep. Any other
// non-string operand is ErrRuntimeCast (the same reasoning as
// evalCaseFunction: no local pg-text-rendering reproduction for non-string
// JSON values).
func evalSplitFunction(env *Env, row *Row, fi *cypher.FunctionInvocation) (any, bool, error) {
	if len(fi.Arguments) != 2 {
		return nil, false, ErrUnsupported
	}
	sVal, sOk, err := EvalValue(env, row, fi.Arguments[0])
	if err != nil {
		return nil, false, err
	}
	sepVal, sepOk, err := EvalValue(env, row, fi.Arguments[1])
	if err != nil {
		return nil, false, err
	}
	if !sOk || sVal == nil {
		return nil, false, nil
	}
	s, isString := sVal.(string)
	if !isString {
		return nil, false, ErrRuntimeCast
	}
	if !sepOk || sepVal == nil {
		out := make([]any, 0, len(s))
		for _, r := range s {
			out = append(out, string(r))
		}
		return out, true, nil
	}
	sep, sepIsString := sepVal.(string)
	if !sepIsString {
		return nil, false, ErrRuntimeCast
	}

	// PostgreSQL's string_to_array, which is what dawgs emits for split(),
	// disagrees with strings.Split on both degenerate inputs, and empty
	// string properties are ordinary in BloodHound data:
	//
	//	string_to_array('', ',')     -> {}        strings.Split -> [""]
	//	string_to_array('abc', '')   -> {abc}     strings.Split -> [a b c]
	//
	// The first one changes rows, not just values: `'' IN split(n.s, ',')`
	// is true for the Go result and false for PostgreSQL's empty array.
	switch {
	case s == "":
		return []any{}, true, nil
	case sep == "":
		return []any{s}, true, nil
	}

	parts := strings.Split(s, sep)
	out := make([]any, len(parts))
	for i, p := range parts {
		out[i] = p
	}
	return out, true, nil
}

// evalArithmetic implements +, -, *, /, % over numbers, folding left to
// right across an ArithmeticExpression's chained Partials the same way
// evalComparison folds a chained Comparison.
//
// Alongside the runtime accumulator (cur/curOk), this also folds curKind --
// the STATIC addOperandKind (see classifyAddOperand) of whatever cur
// currently represents -- purely from the AST shapes involved, never from
// what anything evaluates to. curKind starts at classifyAddOperand(ae.Left)
// and is refolded after every step via nextAddKind: any non-`+` operator
// always produces a definite number (addOther), and a `+` step itself
// produces addStaticText exactly when applyAdd took its concatenation
// branch (see nextAddKind's own doc) -- so a chain like `'a' + n.b + n.c`
// still concatenates all the way through, matching how pg's own nested
// BinaryExpression tree would carry a Text type forward once the first `+`
// resolves to one.
func evalArithmetic(env *Env, row *Row, ae *cypher.ArithmeticExpression) (any, bool, error) {
	val, ok, _, err := evalArithmeticTyped(env, row, ae)
	return val, ok, err
}

// evalArithmeticTyped is evalArithmetic, returning also the PostgreSQL type
// of the result (sqlnum.go): each numeric step is computed with the
// semantics of the type PostgreSQL resolves it to -- an int4 or int8 step in
// exact integers, overflowing into the error PostgreSQL raises -- and that
// type is what the next step, or the step this one is an operand of,
// combines with.
func evalArithmeticTyped(env *Env, row *Row, ae *cypher.ArithmeticExpression) (any, bool, sqlNum, error) {
	cur, curOk, curType, err := evalOperandTyped(env, row, ae.Left)
	if err != nil {
		return nil, false, sqlNumNone, err
	}
	curKind := classifyAddOperand(ae.Left)
	// dawgs' inferred type of the value folded so far -- what it casts a
	// property on the other side of the next step to.
	_, curHint := operandTyping(ae.Left)
	for i, partial := range ae.Partials {
		if partial == nil {
			return nil, false, sqlNumNone, ErrUnsupported
		}
		rVal, rOk, rType, err := evalOperandTyped(env, row, partial.Right)
		if err != nil {
			return nil, false, sqlNumNone, err
		}
		rKind := classifyAddOperand(partial.Right)
		_, rHint := operandTyping(partial.Right)
		numeric := partial.Operator != cypher.OperatorAdd ||
			(curKind != addStaticText && rKind != addStaticText && (curKind != addPropertyLookup || rKind != addPropertyLookup))
		if numeric {
			// dawgs casts a plain property operand of a numeric step to the
			// type it infers for its partner (hintCast) -- `n.v + 1` is
			// `(p ->> 'v')::int8 + 1`, `n.v + size(n.l)` `(p ->> 'v')::int
			// + ...`, float8 next to a float literal -- so the stored value
			// is cast as PostgreSQL casts it: the string '5' is 5, and 5.5
			// under int8 (or 3000000000 under int) is a pg error that
			// declines here rather than quietly computing. A concatenation
			// keeps the text, and so does `+` of two properties, which dawgs
			// concatenates.
			if i == 0 && partial.Operator != cypher.OperatorAdd && isPlainPropertyLookup(ae.Left) && isPlainPropertyLookup(partial.Right) {
				// `text * text`: PostgreSQL has no such operator. Plan
				// rejects the shape (checkArithmetic); declined defensively.
				return nil, false, sqlNumNone, ErrUnsupported
			}
			if i == 0 && isPlainPropertyLookup(ae.Left) {
				if cur, curType, err = castPropertyForPartner(cur, rHint); err != nil {
					return nil, false, sqlNumNone, err
				}
				curHint = rHint
			}
			if isPlainPropertyLookup(partial.Right) {
				if rVal, rType, err = castPropertyForPartner(rVal, curHint); err != nil {
					return nil, false, sqlNumNone, err
				}
				rHint = curHint
			}
			curHint = combineHints(curHint, rHint)
		} else {
			curHint = hintOther
		}
		cur, curOk, curType, err = applyArithmetic(curType, cur, curOk, curKind, partial.Operator, rType, rVal, rOk, rKind)
		if err != nil {
			return nil, false, sqlNumNone, err
		}
		curKind = nextAddKind(partial.Operator, curKind, rKind)
	}
	return cur, curOk, curType, nil
}

// castPropertyForPartner casts a plain property operand's value the way
// dawgs casts it next to a partner of hint h, returning the value and the
// PostgreSQL type of the cast. A partner dawgs infers no type for leaves the
// property text, which PostgreSQL cannot compute with (checkArithmetic
// rejects the shape; declined defensively).
func castPropertyForPartner(v any, h dawgsHint) (any, sqlNum, error) {
	t, ok := hintCast(h)
	if !ok {
		return nil, sqlNumNone, ErrUnsupported
	}
	c, err := castPropertyAs(v, t)
	return c, t, err
}

// evalOperandTyped evaluates one arithmetic operand together with its
// PostgreSQL type: a nested arithmetic expression or sign carries the type
// its own steps resolved to, a WITH alias the type of the constant it holds
// (valueSQLNum), and anything else the type its SQL fixes (leafSQLNum) -- a
// plain property none, since that is the cast its step gives it.
func evalOperandTyped(env *Env, row *Row, expr cypher.Expression) (any, bool, sqlNum, error) {
	switch e := unwrapParens(expr).(type) {
	case *cypher.ArithmeticExpression:
		if e != nil {
			return evalArithmeticTyped(env, row, e)
		}
	case *cypher.UnaryAddOrSubtractExpression:
		if e != nil {
			return evalUnaryTyped(env, row, e)
		}
	case *cypher.Variable:
		val, ok, err := EvalValue(env, row, expr)
		return val, ok, valueSQLNum(val), err
	}
	val, ok, err := EvalValue(env, row, expr)
	return val, ok, leafSQLNum(expr), err
}

// addOperandKind classifies one `+` operand by its STATIC AST shape --
// never by what it evaluates to -- mirroring the analysis pg's own
// translator performs on the *unevaluated* expression tree before ever
// running the query (dawgs@v0.8.0 cypher/models/pgsql/translate/
// expression.go's rewriteBinaryExpression/isConcatenationOperation, and
// hinting.go's InferExpressionType/GetTypeHint, which is how pg arrives at
// each operand's static pgsql.DataType in the first place). See applyAdd's
// own doc for the full investigation this replaces (a prior version of
// this evaluator sniffed *runtime* operand types instead, which answers a
// different question than pg's and was confirmed to disagree with it: `n.
// score + n.score` over two numeric properties served a numeric 84 where
// pg -- which types two raw property lookups as concatenation
// unconditionally, regardless of what they hold -- returns "4242").
type addOperandKind int

const (
	// addOther is any operand pg would statically type as something other
	// than Text and other than an untyped/unresolvable operand: a numeric
	// or boolean literal, an arithmetic sub-expression, id()/datetime()'s
	// epoch accessors, or any other function call this evaluator supports
	// that isn't specifically called out below. Treated as "not statically
	// Text, and not a property lookup" by applyAdd/nextAddKind below.
	addOther addOperandKind = iota

	// addStaticText is any operand pg statically types as Text: a string
	// literal, or a call to one of the text-returning functions this
	// evaluator itself implements -- toLower()/toUpper()/type(), all
	// emitted as `CastType: pgsql.Text` FunctionCalls by dawgs' own
	// translation (cypher/models/pgsql/translate/function.go).
	addStaticText

	// addPropertyLookup is a bare `atom.prop` read of a node's own
	// property: a raw jsonb access pg cannot statically type at all
	// (InferExpressionType's OperatorPropertyLookup/OperatorJSONField case
	// answers pgsql.UnknownDataType). checkArithmetic (plan.go) rejects a
	// `+` where BOTH operands classify this way at plan time -- pg's own
	// rule concatenates that shape unconditionally, which this evaluator
	// cannot safely reproduce without rendering an arbitrary JSON scalar
	// exactly as pg's jsonb `->>` operator does (see applyAdd's doc) -- so
	// by the time applyAdd runs against any query Plan actually accepted,
	// at most one operand of the chain's first `+` is ever this kind.
	addPropertyLookup

	// addUnresolved is a coalesce() call none of whose arguments carry a
	// pg-known type -- e.g. `coalesce(n.a, n.b)`, every argument a bare
	// property lookup (see classifyCoalesceOperand's doc for the full
	// derivation against dawgs' translateCoalesceFunction). This is
	// deliberately NOT the same bucket as addPropertyLookup, even though
	// both ultimately trace back to "pg has no static type for this":
	// a bare property lookup's safety depends on what it's paired with in
	// the SAME `+` (rewritePropertyLookupOperands casts it to match a
	// known-typed partner -- see checkArithmetic's doc), but an unresolved
	// coalesce's own arguments were ALREADY rewritten (or, here, left
	// unrewritten) by translateCoalesceFunction before the outer `+` is
	// ever reached, entirely independent of whatever it's added to -- so
	// pairing it with a known-typed operand does not rescue it the way it
	// rescues a bare property lookup. checkArithmetic (plan.go) rejects a
	// `+` with an addUnresolved operand UNLESS the other operand is
	// addStaticText (the one case pg itself resolves unconditionally, Text
	// winning regardless of the other side -- see isConcatenationOperation).
	addUnresolved
)

// classifyAddOperand inspects expr's own AST shape (after unwrapping any
// Parentheticals) to produce one addOperandKind. Shared, unmodified, by
// checkArithmetic (plan.go, the plan-time rejects) and evalArithmetic/
// applyAdd here (the eval-time concat-vs-numeric dispatch), so the two can
// never disagree about which bucket one operand falls into.
//
// # Audit: every classifyAddOperand call site's actual pg static type
//
// A follow-up review of this function's original coalesce() handling (see
// classifyCoalesceOperand's own doc for the fix itself) asked for every
// OTHER function this evaluator recognizes to be re-verified directly
// against dawgs@v0.8.0's translator, not assumed from this function's own
// prior comments. Each row below cites the exact dawgs function.go case
// that fixes the operand's CastType (or, for coalesce, derives it), and
// notes whether a classification gap here could ever surface as a served,
// WRONG value (as opposed to a spurious-but-harmless decline):
//
//   - id()            pgsql.Int8, a known non-Text type (IdentityFunction
//     case, translateFunction: `CompoundIdentifier{..., ColumnID}`, and
//     InferExpressionType's own CompoundIdentifier/ColumnID case). addOther
//     is correct. evalIDFunction always returns a Go float64 -- consistent.
//   - toLower()/toUpper()  pgsql.Text (ToLowerFunction/ToUpperFunction
//     cases, both `CastType: pgsql.Text`). addStaticText is correct,
//     unchanged.
//   - type()          pgsql.Text (EdgeTypeFunction case: wraps kind_name()
//     in a `CastType: pgsql.Text` FunctionCall) -- the exact same shape as
//     toLower/toUpper. THIS WAS A GAP: previously bucketed addOther by this
//     function's fallthrough default, now fixed to addStaticText. Because
//     evalTypeFunction always returns a genuine Go string, the old gap
//     never produced a WRONG served number (applyAdd's numeric branch
//     already bails ErrRuntimeCast on any present runtime string) -- but it
//     spuriously declined queries pg would concatenate correctly, e.g.
//     `type(r) + n.name` over two real strings (see TestEvalStringConcatenation's
//     regression test for the fix, and checkArithmetic's own doc for why
//     the plan-time behavior is unaffected either way).
//   - labels()         pgsql.TextArray (NodeLabelsFunction case,
//     translateNodeLabelsExpression: a TypeCast to TextArray).
//     isConcatenationOperation checks IsArrayType() BEFORE the Text check,
//     so pg treats any array-typed `+` operand as list concatenation
//     unconditionally -- a third semantics this package implements nowhere
//     (no addListConcat kind, no runtime list-append/element-cast). Left as
//     addOther, deliberately: evalLabelsFunction always returns a Go
//     []any, which can satisfy neither applyAdd's `.(string)` check (the
//     addStaticText branch) nor its `.(float64)` check (the numeric
//     default branch) -- so ANY use of labels() as a `+` operand this
//     package would ever actually reach at eval time bails (ErrRuntimeCast
//     if paired with an addStaticText operand, ErrUnsupported otherwise),
//     regardless of which static bucket it is filed under. Safe by
//     construction, not by a correct type mirror -- flagged here for
//     whoever next loosens either of those two type assertions in
//     applyAdd, since doing so would silently remove this accidental
//     guard.
//   - split()          pgsql.TextArray (StringSplitToArrayFunction case) --
//     the identical array rule and the identical "safe by construction"
//     argument as labels() above (evalSplitFunction also always returns a
//     Go []any). Left as addOther, unchanged.
//   - coalesce()       NOT a single fixed type -- derived from its own
//     arguments by translateCoalesceFunction. See classifyCoalesceOperand's
//     own doc for the full derivation; this is the Important finding this
//     fix closes.
func classifyAddOperand(expr cypher.Expression) addOperandKind {
	expr = unwrapParens(expr)

	if lit, isLit := expr.(*cypher.Literal); isLit && lit != nil && !lit.Null {
		if _, isString := lit.Value.(string); isString {
			return addStaticText
		}
		return addOther
	}

	if fi, isFunc := expr.(*cypher.FunctionInvocation); isFunc && fi != nil {
		switch strings.ToLower(fi.Name) {
		case cypher.ToLowerFunction, cypher.ToUpperFunction, cypher.EdgeTypeFunction:
			return addStaticText
		case cypher.CoalesceFunction:
			return classifyCoalesceOperand(fi)
		default:
			return addOther
		}
	}

	if pl, isPL := expr.(*cypher.PropertyLookup); isPL && pl != nil {
		// datetime().epochseconds/.epochmillis (evalDateTimeComponent) is a
		// known-numeric accessor, not a dynamic jsonb property read -- the
		// only other PropertyLookup atom shape this evaluator recognizes
		// (evalPropertyLookup) is a plain node variable's own property.
		if _, isFuncAtom := unwrapParens(pl.Atom).(*cypher.FunctionInvocation); isFuncAtom {
			return addOther
		}
		return addPropertyLookup
	}

	return addOther
}

// classifyCoalesceOperand classifies a coalesce(...) call the same way
// dawgs' translateCoalesceFunction (cypher/models/pgsql/translate/
// function.go, lines ~1071-1131) derives its STATIC pgsql type: that
// function pops each argument, skips any whose InferExpressionType is not
// IsKnown() ("Properties have no type information and should be skipped" --
// its own comment), and assigns the coalesce call's CastType to the first
// KNOWN type it finds among the rest (erroring if a later argument's known
// type disagrees, a genuinely malformed-Cypher edge case this function does
// not separately detect -- see below). This is a per-argument OR, not an
// ALL: a single known-typed argument decides the whole call's type, no
// matter how many other arguments are bare, untyped property lookups.
//
//   - ANY argument classifies addStaticText -> the whole call is
//     addStaticText, exactly mirroring isConcatenationOperation's own
//     unconditional "either operand's type is Text" rule (checked before
//     its "both sides are dynamic property lookups" carve-out) --
//     `coalesce(n.score, 'default')` is statically Text in pg regardless of
//     what n.score holds, so `coalesce(n.score, 'default') + 1`
//     CONCATENATES in pg, never numerically adds.
//   - Else, ANY argument classifies as a known non-Text type (addOther --
//     a numeric/boolean literal, id(), arithmetic, etc.) -> the whole call
//     is addOther: `coalesce(n.a, 5)` gets pg's CastType = the numeric
//     literal's type (the property argument is simply skipped by the type
//     scan), so `coalesce(n.a, 5) + 1` really is numeric addition in pg,
//     regardless of whether n.a happens to hold a number this row.
//   - Else (every argument is addPropertyLookup, or is itself an
//     addUnresolved nested coalesce -- i.e. NO argument carries any known
//     type at all) -> addUnresolved. This is the one case that needed
//     tracing through dawgs source rather than assumed: translateCoalesceFunction
//     leaves such a call's CastType at its zero value, pgsql.UnsetDataType
//     ("" -- see pgtypes.go). When the outer `+` later calls
//     InferExpressionType on this FunctionCall, the `pgsql.TypeHinted` case
//     returns that CastType VERBATIM -- pgsql.UnsetDataType, NOT
//     pgsql.UnknownDataType. isConcatenationOperation's own "both sides are
//     dynamic property lookups -> concatenate" carve-out requires literal
//     equality with pgsql.UnknownDataType (`lOperandType ==
//     pgsql.UnknownDataType`) AND `isPropertyLookup(lOperand)` -- a
//     FunctionCall is never that shape, so an unresolved coalesce fails
//     BOTH conditions and never qualifies for that carve-out, regardless of
//     what it is paired with. It also never receives
//     rewritePropertyLookupOperands' cast-injection, which only ever
//     rewrites an operand that is DIRECTLY a property-lookup-shaped
//     BinaryExpression -- a coalesce FunctionCall wrapping property lookups
//     internally is never that shape either, no matter which side of the
//     `+` it sits on. What does type it is applyTypeFunctionLikeTypeHints,
//     which hands a FunctionCall operand with no type of its own the OTHER
//     operand's: `coalesce(n.a, n.b) + 1` is `coalesce(p ->> 'a', p ->>
//     'b')::int8 + 1` -- the coalesced text cast to int8, an error only when
//     that text is not an integer. This evaluator reproduces that context
//     cast for `=`/`<>` against a literal (untypedCoalesce,
//     evalLiteralComparison) but not inside arithmetic, where applyAdd
//     would see the uncast text. checkArithmetic (plan.go) therefore
//     rejects the whole query whenever an addUnresolved operand appears in
//     a `+` without an addStaticText partner (see checkArithmetic's own
//     doc); PostgreSQL then answers it -- concatenating when the partner
//     is Text, casting otherwise -- never a value this package invented.
//
// Not handled: two arguments with DIFFERENT known types (e.g.
// `coalesce(5, 'x')`) makes translateCoalesceFunction itself error out at
// translation time ("types in coalesce function must match") -- a
// malformed-Cypher shape this function does not specially detect, so it
// picks whichever known type it happens to see, exactly as pg's own
// first-known-type-wins loop would before its later mismatch check fires.
// This is not a silent-wrong-answer risk: whichever branch above is taken,
// applyAdd's own runtime type assertions (a coalesce built from
// deliberately mismatched argument types can only ever concretely evaluate
// to ONE of them per row) still bail (ErrRuntimeCast/ErrUnsupported) rather
// than serve a number pg's own comparator error
// (newFunctionCallComparatorError) would have refused to produce -- and
// this exact shape has no corpus query, so declining costs nothing.
func classifyCoalesceOperand(fi *cypher.FunctionInvocation) addOperandKind {
	sawKnownNonText := false
	for _, arg := range fi.Arguments {
		switch classifyAddOperand(arg) {
		case addStaticText:
			return addStaticText
		case addPropertyLookup, addUnresolved:
			// No type information from this argument -- keep scanning
			// (mirrors translateCoalesceFunction's own "properties have no
			// type information and should be skipped").
		default:
			sawKnownNonText = true
		}
	}
	if sawKnownNonText {
		return addOther
	}
	return addUnresolved
}

// nextAddKind folds the running addOperandKind forward across one
// arithmetic step, for evalArithmetic's own chain-tracking use (see its doc
// comment): any operator other than `+` always yields a definite number
// (subtraction/multiplication/division/modulo have no Cypher/pg
// concatenation analog at all), and a `+` step itself yields addStaticText
// exactly when applyAdd would take (or did take) its concatenation branch --
// i.e. either input operand is itself addStaticText. Neither a
// property-lookup nor an unresolved-coalesce input is ever carried forward
// past the first step that introduces it: once folded into a `+`, the
// accumulated result is no longer a literal PropertyLookup or
// FunctionInvocation AST node, exactly like pg's own nested
// BinaryExpression tree (see checkArithmetic's doc for why its "both
// property lookups"/"unresolved coalesce" plan-time rejects only ever need
// to look at each `+` step as it is introduced, not at some later folded
// position). A step that folds an addUnresolved operand together with an
// addStaticText partner (the only combination checkArithmetic ever accepts
// for it) correctly yields addStaticText here too, so a chain like
// `coalesce(n.a,n.b) + 'x' + n.c` keeps concatenating all the way through.
func nextAddKind(op cypher.Operator, aKind, bKind addOperandKind) addOperandKind {
	if op != cypher.OperatorAdd {
		return addOther
	}
	if aKind == addStaticText || bKind == addStaticText {
		return addStaticText
	}
	return addOther
}

// applyArithmetic implements one arithmetic step over operands of
// PostgreSQL types aType and bType (sqlnum.go), returning the step's value
// and type. A NULL operand makes any step NULL. A `+` with a text operand,
// with two property operands, or with an untyped coalesce() is applyAdd's
// (concatenation, or a decline). Every other step is numeric: a string
// operand is a failed cast in PostgreSQL (ErrRuntimeCast) and any other
// non-number declines (ErrUnsupported; checkArithmetic does not type-check
// operands, mirroring this runtime dispatch). Integer and numeric steps are
// computed exactly or decline (integerArithmetic); a float8 step as
// PostgreSQL's float8 operators compute it (float8Arithmetic). aKind/bKind
// are the operands' static addOperandKind, per evalArithmetic's own doc.
func applyArithmetic(aType sqlNum, a any, aOk bool, aKind addOperandKind, op cypher.Operator, bType sqlNum, b any, bOk bool, bKind addOperandKind) (any, bool, sqlNum, error) {
	t := arithSQLNum(aType, bType)
	if !aOk || !bOk || a == nil || b == nil {
		return nil, false, t, nil
	}
	if op == cypher.OperatorAdd && (aKind == addStaticText || bKind == addStaticText ||
		(aKind == addPropertyLookup && bKind == addPropertyLookup) || aKind == addUnresolved || bKind == addUnresolved) {
		v, ok, err := applyAdd(aKind, a, bKind, b)
		return v, ok, sqlNumNone, err
	}
	if _, isStr := a.(string); isStr {
		return nil, false, sqlNumNone, ErrRuntimeCast
	}
	if _, isStr := b.(string); isStr {
		return nil, false, sqlNumNone, ErrRuntimeCast
	}
	af, aIsNum := a.(float64)
	bf, bIsNum := b.(float64)
	if !aIsNum || !bIsNum {
		return nil, false, sqlNumNone, ErrUnsupported
	}
	switch t {
	case sqlNumInt4, sqlNumInt8, sqlNumNumeric:
		r, err := integerArithmetic(t, af, op, bf)
		if err != nil {
			return nil, false, sqlNumNone, err
		}
		return r, true, t, nil
	case sqlNumFloat8:
		r, err := float8Arithmetic(af, op, bf)
		if err != nil {
			return nil, false, sqlNumNone, err
		}
		return r, true, t, nil
	}
	return nil, false, sqlNumNone, ErrUnsupported
}

// applyAdd implements Cypher's `+`, which pg's own translation disambiguates
// per call into either numeric addition or string concatenation -- and,
// critically, decides which one STATICALLY, from the unevaluated expression
// tree, never from what either operand holds at runtime (pinned by reading
// dawgs@v0.8.0's cypher/models/pgsql/translate/expression.go directly, not
// guessed): rewriteBinaryExpression's OperatorAdd case infers each
// operand's static pgsql.DataType and calls isConcatenationOperation, which
// chooses concatenation when either operand's inferred type is Text (a
// string literal, or anything else pg can statically type as text), or --
// "to prefer Cypher's string concatenation form instead of emitting invalid
// jsonb + jsonb SQL" (that function's own comment) -- when BOTH operands
// are property lookups (pg has no static type for a raw jsonb property, so
// it defaults an all-property `+` to concatenation rather than arithmetic,
// unconditionally, regardless of what the properties hold at runtime).
// Array-typed operands also concatenate (list concatenation) under pg's
// rule; out of scope here (no addListConcat kind, no runtime list-append) --
// split()/labels() are both actually array-typed in pg (see
// classifyAddOperand's own audit table) but stay classified addOther here,
// safely: their Go runtime shape ([]any) can never satisfy either this
// function's `.(string)` check or its `.(float64)` check, so any reachable
// use bails rather than ever computing a wrong list-concatenation or
// numeric result.
//
// aKind/bKind are the operands' STATIC addOperandKind (classifyAddOperand,
// folded through a chain by evalArithmetic/nextAddKind) -- not anything
// derived from a/b's runtime value. This replaces an earlier version of
// this function that dispatched purely on runtime type (whether a or b
// happened to be a Go string at the moment this ran), which answers a
// different question than pg's own static rule and was confirmed to
// disagree with it for exactly the shape checkArithmetic (plan.go) now
// rejects at plan time instead: `n.score + n.score` over two numeric
// properties used to silently serve a numeric 84 where pg's own static
// rule -- typing two raw property lookups as concatenation unconditionally
// -- returns the string "4242".
//
//   - Either operand is addStaticText (CONCAT semantics, matching
//     isConcatenationOperation's Text-operand branch): both runtime values
//     must be present, actual strings to concatenate. An absent operand
//     never reaches this function at all -- applyArithmetic's own
//     !aOk||!bOk||a==nil||b==nil guard short-circuits to NULL first,
//     unconditionally, for every operator including this one -- so "either
//     value present but non-string" (a bool/float64/list/map property, or
//     a non-string result from some other supported function) bails
//     ErrRuntimeCast (declines the whole query -- see cypherExecReason's
//     identical mapping for every other evaluator sentinel -- to delegate
//     to PostgreSQL) rather than guess at a text rendering. This is
//     deliberately more conservative than pg itself: e.g.
//     `n.numericProp + 'x'` pg statically types as concatenation (the
//     literal is Text) and would render numericProp via `->>` (jsonb's own
//     "always renders as text" contract, which never itself errors for a
//     present scalar) -- but a `->>` text rendering does not necessarily
//     equal Go's fmt-style stringification of the same JSON value for
//     every type (e.g. a JSON float requires matching pg's exact numeric
//     text formatting to agree byte-for-byte), and this package has no
//     tested, pinned reproduction of that formatting to fall back on
//     safely. Declining is always correct regardless of which side turns
//     out right, since PostgreSQL remains the fallback either way -- see
//     this package's own repeated "REJECTED is safe" precedent (e.g.
//     expandShortestPathComponent's identical preference for a spurious
//     decline over a guessed answer).
//   - Neither operand is addStaticText, but BOTH are addPropertyLookup, OR
//     either operand is addUnresolved (an all-property-argument coalesce()
//     call, classifyCoalesceOperand's doc): per checkArithmetic's own doc,
//     Plan already rejects both of these exact shapes for any query this
//     evaluator is actually asked to run -- reached anyway (e.g. a direct
//     EvalValue call bypassing Plan, in a test), this bails ErrUnsupported
//     defensively rather than guess at either interpretation, matching this
//     file's established convention for a plan-guaranteed-unreachable shape
//     (e.g. evalPatternPredicate's identical defensive ErrUnsupported for a
//     shape checkPatternPredicate already validated away).
//   - Otherwise the `+` is numeric -- pg's own "neither side is Text, and
//     not both are untyped property lookups" fallthrough, which it renders
//     as an arithmetic `+` -- and applyArithmetic computes it at its
//     operands' PostgreSQL type instead of routing it here; a runtime
//     STRING operand there is ErrRuntimeCast (pg's cast of it would raise
//     an error for that row), never a concatenation.
func applyAdd(aKind addOperandKind, a any, bKind addOperandKind, b any) (any, bool, error) {
	switch {
	case aKind == addStaticText || bKind == addStaticText:
		aStr, aIsStr := a.(string)
		bStr, bIsStr := b.(string)
		if !aIsStr || !bIsStr {
			return nil, false, ErrRuntimeCast
		}
		return aStr + bStr, true, nil

	case aKind == addPropertyLookup && bKind == addPropertyLookup:
		return nil, false, ErrUnsupported

	case aKind == addUnresolved || bKind == addUnresolved:
		// checkArithmetic (plan.go) rejects a `+` with an addUnresolved
		// operand unless its partner is addStaticText -- a combination
		// already handled by the case above, since that case's `||` fires
		// first whenever either side is addStaticText. Reaching this case
		// therefore means an addUnresolved operand paired with anything
		// else, a shape Plan never accepts for a served query (see
		// classifyCoalesceOperand's doc for why pg itself cannot safely
		// resolve it either) -- bail defensively, same convention as the
		// addPropertyLookup&&addPropertyLookup case above.
		return nil, false, ErrUnsupported

	default:
		// A numeric `+`, which applyArithmetic computes itself.
		return nil, false, ErrUnsupported
	}
}

// evalUnary implements unary +/- over a numeric operand.
func evalUnary(env *Env, row *Row, u *cypher.UnaryAddOrSubtractExpression) (any, bool, error) {
	val, ok, _, err := evalUnaryTyped(env, row, u)
	return val, ok, err
}

// evalUnaryTyped is evalUnary, returning also the result's PostgreSQL type.
// A sign keeps its operand's type, except a minus sign over a number literal,
// which PostgreSQL folds into a constant of the negated value's type
// (negatedLiteralSQLNum: `- 2147483648` is an int4). Negating an int4 can
// overflow it: -(-2147483648) declines here, as the int4 minimum has no
// int4 negation.
func evalUnaryTyped(env *Env, row *Row, u *cypher.UnaryAddOrSubtractExpression) (any, bool, sqlNum, error) {
	val, ok, t, err := evalOperandTyped(env, row, u.Right)
	if err != nil {
		return nil, false, sqlNumNone, err
	}
	if !ok || val == nil {
		return nil, false, t, nil
	}
	f, isNum := val.(float64)
	if !isNum {
		return nil, false, sqlNumNone, ErrRuntimeCast
	}
	if u.Operator == cypher.OperatorSubtract {
		if f == 0 && t != sqlNumFloat8 {
			return 0.0, true, t, nil // only float8 has a negative zero
		}
		if folded, isLiteral := negatedLiteralSQLNum(u); isLiteral {
			return -f, true, folded, nil
		}
		if t == sqlNumInt4 && f == minInt4 {
			return nil, false, sqlNumNone, ErrRuntimeCast
		}
		return -f, true, t, nil
	}
	return f, true, t, nil
}
