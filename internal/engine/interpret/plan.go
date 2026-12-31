// SPDX-License-Identifier: Apache-2.0

// plan.go implements the default-deny planner: a walk
// from a parsed dawgs Cypher AST (github.com/specterops/dawgs@v0.8.0
// cypher/models/cypher, produced by frontend.ParseCypher with a zero-filter
// context -- the same context the pg driver itself uses) to an executable
// Query IR, or a plain "no" when the query falls outside the interpreter's
// supported subset.
//
// The governing rule is default-deny: Plan only ever explicitly *accepts* a
// finite list of AST shapes (documented at each accepting branch below).
// Anything it does not recognize -- a construct this file has no case for,
// a malformed/nil AST node, a kind name absent from the snapshot, a regex
// that fails to compile, ... -- falls through to a `return nil, false`,
// which the caller (the engine) treats as "delegate to PostgreSQL, which is
// always correct". Plan itself never panics (a recover() backstops the
// entire walk) and never returns an error: every failure mode is exactly
// ok=false.
//
// Plan does not evaluate anything: it has no snapshot.Snapshot rows to look
// at yet (Plan runs once per query text, before any node is scanned). Its
// jobs are (1) decide whether the query's *shape* is inside the matrix at
// all, consulting only Snapshot.Kinds (to resolve label/type names to
// snapshot.KindID) and (2) compile the query into a plain-data Query value a
// later executor can run directly against the snapshot,
// without ever re-inspecting the AST for feasibility.

package interpret

import (
	"regexp"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// --- Query IR ---------------------------------------------------------------

// ShortestMode selects how a pattern part's relationship should be expanded:
// as an ordinary (possibly variable-length) chain, or as a shortestPath()/
// allShortestPaths() call.
type ShortestMode uint8

const (
	ShortestNone ShortestMode = iota
	ShortestOne               // shortestPath(...): one path per (root, terminal) pair
	ShortestAll               // allShortestPaths(...): every minimum-length trail per pair
)

// Range is a variable-length relationship pattern's inclusive [Min, Max] hop
// bound, counting edges (not nodes) -- e.g. `*1..3` is {Min:1,Max:3}, bare
// `*` or `*..` is {Min:1,Max:cap}, `*0..` is {Min:0,Max:cap}, where cap is
// the plan's dialect.Dialect.ExpansionDepthCap (see buildStep). A
// fixed-length (non-variable) relationship step has a nil *Range on its
// Step, not a Range{1,1}.
type Range struct {
	Min, Max int
}

// Step is one relationship hop in a pattern chain: FromSym --EdgeSym-->ToSym,
// walked in the direction Direction *as written after normalization* -- see
// buildStep's doc for the inbound-arrow swap. FromSym/ToSym/EdgeSym name
// pattern variables recorded in the owning Part's Nodes (FromSym/ToSym) and
// symbol table (EdgeSym, "" for an anonymous relationship).
//
// Direction is always DirectionOutbound for a step with a non-nil Range
// (variable-length): an undirected variable-length pattern is rejected by
// the planner (mirrors dawgs' own translate-time rejection, "unsupported
// expansion direction"). A fixed-length step (Range == nil) may additionally
// carry DirectionBoth, meaning "walk both CSR directions", with the two
// endpoints required to differ under dialect.Legacy and a self-loop matched
// once under dialect.V1 -- the executor's job (exec.go's adjacency), not this
// package's.
type Step struct {
	FromSym, EdgeSym, ToSym string
	Direction               graph.Direction
	EdgeKinds               []snapshot.KindID // nil/empty => all kinds
	Range                   *Range            // nil => fixed-length (exactly one hop)
	Shortest                ShortestMode
	// PathSym is the pattern part's own named-path variable ("p" in
	// `MATCH p = ...`), copied onto every Step that pattern part produced,
	// or "" if the pattern was never named (or is anonymous). A future
	// executor identifies "every Step belonging to path p" by this field,
	// not by re-walking the AST -- see Part's doc for why a named path can
	// *only* be projected as a bare RETURN item.
	PathSym string
	// HasExplicitEndpointInequality is set (Shortest != ShortestNone steps
	// only) when the owning Part's WHERE carries an explicit `s<>t` or
	// `id(s)<>id(t)` conjunct over this step's own two endpoints. The
	// executor needs this for the self-pair rule pinned in the design doc:
	// shortestPath/allShortestPaths over endpoint sets that can coincide
	// raises pg's SQLSTATE 22023 unless the query itself already excludes
	// the self-pair via this comparison, in which case self-pairs are
	// silently dropped instead of erroring.
	HasExplicitEndpointInequality bool
	// Reversed records whether buildStep's inbound-arrow swap actually fired
	// for this step -- i.e. the pattern was originally written with a
	// backward arrow (`(t)<-[:R]-(s)`), so FromSym/ToSym above hold the
	// TRAVERSAL direction (s, then t), the opposite of the pattern's own
	// WRITTEN order (t, then s). A named path's PathVal is otherwise always
	// assembled in traversal order (expand.go's expandVarLengthTrailsForSeed/
	// expandShortestPathComponent), which is exactly right for a forward
	// arrow but backward for one of these -- see reversePathVal's own doc for
	// why every PathVal built from a Reversed step's own expansion must have
	// its Nodes/Edges order flipped before it is ever handed to a caller
	// (RETURN p), to match Cypher's
	// (and pg's) own "node sequence follows the pattern as written"
	// semantics regardless of which way any one edge happens to point.
	// A step reached through expandChainComponent (exec.go) can carry
	// Reversed too, but only when it is the chain's OWN single step -- a
	// one-step chain (e.g. `MATCH p = (t)<-[:R]-(s) RETURN p`) trivially
	// satisfies isStrictLinearChain's "each step starts where the last one
	// ended" continuity test (there being no previous step to satisfy it
	// against), and assembleChainPathVal (exec.go) applies the same
	// pattern-order correction for that case that
	// expandVarLengthTrailsForSeed/expandShortestPathComponent apply below.
	// A Reversed step at any OTHER position of a MULTI-step chain can never
	// reach expandChainComponent: isStrictLinearChain's continuity test
	// requires a Reversed step's own FromSym (always that step's freshly
	// introduced pattern variable) to equal the previous step's ToSym,
	// which no continuing chain can satisfy -- assembleChainPathVal guards
	// this explicitly (errUnsupportedStep) rather than relying on it as an
	// emergent property of isStrictLinearChain's own logic.
	Reversed bool

	// Pattern numbers the path pattern -- one comma-separated pattern part
	// of one MATCH clause -- this Step was written in, unique across the
	// whole Query and drawn in written order (finalizeShortestPaths reads
	// that order).
	Pattern int

	// EdgeScope numbers the set of Steps whose relationships must all be
	// different edges, unique across the whole Query. The executor keys its
	// used-edge bookkeeping (Row.usedEdges, Row.trailEdges) by it. Which
	// Steps share one is the dialect's relationship-uniqueness rule, which
	// addPatternPart applies (drawEdgeScope):
	//
	//   - dialect.Legacy: one pattern part, so EdgeScope equals Pattern.
	//     dawgs v0.x emits `e1.id != e0.id` (and `!= all (path)` for a
	//     variable-length step) between a pattern's own Steps and nothing
	//     across patterns or MATCH clauses, nor between two variable-length
	//     steps.
	//   - dialect.V1: one MATCH clause, every comma-separated pattern of it,
	//     connected or not. dawgs v1.0 emits the same constraints against
	//     every earlier relationship of the clause, and between two
	//     variable-length steps too (`not s3.path && s0.ep0`).
	//
	// The V1 scope was probed against PostgreSQL under dawgs v1.0.0 and
	// v1.0.2, with v0.9.3 as the control. One edge x->b, x labelled A and C:
	// `(a:A)-[:E]->(b), (c:C)-[:E]->(b)` and `(a:A)-[:E]->(b), (c:C)-[:E]->(d)`
	// match it under v0.9.3 only, also with either step variable-length; two
	// MATCH clauses, `MATCH ... OPTIONAL MATCH`, a MATCH after a WITH and a
	// pattern predicate over the matched edge reuse it under both. Over
	// a->b, b->c, c->b, `(a:User)-[:E*1..2]->(y)-[:E*1..2]->(z)` counts 4
	// under v0.9.3 and 3 under v1.0, also written `..., (y)-[:E*1..2]->(z)`,
	// and 4 under both as two MATCH clauses. A shortestPath pattern shares
	// its clause's scope too (a comma pattern reusing its edge returns
	// nothing under v1.0), but no other pattern can share a clause with one
	// here: it must be the only pattern of its query part
	// (addShortestPathPart, finalizeShortestPaths).
	EdgeScope int

	// UnrolledRange marks a variable-length Step the running dawgs turns into
	// fixed steps (unrolledByLegacy, outside an OPTIONAL MATCH). The executor
	// walks it like any other range, but its edges count as a fixed step's
	// for relationship uniqueness (Row.usedEdges).
	UnrolledRange bool
}

// NodeConstraint accumulates everything Plan determined about one pattern
// variable ahead of execution, merged across every occurrence of that
// variable within one Part (the same variable may legally appear in more
// than one node pattern within a Part -- e.g. `(a)-->(b), (b)-->(a)` reusing
// "a" and "b" -- joining by node identity; see the doc on declareSymbol).
//
// Kinds is every kind label attached to the variable across all its pattern
// occurrences, ANDed (Cypher's `(n:A:B)` semantics: n must carry every
// listed kind). IDs holds explicit database ids pulled from `id(sym) =
// <literal>` WHERE conjuncts (deduplicated; two *different* literal values
// for the same symbol reject the whole query rather than silently produce
// an always-empty result -- see extractIDAnchor). ObjectIDAnchor is set from
// a `sym.objectid = <string-literal>` WHERE conjunct, the fast O(1)
// PropStore.NodesByObjectID path (PostgreSQL enforces no uniqueness
// constraint on objectid, so the executor must treat this as a *set* of
// candidate nodes -- usually one, but never assumed to be).
//
// Predicates is every WHERE conjunct (or
// inline-map-desugared equality, see addNodePattern) that Plan determined
// touches this variable *alone* -- a REDUNDANT, additive copy of a subset of
// what Part.Where already carries, pushed here purely as an executor
// optimization (early per-candidate filtering before a full row is
// assembled). Part.Where alone is always the complete, sufficient WHERE
// expression: an executor that ignores Predicates entirely and evaluates
// only Part.Where is slower, never wrong. An executor must always evaluate
// Part.Where in full against every assembled row regardless of what
// Predicates also duplicates for early filtering -- Predicates is never a
// substitute for Where, only a hint layered on top of it.
//
// Kinds/IDs/ObjectIDAnchor are populated *only* from the node's own pattern
// occurrences and from single-symbol id()/objectid WHERE conjuncts -- a
// WHERE-position `n:Kind` matcher is validated (the kind name must resolve)
// and left in Part.Where, but is deliberately *not* folded into Kinds here
// (a scope simplification with no effect on any required serving shape;
// every kind-or-id-constrained shortestPath endpoint in the corpus already
// gets its constraint from the node pattern itself -- see Plan's doc on the
// endpoint-constraint check).
type NodeConstraint struct {
	Kinds          []snapshot.KindID
	IDs            []uint64
	ObjectIDAnchor *string
	Predicates     []cypher.Expression

	// PropCandidates is the node set an indexable string predicate on this
	// symbol resolved to at PLAN time (see extractStringAnchor), and
	// PropIndexed says whether one was resolved at all -- nil-vs-empty
	// matters, an empty slice being a perfectly good "nothing matches".
	//
	// Resolved during planning rather than on demand during execution for
	// two reasons: Plan already holds the snapshot, and a NodeConstraint is
	// read by the executor from several goroutine-free but structurally
	// unrelated places, so leaving it immutable after Plan keeps the
	// executor's "constraints are read-only" property intact.
	//
	// It is a candidate SUPERSET, exactly like a kind bitmap: every
	// consumer re-verifies with nodeSatisfiesConstraint + predicatesAdmit,
	// and the predicate that produced it also stays in Predicates.
	PropCandidates []snapshot.NodeID
	PropIndexed    bool
}

// CountAgg is a WITH/RETURN `COUNT(sym)` or `COUNT(DISTINCT sym)` aggregate.
// `COUNT(*)` is not supported (out of scope: absent from every required
// serving shape; see classifyAggregate).
type CountAgg struct {
	Distinct bool
	Sym      string

	// Star is `COUNT(*)`: the group's own row count, with no argument to
	// test for null and no DISTINCT to apply. Sym is empty when it is set.
	Star bool
}

// CollectMembershipAgg is a WITH `COLLECT(sym)` aggregate, servable *only*
// when sym is a node variable and the resulting alias is consumed
// exclusively as the right-hand side of an IN/NOT IN test later in the
// query (see WithAggregate.Alias and checkInOperands) -- the one shape pg's
// translation lowers to id-set membership rather than a nodecomposite[]
// array (design doc, decision/amendment b).
type CollectMembershipAgg struct {
	Sym string
}

// WithAggregate is one aliased aggregate item in a WITH projection --
// `COUNT(c) AS adminCount` or `COLLECT(s) AS exclude`. Exactly one of Count/
// Collect is non-nil.
type WithAggregate struct {
	Alias   string
	Count   *CountAgg
	Collect *CollectMembershipAgg
}

// WithConstant is a WITH projection item of the form `<literal> AS name`
// (e.g. `WITH 1 AS one`) -- Value is the literal's post-JSON value (this
// package's usual nil|string|float64|bool|[]any|map[string]any model).
type WithConstant struct {
	Alias string
	Value any
}

// WithClause is the plan for one `WITH` boundary between two Parts (the
// supported pipeline is exactly one such boundary -- Plan rejects
// any query with more than one, see planStages). Every WITH projection item
// must be one of exactly four shapes (controller amendment, narrower than
// general Cypher WITH):
//
//  1. a bare, unaliased variable ("plain variable carry-over") -- becomes a
//     GroupKeys entry;
//  2. the WITH projection carries the DISTINCT keyword (orthogonal to the
//     item shapes; recorded here as Distinct);
//  3. an aliased bare COUNT(sym)/COUNT(DISTINCT sym) or COLLECT(sym) --
//     becomes a WithAggregate;
//  4. a `<literal> AS name` constant -- becomes a WithConstant.
//
// Nothing else is accepted: sum/avg/min/max, a WITH-level WHERE (`WITH x
// WHERE ...`), ORDER BY/SKIP/LIMIT on the WITH itself, RETURN *-style ALL,
// an aliased plain variable (`WITH u AS x`), or a projection item that is
// none of the above all reject the whole query (see planWith).
//
// Execution semantics any executor must reproduce, since they
// are not obvious from the field shapes alone: grouping by GroupKeys happens
// automatically whenever len(Aggregates) > 0 (an aggregate function always
// implies "group by every other projected item", independent of the
// DISTINCT keyword); when len(Aggregates) == 0, Distinct decides between a
// plain per-input-row pass-through (Distinct == false: every input row
// survives, GroupKeys is not a deduplication key) and a dedup-by-projected-
// tuple pass (Distinct == true). When GroupKeys is empty *and*
// len(Aggregates) > 0 (the COLLECT anti-join shape: `WITH COLLECT(s) AS
// exclude`, no plain variables at all), the whole matched-row set is one
// implicit group, producing exactly one output row -- not zero.
type WithClause struct {
	Distinct   bool
	GroupKeys  []string
	Aggregates []WithAggregate
	Constants  []WithConstant

	// Computed is every `<expression> AS alias` item: an expression
	// evaluated once per INPUT row and bound as a scalar under Alias before
	// grouping happens, so a grouping key may be a property lookup
	// (`WITH u.domain AS d, COUNT(u) AS n`) rather than only a bare
	// variable. Each alias also appears in GroupKeys, which is what makes
	// the rest of the pipeline -- key encoding, projection, ORDER BY --
	// treat it exactly like any other carried symbol.
	Computed []WithComputed
}

// WithComputed is one `<expression> AS alias` projection item.
type WithComputed struct {
	Alias string
	Expr  cypher.Expression
}

// Part is one query "part" in the multi-part-query sense: a pattern
// (possibly assembled from several comma-separated PatternParts across
// several sequential MATCH clauses, joined on shared variable identity —
// "duplicate variable reuse" — see declareSymbol) filtered by Where and
// optionally rolled up by a trailing With before the next Part begins.
//
// Chains lists every relationship hop from every pattern in this Part, in
// pattern order; Nodes carries per-symbol constraints for every node
// variable this Part's patterns bind, including variables that never appear
// in any Step (an isolated node pattern like `(n:User)` contributes a Nodes
// entry and no Chains entry at all -- the executor's cue to run a plain
// kind-bitmap-anchored scan for that symbol instead of a chain expansion).
//
// Where is the Part's *complete and sufficient* WHERE expression: every
// WHERE clause from every ReadingClause in this Part, ANDed together with
// every inline node-pattern property map's desugared equality (see
// addNodePattern/desugarPropertyMap) -- never merely "whatever was left
// over after pushdown". The executor must evaluate this in full against
// every assembled row; doing so is both necessary and sufficient to decide
// row membership. NodeConstraint.Predicates duplicates a subset of these
// same conjuncts (plus the same desugared equalities) purely so an executor
// can filter a candidate early, before a full row is even assembled -- an
// executor that ignores Predicates and evaluates only Where is slower,
// never wrong; an executor must always evaluate Where in full regardless of
// what it also did with Predicates. Where is nil when the Part has no WHERE
// clause and no pattern in it carries an inline property map.
//
// With is non-nil exactly on a Part that is followed by another Part (i.e.
// it is never set on Query.Parts' last element): it is the WITH clause that
// transforms this Part's matched-and-filtered rows before the next Part's
// patterns run.
//
// A named, non-shortestPath path variable (`MATCH p = (a)-->(b)`) is
// recorded on its Steps' PathSym exactly like a shortestPath's path
// variable -- eval.go's expression evaluator has no path-value model at all
// (Row.PathVar's doc: "no task before this one materializes a path value"),
// so *no* Part.Where/RETURN expression may reference a path symbol except
// as the sole, bare content of a RETURN/WITH projection item (a future
// executor materializes that value directly from the Steps carrying the
// matching PathSym, bypassing EvalValue entirely for it) -- see the
// planReturn doc and checkExpr's rejection of symPath everywhere else.
type Part struct {
	Chains []Step
	Nodes  map[string]*NodeConstraint
	Where  cypher.Expression
	With   *WithClause

	// Optional is this Part's trailing OPTIONAL MATCH, planned as a Part in
	// its own right, and OptionalShared names the symbols it has in common
	// with this one -- the join key. Both are nil/empty unless the query
	// wrote an OPTIONAL MATCH.
	//
	// It is a LEFT join: every row this Part produces survives, extended by
	// the optional pattern's matches when there are any and carrying the
	// optional symbols UNBOUND when there are none. An unbound symbol
	// projects as a null column, which is exactly what PostgreSQL returns
	// for the same query (verified against the live oracle: the unmatched
	// column comes back as a plain nil, not a node-shaped placeholder).
	Optional       *Part
	OptionalShared []string
}

// ProjectionOutput is one RETURN item's compiled plan: the column name
// (explicit alias, or a name Plan derives for a bare variable/property
// lookup -- see projectionName), the expression to evaluate per row, and
// BareCallKind.
//
// BareCallKind is "" for an ordinary item; for a RETURN item whose
// expression, taken as a *whole*, is exactly id(x) or size(x) (the
// controller's projection-typing amendment), it is "id" or "size". The
// serve layer converts this package's uniform float64 result to the
// pg-parity integer type (int64 for id, int32 for size) only for a
// non-empty BareCallKind; every other item passes through unconverted.
// Plan itself never accepts one of these calls *nested* inside arithmetic
// or another function in a RETURN/WITH item (see projectionTypingOK) --
// BareCallKind being non-empty is therefore always a true statement about
// the item's entire expression, not merely its root. (bareCallKind also
// recognizes the datetime() epoch accessors, for the nested-call check; a
// RETURN item that is one declines, since pg types it numeric.)
type ProjectionOutput struct {
	// Optional marks a bare variable that an OPTIONAL MATCH introduced and
	// that a given row may therefore leave UNBOUND. projectItem emits a null
	// column for those instead of failing, which is what PostgreSQL returns.
	Optional bool

	Alias        string
	Expr         cypher.Expression
	BareCallKind string

	// OutputName is the column name a CALLER observes (ResultSet.Keys /
	// Result.Keys()), as PostgreSQL itself would name it: identical to Alias
	// except for an UNALIASED property lookup, which dawgs projects with no
	// SQL alias at all, so PostgreSQL names the column `?column?` (pinned
	// live by TestTryCypherKeysMatchOracle). Alias stays the Cypher-side
	// name ("n.prop") because planning still needs it -- projectedAliases'
	// duplicate detection and planOrder's alias resolution both key off the
	// name ORDER BY can actually reference, and pg's own placeholder is not
	// referenceable from Cypher.
	//
	// This is the name under dialect.Legacy; a plan made under dialect.V1
	// leaves it empty and sets OutputNameV1 instead. projectionKeys picks.
	OutputName string

	// OutputNameV1 is the column name under dialect.V1, set only by a plan
	// made under it. dawgs v1.0 aliases every RETURN item: an explicit alias
	// as written, case kept, and an unaliased item by its own Cypher text
	// (`n.name`, `count(distinct n)`, `toLower(n.name)`), decoded and
	// truncated as PostgreSQL reads the alias -- see v1RawColumnName and
	// PGColumnNameV1.
	OutputNameV1 string
}

// Projection is the compiled RETURN clause: Distinct is RETURN DISTINCT
// (dedup by the full output tuple); Items is the projection in RETURN
// order.
type Projection struct {
	Distinct bool
	Items    []ProjectionOutput
}

// OrderKey is one ORDER BY item. Symbol names either a RETURN projection
// alias (see planOrder) or, per the controller's amendment ("ORDER BY items
// that aren't projected aliases / bare count aliases" reject), a COUNT
// aggregate alias from the immediately preceding Part's WithClause even
// when that alias is not re-projected in RETURN (the corpus's own
// `WITH DISTINCT u, COUNT(c) AS adminCount RETURN u ORDER BY adminCount
// DESC` shape) -- an executor resolves Symbol against whichever of "this
// row's projected output" or "this row's still-available WITH-stage
// scalars" actually carries it, exactly as eval.go's evalVariableValue
// already checks Row.Scalar before Row.Node.
type OrderKey struct {
	Symbol     string
	Descending bool

	// Expr, when set, is evaluated against each ROW instead of being
	// resolved to a projected column: `RETURN u ORDER BY u.lastlogontimestamp`
	// sorts by a property the projection never outputs, which PostgreSQL
	// allows and an analyst sorting a result table does constantly. Always
	// accompanied by RuntimeNumeric.
	Expr cypher.Expression

	// RuntimeNumeric marks a key whose alias is a bare PROPERTY lookup --
	// a shape no static analysis can prove numeric, because what a property
	// holds is a per-node fact. sortRows serves it only after checking every
	// value it actually sees, and declines the whole query otherwise. See
	// compareRuntimeNumericOrder for the ordering that check licenses.
	RuntimeNumeric bool
}

// Query is Plan's complete output: an executable, plain-data compilation of
// one served Cypher query. Limit == -1 means no LIMIT was specified
// (unbounded); Limit >= 0 is a literal LIMIT value (LIMIT 0 is a valid,
// distinct case: zero rows). Skip defaults to 0 whether or not SKIP was
// written (SKIP 0 and no SKIP are observably identical). Regexes holds
// every distinct `=~` pattern found anywhere in the query, already compiled
// at plan time (regexp.Compile failure rejects the whole query -- see
// checkRegexOperands) and keyed by the pattern's *decoded* text (the same
// string eval.go's Env.compiledRegex would be asked to compile lazily on
// its own) -- an executor may consult this map to skip that lazy compile
// entirely, or may ignore it and let Env's own cache do the work; either way
// the compile-at-most-once guarantee already holds by the time Execute ever
// sees the plan.
//
// Execution invariant this whole file's accept surface depends on (Tasks
// 7-9 implement it, but Plan is written assuming it holds): a served
// Query's results are fully materialized before any row is emitted to the
// caller, and ANY evaluator error encountered anywhere during that
// materialization -- ErrRuntimeCast, ErrCollation, ErrNotComparable,
// ErrUnsupported, or any other eval.go error -- aborts the *whole* query,
// which the engine then delegates to PostgreSQL in full; there is no
// partial serving of a prefix of rows followed by a fallback for the rest.
// This is why Plan is free to accept statically-untypeable constructs whose
// safety can only be confirmed per-row at execution time (e.g.
// `size(n.prop)` when n.prop might not be a list, or `x IN n.prop` when
// n.prop might not be a list at all) -- accepting them is safe precisely
// because a row that turns out to be untypeable never gets emitted on its
// own; it instead aborts materialization and the engine delegates the
// entire query to pg, which is always correct. A "serve what materialized
// successfully, delegate only the rest" execution model would violate this
// contract and require re-auditing every acceptance decision in this file
// that currently relies on it.
//
// Under a final LIMIT with no ORDER BY and no RETURN DISTINCT, the executor
// may stop producing rows once SKIP+LIMIT post-filter rows exist
// (runComponentLimited, pipeline.go). Rows past that cutoff are then never
// evaluated, so an evaluator error lurking there aborts nothing -- the query
// still serves. This matches PostgreSQL, which streams under LIMIT and also
// never evaluates rows past its own cutoff; both outcomes (serve N rows, or
// raise the error) sit inside pg's own nondeterministic behavior envelope for
// such a query. Every row that IS emitted still went through this
// invariant's full evaluation above, so emitted content never diverges from
// what the unlimited path could also have produced.
type Query struct {
	Parts     []Part
	Returning Projection
	Order     []OrderKey
	Skip      int64
	Limit     int64
	Regexes   map[string]*regexp.Regexp

	// ReturnGroup is the implicit grouping a RETURN clause containing
	// aggregates desugars to (desugarReturnAggregates): `RETURN u.domain,
	// COUNT(u)` is `WITH u.domain AS k, COUNT(u) AS a RETURN k, a` with the
	// original column names preserved. nil when RETURN has no aggregate.
	// Applied by runQuery immediately before projection, through the same
	// runWithStage the explicit WITH boundary uses -- one grouping
	// implementation, not two.
	ReturnGroup *WithClause

	// CaseMapped is set when the query maps case anywhere -- toLower(),
	// toUpper() or a `(?i)` regular expression (caseMappedQuery) -- so that
	// Execute can decline it outright under CaseMappingNone.
	CaseMapped bool

	// OrderAliasesV1 lists, under dialect.V1, the final ORDER BY items Order
	// sorts by a RETURN alias where only the query's translation shows that
	// PostgreSQL does too (orderByNamesV1). A caller must decline unless the
	// translation agrees for every one; Execute does not consult it.
	OrderAliasesV1 []OrderAliasCheck

	// UnregisteredEdgeKinds lists, under dialect.V1, the relationship kinds
	// the query's patterns name that the View's kind table does not hold,
	// each once, in the order the plan met them. The plan reads each as
	// matching no edge, which is dawgs v1.0's answer for a kind PostgreSQL
	// does not hold either; the View cannot show that it does not (it learns
	// a kind with the first row carrying it, or at a load), so a caller must
	// confirm every one against PostgreSQL's kind table, or decline. Execute
	// does not consult it.
	UnregisteredEdgeKinds []string
}

// --- Plan entry point ---------------------------------------------------

// Plan walks q (parsed by the caller via frontend.ParseCypher against a
// zero-filter context, exactly as the pg driver parses) and produces an
// executable Query, or ok=false when the query falls outside the
// interpreter's supported subset -- in which case the caller must delegate
// to PostgreSQL, which is always correct for that query. Plan never panics
// (recover() backstops the whole walk: an unexpected AST shape this file
// did not anticipate becomes ok=false, never a crash) and never returns an
// error.
//
// snap.Kinds is the only part of the snapshot Plan consults (to resolve
// label/relationship-type/kind-matcher names to snapshot.KindID); it must be
// non-nil, matching the invariant that Snapshot.Kinds is never nil after
// Build.
//
// d is the dawgs dialect whose answers the plan must reproduce. Plan declines
// every query under dialect.Unknown: an unvetted dawgs version may answer any
// shape differently.
func Plan(q *cypher.RegularQuery, snap *snapshot.View, d dialect.Dialect) (result *Query, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			result, ok = nil, false
		}
	}()

	if d == dialect.Unknown {
		return nil, false
	}
	if q == nil || snap == nil || snap.Kinds() == nil || q.SingleQuery == nil {
		return nil, false
	}

	stages, ok := planStages(q.SingleQuery)
	if !ok {
		return nil, false
	}
	// Shapes the running dawgs answers wrongly or cannot run: declined
	// rather than modelled.
	translated, ok := translationOrder(q, stages, d)
	if !ok || expansionSuffixDiverges(translated, d) || translationGapDiverges(translated, d) ||
		d == dialect.Legacy && !legacyWheresCast(translated) {
		return nil, false
	}

	regexes := map[string]*regexp.Regexp{}
	known := map[string]symKind{}
	countAliases := map[string]bool{}
	numericScalars := map[string]bool{}
	constants := map[string]any{}
	patternSeq := 0
	var unregistered []string

	parts := make([]Part, 0, len(stages))
	for _, st := range stages {
		part, nextKnown, ok := planPart(snap, regexes, &patternSeq, &unregistered, known, numericScalars, constants, st.reading, d.ExpansionDepthCap(), d)
		if !ok {
			return nil, false
		}

		if st.with != nil {
			// planWith serves no shadowing item today; this keeps a wider
			// one from serving what dawgs v1.0 cannot translate.
			if d == dialect.V1 && shadowedBindingReferencedV1(nextKnown, st.with.Projection) {
				return nil, false
			}
			wc, outputKnown, ok := planWith(nextKnown, st.with)
			if !ok {
				return nil, false
			}
			// A WITH carrying only constants -- no variable, no aggregate --
			// references nothing from its input, and dawgs projects it
			// without a FROM: `select 60 as i0`, one row whatever the MATCH
			// before it produced, none included. The evaluator keeps one
			// row per input row, as Cypher does. The two agree only on the
			// single empty row a query that opens with the WITH starts
			// from.
			if len(wc.GroupKeys) == 0 && len(wc.Aggregates) == 0 && len(st.reading) > 0 {
				return nil, false
			}
			part.With = &wc
			known = outputKnown
			countAliases = countAliasSet(wc)
			numericScalars = numericScalarSet(wc)
			constants = constantValues(wc)
		} else {
			known = nextKnown
		}

		parts = append(parts, part)

		if st.ret != nil {
			if countShortestSteps(parts) > 1 {
				// Defensive (a shortest pattern must be the only pattern of
				// the query's first part, so this cannot fire any more):
				// "more than one shortestPath/allShortestPaths pattern part
				// per query" -- a conservative tightening: the corpus never
				// needs more than one, and this planner has not verified how
				// pg/dawgs' translation composes two independent shortest-
				// path searches (each potentially with its own endpoint set)
				// within one query, so it declines rather than guess. Scoped
				// across every Part of the whole Query, not just one Part,
				// since a two-Part (one-WITH-boundary) query could otherwise
				// smuggle a second shortestPath past a per-Part-only check.
				return nil, false
			}
			var orderChecks []OrderAliasCheck
			if d == dialect.V1 {
				checks, ok := orderByNamesV1(known, countAliases, st.ret)
				if !ok {
					return nil, false
				}
				orderChecks = checks
			} else if orderByNameMisresolved(known, st.ret) {
				return nil, false
			}
			if d == dialect.V1 && shadowedBindingReferencedV1(known, st.ret.Projection) {
				return nil, false
			}
			ret, returnGroup, groupKnown, ok := desugarReturnAggregates(known, st.ret, d)
			if !ok {
				return nil, false
			}
			if returnGroup != nil && !groupKeysNumbersCanonical(snap, returnGroup) {
				return nil, false
			}
			if returnGroup != nil {
				// After grouping, only the synthesized aliases survive --
				// the same scoping an explicit WITH imposes. countAliases /
				// numericScalars carry the COUNT aliases so planOrder's
				// numeric-alias rule admits `ORDER BY count(u)`.
				known = groupKnown
				countAliases = countAliasSet(*returnGroup)
				numericScalars = numericScalarSet(*returnGroup)
				constants = constantValues(*returnGroup)
			}
			proj, order, skip, limit, ok := planReturn(snap, known, countAliases, numericScalars, constants, ret, d)
			if !ok {
				return nil, false
			}
			if !admitOptionalProjection(parts, returnGroup, &proj, order) {
				return nil, false
			}
			return &Query{
				Parts:          parts,
				Returning:      proj,
				Order:          order,
				Skip:           skip,
				Limit:          limit,
				Regexes:        regexes,
				ReturnGroup:    returnGroup,
				CaseMapped:     caseMappedQuery(q, regexes),
				OrderAliasesV1: orderChecks,

				UnregisteredEdgeKinds: unregistered,
			}, true
		}
	}

	// No stage carried a RETURN: malformed (every real query ends in a
	// RETURN once UpdatingClauses are already rejected).
	return nil, false
}

// queryStage is one segment of the pipeline Plan walks: a run of
// ReadingClauses, optionally followed by either a WITH boundary (with) or
// the query's final RETURN (ret) -- never both.
type queryStage struct {
	reading []*cypher.ReadingClause
	with    *cypher.With
	ret     *cypher.Return
}

// planStages normalizes q's SinglePartQuery/MultiPartQuery shape into a flat
// list of queryStages. Only two shapes are accepted: a bare SinglePartQuery
// (no WITH at all -- the overwhelming majority of served queries, including
// every prebuilt shortestPath shape), or a MultiPartQuery with *exactly one*
// intermediate part (exactly one WITH boundary) -- "multi-part WITH beyond
// the supported pipeline" (two or more WITH boundaries) is rejected here.
// Mutating clauses (UpdatingClauses, including MERGE) anywhere reject
// immediately.
func planStages(sq *cypher.SingleQuery) ([]queryStage, bool) {
	switch {
	case sq.SinglePartQuery != nil && sq.MultiPartQuery == nil:
		spq := sq.SinglePartQuery
		if len(spq.UpdatingClauses) != 0 || spq.Return == nil {
			return nil, false
		}
		return []queryStage{{reading: spq.ReadingClauses, ret: spq.Return}}, true

	case sq.MultiPartQuery != nil && sq.SinglePartQuery == nil:
		mpq := sq.MultiPartQuery
		if len(mpq.Parts) != 1 {
			return nil, false
		}
		p0 := mpq.Parts[0]
		if p0 == nil || len(p0.UpdatingClauses) != 0 || p0.With == nil {
			return nil, false
		}
		final := mpq.SinglePartQuery
		if final == nil || len(final.UpdatingClauses) != 0 || final.Return == nil {
			return nil, false
		}
		return []queryStage{
			{reading: p0.ReadingClauses, with: p0.With},
			{reading: final.ReadingClauses, ret: final.Return},
		}, true

	default:
		// Neither set, or (structurally impossible) both set.
		return nil, false
	}
}

func countAliasSet(wc WithClause) map[string]bool {
	out := make(map[string]bool, len(wc.Aggregates))
	for _, agg := range wc.Aggregates {
		if agg.Count != nil {
			out[agg.Alias] = true
		}
	}
	return out
}

// numericScalarSet returns every alias wc carries forward that is
// statically guaranteed to hold a genuine number on every row -- a
// `<literal> AS name` WithConstant whose literal is itself numeric (planWith
// builds WithConstant.Value via evalLiteralValue, which normalizes every
// numeric literal -- int64, uint64, or float64 -- to a Go float64, this
// package's own post-JSON numeric representation), or a `COUNT(...) AS
// name` WithAggregate (countAggregate always produces a float64). See
// partBuilder.numericScalars' own doc for why the next Part's
// checkComparison (relationalComparisonSafe) needs this: a bare
// reference to such an alias has no numeric-literal AST shape of its own
// for isStaticallyNumericScalar to recognize directly.
func numericScalarSet(wc WithClause) map[string]bool {
	out := make(map[string]bool, len(wc.Aggregates)+len(wc.Constants))
	for _, agg := range wc.Aggregates {
		if agg.Count != nil {
			out[agg.Alias] = true
		}
	}
	for _, c := range wc.Constants {
		if _, ok := c.Value.(float64); ok {
			out[c.Alias] = true
		}
	}
	return out
}

// constantValues returns the value of every constant wc carries forward, by
// alias: what sqlClassOf types a reference to one by, and what constantValue
// computes with.
func constantValues(wc WithClause) map[string]any {
	out := make(map[string]any, len(wc.Constants))
	for _, c := range wc.Constants {
		out[c.Alias] = c.Value
	}
	return out
}

// HasAllShortestPaths reports whether any Part of q, OPTIONAL MATCH Parts
// included, holds an allShortestPaths() step -- the one pattern whose answer
// depends on Env.AllShortestPerPair.
func (q *Query) HasAllShortestPaths() bool {
	for i := range q.Parts {
		for p := &q.Parts[i]; p != nil; p = p.Optional {
			for _, step := range p.Chains {
				if step.Shortest == ShortestAll {
					return true
				}
			}
		}
	}
	return false
}

// AllShortestPathsHavePatternPredicate reports whether the WHERE clause of a
// Part with an allShortestPaths() step holds a pattern predicate, at any
// depth. dawgs applies one to the paths the search returned, while the
// executor filters the endpoints by it before the search. The answers agree
// only where the search resolves every pair at its own length
// (Env.AllShortestPerPair).
func (q *Query) AllShortestPathsHavePatternPredicate() bool {
	for i := range q.Parts {
		for p := &q.Parts[i]; p != nil; p = p.Optional {
			for _, step := range p.Chains {
				if step.Shortest == ShortestAll && holdsPatternPredicate(p.Where) {
					return true
				}
			}
		}
	}
	return false
}

// UnrolledRanges counts the Steps of q planned with Step.UnrolledRange. The
// plan is right only where dawgs' translation unrolls the same ones.
func (q *Query) UnrolledRanges() int {
	count := 0
	for i := range q.Parts {
		for p := &q.Parts[i]; p != nil; p = p.Optional {
			for _, step := range p.Chains {
				if step.UnrolledRange {
					count++
				}
			}
		}
	}
	return count
}

// countShortestSteps counts every Step across every given Part whose
// Shortest is not ShortestNone -- i.e. every shortestPath()/
// allShortestPaths() pattern part compiled so far, across the whole Query
// (not just one Part), for Plan's "more than one shortestPath pattern part
// per query" reject rule.
func countShortestSteps(parts []Part) int {
	n := 0
	for _, p := range parts {
		for _, step := range p.Chains {
			if step.Shortest != ShortestNone {
				n++
			}
		}
	}
	return n
}

// --- Symbol table --------------------------------------------------------

// symKind classifies what a pattern variable's name is bound to, for
// checkExpr's default-deny validation: which operations are legal on it
// mirrors exactly what eval.go's runtime dispatch (Row.Node/Edge/PathVar/
// Scalar) would accept, so Plan never accepts a query eval.go would answer
// with ErrUnsupported at row-evaluation time.
type symKind uint8

const (
	symNode symKind = iota
	symEdge
	// symEdgeList is the variable of a relationship with a range, which names
	// the list of the walk's edges (edgecomposite[] in dawgs' SQL). It can be
	// returned, carried through WITH and counted; PostgreSQL refuses it where
	// an edge belongs (type(), id(), a kind test, a comparison), so checkExpr
	// declines it there. Wider than it must be: a condition on the variable
	// alone, in the WHERE of its own clause, dawgs applies to each edge.
	symEdgeList
	// symPath is a named path variable, from either a shortestPath()/
	// allShortestPaths() pattern or an ordinary chain (`MATCH p = ...`).
	// eval.go has no path-value model (see Row.PathVar's doc comment), so a
	// symPath variable is rejected by checkExpr's generic Variable case
	// everywhere; the *only* legal reference is the sole, bare content of a
	// RETURN/WITH projection item, special-cased directly in planReturn.
	symPath
	// symScalar is a plain WITH-carried value: a passed-through node/edge
	// variable's own kind is preserved instead (see planWith) -- symScalar
	// specifically means a WITH COUNT(...) alias or a WITH <literal> AS
	// name constant, both plain float64/string/bool/nil values from here
	// on.
	symScalar
	// symCollectAlias is a WITH COLLECT(sym) AS alias binding: legal *only*
	// as the direct right-hand operand of IN/NOT IN (checkInOperands);
	// referenced any other way, checkExpr's generic Variable case rejects
	// it (the "collect outside pure IN-membership consumption" rule).
	symCollectAlias
)

func cloneKnown(m map[string]symKind) map[string]symKind {
	out := make(map[string]symKind, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// --- Part construction: patterns + WHERE ---------------------------------

// partBuilder accumulates one Part's Chains/Nodes while walking its
// ReadingClauses, and separately validates+pushes down that Part's WHERE
// conjuncts once every pattern has been processed (so WHERE validation sees
// the Part's complete symbol table, regardless of which ReadingClause
// introduced which variable).
type partBuilder struct {
	snap    *snapshot.View
	known   map[string]symKind
	nodes   map[string]*NodeConstraint
	chains  []Step
	anon    int
	regexes map[string]*regexp.Regexp // shared across the whole Query

	// numericScalars names every symbol carried into this Part (via the
	// preceding Part's WithClause, if any) that is statically GUARANTEED to
	// hold a genuine number on every row: a `<literal> AS name` WithConstant
	// whose literal is itself numeric, or a `COUNT(...) AS name`
	// WithAggregate (countAggregate always produces a float64 -- see its own
	// doc). Empty for Part[0] (nothing has been carried into it yet).
	// relationalComparisonSafe consults this so that a bare
	// reference to such a carried alias -- the corpus's own `WITH 60 AS
	// days ... WHERE m.threshold > days` shape -- counts as statically
	// numeric even though, as a bare *cypher.Variable, it carries no
	// numeric-literal AST shape of its own for isStaticallyNumericScalar to
	// see directly.
	numericScalars map[string]bool

	// constants holds the value of each carried `<literal> AS name`
	// WithConstant, a float64 or a string. sqlClassOf types a reference to a
	// string one as text, as dawgs does (`s0.i0` is a text column), and
	// constantValue computes with them.
	constants map[string]any

	// patternSeq numbers path patterns across the whole Query (Step.Pattern);
	// every partBuilder of one Plan call shares it.
	patternSeq *int

	// unregistered collects Query.UnregisteredEdgeKinds (edgeKindIDs),
	// shared like patternSeq. It is nil for the builder of a RETURN, which
	// plans no pattern of its own.
	unregistered *[]string

	// depthCap is the hop bound a variable-length pattern with no upper
	// bound resolves to: the plan's dialect.Dialect.ExpansionDepthCap. See
	// buildStep.
	depthCap int

	// dialect is the plan's dialect, which decides how Steps share an
	// EdgeScope (drawEdgeScope). clauseScope is the EdgeScope of the MATCH
	// clause being walked under dialect.V1, or 0 before the clause's first
	// pattern part has drawn one; beginClause resets it.
	dialect     dialect.Dialect
	clauseScope int

	// shortestSteps indexes pb.chains entries produced by a shortestPath/
	// allShortestPaths pattern, for the post-WHERE endpoint-constraint and
	// HasExplicitEndpointInequality finalize pass.
	shortestSteps []int

	// desugaredEqualities accumulates one `sym.k = <literal>` Comparison per
	// key of every inline node-pattern property map encountered while
	// walking this Part's patterns (see addNodePattern/desugarPropertyMap),
	// in pattern-then-sorted-key order. planPart folds these into
	// whereConjuncts -- and therefore into the ordinary checkExpr/pushdown
	// pipeline and ultimately Part.Where -- exactly like any WHERE-clause
	// conjunct the query text wrote directly, so Part.Where stays complete
	// and sufficient on its own; pushdown separately re-derives the
	// redundant NodeConstraint.Predicates copy for these same conjuncts,
	// same as it does for any other single-symbol conjunct.
	desugaredEqualities []cypher.Expression

	// touched is a scratch set, reset before each top-level WHERE conjunct
	// or RETURN/WITH item is checked, recording which known symbols
	// checkExpr's walk actually referenced -- the mechanism pushdown (WHERE
	// conjuncts) and RETURN-item bookkeeping use, so the whole tree only
	// needs to be walked once per item.
	touched map[string]bool

	// multiClause is set while the WHERE conjuncts of a Part with more than
	// one reading clause -- several MATCH clauses, or an OPTIONAL MATCH --
	// are checked, and for an OPTIONAL MATCH's own WHERE. dawgs places every
	// pattern predicate of such a Part, the first clause's included, inside
	// the CTE its last clause is still defining, and the subquery refers to
	// that CTE by name, which PostgreSQL rejects (42P01, missing FROM-clause
	// entry), so checkPatternPredicate declines.
	multiClause bool

	// optional marks the builder of an OPTIONAL MATCH's Part, none of whose
	// ranges dawgs v0.x unrolls (Step.UnrolledRange).
	optional bool
}

// planPart builds one Part from reading (that stage's ReadingClauses),
// seeded with carried (symbols already bound before this Part -- non-empty
// only for the stage after a WITH boundary) and numericScalars (see
// partBuilder.numericScalars' own doc -- likewise non-empty only after a
// WITH boundary). It returns the built Part and this Part's own final
// symbol table (carried forward as-is unless the caller applies a WITH on
// top of it). d is the plan's dialect, for the relationship-uniqueness scope
// (Step.EdgeScope).
func planPart(snap *snapshot.View, regexes map[string]*regexp.Regexp, patternSeq *int, unregistered *[]string, carried map[string]symKind, numericScalars map[string]bool, constants map[string]any, reading []*cypher.ReadingClause, depthCap int, d dialect.Dialect) (Part, map[string]symKind, bool) {
	pb := &partBuilder{
		snap:           snap,
		known:          cloneKnown(carried),
		nodes:          map[string]*NodeConstraint{},
		regexes:        regexes,
		numericScalars: numericScalars,
		constants:      constants,
		patternSeq:     patternSeq,
		unregistered:   unregistered,
		depthCap:       depthCap,
		dialect:        d,
	}

	var whereConjuncts []cypher.Expression

	// An OPTIONAL MATCH is split out and planned as its own Part. Only a
	// single one, only as the LAST reading clause, and only with at least
	// one mandatory MATCH before it to join against: an OPTIONAL MATCH with
	// nothing to its left has no left side, and a mandatory clause AFTER one
	// would have to filter rows the optional clause was supposed to preserve.
	mandatory, optionalClause, ok := splitOptionalMatch(reading)
	if !ok {
		return Part{}, nil, false
	}

	for _, rc := range mandatory {
		if rc == nil || rc.Unwind != nil || rc.Match == nil {
			return Part{}, nil, false
		}
		m := rc.Match
		if len(m.Pattern) == 0 {
			return Part{}, nil, false
		}
		pb.beginClause()
		for _, pp := range m.Pattern {
			if !pb.addPatternPart(pp) {
				return Part{}, nil, false
			}
		}
		if m.Where != nil {
			for _, top := range m.Where.GetAll() {
				whereConjuncts = append(whereConjuncts, flattenTopLevelConjuncts(top)...)
			}
		}
	}

	// Fold every inline-map-desugared equality into the same conjunct list
	// a written-out WHERE clause would populate, so Part.Where ends up
	// complete and sufficient by construction -- see Part's doc.
	whereConjuncts = append(whereConjuncts, pb.desugaredEqualities...)

	pb.multiClause = len(mandatory) > 1 || optionalClause != nil
	for _, conjunct := range whereConjuncts {
		pb.touched = map[string]bool{}
		if !pb.checkExpr(conjunct, true) {
			return Part{}, nil, false
		}
		if !pb.pushdown(conjunct) {
			return Part{}, nil, false
		}
	}
	pb.multiClause = false

	if !pb.finalizeShortestPaths(whereConjuncts) {
		return Part{}, nil, false
	}

	part := Part{
		Chains: pb.chains,
		Nodes:  pb.nodes,
		Where:  rebuildConjunction(whereConjuncts),
	}
	if optionalClause == nil {
		return part, pb.known, true
	}

	optPart, optKnown, ok := planOptionalPart(snap, regexes, numericScalars, constants, pb, optionalClause)
	if !ok {
		return Part{}, nil, false
	}
	shared := sharedNodeSymbols(part.Nodes, optPart.Nodes)
	if len(shared) == 0 {
		// Nothing in common means the optional pattern is a product against
		// every mandatory row rather than a lookup, and a null-padded product
		// is a shape nothing in the corpus writes. Decline rather than build
		// it.
		return Part{}, nil, false
	}
	part.Optional, part.OptionalShared = &optPart, shared
	return part, optKnown, true
}

// splitOptionalMatch separates a stage's reading clauses into the mandatory
// ones and its single trailing OPTIONAL MATCH, if any. See Part.Optional for
// why the shape is restricted this narrowly.
func splitOptionalMatch(reading []*cypher.ReadingClause) (mandatory []*cypher.ReadingClause, optional *cypher.ReadingClause, ok bool) {
	for i, rc := range reading {
		if rc == nil || rc.Match == nil {
			// Left for the mandatory loop's own validation to reject, so
			// every non-Match reading clause keeps failing in one place.
			mandatory = append(mandatory, rc)
			continue
		}
		if !rc.Match.Optional {
			if optional != nil {
				return nil, nil, false
			}
			mandatory = append(mandatory, rc)
			continue
		}
		if optional != nil || i != len(reading)-1 || i == 0 {
			return nil, nil, false
		}
		optional = rc
	}
	return mandatory, optional, true
}

// planOptionalPart plans an OPTIONAL MATCH clause as a Part of its own,
// seeded from the mandatory Part's builder so a symbol the mandatory pattern
// already bound resolves to the same variable rather than being introduced
// afresh.
//
// Every shared symbol carries the mandatory Part's OWN NodeConstraint into
// the optional Part. That is a narrowing the left join cannot observe --
// every row the join can match already satisfies those constraints, because
// it came from the mandatory side -- and without it the optional pattern's
// bare `(u)` would anchor on a full scan where the mandatory one anchored on
// a kind bitmap.
func planOptionalPart(snap *snapshot.View, regexes map[string]*regexp.Regexp, numericScalars map[string]bool, constants map[string]any, outer *partBuilder, rc *cypher.ReadingClause) (Part, map[string]symKind, bool) {
	if rc.Unwind != nil || rc.Match == nil || len(rc.Match.Pattern) == 0 {
		return Part{}, nil, false
	}

	pb := &partBuilder{
		snap:           snap,
		known:          cloneKnown(outer.known),
		nodes:          map[string]*NodeConstraint{},
		regexes:        regexes,
		numericScalars: numericScalars,
		constants:      constants,
		patternSeq:     outer.patternSeq,
		unregistered:   outer.unregistered,
		depthCap:       outer.depthCap,
		dialect:        outer.dialect,
		multiClause:    true,
		optional:       true,
		// Anonymous nodes go on numbering from the mandatory side's: a
		// counter restarted here named the optional `(:G)` like the
		// mandatory `()`, and the two were joined as one node.
		anon: outer.anon,
	}

	// nodes starts EMPTY, deliberately: it must end up holding exactly the
	// symbols this optional pattern mentions, because that set is what
	// sharedNodeSymbols intersects to find the join key. Pre-seeding it with
	// the mandatory Part's symbols made every one of them look shared, so a
	// genuinely disjoint OPTIONAL MATCH (nothing in common, hence a
	// null-padded product) was accepted and served instead of declined.
	//
	// The OPTIONAL MATCH is a clause of its own, whose edges the mandatory
	// clause's do not constrain.
	pb.beginClause()
	for _, pp := range rc.Match.Pattern {
		if !pb.addPatternPart(pp) {
			return Part{}, nil, false
		}
	}

	// The left join the executor computes -- every mandatory row once per
	// optional match, or once null-padded -- is dawgs' answer for one
	// pattern of one step only. dawgs builds the optional side hop by hop
	// and pattern by pattern and left-joins only the LAST hop: every
	// earlier one is an inner join, so a row whose first hop fails is
	// dropped, and one whose first hop succeeds keeps it with only the last
	// hop null-padded. That is dawgs before v0.9.1, which left-joins the
	// whole pattern instead; every supported release before v9.9.0 ships
	// the older form, and this engine serves them all, so the shape stays
	// declined. A shortest-path step is not that left join either.
	if len(rc.Match.Pattern) != 1 || len(pb.chains) != 1 || pb.chains[0].Shortest != ShortestNone {
		return Part{}, nil, false
	}
	// A fixed-length step between two nodes the mandatory side bound joins
	// the edge to the first and then the node table again for the second --
	// `join node n1 on (s1.n1).id = e0.end_id`, a condition that never
	// mentions n1 -- so each match comes back once per node in the graph.
	// (A variable-length step is lowered differently and agrees.)
	step := pb.chains[0]
	_, fromBound := outer.known[step.FromSym]
	_, toBound := outer.known[step.ToSym]
	if step.Range == nil && fromBound && toBound {
		return Part{}, nil, false
	}

	// Now that the pattern's own symbols are known, narrow the shared ones
	// with what the mandatory Part already requires of them. The join can
	// never observe this -- every row it can match came from the mandatory
	// side and so already satisfies them -- but without it the optional
	// pattern's bare `(u)` anchors on a full scan where the mandatory one
	// anchored on a kind bitmap.
	for sym, inner := range pb.nodes {
		outerNC, shared := outer.nodes[sym]
		if !shared || outerNC == nil || inner == nil {
			continue
		}
		inner.Kinds = append(inner.Kinds, outerNC.Kinds...)
		inner.Predicates = append(inner.Predicates, outerNC.Predicates...)
		if inner.ObjectIDAnchor == nil {
			inner.ObjectIDAnchor = outerNC.ObjectIDAnchor
		}
		inner.IDs = append(inner.IDs, outerNC.IDs...)
	}

	var whereConjuncts []cypher.Expression
	if rc.Match.Where != nil {
		for _, top := range rc.Match.Where.GetAll() {
			whereConjuncts = append(whereConjuncts, flattenTopLevelConjuncts(top)...)
		}
	}
	whereConjuncts = append(whereConjuncts, pb.desugaredEqualities...)
	for _, conjunct := range whereConjuncts {
		pb.touched = map[string]bool{}
		if !pb.checkExpr(conjunct, true) {
			return Part{}, nil, false
		}
		if !pb.pushdown(conjunct) {
			return Part{}, nil, false
		}
	}
	if !pb.finalizeShortestPaths(whereConjuncts) {
		return Part{}, nil, false
	}

	return Part{
		Chains: pb.chains,
		Nodes:  pb.nodes,
		Where:  rebuildConjunction(whereConjuncts),
	}, pb.known, true
}

// admitOptionalProjection validates a RETURN against the OPTIONAL MATCH
// symbols a query carries, and marks the items that can come back unbound.
//
// The rule is deliberately blunt: once any Part has an OPTIONAL MATCH, every
// RETURN item must be a BARE VARIABLE and the query must have no ORDER BY.
// The reason is null propagation. `RETURN g.name` where g went unmatched is
// null in PostgreSQL, and so is every expression built on it, but this
// package's evaluator has no notion of "this symbol is absent, so everything
// reading it is too" -- it reports an unbound variable as an unsupported
// expression. Serving those shapes would mean inventing that propagation and
// getting it to agree with pg's everywhere, which is exactly the kind of
// half-understood representation that produces a SERVED WRONG ANSWER rather
// than a decline. A bare variable needs none of it: bound projects as the
// node, unbound projects as null, and there is nothing in between.
//
// A RETURN with aggregates (group, non-nil) was already rewritten by
// desugarReturnAggregates, so its items are bare variables by construction
// and the rule has to be applied to what they stand for. COUNT(sym) and
// COUNT(*) are fine: countAggregate tests every row for a NULL sym. A bare
// node/edge group key is a GroupKeys entry and projects exactly like a bare
// RETURN variable, null included. A computed group key is admitted only
// when it is a property of a MANDATORY symbol (`u.name`, never null-padded);
// anything else -- an optional symbol's property, a function call, any
// expression that could read an optional symbol -- declines, for the same
// null-propagation reason as above.
//
// Everything this refuses is delegated and answered correctly by PostgreSQL.
func admitOptionalProjection(parts []Part, group *WithClause, proj *Projection, order []OrderKey) bool {
	for i := range parts {
		if !optionalJoinKeysEveryMandatoryNode(&parts[i], group, proj) {
			return false
		}
	}
	optional := optionalOnlySymbols(parts)
	if len(optional) == 0 {
		return true
	}
	if len(order) > 0 {
		return false
	}
	if group != nil {
		for _, c := range group.Computed {
			pl, isLookup := unwrapParens(c.Expr).(*cypher.PropertyLookup)
			if !isLookup || pl == nil {
				return false
			}
			v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
			if !isVar || v == nil || optional[v.Symbol] {
				return false
			}
		}
	}
	for i := range proj.Items {
		v, isVar := unwrapParens(proj.Items[i].Expr).(*cypher.Variable)
		if !isVar || v == nil {
			return false
		}
		if optional[v.Symbol] {
			proj.Items[i].Optional = true
		}
	}
	return true
}

// optionalJoinKeysEveryMandatoryNode reports whether dawgs keys the left
// join of part's OPTIONAL MATCH on every node of the mandatory pattern, as
// leftJoinOptional's repeated-row decline assumes. dawgs builds the
// optional CTE FROM the mandatory one and left-joins the two ON its
// columns, so k copies of one mandatory row with m optional matches come
// back k*k*m times, and the engine declines a repeat it sees. But dawgs
// carries a mandatory node into that CTE only when the rest of the query
// refers to it: `MATCH (u)-[:M]->(x) OPTIONAL MATCH (u)-[:M]->(g) RETURN u,
// g` drops x, so two rows that differ only in x are a repeat to dawgs and
// not to the engine, which answered k*m. Counted as referred to here: a
// node the optional pattern shares (the join key), and one the projection
// after the Part -- its WITH, or the RETURN for the last Part -- names as a
// bare variable, a grouping key or an aggregate's argument. A node
// mentioned only in a WHERE or through a property is not counted, which
// can only over-decline. A RETURN DISTINCT without aggregates is exempt: it
// removes the repeats either way.
func optionalJoinKeysEveryMandatoryNode(part *Part, group *WithClause, proj *Projection) bool {
	if part.Optional == nil {
		return true
	}
	referred := map[string]bool{}
	for _, sym := range part.OptionalShared {
		referred[sym] = true
	}
	referClause := func(wc *WithClause) {
		for _, key := range wc.GroupKeys {
			referred[key] = true
		}
		for _, agg := range wc.Aggregates {
			switch {
			case agg.Count != nil:
				referred[agg.Count.Sym] = true
			case agg.Collect != nil:
				referred[agg.Collect.Sym] = true
			}
		}
	}
	switch {
	case part.With != nil:
		referClause(part.With)
	case group != nil:
		referClause(group)
	case proj.Distinct:
		return true
	default:
		for _, item := range proj.Items {
			if v, isVar := unwrapParens(item.Expr).(*cypher.Variable); isVar && v != nil {
				referred[v.Symbol] = true
			}
		}
	}
	for sym := range part.Nodes {
		if !referred[sym] {
			return false
		}
	}
	return true
}

// optionalOnlySymbols returns the node symbols that exist ONLY because an
// OPTIONAL MATCH introduced them -- the ones a row can leave unbound. A
// symbol the mandatory pattern also binds (the join key) is always bound and
// is deliberately not included.
func optionalOnlySymbols(parts []Part) map[string]bool {
	out := map[string]bool{}
	for i := range parts {
		opt := parts[i].Optional
		if opt == nil {
			continue
		}
		shared := map[string]bool{}
		for _, sym := range parts[i].OptionalShared {
			shared[sym] = true
		}
		for sym := range opt.Nodes {
			if !shared[sym] {
				out[sym] = true
			}
		}
	}
	return out
}

// sharedNodeSymbols returns the node symbols both Parts constrain, sorted so
// the join key is built in a stable order on both sides.
func sharedNodeSymbols(outer, inner map[string]*NodeConstraint) []string {
	var out []string
	for sym := range inner {
		if _, both := outer[sym]; both {
			out = append(out, sym)
		}
	}
	sort.Strings(out)
	return out
}

// rebuildConjunction ANDs conjuncts back together for storage on Part.Where:
// nil for none, the bare expression for exactly one (avoiding a pointless
// single-element Conjunction wrapper), or a *cypher.Conjunction otherwise.
func rebuildConjunction(conjuncts []cypher.Expression) cypher.Expression {
	switch len(conjuncts) {
	case 0:
		return nil
	case 1:
		return conjuncts[0]
	default:
		return cypher.NewConjunction(conjuncts...)
	}
}

// flattenTopLevelConjuncts expands expr into a flat list of top-level AND
// conjuncts, recursively unwrapping *cypher.Conjunction nodes -- bare, or
// wrapped in a *cypher.Parenthetical -- so a query written with nested ANDs
// and/or parentheses around them produces the same flat list as one written
// without. A Parenthetical wrapping anything else (a Disjunction, a
// Negation, a bare comparison, a KindMatcher, ...) is left exactly as parsed
// and becomes a single conjunct. Ported from recognize.go's
// flattenConjuncts, simplified to never fail: a malformed/nil node just
// becomes (or is dropped from) the flat list, and checkExpr's own nil
// handling rejects it when checked.
func flattenTopLevelConjuncts(expr cypher.Expression) []cypher.Expression {
	switch e := expr.(type) {
	case nil:
		return nil
	case *cypher.Conjunction:
		if e == nil {
			return nil
		}
		var out []cypher.Expression
		for _, sub := range e.GetAll() {
			out = append(out, flattenTopLevelConjuncts(sub)...)
		}
		return out
	case *cypher.Parenthetical:
		if e == nil || e.Expression == nil {
			return nil
		}
		if _, isConj := e.Expression.(*cypher.Conjunction); isConj {
			return flattenTopLevelConjuncts(e.Expression)
		}
		return []cypher.Expression{expr}
	default:
		return []cypher.Expression{expr}
	}
}

// declareSymbol registers sym as kind, or -- if sym is already known within
// this Part -- confirms it was declared with the *same* kind. This is what
// implements "duplicate variable reuse... joins by identity" for node
// variables: a node pattern variable bound more than once (e.g.
// `(a)-->(b), (b)-->(a)` reusing "a" and "b", or the same node pattern
// appearing in two sequential MATCH clauses) is supported, with the
// executor required to resolve every occurrence to the *same* concrete
// node -- but reusing a name across genuinely different roles (a node
// pattern here, a relationship pattern there) is rejected rather than
// silently picked one way.
//
// This identity-joining reuse is deliberately NOT extended to relationship
// variables: buildStep binds an edge symbol via declareEdgeSymbol instead,
// which rejects any second occurrence outright (this package implements no
// general, name-driven relationship-identity join the way node reuse gets
// -- see buildStep's doc, which also covers the narrower, closing-Step-only
// edge-uniqueness check the executor does implement). Nor to path
// variables, which declarePathSymbol binds with the same outright rejection.
func (pb *partBuilder) declareSymbol(sym string, kind symKind) bool {
	if existing, ok := pb.known[sym]; ok {
		return existing == kind
	}
	pb.known[sym] = kind
	return true
}

// declareEdgeSymbol registers sym as bound to a relationship pattern
// occurrence, as an edge or a range's list of them (symEdgeList), rejecting
// outright if sym already names *anything* (a prior edge binding, or a
// node/path variable of the same name) -- see buildStep's doc for why edge
// symbols do not get declareSymbol's node-friendly identity-joining reuse.
func (pb *partBuilder) declareEdgeSymbol(sym string, kind symKind) bool {
	if _, exists := pb.known[sym]; exists {
		return false
	}
	pb.known[sym] = kind
	return true
}

// declarePathSymbol registers sym as a named path variable, rejecting
// outright if sym already names anything -- a node, an edge, or another path,
// whether from an earlier pattern of the same MATCH, an earlier MATCH clause,
// or the mandatory side of an OPTIONAL MATCH. A path is not an identity that
// two patterns can join on: dawgs builds the path value from whichever
// pattern assigns it last and never compares the two, so `p = A, p = B` (or
// the same name in two clauses) is B's path, unjoined, where binding both
// patterns' steps to one PathSym returned A's path, or A and B spliced into
// one when they share a node.
func (pb *partBuilder) declarePathSymbol(sym string) bool {
	if _, exists := pb.known[sym]; exists {
		return false
	}
	pb.known[sym] = symPath
	return true
}

func (pb *partBuilder) nodeConstraint(sym string) *NodeConstraint {
	nc, ok := pb.nodes[sym]
	if !ok {
		nc = &NodeConstraint{}
		pb.nodes[sym] = nc
	}
	return nc
}

// symbolFor returns v's own symbol, or synthesizes a fresh one for an
// anonymous pattern element (`(  )`/`-->()`, Variable == nil or ""). "$" can
// never collide with a real Cypher identifier (parameters use it as a
// prefix, but identifiers cannot contain it at all), so these synthetic
// names are safe by construction.
func (pb *partBuilder) symbolFor(v *cypher.Variable) string {
	if v != nil && v.Symbol != "" {
		return v.Symbol
	}
	pb.anon++
	return "$anon" + itoa(pb.anon)
}

// itoa avoids importing strconv purely for this one call site.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// addPatternPart processes one PatternPart (one comma-separated pattern
// within a single MATCH): either a shortestPath()/allShortestPaths() call
// (delegated to addShortestPathPart) or an ordinary node-relationship-node...
// chain of any length, including a bare isolated node pattern (length 1,
// contributing a Nodes entry and no Step).
func (pb *partBuilder) addPatternPart(part *cypher.PatternPart) bool {
	if part == nil || len(part.PatternElements) == 0 {
		return false
	}
	if part.ShortestPathPattern && part.AllShortestPathsPattern {
		return false
	}
	if part.ShortestPathPattern || part.AllShortestPathsPattern {
		return pb.addShortestPathPart(part)
	}
	if len(part.PatternElements)%2 != 1 {
		return false // must alternate node, rel, node, rel, ..., node
	}

	pathSym := ""
	if part.Variable != nil && part.Variable.Symbol != "" {
		pathSym = part.Variable.Symbol
		if !pb.declarePathSymbol(pathSym) {
			return false
		}
	}

	firstNode, isNode := part.PatternElements[0].AsNodePattern()
	if !isNode || firstNode == nil {
		return false
	}
	// A pattern that is nothing but a node variable bound earlier -- by an
	// earlier pattern, clause or Part, or the mandatory side of an OPTIONAL
	// MATCH -- is not joined to that binding in dawgs' SQL: `MATCH (s)-[:R]->
	// (t) MATCH (t)` lowers to `from s0, node n1`, a cross join with no
	// condition on n1, so every row comes back once per node in the graph.
	// The identity join the executor would make is not that answer, and
	// imitating a row count that depends on the graph's size is no answer
	// worth serving, so it declines. Inside a longer pattern the re-mention
	// is a real join and stays served.
	if len(part.PatternElements) == 1 && firstNode.Variable != nil && firstNode.Variable.Symbol != "" {
		if _, bound := pb.known[firstNode.Variable.Symbol]; bound {
			return false
		}
	}
	fromSym, ok := pb.addNodePattern(firstNode)
	if !ok {
		return false
	}

	stepsBefore := len(pb.chains)
	pattern := pb.nextPattern()
	scope, ok := pb.drawEdgeScope(pattern)
	if !ok {
		return false
	}

	for i := 1; i+1 < len(part.PatternElements); i += 2 {
		rel, isRel := part.PatternElements[i].AsRelationshipPattern()
		if !isRel || rel == nil {
			return false
		}
		toNode, isNode := part.PatternElements[i+1].AsNodePattern()
		if !isNode || toNode == nil {
			return false
		}
		toSym, ok := pb.addNodePattern(toNode)
		if !ok {
			return false
		}
		// An undirected relationship is served only as a pattern's first
		// step between two different variables, the one shape dawgs v0.x
		// lowers to "either direction, endpoints differ" -- the Step's own
		// DirectionBoth contract. Past the first step v0.x joins both of the
		// next edge's endpoints to the far node without excluding the near
		// one, so `(a)-->(b)--(c)` also returns every c = b; and over one
		// variable, `(a)--(a)`, it matches every edge touching a. dawgs v1.0
		// lowers both to its first-step rule (either direction, a self-loop
		// once), but they stay declined under both dialects.
		if rel.Direction == graph.DirectionBoth && (i > 1 || fromSym == toSym) {
			return false
		}
		step, ok := pb.buildStep(fromSym, toSym, rel, ShortestNone, pathSym)
		if !ok {
			return false
		}
		step.Pattern = pattern
		step.EdgeScope = scope
		step.UnrolledRange = pb.dialect == dialect.Legacy && !pb.optional && unrolledByLegacy(rel)
		pb.chains = append(pb.chains, step)
		fromSym = toSym
	}

	if pathSym != "" && len(pb.chains) == stepsBefore {
		// A named path over a single isolated node (`MATCH p = (n)`) has no
		// Step to carry PathSym, so a future executor would have nothing to
		// build a PathVal from. Not a shape any required corpus/user query
		// needs; reject rather than guess.
		return false
	}

	return true
}

// nextPattern returns a fresh Step.Pattern number.
func (pb *partBuilder) nextPattern() int {
	if pb.patternSeq == nil {
		pb.patternSeq = new(int)
	}
	*pb.patternSeq++
	return *pb.patternSeq
}

// beginClause starts a MATCH clause (mandatory or OPTIONAL): the next pattern
// part draws a fresh EdgeScope under dialect.V1 (drawEdgeScope). Every clause
// walk calls it before adding the clause's first pattern part.
func (pb *partBuilder) beginClause() {
	pb.clauseScope = 0
}

// drawEdgeScope returns the Step.EdgeScope for the pattern part nextPattern
// just numbered pattern, under pb's dialect: the part's own number under
// dialect.Legacy, and under dialect.V1 the number of its MATCH clause's first
// pattern part, which the first call after beginClause records in
// pb.clauseScope -- as unique across the Query as any pattern number. Any
// other dialect declines, rather than inherit either rule.
func (pb *partBuilder) drawEdgeScope(pattern int) (int, bool) {
	switch pb.dialect {
	case dialect.Legacy:
		return pattern, true
	case dialect.V1:
		if pb.clauseScope == 0 {
			pb.clauseScope = pattern
		}
		return pb.clauseScope, true
	default:
		return 0, false
	}
}

// addShortestPathPart processes a shortestPath()/allShortestPaths()
// PatternPart, which -- mirroring the existing recognize.go recognizer's own
// hard assumption, itself mirroring real Cypher grammar -- must be exactly
// node-relationship-node (3 elements): shortestPath cannot span more than
// one relationship pattern.
//
// It must also be the first thing its query part binds. dawgs compiles the
// pattern into a harness call whose frame projects every earlier frame's
// bindings, but joins an earlier frame only when an endpoint is bound or a
// condition on the seed side refers to it, and whose endpoint filters run
// as SQL text inside plpgsql EXECUTE, where no outer CTE is visible. So an
// earlier pattern in the same part -- another MATCH clause or a comma-
// separated pattern, sharing a variable or not -- and an endpoint bound
// before the pattern are PostgreSQL's 42P01 ("missing FROM-clause entry",
// "relation does not exist"). After a WITH (or inside an OPTIONAL MATCH)
// the harness frame joins the earlier frame only when some condition on it
// lands on the side dawgs' selectivity model picks as the seed, so pg
// answers some spellings and rejects near-identical ones (`s <> x` against
// `b <> x`, or the same join with an extra condition on the far endpoint).
// Telling them apart would mean mirroring that model, so every symbol
// already in scope declines, carried ones included.
func (pb *partBuilder) addShortestPathPart(part *cypher.PatternPart) bool {
	if len(part.PatternElements) != 3 {
		return false
	}
	if len(pb.known) > 0 {
		return false
	}
	firstNode, isNode := part.PatternElements[0].AsNodePattern()
	if !isNode || firstNode == nil {
		return false
	}
	rel, isRel := part.PatternElements[1].AsRelationshipPattern()
	if !isRel || rel == nil {
		return false
	}
	secondNode, isNode := part.PatternElements[2].AsNodePattern()
	if !isNode || secondNode == nil {
		return false
	}

	aSym, ok := pb.addNodePattern(firstNode)
	if !ok {
		return false
	}
	bSym, ok := pb.addNodePattern(secondNode)
	if !ok {
		return false
	}

	mode := ShortestOne
	if part.AllShortestPathsPattern {
		mode = ShortestAll
	}

	pathSym := ""
	if part.Variable != nil && part.Variable.Symbol != "" {
		pathSym = part.Variable.Symbol
		if !pb.declarePathSymbol(pathSym) {
			return false
		}
	}

	step, ok := pb.buildStep(aSym, bSym, rel, mode, pathSym)
	if !ok {
		return false
	}
	step.Pattern = pb.nextPattern()
	if step.EdgeScope, ok = pb.drawEdgeScope(step.Pattern); !ok {
		return false
	}
	pb.chains = append(pb.chains, step)
	pb.shortestSteps = append(pb.shortestSteps, len(pb.chains)-1)
	return true
}

// addNodePattern registers np's variable (or a fresh anonymous symbol) as a
// node, merges its kind labels into that symbol's NodeConstraint (an
// unresolvable kind name rejects the whole query), and -- if np carries an
// inline property map -- desugars it into `sym.k = <literal>` equality AST
// nodes in sorted-key order (the controller's pinned semantics:
// byte-identical equality, same string-type guard StringEq already applies
// at eval time), queued on pb.desugaredEqualities for planPart to fold into
// the ordinary WHERE-conjunct pipeline (and therefore into Part.Where, the
// completeness contract Part's doc describes -- NOT appended to
// NodeConstraint.Predicates directly here; pushdown does that redundantly,
// same as for any other single-symbol WHERE conjunct, once these equalities
// have been merged into whereConjuncts). An inline map keyed by a
// $parameter, or whose *values* are anything but literals, rejects
// (parameters anywhere; non-literal map values are not a
// compile-time-knowable equality and are out of the matrix).
func (pb *partBuilder) addNodePattern(np *cypher.NodePattern) (string, bool) {
	sym := pb.symbolFor(np.Variable)
	if !pb.declareSymbol(sym, symNode) {
		return "", false
	}
	nc := pb.nodeConstraint(sym)
	for _, k := range np.Kinds {
		id, ok := pb.snap.Kinds().ID(k.String())
		if !ok {
			return "", false
		}
		nc.Kinds = append(nc.Kinds, id)
	}
	if np.Properties != nil {
		props, ok := np.Properties.(*cypher.Properties)
		if !ok || props == nil || props.Parameter != nil {
			return "", false
		}
		preds, ok := desugarPropertyMap(sym, props.Map)
		if !ok {
			return "", false
		}
		pb.desugaredEqualities = append(pb.desugaredEqualities, preds...)
	}
	return sym, true
}

// desugarPropertyMap converts an inline `{k: v, ...}` node-pattern map into
// one `sym.k = v` equality *cypher.Comparison AST node per key, in ascending
// key order -- mirroring exactly the shape the dawgs frontend itself builds
// for a written-out `WHERE sym.k = v` conjunct (a *cypher.PropertyLookup
// over a *cypher.Variable, compared to a *cypher.Literal), so checkExpr's
// validation and pushdown's pattern-matching (extractIDAnchor,
// extractObjectIDAnchor, ...) treat a desugared equality identically to one
// the query text wrote out by hand.
func desugarPropertyMap(sym string, m cypher.MapLiteral) ([]cypher.Expression, bool) {
	if len(m) == 0 {
		return nil, true
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]cypher.Expression, 0, len(keys))
	for _, k := range keys {
		lit, ok := asLiteral(m[k])
		if !ok || lit == nil {
			return nil, false
		}
		out = append(out, &cypher.Comparison{
			Left: &cypher.PropertyLookup{Atom: &cypher.Variable{Symbol: sym}, Symbol: k},
			Partials: []*cypher.PartialComparison{
				{Operator: cypher.OperatorEquals, Right: lit},
			},
		})
	}
	return out, true
}

// buildStep compiles one relationship pattern into a Step, normalizing
// direction so the executor always walks the *declared* traversal
// direction rather than reasoning about arrow orientation itself: an
// inbound arrow (`<-...-`) swaps fromSym/toSym and becomes
// DirectionOutbound; DirectionBoth (a fully undirected `-...-` pattern) is
// only accepted on a fixed-length step (rng == nil) -- an undirected
// variable-length pattern is rejected, mirroring dawgs' own translate-time
// rejection ("unsupported expansion direction").
//
// rel.Properties (an inline map or $parameter on the relationship itself)
// always rejects: edge property access/predicates are out of the matrix
// entirely, and the snapshot has no edge property store to check an inline
// map against even if it were desugared the way node patterns are.
//
// A non-anonymous edge symbol may bind exactly one Step: unlike a node
// variable (see declareSymbol's doc on identity-joining node reuse), this
// package does not implement Cypher's relationship-uniqueness semantics as a
// general, name-driven join the way node-identity reuse gets (the executor
// tracks, per row, only the narrow "has this exact edge already been used
// by some earlier Step in this pattern" fact that a *cyclic* pattern's
// closing-Step verification needs -- exec.go's Row.usedEdges/edgeUsed and
// verifyClosingStep's own doc -- not a general "these two named occurrences
// must resolve to the same edge" identity join), so a second pattern
// occurrence of the same relationship variable name -- whether in another
// step of the same chain or in an entirely different pattern part --
// rejects outright rather than silently
// picking one occurrence or the other. This is a strict narrowing of
// declareSymbol's general "same kind => same identity, allow it" rule,
// deliberately bypassed here for edges specifically.
func (pb *partBuilder) buildStep(fromSym, toSym string, rel *cypher.RelationshipPattern, shortest ShortestMode, pathSym string) (Step, bool) {
	if rel.Properties != nil {
		return Step{}, false
	}

	edgeSym := ""
	if rel.Variable != nil {
		edgeSym = rel.Variable.Symbol
	}
	if edgeSym != "" {
		kind := symEdge
		if rel.Range != nil {
			kind = symEdgeList
		}
		if !pb.declareEdgeSymbol(edgeSym, kind) {
			return Step{}, false
		}
	}

	kinds, ok := pb.edgeKindIDs(rel.Kinds)
	if !ok {
		return Step{}, false
	}
	// dawgs v1.0's all_shortest_paths_dag reads an empty kind list as every
	// kind, and v1.0.0 calls it with one: there an allShortestPaths((a)-
	// [:Missing*1..3]->(b)) between two ids answers with paths over other
	// kinds, where v1.0.2 answers with none. So a shortest path none of whose
	// kinds is registered goes to PostgreSQL.
	if shortest != ShortestNone && slices.Contains(kinds, kindIDNoMatch) {
		return Step{}, false
	}

	var rng *Range
	if rel.Range != nil {
		min := 1
		if rel.Range.StartIndex != nil {
			min = int(*rel.Range.StartIndex)
		}
		// With no upper bound written, the dialect's own cap applies: 15
		// hops for dawgs v0.x (translateDefaultMaxTraversalDepth), none for
		// v1.0, whose traversal budget bounds the search instead. A written
		// upper bound always wins, even past 15, because dawgs honours it
		// too. A cap of zero (dialect.Unknown, which Plan already declines)
		// declines here as well rather than reading as "no bound".
		max := pb.depthCap
		if rel.Range.EndIndex != nil {
			max = int(*rel.Range.EndIndex)
		} else if max <= 0 {
			return Step{}, false
		}
		if min < 0 || max < 0 {
			return Step{}, false
		}
		// An upper bound of zero (`*..0`, `*1..0`, `*0..0`) under dawgs v0.x
		// is not the empty range it reads as in PostgreSQL. Its expansion
		// primer emits every depth-1 row without consulting the bound --
		// only its recursive member checks `depth < max` -- so `*1..0`
		// returns the one-hop rows and `*0..0` the zero-length rows plus
		// the one-hop ones, while a shortestPath harness never enters its
		// loop and returns nothing. Declined rather than reproduced.
		//
		// dawgs v1.0 reads `*k` as exactly k hops (v0.x reads it as `*k..`),
		// and for an upper bound of zero ANDs `false` onto the primer
		// (ExpansionBuilder.Build), so `*0` and `*0..0` are answered from
		// the zero-length arm alone: one row per root that also satisfies
		// the terminal's constraints. That is the executor's zero-length
		// row with no walk after it (expandVarLengthTrailsForSeed), so
		// dialect.V1 serves exactly zero hops on a plain pattern; the
		// shortest-path rule below still declines it. Every other zero
		// bound declines under both dialects.
		exactlyZeroV1 := pb.dialect == dialect.V1 && min == 0 && shortest == ShortestNone
		if max == 0 && !exactlyZeroV1 {
			return Step{}, false
		}
		rng = &Range{Min: min, Max: max}
	}

	// shortestPath()/allShortestPaths() over a variable-length range is
	// accepted only for the plain, unbounded-hop-count case (min exactly 1
	// -- "as many hops as it takes, at least one"). Two narrower shapes are
	// rejected here as a conservative tightening, both because the corpus
	// never needs them and because the path-engine design this planner sits
	// on top of only reasons about shortestPath's minimum as "1 or the
	// zero-length special case", never an arbitrary floor:
	//   - Range.Min > 1 (`*3..5` inside shortestPath): shortestPath already
	//     finds the globally shortest trail; requiring it to additionally be
	//     at least N>1 hops long is a shape no served query needs and one
	//     this planner declines rather than risk misinterpreting.
	//   - Range.Min == 0 (`*0..`, zero-length): a zero-length shortestPath
	//     match (source == target, an empty path) is a degenerate case this
	//     planner has not verified pg/dawgs' own shortestPath translation
	//     handles the same way a plain var-length `*0..` chain does -- see
	//     Plan's doc on the corpus's standalone (non-shortestPath) `*0..`
	//     acceptance, which is unaffected by this rule.
	// A plain (non-shortestPath) var-length pattern keeps its existing,
	// unrestricted Min/Max acceptance -- this check applies only when
	// shortest != ShortestNone.
	if shortest != ShortestNone && rng != nil && rng.Min != 1 {
		return Step{}, false
	}

	direction := rel.Direction
	if rng != nil && direction == graph.DirectionBoth {
		return Step{}, false
	}

	reversed := false
	switch direction {
	case graph.DirectionInbound:
		fromSym, toSym = toSym, fromSym
		direction = graph.DirectionOutbound
		reversed = true
	case graph.DirectionOutbound, graph.DirectionBoth:
		// already the executor's expected shape
	default:
		return Step{}, false
	}

	return Step{
		FromSym: fromSym, EdgeSym: edgeSym, ToSym: toSym,
		Direction: direction, EdgeKinds: kinds, Range: rng,
		Shortest: shortest, PathSym: pathSym, Reversed: reversed,
	}, true
}

// finalizeShortestPaths runs after every pattern and WHERE conjunct in the
// Part has been processed: for every shortestPath/allShortestPaths Step it
// sets HasExplicitEndpointInequality and enforces the endpoint-constraint
// rule (below), plus the shortest-step mixing restriction (see
// shortestStepsAreIsolated).
//
// The endpoint-constraint rule is that the pattern's SECOND-written endpoint
// must be constrained (isConstrained). Without a constraint there, dawgs'
// harness has no terminal filter and marks a hop satisfied by a continuation
// test on the seed instead (forwardContinuationSatisfaction, translate/
// expansion.go): `exists (select 1 from edge where end_id = e0.start_id)`
// for a forward pattern, `start_id = e0.end_id` for a backward one. At depth
// 1 that asks whether the seed itself has an incoming (resp. outgoing) edge
// of any kind, so PostgreSQL drops the one-hop paths of every seed without
// one and reports that seed's next level instead -- an answer no search the
// engine runs reproduces. When only the FIRST-written endpoint is
// unconstrained, dawgs seeds from the constrained one and the same test
// reduces to always-true, so that spelling (every shipped prebuilt with a
// bare `(s)`, and `(e)<-[...]-(s:X)`) keeps serving. The rule subsumes the
// older "at least one endpoint constrained" one.
func (pb *partBuilder) finalizeShortestPaths(whereConjuncts []cypher.Expression) bool {
	if !pb.shortestStepsAreIsolated() {
		return false
	}
	for _, idx := range pb.shortestSteps {
		step := &pb.chains[idx]

		// Nothing may follow the pattern in its query part either. dawgs
		// hands the harness only the conditions of the pattern's own MATCH
		// clause and applies a later clause's WHERE, labels and inline map
		// after the harness has picked its paths (a later pattern
		// re-mentioning an endpoint is moreover a cross join with the whole
		// node table, and some later clauses are 42P01), while this Part's
		// WHERE pools every clause into the endpoint constraints and into
		// HasExplicitEndpointInequality below. Every pattern part draws the
		// next Pattern number, so the step holding the last one drawn means
		// nothing followed it.
		if pb.patternSeq == nil || step.Pattern != *pb.patternSeq {
			return false
		}

		step.HasExplicitEndpointInequality = hasEndpointInequality(whereConjuncts, step.FromSym, step.ToSym)

		secondWritten := step.ToSym
		if step.Reversed {
			secondWritten = step.FromSym
		}
		if !pb.isConstrained(secondWritten) {
			return false
		}
	}
	return true
}

// shortestStepsAreIsolated reports whether every shortestPath()/
// allShortestPaths() Step recorded so far (pb.shortestSteps) shares no
// pattern-connectivity component -- transitively, via Step FromSym/ToSym,
// exactly like exec.go's own groupComponents union-find -- with any OTHER
// Step in this Part.
//
// addShortestPathPart already restricts a shortestPath()/allShortestPaths()
// call itself to a single, exactly-3-element PatternPart (it cannot span
// more than one relationship), but Cypher's comma-separated pattern list can
// still legally write it alongside an ordinary chain that happens to reuse
// one of its own endpoint symbols (e.g. `MATCH (a)-->(b),
// shortestPath((b)-[*1..]->(c))`), pulling both into the SAME connected
// component the executor would compute. The chain executor
// (expandChainComponent) and the standalone shortestPath executor
// (expandShortestPathComponent) are mutually exclusive: a shortestPath Step
// resolves both endpoints as complete, pre-adjacency node sets before ever
// touching adjacency, and has no way to additionally honor a further chain
// hanging off either endpoint. Rather than let such a query plan
// successfully only to have the executor discover the same fact after a
// full anchor scan (runComponent's own len(stepIdxs) != 1 decline), this
// rejects the shape at plan time.
//
// Defensive since a shortest pattern must be the first and only pattern of
// its query part (addShortestPathPart, finalizeShortestPaths): no planned
// query can now reach this with a shortest step sharing a component.
func (pb *partBuilder) shortestStepsAreIsolated() bool {
	if len(pb.shortestSteps) == 0 {
		return true
	}

	parent := map[string]string{}
	var find func(string) string
	find = func(s string) string {
		if _, ok := parent[s]; !ok {
			parent[s] = s
			return s
		}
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
	for i := range pb.chains {
		union(pb.chains[i].FromSym, pb.chains[i].ToSym)
	}

	for _, idx := range pb.shortestSteps {
		root := find(pb.chains[idx].FromSym)
		for j := range pb.chains {
			if j == idx {
				continue
			}
			if find(pb.chains[j].FromSym) == root {
				return false
			}
		}
	}
	return true
}

// isConstrained reports whether sym's NodeConstraint carries a kind label,
// an id() anchor, an objectid anchor, or at least one pushed single-symbol
// WHERE predicate -- the same things dawgs puts into a shortest-path
// harness's endpoint filter, so finalizeShortestPaths asks it about the
// pattern's second-written endpoint. The predicates dawgs does not put there
// (pattern predicates, say) are searchEndUnfiltered's to decline.
//
// The original implementation of finalizeShortestPaths' "at least one
// endpoint constrained" rule (since narrowed to the second-written endpoint
// -- see that function's doc) checked only
// Kinds/IDs/ObjectIDAnchor, a literal reading of "kind- or
// id-constrained". Predicates was added here after that reading was found
// to exclude a real, required corpus query for no correctness reason: agi.json's
// "Shortest paths to Tier Zero / High Value targets" is
// `shortestPath((s)-[:...*1..]->(t)) WHERE COALESCE(t.system_tags, ”)
// CONTAINS 'admin_tier_0' AND s<>t` -- t carries no kind label at all (the
// AGI corpus convention tags Tier Zero via a property, not a label; agt's
// sibling query uses `t:Tag_Tier_Zero` instead and already satisfied the
// original rule), so isConstrained(t) was false, and s is genuinely bare
// (matching the "at least one" rule's own point 1 precedent for a bare `s`
// with a kind-constrained far side), so isConstrained(s) was false too:
// finalizeShortestPaths declined a query the executor can serve correctly.
// pushdown (above) already records this exact WHERE conjunct into
// nc.Predicates precisely because it touches only t, and
// resolveEndpointSet (expand.go) already evaluates every entry in
// Predicates per full-scan candidate when resolving a shortestPath
// endpoint set -- the same mechanism a kind- or id-constrained symbol
// relies on, just with scanAnchor's full-scan candidate source instead of
// its kind-bitmap or id-anchor ones. A predicate-only endpoint is
// therefore exactly as "narrowable" as a kind- or id-constrained one from
// finalizeShortestPaths' own point of view (guaranteeing at least one side
// has *some* narrowing information, so a shortestPath with literally zero
// information about either endpoint never plans); the difference is only
// which scanAnchor candidate source and how much work resolving it costs,
// which the executor's existing budget accounting already guards.
func (pb *partBuilder) isConstrained(sym string) bool {
	nc, ok := pb.nodes[sym]
	return ok && (len(nc.Kinds) > 0 || len(nc.IDs) > 0 || nc.ObjectIDAnchor != nil || len(nc.Predicates) > 0)
}

// hasEndpointInequality scans conjuncts for `a<>b`/`b<>a` or
// `id(a)<>id(b)`/`id(b)<>id(a)`.
func hasEndpointInequality(conjuncts []cypher.Expression, a, b string) bool {
	for _, c := range conjuncts {
		if variableInequality(c, a, b) || idInequality(c, a, b) {
			return true
		}
	}
	return false
}

// asSingleComparison unwraps expr to a *cypher.Comparison with exactly one
// partial, returning its operator and both operands; ok is false for
// anything else (nil, more than one partial, a nil partial).
func asSingleComparison(expr cypher.Expression) (op cypher.Operator, left, right cypher.Expression, ok bool) {
	cmp, isCmp := unwrapParens(expr).(*cypher.Comparison)
	if !isCmp || cmp == nil || len(cmp.Partials) != 1 || cmp.Partials[0] == nil {
		return "", nil, nil, false
	}
	return cmp.Partials[0].Operator, cmp.Left, cmp.Partials[0].Right, true
}

func variableInequality(expr cypher.Expression, a, b string) bool {
	op, left, right, ok := asSingleComparison(expr)
	if !ok || op != cypher.OperatorNotEquals {
		return false
	}
	lv, lok := unwrapParens(left).(*cypher.Variable)
	rv, rok := unwrapParens(right).(*cypher.Variable)
	if !lok || !rok || lv == nil || rv == nil {
		return false
	}
	return (lv.Symbol == a && rv.Symbol == b) || (lv.Symbol == b && rv.Symbol == a)
}

func idInequality(expr cypher.Expression, a, b string) bool {
	op, left, right, ok := asSingleComparison(expr)
	if !ok || op != cypher.OperatorNotEquals {
		return false
	}
	lv, lok := idFunctionArg(left)
	rv, rok := idFunctionArg(right)
	if !lok || !rok {
		return false
	}
	return (lv == a && rv == b) || (lv == b && rv == a)
}

// idFunctionArg recognizes expr as `id(<var>)`, returning the variable's
// symbol.
func idFunctionArg(expr cypher.Expression) (string, bool) {
	fi, ok := unwrapParens(expr).(*cypher.FunctionInvocation)
	if !ok || fi == nil || strings.ToLower(fi.Name) != cypher.IdentityFunction {
		return "", false
	}
	v, ok := singleVariableArg(fi)
	if !ok {
		return "", false
	}
	return v.Symbol, true
}

// pushdown records a validated, already-touched-tracked WHERE conjunct into
// the single node it exclusively references (if any -- most conjuncts
// reference more than one symbol and are simply left where they are, in
// Part.Where alone), and additionally attempts the id()/objectid anchor
// extractions. It returns false only for a genuine reject: two different
// literal id() anchors for the same symbol (see extractIDAnchor) -- pg
// would happily AND two disjoint point-equalities into an always-empty
// result, but this package declines rather than risk silently serving an
// empty answer a subtly different comparison should not have produced.
func (pb *partBuilder) pushdown(conjunct cypher.Expression) bool {
	if len(pb.touched) != 1 {
		return true
	}
	var sym string
	for s := range pb.touched {
		sym = s
	}
	if !isNodeSymbol(pb.known, sym) {
		return true
	}

	nc := pb.nodeConstraint(sym)
	nc.Predicates = append(nc.Predicates, conjunct)

	if !pb.extractIDAnchor(sym, conjunct) {
		return false
	}
	pb.extractObjectIDAnchor(sym, conjunct)
	pb.extractKindConjunct(sym, conjunct)
	indexed := nc.PropIndexed
	pb.extractStringAnchor(sym, conjunct)
	if nc.PropIndexed == indexed {
		// The string index did not just resolve this conjunct. When it did,
		// the value index could only repeat its answer.
		pb.extractValueAnchor(sym, conjunct)
	}
	pb.extractRegexAnchor(sym, conjunct)
	return true
}

// regexAnchorMargin is how many times smaller a property's DISTINCT-value
// count must be than the candidate source it would replace before the regex
// is evaluated per value instead of per node.
//
// The two routes do the same number of regex evaluations when the property
// takes one value per node, and the per-value route additionally has to
// union posting lists -- so at parity it is a small loss, not a wash. A
// factor keeps it to the cases where it is decisively right: BloodHound's
// `operatingsystem` takes a few dozen values across hundreds of thousands of
// computers, while its `name` takes one per node and must stay on the scan.
const regexAnchorMargin = 8

// extractRegexAnchor recognizes `sym.prop =~ '<literal pattern>'` and, when
// the property is low-cardinality, resolves it at plan time by evaluating the
// pattern ONCE PER DISTINCT VALUE rather than once per candidate node.
//
// This is the one predicate shape where neither engine has an index --
// BloodHound's schema carries none on `properties` -- so both sides scan and
// the query reduces to raw per-row matching speed, which is a contest Go's
// regexp engine loses to PostgreSQL's C one. The way out is not to match
// faster but to match FEWER times: the shipped "Computers with unsupported
// operating systems" prebuilt runs its pattern against every Computer in the
// graph, and there are only a few dozen distinct operating-system strings
// among them.
//
// The predicate itself stays in Predicates, as every extracted anchor's does,
// so each candidate is re-verified and the resolution can only ever narrow
// what is enumerated.
func (pb *partBuilder) extractRegexAnchor(sym string, conjunct cypher.Expression) {
	nc := pb.nodeConstraint(sym)
	if nc.PropIndexed {
		return
	}
	op, left, right, ok := asSingleComparison(conjunct)
	if !ok || op != cypher.OperatorRegexMatch {
		return
	}
	name, pattern, ok := propOpLiteral(left, right, sym)
	coalesced := false
	if !ok {
		// BloodHound writes a good many predicates through COALESCE; the
		// string anchor already understands that spelling, so this one does
		// too rather than silently missing the same queries.
		//
		// StringEquals is passed only to satisfy the shared helper's
		// signature; its default-value test is written for the string
		// operators and cannot decide a regex. The real check is below, once
		// the pattern is compiled, and `coalesced` is what forces it.
		name, pattern, ok = coalescePropOpLiteral(pb.dialect, left, right, sym, snapshot.StringEquals)
		coalesced = ok
	}
	if !ok {
		return
	}

	// The alternative is enumerating the symbol's smallest kind bitmap, or
	// every node when it carries no label at all. Asking the cardinality
	// question with that as a CAP is what keeps this affordable: a property
	// with a million distinct values is abandoned after a few thousand,
	// rather than indexed in full only to be rejected.
	alt, ok := pb.smallestKindCount(sym)
	if !ok {
		alt = pb.snap.NodeCount()
	}
	cap := alt / regexAnchorMargin
	if cap < 1 {
		return
	}
	distinct, exact, ok := pb.snap.StringDistinctAtMost(name, cap)
	if !ok || !exact || distinct == 0 {
		return
	}

	// Compiled through the same matcher eval.go uses, so the substring
	// rewrite applies here too and the per-value test is the identical
	// question the per-row test would have asked.
	if !PgRegexCompatible(pattern) {
		return
	}
	m, err := NewRegexMatcher(pattern)
	if err != nil {
		return
	}
	// Under COALESCE, a node that does not carry the property is tested
	// against the DEFAULT, not skipped. The candidate set here holds only
	// nodes that do carry it, so it is a superset of the matches just in
	// case the pattern rejects that default -- and a pattern like `.*` or
	// `^$` accepts it, making every node without the property a match the
	// anchor would hide. Ask the compiled pattern directly; the string
	// operators' own default test cannot answer for a regex.
	if coalesced && m.MatchString(coalesceDefaultOf(left, right, sym)) {
		return
	}
	ids, ok := pb.snap.NodesMatchingString(name, m.MatchString)
	if !ok {
		return
	}
	// A pattern that matches nearly every value resolves to nearly the whole
	// population, which is not an anchor worth having over the kind bitmap.
	if len(ids) >= alt {
		return
	}
	nc.PropCandidates, nc.PropIndexed = ids, true
}

// extractStringAnchor recognizes a pushed conjunct of the form
// `sym.prop <op> '<literal>'` for an op the snapshot's per-property string
// index can answer -- `=`, STARTS WITH, ENDS WITH, CONTAINS -- and resolves
// it, right here at plan time, into the candidate node set the executor
// should enumerate instead of a kind bitmap or a full scan.
//
// This is what closes the gap PostgreSQL's btree/trigram indexes opened.
// BloodHound anchors whole prebuilt families on a well-known RID suffix
// (`WHERE s.objectid ENDS WITH '-513'`), on a name prefix, or on a hygiene
// property's substring; each of those used to enumerate the pattern's kind
// bitmap -- often every User in the graph -- and test the predicate per
// node, against PostgreSQL's single index probe.
//
// Only the FIRST resolvable anchor on a symbol is kept. A second one would
// have to be intersected to stay a correct superset, and conjoined string
// predicates on one symbol are not a shape BloodHound's corpus writes; the
// unkept predicates all remain in Predicates and still filter every
// candidate, so keeping one is a narrowing choice, never a correctness one.
func (pb *partBuilder) extractStringAnchor(sym string, conjunct cypher.Expression) {
	nc := pb.nodeConstraint(sym)
	if nc.PropIndexed {
		return
	}
	op, left, right, ok := asSingleComparison(conjunct)
	if !ok {
		return
	}
	var match snapshot.StringMatch
	switch op {
	case cypher.OperatorEquals:
		match = snapshot.StringEquals
	case cypher.OperatorStartsWith:
		match = snapshot.StringPrefix
	case cypher.OperatorEndsWith:
		match = snapshot.StringSuffix
	case cypher.OperatorContains:
		match = snapshot.StringContains
	case cypher.OperatorIn:
		pb.extractStringInAnchor(sym, nc, left, right)
		return
	default:
		return
	}
	// Only `property <op> literal` -- the mirrored spelling is not valid
	// Cypher for the string operators, and for `=` the literal-on-the-left
	// form is already covered by whichever side carries the PropertyLookup.
	name, operand, ok := propOpLiteral(left, right, sym)
	coalesced := false
	if !ok {
		name, operand, ok = coalescePropOpLiteral(pb.dialect, left, right, sym, match)
		coalesced = ok
	}
	if !ok {
		if name, operand, ok = propOpLiteral(right, left, sym); !ok {
			return
		}
		if op != cypher.OperatorEquals {
			return
		}
	}
	// A parenthesised property, `(sym.prop) STARTS WITH 'a_b'`, is not a
	// plain property to dawgs v0.x, so the needle reaches LIKE unescaped
	// (likeNeedle): _ and % are wildcards, and narrowing on the needle
	// itself would miss `aXb2`. Narrow on a literal run every match carries
	// instead, as likeCoalesceAnchor does. dawgs v1.0 escapes the needle,
	// so under dialect.V1 the needle itself is what every match carries.
	if !coalesced && match != snapshot.StringEquals && likeNeedle(pb.dialect, left, right) {
		lp, parsed := likeNeedlePattern(match, operand)
		if !parsed {
			return
		}
		if operand, ok = likePatternRun(lp, match); !ok {
			return
		}
	}
	// Only a bare `sym.prop = 'x'` is type-strict in pg (dawgs guards it with
	// jsonb_typeof(...) = 'string'). Every other shape here -- STARTS WITH,
	// ENDS WITH, CONTAINS, and anything under COALESCE -- compares the `->>`
	// TEXT of the value, so a number or boolean whose text matches is a
	// match, and the string index, which holds only string values, would be
	// a short candidate source. See snapshot.valueShape.
	if (match != snapshot.StringEquals || coalesced) && !pb.snap.StringValuesOnly(name) {
		return
	}
	// Resolution goes through the NAME, never through a PropID this function
	// resolved itself: a PropID miss means only that the BASE snapshot never
	// interned the property, which on an overlay says nothing about what the
	// delta carries. NodesWithStringByName owns that distinction, and its
	// doc records what reading a miss as "nothing carries it" cost.
	//
	// The cost guard still needs a PropID, so it applies only when the base
	// knows the property. When it does not, the candidate set that comes
	// back is the whole delta, which propIndexPreferred and rankOf already
	// price against the kind bitmap and decline to use when it is the
	// larger of the two -- the same protection stringAnchorWorthIt gives.
	if propID, known := pb.snap.PropIDByName(name); known && !pb.stringAnchorWorthIt(sym, propID, match) {
		return
	}
	ids, ok := pb.snap.NodesWithStringByName(name, match, operand)
	if !ok {
		return
	}
	nc.PropCandidates, nc.PropIndexed = ids, true
}

// stringAnchorWorthIt decides whether resolving an indexable predicate can
// actually pay for itself, BEFORE the resolution runs -- because resolving
// is not free and happens here, at plan time.
//
// The distinction is the match shape. An ordered lookup (equality, prefix,
// suffix) costs a binary search plus the matches, however many nodes carry
// the property, so it is worth taking whenever it is available; the sort
// that makes it possible is built once per property and memoized across
// every later query against the same snapshot.
//
// CONTAINS has no such ordering: it scans the property's whole population
// every time. That is a win exactly when the population is smaller than the
// candidate source it replaces -- a hygiene property on 125 nodes against a
// 920k-node `Base` bitmap -- and a LOSS when it is larger. Measured: the
// shipped "Tier Zero / High Value external Entra ID users" prebuilt pairs
// `(n:Tag_Tier_Zero)` (145 nodes) with `n.name CONTAINS '#EXT#@'` (~1M
// nodes carry `name`), and resolving the CONTAINS anyway turned a 17.7ms
// query into 1504.8ms.
func (pb *partBuilder) stringAnchorWorthIt(sym string, prop snapshot.PropID, match snapshot.StringMatch) bool {
	if match != snapshot.StringContains {
		return true
	}
	population, ok := pb.snap.PropCount(prop)
	if !ok {
		return false
	}
	alt, ok := pb.smallestKindCount(sym)
	if !ok {
		// No kind labels: the alternative is a full scan of every node, so
		// scanning only the nodes carrying this property is never worse.
		return true
	}
	return population < alt
}

// smallestKindCount returns the population of the smallest kind bitmap
// among sym's kind labels -- the candidate source scanAnchorVisit would use
// if no property index were available -- and false when sym carries none.
func (pb *partBuilder) smallestKindCount(sym string) (int, bool) {
	nc, ok := pb.nodes[sym]
	if !ok || len(nc.Kinds) == 0 {
		return 0, false
	}
	best := -1
	for _, k := range nc.Kinds {
		if n := pb.snap.NodesOfKind(k).Count(); best < 0 || n < best {
			best = n
		}
	}
	if best < 0 {
		return 0, false
	}
	return best, true
}

// extractStringInAnchor handles `sym.prop IN ['a','b',...]`: a disjunction
// of equalities, and therefore the UNION of each operand's equality lookup.
// BloodHound writes domain and tenant filters this way, and the union stays
// a superset for the same reason a single equality does.
//
// An all-literal, all-string list is required. A list holding anything else
// (a parameter, a number, a nested expression) is left to the ordinary
// per-node evaluation rather than partially indexed, which would risk
// dropping candidates a non-string element could still match.
func (pb *partBuilder) extractStringInAnchor(sym string, nc *NodeConstraint, left, right cypher.Expression) {
	pl, isProp := unwrapParens(left).(*cypher.PropertyLookup)
	if !isProp || pl == nil || pl.Symbol == "" {
		return
	}
	v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
	if !isVar || v == nil || v.Symbol != sym {
		return
	}
	list, isList := unwrapParens(right).(*cypher.ListLiteral)
	if !isList || list == nil || len(*list) == 0 {
		return
	}
	operands := make([]string, 0, len(*list))
	for _, e := range *list {
		lit, ok := asLiteral(e)
		if !ok || lit == nil || lit.Null {
			return
		}
		raw, isStr := lit.Value.(string)
		if !isStr {
			return
		}
		decoded, err := decodeCypherStringLiteral(raw)
		if err != nil {
			return
		}
		operands = append(operands, decoded)
	}
	// dawgs translates this to `(properties ->> 'p') = any(array[...]::text[])`
	// -- TEXT equality, so a number or boolean whose rendering is in the list
	// matches too, and the string index holds only string values.
	if !pb.snap.StringValuesOnly(pl.Symbol) {
		return
	}
	// By NAME, for the reason NodesWithStringByName's doc gives: a PropID
	// miss means the base never interned the property, which decides nothing
	// about an overlay's delta.
	seen := map[snapshot.NodeID]bool{}
	var union []snapshot.NodeID
	for _, operand := range operands {
		ids, ok := pb.snap.NodesWithStringByName(pl.Symbol, snapshot.StringEquals, operand)
		if !ok {
			return
		}
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				union = append(union, id)
			}
		}
	}
	nc.PropCandidates, nc.PropIndexed = union, true
}

// propOpLiteral recognizes `sym.<name>` on propSide and a string literal on
// litSide, returning the property name and the decoded literal.
func propOpLiteral(propSide, litSide cypher.Expression, sym string) (name, operand string, ok bool) {
	pl, isProp := unwrapParens(propSide).(*cypher.PropertyLookup)
	if !isProp || pl == nil || pl.Symbol == "" {
		return "", "", false
	}
	v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
	if !isVar || v == nil || v.Symbol != sym {
		return "", "", false
	}
	lit, isLit := asLiteral(litSide)
	if !isLit || lit == nil || lit.Null {
		return "", "", false
	}
	raw, isStr := lit.Value.(string)
	if !isStr {
		return "", "", false
	}
	decoded, err := decodeCypherStringLiteral(raw)
	if err != nil {
		return "", "", false
	}
	return pl.Symbol, decoded, true
}

// extractValueAnchor resolves a conjunct into an EXACT-match candidate set
// through the value index: `sym.prop = <literal>`, `<literal> IN sym.prop`,
// or a disjunction of those over the same symbol.
//
// These are the predicates PostgreSQL itself has no index for -- BloodHound's
// schema carries none on `properties` at all -- so they were a scan on both
// sides, and this engine lost them on per-row throughput alone. The shipped
// "Principals with weak supported Kerberos encryption types" is the case:
//
//	MATCH (u:Base) WHERE 'DES-CBC-CRC' IN u.supportedencryptiontypes
//	   OR 'DES-CBC-MD5' IN u.supportedencryptiontypes
//	   OR 'RC4-HMAC-MD5' IN u.supportedencryptiontypes RETURN u
//
// which walked every Base node in the graph to find a few hundred.
//
// A DISJUNCTION resolves only when EVERY arm does: the union of the arms'
// candidate sets bounds the OR exactly when nothing else can satisfy it, and
// one unrecognized arm means some node outside the union may match, which
// would make the source SHORT rather than merely loose.
//
// The set is costed before it is built (ValuePostingCount) and adopted only
// when it beats what the symbol would otherwise enumerate, because the common
// case is the opposite of selective -- `n.enabled = true` matches most of the
// graph, and materializing a million-id posting list per query to then not
// use it costs more than the scan it replaces.
func (pb *partBuilder) extractValueAnchor(sym string, conjunct cypher.Expression) {
	nc := pb.nodeConstraint(sym)

	terms, ok := pb.valueAnchorTerms(sym, conjunct)
	if !ok || len(terms) == 0 {
		return
	}

	budget := pb.valueAnchorBudget(sym, nc)
	total := 0
	for _, t := range terms {
		n, ok := pb.snap.ValuePostingCount(t.name, t.value, t.element)
		if !ok {
			return
		}
		total += n
		if total*valueAnchorMargin > budget {
			return
		}
	}

	if len(terms) == 1 {
		// One term's postings are already a set, so there is nothing to
		// merge and nothing to copy.
		ids, ok := pb.resolveValueTerm(terms[0])
		if !ok {
			return
		}
		nc.PropCandidates, nc.PropIndexed = ids, true
		return
	}

	seen := make(map[snapshot.NodeID]bool, total)
	var union []snapshot.NodeID
	for _, t := range terms {
		ids, ok := pb.resolveValueTerm(t)
		if !ok {
			return
		}
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				union = append(union, id)
			}
		}
	}
	nc.PropCandidates, nc.PropIndexed = union, true
}

// valueAnchorMargin is how many times smaller an exact-match candidate set
// must be than the source it would replace before it is adopted.
//
// A bare "smaller than" test is not enough, and the difference is not
// academic. `t.enabled = true` matches ~900,000 of the ~920,000 Base nodes on
// the benchmark graph: strictly smaller, so it was adopted, and the engine
// then paid to materialize and delta-union a 900,000-id posting list per
// query to avoid visiting 20,000 candidates. Two shipped prebuilts went from
// 0.85x of PostgreSQL to 2.8x on exactly that. An index is worth preferring
// when it is decisively better, not marginally.
const valueAnchorMargin = 4

// valueAnchorBudget is the size an exact-match candidate set has to beat:
// whatever the symbol would otherwise enumerate, which is its smallest kind
// bitmap, or the whole graph when it carries no label. An anchor already
// resolved (by extractStringAnchor, say) is the bar instead when it is
// smaller, so the cheapest source wins rather than the first one found.
func (pb *partBuilder) valueAnchorBudget(sym string, nc *NodeConstraint) int {
	budget := pb.snap.NodeCount()
	if n, ok := pb.smallestKindCount(sym); ok && n < budget {
		budget = n
	}
	if nc.PropIndexed && len(nc.PropCandidates) < budget {
		budget = len(nc.PropCandidates)
	}
	return budget
}

// valueAnchorTerm is one exact-match lookup: a property name, the value, and
// whether the property is a LIST the value must be a member of.
type valueAnchorTerm struct {
	name    string
	value   any
	element bool
}

func (pb *partBuilder) resolveValueTerm(t valueAnchorTerm) ([]snapshot.NodeID, bool) {
	if t.element {
		return pb.snap.NodesWithArrayElementByName(t.name, t.value)
	}
	return pb.snap.NodesWithValueByName(t.name, t.value)
}

// valueAnchorTerms flattens conjunct into the exact-match lookups whose union
// bounds it, or reports that it cannot be bounded.
func (pb *partBuilder) valueAnchorTerms(sym string, conjunct cypher.Expression) ([]valueAnchorTerm, bool) {
	switch typed := unwrapParens(conjunct).(type) {
	case *cypher.Disjunction:
		if typed == nil {
			return nil, false
		}
		var all []valueAnchorTerm
		for _, arm := range typed.GetAll() {
			terms, ok := pb.valueAnchorTerms(sym, arm)
			if !ok || len(terms) == 0 {
				return nil, false
			}
			all = append(all, terms...)
		}
		return all, true
	default:
		t, ok := pb.valueAnchorTerm(sym, conjunct)
		if !ok {
			return nil, false
		}
		return []valueAnchorTerm{t}, true
	}
}

// valueAnchorTerm recognizes one `sym.prop = <literal>` or `<literal> IN
// sym.prop`.
func (pb *partBuilder) valueAnchorTerm(sym string, expr cypher.Expression) (valueAnchorTerm, bool) {
	op, left, right, ok := asSingleComparison(expr)
	if !ok {
		return valueAnchorTerm{}, false
	}
	switch op {
	case cypher.OperatorEquals:
		if name, val, ok := propEqLiteral(left, right, sym); ok {
			return valueAnchorTerm{name: name, value: val}, true
		}
		if name, val, ok := propEqLiteral(right, left, sym); ok {
			return valueAnchorTerm{name: name, value: val}, true
		}
	case cypher.OperatorIn:
		// `<literal> IN sym.prop` -- the LIST is on the right. The mirrored
		// `sym.prop IN [...]` is a different shape entirely and belongs to
		// extractStringInAnchor.
		pl, isProp := unwrapParens(right).(*cypher.PropertyLookup)
		if !isProp || pl == nil || pl.Symbol == "" {
			return valueAnchorTerm{}, false
		}
		v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
		if !isVar || v == nil || v.Symbol != sym {
			return valueAnchorTerm{}, false
		}
		val, ok := literalValue(left)
		if !ok {
			return valueAnchorTerm{}, false
		}
		// dawgs translates this to `<lit> = any(jsonb_to_text_array(p)::<lit
		// type>[])`: every element is compared as TEXT (or cast to the
		// literal's numeric type, which fails on a non-numeric element), and a
		// non-list value is a pg error. The element index is keyed by JSON
		// type, so it answers this completely only for a string literal
		// against a property that is a list of strings wherever present.
		if _, isStr := val.(string); !isStr || !pb.snap.StringListValuesOnly(pl.Symbol) {
			return valueAnchorTerm{}, false
		}
		return valueAnchorTerm{name: pl.Symbol, value: val, element: true}, true
	}
	return valueAnchorTerm{}, false
}

// propEqLiteral recognizes `sym.<name>` against any literal, returning the
// property name and the literal's value in this package's value model.
func propEqLiteral(propSide, litSide cypher.Expression, sym string) (name string, val any, ok bool) {
	pl, isProp := unwrapParens(propSide).(*cypher.PropertyLookup)
	if !isProp || pl == nil || pl.Symbol == "" {
		return "", nil, false
	}
	v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
	if !isVar || v == nil || v.Symbol != sym {
		return "", nil, false
	}
	value, ok := literalValue(litSide)
	if !ok {
		return "", nil, false
	}
	return pl.Symbol, value, true
}

// literalValue converts a literal expression to this package's value model,
// or reports that it is not a usable literal. A NULL literal is refused: the
// index holds present values, and `x = null` is never true anyway.
func literalValue(expr cypher.Expression) (any, bool) {
	lit, isLit := asLiteral(expr)
	if !isLit || lit == nil || lit.Null {
		return nil, false
	}
	val, ok, err := evalLiteralValue(lit)
	if err != nil || !ok {
		return nil, false
	}
	return val, true
}

// coalescePropOpLiteral recognizes `COALESCE(sym.<prop>, <default>) <op>
// <literal>` as an anchorable property predicate, which is how BloodHound
// actually writes them: twenty-one of the 185 corpus queries wrap a property
// in COALESCE, seventeen of those as `COALESCE(x, ”) CONTAINS ...`. Without
// this the wrapper hides the property from the index completely -- the
// predicate is a function call, not a property lookup -- so the symbol is
// priced and enumerated as its bare kind bitmap. On the shipped "Nested
// groups within Tier Zero / High Value" prebuilt that is every Group in the
// graph standing in for the handful actually tagged.
//
// The rewrite is only valid when the DEFAULT cannot satisfy the predicate.
// COALESCE yields the default exactly when the property is absent, so if
// `<default> <op> <literal>` is false then no absent-property node can match
// and the index population (which holds only nodes carrying the property) is
// a superset of the matches -- which is the contract every candidate source
// here owes. If the default DID satisfy it, absent nodes would match and the
// population would be SHORT, which is a wrong answer rather than a slow one.
func coalescePropOpLiteral(d dialect.Dialect, propSide, litSide cypher.Expression, sym string, match snapshot.StringMatch) (name, operand string, ok bool) {
	fi, isFunc := unwrapParens(propSide).(*cypher.FunctionInvocation)
	if !isFunc || fi == nil || strings.ToLower(fi.Name) != "coalesce" || len(fi.Arguments) != 2 {
		return "", "", false
	}
	pl, isProp := unwrapParens(fi.Arguments[0]).(*cypher.PropertyLookup)
	if !isProp || pl == nil || pl.Symbol == "" {
		return "", "", false
	}
	v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
	if !isVar || v == nil || v.Symbol != sym {
		return "", "", false
	}
	defLit, isLit := asLiteral(fi.Arguments[1])
	if !isLit || defLit == nil {
		return "", "", false
	}

	operandLit, isLit := asLiteral(litSide)
	if !isLit || operandLit == nil || operandLit.Null {
		return "", "", false
	}
	rawOperand, isStr := operandLit.Value.(string)
	if !isStr {
		return "", "", false
	}
	decoded, err := decodeCypherStringLiteral(rawOperand)
	if err != nil {
		return "", "", false
	}
	if match != snapshot.StringEquals && likeNeedle(d, propSide, litSide) {
		return likeCoalesceAnchor(pl.Symbol, defLit, match, decoded)
	}
	if !coalesceDefaultRejects(defLit, match, decoded) {
		return "", "", false
	}
	return pl.Symbol, decoded, true
}

// likeCoalesceAnchor is coalescePropOpLiteral for a bare literal needle,
// which reaches PostgreSQL as an unescaped LIKE pattern (likeNeedle): in
// `COALESCE(t.system_tags, "") CONTAINS 'admin_tier_0'` each _ matches any
// one character, so a substring search for the needle itself would miss
// 'admin-tier-0' and serve a SHORT answer. The default is tested the way LIKE
// tests it, and the index narrows on a literal run every match must carry
// -- the pattern's leading run for STARTS WITH, its trailing run for ENDS
// WITH, its longest for CONTAINS -- a superset the per-row LIKE then
// filters exactly. A pattern without such a run gets no anchor.
func likeCoalesceAnchor(name string, def *cypher.Literal, match snapshot.StringMatch, needle string) (string, string, bool) {
	lp, ok := likeNeedlePattern(match, needle)
	if !ok {
		return "", "", false
	}
	if raw, isStr := def.Value.(string); isStr {
		d, err := decodeCypherStringLiteral(raw)
		if err != nil || lp.regexp().MatchString(d) {
			return "", "", false
		}
	}
	run, ok := likePatternRun(lp, match)
	if !ok {
		return "", "", false
	}
	return name, run, true
}

// likeNeedlePattern parses the LIKE pattern dawgs builds from an unescaped
// needle for a STARTS WITH (prefix), ENDS WITH (suffix) or CONTAINS match.
func likeNeedlePattern(match snapshot.StringMatch, needle string) (likePattern, bool) {
	var op StringOp
	switch match {
	case snapshot.StringPrefix:
		op = OpStartsWith
	case snapshot.StringSuffix:
		op = OpEndsWith
	case snapshot.StringContains:
		op = OpContains
	default:
		return likePattern{}, false
	}
	lp, err := parseLikePattern(likePatternFor(op, needle))
	if err != nil {
		return likePattern{}, false
	}
	return lp, true
}

// likePatternRun returns the literal run every value lp matches carries, in
// the shape the string index answers for match: the pattern's leading run
// for a prefix, its trailing run for a suffix, its longest for CONTAINS.
func likePatternRun(lp likePattern, match snapshot.StringMatch) (string, bool) {
	switch match {
	case snapshot.StringPrefix:
		return lp.leadingLiteral()
	case snapshot.StringSuffix:
		return lp.trailingLiteral()
	default:
		return lp.longestLiteral()
	}
}

// coalesceDefaultRejects reports whether def, the value COALESCE yields for a
// node that does not carry the property at all, fails the predicate -- the
// condition that makes the property index a superset of the matches.
//
// def is never null: checkFunction refuses a coalesce() with a null argument
// (coalesceCastKind) before any anchor is extracted. A number or boolean
// default types the whole call int8/float8/bool, and dawgs refuses to
// compare that against a string at all ("coalesce has type int8 but is being
// compared against type text"), so such a query never passes the translate
// gate and what this answers for it is moot.
func coalesceDefaultRejects(def *cypher.Literal, match snapshot.StringMatch, operand string) bool {
	raw, isStr := def.Value.(string)
	if !isStr {
		return true
	}
	s, err := decodeCypherStringLiteral(raw)
	if err != nil {
		return false
	}
	switch match {
	case snapshot.StringEquals:
		return s != operand
	case snapshot.StringPrefix:
		return !strings.HasPrefix(s, operand)
	case snapshot.StringSuffix:
		return !strings.HasSuffix(s, operand)
	case snapshot.StringContains:
		return !strings.Contains(s, operand)
	default:
		return false
	}
}

// extractKindConjunct folds a WHERE conjunct that is a bare (possibly
// parenthesised) exclusive kind matcher over sym -- `WHERE n:Tag_Tier_Zero`
// -- into sym's NodeConstraint.Kinds, exactly as if the kind had been
// written as a pattern label. The kind test itself stays in Predicates too
// (pushdown appended it above), which is redundant but harmless, matching
// how a desugared inline-map equality coexists with its extracted anchor.
//
// Why this matters: BloodHound's Tier Zero prebuilts are written as
// `MATCH (n:Base) WHERE (n:Tag_Tier_Zero) AND <property tests>`. Without
// extraction the anchor is the `Base` bitmap -- the whole graph -- and the
// kind test runs per node; with it, smallestKindBitmap anchors on the tag
// kind's own bitmap, which is tiny (or empty) on most deployments. Measured
// on the 500k benchmark graph, that class sat at 250-2600ms against
// PostgreSQL's ~20ms index probe.
//
// One deliberate refusal: only an EXCLUSIVE matcher qualifies (`n:A:B` = has
// ALL, the shape the frontend always builds for source-level matchers), since
// Kinds is an AND list and a non-exclusive (ANY) matcher cannot be folded into
// it. A disjunction of matchers (`n:A OR n:B`) arrives as a Disjunction, not a
// KindMatcher, and is likewise left alone.
//
// Endpoints of a variable-length step used to be refused as well, and that
// refusal is gone. It existed because the reverse-routing decision was once a
// pair of structural preconditions ("the near side narrows nothing and is
// scan-equivalent") rather than a cost comparison, so any change to a
// traversal endpoint's Kinds re-routed queries unpredictably and the safe
// move was to keep WHERE kinds invisible there. varLengthReverseEligible now
// prices both endpoints on the same basis and reverses only on a wide margin,
// which means the opposite is true: hiding a kind from it makes it decide on
// WRONG numbers. `MATCH p=(t:Group)<-[:MemberOf*..]-(s:Group) WHERE
// (t:Tag_Tier_Zero)` is the case that proves it -- with the tag hidden both
// ends price as "every Group", the route cannot tell them apart, and the walk
// seeds from every group in the graph to find the handful that are tagged.
//
// The fold is a pure narrowing either way: an exclusive matcher means "has
// all of these kinds", which is exactly what an added entry in the AND list
// asks, so no row can be admitted that the predicate would have rejected.
//
// checkExpr ran before pushdown, so every kind name here already resolved
// against the snapshot (checkKindMatcher rejects unknowns); the second
// lookup is belt-and-braces, never a behavior change.
func (pb *partBuilder) extractKindConjunct(sym string, conjunct cypher.Expression) {
	km, ok := foldableKindConjunct(sym, conjunct)
	if !ok {
		return
	}
	nc := pb.nodeConstraint(sym)
	for _, kind := range km.Kinds {
		if id, ok := pb.snap.Kinds().ID(kind.String()); ok {
			nc.Kinds = append(nc.Kinds, id)
		}
	}
}

// foldableKindConjunct recognizes the conjunct shape extractKindConjunct
// folds into sym's Kinds: a bare, possibly parenthesised, exclusive kind
// matcher over sym itself. Shared with kindBitmapEnforces (expand.go), which
// has to know exactly which pushed predicates a kind bitmap already enforces.
func foldableKindConjunct(sym string, conjunct cypher.Expression) (*cypher.KindMatcher, bool) {
	km, ok := unwrapParens(conjunct).(*cypher.KindMatcher)
	if !ok || km == nil || !km.IsExclusive {
		return nil, false
	}
	v, ok := unwrapParens(km.Reference).(*cypher.Variable)
	if !ok || v == nil || v.Symbol != sym {
		return nil, false
	}
	return km, true
}

// extractIDAnchor recognizes `id(sym) = <literal>` (either operand order)
// and folds it into sym's NodeConstraint.IDs. A repeated identical value is
// a harmless duplicate (deduped); a second, *different* literal value
// rejects the whole query -- see the "duplicate conflicting id() anchors"
// reject rule and pushdown's doc.
func (pb *partBuilder) extractIDAnchor(sym string, conjunct cypher.Expression) bool {
	op, left, right, ok := asSingleComparison(conjunct)
	if !ok || op != cypher.OperatorEquals {
		return true
	}

	id, found := idEqualsLiteral(left, right, sym)
	if !found {
		id, found = idEqualsLiteral(right, left, sym)
	}
	if !found {
		return true
	}

	nc := pb.nodeConstraint(sym)
	for _, existing := range nc.IDs {
		if existing == id {
			return true
		}
	}
	if len(nc.IDs) > 0 {
		return false
	}
	nc.IDs = append(nc.IDs, id)
	return true
}

// idEqualsLiteral recognizes `id(<var symbol sym>) = <int literal>` in one
// fixed operand orientation (idSide, litSide).
func idEqualsLiteral(idSide, litSide cypher.Expression, sym string) (uint64, bool) {
	s, ok := idFunctionArg(idSide)
	if !ok || s != sym {
		return 0, false
	}
	lit, ok := asLiteral(litSide)
	if !ok || lit == nil || lit.Null {
		return 0, false
	}
	switch v := lit.Value.(type) {
	case int64:
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	case uint64:
		return v, true
	default:
		return 0, false
	}
}

// extractObjectIDAnchor recognizes `sym.objectid = <string literal>`
// (either operand order) and sets sym's NodeConstraint.ObjectIDAnchor.
func (pb *partBuilder) extractObjectIDAnchor(sym string, conjunct cypher.Expression) {
	op, left, right, ok := asSingleComparison(conjunct)
	if !ok || op != cypher.OperatorEquals {
		return
	}
	if v, ok := objectIDEqualsLiteral(left, right, sym); ok {
		pb.nodeConstraint(sym).ObjectIDAnchor = &v
		return
	}
	if v, ok := objectIDEqualsLiteral(right, left, sym); ok {
		pb.nodeConstraint(sym).ObjectIDAnchor = &v
	}
}

func objectIDEqualsLiteral(propSide, litSide cypher.Expression, sym string) (string, bool) {
	pl, ok := unwrapParens(propSide).(*cypher.PropertyLookup)
	if !ok || pl == nil || pl.Symbol != "objectid" {
		return "", false
	}
	v, ok := unwrapParens(pl.Atom).(*cypher.Variable)
	if !ok || v == nil || v.Symbol != sym {
		return "", false
	}
	lit, ok := asLiteral(litSide)
	if !ok || lit == nil || lit.Null {
		return "", false
	}
	raw, ok := lit.Value.(string)
	if !ok {
		return "", false
	}
	decoded, err := decodeCypherStringLiteral(raw)
	if err != nil {
		return "", false
	}
	return decoded, true
}

// --- Expression validation (default-deny) --------------------------------

// checkExpr is the default-deny validator shared by WHERE conjuncts and
// RETURN/WITH item expressions: it walks expr and returns true only if
// every node in its subtree is one this evaluator (eval.go) can compute at
// row-evaluation time without ever hitting ErrUnsupported, AND every
// resolvable static fact (a kind name, a regex pattern, a referenced
// symbol) actually resolves against snap/pb.known. Anything this switch has
// no case for -- a pattern predicate, a quantifier (ALL/ANY/NONE/SINGLE), a
// list/pattern comprehension, a map literal used as a bare expression, a
// FilterExpression/IDInCollection, or any other AST shape -- falls through
// to the implicit default-deny (no case matches, `default: return false`).
//
// predicatePosition tracks whether expr is reachable, in the executor, via
// EvalPredicate/evalWhereWithMembership's own boolean-structural recursion
// (true) or only via EvalValue (false) -- see checkInOperands' own doc
// comment for why this distinction is load-bearing for the one place a
// CollectMembership alias may legally appear. It starts true only for a
// Part's own top-level WHERE conjunct (planPart's call below) and threads
// unchanged through exactly the AST shapes evalWhereWithMembership's own
// recursion also passes through unmodified -- Parenthetical, Negation,
// Conjunction, Disjunction (XOR, which it also passes through, is declined
// outright) -- becoming false the
// moment expr is validated as a mere *value* operand of something else (a
// Comparison's own operands, a function argument, an arithmetic operand, a
// list element, a RETURN/WITH item): eval.go's EvalValue has no case for a
// *cypher.Comparison at all (it hits ErrUnsupported), so any Comparison
// nested in one of those positions can never be reached by
// EvalPredicate/evalWhereWithMembership's structural walk, regardless of
// its own shape.
//
// As a side effect, every *cypher.Variable node checkExpr accepts is
// recorded into pb.touched (reset by the caller before each top-level
// item), which pushdown/RETURN-item bookkeeping then reads to learn which
// symbols the just-validated expression referenced.
func (pb *partBuilder) checkExpr(expr cypher.Expression, predicatePosition bool) bool {
	if predicatePosition && !boolTypedPredicateTerm(expr) {
		return false
	}
	switch e := expr.(type) {
	case nil:
		return true

	case *cypher.Parenthetical:
		return e != nil && pb.checkExpr(e.Expression, predicatePosition)

	case *cypher.Negation:
		return e != nil && pb.checkExpr(e.Expression, predicatePosition)

	case *cypher.Conjunction:
		return e != nil && pb.checkExprList(e.GetAll(), predicatePosition)

	case *cypher.Disjunction:
		return e != nil && pb.checkExprList(e.GetAll(), predicatePosition)

	case *cypher.ExclusiveDisjunction:
		// dawgs lowers XOR to `!=` between its operands, unparenthesised:
		// over two comparisons that is `a = b != c like d`, a syntax error,
		// and over two properties it is jsonb inequality, TRUE for a stored
		// JSON null against true where Cypher's XOR is NULL. Neither is the
		// XOR evalExclusiveDisjunction computes.
		return false

	case *cypher.Comparison:
		return pb.checkComparison(e, predicatePosition)

	case *cypher.KindMatcher:
		return pb.checkKindMatcher(e)

	case *cypher.PatternPredicate:
		return pb.checkPatternPredicate(e)

	case *cypher.Variable:
		if e == nil {
			return false
		}
		k, known := pb.known[e.Symbol]
		if !known || k == symCollectAlias || k == symPath || k == symEdgeList {
			return false
		}
		pb.touched[e.Symbol] = true
		return true

	case *cypher.Literal:
		return e != nil && checkLiteralShape(e)

	case *cypher.Parameter:
		return false

	case *cypher.PropertyLookup:
		return pb.checkPropertyLookup(e)

	case *cypher.ListLiteral:
		// A list's own elements are always value operands (`[a, b, c]` has
		// no predicate position inside it), regardless of predicatePosition
		// at the ListLiteral itself.
		return e != nil && checkListLiteralElements(*e) && pb.checkExprList(*e, false)

	case *cypher.FunctionInvocation:
		return pb.checkFunction(e)

	case *cypher.ArithmeticExpression:
		return pb.checkArithmetic(e)

	case *cypher.UnaryAddOrSubtractExpression:
		// dawgs types a property under a unary sign as a BOOLEAN -- `-n.v`
		// is `- (p ->> 'v')::bool` -- which PostgreSQL rejects for any data,
		// while the evaluator negated the number.
		if e == nil {
			return false
		}
		operand := unwrapBareArithmetic(e.Right)
		if propertyRead(operand) {
			return false
		}
		// Nor does it cast a coalesce() of properties alone, whose text has
		// no sign (`- text`), and a null has no type to choose one by
		// (`operator is not unique: - unknown`).
		if _, untyped := untypedCoalesce(operand); untyped || pb.sqlClassOf(operand) == classNull {
			return false
		}
		// An arithmetic operand is always a value position.
		return pb.checkExpr(e.Right, false) && pb.numericOperand(operand)

	default:
		return false
	}
}

// boolTypedPredicateTerm reports whether expr, standing in predicate position
// (a WHERE conjunct, or an operand of the AND/OR/NOT/parentheses above one),
// is something dawgs gives the SQL type boolean. PostgreSQL rejects any other
// type there while it analyses the statement (42804, "argument of WHERE/AND/
// NOT must be type boolean"), whatever the data -- so a query the evaluator
// would answer with the value's truthiness, or with no rows at all when no
// candidate reaches evaluation, is an error in PostgreSQL.
//
// The boolean-shaped terms are a comparison, a kind matcher, a pattern
// predicate and the logical operators over them (each checked recursively).
// Of the value-shaped ones, dawgs gives boolean type only to:
//
//   - a plain property lookup, `n.enabled` and `NOT n.enabled`, which it
//     casts: `((p ->> 'enabled'))::bool`. In parentheses, `(n.enabled)`,
//     the cast is not applied and the property stays `->>` text. dawgs v0.x
//     also leaves it text inside an AND or OR unless the operand beside it
//     is boolean-typed (`n.a OR n.b`); Plan declines those under
//     dialect.Legacy before this runs (legacyWheresCast), since the
//     WHERE's own parentheses decide it and this sees conjuncts already
//     flattened;
//   - a boolean or null literal (`WHERE true`, `WHERE null`);
//   - a coalesce() whose literal arguments are booleans, which dawgs casts
//     to bool (`coalesce(n.enabled, false)`), parenthesised or not.
//
// Everything else declines: a variable (a node or edge is a composite, a
// WITH alias its column's type), a number, string or list literal, id(),
// size(), labels(), split(), toLower(), toUpper(), type(), a coalesce() of
// any other type, arithmetic, a unary sign and a datetime() accessor (a
// numeric).
func boolTypedPredicateTerm(expr cypher.Expression) bool {
	switch e := expr.(type) {
	case nil, *cypher.Negation, *cypher.Conjunction, *cypher.Disjunction, *cypher.ExclusiveDisjunction,
		*cypher.Comparison, *cypher.KindMatcher, *cypher.PatternPredicate:
		return true
	case *cypher.Parenthetical:
		// What is inside is checked in its own turn, except a property read,
		// which the parentheses keep from being cast.
		return e != nil && !propertyRead(e)
	case *cypher.PropertyLookup:
		return isPlainPropertyLookup(e)
	case *cypher.Literal:
		if e == nil {
			return false
		}
		if e.Null {
			return true
		}
		_, isBool := e.Value.(bool)
		return isBool
	case *cypher.FunctionInvocation:
		if e == nil || strings.ToLower(e.Name) != cypher.CoalesceFunction {
			return false
		}
		kind, ok := coalesceCastKind(e)
		return ok && kind == coalesceBool
	default:
		return false
	}
}

// legacyWheresCast reports whether dawgs v0.x casts every plain property that
// stands as a condition in a MATCH clause's WHERE to boolean, as
// boolTypedPredicateTerm assumes. stages holds the clauses in the order dawgs
// translates them (translationOrder), as a WHERE may leave its OR depth raised
// for the ones after it (legacyWhereOpensOr).
func legacyWheresCast(stages []queryStage) bool {
	orOpen := false
	for _, st := range stages {
		for _, rc := range st.reading {
			if rc == nil || rc.Match == nil || rc.Match.Where == nil {
				continue
			}
			for _, where := range rc.Match.Where.GetAll() {
				if !legacyPropertiesCast(where, !orOpen) {
					return false
				}
				orOpen = orOpen || legacyWhereOpensOr(where)
			}
		}
	}
	return true
}

// legacyWhereOpensOr reports whether dawgs v0.x may leave its OR depth raised
// once it has translated where. Its ExpressionTreeTranslator, one per query,
// counts the AND and OR operators it enters (conjunctionDepth,
// disjunctionDepth) and counts them back down as it completes each one --
// except where it takes one apart into separate conditions:
// CompleteBinaryExpression returns early for an AND outside parentheses and
// any OR, and for an OR outside parentheses and any AND, without the
// decrement (v0.8.0 expression.go:1371-1386; v0.9.3 the same around 1466).
// The first leaves conjunctionDepth raised, which no later WHERE's casts
// notice. The second -- a WHERE whose whole condition is an OR, outside
// parentheses (`WHERE n.v = 1 OR n.w = 2`, `WHERE NOT n.a OR n.b`) --
// leaves disjunctionDepth raised for the rest of the query: every later
// WHERE's top-level AND, in a later MATCH, an OPTIONAL MATCH or after a
// WITH, is then kept whole as a chain instead of split (`MATCH (m) WHERE
// m.a AND m.b` becomes `(m ->> 'a') and (m ->> 'b')`, neither cast). That
// OR keeps its count only while conjunctionDepth is zero, so one after an
// earlier split AND does not; this ignores that and treats every such OR as
// raising it, which only declines more.
func legacyWhereOpensOr(where cypher.Expression) bool {
	d, ok := where.(*cypher.Disjunction)
	return ok && d != nil
}

// legacyPropertiesCast reports whether dawgs v0.x casts every plain property
// that stands as a condition in where. v1.0 casts every one; v0.x casts a
// property only in these places (dumped from dawgs v0.8.0 and v0.9.3):
//
//   - as a whole condition: the whole WHERE, or, when split (see
//     legacyWhereOpensOr for when it is not), an operand of the WHERE's own
//     AND outside parentheses, which dawgs takes apart into separate
//     conditions and casts one by one (`WHERE n.a AND n.b`);
//   - directly under NOT, wherever the NOT stands (`n.a OR NOT n.b`);
//   - as an operand of an OR, or of an AND it keeps whole (one in
//     parentheses, below an OR or NOT, or a top-level one it does not
//     split), only when the operand paired with it is itself
//     boolean-typed (legacyBooleanTyped). dawgs nests an N-operand chain to
//     the right, `a OR (b OR (c OR d))`, and casts a property by the type of
//     what it is paired with: every operand but the last two is paired with
//     the rest of the chain, which is boolean, and the last two with each
//     other. So in `n.a OR n.b OR n.c OR n.d` only a and b are cast, and
//     `n.a OR n.b` casts neither.
//
// An uncast property is `->>` text, which PostgreSQL refuses as an operand
// of AND, OR or NOT while it analyses the statement (42804), whatever the
// data. A null literal in those operand positions declines too: next to a
// property it leaves it uncast, and declining it everywhere costs nothing a
// query needs.
func legacyPropertiesCast(where cypher.Expression, split bool) bool {
	if c, ok := where.(*cypher.Conjunction); ok && c != nil && split {
		for _, conjunct := range c.GetAll() {
			if !legacyCastsWithin(conjunct) {
				return false
			}
		}
		return true
	}
	return legacyCastsWithin(where)
}

// legacyCastsWithin checks expr, which stands where dawgs casts a plain
// property itself (a whole condition, or the operand of a NOT): a property
// there is fine, and any AND or OR inside is checked operand by operand.
func legacyCastsWithin(expr cypher.Expression) bool {
	switch e := expr.(type) {
	case *cypher.Parenthetical:
		// A parenthesised property is never cast, and boolTypedPredicateTerm
		// declines it; anything else in parentheses is read as it stands.
		return e != nil && legacyCastsWithin(e.Expression)
	case *cypher.Negation:
		return e != nil && legacyCastsWithin(e.Expression)
	case *cypher.Conjunction:
		return e != nil && legacyChainCasts(e.GetAll())
	case *cypher.Disjunction:
		return e != nil && legacyChainCasts(e.GetAll())
	default:
		return true
	}
}

// legacyChainCasts checks the operands of an AND or OR dawgs keeps whole: a
// plain property is served only when the operand dawgs pairs it with is
// boolean-typed (see legacyPropertiesCast), a null literal never, and every
// other operand is checked in its own right.
func legacyChainCasts(operands []cypher.Expression) bool {
	n := len(operands)
	for i, operand := range operands {
		switch {
		case isNullLiteral(operand):
			return false
		case isPlainPropertyLookup(operand):
			var paired bool
			switch {
			case i < n-2:
				paired = true // the rest of the chain, an AND or OR
			case i == n-2:
				paired = legacyBooleanTyped(operands[n-1])
			case i == n-1 && n >= 2:
				paired = legacyBooleanTyped(operands[n-2])
			}
			if !paired {
				return false
			}
		default:
			if !legacyCastsWithin(operand) {
				return false
			}
		}
	}
	return true
}

// legacyBooleanTyped reports whether dawgs v0.x infers boolean for expr as
// the operand a property is paired with, so that it casts the property.
// dawgs' InferExpressionType (hinting.go) types as boolean an AND, an OR, a
// NOT and the SQL operators =, <, <=, >, >=, IN (`= any`), LIKE and ILIKE;
// a regular-expression match (`~`), `<>`, a null and a property are not, and
// a pattern predicate's subquery is not trusted to be. In Cypher that is
// another AND or OR, a NOT, a kind matcher, a boolean literal, a boolean
// coalesce(), and these comparisons (each dumped from dawgs v0.8.0 and
// v0.9.3, in parentheses or not): `=`, `<`, `<=`, `>`, `>=`, `IN`,
// `STARTS WITH`, `ENDS WITH` and `CONTAINS` (LIKE), and `IS [NOT] NULL`
// (a parenthesised OR or AND). `<>` is boolean only where dawgs rewrites it
// into such an expression: a plain property against a string literal,
// `n.p <> 'x'`, becomes `(... <> 'x' or jsonb_typeof(...) <> 'string' and
// ...)`; `n.p <> n.q` and `n.p <> null` stay a bare `<>`, which leaves the
// paired property text. `=~` never is: `n.a OR n.p =~ 'x'` leaves n.a text.
func legacyBooleanTyped(expr cypher.Expression) bool {
	switch e := unwrapParens(expr).(type) {
	case *cypher.Conjunction, *cypher.Disjunction, *cypher.Negation, *cypher.KindMatcher:
		return e != nil
	case *cypher.Literal:
		if e == nil || e.Null {
			return false
		}
		_, isBool := e.Value.(bool)
		return isBool
	case *cypher.FunctionInvocation:
		if e == nil || strings.ToLower(e.Name) != cypher.CoalesceFunction {
			return false
		}
		kind, ok := coalesceCastKind(e)
		return ok && kind == coalesceBool
	case *cypher.Comparison:
		if e == nil || len(e.Partials) != 1 || e.Partials[0] == nil {
			return false
		}
		switch right := e.Partials[0].Right; e.Partials[0].Operator {
		case cypher.OperatorEquals, cypher.OperatorLessThan, cypher.OperatorLessThanOrEqualTo,
			cypher.OperatorGreaterThan, cypher.OperatorGreaterThanOrEqualTo, cypher.OperatorIn,
			cypher.OperatorStartsWith, cypher.OperatorEndsWith, cypher.OperatorContains,
			cypher.OperatorIs, cypher.OperatorIsNot:
			return true
		case cypher.OperatorNotEquals:
			return (isPlainPropertyLookup(e.Left) && isStringLiteral(right)) ||
				(isStringLiteral(e.Left) && isPlainPropertyLookup(right))
		default:
			return false
		}
	default:
		return false
	}
}

// isStringLiteral reports whether expr, as written, is a string literal.
func isStringLiteral(expr cypher.Expression) bool {
	lit, ok := expr.(*cypher.Literal)
	if !ok || lit == nil || lit.Null {
		return false
	}
	_, isString := lit.Value.(string)
	return isString
}

// isNullLiteral reports whether expr, parentheses aside, is the null literal.
func isNullLiteral(expr cypher.Expression) bool {
	lit, ok := unwrapParens(expr).(*cypher.Literal)
	return ok && lit != nil && lit.Null
}

func (pb *partBuilder) checkExprList(exprs []cypher.Expression, predicatePosition bool) bool {
	for _, e := range exprs {
		if !pb.checkExpr(e, predicatePosition) {
			return false
		}
	}
	return true
}

// checkListLiteralElements rejects the list literals dawgs cannot turn into
// SQL at all. Its translator renders a list as a PostgreSQL array literal,
// which has one element type, so it fails outright on a NULL element ("data
// type has no direct array representation"), on a boolean element, and on a
// mix of string and numeric elements ("expected array literal value type
// text[] at index 0 but found type int8[]").
//
// Every one of those is a query the delegated form answers with an error and
// no rows, while this evaluator would happily answer it -- value.go's In has
// a mixed-list branch, so `NOT n.x IN [1, null]` returns rows here and an
// error from stock BloodHound. Rejecting the shape keeps the two in step.
//
// Only elements that are literals can be judged statically; a list of
// property lookups or arithmetic is left to the element checks that follow.
// An empty list is fine: dawgs renders it as an empty array.
func checkListLiteralElements(elems []cypher.Expression) bool {
	sawString, sawNumber := false, false
	for _, elem := range elems {
		lit, isLiteral := elem.(*cypher.Literal)
		if !isLiteral || lit == nil {
			continue
		}
		if lit.Null {
			return false
		}
		switch lit.Value.(type) {
		case string:
			sawString = true
		case int64, uint64, float64:
			sawNumber = true
		default:
			// bool, and anything a future dawgs literal kind adds.
			return false
		}
	}
	return !sawString || !sawNumber
}

func checkLiteralShape(lit *cypher.Literal) bool {
	if lit.Null {
		return true
	}
	switch lit.Value.(type) {
	case string, int64, uint64, float64, bool:
		return true
	default:
		return false
	}
}

// checkComparison validates a (possibly chained) Comparison, mirroring
// eval.go's evalComparison chaining (`a op1 b op2 c` == `(a op1 b) AND (b
// op2 c)`). Every operator eval.go's evalPartialComparison dispatches on is
// accepted here; anything else (there are none left unhandled today, but
// default-deny means a future dawgs operator constant this file has not
// been updated for rejects automatically rather than silently mis-checking
// it) rejects.
//
// # Fail-safe reject: bare property lookup vs. a non-bare scalar literal, `=`/`<>` only
//
// dawgs' own pgsql translator (rewritePropertyLookupOperands,
// cypher/models/pgsql/translate/expression.go:319, dawgs@v0.8.0) lowers a
// direct `n.prop = <expr>`/`n.prop <> <expr>` two different ways depending
// purely on the other operand's own Cypher AST shape, confirmed by dumping
// translate.Translate's generated SQL:
//
//	n.x = 5        -> ((properties -> 'x'))::jsonb = to_jsonb((5)::int8)::jsonb   -- native jsonb equality
//	n.x = -5       -> ((properties ->> 'x'))::int8 = - 5                         -- text-extract-then-cast
//	n.x = +5       -> ((properties ->> 'x'))::int8 = + 5                         -- cast (either sign)
//	n.x = -(-5)    -> ((properties ->> 'x'))::int8 = - (- 5)                     -- cast (any nesting)
//	n.x = (5)      -> ((properties ->> 'x'))::int8 = (5)                         -- cast (bare parens too)
//	n.x = 5 + 0    -> ((properties ->> 'x'))::int8 = 5 + 0                       -- cast (genuine arithmetic)
//
// A follow-up probe found the identical split for a STRING operand,
// confirmed the same way:
//
//	n.x = '5'      -> ((properties -> 'x'))::jsonb = to_jsonb(('5')::text)::jsonb -- native jsonb equality
//	n.x = ('5')    -> ((properties ->> 'x'))::text = ('5')                        -- cast (bare parens)
//	n.x = '5'+''   -> ((properties ->> 'x'))::text = '5' || ''                    -- cast (concatenation)
//
// Only a bare `cypher.Literal` (int64/uint64/float64/bool/string) takes the
// native-jsonb route, via rewriteJSONScalarEqualityOperand: that rewrite
// fires solely when the pgsql-translated operand directly implements
// pgsql.TypeHinted with a JSON-scalar-equality type (Boolean, Int*,
// Float4/8, Numeric, Text) -- true only of the pgsql.Literal a bare
// cypher.Literal translates to. EVERY wrapping this package's own checkExpr
// admits around a scalar value -- a Parenthetical (even just `(5)`/`('5')`,
// no sign at all), a UnaryAddOrSubtractExpression of either sign at any
// nesting depth, or a genuine multi-term ArithmeticExpression (parenthesized
// or not, `+` doubling as string concatenation for Text operands) -- lowers
// to a pgsql.Parenthetical/UnaryExpression/BinaryExpression instead, none of
// which implement pgsql.TypeHinted, so the rewrite silently declines and
// the comparison falls through to the identical cast route a bare negative
// literal takes -- purely an artifact of the operand's own AST shape, not
// its sign or type, verified directly for every row in both tables above
// (an earlier version of this reject, isNegativeNumberLiteral, only matched
// the second numeric row -- a single UnaryAddOrSubtractExpression("-")
// wrapping a bare literal -- missing every other row here; a later version,
// isBareScalarLiteral, covered every numeric/bool row but missed the whole
// string table above it, closed by extending it to string literals too --
// both gaps found the same way: dumping translate.Translate's generated SQL
// for each AST shape and comparing it against the shape actually served).
//
// The two routes disagree on a property that is *present* but an explicit
// JSON null: native jsonb equality treats it as a comparable, non-null
// value (`<>` sees it as a definite "not equal"), while the cast route's
// `->>` extraction yields SQL NULL for it, same as a missing property (`<>`
// nulls out, dropping the row) -- and a cast additionally risks a genuine
// PostgreSQL runtime cast error the in-memory evaluator has no way to
// reproduce, for any heterogeneous-typed jsonb column (an int-shaped cast
// failing outright on a float-valued row). This project's own evaluator
// (eval.go's asLiteral/evalEquality) only recognizes a bare `cypher.Literal`
// -- after peeling Parentheticals only, never Unary/Arithmetic -- as "the
// literal side" in the first place, so for any of these wrapped shapes it
// either treats it as if the native-jsonb route applied (via asLiteral's own
// Parenthetical-unwrapping, e.g. for `(5)`) or falls through to a wholly
// different comparison path (for `+5`/`-(-5)`/`5 + 0`, none of which
// asLiteral recognizes at all) -- neither of which is guaranteed to match
// pg's actual cast-route answer. This reject makes eval.go's own routing
// choice moot for every shape it covers: Plan() declines the whole query
// before Execute() ever runs, so asLiteral is never reached with any of
// these operands paired against a bare property lookup. See eval.go's
// evalLiteralComparison doc for the evaluator-side derivation. This was
// originally discovered as `n.val <> -100.0` failing the random
// differential suite, worked around at the time by restricting that
// suite's own literal generation -- this reject supersedes that workaround,
// see the generator's own history.
//
// `<`/`<=`/`>`/`>=` are unaffected by any of this -- the same translator
// function's default case always takes the cast route for those operators
// regardless of the other operand's shape (confirmed the same way: `n.x <
// 5`, `n.x < -5`, `n.x < +5`, and `n.x < (5)` all produce the identical
// `((properties ->> 'x'))::int8 <op> ...` shape) -- matching what this
// evaluator's evalOrder/OrderCompare already does, so they stay accepted
// unconditionally.
//
// Wrapping the property lookup in a function call (coalesce()/size()/...)
// takes it out of scope too: the translator's rewrite only ever fires when
// the comparison's *immediate* operand (LOperand/ROperand of the binary
// expression) is itself a raw property-lookup binary expression
// (expressionToPropertyLookupBinaryExpression, property.go:15) -- a
// FunctionCall wrapping it never matches that shape, so
// hasLeftPropertyLookup/hasRightPropertyLookup is false and the whole
// native-jsonb-vs-cast branch never runs, for any shape on the other side.
// Verified directly: `coalesce(n.x, 0) = -5` and `coalesce(n.x, 0) = 5` both
// compile to the identical `coalesce(((properties ->> 'x'))::int8, 0)::int8
// = ±5`; `size(n.tags) = -5` and `= 5` both compile to the identical
// `jsonb_array_length((properties -> 'tags'))::int = ±5`. So only a truly
// *bare* property lookup (isBarePropertyLookup below, after unwrapping
// Parentheticals) needs this reject -- a function-wrapped one is left to
// the ordinary checkFunction/checkExpr path, unaffected. Two property
// lookups compared directly (`n.x = n.y`) are unaffected too:
// rewritePropertyLookupOperands special-cases hasLeftPropertyLookup &&
// hasRightPropertyLookup ahead of the single-operand branch above, always
// rewriting both to native jsonb regardless of either side's shape.
//
// This reject covers only the literal side's shape. Which operand pairs are
// served at all -- a parenthesised property, which dawgs keeps `->>` text; a
// literal LEFT of a property, which re-parses its text as JSON; a list, a
// call or an alias against a property; operands of different SQL types --
// is equalityShapeServed's, and the string, regex and IN operators have
// their own typing checks (textOperand, likeNeedleServed, inListOperand).
func (pb *partBuilder) checkComparison(cmp *cypher.Comparison, predicatePosition bool) bool {
	if cmp == nil || len(cmp.Partials) == 0 {
		return false
	}
	// A chained comparison (`a op1 b op2 c`) never gets served, whatever it
	// is made of. Cypher reads it as `(a op1 b) AND (b op2 c)` and that is
	// what eval.go evaluates, but dawgs lowers the very same AST to
	// left-associative SQL, `(a op1 b) op2 c`, so the two disagree on every
	// chain there is:
	//
	//	n.x = 1 = true   Cypher: (n.x = 1) AND (1 = true) -> false
	//	                 pg:     (n.x = 1) = true         -> true
	//	1 < n.x < 5      pg:     (1 < n.x) < 5            -> error:
	//	                         operator does not exist: boolean < integer
	//
	// Translation succeeds for both, so the engine's translate gate lets
	// them through; serving them would answer a query stock BloodHound
	// either answers differently or cannot run at all. Delegating is the
	// only honest option.
	//
	// This also makes checkInOperands' CollectMembership bypass
	// unconditional on shape below: that bypass is sound only for a
	// comparison consisting of exactly one IN partial (Plan's own IR truly
	// is `<nodeVar> IN <alias>` and nothing else), which is now the only
	// kind of comparison that reaches it at all.
	if len(cmp.Partials) != 1 {
		return false
	}
	left := cmp.Left
	for _, partial := range cmp.Partials {
		if partial == nil {
			return false
		}
		switch partial.Operator {
		case cypher.OperatorIn:
			if !pb.checkInOperands(left, partial.Right, predicatePosition) {
				return false
			}
		case cypher.OperatorRegexMatch:
			if !pb.checkRegexOperands(left, partial.Right) {
				return false
			}
		case cypher.OperatorEquals, cypher.OperatorNotEquals:
			// Every non-IN/regex operator's operands are plain value
			// positions -- eval.go's evalPartialComparison calls EvalValue
			// on both sides regardless of predicatePosition here, so a
			// nested Comparison in either operand (e.g. the membership
			// shape used as a value, `x = c IN exclude`) can never be
			// reached by EvalPredicate's structural recursion.
			if !pb.checkExpr(left, false) || !pb.checkExpr(partial.Right, false) {
				return false
			}
			// Fail-safe reject: see this function's own doc comment for the
			// full derivation -- a bare property lookup compared against a
			// non-bare scalar literal via `=`/`<>`, on either side, always
			// delegates rather than risk this evaluator disagreeing with
			// dawgs' own AST-shape-dependent translation.
			if (isBarePropertyLookup(left) && isNonBareScalarLiteral(partial.Right)) ||
				(isBarePropertyLookup(partial.Right) && isNonBareScalarLiteral(left)) {
				return false
			}
			if !equalityTypingOK(left, partial.Right) || !equalityTypingOK(partial.Right, left) {
				return false
			}
			if !pb.equalityShapeServed(left, partial.Right) || !pb.aliasCastServed(left, partial.Right) {
				return false
			}
		case cypher.OperatorLessThan, cypher.OperatorLessThanOrEqualTo,
			cypher.OperatorGreaterThan, cypher.OperatorGreaterThanOrEqualTo:
			// Every non-IN/regex operator's operands are plain value
			// positions -- eval.go's evalPartialComparison calls EvalValue
			// on both sides regardless of predicatePosition here, so a
			// nested Comparison in either operand (e.g. the membership
			// shape used as a value, `x = c IN exclude`) can never be
			// reached by EvalPredicate's structural recursion.
			if !pb.checkExpr(left, false) || !pb.checkExpr(partial.Right, false) {
				return false
			}
			// Fail-safe reject: see relationalComparisonSafe's own doc for
			// the full derivation -- unlike `=`/`<>`, dawgs' translator has
			// no bare-literal-only native-jsonb path for `<`/`<=`/`>`/`>=`
			// at all; it ALWAYS casts, and the two shapes that cast
			// unsafely relative to this evaluator (a property compared
			// against another property, and any coalesce()/arithmetic
			// wrapping around a property operand) must delegate instead.
			if !pb.relationalComparisonSafe(left, partial.Right) {
				return false
			}
			// dawgs v1.0 reads a bare alias as float8 here, whatever it is
			// compared with (`(i0)::float8 < cypher_size(...)`).
			castToFloat := pb.dialect == dialect.V1 && isVariableOperand(left)
			if !castToFloat && !pb.aliasCastServed(left, partial.Right) {
				return false
			}
		case cypher.OperatorIs, cypher.OperatorIsNot:
			// dawgs translates `x IS [NOT] NULL` only for x a plain property
			// lookup (rewritePropertyLookupNullCheck). For any other operand
			// -- a function call, arithmetic, a variable, even a
			// parenthesised property -- its IS/IS NOT branch pushes nothing,
			// so the test silently vanishes from the SQL: `WHERE
			// coalesce(n.a, n.b) IS NULL` and `WHERE id(n) IS NULL` return
			// every row, and under NOT the translator panics. The evaluator
			// applied the test as written, which is a different answer.
			if !isPlainPropertyLookup(left) {
				return false
			}
			if !pb.checkExpr(left, false) || !pb.checkExpr(partial.Right, false) {
				return false
			}
		case cypher.OperatorStartsWith, cypher.OperatorEndsWith, cypher.OperatorContains:
			// Every non-IN/regex operator's operands are plain value
			// positions -- eval.go's evalPartialComparison calls EvalValue
			// on both sides regardless of predicatePosition here, so a
			// nested Comparison in either operand (e.g. the membership
			// shape used as a value, `x = c IN exclude`) can never be
			// reached by EvalPredicate's structural recursion.
			if !pb.checkExpr(left, false) || !pb.checkExpr(partial.Right, false) {
				return false
			}
			// dawgs lowers these to LIKE (or, for a needle that is not a
			// literal, cypher_starts_with(), which dawgs v0.9.2 replaces
			// with an escaped LIKE when the needle reads no row), which
			// needs a text subject:
			// `(n.v + 1) STARTS WITH 'a'` is `bigint ~~ unknown`.
			if !pb.textOperand(left) || !likeNeedleServed(pb.dialect, partial.Operator, left, partial.Right) {
				return false
			}
		default:
			return false
		}
		left = partial.Right
	}
	return true
}

// relationalComparisonSafe decides whether a `<`/`<=`/`>`/`>=` comparison
// between left and right is safe for this evaluator to serve, or must
// delegate.
//
// Unlike `=`/`<>` (checkComparison's own doc: a bare-literal-only
// native-jsonb path, everything else falling to a cast), dawgs' translator
// has NO bare-literal special case for the relational operators at all --
// confirmed directly against translate.Translate's generated SQL, every
// shape takes a cast: `n.x < 5`, `n.x < -5`, `n.x < +5`, and `n.x < (5)` all
// produce the identical `((properties ->> 'x'))::int8 < ...` shape. Two
// distinct ways that cast disagrees with this package's own runtime
// comparison (eval.go's OrderCompare, which requires both operands to
// already be like-typed float64s or bails ErrNotComparable/ErrCollation)
// were confirmed:
//
//   - A property compared against ANOTHER property (`s.x < s.y`): with no
//     literal on either side to hint a cast type from, dawgs falls back to
//     comparing both sides as raw jsonb via PostgreSQL's own jsonb `<`
//     operator -- ordered by jsonb's type-rank system (the identical
//     Null/String/Number/Bool/Array/Object ranking behind planOrder's own
//     ORDER BY divergence note), not by OrderCompare's structural numeric-only
//     rule. The two can disagree on any row where either property is not a
//     number.
//   - A coalesce()-wrapped or arithmetic-wrapped property operand
//     (`coalesce(n.x, 0) < 5`, `n.x + 1 > 5`): the cast target dawgs picks
//     for the WHOLE wrapped expression is derived from its own static type
//     analysis (the same coalesce/`+`-operand typing this package already
//     has to reason about for the `+` concat-vs-numeric split --
//     see classifyAddOperand's doc), which this function does not attempt
//     to re-derive for a relational context; rather than risk an unproven
//     cast-type mismatch, every such shape delegates.
//
// The corpus's own required shape, a bare property lookup relationally
// compared against a statically-numeric expression on the other side (e.g.
// `n.lastlogontimestamp < (datetime().epochseconds - 60*86400)`), is kept:
// pg's cast there is unambiguously numeric (int8/float8/numeric, hinted by
// the other side's own static numeric type), and eval.go's
// castPropertyForOrder reproduces it: a string holding an integer's text
// casts and compares, and every value the cast would reject -- which aborts
// the whole query in pg -- declines. (This was once an accepted divergence
// that dropped such a row instead; it also dropped the string '7' from
// `x > 5`, which pg matches.)
//
// isStaticallyNumericScalar (shared with planOrder's own ORDER BY use) is
// exactly the right notion of "statically numeric" here too: it accepts a
// numeric literal, id()/size()/datetime() epoch accessors, and arithmetic
// built only from those, plus -- given pb.numericScalars, threaded through
// as its numericScalars parameter -- a bare reference to a carried numeric
// WITH alias, AT ANY NESTING DEPTH, not just a bare top-level operand: the
// corpus's own `WHERE n.lastlogontimestamp < (datetime().epochseconds -
// (inactive_days * 86400))` shape needs exactly this (inactive_days a `WITH
// 60 AS inactive_days` constant, buried inside arithmetic on the
// comparison's non-property side). Never a bare property lookup, which is
// exactly the operand shape whose static type pg cannot itself prove ahead
// of execution.
//
// The cast needs a plain property (isPlainPropertyLookup) and a partner
// dawgs can type (castsPartner). A parenthesised property stays `->>` text,
// and so does a property compared with a WITH alias, or a sign or arithmetic
// over aliases alone, which dawgs leaves untyped: `(n.x) < 5` is `(p ->>
// 'x') < 5` and `n.x < days * secs` is `(p ->> 'x') < s0.i0 * s0.i1`, both
// `text < integer` -- errors PostgreSQL raises before reading a row. A
// literal beside the alias gives the arithmetic a type, so `n.x < days * 1`
// casts.
//
// All of the above is dialect.Legacy. dawgs v1.0 casts nothing here: a
// comparison with a property operand is cypher_compare over the stored JSON
// values, which never raises an error, and two statically numeric operands
// compare natively as before (typedOrderingServed).
func (pb *partBuilder) relationalComparisonSafe(left, right cypher.Expression) bool {
	leftNumeric := isStaticallyNumericScalar(left, pb.numericScalars)
	rightNumeric := isStaticallyNumericScalar(right, pb.numericScalars)
	if pb.dialect == dialect.V1 {
		return typedOrderingServed(left, right, leftNumeric, rightNumeric)
	}
	switch {
	case leftNumeric && rightNumeric:
		return true
	case leftNumeric && isPlainPropertyLookup(right):
		return castsPartner(left)
	case rightNumeric && isPlainPropertyLookup(left):
		return castsPartner(right)
	default:
		return false
	}
}

// castsPartner reports whether dawgs v0.x infers a type for expr that it
// casts a plain property compared with it to (hintCast).
func castsPartner(expr cypher.Expression) bool {
	_, hint := operandTyping(expr)
	_, ok := hintCast(hint)
	return ok
}

// isVariableOperand reports whether expr, parentheses aside, is a bare
// variable reference.
func isVariableOperand(expr cypher.Expression) bool {
	v, ok := unwrapParens(expr).(*cypher.Variable)
	return ok && v != nil
}

// isBarePropertyLookup reports whether expr (after unwrapping any
// Parentheticals) is a bare `*cypher.PropertyLookup` -- exactly the shape
// dawgs' own translator's expressionToPropertyLookupBinaryExpression
// recognizes for its native-jsonb-vs-cast rewrite split (see
// checkComparison's own doc for the full derivation). A function call
// wrapping the property lookup (`coalesce(n.x, 0)`, `size(n.tags)`, ...)
// deliberately does NOT count -- verified directly against
// translate.Translate's generated SQL to take an identical, sign-
// independent shape regardless.
func isBarePropertyLookup(expr cypher.Expression) bool {
	pl, ok := unwrapParens(expr).(*cypher.PropertyLookup)
	return ok && pl != nil
}

// isPlainPropertyLookup reports whether expr is `var.prop` exactly as
// written -- no parentheses around it or its variable -- the only operand
// shape dawgs' translator keeps an IS [NOT] NULL test for (see
// checkComparison).
func isPlainPropertyLookup(expr cypher.Expression) bool {
	pl, ok := expr.(*cypher.PropertyLookup)
	if !ok || pl == nil {
		return false
	}
	v, ok := pl.Atom.(*cypher.Variable)
	return ok && v != nil
}

// propertyRead reports whether expr, parentheses aside, reads a stored
// property off a node or edge variable -- `n.v`, `(n.v)` -- as opposed to a
// datetime() accessor, which is a PropertyLookup too but has a type of its
// own.
func propertyRead(expr cypher.Expression) bool {
	pl, ok := unwrapParens(expr).(*cypher.PropertyLookup)
	if !ok || pl == nil {
		return false
	}
	v, ok := unwrapParens(pl.Atom).(*cypher.Variable)
	return ok && v != nil
}

// unwrapBareArithmetic strips the operator-less ArithmeticExpression the
// frontend wraps a unary sign's operand in (`-n.v` parses as a sign over
// ArithmeticExpression{Left: n.v}), along with any parentheses.
func unwrapBareArithmetic(expr cypher.Expression) cypher.Expression {
	for {
		expr = unwrapParens(expr)
		ae, ok := expr.(*cypher.ArithmeticExpression)
		if !ok || ae == nil || len(ae.Partials) > 0 {
			return expr
		}
		expr = ae.Left
	}
}

// parenthesisedPropertyLookup reports whether expr is a property read
// wrapped in parentheses, which keeps dawgs from casting it the way it casts
// a plain one (isPlainPropertyLookup): it stays `->>` text.
func parenthesisedPropertyLookup(expr cypher.Expression) bool {
	return propertyRead(expr) && !isPlainPropertyLookup(expr)
}

// propertyInParens reports whether expr is a property read in parentheses of
// its own, `(n.v)`: the form whose cast or ordering dawgs leaves out.
// Parentheses around the variable alone, `(n).v`, do not count.
func propertyInParens(expr cypher.Expression) bool {
	paren, ok := expr.(*cypher.Parenthetical)
	return ok && paren != nil && propertyRead(paren)
}

// equalityTypingOK reports whether operand, compared by `=`/`<>` against
// other, has the SQL typing the evaluator reproduces. checkComparison asks
// it both ways round. Two operand shapes carry a type dawgs decides for
// them, and the evaluator follows it only so far:
//
//   - An untyped coalesce (untypedCoalesce, eval.go) takes other's type.
//     evalLiteralComparison casts it for a literal; next to a text-typed
//     operand it is text, which is how it evaluates anyway. Any other
//     partner -- a property, which has no type to lend and fails to
//     translate, or id(), size(), arithmetic -- would need that partner's
//     own dawgs type, which this does not derive.
//   - A text-typed operand (pgTextOperand) against a number or a boolean is
//     `text = integer`, which PostgreSQL refuses to run (42883), where the
//     evaluator answered FALSE for every row: `toLower(n.name) = 1`,
//     `(coalesce(n.a, n.b)) = 1`, `toLower(n.name) = id(n)`. Against a
//     property it is a comparison with that property's `->>` text, which
//     the evaluator's structural PropEq does not reproduce for a
//     non-string value. Only a string literal, a null, or another text
//     operand is served.
func equalityTypingOK(operand, other cypher.Expression) bool {
	if _, untyped := untypedCoalesce(operand); untyped {
		if lit, ok := asLiteral(other); ok && lit != nil && !lit.Null {
			return true
		}
		return pgTextOperand(other)
	}
	if !pgTextOperand(operand) {
		return true
	}
	if lit, ok := asLiteral(other); ok && lit != nil {
		_, isString := lit.Value.(string)
		return lit.Null || isString
	}
	if _, untyped := untypedCoalesce(other); untyped {
		return true
	}
	return pgTextOperand(other)
}

// pgTextOperand reports whether dawgs types expr as text on its own, whatever
// it is compared with: toLower()/toUpper() (`lower(...)::text`), type()
// (`kind_name(...)::text`), a coalesce() with a string literal among its
// arguments (`coalesce(..., 'x')::text`), and an untyped coalesce inside
// parentheses, which keep it from taking its context's type
// (untypedCoalesce).
func pgTextOperand(expr cypher.Expression) bool {
	if p, ok := expr.(*cypher.Parenthetical); ok && p != nil {
		if _, untyped := untypedCoalesce(unwrapParens(expr)); untyped {
			return true
		}
	}
	fi, ok := unwrapParens(expr).(*cypher.FunctionInvocation)
	if !ok || fi == nil {
		return false
	}
	switch strings.ToLower(fi.Name) {
	case cypher.ToLowerFunction, cypher.ToUpperFunction, cypher.EdgeTypeFunction:
		return true
	case cypher.CoalesceFunction:
		kind, ok := coalesceCastKind(fi)
		_, untyped := untypedCoalesce(fi)
		return ok && kind == coalesceText && !untyped
	}
	return false
}

// equalityShapeServed reports whether dawgs lowers `left = right` (and
// `<>`) to SQL the evaluator answers the same way. dawgs picks the SQL from
// the two operands' AST shapes, and most pairings do not compare the values
// the way evalEquality does:
//
//	n.p = 'a'         jsonb_typeof(p -> 'p') = 'string' and p ->> 'p' = 'a'
//	n.p = 1           (p -> 'p')::jsonb = to_jsonb(1::int8)::jsonb
//	n.p = []          (p -> 'p') = '[]' or (p -> 'p') = 'null' and null
//	n.p = ['a']       jsonb_to_text_array(p -> 'p')::text[] = array ['a']::text[]
//	n.p = 'x' + m.q   (p ->> 'p') = 'x' || (q ->> 'q')
//	1 = n.p           to_jsonb(1::int8)::jsonb = (p ->> 'p')::jsonb
//	(n.p) = 1         (p ->> 'p') = 1
//	n.p = x           (p ->> 'p') = s0.i0              (x a WITH alias)
//	n.p = id(n)       (p ->> 'p')::int8 = n0.id
//	size(n.q) = n.p   to_jsonb(jsonb_array_length(...)::int) = (p ->> 'p')::jsonb
//	n.p = toLower(q)  jsonb_typeof(p -> 'p') = 'string' and p ->> 'p' = lower(...)
//	id(n) = [1]       n0.id = array [1]::int8[]
//	labels(n) = 'a'   (dropped from the SQL: every row passes)
//	split(s, 'x') = 1 string_to_array(...)::text[] = 1
//	id(n) = 'a'       n0.id = 'a'
//	0 = 'a'           0 = 'a'
//
// Only the first five are comparisons the evaluator makes (StringEq,
// ScalarEq, PropEq with the JSON-null rule evalEquality applies to an empty
// list, evalListLiteralEquality and evalPropertyTextEquality), and two plain
// properties compare as jsonb, as PropEq does.
// Every other row differs from it somewhere: a number or boolean literal on
// the LEFT re-parses the property's text as JSON, so the string '1' equals 1
// and 'abc' is an error; a parenthesised property or a WITH alias compares
// `->>` text, and against a number is `text = integer`, an error; id() and
// arithmetic cast the property, an error for a non-integer; size() and a
// typed coalesce() re-parse it like a literal on the left; a text call is
// FALSE, not NULL, when it is NULL over a non-string property; a list
// against anything but a plain property is an array compared with a scalar;
// labels()
// vanishes from the WHERE clause, and split() is an array against a
// scalar. Without a plain property on either side, two operands of
// different SQL types (sqlClassOf) are an error or cast one side -- `id(n)
// = 'a'` casts 'a' to bigint, an error, and `id(n) = '5'` matches. Each of
// those declines here.
func (pb *partBuilder) equalityShapeServed(left, right cypher.Expression) bool {
	for _, side := range [2]cypher.Expression{left, right} {
		if parenthesisedPropertyLookup(side) || listTypedCall(side) {
			return false
		}
	}
	if pb.dialect == dialect.V1 && (roundedBesideCoalesceV1(left, right) || roundedBesideCoalesceV1(right, left)) {
		return false
	}
	if _, isList := unwrapParens(left).(*cypher.ListLiteral); isList {
		return listAgainstProperty(left, right)
	}
	if _, isList := unwrapParens(right).(*cypher.ListLiteral); isList {
		return listAgainstProperty(right, left)
	}
	leftProp, rightProp := isPlainPropertyLookup(left), isPlainPropertyLookup(right)
	switch {
	case leftProp && rightProp:
		return true
	case leftProp:
		return propertyEqualityPartner(right, true)
	case rightProp:
		return propertyEqualityPartner(left, false)
	}
	return classesComparable(pb.sqlClassOf(left), pb.sqlClassOf(right))
}

// roundedBesideCoalesceV1 reports whether computed is arithmetic of type
// float8 -- over a property, the only operand dawgs casts to it -- and other a
// coalesce() call. dawgs v1.0 types the call jsonb and compares the two as
//
//	to_jsonb(((p ->> 'a')::float8 + 0.2)::numeric + 0.0) = coalesce(...)::jsonb
//
// where the cast to numeric keeps 15 significant digits: 0.1 + 0.2 becomes 0.3
// and equals a stored 0.3, and a stored 1700000000.123456 no longer equals
// itself. The evaluator compares the float64s.
func roundedBesideCoalesceV1(computed, other cypher.Expression) bool {
	call, ok := unwrapParens(other).(*cypher.FunctionInvocation)
	if !ok || call == nil || !strings.EqualFold(call.Name, cypher.CoalesceFunction) {
		return false
	}
	switch unwrapParens(computed).(type) {
	case *cypher.ArithmeticExpression, *cypher.UnaryAddOrSubtractExpression:
		t, _ := operandTyping(computed)
		return t == sqlNumFloat8
	}
	return false
}

// propertyEqualityPartner reports whether a plain property compared by
// `=`/`<>` with other is served: a bare literal -- a string or a null on
// either side, a number or a boolean only when the property is on the left
// -- or a text concatenation. See equalityShapeServed.
func propertyEqualityPartner(other cypher.Expression, propertyOnLeft bool) bool {
	if textConcatenation(other) {
		// `(p ->> 'p') = 'x' || ...`: evalPropertyTextEquality.
		return true
	}
	lit, ok := other.(*cypher.Literal)
	if !ok || lit == nil {
		return false
	}
	if lit.Null {
		return true
	}
	switch lit.Value.(type) {
	case string:
		return true
	case int64, uint64, float64, bool:
		return propertyOnLeft
	}
	return false
}

// listAgainstProperty reports whether a list literal compared with other
// is served: only against a plain property, and only a bare list that is
// empty -- dawgs' jsonb comparison, `(p -> 'p') = '[]'` -- or of literals
// of one type (literalListCastKind), which it lowers to
// `jsonb_to_text_array(p -> 'p')::<type>[] = array [...]` and
// evalListLiteralEquality reproduces.
func listAgainstProperty(list, other cypher.Expression) bool {
	l, ok := list.(*cypher.ListLiteral)
	if !ok || l == nil || !isPlainPropertyLookup(other) {
		return false
	}
	if len(*l) == 0 {
		return true
	}
	_, typed := literalListCastKind(l)
	return typed
}

// listTypedCall reports whether expr is a call dawgs types as a PostgreSQL
// array: labels() and split().
func listTypedCall(expr cypher.Expression) bool {
	fi, ok := unwrapParens(expr).(*cypher.FunctionInvocation)
	if !ok || fi == nil {
		return false
	}
	switch strings.ToLower(fi.Name) {
	case cypher.NodeLabelsFunction, cypher.StringSplitToArrayFunction:
		return true
	}
	return false
}

// sqlClass is the family of SQL types dawgs gives an operand on its own,
// which decides whether PostgreSQL can compare it with another operand at
// all, and how.
type sqlClass uint8

const (
	// classUnknown is an operand this package does not type statically: a
	// plain property (jsonb, typed by its partner), an untyped coalesce()
	// (the same), and anything else.
	classUnknown sqlClass = iota
	classNull
	classText
	classNumber
	classBool
	classArray
	// classNode and classEdge are a node or edge variable: a composite value
	// in dawgs' SQL (`n0`, `e0`), which PostgreSQL compares with another of
	// its own kind or a null and nothing else -- `n0 <> 5` has no operator
	// (42883), and `n0 <> 'a'` reads 'a' as a composite (0A000).
	classNode
	classEdge
)

// sqlClassOf returns the SQL type family dawgs gives expr on its own:
// text for a string literal, toLower()/toUpper()/type(), a string
// coalesce(), a `+` with a text operand (concatenation) and a parenthesised
// property (`->>` text); number for a numeric literal, id(), size(), a
// datetime() epoch accessor, a numeric coalesce(), other arithmetic and a
// signed operand; boolean for a boolean literal or coalesce() and any
// predicate; an array for a list literal, labels() and split(). A WITH
// alias takes its constant's or aggregate's type (numericScalars,
// constants, a collect alias), and a node or edge variable is its own
// class.
func (pb *partBuilder) sqlClassOf(expr cypher.Expression) sqlClass {
	switch e := expr.(type) {
	case *cypher.Parenthetical:
		if e == nil {
			return classUnknown
		}
		if propertyRead(e) {
			return classText
		}
		return pb.sqlClassOf(e.Expression)
	case *cypher.Literal:
		if e == nil {
			return classUnknown
		}
		if e.Null {
			return classNull
		}
		switch e.Value.(type) {
		case string:
			return classText
		case int64, uint64, float64:
			return classNumber
		case bool:
			return classBool
		}
	case *cypher.ListLiteral:
		return classArray
	case *cypher.PropertyLookup:
		if e != nil && !propertyRead(e) {
			return classNumber
		}
	case *cypher.FunctionInvocation:
		if e == nil {
			return classUnknown
		}
		switch strings.ToLower(e.Name) {
		case cypher.ToLowerFunction, cypher.ToUpperFunction, cypher.EdgeTypeFunction:
			return classText
		case cypher.IdentityFunction, cypher.ListSizeFunction:
			return classNumber
		case cypher.NodeLabelsFunction, cypher.StringSplitToArrayFunction:
			return classArray
		case cypher.CoalesceFunction:
			if _, untyped := untypedCoalesce(e); untyped {
				return classUnknown
			}
			switch kind, ok := coalesceCastKind(e); {
			case !ok:
				return classUnknown
			case kind == coalesceText:
				return classText
			case kind == coalesceBool:
				return classBool
			default:
				return classNumber
			}
		}
	case *cypher.ArithmeticExpression:
		if e == nil {
			return classUnknown
		}
		if classifyAddOperand(e.Left) == addStaticText {
			return classText
		}
		for _, p := range e.Partials {
			if p != nil && p.Operator == cypher.OperatorAdd && classifyAddOperand(p.Right) == addStaticText {
				return classText
			}
		}
		return classNumber
	case *cypher.UnaryAddOrSubtractExpression:
		return classNumber
	case *cypher.Variable:
		if e == nil {
			return classUnknown
		}
		_, isText := pb.constants[e.Symbol].(string)
		switch {
		case pb.numericScalars[e.Symbol]:
			return classNumber
		case isText:
			return classText
		case pb.known[e.Symbol] == symCollectAlias:
			return classArray
		case isNodeSymbol(pb.known, e.Symbol):
			return classNode
		case isEntitySymbol(pb.known, e.Symbol): // not a node: an edge
			return classEdge
		}
	case *cypher.Comparison, *cypher.Negation, *cypher.Conjunction, *cypher.Disjunction,
		*cypher.KindMatcher, *cypher.PatternPredicate:
		return classBool
	}
	return classUnknown
}

// classesComparable reports whether PostgreSQL compares two operands of
// these classes as they are: the same class, or one it cannot tell (a null,
// or an operand this package leaves untyped). Any other pair is an error
// there -- `text = integer`, `bigint ~ unknown` -- or casts one side's
// literal into the other's type, which is not the comparison the evaluator
// makes. A node or edge variable is the exception to the untyped rule: it is
// comparable with its own kind or a null only.
func classesComparable(a, b sqlClass) bool {
	if a == classNull || b == classNull {
		return true
	}
	if a == classNode || a == classEdge || b == classNode || b == classEdge {
		return a == b
	}
	if a == classUnknown || b == classUnknown {
		return true
	}
	return a == b
}

// textOperand reports whether a string predicate (STARTS WITH, ENDS WITH,
// CONTAINS, =~) can take expr as its subject, or toLower(), toUpper() and
// split() as an argument: an operand PostgreSQL has as text -- a plain
// property's `->>`, a text-typed expression, an untyped coalesce() (text on
// its own) -- rather than a number, boolean or array, which `~~`/`~`,
// lower()/upper() and string_to_array() reject (`bigint ~~ unknown`,
// `lower(bigint)`).
func (pb *partBuilder) textOperand(expr cypher.Expression) bool {
	if isPlainPropertyLookup(expr) {
		return true
	}
	if _, untyped := untypedCoalesce(unwrapParens(expr)); untyped {
		return true
	}
	switch pb.sqlClassOf(expr) {
	case classText, classNull:
		return true
	}
	return false
}

// likeNeedleServed reports whether a STARTS WITH/ENDS WITH/CONTAINS needle
// dawgs puts into a LIKE pattern unescaped (eval.go's likeNeedle) makes a
// pattern PostgreSQL accepts: one ending in an unpaired backslash -- `ENDS
// WITH 'a\\'` against toLower() is `like '%a\'` -- is an error there. The
// evaluator matches every other such pattern the way LIKE does. Under
// dialect.V1 no needle is unescaped, so every one is served.
//
// Two other needles have SQL PostgreSQL rejects under dawgs v0.x: an empty
// list has no type, `(array []::anyarray)::text`, and a bare id() is written
// `n0.id`, a name no FROM clause carries once a later clause has read the
// node out of a subquery.
func likeNeedleServed(d dialect.Dialect, op cypher.Operator, subject, needle cypher.Expression) bool {
	if d == dialect.Legacy {
		if emptyListLiteral(needle) {
			return false
		}
		if call, isCall := needle.(*cypher.FunctionInvocation); isCall && strings.EqualFold(call.Name, cypher.IdentityFunction) {
			return false
		}
	}
	if !likeNeedle(d, subject, needle) {
		return true
	}
	sop, known := stringOpFor(op)
	if !known {
		return false
	}
	decoded, err := decodeCypherStringLiteral(needle.(*cypher.Literal).Value.(string))
	if err != nil {
		return false
	}
	_, err = parseLikePattern(likePatternFor(sop, decoded))
	return err == nil
}

// emptyListLiteral reports whether expr, parentheses aside, is `[]`.
func emptyListLiteral(expr cypher.Expression) bool {
	list, ok := unwrapParens(expr).(*cypher.ListLiteral)
	return ok && list != nil && len(*list) == 0
}

// isNonBareScalarLiteral reports whether expr denotes a numeric, boolean, or
// string literal value while NOT itself being -- with zero unwrapping -- a
// bare `*cypher.Literal`. This is exactly the shape whose translation
// diverges from a true bare literal's (checkComparison's own doc has the
// full derivation and the confirmed SQL for every case below, including its
// own string-literal table): a
// `*cypher.UnaryAddOrSubtractExpression` of EITHER sign at any nesting depth
// (`+5`, `-5`, `-(-5)`, ...), a bare `*cypher.Parenthetical` around a
// literal with no sign at all (`(5)`, `('5')`, `((5))`), and genuine
// multi-term arithmetic (or, for strings, concatenation) over literal
// operands, parenthesized or not (`5 + 0`, `(5 + 0)`, `'5'+”`) -- all of
// it, because dawgs' rewriteJSONScalarEqualityOperand only recognizes a
// pgsql node that is directly `pgsql.TypeHinted`, which a bare
// cypher.Literal's translated pgsql.Literal is and none of
// pgsql.Parenthetical/UnaryExpression/BinaryExpression are.
//
// A non-literal core anywhere in the tree (a property lookup, function
// call, parameter, ...) makes this false: that is not the divergent
// literal shape at all, just some other expression checkExpr has already
// separately validated on its own terms (a wrapped property lookup, e.g.,
// is handled by isBarePropertyLookup's own bare-only scope instead).
func isNonBareScalarLiteral(expr cypher.Expression) bool {
	if isBareScalarLiteral(expr) {
		return false
	}
	return isScalarLiteralTree(expr)
}

// isBareScalarLiteral reports whether expr is, with zero unwrapping, a
// non-null `*cypher.Literal` holding an int64/uint64/float64/bool/string
// value -- exactly (and only) the AST shape dawgs' own native-jsonb rewrite
// recognizes (see isNonBareScalarLiteral's doc for the full derivation).
func isBareScalarLiteral(expr cypher.Expression) bool {
	lit, ok := expr.(*cypher.Literal)
	if !ok || lit == nil || lit.Null {
		return false
	}
	switch lit.Value.(type) {
	case int64, uint64, float64, bool, string:
		return true
	default:
		return false
	}
}

// isScalarLiteralTree reports whether expr, after peeling any
// Parentheticals (unwrapParens) and recursing through
// UnaryAddOrSubtractExpression/ArithmeticExpression nodes, is built
// entirely out of scalar (int64/uint64/float64/bool/string) literals -- i.e.
// is "scalar-literal-shaped" for isNonBareScalarLiteral's purposes,
// regardless of whether it is itself bare (that top-level distinction is
// isNonBareScalarLiteral's own job, not this helper's).
func isScalarLiteralTree(expr cypher.Expression) bool {
	switch e := unwrapParens(expr).(type) {
	case *cypher.Literal:
		return isBareScalarLiteral(e)
	case *cypher.UnaryAddOrSubtractExpression:
		return e != nil && isScalarLiteralTree(e.Right)
	case *cypher.ArithmeticExpression:
		if e == nil || !isScalarLiteralTree(e.Left) {
			return false
		}
		for _, partial := range e.Partials {
			if partial == nil || !isScalarLiteralTree(partial.Right) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// checkInOperands validates `left IN right`/`left NOT IN right` (the latter
// via Negation wrapping this same Comparison shape -- checkExpr's Negation
// case just recurses, no special casing needed there).
//
// The one bypass of the generic Variable rule in this whole file: when
// right is a bare reference to a WITH COLLECT(...) alias (symCollectAlias),
// this is the corpus's "COLLECT anti-join" shape (`NOT c IN exclude`) --
// legal *only* here, and only when left is itself a bare, bound node
// variable (the id-set the alias holds is a set of node ids; comparing
// anything else against it -- a property value, an edge, a path -- is not
// the membership test pg's translation produces), and only when
// membershipAllowed is true. membershipAllowed is
// `predicatePosition && singlePartial` at the call site: this IN must be
// the *entire* comparison (no other Partials chained onto it), AND that
// comparison must itself be reachable, in the executor, as a genuine
// boolean-predicate leaf -- i.e. only through Part.Where's own top-level
// conjunct or a chain of pure Parenthetical/Negation/Conjunction/
// Disjunction wrapping it (see checkExpr's
// predicatePosition doc). Both conditions matter, and for the same reason:
// the executor's own interception (pipeline.go's tryMembershipComparison) is
// only ever reached from evalWhereWithMembership's boolean-structural
// recursion, which never looks inside a Comparison's own operands -- so a
// membership comparison nested there is invisible to it regardless of shape.
// Two concrete shapes this rejects, both accepted before this gate existed:
//   - `u = c IN exclude` -- parses as ONE Comparison (`u = <c IN exclude>`),
//     not a flat two-Partial chain (Cypher's grammar binds IN tighter than
//     `=`): the outer `=`'s own operand check runs checkExpr(right, false),
//     so the nested `c IN exclude` Comparison is checked with
//     predicatePosition=false and rejected here, correctly -- eval.go's
//     EvalValue (what the outer `=`'s evalPartialComparison calls on that
//     operand) has no case for a *cypher.Comparison at all.
//   - `c IN exclude = true` -- symmetric nesting the other way (`<c IN
//     exclude> = true`): same rejection, same reason.
//
// Every other IN shape (a literal list, a list-valued property, a
// membership comparison used as a value anywhere, ...) is checked the
// ordinary way, which itself rejects a collect-alias variable appearing in
// the wrong position (e.g. as the *left* operand, or anywhere outside this
// bypass).
func (pb *partBuilder) checkInOperands(left, right cypher.Expression, membershipAllowed bool) bool {
	// An untyped coalesce() (untypedCoalesce, eval.go) takes the type of the
	// other operand, and next to IN that is an array type: dawgs then lowers
	// `coalesce(n.a, n.b) IN [1, 2]` to the constant `false` -- no row
	// matches, and under NOT every row does -- and `1 IN coalesce(n.a,
	// n.b)` to `1 = any(<text>)`, which PostgreSQL rejects. The evaluator
	// compared the coalesced value against each element instead. Serving the
	// constant would pin the engine to an accident of dawgs' typing, so the
	// shape declines.
	if _, untyped := untypedCoalesce(unwrapParens(left)); untyped {
		return false
	}
	if _, untyped := untypedCoalesce(unwrapParens(right)); untyped {
		return false
	}
	// Under dawgs v1.0 every coalesce() is jsonb, which PostgreSQL compares
	// with no list's elements (`jsonb = bigint`). The translator refuses a
	// bare one, but not one in parentheses.
	if fi, ok := unwrapParens(left).(*cypher.FunctionInvocation); ok && fi != nil && pb.dialect == dialect.V1 &&
		strings.EqualFold(fi.Name, cypher.CoalesceFunction) && !emptyListLiteral(right) {
		return false
	}
	// A list element that is itself a list makes dawgs build a nested array,
	// which `= any` flattens: `n.p IN [[1]]` is `(p ->> 'p')::int8 = any
	// (array [array [1]::int8[]]::int8[])`, true for the number 1, where the
	// evaluator compares against the list [1].
	if l, ok := unwrapParens(right).(*cypher.ListLiteral); ok && l != nil {
		for _, el := range *l {
			if _, nested := unwrapParens(el).(*cypher.ListLiteral); nested {
				return false
			}
		}
		// Any other element that is not a literal: dawgs types the array
		// from its literal elements and casts the rest -- `n.v IN [1, 1 +
		// 1]` is `::int8 = any(array [1, 1 + 1]::int8[])`, `n.v IN ['5',
		// toLower(n.w)]` a text comparison with a NULL element -- or lowers
		// the whole test to `false` (`n.v IN [size(n.l)]`). The evaluator's
		// In types none of that, so only a list of literals of one type
		// (inListLiteralKind) is served.
		if _, typed := inListLiteralKind(right); len(*l) > 0 && !typed {
			return false
		}
	}
	// The right-hand side must be an array dawgs can take `= any(...)` over:
	// a list literal, a plain property's stored list, labels() or split(),
	// or a collect alias (below). Anything else -- `'a' IN (n.v)`, `1 IN
	// toLower(n.v)` -- is `op ANY/ALL (array) requires array on right side`.
	if !inListOperand(pb, right) {
		return false
	}
	// labels() and split() are text arrays: `1 IN split(n.v, ',')` is
	// `integer = text`. Only a text operand is served against one.
	if listTypedCall(right) && pb.sqlClassOf(left) != classText {
		return false
	}
	// A list literal is an array of its elements' type. A plain property on
	// the left is cast to that type (inCastProperty, eval.go); any other
	// operand keeps its own (sqlClassOf), and PostgreSQL has no operator
	// between a text operand and a numeric array or the reverse: `id(n) IN
	// ['1']` is `bigint = text`, `toLower(n.a) IN [1]`, `(n.a) IN [1]` and
	// `n.a + 'x' IN [1]` are `text = bigint`, all errors, where the evaluator
	// compared renderings; and an array on the left (split()) is compared
	// element-wise against a flattened list.
	if kind, typed := inListLiteralKind(right); typed && !isPlainPropertyLookup(left) {
		switch class := pb.sqlClassOf(left); {
		case class == classBool || class == classArray:
			return false
		case kind == coalesceText && class == classNumber:
			return false
		case kind != coalesceText && class == classText:
			return false
		case class == classNode || class == classEdge:
			// `n IN [1, 2]` is `node = bigint`.
			return false
		}
	}
	if rv, ok := unwrapParens(right).(*cypher.Variable); ok && rv != nil {
		if pb.known[rv.Symbol] == symCollectAlias {
			// dawgs lowers only the bare `x IN alias` to id membership. With
			// either operand parenthesised it is a plain comparison, which
			// PostgreSQL rejects: `x IN (alias)` is a node against a node
			// array (42804), `(x) IN alias` a node against bigint (42883).
			_, bareRight := right.(*cypher.Variable)
			if !membershipAllowed || !bareRight {
				return false
			}
			lv, ok := left.(*cypher.Variable)
			if !ok || lv == nil || !isNodeSymbol(pb.known, lv.Symbol) {
				return false
			}
			pb.touched[lv.Symbol] = true
			pb.touched[rv.Symbol] = true
			return true
		}
	}
	if inListIsJSONValue(right) {
		// `<x> IN <stored list>`: dawgs types the comparison by the LEFT
		// operand (`<x> = any(jsonb_to_text_array(...)::<type of x>[])`), and
		// fails to translate at all when that type is not a string or number
		// -- a property, a boolean, null. evalIn reproduces the literal cases
		// only; see inTextElements.
		lit, isLit := asLiteral(left)
		if !isLit || lit == nil || lit.Null {
			return false
		}
		switch lit.Value.(type) {
		case string, int64, uint64, float64:
		default:
			return false
		}
	}
	return pb.checkExpr(left, false) && pb.checkExpr(right, false)
}

// inListOperand reports whether expr is an IN right-hand side dawgs lowers
// to an array: a list literal, a plain property (its stored list), labels()
// or split(), or a WITH collect alias.
func inListOperand(pb *partBuilder, expr cypher.Expression) bool {
	if isPlainPropertyLookup(expr) || listTypedCall(expr) {
		return true
	}
	switch e := unwrapParens(expr).(type) {
	case *cypher.ListLiteral:
		return e != nil
	case *cypher.Variable:
		return e != nil && pb.known[e.Symbol] == symCollectAlias
	}
	return false
}

// checkRegexOperands validates `left =~ right`: left is checked the
// ordinary way, but right (the pattern) must be a compile-time string
// literal -- not merely a present-string-valued expression the way
// eval.go's own literalStringValue would accept for STARTS/ENDS/CONTAINS --
// because the controller's plan-time-compilation amendment requires
// regexp.Compile to run here, once, or the whole query rejects. A
// successfully compiled pattern is cached in pb.regexes (shared across the
// whole Query) keyed by its decoded text, so an identical pattern appearing
// more than once in the query compiles exactly once.
func (pb *partBuilder) checkRegexOperands(left, right cypher.Expression) bool {
	if !pb.checkExpr(left, false) {
		return false
	}
	// `~` needs a text subject: `(n.v + 1) =~ 'a'` is `bigint ~ unknown`
	// and `split(...) =~ 'a'` is `text[] ~ unknown`, both errors.
	if !pb.textOperand(left) {
		return false
	}
	lit, ok := asLiteral(right)
	if !ok || lit == nil || lit.Null {
		return false
	}
	raw, ok := lit.Value.(string)
	if !ok {
		return false
	}
	decoded, err := decodeCypherStringLiteral(raw)
	if err != nil {
		return false
	}
	if !PgRegexCompatible(decoded) {
		return false
	}
	if _, exists := pb.regexes[decoded]; exists {
		return true
	}
	re, err := regexp.Compile(goRegexFor(decoded))
	if err != nil {
		return false
	}
	pb.regexes[decoded] = re
	return true
}

// checkKindMatcher validates `sym:Kind[:Kind2...]` (WHERE-position or any
// other expression position a KindMatcher may appear): sym must be a known
// node or edge variable (eval.go's evalKindMatcher checks Row.Node then
// Row.Edge), and every kind name must resolve against the snapshot.
func (pb *partBuilder) checkKindMatcher(km *cypher.KindMatcher) bool {
	if km == nil {
		return false
	}
	v, ok := unwrapParens(km.Reference).(*cypher.Variable)
	if !ok || v == nil {
		return false
	}
	k, known := pb.known[v.Symbol]
	if !known || (k != symNode && k != symEdge) {
		return false
	}
	for _, kind := range km.Kinds {
		if _, ok := pb.snap.Kinds().ID(kind.String()); !ok {
			return false
		}
	}
	pb.touched[v.Symbol] = true
	return true
}

// checkPatternPredicate validates a WHERE-clause bare relationship pattern
// used as a boolean predicate (`WHERE (n)-[:K]->(m)`, or negated via
// `WHERE NOT (n)-[:K]->(m)` -- checkExpr's *cypher.Negation case already
// recurses here unchanged, and eval.go's evalNegation composes with
// whatever Tri this returns the ordinary way, so NOT needs no special
// handling of its own).
//
// This package accepts only a narrow slice of what pg's own translation can
// actually do for a pattern predicate (verified against dawgs@v0.8.0's
// cypher/models/pgsql/translate/predicate.go): a SINGLE, FIXED-LENGTH
// relationship step between two node patterns that are BARE REFERENCES to
// already-pattern-bound node variables. The grammar for a pattern predicate
// is exactly one oC_RelationshipsPattern -- oC_NodePattern
// (oC_PatternElementChain)+ -- which can itself be a multi-hop chain
// (`(a)-[:X]->(b)-[:Y]->(c)`, 5 PatternElements: Node, Rel, Node, Rel,
// Node); PatternPredicateVisitor (frontend/pattern.go) flattens the whole
// chain into one PatternElements slice regardless of hop count, so any
// chain longer than one hop produces more than 3 elements and rejects here
// via len(PatternElements) == 3.
//
// This is NOT a mirror of some pg limitation, and an earlier version of
// this comment overstated one: pg's own buildPatternPredicates (predicate.go)
// has a general path -- distinct from its "optimized" single-hop existence
// fast path (buildOptimizedRelationshipExistPredicate) -- that lowers a
// multi-hop pattern predicate into a correlated CTE chain, one CTE per
// TraversalStep, each built the same way an ordinary MATCH step would be
// (buildTraversalPatternRootWithOuterCorrelation for the row-correlated
// root step, then buildTraversalPatternStep per subsequent hop), wrapped in
// `EXISTS(SELECT ... FROM <last CTE> WHERE COUNT(*) > 0)`. The "expected
// exactly one pattern part" error translatePatternPredicate raises guards a
// different case entirely (more than one comma-separated PatternPart inside
// one predicate, a shape this grammar cannot even produce), not hop count --
// a multi-hop chain is still exactly one PatternPart, just with more than
// one TraversalStep, which that general path's own per-step loop handles
// directly. So pg genuinely CAN answer a multi-hop pattern predicate; this
// package declining one is a deliberate scope cut (evalPatternPredicate is
// only ever a pure two-endpoint adjacency probe, hasAdjacentEdge, with
// nothing resembling that general path's row-correlated multi-step
// machinery), not something forced by pg's own capabilities.
//
// Also rejected, all deliberately conservative narrowings this package's
// required corpus never needs (REJECTED delegates to PostgreSQL, which is
// always safe -- this package's established convention):
//   - Range != nil (`(n)-[:K*1..]->(m)` inside a pattern predicate): this
//     one IS a genuine pg limitation -- buildPatternPredicates' per-step
//     loop explicitly rejects it outright ("expansion in pattern predicate
//     not supported"), so this package must too rather than silently plan
//     a shape pg itself cannot translate.
//   - A named relationship variable (`(n)-[r:K]->(m)`): existence-only
//     evaluation (evalPatternPredicate) never binds anything from inside a
//     pattern predicate, matching pg's own semantics (a pattern predicate
//     only ever contributes a boolean, never a projectable value) -- a
//     named variable here would be dead syntax at best, so this package
//     declines rather than silently drop a binding a caller might expect.
//   - rel.Properties (an inline map on the relationship): mirrors
//     buildStep's own identical rejection for an ordinary MATCH step (this
//     package's snapshot has no edge property store to check one against).
//   - Either node pattern carrying its own Kinds/Properties, or a fresh
//     (not-already-known) or anonymous node variable: this package's
//     required corpus always writes both endpoints as bare references to
//     variables the outer MATCH already bound (e.g. `WHERE
//     (n)-[:K]-(m)` after `MATCH (n:Domain)...(m:Domain)`); pg's own
//     general path resolves a fresh/anonymous node exactly the way it
//     resolves one in an ordinary MATCH (a genuine existential subquery
//     over a new variable, not merely a semi-join against an existing
//     binding), so -- like the multi-hop case above -- this is this
//     package's own scope cut, not a pg mirror: evalPatternPredicate
//     implements nothing to resolve a fresh node's own constraints inside
//     its pure two-endpoint adjacency check, so that broader shape stays
//     planner-rejected rather than mis-served.
//   - A predicate in a Part with more than one reading clause -- several
//     MATCH clauses or an OPTIONAL MATCH, in any of their WHEREs, the first
//     clause's included (partBuilder.multiClause): again a genuine pg
//     failure, not a scope cut -- dawgs places the subquery inside the CTE
//     the last clause is still defining, and PostgreSQL rejects the query
//     (42P01) before reading a row.
func (pb *partBuilder) checkPatternPredicate(pp *cypher.PatternPredicate) bool {
	if pp == nil || len(pp.PatternElements) != 3 {
		return false
	}
	// Only in a Part of a single MATCH clause: see partBuilder.multiClause.
	if pb.multiClause {
		return false
	}

	rel, isRel := pp.PatternElements[1].Element.(*cypher.RelationshipPattern)
	if !isRel || rel == nil || rel.Range != nil || rel.Variable != nil || rel.Properties != nil {
		return false
	}

	// Each endpoint is either a bound variable or an ANONYMOUS node carrying
	// kind labels, and at least one must be bound -- that is the side whose
	// adjacency the evaluator walks. Two anonymous endpoints would be an
	// existential over the whole graph with nothing to anchor it, and a
	// NAMED fresh variable would have to BIND, which a predicate does not do;
	// both stay rejected.
	from, fromBound := pb.checkPatternPredicateEndpoint(pp.PatternElements[0])
	to, toBound := pb.checkPatternPredicateEndpoint(pp.PatternElements[2])
	fromAnon := !fromBound && pb.checkPatternPredicateAnonEndpoint(pp.PatternElements[0])
	toAnon := !toBound && pb.checkPatternPredicateAnonEndpoint(pp.PatternElements[2])
	fromOK := fromBound || fromAnon
	toOK := toBound || toAnon
	anchored := fromBound || toBound
	if !fromOK || !toOK || !anchored {
		return false
	}

	switch rel.Direction {
	case graph.DirectionOutbound, graph.DirectionInbound, graph.DirectionBoth:
	default:
		return false
	}
	if _, ok := pb.edgeKindIDs(rel.Kinds); !ok {
		return false
	}

	// A two-symbol predicate never pushes into either symbol's own
	// NodeConstraint.Predicates (pushdown, below, only pushes when exactly
	// one symbol is touched) -- it stays a residual Part.Where conjunct,
	// evaluated once the whole row is assembled, exactly like any other
	// cross-symbol WHERE conjunct (e.g. `s.prop = t.prop`). from == to
	// (`(n)-[:K]-(n)`) still marks exactly one symbol touched, which *does*
	// push into that single symbol's own Predicates -- also correct,
	// since resolveEndpointSet's per-candidate EvalPredicate call handles a
	// self-referencing predicate the same way any other single-symbol one
	// works.
	// Only a bound endpoint marks a symbol touched; an anonymous one names
	// no symbol at all. A predicate that touches exactly one symbol pushes
	// into that symbol's own Predicates, which is what makes the anonymous
	// shape cheap: `WHERE NOT (u)-[:MemberOf]->(:Group)` is tested per
	// candidate during the anchor scan rather than after a full row is
	// assembled.
	if fromBound {
		pb.touched[from] = true
	}
	if toBound {
		pb.touched[to] = true
	}
	return true
}

// edgeKindIDs resolves the kinds a relationship pattern names
// (resolveEdgeKinds). A name the View's kind table does not hold declines
// under dialect.Legacy, where dawgs v0.x fails the whole query over it. Under
// dialect.V1 it is noted in Query.UnregisteredEdgeKinds instead: dawgs v1.0
// leaves such a kind out of the pattern's list (MapMatchKinds).
//
// That holds for a pattern's own kinds alone. dawgs v1.0 answers an unknown
// name elsewhere in its own way -- a node label is false, a comparison with
// type(r) stays a comparison of text -- so every other checker still declines
// one.
func (pb *partBuilder) edgeKindIDs(kinds graph.Kinds) ([]snapshot.KindID, bool) {
	ids, unregistered := resolveEdgeKinds(pb.snap, kinds)
	if len(unregistered) == 0 {
		return ids, true
	}
	if pb.dialect != dialect.V1 || pb.unregistered == nil {
		return nil, false
	}
	for _, name := range unregistered {
		if !slices.Contains(*pb.unregistered, name) {
			*pb.unregistered = append(*pb.unregistered, name)
		}
	}
	return ids, true
}

// checkPatternPredicateAnonEndpoint validates one endpoint as a fully
// ANONYMOUS node pattern -- no variable, no inline properties -- optionally
// carrying kind labels, every one of which must resolve against this
// snapshot. This is the `(:Group)` of `WHERE NOT (u)-[:MemberOf]->(:Group)`:
// it binds nothing, so the predicate stays the pure existence check
// evalPatternPredicate implements and pg lowers to.
func (pb *partBuilder) checkPatternPredicateAnonEndpoint(el *cypher.PatternElement) bool {
	if el == nil {
		return false
	}
	np, isNode := el.Element.(*cypher.NodePattern)
	if !isNode || np == nil || np.Variable != nil || np.Properties != nil {
		return false
	}
	for _, k := range np.Kinds {
		if _, ok := pb.snap.Kinds().ID(k.String()); !ok {
			// An unknown label cannot match anything, which the evaluator
			// represents faithfully; but declining keeps plan-time kind
			// resolution uniform with every other checker here.
			return false
		}
	}
	return true
}

// checkPatternPredicateEndpoint validates one PatternPredicate.PatternElements
// entry as a bare reference to an already-pattern-bound node variable (see
// checkPatternPredicate's own doc for why: no fresh/anonymous nodes, no
// re-stated Kinds/Properties), returning its symbol.
func (pb *partBuilder) checkPatternPredicateEndpoint(el *cypher.PatternElement) (sym string, ok bool) {
	if el == nil {
		return "", false
	}
	np, isNode := el.Element.(*cypher.NodePattern)
	if !isNode || np == nil || np.Variable == nil || len(np.Kinds) > 0 || np.Properties != nil {
		return "", false
	}
	k, known := pb.known[np.Variable.Symbol]
	if !known || k != symNode {
		return "", false
	}
	return np.Variable.Symbol, true
}

// checkPropertyLookup validates `atom.prop`: atom must be either a node
// variable (edge property access is rejected outright -- the snapshot has
// no edge property store) or a zero-argument `datetime()` call whose
// property is exactly epochseconds/epochmillis (the only two temporal
// components the gate/evaluator support; any other datetime() component,
// or *any* argument to datetime() at all -- which eval.go's
// evalPropertyLookup does not itself validate, silently ignoring an
// argument if one were present -- rejects here defensively rather than risk
// a silently-wrong answer).
func (pb *partBuilder) checkPropertyLookup(pl *cypher.PropertyLookup) bool {
	if pl == nil {
		return false
	}
	atom := unwrapParens(pl.Atom)

	if fi, isFunc := atom.(*cypher.FunctionInvocation); isFunc && fi != nil && strings.ToLower(fi.Name) == cypher.DateTimeFunction {
		if len(fi.Arguments) != 0 {
			return false
		}
		switch strings.ToLower(pl.Symbol) {
		case cypher.ITTCEpochSeconds, cypher.ITTCEpochMilliseconds:
			return true
		default:
			return false
		}
	}

	v, ok := atom.(*cypher.Variable)
	if !ok || v == nil {
		return false
	}
	k, known := pb.known[v.Symbol]
	if !known || k != symNode {
		return false
	}
	// A number stored in a spelling its float64 does not reproduce --
	// 9007199254740993, which the float64 merges with 9007199254740992, or
	// 1.0, whose text PostgreSQL's `->>` and casts read as '1.0' -- makes
	// every comparison, grouping, rendering and cast of the property a guess.
	if !pb.snap.NumbersCanonical(pl.Symbol) {
		return false
	}
	pb.touched[v.Symbol] = true
	return true
}

// checkFunction validates a FunctionInvocation against exactly the function
// set eval.go's evalFunction dispatches on: id, labels, type, toLower,
// toUpper, coalesce, size, split. Anything else -- notably count/collect
// (legal *only* inside a WITH aggregate item, never as a general
// expression -- see planWith/classifyAggregate) and sum/avg/min/max/
// startNode/endNode/nodes/relationships/keys/properties/exists/length/
// toString/toInteger (none of which eval.go implements at all, regardless of
// what the design doc's serving-matrix table names as an eventual goal) --
// is an unknown function here and rejects.
func (pb *partBuilder) checkFunction(fi *cypher.FunctionInvocation) bool {
	if fi == nil {
		return false
	}
	switch strings.ToLower(fi.Name) {
	case cypher.IdentityFunction:
		v, ok := singleVariableArg(fi)
		if !ok {
			return false
		}
		k, known := pb.known[v.Symbol]
		if !known || (k != symNode && k != symEdge) {
			return false
		}
		pb.touched[v.Symbol] = true
		return true

	case cypher.NodeLabelsFunction:
		v, ok := singleVariableArg(fi)
		if !ok {
			return false
		}
		if !isNodeSymbol(pb.known, v.Symbol) {
			return false
		}
		pb.touched[v.Symbol] = true
		return true

	case cypher.EdgeTypeFunction:
		v, ok := singleVariableArg(fi)
		if !ok {
			return false
		}
		if pb.known[v.Symbol] != symEdge {
			return false
		}
		pb.touched[v.Symbol] = true
		return true

	case cypher.ToLowerFunction, cypher.ToUpperFunction:
		// dawgs calls lower()/upper(), which PostgreSQL has for text only:
		// over a number, boolean, node or array (`toLower(1)`,
		// `toLower(id(n))`, `toLower(n)`, a count alias) it fails the
		// statement while analysing it (42883), whatever the data -- where
		// the evaluator, erroring only when a row reached it, answered no
		// rows when none did.
		return len(fi.Arguments) == 1 && pb.textOperand(fi.Arguments[0]) && pb.checkExpr(fi.Arguments[0], false)

	case cypher.CoalesceFunction:
		// Only the shapes evalCoalesce reproduces dawgs' casts for.
		kind, ok := coalesceCastKind(fi)
		if !ok {
			return false
		}
		// dawgs v0.x casts a plain property to the call's type and leaves one
		// in parentheses text, `coalesce((p ->> 'v'), 2)`, which PostgreSQL
		// refuses whatever the data (42804).
		if pb.dialect == dialect.Legacy && kind != coalesceText && slices.ContainsFunc(fi.Arguments, propertyInParens) {
			return false
		}
		return pb.checkExprList(fi.Arguments, false)

	case cypher.ListSizeFunction:
		// size() serves list-property arguments only (a bare list variable,
		// or a string, would need character-length semantics this
		// evaluator does not reproduce -- see eval.go's evalSizeFunction
		// doc); requiring a literal PropertyLookup argument here is what
		// rejects size() on anything but a property lookup.
		if len(fi.Arguments) != 1 {
			return false
		}
		// v0.x leaves a property in parentheses text here too, and
		// PostgreSQL has no jsonb_array_length(text) (42883).
		if pb.dialect == dialect.Legacy && propertyInParens(fi.Arguments[0]) {
			return false
		}
		pl, ok := unwrapParens(fi.Arguments[0]).(*cypher.PropertyLookup)
		if !ok || pl == nil {
			return false
		}
		return pb.checkExpr(pl, false)

	case cypher.StringSplitToArrayFunction:
		// string_to_array(text, text): either argument of another type is
		// the same analysis-time 42883 as toLower()'s (`split(n, ',')`,
		// `split(n.x, 1)`).
		return len(fi.Arguments) == 2 &&
			pb.textOperand(fi.Arguments[0]) && pb.textOperand(fi.Arguments[1]) &&
			pb.checkExpr(fi.Arguments[0], false) && pb.checkExpr(fi.Arguments[1], false)

	default:
		return false
	}
}

// checkArithmetic validates +, -, *, /, % over a chained
// ArithmeticExpression (mirrors eval.go's evalArithmetic folding, including
// its curKind fold -- see below). `^` (OperatorPowerOf) is a real dawgs
// operator constant but eval.go's applyArithmetic has no case for it, so it
// is deliberately excluded here too -- accepting it in Plan would guarantee
// a runtime ErrUnsupported bail on the very first row, wasting the whole
// materialization pass before falling back to delegation anyway.
//
// A step that is not a concatenation needs operands PostgreSQL has numeric
// operators for (numericOperand), a WITH alias left of a function call has to
// survive the cast dawgs gives it (aliasCastServed), and the steps that read
// no row are computed here (constantStepsServed).
//
// Two additional rejections, both delegating the whole query rather than
// ever risking a per-row wrong (or pg-refused) answer. The first is specific
// to `+`; the second holds for every operator, and only a `+` can meet the
// static text that makes such an operand safe:
//
//  1. Two raw property lookups added together: pg's own translation
//     statically types this as string concatenation, unconditionally,
//     regardless of what they hold at runtime (isConcatenationOperation's
//     "both operands are property lookups" branch -- see applyAdd's doc
//     comment in eval.go for the full pg-parity investigation and the
//     review finding this closes: `n.score + n.score` over numeric scores
//     used to silently serve a numeric 84 where pg returns the
//     concatenated string "4242"). Reproducing pg's choice would mean
//     rendering an arbitrary JSON scalar exactly as pg's own jsonb `->>`
//     operator does, which this package's established "no unpinned
//     rendering reproduction" convention declines to attempt (see
//     applyAdd's doc again) -- and no corpus query needs this shape.
//
//     This can only ever apply to the chain's very first `+` (ae.Left
//     paired with ae.Partials[0].Right): a flat Cypher arithmetic chain
//     folds left-associatively, so for every later `+` the true left
//     operand is whatever the preceding folds already produced -- never,
//     itself, a literal PropertyLookup AST node -- exactly mirroring why
//     pg's own nested pgsql.BinaryExpression tree can only ever see two
//     literal property-lookup operands at that same first position. (The
//     curKind fold below guarantees this structurally -- nextAddKind never
//     produces addPropertyLookup as a folded result -- so the `i == 0`
//     guard is a belt-and-suspenders match of the doc's own reasoning, not
//     load-bearing.)
//
//  2. An addUnresolved operand (a coalesce() call none of whose arguments
//     carry a pg-known type -- classifyCoalesceOperand's doc, eval.go) NOT
//     paired with an addStaticText partner, at ANY position in the chain --
//     unlike rejection 1, this one is NOT limited to the first `+`. A bare
//     property lookup's safety at position i>0 is structural (it can never
//     independently BE a property lookup there -- see above), but an
//     addUnresolved coalesce is a literal FunctionInvocation AST node that
//     can appear as ANY p.Right (or, at i==0, as ae.Left) regardless of
//     position, and its own safety depends only on whether pg statically
//     resolves ITS type -- which never depends on chain position, only on
//     its own arguments. Checking this correctly at i>0 needs the actual
//     folded left-hand kind up to that point (curKind below), not just
//     ae.Left/Partials[0] in isolation, because pg's Text-always-wins rule
//     (isConcatenationOperation checks `lOperandType == Text ||
//     rOperandType == Text` before anything else) means an addUnresolved
//     operand IS safe when paired with a running fold that is itself
//     addStaticText (e.g. `'x' + coalesce(n.a,n.b)` genuinely concatenates
//     in pg) but NOT safe paired with anything else (classifyCoalesceOperand's
//     doc has the derivation: dawgs gives such a call its partner's type --
//     `coalesce(n.a,n.b) + 1` is `coalesce(...)::int8 + 1` -- a cast this
//     evaluator reproduces only for a comparison against a literal, not in
//     arithmetic).
func (pb *partBuilder) checkArithmetic(ae *cypher.ArithmeticExpression) bool {
	if ae == nil || !pb.checkExpr(ae.Left, false) {
		return false
	}
	// dawgs v1.0 computes arithmetic over a coalesce() with
	// cypher_arithmetic, from the runtime values; the evaluator does not
	// reproduce it (coalesceArithmeticV1).
	if pb.dialect == dialect.V1 && coalesceArithmeticV1(ae) {
		return false
	}
	// Each numeric step is computed at the type PostgreSQL resolves it to
	// (eval.go's evalArithmeticTyped), and some of those the evaluator
	// cannot reproduce: `/` outside float8 (integers truncate, numeric is
	// exact decimal -- and dawgs prints `2.0` as the int4 2, so
	// `size(n.l) / 2.0` truncates), `%` at all (float8 has none), and
	// numeric over a fractional literal (`0.1 + 0.2 = 0.3` is exact there).
	// See numericStepServed.
	//
	// A plain property operand is cast to the type dawgs infers for its
	// partner (hintCast) -- `::int` next to size() -- and left text next to
	// a WITH alias, which infers nothing: `n.v * d` is `text * integer`.
	if _, _, ok := foldArithTyping(ae, numericStepServed); !ok {
		return false
	}
	curKind := classifyAddOperand(ae.Left)
	for i, p := range ae.Partials {
		if p == nil {
			return false
		}
		switch p.Operator {
		case cypher.OperatorAdd, cypher.OperatorSubtract, cypher.OperatorMultiply, cypher.OperatorDivide, cypher.OperatorModulo:
		default:
			return false
		}
		if !pb.checkExpr(p.Right, false) {
			return false
		}
		rKind := classifyAddOperand(p.Right)

		// A numeric step types its operands the way evalArithmetic's casts
		// assume, and dawgs does not always: it casts only a PLAIN property
		// operand to its partner's type. A parenthesised one, `(n.v) + 1`,
		// stays `->>` text and meets `text + integer`; two properties side
		// by side, `n.a * n.b`, meet `text * text` -- errors PostgreSQL
		// raises for any data, where the evaluator cast and computed. (`+`
		// of two properties is the concatenation case rejected below.)
		if p.Operator != cypher.OperatorAdd || (curKind != addStaticText && rKind != addStaticText) {
			if curKind == addStaticText || !pb.numericOperand(p.Right) || (i == 0 && !pb.numericOperand(ae.Left)) {
				return false
			}
			if curKind == addUnresolved || rKind == addUnresolved {
				return false
			}
			if parenthesisedPropertyLookup(p.Right) || (i == 0 && parenthesisedPropertyLookup(ae.Left)) {
				return false
			}
			if i == 0 && p.Operator != cypher.OperatorAdd && propertyRead(ae.Left) && propertyRead(p.Right) {
				return false
			}
			if i == 0 && pb.sqlClassOf(ae.Left) == classNull && pb.sqlClassOf(p.Right) == classNull {
				return false // `operator is not unique: unknown * unknown`
			}
		} else if pb.sqlClassOf(p.Right) == classArray || (i == 0 && pb.sqlClassOf(ae.Left) == classArray) {
			// `text || text[]` appends to the array: it is no text.
			return false
		}

		if p.Operator == cypher.OperatorAdd && i == 0 && curKind == addPropertyLookup && rKind == addPropertyLookup {
			return false
		}

		// What stands left of this step's operator, as dawgs nests the chain.
		prefix := &cypher.ArithmeticExpression{Left: ae.Left, Partials: ae.Partials[:i]}
		if !pb.aliasCastServed(prefix, p.Right) {
			return false
		}

		curKind = nextAddKind(p.Operator, curKind, rKind)
	}
	return pb.constantStepsServed(ae)
}

// numericOperand reports whether PostgreSQL has arithmetic operators for
// expr's type: a number, a null, or an operand this package leaves untyped (a
// plain property, which dawgs casts to its partner's type). For text, a
// boolean, a list or an entity it has none -- `text + integer` -- and fails
// the statement while analysing it, where the evaluator errors only once a
// row reaches the step.
func (pb *partBuilder) numericOperand(expr cypher.Expression) bool {
	switch pb.sqlClassOf(expr) {
	case classNumber, classNull, classUnknown:
		return true
	}
	return false
}

// constantStepsServed reports whether the steps of ae that read no row, the
// ones up to its first operand that is not constant, compute. PostgreSQL
// folds them while planning, so an overflow in `90 * 24 * 60 * 60 * 1000`
// fails the statement whatever the data, where the evaluator meets it only
// once a row reaches the expression. A step PostgreSQL computes and the
// evaluator cannot (`1.5 + 1` is an exact numeric) is declined with them: it
// could be served only while no row reached it.
func (pb *partBuilder) constantStepsServed(ae *cypher.ArithmeticExpression) bool {
	n := 0
	for pb.isConstant(ae.Left) && n < len(ae.Partials) && pb.isConstant(ae.Partials[n].Right) {
		n++
	}
	if n == 0 {
		return true
	}
	_, err := pb.constantValue(&cypher.ArithmeticExpression{Left: ae.Left, Partials: ae.Partials[:n]})
	return err == nil
}

// isConstant reports whether expr reads nothing from a row: a literal, a WITH
// constant, or a sign or arithmetic over those.
func (pb *partBuilder) isConstant(expr cypher.Expression) bool {
	return everyOperand(expr, func(operand cypher.Expression) bool {
		switch e := operand.(type) {
		case *cypher.Literal:
			return e != nil
		case *cypher.Variable:
			if e == nil {
				return false
			}
			_, ok := pb.constants[e.Symbol]
			return ok
		}
		return false
	})
}

// everyOperand reports whether leaf holds for expr, or, when expr is a sign
// or arithmetic, for every operand under it, parentheses aside.
func everyOperand(expr cypher.Expression, leaf func(cypher.Expression) bool) bool {
	switch e := unwrapParens(expr).(type) {
	case *cypher.UnaryAddOrSubtractExpression:
		return e != nil && everyOperand(e.Right, leaf)
	case *cypher.ArithmeticExpression:
		if e == nil || !everyOperand(e.Left, leaf) {
			return false
		}
		for _, p := range e.Partials {
			if p == nil || !everyOperand(p.Right, leaf) {
				return false
			}
		}
		return true
	default:
		return leaf(e)
	}
}

// constantValue computes an expression isConstant accepts.
func (pb *partBuilder) constantValue(expr cypher.Expression) (any, error) {
	row := &Row{}
	for alias, v := range pb.constants {
		row.SetScalar(alias, v)
	}
	val, _, err := EvalValue(&Env{Snap: pb.snap, Dialect: pb.dialect}, row, expr)
	return val, err
}

// aliasCastServed reports whether left keeps its value next to a function
// call on its right, in a comparison or an arithmetic step. dawgs infers no
// type for a WITH alias, nor for a sign or arithmetic over aliases alone, and
// casts such an operand to the type of the call: `(i0)::int =
// jsonb_array_length(...)::int`. A cast to an integer rounds a fraction, so
// that 1.5 equals a size() of 2, and fails on a number out of range; only a
// constant that is a whole number in range is served there. The integer calls
// are size(), int4 in dawgs v0.x and int8 in v1.0, and v0.x's integer
// coalesce(), an int8 (v1.0's is jsonb). id() is a column, not a call. A
// COUNT alias on its own is a whole number no size() outgrows.
func (pb *partBuilder) aliasCastServed(left, right cypher.Expression) bool {
	call, isCall := right.(*cypher.FunctionInvocation)
	if !isCall || call == nil || !everyOperand(left, isVariableOperand) {
		return true
	}
	int4 := false
	switch strings.ToLower(call.Name) {
	case cypher.ListSizeFunction:
		int4 = pb.dialect == dialect.Legacy
	case cypher.CoalesceFunction:
		if kind, typed := coalesceCastKind(call); pb.dialect == dialect.V1 || !typed || kind != coalesceInt8 {
			return true
		}
	default:
		return true
	}
	if !pb.isConstant(left) {
		count, isVariable := unwrapBareArithmetic(left).(*cypher.Variable)
		return isVariable && pb.numericScalars[count.Symbol]
	}
	val, err := pb.constantValue(left)
	f, isNumber := val.(float64)
	if err != nil || !isNumber {
		return false
	}
	n, whole := exactInteger(f)
	return whole && (!int4 || n >= minInt4 && n <= maxInt4)
}

// --- WITH ------------------------------------------------------------------

// planWith validates and compiles one WITH clause's Projection against
// inputKnown (the symbol table as of the end of the preceding Part), per
// WithClause's documented four-shape grammar. It returns the compiled
// WithClause and the *replacement* symbol table visible from this point on
// (Cypher's own WITH scoping: only what the WITH projection actually lists
// survives into the next Part -- everything else, however it was bound
// before, becomes unreachable).
func planWith(inputKnown map[string]symKind, w *cypher.With) (WithClause, map[string]symKind, bool) {
	if w == nil || w.Where != nil {
		return WithClause{}, nil, false
	}
	proj := w.Projection
	if proj == nil || proj.All || proj.Order != nil || proj.Skip != nil || proj.Limit != nil || len(proj.Items) == 0 {
		return WithClause{}, nil, false
	}

	wc := WithClause{Distinct: proj.Distinct}
	outputKnown := map[string]symKind{}

	for _, raw := range proj.Items {
		item, ok := raw.(*cypher.ProjectionItem)
		if !ok || item == nil {
			return WithClause{}, nil, false
		}

		if fi, isFunc := unwrapParens(item.Expression).(*cypher.FunctionInvocation); isFunc && fi != nil {
			if item.Alias == nil || item.Alias.Symbol == "" {
				return WithClause{}, nil, false
			}
			agg, ok := classifyAggregate(inputKnown, fi)
			if !ok {
				return WithClause{}, nil, false
			}
			agg.Alias = item.Alias.Symbol
			if _, dup := outputKnown[agg.Alias]; dup {
				return WithClause{}, nil, false
			}
			wc.Aggregates = append(wc.Aggregates, agg)
			if agg.Collect != nil {
				outputKnown[agg.Alias] = symCollectAlias
			} else {
				outputKnown[agg.Alias] = symScalar
			}
			continue
		}

		if lit, isLit := asLiteral(item.Expression); isLit {
			if item.Alias == nil || item.Alias.Symbol == "" {
				return WithClause{}, nil, false
			}
			val, _, err := evalLiteralValue(lit)
			if err != nil {
				return WithClause{}, nil, false
			}
			// A null or boolean constant has no type dawgs and the evaluator
			// agree on. The evaluator carries a null as a present value, so
			// `x <> 'a'` is TRUE where PostgreSQL's NULL column gives NULL;
			// and PostgreSQL types the column by the literal, so a boolean
			// against a property is `text = boolean`, an error.
			switch val.(type) {
			case string, float64:
			default:
				return WithClause{}, nil, false
			}
			if _, dup := outputKnown[item.Alias.Symbol]; dup {
				return WithClause{}, nil, false
			}
			wc.Constants = append(wc.Constants, WithConstant{Alias: item.Alias.Symbol, Value: val})
			outputKnown[item.Alias.Symbol] = symScalar
			continue
		}

		// Plain variable carry-over: bare, unaliased Variable only.
		if item.Alias != nil {
			return WithClause{}, nil, false
		}
		v, isVar := unwrapParens(item.Expression).(*cypher.Variable)
		if !isVar || v == nil {
			return WithClause{}, nil, false
		}
		kind, known := inputKnown[v.Symbol]
		if !known || kind == symPath || kind == symCollectAlias {
			return WithClause{}, nil, false
		}
		if _, dup := outputKnown[v.Symbol]; dup {
			return WithClause{}, nil, false
		}
		wc.GroupKeys = append(wc.GroupKeys, v.Symbol)
		outputKnown[v.Symbol] = kind
	}

	return wc, outputKnown, true
}

// classifyAggregate recognizes fi as a servable WITH aggregate:
// COUNT(sym)/COUNT(DISTINCT sym) or COLLECT(sym) over a variable already
// bound in this Part (`COUNT(*)` -- no argument at all -- and any other
// function name, including sum/avg/min/max, reject). COLLECT specifically
// requires sym to be a *node* variable: the id-set membership semantics
// this matrix serves (design doc amendment b) is defined over node
// identity, not arbitrary scalar collection.
func classifyAggregate(known map[string]symKind, fi *cypher.FunctionInvocation) (WithAggregate, bool) {
	switch strings.ToLower(fi.Name) {
	case cypher.CountFunction:
		// COUNT(*) reaches here as a single *cypher.RangeQuantifier
		// argument holding "*", not as an empty argument list -- the
		// grammar reuses that node for the star. It is the group's own row
		// count; pg names the column `count`, as it does for COUNT(<expr>).
		if isStarArgument(fi) {
			return WithAggregate{Count: &CountAgg{Star: true}}, true
		}
		if len(fi.Arguments) != 1 {
			return WithAggregate{}, false
		}
		v, ok := unwrapParens(fi.Arguments[0]).(*cypher.Variable)
		if !ok || v == nil {
			return WithAggregate{}, false
		}
		k, isKnown := known[v.Symbol]
		if !isKnown || k == symCollectAlias || k == symPath {
			return WithAggregate{}, false
		}
		return WithAggregate{Count: &CountAgg{Distinct: fi.Distinct, Sym: v.Symbol}}, true

	case cypher.CollectFunction:
		if fi.Distinct || len(fi.Arguments) != 1 {
			return WithAggregate{}, false
		}
		v, ok := unwrapParens(fi.Arguments[0]).(*cypher.Variable)
		if !ok || v == nil {
			return WithAggregate{}, false
		}
		if !isNodeSymbol(known, v.Symbol) {
			return WithAggregate{}, false
		}
		return WithAggregate{Collect: &CollectMembershipAgg{Sym: v.Symbol}}, true

	default:
		return WithAggregate{}, false
	}
}

// aggregateAliasPrefix names the synthetic symbols desugarReturnAggregates
// introduces. "$" can never begin a real Cypher identifier (the same
// reasoning symbolFor and pathStepArcKey rely on), so these can never
// collide with a user's own variable.
const aggregateAliasPrefix = "$ret"

// pgPlaceholderColumn is the column name PostgreSQL gives a projection it
// was handed with no SQL alias -- an unaliased property lookup, as dawgs
// translates it. Pinned live by TestTryCypherKeysMatchOracle.
const pgPlaceholderColumn = "?column?"

// containsAggregateCall reports whether expr contains a call to an
// aggregate function anywhere inside it. Only a TOP-LEVEL aggregate is
// servable (see desugarReturnAggregates), so a nested one -- `count(n) + 1`
// -- is detected here purely so the whole query can decline rather than be
// silently mis-grouped.
func containsAggregateCall(expr cypher.Expression) bool {
	switch e := unwrapParens(expr).(type) {
	case *cypher.FunctionInvocation:
		if e == nil {
			return false
		}
		if isAggregateName(e.Name) {
			return true
		}
		for _, arg := range e.Arguments {
			if containsAggregateCall(arg) {
				return true
			}
		}
		return false
	case *cypher.ArithmeticExpression:
		if e == nil {
			return false
		}
		if containsAggregateCall(e.Left) {
			return true
		}
		for _, p := range e.Partials {
			if p != nil && containsAggregateCall(p.Right) {
				return true
			}
		}
		return false
	case *cypher.UnaryAddOrSubtractExpression:
		return e != nil && containsAggregateCall(e.Right)
	case *cypher.ListLiteral:
		if e == nil {
			return false
		}
		for _, el := range *e {
			if containsAggregateCall(el) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// isStarArgument recognizes the `(*)` argument list of COUNT(*).
func isStarArgument(fi *cypher.FunctionInvocation) bool {
	if len(fi.Arguments) != 1 {
		return false
	}
	rq, ok := unwrapParens(fi.Arguments[0]).(*cypher.RangeQuantifier)
	return ok && rq != nil && rq.Value == "*"
}

// projectionKeyOf canonicalizes a projectable expression into a comparable
// string, so an ORDER BY item can be matched against the RETURN item that
// computed it (`RETURN u.name, count(u) ORDER BY count(u) DESC`). Only the
// shapes desugarReturnAggregates itself projects are canonicalized; ok is
// false for anything else, which simply means no rewrite is attempted.
func projectionKeyOf(expr cypher.Expression) (string, bool) {
	switch e := unwrapParens(expr).(type) {
	case *cypher.Variable:
		if e == nil || e.Symbol == "" {
			return "", false
		}
		return "v:" + e.Symbol, true
	case *cypher.PropertyLookup:
		if e == nil {
			return "", false
		}
		v, ok := unwrapParens(e.Atom).(*cypher.Variable)
		if !ok || v == nil {
			return "", false
		}
		return "p:" + v.Symbol + "." + e.Symbol, true
	case *cypher.FunctionInvocation:
		if e == nil {
			return "", false
		}
		key := "f:" + strings.ToLower(e.Name)
		if e.Distinct {
			key += ":distinct"
		}
		if isStarArgument(e) {
			return key + "|*", true
		}
		for _, arg := range e.Arguments {
			k, ok := projectionKeyOf(arg)
			if !ok {
				return "", false
			}
			key += "|" + k
		}
		return key, true
	default:
		return "", false
	}
}

func isAggregateName(name string) bool {
	switch strings.ToLower(name) {
	case cypher.CountFunction, cypher.CollectFunction:
		return true
	}
	return false
}

// desugarReturnAggregates rewrites a RETURN clause containing aggregates
// into an implicit grouping plus a RETURN over its results: `RETURN
// u.domain, COUNT(u)` becomes, in effect, `WITH u.domain AS $ret0,
// COUNT(u) AS $ret1 RETURN $ret0, $ret1` -- with each output column keeping
// the name PostgreSQL itself would give it.
//
// Cypher's own rule decides the grouping: every RETURN item that is NOT an
// aggregate is a grouping key, and the aggregates fold over each group.
// Routing this through the SAME WithClause the explicit WITH boundary uses
// means there is one grouping implementation rather than two, and every
// property the WITH path already has -- deterministic first-occurrence
// group order, the "aggregate with no GROUP BY produces exactly one row
// even over zero input rows" rule -- applies here unchanged.
//
// Column naming was taken from a live PostgreSQL oracle rather than
// assumed: an unaliased aggregate is named after its FUNCTION
// (`RETURN count(n)` -> "count", `RETURN sum(1)` -> "sum"), an unaliased
// property lookup is pg's own `?column?` placeholder, and an explicit
// `AS x` is x. planReturn's projectionName/OutputName machinery already
// implements the last two; this function only has to preserve the item's
// original naming inputs while swapping the expression underneath, which
// it does by aliasing every rewritten item explicitly and letting
// ProjectionOutput.OutputName carry pg's name.
//
// Under dialect.V1 the alias carried is the one dawgs v1.0 writes for the
// original item (v1RawColumnName: `count(n)`, `n.name`, or the explicit
// alias), which planReturn then reads as PostgreSQL does.
//
// Returns (ret, nil, nil, true) unchanged when RETURN has no aggregate.
func desugarReturnAggregates(known map[string]symKind, ret *cypher.Return, d dialect.Dialect) (*cypher.Return, *WithClause, map[string]symKind, bool) {
	if ret == nil || ret.Projection == nil || ret.Projection.All {
		return ret, nil, nil, true
	}
	any := false
	for _, raw := range ret.Projection.Items {
		item, ok := raw.(*cypher.ProjectionItem)
		if !ok || item == nil {
			return ret, nil, nil, true // planReturn rejects it on its own terms
		}
		if containsAggregateCall(item.Expression) {
			any = true
		}
	}
	if !any {
		return ret, nil, nil, true
	}

	wc := &WithClause{}
	groupKnown := map[string]symKind{}
	newItems := make([]cypher.Expression, 0, len(ret.Projection.Items))
	aliasByKey := map[string]string{}

	for i, raw := range ret.Projection.Items {
		item := raw.(*cypher.ProjectionItem)
		alias := aggregateAliasPrefix + itoa(i)

		// pg's own column name for this item, computed from the ORIGINAL
		// expression before it is swapped out.
		outName, ok := aggregateOutputName(item)
		if d == dialect.V1 {
			outName, ok = v1RawColumnName(item)
		}
		if !ok {
			return nil, nil, nil, false
		}

		bare := unwrapParens(item.Expression)
		if fi, isCall := bare.(*cypher.FunctionInvocation); isCall && fi != nil && isAggregateName(fi.Name) {
			agg, ok := classifyAggregate(known, fi)
			if !ok {
				return nil, nil, nil, false
			}
			if agg.Count == nil {
				// COLLECT is servable only as WITH's id-set membership
				// aggregate (CollectMembershipAgg's own doc): its value is
				// a set of node ids for a later IN test, NOT the list of
				// node composites PostgreSQL would project. Projecting it
				// would return a different value than pg for the same
				// query, so RETURN-position COLLECT stays delegated.
				return nil, nil, nil, false
			}
			agg.Alias = alias
			wc.Aggregates = append(wc.Aggregates, agg)
		} else if v, isVar := bare.(*cypher.Variable); isVar && v != nil && isEntitySymbol(known, v.Symbol) {
			// A bare node or edge variable is a group key BY IDENTITY and
			// projects as the entity itself -- exactly the carry-over an
			// explicit `WITH u, count(g) AS c` does (planWith). Evaluated as
			// a computed expression instead it becomes the entity's
			// property map: the column came back as a map where pg returns
			// a node, and two distinct nodes with identical properties
			// merged into one group.
			if _, dup := groupKnown[v.Symbol]; dup {
				return nil, nil, nil, false
			}
			wc.GroupKeys = append(wc.GroupKeys, v.Symbol)
			groupKnown[v.Symbol] = known[v.Symbol]
			if key, ok := projectionKeyOf(item.Expression); ok {
				aliasByKey[key] = v.Symbol
			}
			newItems = append(newItems, &cypher.ProjectionItem{
				Expression: &cypher.Variable{Symbol: v.Symbol},
				Alias:      &cypher.Variable{Symbol: outName},
			})
			continue
		} else {
			if !propertyRead(bare) {
				// A computed group key is served only as a bare property
				// read, the shape the corpus groups by. Anything else loses
				// the typing and naming planReturn gives it once it is
				// rewritten to a synthetic alias: `id(u)` would come back
				// float64 where pg returns int8, `toLower(u.name)` would be
				// named "tolower" where pg names it "lower", a carried
				// count alias would lose its int8, and
				// `datetime().epochseconds` -- a PropertyLookup too, but of
				// a function -- came back float64 where pg returns numeric.
				// Decline them.
				return nil, nil, nil, false
			}
			if containsAggregateCall(item.Expression) {
				// An aggregate nested inside a larger expression
				// (`count(n) + 1`): grouping it correctly means evaluating
				// the surrounding arithmetic AFTER the fold, which this
				// projection layer does not do. Decline rather than group
				// by an expression containing its own aggregate.
				return nil, nil, nil, false
			}
			wc.Computed = append(wc.Computed, WithComputed{Alias: alias, Expr: item.Expression})
			wc.GroupKeys = append(wc.GroupKeys, alias)
		}
		groupKnown[alias] = symScalar
		if key, ok := projectionKeyOf(item.Expression); ok {
			aliasByKey[key] = alias
		}

		newItems = append(newItems, &cypher.ProjectionItem{
			Expression: &cypher.Variable{Symbol: alias},
			Alias:      &cypher.Variable{Symbol: outName},
		})
	}

	// ORDER BY may name one of the RETURN expressions rather than an alias
	// -- `RETURN u.name, count(u) ORDER BY count(u) DESC` is the corpus's
	// own shape. Since the expression has just been replaced by a synthetic
	// alias, the sort key has to follow it; planOrder only ever accepts a
	// bare variable, and after this rewrite that is exactly what it sees.
	order := ret.Projection.Order
	if order != nil && len(aliasByKey) > 0 {
		items := make([]*cypher.SortItem, 0, len(order.Items))
		for _, si := range order.Items {
			if si == nil {
				return nil, nil, nil, false
			}
			ns := &cypher.SortItem{Ascending: si.Ascending, Expression: si.Expression}
			if key, ok := projectionKeyOf(si.Expression); ok {
				if alias, found := aliasByKey[key]; found {
					ns.Expression = &cypher.Variable{Symbol: alias}
				}
			}
			items = append(items, ns)
		}
		order = &cypher.Order{Items: items}
	}

	rewritten := &cypher.Return{Projection: &cypher.Projection{
		Distinct: ret.Projection.Distinct,
		Items:    newItems,
		Order:    order,
		Skip:     ret.Projection.Skip,
		Limit:    ret.Projection.Limit,
	}}
	return rewritten, wc, groupKnown, true
}

// isNodeSymbol reports whether sym is DECLARED as a node variable. A bare
// `known[sym] == symNode` is also true for an undeclared symbol, because
// symNode is symKind's zero value.
func isNodeSymbol(known map[string]symKind, sym string) bool {
	kind, ok := known[sym]
	return ok && kind == symNode
}

// isEntitySymbol reports whether sym is DECLARED as a node or edge variable, or
// as a range's list of edges. The presence check matters: symNode is symKind's
// zero value, so a bare known[sym] == symNode is also true for a symbol that
// was never declared.
func isEntitySymbol(known map[string]symKind, sym string) bool {
	kind, ok := known[sym]
	return ok && (kind == symNode || kind == symEdge || kind == symEdgeList)
}

// aggregateOutputName returns the column name PostgreSQL gives one RETURN
// item, verified against a live pg oracle: an explicit alias wins; an
// unaliased aggregate call is named after the function; an unaliased
// property lookup is pg's `?column?` placeholder; an unaliased bare
// variable is the variable. Anything else this layer does not name is
// refused rather than guessed at.
func aggregateOutputName(item *cypher.ProjectionItem) (string, bool) {
	if item.Alias != nil && item.Alias.Symbol != "" {
		return item.Alias.Symbol, true
	}
	switch e := unwrapParens(item.Expression).(type) {
	case *cypher.FunctionInvocation:
		if e == nil {
			return "", false
		}
		return strings.ToLower(e.Name), true
	case *cypher.Variable:
		if e == nil || e.Symbol == "" {
			return "", false
		}
		return e.Symbol, true
	case *cypher.PropertyLookup:
		return pgPlaceholderColumn, true
	default:
		return "", false
	}
}

// --- RETURN ------------------------------------------------------------

// planReturn validates and compiles the query's final RETURN clause against
// known (the symbol table visible at this point), countAliases (COUNT
// aggregate alias names from the immediately preceding Part's WithClause,
// for the ORDER BY exception), and numericScalars (that same WithClause's
// numeric WithConstant/COUNT aliases, per numericScalarSet -- ORDER BY's own
// isStaticallyNumericScalar admission needs this exactly like
// relationalComparisonSafe's WHERE-side check does, for a RETURN item
// referencing a carried numeric alias, however deeply nested inside
// arithmetic); both empty when there was no preceding WITH. d decides how
// each column is named (ProjectionOutput.OutputName, OutputNameV1); under
// dialect.V1 an unaliased item is servable whatever its shape, since dawgs
// v1.0 names it by its own text.
func planReturn(snap *snapshot.View, known map[string]symKind, countAliases, numericScalars map[string]bool, constants map[string]any, ret *cypher.Return, d dialect.Dialect) (Projection, []OrderKey, int64, int64, bool) {
	if ret == nil || ret.Projection == nil {
		return Projection{}, nil, 0, -1, false
	}
	proj := ret.Projection
	if proj.All || len(proj.Items) == 0 {
		return Projection{}, nil, 0, -1, false
	}

	pb := &partBuilder{snap: snap, known: known, regexes: map[string]*regexp.Regexp{},
		numericScalars: numericScalars, constants: constants, dialect: d}

	var items []ProjectionOutput
	projectedAliases := map[string]bool{}
	// projectedKinds records, for every RETURN alias, whether its own output
	// is node/edge/path-valued (symNode/symEdge/symPath) or a plain scalar
	// (symScalar, standing in here for "everything else this evaluator
	// produces a plain float64/string/bool/nil for" -- a property lookup, a
	// function call, arithmetic, a literal) -- see planOrder's doc for why
	// this distinction matters.
	projectedKinds := map[string]symKind{}
	// projectedNumeric records, for every RETURN alias, whether
	// isStaticallyNumericScalar accepts its own top-level expression --
	// planOrder's second (beyond bare count aliases) admission criterion.
	projectedNumeric := map[string]bool{}
	projectedProperty := map[string]bool{}

	for _, raw := range proj.Items {
		item, ok := raw.(*cypher.ProjectionItem)
		if !ok || item == nil {
			return Projection{}, nil, 0, -1, false
		}

		pb.touched = map[string]bool{}
		itemKind := symScalar
		if pv, isVar := unwrapParens(item.Expression).(*cypher.Variable); isVar && pv != nil && pb.known[pv.Symbol] == symPath {
			// Bare path-variable projection: see Part's doc and symPath's
			// doc for why this is the one deliberate bypass of checkExpr --
			// eval.go's EvalValue cannot materialize a path at all, so a
			// future executor is expected to build this value directly
			// from the Step(s) carrying the matching PathSym instead of
			// ever calling EvalValue for it.
			pb.touched[pv.Symbol] = true
			itemKind = symPath
		} else if isVar && pv != nil && pb.known[pv.Symbol] == symEdgeList {
			// The list itself is a column PostgreSQL can return; checkExpr
			// only refuses it where an edge belongs.
			pb.touched[pv.Symbol] = true
			itemKind = symEdgeList
		} else if !pb.checkExpr(item.Expression, false) || !isValueShape(item.Expression) {
			return Projection{}, nil, 0, -1, false
		} else if isVar && pv != nil {
			// A bare Variable's own projected kind is whatever it was bound
			// to (symNode/symEdge/symScalar) -- checkExpr already confirmed
			// it is known and not symCollectAlias/symPath (the symPath case
			// is handled by the branch above).
			itemKind = pb.known[pv.Symbol]
		}

		if !projectionTypingOK(item.Expression) || !literalProjectionTypingOK(item.Expression, numericScalars, countAliases) {
			return Projection{}, nil, 0, -1, false
		}

		name, ok := projectionName(item)
		var outputNameV1 string
		if d == dialect.V1 {
			raw, named := v1RawColumnName(item)
			if !named {
				return Projection{}, nil, 0, -1, false
			}
			if outputNameV1, named = PGColumnNameV1(raw); !named {
				return Projection{}, nil, 0, -1, false
			}
			if !ok {
				// projectionName names an alias, a variable and a property
				// lookup only; dawgs v1.0 names every item, and the item is
				// known by that name here too.
				name, ok = raw, true
			}
		}
		if !ok || projectedAliases[name] {
			return Projection{}, nil, 0, -1, false
		}
		projectedAliases[name] = true
		projectedKinds[name] = itemKind
		projectedNumeric[name] = isStaticallyNumericScalar(item.Expression, numericScalars)
		// A bare property lookup is eligible for planOrder's runtime-numeric
		// ORDER BY admission -- but only when the snapshot says this
		// property is never string-valued anywhere. PostgreSQL orders
		// strings by a database collation this package cannot know
		// (value.go's Compare refuses them outright), so a column that
		// holds even one string must delegate. Asking the property index
		// makes that a PLAN-time answer: the alternative, discovering it
		// mid-sort, would materialize the whole result before declining.
		if pl, isProp := unwrapParens(item.Expression).(*cypher.PropertyLookup); isProp && pl != nil {
			if propID, known := snap.PropIDByName(pl.Symbol); known {
				if hasString, answered := snap.HasStringValue(propID); answered && !hasString {
					projectedProperty[name] = true
				}
			}
		}

		var outputName string
		if d != dialect.V1 {
			outputName = name
			if item.Alias == nil || item.Alias.Symbol == "" {
				// An unaliased property lookup reaches PostgreSQL with no SQL
				// alias, so pg names the column `?column?` -- see
				// ProjectionOutput.OutputName's doc. A bare variable is the other
				// unaliased shape Plan accepts, and dawgs DOES alias that one to
				// the symbol itself.
				if _, isProp := unwrapParens(item.Expression).(*cypher.PropertyLookup); isProp {
					outputName = pgPlaceholderColumn
				}
			}
			if outputName != pgPlaceholderColumn {
				if outputName, ok = pgColumnName(outputName); !ok {
					return Projection{}, nil, 0, -1, false
				}
			}
		}

		items = append(items, ProjectionOutput{
			Alias:        name,
			Expr:         item.Expression,
			BareCallKind: bareCallKind(item.Expression),
			OutputName:   outputName,
			OutputNameV1: outputNameV1,
		})
	}

	orderKeys, ok := planOrder(proj.Order, projectedKinds, projectedNumeric, projectedProperty, countAliases, proj.Distinct,
		func(expr cypher.Expression) bool {
			// An unprojected ORDER BY key is orderable off the row when the
			// symbol is a node this Part bound and the property is never
			// string-valued anywhere in the snapshot (pg's collation).
			pl, isProp := unwrapParens(expr).(*cypher.PropertyLookup)
			if !isProp || pl == nil {
				return false
			}
			v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
			if !isVar || v == nil || !isNodeSymbol(known, v.Symbol) {
				return false
			}
			propID, interned := snap.PropIDByName(pl.Symbol)
			if !interned {
				return false
			}
			hasString, answered := snap.HasStringValue(propID)
			return answered && !hasString && snap.NumbersCanonical(pl.Symbol)
		})
	if !ok {
		return Projection{}, nil, 0, -1, false
	}
	skip, ok := literalNonNegativeInt(skipExpr(proj.Skip))
	if proj.Skip != nil && !ok {
		return Projection{}, nil, 0, -1, false
	}
	if proj.Skip == nil {
		skip = 0
	}
	limit := int64(-1)
	if proj.Limit != nil {
		var ok bool
		limit, ok = literalNonNegativeInt(proj.Limit.Value)
		if !ok {
			return Projection{}, nil, 0, -1, false
		}
	}

	return Projection{Distinct: proj.Distinct, Items: items}, orderKeys, skip, limit, true
}

// pgColumnName returns the column name PostgreSQL reports for a projection
// dawgs v0.x aliases as `name`. dawgs writes the alias UNQUOTED (`select
// s0.n0 as adminCount`), and pg folds an unquoted identifier to lower case,
// so the caller sees `admincount` -- the engine used to report the Cypher
// spelling. The folding is ASCII-only, as pg's downcase_identifier is for a
// multibyte encoding, and it is followed by the lexer's truncation to 63
// bytes at a character boundary (truncatePGIdentifier), so a 70-character
// alias is reported by its first 63. A backticked alias reaches pg with its
// backticks, which is a syntax error there, so it is refused; so is text
// that is not UTF-8, which pg would refuse in the query itself.
func pgColumnName(name string) (string, bool) {
	if strings.ContainsRune(name, '`') || !utf8.ValidString(name) {
		return "", false
	}
	b := []byte(name)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return truncatePGIdentifier(string(b)), true
}

func skipExpr(s *cypher.Skip) cypher.Expression {
	if s == nil {
		return nil
	}
	return s.Value
}

// literalNonNegativeInt requires expr to be a non-negative integer literal
// (int64 or uint64) -- never a *cypher.Parameter or any other expression --
// used for SKIP/LIMIT ("non-literal SKIP/LIMIT" and "parameters anywhere"
// both reject via this one check).
func literalNonNegativeInt(expr cypher.Expression) (int64, bool) {
	if expr == nil {
		return 0, false
	}
	lit, ok := asLiteral(expr)
	if !ok || lit == nil || lit.Null {
		return 0, false
	}
	switch v := lit.Value.(type) {
	case int64:
		if v < 0 {
			return 0, false
		}
		return v, true
	case uint64:
		return int64(v), true
	default:
		return 0, false
	}
}

// isValueShape reports whether expr's top-level (paren-unwrapped) node is
// one eval.go's EvalValue actually has a case for: Literal, Variable,
// PropertyLookup, ListLiteral, FunctionInvocation, ArithmeticExpression, or
// UnaryAddOrSubtractExpression. checkExpr itself is shared with WHERE-clause
// validation and therefore also accepts boolean-only shapes (Comparison,
// Conjunction, Disjunction, Negation, KindMatcher) --
// exactly the node types EvalValue's own switch has no case for and would
// answer with ErrUnsupported. Accepting one of those as a RETURN/WITH item's
// *own* top-level expression (e.g. `RETURN n.x = 5 AS flag`) would never
// produce a wrong answer (an EvalValue ErrUnsupported bails the whole query
// to delegation before any row is emitted, per the architecture's
// materialize-then-emit design), but it would guarantee a wasted
// materialization pass on every single invocation for a shape Plan could
// have declined for free -- so this narrower check runs in addition to
// checkExpr for a projection item's own top-level expression specifically
// (nested sub-expressions reached through checkExpr's normal recursion are
// unaffected: a WHERE clause legitimately nests Comparisons everywhere).
func isValueShape(expr cypher.Expression) bool {
	switch unwrapParens(expr).(type) {
	case *cypher.Literal, *cypher.Variable, *cypher.PropertyLookup, *cypher.ListLiteral,
		*cypher.FunctionInvocation, *cypher.ArithmeticExpression, *cypher.UnaryAddOrSubtractExpression:
		return true
	default:
		return false
	}
}

// projectionName derives a RETURN item's output column name: an explicit
// alias always wins; absent one, a bare variable projects under its own
// name and a property lookup projects as "var.prop" (Cypher's own default
// column-naming convention for exactly these two shapes). Anything else
// unaliased (a function call, arithmetic, a path variable, ...) requires an
// explicit alias -- a conservative simplification with no effect on any
// required serving shape, and one that only ever narrows what Plan accepts.
func projectionName(item *cypher.ProjectionItem) (string, bool) {
	if item.Alias != nil && item.Alias.Symbol != "" {
		return item.Alias.Symbol, true
	}
	switch e := unwrapParens(item.Expression).(type) {
	case *cypher.Variable:
		if e == nil || e.Symbol == "" {
			return "", false
		}
		return e.Symbol, true
	case *cypher.PropertyLookup:
		if e == nil {
			return "", false
		}
		v, ok := unwrapParens(e.Atom).(*cypher.Variable)
		if !ok || v == nil {
			return "", false
		}
		return v.Symbol + "." + e.Symbol, true
	default:
		return "", false
	}
}

// bareCallKind classifies expr (a RETURN item's whole expression) as one of
// the controller's four projection-typing-amendment calls, or "" if it is
// not (directly) one of them. See ProjectionOutput.BareCallKind.
func bareCallKind(expr cypher.Expression) string {
	e := unwrapParens(expr)
	if fi, ok := e.(*cypher.FunctionInvocation); ok && fi != nil {
		switch strings.ToLower(fi.Name) {
		case cypher.IdentityFunction:
			return "id"
		case cypher.ListSizeFunction:
			return "size"
		}
		return ""
	}
	if pl, ok := e.(*cypher.PropertyLookup); ok && pl != nil {
		if fi, ok := unwrapParens(pl.Atom).(*cypher.FunctionInvocation); ok && fi != nil && strings.ToLower(fi.Name) == cypher.DateTimeFunction {
			switch strings.ToLower(pl.Symbol) {
			case cypher.ITTCEpochSeconds:
				return "epochseconds"
			case cypher.ITTCEpochMilliseconds:
				return "epochmillis"
			}
		}
	}
	return ""
}

// projectionTypingOK implements the controller's projection-typing
// amendment: id()/size() are servable only as the *entire* content of a
// RETURN item (optionally aliased) -- nested inside arithmetic or another
// function call rejects the whole query, since pg keeps integer typing
// there (a nested `id(n) + 1` is still an int8 addition in SQL) that this
// package's uniform float64 evaluator cannot reproduce. The datetime() epoch
// accessors are not servable as a RETURN item at all: pg's column is
// numeric (see the switch below).
//
// Arithmetic in a RETURN item is served only when pg's result is float8.
// pg types arithmetic by its operands -- `n.x + 1` is `(properties ->>
// 'x')::int8 + 1`, an int8 column, and `1 + 2` an int4 one -- where this
// package computes every number as a float64, so an integer-typed column
// would come back with the wrong type, and the int8 cast rejects a fractional
// value pg-side that the float64 sum accepts. With every numeric literal a
// float and every other operand a property (cast to float8 to match), the
// result is float8 throughout. No corpus query projects arithmetic at all.
func projectionTypingOK(expr cypher.Expression) bool {
	switch bareCallKind(expr) {
	case "id", "size":
		return true
	case "epochseconds", "epochmillis":
		// dawgs projects these as `extract(epoch from now())::numeric`
		// (times 1000 for millis): a numeric column carrying the
		// transaction clock's microseconds, which reaches the caller as a
		// pgtype.Numeric. This package would have to mint one with pg's
		// exact digits and scale; it served a truncated int64 instead.
		return false
	}
	if containsFlaggedCallNested(expr) {
		return false
	}
	return !containsArithmetic(expr) || isFloat8Arithmetic(expr)
}

// literalProjectionTypingOK refuses the RETURN items whose pg column type is
// a literal's SQL type rather than anything this package's float64 model
// reproduces: `RETURN 1 AS x` is `select 1 as x`, an int4 column (1.5 is
// numeric), `RETURN [1, 2]` is an int8[] one, and a carried numeric WITH
// constant (`WITH 60 AS d ... RETURN d`) is the same int4 -- all served as
// float64 here. A carried COUNT alias is exempt: the serve layer types it as
// the int8 it is.
func literalProjectionTypingOK(expr cypher.Expression, numericScalars, countAliases map[string]bool) bool {
	switch e := unwrapParens(expr).(type) {
	case *cypher.Literal:
		if e == nil || e.Null {
			return true
		}
		switch e.Value.(type) {
		case string, bool:
			return true
		}
		return false
	case *cypher.ListLiteral:
		return false
	case *cypher.Variable:
		return e == nil || !numericScalars[e.Symbol] || countAliases[e.Symbol]
	}
	return true
}

// containsArithmetic reports whether expr has an arithmetic or unary sign
// operator anywhere in it.
func containsArithmetic(expr cypher.Expression) bool {
	switch e := expr.(type) {
	case *cypher.ArithmeticExpression, *cypher.UnaryAddOrSubtractExpression:
		return true
	case *cypher.Parenthetical:
		return e != nil && containsArithmetic(e.Expression)
	case *cypher.FunctionInvocation:
		if e == nil {
			return false
		}
		for _, a := range e.Arguments {
			if containsArithmetic(a) {
				return true
			}
		}
		return false
	case *cypher.PropertyLookup:
		return e != nil && containsArithmetic(e.Atom)
	case *cypher.ListLiteral:
		if e == nil {
			return false
		}
		for _, el := range *e {
			if containsArithmetic(el) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// isFloat8Arithmetic reports whether expr is arithmetic built only from
// float literals and property reads, with at least one of each -- the shape
// whose pg result type is float8 throughout. The property read is what
// makes it float8: dawgs casts it `::float8` to match the float literal.
// Without one the literals keep PostgreSQL's own type, numeric -- `1.5 *
// 2.0` is a numeric 3.0, not the float64 this package computes -- and a
// datetime() accessor is numeric too. The engine's projectsFloat8
// (serve_cypher.go) relies on this: it types every arithmetic RETURN item as
// a float8 column, which holds only because Plan serves no other arithmetic
// item, so a change here must keep the two in step.
func isFloat8Arithmetic(expr cypher.Expression) bool {
	sawFloat, sawProperty := false, false
	var walk func(cypher.Expression) bool
	walk = func(x cypher.Expression) bool {
		switch e := x.(type) {
		case *cypher.Parenthetical:
			return e != nil && walk(e.Expression)
		case *cypher.UnaryAddOrSubtractExpression:
			return e != nil && walk(e.Right)
		case *cypher.ArithmeticExpression:
			if e == nil || !walk(e.Left) {
				return false
			}
			for _, p := range e.Partials {
				if p == nil || !walk(p.Right) {
					return false
				}
			}
			return true
		case *cypher.Literal:
			if e == nil || e.Null {
				return false
			}
			_, isFloat := e.Value.(float64)
			sawFloat = sawFloat || isFloat
			return isFloat
		case *cypher.PropertyLookup:
			if !propertyRead(e) {
				return false
			}
			sawProperty = true
			return true
		default:
			return false
		}
	}
	return walk(expr) && sawFloat && sawProperty
}

// containsFlaggedCallNested reports whether one of the four flagged calls
// appears anywhere within expr's subtree (expr itself included) -- called
// only once projectionTypingOK has already established expr as a whole is
// *not* itself one of them, so any occurrence found here is by construction
// a nested one.
func containsFlaggedCallNested(expr cypher.Expression) bool {
	switch e := expr.(type) {
	case nil:
		return false
	case *cypher.Parenthetical:
		return e != nil && containsFlaggedCallNested(e.Expression)
	case *cypher.FunctionInvocation:
		if e == nil {
			return false
		}
		if bareCallKind(e) != "" {
			return true
		}
		for _, a := range e.Arguments {
			if containsFlaggedCallNested(a) {
				return true
			}
		}
		return false
	case *cypher.PropertyLookup:
		if e == nil {
			return false
		}
		if bareCallKind(e) != "" {
			return true
		}
		return containsFlaggedCallNested(e.Atom)
	case *cypher.ArithmeticExpression:
		if e == nil {
			return false
		}
		if containsFlaggedCallNested(e.Left) {
			return true
		}
		for _, p := range e.Partials {
			if p != nil && containsFlaggedCallNested(p.Right) {
				return true
			}
		}
		return false
	case *cypher.UnaryAddOrSubtractExpression:
		return e != nil && containsFlaggedCallNested(e.Right)
	case *cypher.ListLiteral:
		if e == nil {
			return false
		}
		for _, el := range *e {
			if containsFlaggedCallNested(el) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// orderPropertyName renders an ORDER BY item that is a bare property
// lookup as the same "sym.prop" handle projectionName gives the identical
// RETURN item, so the two resolve to one another.
func orderPropertyName(expr cypher.Expression) (string, bool) {
	pl, ok := unwrapParens(expr).(*cypher.PropertyLookup)
	if !ok || pl == nil || pl.Symbol == "" {
		return "", false
	}
	v, ok := unwrapParens(pl.Atom).(*cypher.Variable)
	if !ok || v == nil || v.Symbol == "" {
		return "", false
	}
	return v.Symbol + "." + pl.Symbol, true
}

// planOrder validates ORDER BY: every item must be a bare Variable (after
// unwrapping parens) naming either a RETURN-projected alias or -- the
// controller's "bare count alias" exception -- a COUNT aggregate alias from
// the immediately preceding WITH, even when that alias is not re-projected
// in RETURN itself (the corpus's `WITH ... COUNT(c) AS adminCount RETURN u
// ORDER BY adminCount DESC` shape). Anything else (a property lookup, a
// function call, arithmetic, an unrelated symbol) rejects -- "ORDER BY
// expressions other than projected aliases/ids/count".
//
// A projected alias must additionally be provably numeric. This is
// NARROWER than "scalar-valued": eval.go's comparison machinery
// (value.go's Compare, ported line for line from DAWGS' own
// cypher_value_compare plpgsql function) is what this package's ORDER BY
// uses -- but a differential probe against a live PostgreSQL database found
// that dawgs' SQL translation does NOT always route a query's own ORDER BY
// through that same function: a bare property-lookup alias (jsonb-typed,
// no static type pg can prove ahead of execution) instead sorts via
// PostgreSQL's native jsonb btree comparison, whose type-rank order
// (Null < String < Number < Bool < Array < Object, SQL NULL last) does not
// match cypher_value_compare's own ranking. Serving such a query with
// Compare would silently reorder rows relative to pg -- and under a LIMIT,
// reordering changes which rows even survive, not merely their sequence.
// COUNT is exempt because it is always a definite, homogeneously-typed int8
// column, for which native jsonb ordering and Compare's numeric branch
// agree by construction (no cross-type ambiguity is possible). The other
// alias shape this function admits, isStaticallyNumericScalar, extends the
// same reasoning to any RETURN item whose STATIC AST shape guarantees a
// definite number every row regardless of what any underlying property
// holds (id()/size()/datetime() epoch accessors, numeric literals,
// arithmetic over only those) -- never a bare property lookup, which is
// exactly the shape the probe found unsafe. Every other alias shape
// (property lookups, arbitrary function calls, node/edge/path values)
// rejects outright, delegating the whole query to PostgreSQL.
//
// So does a property in parentheses, `ORDER BY (n.v)`: dawgs sorts that by its
// text (`order by ((p ->> 'v'))`), where 10 comes before 9, whether or not
// RETURN projects the property.
func planOrder(order *cypher.Order, projectedKinds map[string]symKind, projectedNumeric, projectedProperty map[string]bool, countAliases map[string]bool, distinct bool, orderableRowProperty func(cypher.Expression) bool) ([]OrderKey, bool) {
	if order == nil {
		return nil, true
	}
	keys := make([]OrderKey, 0, len(order.Items))
	for _, item := range order.Items {
		if item == nil || propertyInParens(item.Expression) {
			return nil, false
		}
		v, ok := unwrapParens(item.Expression).(*cypher.Variable)
		if !ok || v == nil {
			// `ORDER BY n.score` names the same thing `RETURN n.score`
			// projects, and projectionName gives both the identical
			// "n.score" handle -- so resolve the property lookup to that
			// projected alias instead of refusing every non-variable item.
			// Anything that is not a projected alias still refuses.
			name, named := orderPropertyName(item.Expression)
			if !named {
				return nil, false
			}
			if _, isProjected := projectedKinds[name]; !isProjected {
				// Not projected. PostgreSQL still sorts by it -- `RETURN u
				// ORDER BY u.lastlogontimestamp DESC LIMIT 10` is the top-k
				// shape -- so evaluate the property off each row, under the
				// same never-string gate the projected case uses. Under
				// DISTINCT pg rejects an unprojected sort key outright
				// ("for SELECT DISTINCT, ORDER BY expressions must appear in
				// select list"), so that combination keeps declining.
				if distinct || !orderableRowProperty(item.Expression) {
					return nil, false
				}
				keys = append(keys, OrderKey{
					Symbol:         name,
					Descending:     !item.Ascending,
					RuntimeNumeric: true,
					Expr:           item.Expression,
				})
				continue
			}
			v = &cypher.Variable{Symbol: name}
		}
		// The carried-COUNT exception below orders by a value the
		// projection does not output. PostgreSQL allows that for a plain
		// projection, but rejects it outright under DISTINCT -- "for
		// SELECT DISTINCT, ORDER BY expressions must appear in select
		// list" -- so the delegated query errors while this evaluator
		// would happily dedup the projection and then sort the survivors
		// by each row's own carried count, an order PostgreSQL cannot even
		// observe. Under DISTINCT every order key has to be a projected
		// alias.
		if distinct && countAliases[v.Symbol] {
			if _, isProjected := projectedKinds[v.Symbol]; !isProjected {
				return nil, false
			}
		}
		if countAliases[v.Symbol] {
			keys = append(keys, OrderKey{Symbol: v.Symbol, Descending: !item.Ascending})
			continue
		}
		kind, isProjected := projectedKinds[v.Symbol]
		if !isProjected || kind == symNode || kind == symEdge || kind == symEdgeList || kind == symPath {
			return nil, false
		}
		if !projectedNumeric[v.Symbol] {
			// A bare PROPERTY lookup cannot be proven numeric statically --
			// what a property holds is a per-node fact -- but it is the
			// single most common thing anyone sorts by (`ORDER BY
			// n.lastlogontimestamp DESC LIMIT 10`). Admit it as a
			// RUNTIME-checked key: sortRows serves it only if every value
			// it actually sees is a number or a null, and declines the
			// whole query otherwise, so a string column still delegates
			// rather than risk PostgreSQL's collation (value.go's Compare
			// refuses strings outright, ErrCollation).
			if !projectedProperty[v.Symbol] {
				return nil, false
			}
			keys = append(keys, OrderKey{Symbol: v.Symbol, Descending: !item.Ascending, RuntimeNumeric: true})
			continue
		}
		keys = append(keys, OrderKey{Symbol: v.Symbol, Descending: !item.Ascending})
	}
	return keys, true
}

// orderByNameMisresolved reports whether ret's ORDER BY names a column that
// dawgs v0.x resolves differently from planOrder, which sorts by whichever
// RETURN item carries the name. dawgs v0.x's SQL (dumped per shape) resolves
// a bare ORDER BY name the other way round, as the two bullets below
// describe. It applies under dialect.Legacy; dawgs v1.0 resolves names its
// own way, and orderByNamesV1 holds that dialect's rule.
//
//   - A name the MATCH or WITH scope binds -- a node, an edge, or a carried
//     COUNT, COLLECT or constant -- sorts by that binding, whatever a RETURN
//     alias of the same name projects: `MATCH (g) RETURN g.v AS g ORDER BY
//     g` is `order by s0.n0`, the node, and `WITH g, count(u) AS c RETURN
//     g.v AS c ORDER BY c` sorts by the count. (A path variable is not a
//     frame column, so dawgs emits the alias for it, `order by p`, as the
//     engine sorts; it declines anyway, a deliberate over-decline.) The
//     engine sorted by the alias instead -- different rows under LIMIT -- and
//     served shapes PostgreSQL rejects: `RETURN count(u) AS u ORDER BY u`
//     (42803, u is not grouped) and `RETURN DISTINCT g.v AS g ORDER BY g`
//     (42P10, the node is not in the select list). Both readings agree only
//     when the RETURN item of that name is a bare reference to the binding
//     itself, as in the common `WITH g, count(u) AS c RETURN g, c ORDER BY
//     c`.
//   - Any other name is emitted as the output alias, unquoted, which
//     PostgreSQL folds to lower case before looking it up: under `RETURN n.v
//     AS x, id(n) AS X ORDER BY X` both columns are x, and pg raises 42702
//     (ORDER BY "x" is ambiguous). A name that folds to a word PostgreSQL
//     reserves is not a column reference there at all: `RETURN g.v AS select
//     ORDER BY select` is a syntax error (42601), and `ORDER BY user` sorts
//     by current_user, a constant (pgReservedWords).
//   - dawgs rewrites only a bare identifier to the projection: a
//     parenthesised name, `RETURN g.v AS gv ORDER BY (gv)`, is emitted as
//     `order by (i0)`, a column that does not exist (42703).
//
// Either way the query declines. known is the scope the RETURN clause sees
// BEFORE desugarReturnAggregates replaces it with the grouped aliases -- a
// variable an aggregate folds (u in count(u)) is exactly a binding that can
// shadow an alias. A parenthesised or reserved name declines even where it
// names a binding PostgreSQL might resolve -- a deliberate over-decline.
// So does the folded-column rule above: a node, a relationship, or a
// carried COUNT/COLLECT/constant projected by a bare RETURN item is sorted
// by its binding, not by either column, so this over-declines there.
// `WITH g, count(u) AS c RETURN c, g.v AS C ORDER BY c` declines because c
// and C fold to one column name -- yet dawgs emits `order by s0.i0` for it,
// a qualified reference to the grouped count's own frame column rather than
// to either output alias, so the fold never reaches PostgreSQL's ORDER BY
// name resolution at all and the query is answered. (Dumped through
// translate.Translate and run: `with s0(i0, v) as (...) select s0.i0 as c,
// s0.v as C from s0 order by s0.i0` answers, sorted by i0, while the same
// select list under `order by c` is 42702, `ORDER BY "c" is ambiguous`. The
// fold is only load-bearing for a name no binding carries -- the second
// bullet above -- where dawgs does emit the bare alias.)
func orderByNameMisresolved(known map[string]symKind, ret *cypher.Return) bool {
	if ret == nil || ret.Projection == nil || ret.Projection.Order == nil {
		return false
	}
	var items []*cypher.ProjectionItem
	for _, raw := range ret.Projection.Items {
		if item, ok := raw.(*cypher.ProjectionItem); ok && item != nil {
			items = append(items, item)
		}
	}
	for _, sortItem := range ret.Projection.Order.Items {
		if sortItem == nil {
			continue
		}
		v, isVar := unwrapParens(sortItem.Expression).(*cypher.Variable)
		if !isVar || v == nil {
			continue
		}
		if _, parenthesised := sortItem.Expression.(*cypher.Parenthetical); parenthesised {
			return true
		}
		column, ok := pgColumnName(v.Symbol)
		if !ok || pgReservedWords[column] {
			return true
		}
		_, bound := known[v.Symbol]
		sameColumn := 0
		for _, item := range items {
			// The name an ORDER BY resolves against: aggregateOutputName is
			// the one naming both planReturn (alias, else the bare variable)
			// and the aggregate rewrite agree on.
			name, named := aggregateOutputName(item)
			if !named {
				continue
			}
			if bound && name == v.Symbol {
				if self, isSelf := unwrapParens(item.Expression).(*cypher.Variable); !isSelf || self == nil || self.Symbol != v.Symbol {
					return true
				}
			}
			if folded, ok := pgColumnName(name); ok && folded == column {
				sameColumn++
			}
		}
		if sameColumn > 1 {
			return true
		}
	}
	return false
}

// pgReservedWords holds the key words PostgreSQL's grammar does not accept as
// a column reference: the "reserved" and "reserved (can be function or type)"
// categories of its SQL Key Words appendix (pg_get_keywords() catcode R and
// T): PostgreSQL 14's list, plus system_user, reserved since PostgreSQL 16.
// An unquoted `order by <word>` is a syntax error for most of them; the SQL
// value functions among them (user, current_date, true, ...) parse as a
// constant sort key instead. A non-reserved key word (name, value, ...) is
// an ordinary column name there.
var pgReservedWords = map[string]bool{
	"all": true, "analyse": true, "analyze": true, "and": true, "any": true,
	"array": true, "as": true, "asc": true, "asymmetric": true,
	"authorization": true, "binary": true, "both": true, "case": true,
	"cast": true, "check": true, "collate": true, "collation": true,
	"column": true, "concurrently": true, "constraint": true, "create": true,
	"cross": true, "current_catalog": true, "current_date": true,
	"current_role": true, "current_schema": true, "current_time": true,
	"current_timestamp": true, "current_user": true, "default": true,
	"deferrable": true, "desc": true, "distinct": true, "do": true,
	"else": true, "end": true, "except": true, "false": true, "fetch": true,
	"for": true, "foreign": true, "freeze": true, "from": true, "full": true,
	"grant": true, "group": true, "having": true, "ilike": true, "in": true,
	"initially": true, "inner": true, "intersect": true, "into": true,
	"is": true, "isnull": true, "join": true, "lateral": true,
	"leading": true, "left": true, "like": true, "limit": true,
	"localtime": true, "localtimestamp": true, "natural": true, "not": true,
	"notnull": true, "null": true, "offset": true, "on": true, "only": true,
	"or": true, "order": true, "outer": true, "overlaps": true,
	"placing": true, "primary": true, "references": true, "returning": true,
	"right": true, "select": true, "session_user": true, "similar": true,
	"some": true, "symmetric": true, "system_user": true, "table": true,
	"tablesample": true, "then": true, "to": true, "trailing": true,
	"true": true, "union": true, "unique": true, "user": true, "using": true,
	"variadic": true, "verbose": true, "when": true, "where": true,
	"window": true, "with": true,
}

// isStaticallyNumericScalar reports whether expr (a RETURN item's own top-
// level expression, or -- recursively -- any sub-expression reached while
// deciding that) can only ever evaluate to a Cypher number, judged purely by
// its STATIC AST shape -- never by sniffing a runtime value -- mirroring
// the discipline classifyAddOperand already applies to `+` operands. It
// accepts exactly: a bare numeric literal; id(), size(), or
// datetime().epochseconds/.epochmillis (this package's BareCallKind set,
// each of which evalIDFunction/evalListSizeFunction/evalDateTimeComponent
// always produces as a genuine Go float64, never a property-typed value); a
// bare Variable naming an alias numericScalars marks as always-numeric (a
// carried WITH constant/COUNT -- see partBuilder.numericScalars' own doc;
// nil is a valid, always-empty map for a caller with no such aliases to
// offer, e.g. planOrder's Part[0] context); and arithmetic (+, -, *, /, %,
// unary +/-) whose every leaf is itself one of those shapes -- checked at
// EVERY nesting depth, not just the top level, so a carried alias buried
// inside a larger expression (the corpus's own `datetime().epochseconds -
// (inactive_days * 86400)`, inactive_days a `WITH 60 AS inactive_days`
// constant) is recognized correctly, not just a bare top-level reference to
// one. A bare property lookup is NEVER included, no matter how "obviously
// numeric" its name looks (e.g. lastlogontimestamp): PostgreSQL keeps no
// static type for a jsonb property, so a row where it happens to hold a
// string, a bool, or is absent entirely is not something Plan can rule out
// ahead of execution -- see planOrder's own doc for why that distinction is
// exactly the divergence this function exists to avoid.
func isStaticallyNumericScalar(expr cypher.Expression, numericScalars map[string]bool) bool {
	expr = unwrapParens(expr)

	switch bareCallKind(expr) {
	case "id", "size", "epochseconds", "epochmillis":
		return true
	}

	switch e := expr.(type) {
	case *cypher.Literal:
		if e == nil || e.Null {
			return false
		}
		switch e.Value.(type) {
		case int64, uint64, float64:
			return true
		default:
			return false
		}
	case *cypher.Variable:
		return e != nil && numericScalars[e.Symbol]
	case *cypher.ArithmeticExpression:
		if e == nil || !isStaticallyNumericScalar(e.Left, numericScalars) {
			return false
		}
		for _, p := range e.Partials {
			if p == nil || !isStaticallyNumericScalar(p.Right, numericScalars) {
				return false
			}
		}
		return true
	case *cypher.UnaryAddOrSubtractExpression:
		return e != nil && isStaticallyNumericScalar(e.Right, numericScalars)
	default:
		return false
	}
}

// coalesceDefaultOf returns the string COALESCE(sym.prop, <default>) yields
// for a node that does not carry the property, for the operand shape
// coalescePropOpLiteral has already accepted. "" for a default that is not a
// string literal -- a number or boolean default satisfies no string
// predicate, and the empty string is the most permissive stand-in, so
// treating it as the default can only make a caller MORE cautious.
func coalesceDefaultOf(left, right cypher.Expression, sym string) string {
	for _, side := range []cypher.Expression{left, right} {
		fi, isFunc := unwrapParens(side).(*cypher.FunctionInvocation)
		if !isFunc || fi == nil || strings.ToLower(fi.Name) != "coalesce" || len(fi.Arguments) != 2 {
			continue
		}
		pl, isProp := unwrapParens(fi.Arguments[0]).(*cypher.PropertyLookup)
		if !isProp || pl == nil {
			continue
		}
		v, isVar := unwrapParens(pl.Atom).(*cypher.Variable)
		if !isVar || v == nil || v.Symbol != sym {
			continue
		}
		defLit, isLit := asLiteral(fi.Arguments[1])
		if !isLit || defLit == nil || defLit.Null {
			continue
		}
		raw, isStr := defLit.Value.(string)
		if !isStr {
			continue
		}
		if decoded, err := decodeCypherStringLiteral(raw); err == nil {
			return decoded
		}
	}
	return ""
}
