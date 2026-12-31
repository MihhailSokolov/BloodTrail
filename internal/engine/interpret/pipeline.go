// SPDX-License-Identifier: Apache-2.0

// pipeline.go implements the WITH
// pipeline (implicit grouping, COUNT/COLLECT aggregation, the COLLECT
// anti-join id-set membership rewrite), RETURN DISTINCT, ORDER BY, and
// SKIP/LIMIT. It replaces exec.go's early-gate seam (the gate on
// WithClause/Order/Skip/Limit/Distinct) with the real implementation and
// is the last piece Execute needs to serve a full Query.
//
// --- Multi-part flow -------------------------------------------------------
//
// Query.Parts has length 1 (no WITH) or 2 (exactly one WITH boundary --
// Plan never produces more). For the 2-part case: Part[0]'s pattern is
// matched and WHERE-filtered exactly as a single-Part query would be (see
// exec.go's matchPart/filterRows), then Part[0].With transforms that row set
// into the *carried* row set (runWithStage, below) -- this is pg's "the WITH
// clause materializes as a CTE" step. Part[1]'s own pattern (if it has one at
// all -- a trailing `WITH ... RETURN ...` with no further MATCH is legal,
// see runCarriedPart) is then matched *once per carried row*, mirroring pg's
// "cross-join the CTE against the next MATCH" plan shape: each carried row's
// bindings (node/edge identities, WITH-bound scalars, and any COLLECT
// membership id-sets) are merged into every row Part[1]'s own matching
// produces for that carried row, so Part[1]'s WHERE/RETURN can reference
// both its own freshly-matched symbols and whatever Part[0]'s WITH carried
// forward.
//
// One shape is declined rather than guessed at: a WITH GroupKeys symbol
// (necessarily a *node* identity -- see groupKeysOverlapNodes' doc comment)
// reused inside Part[1]'s own node pattern. Re-anchoring a carried node
// identity against a second, independently re-scanned NodeConstraint has no
// support in this executor's row-merge model (mergeRowInto has no "these two
// bindings must be the same node" concept); no required corpus query needs
// this shape, so Execute declines it via errUnsupportedStep before matching
// anything (shapeUnsupported), exactly like
// every other "unverified composition" this package declines elsewhere
// (expand.go's mixed-Step-component decline is the direct precedent).
//
// --- Grouping and aggregation -----------------------------------------------
//
// runWithStage dispatches on len(WithClause.Aggregates): zero means a plain
// per-row pass-through (runWithPassThrough, optionally deduped by DISTINCT);
// non-zero always groups by GroupKeys, regardless of DISTINCT (WithClause's
// own doc comment) -- runWithAggregate. Group keys and DISTINCT-dedup keys
// share one encoding (groupKeyBytes/appendSymbolKey/appendScalarKey): a
// type-tagged, length-prefixed byte encoding of a Row-bound symbol's value
// (node/edge identity by database id, scalar by a ScalarEq-consistent
// encoding of this package's post-JSON value model), designed so that no two
// structurally-different values can ever collide (each component is
// self-delimiting: a fixed tag byte followed by either a fixed-size or
// length-prefixed payload, so concatenating components never introduces
// ambiguity) and so that every ScalarEq-equal pair of values (in particular,
// 1.0 and 1, and byte-identical strings) always produces the identical
// encoding.
//
// WITH DISTINCT combined with aggregation (the corpus's own `WITH DISTINCT
// u, COUNT(c) AS adminCount` shape) is intentionally a no-op beyond ordinary
// grouping: grouping by GroupKeys already collapses the row set to at most
// one row per distinct GroupKeys tuple, and every other field of that output
// row (every Aggregate) is a pure function of the group, so two grouped
// output rows can never be duplicates of each other -- DISTINCT has nothing
// left to remove. runWithAggregate therefore never consults wc.Distinct at
// all.
//
// --- COLLECT membership: the structural rewrite -----------------------------
//
// This closes the "COLLECT-membership execution gap": a
// CollectMembershipAgg's alias is bound to an id-set (idSet, a
// map[uint64]struct{} of database node ids -- NULL ids never enter, though
// this package's own matched rows never produce one, since it implements no
// OPTIONAL MATCH), stored via ordinary Row.SetScalar so no Row/eval.go change
// is needed, but is NEVER handed to the frozen eval.go EvalPredicate/EvalValue
// machinery as a generic value: value.go's In()/eval.go's evalIn operate over
// []any lists via jsonbEqual/text-extraction, and a bound node variable's own
// EvalValue result is its full property map (evalVariableValue), not its id
// -- neither has any way to express "is this node's id a member of that
// id-set". evalWhereWithMembership is this executor's own tree-walking
// predicate evaluator, structurally identical to eval.go's EvalPredicate,
// except that at every Comparison node (and every Negation of one) it first
// checks for the shape `<bound node var> IN <collect alias>` (Plan's
// checkInOperands already guarantees this is the *only* way a collect alias
// can appear in a served query) and answers it directly by database-id
// lookup, before ever falling through to eval.go's generic machinery for
// everything else in the tree. It has to re-implement the boolean-structural
// recursion (Parenthetical/Negation/Conjunction/Disjunction/
// ExclusiveDisjunction) itself, rather than delegating to EvalPredicate and
// somehow "hooking" its recursive calls, because EvalPredicate's own
// recursion always calls itself, with no seam for a caller to intercept a
// nested Comparison -- but every *leaf* case (an ordinary Comparison,
// KindMatcher, or bare-expression truthiness that does not itself reference a
// collect alias) safely delegates to eval.go's own already-frozen unexported
// helpers (evalComparison, evalKindMatcher, evalStringPredicate,
// evalRegexComparison, evalValueTruthiness), since none of those recurse back
// into predicate evaluation themselves -- they only ever call EvalValue for
// their operands, which has no predicate-tree recursion to intercept in the
// first place.

package interpret

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/specterops/dawgs/cypher/models/cypher"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// idSet is the value shape a CollectMembershipAgg's alias is bound to: every
// distinct database node id collected for one WITH group. See this file's
// package doc comment ("COLLECT membership: the structural rewrite") for why
// this is never handed to eval.go's generic EvalValue/EvalPredicate.
type idSet map[uint64]struct{}

// membershipTable maps a bound-in-this-row CollectMembershipAgg alias name to
// its idSet, threaded through evalWhereWithMembership instead of being read
// back out of Row per call.
type membershipTable map[string]idSet

// --- Execute: multi-part flow, DISTINCT, ORDER BY, SKIP/LIMIT ---------------

// runQuery is exec.go's Execute, minus that early gate: it fully materializes
// q against env, applying every Part's own pattern match + WHERE, the WITH
// pipeline between Part[0] and Part[1] (if any), RETURN DISTINCT, ORDER BY,
// and SKIP/LIMIT, in that order -- matching pg's own logical evaluation
// order (WITH's CTE materializes and is cross-joined against the next MATCH,
// then the final projection is deduped, sorted, and paged).
func runQuery(env *Env, q *Query, meter *workMeter) (*ResultSet, error) {
	if len(q.Parts) < 1 || len(q.Parts) > 2 {
		// Impossible given Plan's own planStages (at most one WITH boundary),
		// but declining defensively costs nothing -- see exec.go's Execute
		// doc on "decline rather than guess".
		return nil, errUnsupportedStep
	}

	// target is -1 for a query LIMIT early termination must never touch (see
	// limitTarget's own doc): every branch below that consults it treats -1
	// as "run exactly the pre-LIMIT-early-termination code", so an
	// ineligible query's observable behavior -- rows, errors, and
	// meter.work alike -- is unchanged by this feature.
	target := limitTarget(q)

	// Threaded onto meter -- but ONLY for a single-Part query -- so a
	// component executor several calls below this one -- expand.go's
	// expandShortestPathComponent, which has no direct access to q itself --
	// can also push this same target into its own traverse.Query.Limit. See
	// workMeter's own doc comment for why limitTargetSet, not a -1 sentinel
	// on limitTarget alone, is what every reader must check.
	//
	// The len(q.Parts) == 1 gate matters even though target itself is the
	// WHOLE QUERY's own final LIMIT, computed identically either way: for a
	// 2-Part (WITH) query, that final target counts rows out of the WITH
	// stage's OWN output (post-GROUP-BY, post-Part[1]), a completely
	// different quantity from how many rows Part[0]'s own pattern match --
	// including any shortestPath component living in it -- needs to
	// produce. Threading it through unconditionally let a shortestPath
	// component in Part[0] cap its own enumeration to the final RETURN's
	// LIMIT, which can silently undercount a WITH-stage aggregate (e.g.
	// `WITH t, COUNT(s) AS n RETURN n LIMIT 1` truncating Part[0] to 1 row
	// before COUNT ever sees the rest) or under-serve Part[1] entirely (a
	// later MATCH joining against a value only some of Part[0]'s
	// wrongly-dropped rows carried). This mirrors the chunked driver just
	// below, which already declines the analogous mistake for
	// Part[0]'s ordinary pattern match by restricting itself to
	// len(q.Parts) == 1 (matchPartLimited is never called otherwise) --
	// this gate closes the same gap for the meter-threaded path
	// expandShortestPathComponent reads instead of a direct parameter.
	//
	// An OPTIONAL MATCH is excluded the same way: leftJoinOptional runs the
	// optional Part through matchPart with this very meter, so a target set
	// here would also cap how many OPTIONAL rows a component executor may
	// produce -- a quantity the final LIMIT says nothing about. A reverse
	// var-length expansion inside the optional side stopped after one trail,
	// every other mandatory row then found no match and null-padded, and
	// `... OPTIONAL MATCH (u)-[:MemberOf*1..]->(g) ... RETURN u, g LIMIT 1`
	// served (U0, null), a row the unlimited answer does not contain.
	if len(q.Parts) == 1 && q.Parts[0].Optional == nil {
		meter.limitTarget, meter.limitTargetSet = target, target >= 0
	}

	part0 := &q.Parts[0]

	// A row-evaluated ORDER BY key (OrderKey.Expr -- a property lookup the
	// projection does not output) under a RETURN aggregate is evaluated
	// against the GROUPED rows, which bind nothing but the group's own
	// aliases (desugarReturnAggregates turns every non-aggregate item into a
	// computed alias). pg has no answer to give either: dawgs lowers `RETURN
	// count(u) ORDER BY u.x` to `select count(s0.n0) ... order by
	// (s0.n0).properties -> 'x'`, which PostgreSQL rejects because the key is
	// neither grouped nor aggregated -- while the engine, with a single group
	// and so no comparison to make, served [3]. Even the shape pg does accept
	// (`RETURN u, count(g) ORDER BY u.x`, grouped by s0.n0) sorts by a symbol
	// the grouped rows no longer bind. Declined outright; the delegated query
	// then answers, or errors, exactly as pg does.
	if q.ReturnGroup != nil {
		for _, k := range q.Order {
			if k.Expr != nil {
				return nil, errUnsupportedStep
			}
		}
	}

	// A query that must materialize every row before it can answer, over a
	// candidate source already larger than the row budget, cannot finish --
	// so it declines here rather than after scanning its way to the same
	// conclusion. `MATCH (u:User) RETURN DISTINCT u.enabled LIMIT 1000` and
	// `... RETURN u.objectid ORDER BY u.objectid LIMIT 1000` each spent tens
	// of milliseconds discovering that, on top of the PostgreSQL time they
	// then cost anyway, which is the whole of why they measured slower than
	// the database they delegate to.
	// A bare `COUNT` over a kind needs no rows at all -- the bitmap knows how
	// many there are.
	if rs, handled := runKindCount(env, q); handled {
		return rs, nil
	}

	// DISTINCT over a wide scan is served by streaming instead of declining:
	// the rows that matter are the DEDUPED ones, and there are few of them.
	if rs, handled, err := runDistinctStreaming(env, q, meter); handled {
		return rs, err
	}

	if declinesOnRowBudget(env, q, meter) {
		return nil, ErrBudget
	}

	if shapeUnsupported(env, meter, q) {
		return nil, errUnsupportedStep
	}

	var rows []*Row
	var err error
	// An OPTIONAL MATCH opts out of LIMIT early termination: the chunked
	// driver bypasses matchPartPlain (and therefore the left join) entirely,
	// and truncating the mandatory side before the join would decide the
	// answer from a prefix of rows rather than from the rows themselves.
	if len(q.Parts) == 1 && target >= 0 && part0.Optional == nil {
		rows, err = matchPartLimited(env, meter, part0, target)
	} else {
		rows, err = matchPartPlain(env, meter, part0)
	}
	if err != nil {
		return nil, err
	}

	if part0.With != nil {
		rows, err = runWithStage(env, meter, part0.With, rows)
		if err != nil {
			return nil, err
		}

		part1 := &q.Parts[1]
		collectAliases := collectAliasNames(part0.With.Aggregates)

		// Part[1] requiring an edge kind the snapshot does not have means no
		// seed can produce a row. Dropping the carried rows here makes both
		// driver loops below iterate zero seeds, instead of running the whole
		// cross-join to discover the same emptiness one seed at a time --
		// this is the two-part path's copy of matchPart's own short-circuit.
		// See partCannotMatch.
		if partCannotMatch(env, part1) {
			rows = nil
		}

		var comp1 component
		var anchor1 string
		var limited bool
		if target >= 0 {
			comp1, anchor1, limited = limitEligibleComponent(env, meter, part1)
		}

		if limited {
			// The carried rows still to come and the rows already secured
			// stay alive while one seed's own match runs.
			seeds, err := meter.hold(rows)
			defer seeds.release()
			if err != nil {
				return nil, err
			}
			kept := heldRows{meter: meter}
			defer kept.release()
			var merged []*Row
			for i, seed := range rows {
				remaining := target - int64(len(merged))
				if remaining <= 0 {
					// Enough seeds already secured target rows -- every
					// remaining seed's own Part[1] match is skipped
					// entirely, unlike the unlimited path below, which
					// always runs every seed.
					break
				}
				seeds.drop(seed)
				rows[i] = nil
				got, err := runComponentLimited(env, meter, part1, comp1, anchor1, seed, collectAliases, remaining)
				if err != nil {
					return nil, err
				}
				merged = append(merged, got...)
				if err := kept.take(got); err != nil {
					return nil, err
				}
			}
			seeds.release()
			if err := kept.finish(); err != nil {
				return nil, err
			}
			rows = merged
		} else {
			rows, err = crossJoinCarried(env, meter, part1, rows, collectAliases)
			if err != nil {
				return nil, err
			}
		}
	}

	// A RETURN carrying aggregates groups here, immediately before
	// projection, through the very same stage an explicit WITH boundary
	// uses -- see Query.ReturnGroup and desugarReturnAggregates.
	if q.ReturnGroup != nil {
		rows, err = runWithStage(env, meter, q.ReturnGroup, rows)
		if err != nil {
			return nil, err
		}
	}

	// Admit every surviving row into the query's row budget -- this is the
	// "final result" MaxRows' own doc comment describes: a 2-part query's
	// Part[0]-filtered-but-pre-WITH rows are an intermediate quantity already
	// bounded by MaxWork's uniform per-row-produced-anywhere accounting
	// (matchPart/expandStep/etc. already spend it), not a second, redundant
	// MaxRows charge.
	for range rows {
		if err := meter.addFinalRow(); err != nil {
			return nil, err
		}
	}

	outRows, err := projectRows(env, meter, q, rows)
	if err != nil {
		return nil, err
	}

	if q.Returning.Distinct {
		rows, outRows, err = dedupProjected(env, meter, rows, outRows)
		if err != nil {
			return nil, err
		}
	}

	if len(q.Order) > 0 {
		if err := sortRows(env, meter, rows, outRows, q.Order, aliasIndexFor(q.Returning)); err != nil {
			return nil, err
		}
	}

	outRows = applySkipLimit(outRows, q.Skip, q.Limit)

	if err := meter.check(); err != nil {
		return nil, err
	}

	return &ResultSet{Keys: projectionKeys(q.Returning, env.Dialect), Rows: outRows}, nil
}

// projectRows projects every row, holding what the columns take beside the
// rows. Only an ORDER BY reads a row again, so without one each is let go as
// soon as it has been projected.
func projectRows(env *Env, meter *workMeter, q *Query, rows []*Row) ([][]OutVal, error) {
	in, err := meter.hold(rows)
	if err != nil {
		return nil, err
	}
	size := projectionSize(q.Returning)
	absent := absentableAliases(q)
	outRows := make([][]OutVal, len(rows))
	for i, r := range rows {
		if err := meter.pass(evalUnits(size, r)); err != nil {
			return nil, err
		}
		outRow, err := projectRowAbsentable(env, q.Returning, r, absent)
		if err != nil {
			return nil, err
		}
		outRows[i] = outRow
		if len(q.Order) == 0 {
			in.drop(r)
			rows[i] = nil
		}
		bytes := outRowBytes(outRow)
		if err := meter.spend(copyUnits(bytes)); err != nil {
			return nil, err
		}
		if err := meter.holdBytes(bytes); err != nil {
			return nil, err
		}
	}
	return outRows, nil
}

// projectionSize is the size of every RETURN item together (exprSize).
func projectionSize(proj Projection) int {
	size := 0
	for i := range proj.Items {
		size += exprSize(proj.Items[i].Expr)
	}
	return size
}

// shapeUnsupported reports whether q has a shape some later stage would
// decline whatever rows reach it. runQuery asks before it matches anything:
// the stages find such a shape only when its turn comes, and by then
// everything before it has been matched in full for a query that goes to
// PostgreSQL anyway. A part that cannot match (partCannotMatch) is not run, so
// its shape decides nothing, and neither does that of any part after it.
func shapeUnsupported(env *Env, meter *workMeter, q *Query) bool {
	// With is set on every Part but the last; Plan makes no other query.
	if (q.Parts[0].With != nil) != (len(q.Parts) == 2) {
		return true
	}
	if len(q.Parts) == 2 {
		// Only Part[0] runs through matchPartPlain, which is where the
		// OPTIONAL MATCH left join lives. A Part after a WITH boundary is
		// matched per carried seed by a different driver entirely, so an
		// Optional hanging off one would be silently ignored -- a wrong
		// answer, not a slow one.
		if q.Parts[1].Optional != nil {
			return true
		}
		if groupKeysOverlapNodes(q.Parts[0].With.GroupKeys, q.Parts[1].Nodes) {
			return true
		}
	}
	for i := range q.Parts {
		part := &q.Parts[i]
		if partCannotMatch(env, part) {
			return false
		}
		if patternUnsupported(env, meter, part) {
			return true
		}
		if part.Optional != nil && !partCannotMatch(env, part.Optional) && patternUnsupported(env, meter, part.Optional) {
			return true
		}
	}
	return false
}

// patternUnsupported reports whether the executor declines a component of
// part's pattern for its shape. Expanding no anchor rows makes the executor
// run every check of its own and nothing else (see limitEligibleComponent).
// runComponentFrom takes no shortest path; Plan makes one the only pattern of
// its Part, and refuses every form expandShortestPathComponent would.
func patternUnsupported(env *Env, meter *workMeter, part *Part) bool {
	for _, comp := range groupComponents(part) {
		if hasShortestStep(part, comp.stepIdxs) {
			continue
		}
		if _, err := runComponentFrom(env, meter, part, comp, nil); errors.Is(err, errUnsupportedStep) {
			return true
		}
	}
	return false
}

// absentableAliases returns every computed alias of q's RETURN aggregate
// (q.ReturnGroup's Computed items) -- the aliases runWithStage leaves
// UNBOUND, rather than binding a Go nil, in a group whose key expression
// evaluated to an absent value (see its own comment). nil when there are
// none. An explicit WITH's computed aliases are not listed: Plan serves no
// query that projects one after the boundary, and an unbound one reaching
// EvalValue declines, which is the safe answer for a shape nothing pins.
func absentableAliases(q *Query) map[string]bool {
	if q.ReturnGroup == nil || len(q.ReturnGroup.Computed) == 0 {
		return nil
	}
	out := make(map[string]bool, len(q.ReturnGroup.Computed))
	for _, c := range q.ReturnGroup.Computed {
		out[c.Alias] = true
	}
	return out
}

// projectRowAbsentable is projectRow, except that a RETURN item that is a
// bare reference to an absentable alias (absentableAliases) the row leaves
// unbound projects as an ABSENT scalar column -- SQL NULL, the value pg
// returns for the absent property the alias was computed from -- instead of
// reaching EvalValue, which reports an unbound variable as unsupported. A
// bound alias, and every other item, projects exactly as projectRow would.
func projectRowAbsentable(env *Env, proj Projection, r *Row, absent map[string]bool) ([]OutVal, error) {
	if len(absent) == 0 {
		return projectRow(env, proj, r)
	}
	out := make([]OutVal, len(proj.Items))
	for i, item := range proj.Items {
		if v, isVar := unwrapParens(item.Expr).(*cypher.Variable); isVar && v != nil && absent[v.Symbol] {
			if _, bound := r.Scalar(v.Symbol); !bound {
				out[i] = OutVal{Kind: OutScalar, Scalar: nil, ScalarAbsent: true}
				continue
			}
		}
		val, err := projectItem(env, r, item)
		if err != nil {
			return nil, err
		}
		out[i] = val
	}
	return out, nil
}

// filterRows evaluates expr (a Part's Where, or nil for no filter at all)
// against every row in rows, keeping only the rows it evaluates to TriTrue
// for. When collectAliases is non-empty, evaluation routes through
// evalWhereWithMembership (rebuilding that row's membership table from
// whatever id-sets its own Row.Scalar bindings carry for those alias names)
// instead of eval.go's generic EvalPredicate -- see this file's package doc
// comment.
//
// Every row it is handed already paid its "produced" charge wherever it was
// produced, so filterRows charges only what evaluating expr on it costs: work
// in proportion to the condition's size, nothing extra for a short one
// (evalUnits). Each row also counts towards the meter's next check, so a
// request cancelled while its rows are filtered stops here. The rows kept
// become the set last observed.
func filterRows(env *Env, meter *workMeter, rows []*Row, expr cypher.Expression, collectAliases []string) ([]*Row, error) {
	if expr == nil || len(rows) == 0 {
		return rows, nil
	}
	condSize := exprSize(expr)

	var membership membershipTable
	if len(collectAliases) > 0 {
		membership = make(membershipTable, len(collectAliases))
	}

	out := make([]*Row, 0, len(rows))
	var kept rowSize
	for _, r := range rows {
		if err := meter.pass(evalUnits(condSize, r)); err != nil {
			return nil, err
		}
		var (
			t   Tri
			err error
		)
		if membership != nil {
			for _, alias := range collectAliases {
				if v, ok := r.Scalar(alias); ok {
					if set, isSet := v.(idSet); isSet {
						membership[alias] = set
					}
				}
			}
			t, err = evalWhereWithMembership(env, r, expr, membership)
		} else {
			t, err = EvalPredicate(env, r, expr)
		}
		if err != nil {
			return nil, err
		}
		if t != TriTrue {
			continue
		}
		out = append(out, r)
		kept.add(rowSize{rows: 1, bytes: rowBytes(r)})
	}
	return out, meter.observeRows(kept)
}

// runCarriedPart runs part's own pattern matching (if it has one at all) for
// one carried WITH-stage row, merging seed's bindings into every row
// produced -- pg's "cross-join the CTE against the next MATCH" step. A Part
// with an empty pattern (part.Nodes has no entries at all -- a trailing
// `WITH ... RETURN ...` with no further MATCH, the corpus aggregation
// query's own shape) is not run through matchPart: matchPart's own
// groupComponents has nothing to iterate for zero Nodes and would otherwise
// answer "zero components, zero rows", which is wrong for a no-op pattern --
// an empty pattern passes every carried row through unchanged, exactly like
// a cross join against a single-row, zero-column table.
//
// The merge step charges no unit per row: part's own matchPart call already
// charged for producing r (its own scanAnchor/expandStep/cartesianJoin
// accounting), and the merged row replaces it. Only what merging wide rows
// costs beyond that is charged (mergeSeed).
//
// It consumes seed: an empty pattern hands the row itself on.
func runCarriedPart(env *Env, part *Part, meter *workMeter, seed *Row) ([]*Row, error) {
	if len(part.Nodes) == 0 {
		return []*Row{seed}, nil
	}
	rows, err := matchPart(env, part, meter)
	if err != nil {
		return nil, err
	}
	return rows, mergeSeed(meter, seed, rows)
}

// mergeSeed merges the carried row seed into every row of rows, in place. Each
// merged row takes the place of the one it was made from, the trail a walk
// held for that one included, so no more than one set of them is ever alive.
func mergeSeed(meter *workMeter, seed *Row, rows []*Row) error {
	in, err := meter.hold(rows)
	defer in.release()
	if err != nil {
		return err
	}
	var size rowSize
	for i, r := range rows {
		in.drop(r)
		if err := meter.pass(mergeUnits(seed, r)); err != nil {
			return err
		}
		nr := cloneRow(seed)
		mergeRowInto(nr, r)
		rows[i] = nr
		if err := meter.grow(&size, nr); err != nil {
			return err
		}
	}
	return meter.observeRows(size)
}

// crossJoinCarried is pg's cross join of the WITH stage's carried rows
// against the next Part's pattern, followed by that Part's WHERE: part is
// matched once per seed (runCarriedPart) and only the merged rows the WHERE
// keeps accumulate.
//
// The join's product is never held whole. It used to be -- every seed's
// matches merged into one slice, the WHERE run over it afterwards, and
// nothing consulting MaxLiveRows -- so `MATCH (u:User) WITH u MATCH
// (g:Group) WHERE g.v = u.v` held all 2.25 million (u, g) pairs of 1,500
// users and 1,500 groups (about 1.4 GB) to keep 1,500, and an unfiltered
// product was served at any size, where the same product written as one
// MATCH is refused by cartesianJoin. Filtering each seed's rows first keeps
// the live set at one seed's matches, the answer so far and the seeds still
// to come, which are charged to MaxLiveRows together.
//
// A product that cannot fit MaxWork is refused as soon as the first seed
// shows its size: part's match does not depend on the seed, and every row of
// the product costs its seed's match at least one work unit, so the budget
// would run out part-way through anyway.
func crossJoinCarried(env *Env, meter *workMeter, part *Part, seeds []*Row, collectAliases []string) ([]*Row, error) {
	in, err := meter.hold(seeds)
	defer in.release()
	if err != nil {
		return nil, err
	}
	kept := heldRows{meter: meter}
	defer kept.release()
	var out []*Row
	for i, seed := range seeds {
		in.drop(seed)
		seeds[i] = nil
		if err := meter.pass(0); err != nil {
			return nil, err
		}
		got, err := runCarriedPart(env, part, meter, seed)
		if err != nil {
			return nil, err
		}
		if i == 0 && meter.budget.MaxWork > 0 && float64(len(seeds))*float64(len(got)) > float64(meter.budget.MaxWork) {
			return nil, ErrBudget
		}
		got, err = filterRows(env, meter, got, part.Where, collectAliases)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
		if err := kept.take(got); err != nil {
			return nil, err
		}
	}
	return out, kept.finish()
}

// groupKeysOverlapNodes reports whether any of a WITH clause's plain
// variable carry-overs (GroupKeys) names a symbol the *following* Part's own
// pattern also declares as a node variable -- see this file's package doc
// comment ("Multi-part flow") for why this executor declines that shape
// rather than guess at re-anchoring semantics it does not implement. Plan's
// own symbol-table rules (declareSymbol's same-kind-required reuse) already
// guarantee any name shared between a WITH's GroupKeys and the next Part's
// own node patterns was necessarily carried as a *node* identity: a carried
// scalar/edge/collect-alias reused as a node-pattern variable would already
// have been rejected at plan time by addNodePattern's declareSymbol call
// (existing kind != symNode). So a plain name-overlap check, needing no
// per-row inspection, is sufficient to catch every instance of this shape.
func groupKeysOverlapNodes(groupKeys []string, nextNodes map[string]*NodeConstraint) bool {
	for _, sym := range groupKeys {
		if _, ok := nextNodes[sym]; ok {
			return true
		}
	}
	return false
}

// collectAliasNames returns the alias of every CollectMembershipAgg in aggs,
// in declaration order.
func collectAliasNames(aggs []WithAggregate) []string {
	var out []string
	for _, a := range aggs {
		if a.Collect != nil {
			out = append(out, a.Alias)
		}
	}
	return out
}

// --- LIMIT early termination -------------------------------------------------

// limitTarget returns how many post-filter final-part rows the query needs
// before production may stop, or -1 when LIMIT early termination must not
// apply at all -- every caller treats -1 as "run the unlimited path,
// unchanged".
//
// ORDER BY needs every row: under a LIMIT, sorting first is what decides
// WHICH rows survive, so stopping the scan early (before every candidate has
// even been produced) could keep the wrong ones. RETURN DISTINCT counts
// deduped PROJECTED rows (dedupProjected, above) -- a quantity this
// pre-projection driver has no way to track, since two distinct matched rows
// can project to the identical output tuple. SKIP rows are produced and
// then discarded by applySkipLimit, exactly like today's unlimited path
// already does -- so they still count toward how many post-filter rows must
// exist before stopping.
//
// A RETURN aggregate (q.ReturnGroup) is refused for the same reason as
// DISTINCT, only more so: its LIMIT counts GROUPS, and a group's value is a
// fold over every row that falls into it, so no prefix of the matched rows
// can stand in for the whole. Honoring the target anyway truncated the fold
// itself -- `RETURN count(u) LIMIT 1` over 3000 users stopped after one
// 1024-row chunk and answered 1024, and the same target, threaded through
// meter.limitTarget, capped a reverse var-length expansion to one trail and
// answered 1 where pg answers 50. A WITH boundary's own aggregate needs no
// clause here: runQuery only ever applies the target to the LAST Part (the
// one after the boundary) or to a single-Part query, never to rows a WITH
// aggregate is still going to fold.
func limitTarget(q *Query) int64 {
	if q.Limit < 0 || len(q.Order) > 0 || q.Returning.Distinct || q.ReturnGroup != nil {
		return -1
	}
	return q.Skip + q.Limit
}

// limitChunk is the number of anchor rows scanAnchorVisit collects per batch
// on the LIMIT early-termination path (runComponentLimited) before that
// batch is run through the component's own expansion and Where filtering:
// large enough to amortize the fixed cost of running that pipeline once per
// batch rather than once per row, small enough that overshooting the target
// by a whole batch's worth of extra rows (see runComponentLimited's own doc)
// stays cheap relative to the millions of rows this feature exists to avoid
// ever materializing.
const limitChunk = 1024

// matchPartPlain runs part's pattern match and Where filter exactly as the
// pre-LIMIT-early-termination code always did: matchPart, then filterRows
// with no collect-membership aliases (Part[0] never carries any -- those are
// only ever bound by a PRECEDING Part's WITH, and Part[0] has none). Both
// runQuery's own non-eligible cases and matchPartLimited's own fallback (a
// single-part shape limitEligibleComponent declines) route through this one
// function, so every ineligible query -- and every eligible-looking one that
// still isn't actually servable by the chunked driver -- gets exactly the
// same treatment it always got.
// declinesOnRowBudget reports whether q provably cannot finish within
// Budgets.MaxRows, cheaply enough to be worth asking before any scanning.
//
// Deliberately narrow, because the cost of being wrong is declining a query
// that would have succeeded. It fires only for a single Part with no pattern
// steps and one symbol -- a bare kind scan -- whose candidate source carries
// no predicate that could reduce it, in a query that must see every row
// before it can emit any (DISTINCT, or ORDER BY). For that shape the final
// row count IS the candidate count, exactly, and a LIMIT cannot stop the scan
// early because the rows have to be deduplicated or sorted first.
func declinesOnRowBudget(env *Env, q *Query, meter *workMeter) bool {
	if meter.budget.MaxRows <= 0 || len(q.Parts) != 1 {
		return false
	}
	if !q.Returning.Distinct && len(q.Order) == 0 {
		return false
	}
	if q.ReturnGroup != nil {
		// An aggregate collapses rows, so the candidate count says nothing
		// about how many come out.
		return false
	}
	part := &q.Parts[0]
	if len(part.Chains) != 0 || len(part.Nodes) != 1 || part.Where != nil || part.Optional != nil {
		return false
	}
	for _, nc := range part.Nodes {
		if nc == nil || len(nc.Predicates) > 0 || len(nc.IDs) > 0 || nc.ObjectIDAnchor != nil {
			return false
		}
		if len(nc.Kinds) == 0 {
			return false
		}
		return smallestKindBitmap(env, nc.Kinds).Count() > meter.budget.MaxRows
	}
	return false
}

func matchPartPlain(env *Env, meter *workMeter, part *Part) ([]*Row, error) {
	rows, err := matchPart(env, part, meter)
	if err != nil {
		return nil, err
	}
	rows, err = filterRows(env, meter, rows, part.Where, nil)
	if err != nil {
		return nil, err
	}
	return leftJoinOptional(env, meter, part, rows)
}

// leftJoinOptional extends each surviving row with part's OPTIONAL MATCH.
// A row that the optional pattern matches is emitted once per match; a row it
// does not match is emitted unchanged, with the optional pattern's own
// symbols left UNBOUND, which is how a null column is represented here.
//
// The optional side is matched ONCE over the whole graph and hashed on the
// shared symbols, rather than re-run per row: the pattern is the same for
// every row, and the mandatory Part's constraints were copied into it at plan
// time (see planOptionalPart), so the set it produces is already narrowed to
// roughly what the rows can join against.
//
// It runs AFTER Part.Where, which is what Cypher requires: the WHERE belongs
// to the mandatory MATCH, and filtering afterwards would drop rows the
// optional clause is supposed to preserve.
//
// The rows, the optional side and the joined rows are alive together, and are
// bounded together: the rows from before the optional side is matched, and the
// optional side until the join is built. It consumes rows: each is let go once
// it has been joined.
func leftJoinOptional(env *Env, meter *workMeter, part *Part, rows []*Row) ([]*Row, error) {
	if part.Optional == nil || len(rows) == 0 {
		return rows, nil
	}

	left, err := meter.hold(rows)
	defer left.release()
	if err != nil {
		return nil, err
	}
	// keyBytes is what the join keeps beside the rows: the node ids that seed
	// the optional side, its hash keys, and the tuples already matched.
	var keyBytes int64
	defer func() { meter.releaseBytes(keyBytes) }()
	holdKey := func(n int64) error {
		keyBytes += n
		return meter.holdBytes(n)
	}

	if err := holdKey(int64(len(part.OptionalShared)) * int64(len(rows)) * idEntryBytes); err != nil {
		return nil, err
	}
	seeded, err := seedOptionalPart(meter, part.Optional, part.OptionalShared, rows)
	if err != nil {
		return nil, err
	}
	optRows, err := matchPart(env, seeded, meter)
	if err != nil {
		return nil, err
	}
	optRows, err = filterRows(env, meter, optRows, part.Optional.Where, nil)
	if err != nil {
		return nil, err
	}
	right, err := meter.hold(optRows)
	defer right.release()
	if err != nil {
		return nil, err
	}

	buckets := make(map[string][]*Row, len(optRows))
	for _, r := range optRows {
		key, ok := optionalJoinKey(r, part.OptionalShared)
		if !ok {
			continue
		}
		bucket, known := buckets[key]
		buckets[key] = append(bucket, r)
		held := int64(8)
		if !known {
			held += mapEntryBytes + sliceBytes + int64(len(key))
		}
		if err := holdKey(held); err != nil {
			return nil, err
		}
		if err := meter.spend(1); err != nil {
			return nil, err
		}
	}

	// Every node symbol of the mandatory pattern, in a fixed order, for the
	// repeated-tuple decline below.
	tupleSyms := make([]string, 0, len(part.Nodes))
	for sym := range part.Nodes {
		tupleSyms = append(tupleSyms, sym)
	}
	sort.Strings(tupleSyms)
	var matchedTuples map[string]struct{}

	var out []*Row
	var size rowSize
	for i, l := range rows {
		left.drop(l)
		rows[i] = nil
		if err := meter.spend(1); err != nil {
			return nil, err
		}
		key, ok := optionalJoinKey(l, part.OptionalShared)
		matches := buckets[key]
		if ok && len(matches) > 0 {
			// dawgs does not left-join the mandatory rows to the optional
			// ones row by row. It builds the optional CTE FROM the mandatory
			// CTE (one optional row per mandatory row per match) and then
			// left-joins the mandatory CTE to it on every mandatory NODE
			// column (plus, depending on the pattern, some edge columns) --
			// `left outer join s1 on (s0.n1 = s1.n1) and (s0.n0 = s1.n0)`.
			// A node tuple the mandatory side produces k times, with m
			// optional matches, therefore comes out k*k*m times, not k*m:
			// each of its k copies joins every optional row all k copies
			// contributed. Repeats are ordinary -- two var-length trails to
			// the same group, or two parallel edges of admitted kinds -- and
			// the engine reproducing that squaring deliberately would pin a
			// dawgs plan detail, so a repeated tuple that the optional side
			// actually matches declines instead. A repeat the optional side
			// does NOT match is safe: its optional CTE contributes nothing,
			// and pg's left join null-pads each of the k copies exactly once,
			// as below. Keying on nodes alone can only over-decline -- when
			// dawgs also joins on an edge column, rows differing there are
			// not repeats to pg -- never under-decline, because every node
			// column is in dawgs' join key. That holds only because the
			// planner makes it: dawgs carries a mandatory node into the
			// optional CTE only when the rest of the query refers to it, and
			// planning declines an OPTIONAL MATCH whose mandatory nodes are
			// not all referred to (optionalJoinKeysEveryMandatoryNode,
			// plan.go).
			tuple := string(groupKeyBytes(env, l, tupleSyms))
			if matchedTuples == nil {
				matchedTuples = make(map[string]struct{})
			}
			if _, dup := matchedTuples[tuple]; dup {
				return nil, errUnsupportedStep
			}
			matchedTuples[tuple] = struct{}{}
			if err := holdKey(mapEntryBytes + int64(len(tuple))); err != nil {
				return nil, err
			}
			if err := meter.spend(scanUnits(len(tupleSyms), l.bindings())); err != nil {
				return nil, err
			}
		}
		if !ok || len(matches) == 0 {
			// No match: the row survives with the optional symbols unbound.
			out = append(out, l)
			if err := meter.grow(&size, l); err != nil {
				return nil, err
			}
			continue
		}
		for _, r := range matches {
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

// optionalJoinKey encodes a row's bindings for the shared symbols into one
// self-delimiting key. ok is false when the row does not bind them all, which
// cannot happen for a row either side actually produced but is handled rather
// than assumed.
func optionalJoinKey(r *Row, shared []string) (string, bool) {
	var buf []byte
	for _, sym := range shared {
		id, bound := r.Node(sym)
		if !bound {
			return "", false
		}
		buf = appendUint32(buf, uint32(id))
	}
	return string(buf), true
}

// matchPartLimited is runQuery's single-part (no WITH boundary) entry point
// into LIMIT early termination: when part's pattern qualifies
// (limitEligibleComponent), it runs the chunked driver (runComponentLimited)
// with no seed and no collect-membership aliases -- matching matchPartPlain's
// own Part[0] call above; otherwise it falls back to matchPartPlain
// unchanged. Callers only reach this at all when limitTarget(q) >= 0 and
// len(q.Parts) == 1 -- see runQuery.
func matchPartLimited(env *Env, meter *workMeter, part *Part, target int64) ([]*Row, error) {
	// The chunked driver is the one pattern-match path that does not run
	// through matchPart, so it needs its own copy of matchPart's absent-kind
	// short-circuit -- without it a LIMIT would send exactly the queries that
	// benefit most (`(n)-[:AbsentKind]->(m) ... LIMIT 1000`) down a full scan.
	if partCannotMatch(env, part) {
		return nil, nil
	}
	if comp, anchor, ok := limitEligibleComponent(env, meter, part); ok {
		return runComponentLimited(env, meter, part, comp, anchor, nil, nil, target)
	}
	return matchPartPlain(env, meter, part)
}

// limitEligibleComponent reports whether part's own pattern-match phase can
// run through the chunked driver (runComponentLimited) instead of
// matchPartPlain/runCarriedPart, and if so, which single component and
// anchor symbol (componentAnchorSym) to scan.
//
// Two checks are structural, straight from this feature's own eligibility
// rule: part's pattern must resolve to exactly one connected component
// (matchPart's own cartesianJoin has no way to stop early once a second,
// disjoint component is cartesian-joined against the first -- an early stop
// on one component's own anchor scan says nothing about how many rows an
// independent second component would eventually contribute), and that
// component must carry no shortestPath/allShortestPaths step
// (expandShortestPathComponent resolves both pattern endpoints as complete
// node sets up front rather than growing rows from one symbol's anchor scan
// -- see runComponentFrom's own doc comment for why it has no "given anchor
// rows" tail for that shape at all; such a component is still served
// correctly, just via the ordinary matchPart/runComponent fallback, which
// does dispatch to expandShortestPathComponent).
//
// The third check is a zero-cost PROBE, not a hand-duplicated copy of every
// precondition runComponentFrom's own dispatch enforces (uniformPathSym's
// PathSym agreement, isStrictLinearChain, expandVarLengthComponentFrom's own
// EdgeSym/FromSym==ToSym guard): every one of those checks is decided purely
// from part/comp's own static shape, never from anchorRows' actual content
// or count, and every loop inside runComponentFrom's own tails
// (runComponentTreeFrom/expandStep/expandChainComponentFrom/
// expandVarLengthComponentFrom) is keyed on anchorRows' length -- so calling
// runComponentFrom with a nil anchorRows slice reaches the identical decline
// (if any), with every one of those loops iterating zero times, spending
// exactly zero meter.spend calls either way. This matters because, unlike
// runComponent (which checks every one of these preconditions BEFORE ever
// calling scanAnchor), a caller of runComponentFrom directly -- this chunked
// driver -- would otherwise only discover such a decline AFTER a real,
// meter-charged scanAnchorVisit batch had already run: the unlimited path's
// own equivalent decline never spends that anchor-scan work at all (see
// expandVarLengthComponentFrom's own doc comment for the specific
// EdgeSym/FromSym==ToSym case this guards against). A probe failure falls
// back to matchPartPlain/runCarriedPart, which reach the identical decline
// via runComponent -- so a query this probe rejects still ends up declined
// (or served) exactly as it always was.
func limitEligibleComponent(env *Env, meter *workMeter, part *Part) (comp component, anchor string, ok bool) {
	comps := groupComponents(part)
	if len(comps) != 1 {
		return component{}, "", false
	}
	comp = comps[0]
	if hasShortestStep(part, comp.stepIdxs) {
		return component{}, "", false
	}
	if componentPrefersReverseSeeding(env, part, comp) {
		return component{}, "", false
	}
	if _, err := runComponentFrom(env, meter, part, comp, nil); err != nil {
		return component{}, "", false
	}
	return comp, componentAnchorSym(env, part, comp), true
}

// componentPrefersReverseSeeding reports whether comp is a standalone
// variable-length step whose far endpoint is so much cheaper to resolve that
// the unlimited executor would seed from it and walk backward
// (varLengthReverseEligible, expand.go).
//
// Such a component is deliberately kept AWAY from the chunked early-
// termination driver, even when the query carries a LIMIT the driver could
// otherwise exploit. The driver's whole mechanism is "scan a bounded chunk of
// the NEAR endpoint, expand it, stop once enough rows survive", so it can only
// ever walk forward -- and for this shape forward means scanning every node in
// the graph. Measured on a 1M-node graph, BloodHound's shipped "all Domain
// Admins" prebuilt cost 20,031 work units through the chunked driver against
// 19 for the identical query without its LIMIT: the early termination the
// LIMIT was supposed to buy is worth far less than the seeding choice it was
// costing. Declining here sends the component back to matchPartPlain, which
// runs the ordinary executor (and therefore the constrained-side route); the
// LIMIT still applies, one stage later, at the pipeline's own SKIP/LIMIT pass.
//
// This is deliberately narrow: it only fires for the exact shape whose
// reverse route is already proven cheaper, so every other LIMIT-eligible
// query keeps the early termination it has today. Costs nothing to evaluate
// -- varLengthReverseEligible reads constraint metadata and kind-bitmap
// populations only, spending no metered work (see its own doc).
func componentPrefersReverseSeeding(env *Env, part *Part, comp component) bool {
	if len(comp.stepIdxs) != 1 {
		return false
	}
	step := &part.Chains[comp.stepIdxs[0]]
	if step.Range == nil {
		return false
	}
	return varLengthReverseEligible(env, part, step)
}

// componentAnchorSym is the one decision of which symbol an anchorRows chunk
// for comp binds: the chunked drivers scan it, and runComponentFrom walks
// from it (see its doc comment). Following runComponentFrom's dispatch:
//
//   - a special-step (var-length) component grows forward from its own
//     leftmost chain symbol (part.Chains[comp.stepIdxs[0]].FromSym), the
//     symbol expandVarLengthComponentFrom and the var-length chain walk bind
//     an injected chunk to;
//   - a named STRICT chain is walked by expandChainComponentFrom from the end
//     chainAnchorSym picks;
//   - everything else -- a named chain that is not strictly left to right
//     (converging, diverging), and the general BFS component, including a
//     single isolated node symbol -- is a tree walk rooted at chooseAnchor's
//     cost-ranked pick.
//
// The named branching chain is why this must be one function: it used to be
// scanned at chainAnchorSym's end while runComponentFrom walked it from
// chooseAnchor's symbol, and a walk rooted at a symbol no row bound served
// an empty answer.
//
// That "leftmost chain symbol" is a property of the per-chunk TAIL this driver
// calls, not of the unlimited path in general: the unlimited var-length
// executor (expandVarLengthComponent, expand.go) may instead choose to seed
// from the pattern's FAR endpoint and walk backward when that endpoint is
// dramatically cheaper to resolve. It has a whole graph's worth of candidates
// in front of it when it decides; a chunked driver, whose entire mechanism is
// "scan a bounded slice of ONE symbol, expand it, stop early", has no
// equivalent choice to make and never takes that route -- see
// expandVarLengthComponent's own doc comment for why the decision is kept out
// of the per-chunk tail entirely.
//
// This does not itself validate that comp is actually servable this way --
// limitEligibleComponent's own probe call does that. A component
// runComponentFrom would ultimately decline (e.g. isStrictLinearChain
// failing) still gets an anchor symbol name back here; it is simply never
// used, since the caller's probe already rejected the component first.
func componentAnchorSym(env *Env, part *Part, comp component) string {
	stepIdxs := comp.stepIdxs
	pathSym, pathUniform := uniformPathSym(part, stepIdxs)
	switch {
	case pathUniform && hasSpecialStep(part, stepIdxs):
		return part.Chains[stepIdxs[0]].FromSym
	case pathUniform && pathSym != "" && isStrictLinearChain(part, stepIdxs):
		// A pure-fixed named-path chain may be walked from either end; scan
		// whichever one expandChainComponentFrom will actually walk from
		// (the same deterministic chainWalkReversed decision, so a chunk of
		// these anchor rows always meets the loop that expects them).
		return chainAnchorSym(env, part, stepIdxs)
	}
	return chooseAnchor(env, part.Nodes, comp.syms)
}

// runComponentLimited produces post-Where rows for one eligible component
// (limitEligibleComponent's own decision), stopping the underlying anchor
// scan once at least target such rows have accumulated, or once the anchor
// scan itself runs out first, whichever happens sooner.
//
// Anchor rows are scanned via scanAnchorVisit in batches of limitChunk, each
// batch expanded through runComponentFrom (runComponent's own dispatch,
// replayed over a given anchor-row chunk) and then Where-filtered through
// this file's own filterRows -- the SAME two stages the unlimited path
// applies to every row (matchPart's own runComponent call, then this file's
// filterRows call), just chunked instead of run once over the whole anchor
// set. This is exactly why the target is counted against len(acc) -- rows
// that have ALREADY cleared both stages -- rather than the number of anchor
// rows scanned so far: an anchor row is not a result row until it has
// cleared every filtering stage the unlimited path applies to it too, and
// counting anchor rows (or any other pre-filter quantity) instead would
// under-return whenever most anchor candidates fail Where (see this
// package's own sparse-tail test).
//
// seed is non-nil for the carried (stage-1, after a WITH) case: each
// produced batch is cloned-and-merged with seed (cloneRow + mergeRowInto)
// BEFORE filtering, exactly like runCarriedPart's own per-row merge on the
// unlimited path, so a Where conjunct referencing a carried symbol (e.g.
// `NOT c IN exclude`) sees it; collectAliases is threaded through to
// filterRows unchanged, for the identical reason runQuery passes it to its
// own post-WITH filterRows call. seed is nil for the single-part case
// (matchPartLimited), where filterRows runs with no collectAliases, matching
// matchPartPlain's own Part[0] call.
//
// The returned row count may exceed target: the batch that finally reaches
// it is never truncated mid-flush, and the anchor scan's own trailing
// partial batch (flushed once scanAnchorVisit returns nil -- the scan ran
// out on its own, rather than being stopped via errStopScan) is flushed
// unconditionally too, without re-checking target (there is nothing left to
// scan regardless). Both overshoots are intentional: the caller's own
// applySkipLimit trims the eventual overshoot down to exactly q.Skip+q.Limit
// rows later, precisely as it already trims the unlimited path's own (much
// larger) full row set today.
func runComponentLimited(env *Env, meter *workMeter, part *Part, comp component, anchor string, seed *Row, collectAliases []string, target int64) ([]*Row, error) {
	// What the chunks keep accumulates in acc, under a LIMIT larger than the
	// answer the whole row set the unlimited path is refused for, and stays
	// alive while the next chunk is expanded.
	kept := heldRows{meter: meter}
	defer kept.release()
	var acc []*Row
	chunk := make([]*Row, 0, limitChunk)

	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		rows, err := runComponentFrom(env, meter, part, comp, chunk)
		// chunk's backing array is reused by the next scan batch below; this
		// is safe only because the acc = append(acc, rows...) below copies
		// each *Row pointer into acc's own storage rather than aliasing rows
		// (which, for an isolated-node component, IS chunk itself -- see
		// runComponentTreeFrom's empty-stepIdxs passthrough) -- benign today,
		// but any future change that lets acc alias rows/chunk instead of
		// copying would silently corrupt already-accumulated rows once this
		// backing array is overwritten.
		chunk = chunk[:0]
		if err != nil {
			return err
		}
		if seed != nil {
			if err := mergeSeed(meter, seed, rows); err != nil {
				return err
			}
		}
		rows, err = filterRows(env, meter, rows, part.Where, collectAliases)
		if err != nil {
			return err
		}
		acc = append(acc, rows...)
		return kept.take(rows)
	}

	// Same hint every other seeding path uses, so the chunked driver
	// enumerates the same candidates and charges the same work as the
	// unchunked one it stands in for.
	hint := hintForAnchor(env, part, comp.stepIdxs, anchor)
	scanErr := scanAnchorVisit(env, meter, anchor, part.Nodes[anchor], hint, func(r *Row) error {
		chunk = append(chunk, r)
		if len(chunk) < limitChunk {
			return nil
		}
		if err := flush(); err != nil {
			return err
		}
		if int64(len(acc)) >= target {
			return errStopScan
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errStopScan) {
		return nil, scanErr
	}
	if scanErr == nil {
		// The anchor scan ran out on its own rather than being stopped via
		// errStopScan: flush whatever partial batch remains (there is
		// nothing left to scan regardless of whether it reaches target).
		if err := flush(); err != nil {
			return nil, err
		}
	}
	return acc, kept.finish()
}

// --- WITH stage: grouping, aggregation, plain pass-through ------------------

// runWithStage applies wc to rows (already matched and WHERE-filtered),
// producing the carried row set for whatever comes next -- see this file's
// package doc comment for the grouping-vs-pass-through dispatch rule.
func runWithStage(env *Env, meter *workMeter, wc *WithClause, rows []*Row) ([]*Row, error) {
	// Computed items bind first, on the INPUT rows, because a grouping key
	// may BE one of them (`WITH u.domain AS d, COUNT(u) AS n` groups by the
	// evaluated property, not by the expression's text). Binding them as
	// ordinary scalars under their alias is what lets every stage below --
	// group-key encoding, projection, ORDER BY -- treat a computed key
	// exactly like any other carried symbol, with no special case.
	//
	// Writing to the input rows is safe: they belong to this query alone,
	// and the alias namespace ("$ret..." for a desugared RETURN, an explicit
	// user alias otherwise) cannot collide with a pattern binding.
	//
	// An ABSENT value (EvalValue's ok == false -- `u.x` on a node with no x)
	// leaves the alias UNBOUND rather than binding a Go nil: nil is how a
	// stored JSON null is represented, and pg keeps the two apart -- an
	// absent key is SQL NULL, a stored null is the non-NULL jsonb 'null', and
	// `group by ((s0.n0).properties -> 'x')` puts them in different groups.
	// Binding both as nil merged them (`RETURN u.x, count(u)` over two
	// stored nulls and one absent answered [null:3] where pg answers two
	// rows). Unbound, appendSymbolKey encodes the alias with its dedicated
	// 'u' tag, copySymbolBinding carries nothing forward, and a RETURN
	// aggregate's projection renders it as an absent column
	// (absentableAliases, projectRowAbsentable); an explicit WITH's alias
	// left unbound declines instead once projected, as absentableAliases
	// explains.
	if len(wc.Computed) > 0 {
		size := 0
		for _, c := range wc.Computed {
			size += exprSize(c.Expr)
		}
		units := func(r *Row) int64 { return evalUnits(size, r) + scanUnits(len(wc.Computed), len(wc.Computed)) }
		if err := meter.editRows(rows, units, func(r *Row) error {
			for _, c := range wc.Computed {
				v, ok, err := EvalValue(env, r, c.Expr)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				r.SetScalar(c.Alias, v)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if len(wc.Aggregates) == 0 {
		return runWithPassThrough(env, meter, wc, rows)
	}
	return runWithAggregate(env, meter, wc, rows)
}

// runWithPassThrough implements a WITH clause with no aggregates: every
// input row becomes one output row carrying exactly wc's GroupKeys bindings
// and wc.Constants (everything else Cypher's own WITH scoping says does not
// survive the boundary), in input order; wc.Distinct additionally dedupes by
// that same tuple's encoding, keeping only the first occurrence of each
// distinct key (a stable, deterministic policy -- see groupKeyBytes' own doc
// comment on the encoding this shares with grouping). It consumes rows: each
// is let go once it has been carried over.
func runWithPassThrough(env *Env, meter *workMeter, wc *WithClause, rows []*Row) ([]*Row, error) {
	in, err := meter.hold(rows)
	defer in.release()
	if err != nil {
		return nil, err
	}
	var seen map[string]struct{}
	var keyBytes int64
	defer func() { meter.releaseBytes(keyBytes) }()
	if wc.Distinct {
		seen = make(map[string]struct{}, len(rows))
	}

	items := len(wc.GroupKeys) + len(wc.Constants)
	out := make([]*Row, 0, len(rows))
	var size rowSize
	for i, r := range rows {
		in.drop(r)
		rows[i] = nil
		if err := meter.pass(scanUnits(items, items+r.bindings())); err != nil {
			return nil, err
		}
		nr := NewRow()
		for _, sym := range wc.GroupKeys {
			copySymbolBinding(nr, r, sym)
		}
		for _, c := range wc.Constants {
			nr.SetScalar(c.Alias, c.Value)
		}

		if wc.Distinct {
			key := string(groupKeyBytes(env, nr, wc.GroupKeys))
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			held := mapEntryBytes + int64(len(key))
			keyBytes += held
			if err := meter.holdBytes(held); err != nil {
				return nil, err
			}
		}

		if err := meter.spend(1); err != nil {
			return nil, err
		}
		out = append(out, nr)
		if err := meter.grow(&size, nr); err != nil {
			return nil, err
		}
	}
	return out, meter.observeRows(size)
}

// withGroup accumulates one aggregation group: rep is the first input row
// assigned to it (source of the group's own GroupKeys bindings -- every row
// in the group shares the identical value there, by definition of grouping,
// so any member would do), and rows is every row so assigned, in input
// order, for the aggregate functions to fold over.
type withGroup struct {
	rep  *Row
	rows []*Row
}

// runWithAggregate implements a WITH clause with at least one aggregate:
// grouping by wc.GroupKeys always happens (independent of wc.Distinct --
// this file's package doc comment explains why DISTINCT is a deliberate
// no-op here and is never consulted below), in first-occurrence group order
// for deterministic output. An empty GroupKeys list (the COLLECT anti-join
// shape, `WITH COLLECT(s) AS exclude`) is the SQL "aggregate with no GROUP
// BY" rule: exactly one implicit group over the whole row set, producing
// exactly one output row even when rows is empty -- never zero, unlike the
// non-empty-GroupKeys case, where zero input rows means zero groups and
// therefore zero output rows.
//
// It consumes rows: a group's are let go once its aggregates are computed.
func runWithAggregate(env *Env, meter *workMeter, wc *WithClause, rows []*Row) ([]*Row, error) {
	in, err := meter.hold(rows)
	defer in.release()
	if err != nil {
		return nil, err
	}
	var keyBytes int64
	defer func() { meter.releaseBytes(keyBytes) }()
	var order []*withGroup

	if len(wc.GroupKeys) == 0 {
		g := &withGroup{rows: rows}
		if len(rows) > 0 {
			g.rep = rows[0]
		}
		order = []*withGroup{g}
	} else {
		groups := map[string]*withGroup{}
		for i, r := range rows {
			rows[i] = nil
			key := string(groupKeyBytes(env, r, wc.GroupKeys))
			g, ok := groups[key]
			if !ok {
				g = &withGroup{rep: r}
				groups[key] = g
				order = append(order, g)
				held := mapEntryBytes + int64(len(key)) + 2*sliceBytes + 16
				keyBytes += held
				if err := meter.holdBytes(held); err != nil {
					return nil, err
				}
			}
			g.rows = append(g.rows, r)
			if err := meter.spend(1 + scanUnits(len(wc.GroupKeys), r.bindings())); err != nil {
				return nil, err
			}
		}
	}

	items := len(wc.GroupKeys) + len(wc.Constants) + len(wc.Aggregates)
	out := make([]*Row, 0, len(order))
	var size rowSize
	for _, g := range order {
		nr := NewRow()
		if g.rep != nil {
			for _, sym := range wc.GroupKeys {
				copySymbolBinding(nr, g.rep, sym)
			}
		}
		for _, c := range wc.Constants {
			nr.SetScalar(c.Alias, c.Value)
		}
		for _, agg := range wc.Aggregates {
			if err := applyAggregate(env, meter, nr, agg, g.rows); err != nil {
				return nil, err
			}
		}
		if err := meter.spend(1 + scanUnits(items, items)); err != nil {
			return nil, err
		}
		for i, r := range g.rows {
			in.drop(r)
			g.rows[i] = nil
		}
		out = append(out, nr)
		if err := meter.grow(&size, nr); err != nil {
			return nil, err
		}
	}
	return out, meter.observeRows(size)
}

// copySymbolBinding copies sym's binding from src to dst, preferring
// Node > Edge > Scalar -- exactly the namespace-priority order every other
// symbol lookup in this package uses (see eval.go's evalVariableValue). A
// sym this Part never actually bound (unreachable given Plan's own
// symbol-table validation of every GroupKeys entry) leaves dst without a
// binding for it, the same safe behavior as any other absent lookup.
func copySymbolBinding(dst, src *Row, sym string) {
	if nodeID, ok := src.Node(sym); ok {
		dst.SetNode(sym, nodeID)
		return
	}
	if edgeRef, ok := src.Edge(sym); ok {
		dst.SetEdge(sym, edgeRef)
		return
	}
	if val, ok := src.Scalar(sym); ok {
		dst.SetScalar(sym, val)
	}
}

// applyAggregate computes agg over groupRows and binds its alias onto out.
// Reading a row costs what evaluating a variable on it does, and counts
// towards the meter's next check.
func applyAggregate(env *Env, meter *workMeter, out *Row, agg WithAggregate, groupRows []*Row) error {
	switch {
	case agg.Count != nil:
		// Stored as float64, matching this package's uniform numeric
		// representation for every value that might re-enter a comparison
		// (ORDER BY, WHERE) -- see plan.go's CountAgg doc comment. A future
		// projection layer converts a bare, top-level count alias to
		// pg-parity int64 at the RETURN boundary only.
		n, err := countAggregate(env, meter, agg.Count, groupRows)
		if err != nil {
			return err
		}
		out.SetScalar(agg.Alias, float64(n))
	case agg.Collect != nil:
		set, err := collectAggregate(env, meter, agg.Collect, groupRows)
		if err != nil {
			return err
		}
		out.SetScalar(agg.Alias, set)
	}
	return nil
}

// countAggregate implements COUNT(sym)/COUNT(DISTINCT sym) over one group.
// COUNT counts the rows whose sym is non-NULL, and every row is tested: an
// OPTIONAL MATCH leaves its symbols unbound on a null-padded row, so one row
// binding sym says nothing about the next. (This used to return len(rows)
// whenever rows[0] bound sym as a node or edge, on the since-broken
// assumption that a matched row always binds every pattern variable; over
// an OPTIONAL MATCH it counted the nulls, 7 where pg says 3.) An unbound
// symbol and a scalar bound to nil are both NULL. COUNT(DISTINCT sym)
// dedupes by node/edge database id ("pg counts distinct composites, which
// equals distinct ids" -- CountAgg's own doc comment) or by the same
// ScalarEq-consistent encoding grouping uses, skipping NULLs the same way.
//
// "A scalar bound to nil is NULL" holds only for the scalars Plan lets a
// COUNT argument name today: a carried COUNT alias (a number) or a text or
// number WITH constant (classifyAggregate, planWith). It would be wrong for
// a property value carried through a WITH, which dawgs carries as jsonb: a
// stored JSON null is 'null'::jsonb there, not SQL NULL, and pg's count()
// counts it, while the Row holds nil for it just as for an absent property.
// Before Plan admits such a shape (`WITH n.x AS v RETURN count(v)`), the
// stored-null/absent distinction must reach this function -- as
// OutVal.ScalarAbsent keeps it for grouping -- and be counted the way pg
// does.
func countAggregate(env *Env, meter *workMeter, agg *CountAgg, rows []*Row) (int64, error) {
	if agg.Star {
		// COUNT(*) counts ROWS, with no value to test for null and no
		// DISTINCT to apply -- pg's own semantics.
		return int64(len(rows)), nil
	}
	if !agg.Distinct {
		var n int64
		for _, r := range rows {
			if err := meter.pass(aggregateUnits(r)); err != nil {
				return 0, err
			}
			if _, ok := r.Node(agg.Sym); ok {
				n++
			} else if _, ok := r.Edge(agg.Sym); ok {
				n++
			} else if v, ok := r.Scalar(agg.Sym); ok && v != nil {
				n++
			}
		}
		return n, nil
	}

	seen := map[string]struct{}{}
	var seenBytes int64
	defer func() { meter.releaseBytes(seenBytes) }()
	for _, r := range rows {
		if err := meter.pass(aggregateUnits(r)); err != nil {
			return 0, err
		}
		var key []byte
		if nodeID, ok := r.Node(agg.Sym); ok {
			key = appendTaggedUint(nil, 'N', env.Snap.GraphID(nodeID))
		} else if edgeRef, ok := r.Edge(agg.Sym); ok {
			key = appendTaggedUint(nil, 'D', edgeRef.DatabaseID(env.Snap))
		} else if v, ok := r.Scalar(agg.Sym); ok && v != nil {
			key = appendScalarKey(nil, v)
		} else {
			continue
		}
		if _, dup := seen[string(key)]; dup {
			continue
		}
		seen[string(key)] = struct{}{}
		held := mapEntryBytes + int64(len(key))
		seenBytes += held
		if err := meter.holdBytes(held); err != nil {
			return 0, err
		}
	}
	return int64(len(seen)), nil
}

// collectAggregate implements COLLECT(sym) over one group: sym is guaranteed
// (classifyAggregate, at plan time) to be a node variable, so every row's own
// database node id is added to the resulting idSet -- see this file's
// package doc comment for why the alias is bound to this Go-native type via
// plain Row.SetScalar rather than any []any/eval.go-visible shape. The set
// lives as long as the rows it is carried into, so its bytes stay held.
func collectAggregate(env *Env, meter *workMeter, agg *CollectMembershipAgg, rows []*Row) (idSet, error) {
	if err := meter.holdBytes(idSetBytes); err != nil {
		return nil, err
	}
	set := idSet{}
	for _, r := range rows {
		if err := meter.pass(aggregateUnits(r)); err != nil {
			return nil, err
		}
		if nodeID, ok := r.Node(agg.Sym); ok {
			before := len(set)
			set[env.Snap.GraphID(nodeID)] = struct{}{}
			if err := meter.holdBytes(int64(len(set)-before) * idEntryBytes); err != nil {
				return nil, err
			}
		}
	}
	return set, nil
}

// --- group-key / DISTINCT-key encoding --------------------------------------

// groupKeyBytes encodes r's bindings for syms, in order, into one
// self-delimiting byte sequence -- see this file's package doc comment
// ("Grouping and aggregation") for the collision-freedom argument.
func groupKeyBytes(env *Env, r *Row, syms []string) []byte {
	var buf []byte
	for _, sym := range syms {
		buf = appendSymbolKey(env, buf, r, sym)
	}
	return buf
}

// appendSymbolKey appends sym's binding in r to buf: a node/edge by database
// id, or a scalar by appendScalarKey -- EXCEPT when sym is a scalar entirely
// unbound in r (Row.Scalar's ok == false), which gets the same dedicated 'u'
// tag outValKey uses for an absent OutScalar, deliberately distinct from
// appendScalarKey(nil)'s 'z' tag for a genuinely present JSON null. This
// mirrors RETURN DISTINCT's own dedup-key fix (see OutVal.ScalarAbsent's
// doc): PostgreSQL's GROUP BY/DISTINCT groups SQL NULL together with other
// SQL NULLs, but never with the non-NULL jsonb value 'null'::jsonb, so
// collapsing "never bound" and "bound to a present null" into one key would
// under-count groups relative to pg for the same reason it would for a
// RETURN projection.
func appendSymbolKey(env *Env, buf []byte, r *Row, sym string) []byte {
	if nodeID, ok := r.Node(sym); ok {
		return appendTaggedUint(buf, 'N', env.Snap.GraphID(nodeID))
	}
	if edgeRef, ok := r.Edge(sym); ok {
		return appendTaggedUint(buf, 'D', edgeRef.DatabaseID(env.Snap))
	}
	val, ok := r.Scalar(sym)
	if !ok {
		return append(buf, 'u')
	}
	return appendScalarKey(buf, val)
}

// appendTaggedUint appends a fixed-width, self-delimiting encoding of one
// uint64 under tag to buf.
func appendTaggedUint(buf []byte, tag byte, v uint64) []byte {
	buf = append(buf, tag)
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], v)
	return append(buf, tmp[:]...)
}

// appendUint32 appends a fixed-width big-endian uint32 length prefix to buf.
func appendUint32(buf []byte, v uint32) []byte {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], v)
	return append(buf, tmp[:]...)
}

// appendScalarKey appends a type-tagged, self-delimiting encoding of v (this
// package's usual post-JSON value model: nil, string, float64, bool, []any,
// or map[string]any) to buf, designed so two ScalarEq-equal values always
// produce identical bytes and two values of different JSON types can never
// collide (each case starts with its own fixed tag byte, and every payload
// is either fixed-width or explicitly length-prefixed, so the whole
// concatenation is unambiguous to parse even though nothing here ever
// actually re-parses it). A float64 zero is normalized to positive zero
// before encoding (Go's == treats +0/-0 as equal, matching ScalarEq/
// jsonbEqual's own `==`-based float comparison, but their bit patterns
// differ) so -0 and 0 hash identically, as ScalarEq already requires.
func appendScalarKey(buf []byte, v any) []byte {
	switch val := v.(type) {
	case nil:
		return append(buf, 'z')

	case string:
		buf = append(buf, 's')
		buf = appendUint32(buf, uint32(len(val)))
		return append(buf, val...)

	case float64:
		if val == 0 {
			val = 0
		}
		buf = append(buf, 'f')
		var tmp [8]byte
		binary.BigEndian.PutUint64(tmp[:], math.Float64bits(val))
		return append(buf, tmp[:]...)

	case bool:
		buf = append(buf, 'b')
		if val {
			return append(buf, 1)
		}
		return append(buf, 0)

	case []any:
		buf = append(buf, 'a')
		buf = appendUint32(buf, uint32(len(val)))
		for _, el := range val {
			buf = appendScalarKey(buf, el)
		}
		return buf

	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf = append(buf, 'm')
		buf = appendUint32(buf, uint32(len(keys)))
		for _, k := range keys {
			buf = appendUint32(buf, uint32(len(k)))
			buf = append(buf, k...)
			buf = appendScalarKey(buf, val[k])
		}
		return buf

	default:
		// Unreachable: value.go's own doc comment pins this package's value
		// model to exactly the six cases above. Kept only so this encoder is
		// visibly total against that model, mirroring value.go's own
		// defensive default cases (e.g. Compare's, typeRank's).
		return append(buf, 'x')
	}
}

// --- RETURN DISTINCT ---------------------------------------------------------

// dedupProjected removes every row whose projected tuple (outRows[i]) is a
// byte-identical repeat (via outValKey) of an earlier row's, keeping
// first-occurrence order -- the same policy runWithPassThrough's DISTINCT
// uses, applied to the RETURN projection's own output instead of a WITH
// clause's GroupKeys-bound Row. What it drops stays counted among what the
// query holds, and so do its keys until it is done.
func dedupProjected(env *Env, meter *workMeter, rows []*Row, outRows [][]OutVal) ([]*Row, [][]OutVal, error) {
	var keyBytes int64
	defer func() { meter.releaseBytes(keyBytes) }()
	seen := make(map[string]struct{}, len(outRows))
	keptRows := make([]*Row, 0, len(rows))
	keptOut := make([][]OutVal, 0, len(outRows))
	for i, out := range outRows {
		key := rowDistinctKey(env, out)
		if err := meter.pass(int64(len(key)) / copyBytesPerUnit); err != nil {
			return nil, nil, err
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		held := mapEntryBytes + int64(len(key))
		keyBytes += held
		if err := meter.holdBytes(held); err != nil {
			return nil, nil, err
		}
		keptRows = append(keptRows, rows[i])
		keptOut = append(keptOut, out)
	}
	return keptRows, keptOut, nil
}

// rowDistinctKey encodes one projected row (every column, in projection
// order) into one self-delimiting byte sequence, via outValKey per column.
func rowDistinctKey(env *Env, row []OutVal) string {
	var buf []byte
	for _, v := range row {
		buf = append(buf, outValKey(env, v)...)
	}
	return string(buf)
}

// outValKey encodes one projected OutVal the same way appendSymbolKey
// encodes a Row-bound symbol -- nodes/edges by database id, a path by its
// node/edge id sequence, everything else (OutScalar) via appendScalarKey.
//
// An absent OutScalar (v.ScalarAbsent -- an absent property lookup) is
// tagged 'u', deliberately distinct from appendScalarKey(nil)'s 'z' tag for
// a genuinely present JSON null: see OutVal.ScalarAbsent's doc for why
// PostgreSQL itself never dedups the two together (SQL NULL vs the non-NULL
// jsonb value 'null'::jsonb).
func outValKey(env *Env, v OutVal) []byte {
	return appendOutValKey(env, nil, v)
}

// appendOutValKey is outValKey appending into dst, so a caller keying
// millions of rows -- runDistinctStreaming -- can reuse one buffer rather
// than allocating a fresh slice per column per row.
func appendOutValKey(env *Env, dst []byte, v OutVal) []byte {
	switch v.Kind {
	case OutNode:
		return appendTaggedUint(dst, 'N', env.Snap.GraphID(v.Node))
	case OutEdge:
		return appendTaggedUint(dst, 'D', v.Edge.DatabaseID(env.Snap))
	case OutPath:
		dst = append(dst, 'P')
		dst = appendUint32(dst, uint32(len(v.Path.Nodes)))
		for _, n := range v.Path.Nodes {
			dst = appendTaggedUint(dst, 'n', env.Snap.GraphID(n))
		}
		dst = appendUint32(dst, uint32(len(v.Path.Edges)))
		for _, e := range v.Path.Edges {
			dst = appendTaggedUint(dst, 'e', e.DatabaseID(env.Snap))
		}
		return dst
	default: // OutScalar
		if v.ScalarAbsent {
			return append(dst, 'u')
		}
		return appendScalarKey(dst, v.Scalar)
	}
}

// --- ORDER BY / SKIP / LIMIT -------------------------------------------------

// aliasIndexFor maps every RETURN item's own alias to its projection index,
// for resolving an ORDER BY item that names a projected column.
func aliasIndexFor(proj Projection) map[string]int {
	idx := make(map[string]int, len(proj.Items))
	for i, item := range proj.Items {
		idx[item.Alias] = i
	}
	return idx
}

// resolveOrderValue resolves one OrderKey.Symbol against either the RETURN
// projection (aliasIndex -- guaranteed scalar-shaped by planOrder's own
// symNode/symEdge/symPath rejection, so outRow[idx].Scalar is always the
// right field) or, for a preceding WITH's COUNT alias that Plan allows even
// when it is not re-projected in RETURN (OrderKey's own doc comment), the
// row's own pre-projection scalar binding -- mirroring eval.go's
// evalVariableValue's Row.Scalar-first priority.
func resolveOrderValue(aliasIndex map[string]int, row *Row, outRow []OutVal, sym string) any {
	if idx, ok := aliasIndex[sym]; ok {
		return outRow[idx].Scalar
	}
	v, _ := row.Scalar(sym)
	return v
}

// resolveOrderAbsent reports whether sym's value for this row is an ABSENT
// property rather than a present null. PostgreSQL ranks the two
// differently in ORDER BY -- an absent property is SQL NULL (last ascending),
// a stored JSON null is a jsonb value (first ascending) -- so
// compareRuntimeNumericOrder needs to tell them apart. Only a projected
// alias can be absent; a WITH-stage scalar is always a present value.
func resolveOrderAbsent(aliasIndex map[string]int, outRow []OutVal, sym string) bool {
	if idx, ok := aliasIndex[sym]; ok {
		return outRow[idx].ScalarAbsent
	}
	return false
}

// runtimeNumericRank ranks one ORDER BY value under PostgreSQL's own
// ordering for a jsonb column, measured against a live database rather than
// assumed:
//
//	ORDER BY n.val        -> [stored null] [1] [3] [absent]
//	ORDER BY n.val DESC   -> [absent] [3] [1] [stored null]
//
// so a stored JSON null sorts BELOW every number, an absent property sorts
// ABOVE every number, and DESC is the exact reverse of ASC -- which is why
// sortRows can keep implementing DESC as a plain negation.
//
// ok is false for anything else (a string, bool, array, object): pg orders
// strings by a database collation this package cannot know (value.go's
// Compare refuses them outright), and the remaining type ranks were never
// verified, so those decline instead of guessing.
func runtimeNumericRank(v any, absent bool) (rank int, num float64, ok bool) {
	switch {
	case absent:
		return 2, 0, true
	case v == nil:
		return 0, 0, true
	}
	f, isNum := v.(float64)
	if !isNum {
		return 0, 0, false
	}
	return 1, f, true
}

// compareRuntimeNumericOrder compares two ORDER BY values for a
// RuntimeNumeric key, returning ErrUnsupported (which declines the query to
// PostgreSQL) the moment it sees a value whose ordering this package cannot
// reproduce.
func compareRuntimeNumericOrder(av any, aAbsent bool, bv any, bAbsent bool) (int, error) {
	ar, an, aok := runtimeNumericRank(av, aAbsent)
	br, bn, bok := runtimeNumericRank(bv, bAbsent)
	if !aok || !bok {
		return 0, ErrUnsupported
	}
	if ar != br {
		if ar < br {
			return -1, nil
		}
		return 1, nil
	}
	if ar != 1 {
		return 0, nil
	}
	return compareFloat(an, bn), nil
}

// sortRows stably sorts rows and outRows in lockstep (both index i always
// describes the same logical row) by order, resolving each key via
// resolveOrderValue and comparing via value.go's Compare. Compare's
// ErrCollation return aborts the sort (and the whole query -- Query's own
// documented all-or-nothing materialization invariant) rather than being
// silently swallowed; sort.SliceStable's comparator signature has no error
// return, so the first Compare error encountered is latched via sortErr and
// checked once the sort call returns.
//
// TIES: sort.SliceStable keeps equal-keyed rows in input order, but
// PostgreSQL guarantees no tie-break of its own, so a query combining
// ORDER BY with LIMIT over a key with duplicates can legitimately return a
// DIFFERENT set of rows here than pg returns -- the same latitude
// `RETURN n LIMIT 5` without any ORDER BY already has, and which this
// package already serves. What is NOT latitude is the ordering of
// DISTINCT keys, which compareRuntimeNumericOrder reproduces exactly.
//
// DESC is implemented as a plain negation of Compare's numeric result, never
// as "compare normally, but always keep NULL last regardless of direction".
// This is deliberate, not an oversight: value.go's Compare already places a
// JSON null via a pair of symmetric branches (`a == nil -> 1`, `b == nil ->
// -1`), which makes Compare antisymmetric by construction -- negating
// Compare(a, b) is therefore always identical to swapping the operands and
// calling Compare(b, a) again. PostgreSQL's own `ORDER BY x DESC` inverts
// the *whole* comparator this way, null rank included: a null sorts last in
// ASC (the highest jsonb type rank) and therefore FIRST in DESC, not "last
// no matter what". A naive DESC that special-cased null to stay last
// independent of direction would silently disagree with pg here -- exactly
// the corner this comparator is written to get right.
//
// A comparison costs what evaluating the keys on both rows does, and counts
// towards the meter's next check, whose error is latched the same way.
func sortRows(env *Env, meter *workMeter, rows []*Row, outRows [][]OutVal, order []OrderKey, aliasIndex map[string]int) error {
	keySize := 0
	for _, ok := range order {
		keySize += 2 * exprSize(ok.Expr)
	}
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}

	var sortErr error
	sort.SliceStable(idx, func(i, j int) bool {
		if sortErr != nil {
			return false
		}
		a, b := idx[i], idx[j]
		if err := meter.pass(evalUnits(keySize, rows[a])); err != nil {
			sortErr = err
			return false
		}
		for _, ok := range order {
			var (
				c   int
				err error
			)
			switch {
			case ok.Expr != nil:
				// Sort key the projection never outputs: read it off the row.
				av, aPresent, aerr := EvalValue(env, rows[a], ok.Expr)
				bv, bPresent, berr := EvalValue(env, rows[b], ok.Expr)
				if aerr != nil || berr != nil {
					sortErr = ErrUnsupported
					return false
				}
				c, err = compareRuntimeNumericOrder(av, !aPresent, bv, !bPresent)
			case ok.RuntimeNumeric:
				c, err = compareRuntimeNumericOrder(
					resolveOrderValue(aliasIndex, rows[a], outRows[a], ok.Symbol), resolveOrderAbsent(aliasIndex, outRows[a], ok.Symbol),
					resolveOrderValue(aliasIndex, rows[b], outRows[b], ok.Symbol), resolveOrderAbsent(aliasIndex, outRows[b], ok.Symbol))
			default:
				c, err = Compare(
					resolveOrderValue(aliasIndex, rows[a], outRows[a], ok.Symbol),
					resolveOrderValue(aliasIndex, rows[b], outRows[b], ok.Symbol))
			}
			if err != nil {
				sortErr = err
				return false
			}
			if ok.Descending {
				c = -c
			}
			if c != 0 {
				return c < 0
			}
		}
		return false
	})
	if sortErr != nil {
		return sortErr
	}

	sortedRows := make([]*Row, len(rows))
	sortedOut := make([][]OutVal, len(outRows))
	for newPos, oldPos := range idx {
		sortedRows[newPos] = rows[oldPos]
		sortedOut[newPos] = outRows[oldPos]
	}
	copy(rows, sortedRows)
	copy(outRows, sortedOut)
	return nil
}

// applySkipLimit applies q.Skip/q.Limit to rows, in that order, over
// whatever order the pipeline so far produced (sorted, if there was an
// ORDER BY; otherwise this package's own deterministic materialization
// order, standing in for pg's "unspecified without ORDER BY" -- see Query's
// own doc comment on Skip/Limit). Both are always literal, non-negative
// int64s by the time Execute ever sees them (literalNonNegativeInt already
// rejects a negative or non-literal SKIP/LIMIT at plan time); Limit == -1
// means no LIMIT was written at all (unbounded).
func applySkipLimit(rows [][]OutVal, skip, limit int64) [][]OutVal {
	if skip > 0 {
		if skip >= int64(len(rows)) {
			return rows[:0]
		}
		rows = rows[skip:]
	}
	if limit >= 0 && limit < int64(len(rows)) {
		rows = rows[:limit]
	}
	return rows
}

// --- WHERE evaluation with COLLECT-membership interception ------------------

// evalWhereWithMembership is EvalPredicate's boolean-structural recursion,
// reimplemented so that a Comparison (or a Negation wrapping one) matching
// the shape `<bound node var> IN <collect alias>` is answered directly by
// database-id-set lookup instead of falling through to eval.go's generic
// evalIn -- see this file's package doc comment for why that fallthrough is
// unsafe for this one shape. Every other node type delegates to eval.go's own
// unexported leaf-level helpers (which never recurse back into predicate
// evaluation themselves, so there is nothing left for this function to
// intercept beneath them).
func evalWhereWithMembership(env *Env, row *Row, expr cypher.Expression, membership membershipTable) (Tri, error) {
	switch e := expr.(type) {
	case nil:
		return TriNull, nil

	case *cypher.Parenthetical:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		return evalWhereWithMembership(env, row, e.Expression, membership)

	case *cypher.Negation:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		return evalNegationWithMembership(env, row, e.Expression, membership)

	case *cypher.Conjunction:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		result := TriTrue
		for _, sub := range e.GetAll() {
			t, err := evalWhereWithMembership(env, row, sub, membership)
			if err != nil {
				return TriNull, err
			}
			result = result.And(t)
		}
		return result, nil

	case *cypher.Disjunction:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		result := TriFalse
		for _, sub := range e.GetAll() {
			t, err := evalWhereWithMembership(env, row, sub, membership)
			if err != nil {
				return TriNull, err
			}
			result = result.Or(t)
		}
		return result, nil

	case *cypher.ExclusiveDisjunction:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		all := e.GetAll()
		if len(all) == 0 {
			return TriFalse, nil
		}
		result, err := evalWhereWithMembership(env, row, all[0], membership)
		if err != nil {
			return TriNull, err
		}
		for _, sub := range all[1:] {
			t, err := evalWhereWithMembership(env, row, sub, membership)
			if err != nil {
				return TriNull, err
			}
			result = result.Xor(t)
		}
		return result, nil

	case *cypher.Comparison:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		if t, matched := tryMembershipComparison(env, row, e, membership); matched {
			return t, nil
		}
		return evalComparison(env, row, e)

	case *cypher.KindMatcher:
		if e == nil {
			return TriNull, ErrUnsupported
		}
		return evalKindMatcher(env, row, e)

	default:
		// A bare PropertyLookup/Variable/FunctionInvocation/Literal used
		// directly as a conjunct: none of these can contain a nested
		// predicate (they are value expressions, not boolean structure), so
		// there is nothing here a collect-membership comparison could hide
		// inside -- safe to delegate to eval.go's own truthiness rule
		// directly.
		return evalValueTruthiness(env, row, expr)
	}
}

// evalNegationWithMembership mirrors eval.go's evalNegation: the
// collect-membership shape is checked first (a simple Tri.Not() over the
// positive membership answer is correct here, since membership is total --
// never TriNull -- for the one operand shape Plan allows, a bound node
// variable), then evalNegation's own special case,
// evalLegacyNegatedStringPredicate (the same function, so the two cannot
// drift apart; it evaluates through eval.go's leaf-level helpers, which
// cannot themselves contain a nested collect-membership comparison), and
// only then the generic "evaluate positively (through this same recursive
// function, so a deeper nested membership comparison is still intercepted),
// then negate" fallback.
func evalNegationWithMembership(env *Env, row *Row, expr cypher.Expression, membership membershipTable) (Tri, error) {
	if cmp, isCmp := unwrapParens(expr).(*cypher.Comparison); isCmp && cmp != nil {
		if t, matched := tryMembershipComparison(env, row, cmp, membership); matched {
			return t.Not(), nil
		}
	}
	if t, handled, err := evalLegacyNegatedStringPredicate(env, row, expr); handled {
		return t, err
	}

	t, err := evalWhereWithMembership(env, row, expr, membership)
	if err != nil {
		return TriNull, err
	}
	return t.Not(), nil
}

// tryMembershipComparison recognizes expr (after unwrapping parens) as
// `<left> IN <right>` with right a bare Variable naming a bound collect-alias
// membership set and left a bare Variable bound as a node in row -- the one
// shape Plan's checkInOperands allows a collect alias to appear in. matched
// is false for anything else (the caller falls through to ordinary
// evaluation in that case). Per this package's pinned semantics: an empty set
// answers TriFalse (pg's `x = ANY(empty)` is false, never null), and this
// answer is always total (never TriNull) since Plan guarantees left is a
// bound node variable, which -- absent OPTIONAL MATCH -- this package's rows
// always carry.
func tryMembershipComparison(env *Env, row *Row, cmp *cypher.Comparison, membership membershipTable) (Tri, bool) {
	if len(membership) == 0 || cmp == nil || len(cmp.Partials) != 1 || cmp.Partials[0] == nil {
		return TriNull, false
	}
	partial := cmp.Partials[0]
	if partial.Operator != cypher.OperatorIn {
		return TriNull, false
	}
	rv, ok := unwrapParens(partial.Right).(*cypher.Variable)
	if !ok || rv == nil {
		return TriNull, false
	}
	set, isMembership := membership[rv.Symbol]
	if !isMembership {
		return TriNull, false
	}
	lv, ok := unwrapParens(cmp.Left).(*cypher.Variable)
	if !ok || lv == nil {
		return TriNull, false
	}
	nodeID, ok := row.Node(lv.Symbol)
	if !ok {
		// Plan's checkInOperands guarantees the left operand is a bound node
		// variable; reaching here would mean this executor's own row somehow
		// lacks it. Report "not a membership comparison after all" rather
		// than fabricate an answer, so the caller's generic fallback (which
		// will itself fail loudly via ErrUnsupported/evalIn) is what surfaces
		// the inconsistency instead of a silently wrong TriFalse.
		return TriNull, false
	}
	_, in := set[env.Snap.GraphID(nodeID)]
	return boolToTri(in), true
}

// runDistinctStreaming serves `RETURN DISTINCT ...` over a single Part by
// projecting and deduplicating rows AS THEY ARE PRODUCED, rather than
// materializing every matched row and deduplicating at the end. handled is
// false for any shape it does not take, and the caller proceeds unchanged.
//
// The shape this exists for is `MATCH (u:User) RETURN DISTINCT u.enabled
// LIMIT 1000`. Every row has to be seen before the answer is known, so the
// ordinary path materializes one row per User -- hundreds of thousands of
// them, past Budgets.MaxRows -- and declinesOnRowBudget used to recognize
// that in advance and delegate to PostgreSQL rather than spend the scan
// discovering it. But the quantity MaxRows is meant to bound is the ANSWER,
// and the answer here is two rows. Streaming makes the two quantities agree:
// the scan still visits every candidate and still pays MaxWork for each, and
// the row budget is charged per DISTINCT output tuple, which is what the
// caller actually receives.
//
// Under a LIMIT it additionally stops early -- once SKIP+LIMIT distinct
// tuples exist, no later row can change the result, which is exactly the
// early termination limitTarget has to refuse for DISTINCT on the
// pre-projection driver (two different matched rows can project to the same
// tuple, so that driver cannot count what it has).
//
// ORDER BY is excluded: sorting decides WHICH rows a LIMIT keeps, so an
// early stop could keep the wrong ones. Aggregates and WITH are excluded
// because they collapse rows on their own terms, and OPTIONAL MATCH because
// the chunked driver bypasses the left join.
func runDistinctStreaming(env *Env, q *Query, meter *workMeter) (*ResultSet, bool, error) {
	if len(q.Parts) != 1 || !q.Returning.Distinct || len(q.Order) > 0 {
		return nil, false, nil
	}
	if q.ReturnGroup != nil {
		return nil, false, nil
	}
	part := &q.Parts[0]
	if part.With != nil || part.Optional != nil {
		return nil, false, nil
	}
	if partCannotMatch(env, part) {
		return &ResultSet{Keys: projectionKeys(q.Returning, env.Dialect)}, true, nil
	}
	comp, anchor, ok := limitEligibleComponent(env, meter, part)
	if !ok {
		return nil, false, nil
	}

	// -1 means "no early stop": stream anyway, because the row-budget saving
	// stands on its own even when every candidate has to be visited.
	target := int64(-1)
	if q.Limit >= 0 {
		target = q.Skip + q.Limit
	}

	seen := make(map[string]struct{})
	var outRows [][]OutVal
	done := false

	// A DISTINCT projection over a wide scan sees far more duplicates than
	// distinct tuples -- two values across two hundred thousand users, for the
	// shape this exists for -- so the per-row path allocates nothing. The
	// projection lands in a scratch slice, and its key is built into a reused
	// buffer that Go looks up in the map without copying (m[string(b)] is
	// allocation-free). Only a genuinely NEW tuple is copied out and kept.
	scratch := make([]OutVal, len(q.Returning.Items))
	var keyBuf []byte
	projSize := projectionSize(q.Returning)

	emit := func(rows []*Row) error {
		for _, r := range rows {
			if err := meter.pass(evalUnits(projSize, r)); err != nil {
				return err
			}
			if err := projectRowInto(env, q.Returning, r, scratch); err != nil {
				return err
			}
			keyBuf = keyBuf[:0]
			for _, v := range scratch {
				keyBuf = appendOutValKey(env, keyBuf, v)
			}
			if _, dup := seen[string(keyBuf)]; dup {
				continue
			}
			out := make([]OutVal, len(scratch))
			copy(out, scratch)
			seen[string(keyBuf)] = struct{}{}
			// Charged per DISTINCT tuple: this is the "final result" MaxRows
			// bounds, and the duplicates never become result rows.
			if err := meter.addFinalRow(); err != nil {
				return err
			}
			outRows = append(outRows, out)
			if err := meter.holdBytes(outRowBytes(out) + mapEntryBytes + int64(len(keyBuf))); err != nil {
				return err
			}
			if target >= 0 && int64(len(outRows)) >= target {
				done = true
				return nil
			}
		}
		return nil
	}

	chunk := make([]*Row, 0, limitChunk)
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		rows, err := runComponentFrom(env, meter, part, comp, chunk)
		chunk = chunk[:0]
		if err != nil {
			return err
		}
		rows, err = filterRows(env, meter, rows, part.Where, nil)
		if err != nil {
			return err
		}
		return emit(rows)
	}

	hint := hintForAnchor(env, part, comp.stepIdxs, anchor)

	// With no steps to expand, each candidate IS the row: it is projected and
	// dropped before the next one arrives, so one row is reused for all of
	// them rather than allocating one per node of the scanned kind.
	var reuse *Row
	// one backs the single-row slice handed to emit below. It belongs to this
	// call, not to the package: queries run concurrently, and a shared buffer
	// here would be a data race between them.
	var one [1]*Row
	whereSize := 0
	if len(comp.stepIdxs) == 0 {
		reuse = NewRow()
		whereSize = exprSize(part.Where)
	}
	scanErr := scanAnchorVisitReusing(env, meter, anchor, part.Nodes[anchor], hint, reuse, func(r *Row) error {
		if reuse != nil {
			// Straight through: no chunk to accumulate, and nothing retains r.
			//
			// Part.Where still applies, exactly as flush applies it to a
			// chunk: pushdown folds a conjunct into a candidate source only
			// when it touches a pattern symbol, so one that touches none
			// (`WHERE 1 = 2`, `WHERE false`) survives ONLY here. Skipping it
			// emitted every scanned candidate where pg returns nothing.
			// Evaluated directly rather than through filterRows, which would
			// allocate a result slice per candidate on this allocation-free
			// path.
			if part.Where != nil {
				if err := meter.pass(evalUnits(whereSize, r)); err != nil {
					return err
				}
				t, err := EvalPredicate(env, r, part.Where)
				if err != nil {
					return err
				}
				if t != TriTrue {
					return nil
				}
			}
			one[0] = r
			if err := emit(one[:]); err != nil {
				return err
			}
			if done {
				return errStopScan
			}
			return nil
		}
		chunk = append(chunk, r)
		if len(chunk) < limitChunk {
			return nil
		}
		if err := flush(); err != nil {
			return err
		}
		if done {
			return errStopScan
		}
		return nil
	})
	if scanErr != nil && scanErr != errStopScan {
		return nil, true, scanErr
	}
	if !done {
		if err := flush(); err != nil {
			return nil, true, err
		}
	}

	if err := meter.check(); err != nil {
		return nil, true, err
	}
	return &ResultSet{
		Keys: projectionKeys(q.Returning, env.Dialect),
		Rows: applySkipLimit(outRows, q.Skip, q.Limit),
	}, true, nil
}

// runKindCount answers `MATCH (u:Kind) RETURN COUNT(u)` from the kind
// bitmap's own population, materializing no rows. handled is false for any
// other shape.
//
// The query asks how many nodes carry a kind, and that is a number the
// snapshot already maintains -- NodesOfKind returns a bitmap whose Count is
// exact, including an overlay's additions and tombstones (buildKindBitmap
// resolves both). Answering it by binding a row per node and counting the
// rows cost 63ms on the benchmark graph's users, against a PostgreSQL index
// scan's 85ms, for an answer that is one integer.
//
// Deliberately narrow. It requires a single Part with no pattern steps, one
// symbol constrained by kinds ALONE -- no predicates, ids or objectid anchor,
// any of which would make the bitmap's population the wrong number -- and a
// RETURN of exactly one ungrouped, non-DISTINCT COUNT of that symbol. A
// COUNT(*) is excluded too: it counts ROWS, which is the same thing only for
// this shape, and reading it as such elsewhere would be a silent wrong
// answer.
func runKindCount(env *Env, q *Query) (*ResultSet, bool) {
	if len(q.Parts) != 1 || q.ReturnGroup == nil || len(q.Order) > 0 {
		return nil, false
	}
	g := q.ReturnGroup
	if len(g.GroupKeys) != 0 || len(g.Aggregates) != 1 || len(g.Constants) != 0 || len(g.Computed) != 0 {
		return nil, false
	}
	agg := g.Aggregates[0].Count
	if agg == nil || agg.Star || agg.Distinct || agg.Sym == "" {
		return nil, false
	}
	part := &q.Parts[0]
	if len(part.Chains) != 0 || len(part.Nodes) != 1 || part.Where != nil ||
		part.Optional != nil || part.With != nil {
		return nil, false
	}
	nc, ok := part.Nodes[agg.Sym]
	if !ok || nc == nil || len(nc.Kinds) == 0 || len(nc.Predicates) > 0 ||
		len(nc.IDs) > 0 || nc.ObjectIDAnchor != nil || nc.PropIndexed {
		return nil, false
	}
	// A multi-kind constraint is an AND across bitmaps, which smallestKind
	// Bitmap does not intersect -- its population would be an over-count.
	if len(nc.Kinds) != 1 {
		return nil, false
	}

	n := float64(env.Snap.NodesOfKind(nc.Kinds[0]).Count())
	rows := applySkipLimit([][]OutVal{{{Kind: OutScalar, Scalar: n}}}, q.Skip, q.Limit)
	return &ResultSet{Keys: projectionKeys(q.Returning, env.Dialect), Rows: rows}, true
}

// seedOptionalPart returns opt with each shared symbol restricted to the
// nodes the mandatory rows actually bound it to, so the OPTIONAL MATCH is
// matched outward from those nodes instead of across the whole graph.
//
// Without it the optional pattern ran uncorrelated and was hash-joined
// afterwards. `MATCH (u:User) WHERE u.admincount = true OPTIONAL MATCH
// (u)-[:MemberOf]->(g:Group)` resolved its mandatory side to eight users in
// 0.06ms, then matched every User-MemberOf-Group edge in the graph to find
// the handful belonging to them: 89ms, against 0.07ms for the identical
// pattern written as a plain MATCH -- and slower than PostgreSQL, which
// correlates the join.
//
// The restriction is exact for this join: an optional row can only pair with
// a mandatory row that bound the shared symbol to the same node, so a node no
// mandatory row bound can contribute nothing. The hash join in
// leftJoinOptional still runs over what comes back, so correctness does not
// depend on the planner choosing the seeded symbol as its anchor -- only the
// speed does, and a candidate list this small is what the anchor chooser
// prices cheapest.
//
// opt itself is never modified: NodeConstraints are read-only once planned,
// and the same Part serves every later execution of the query.
//
// Its caller holds what the ids take.
func seedOptionalPart(meter *workMeter, opt *Part, shared []string, rows []*Row) (*Part, error) {
	if opt == nil || len(shared) == 0 || len(rows) == 0 {
		return opt, nil
	}
	seeded := *opt
	seeded.Nodes = make(map[string]*NodeConstraint, len(opt.Nodes))
	for k, v := range opt.Nodes {
		seeded.Nodes[k] = v
	}
	changed := false
	for _, sym := range shared {
		seen := make(map[snapshot.NodeID]struct{})
		ids := make([]snapshot.NodeID, 0, len(rows))
		bound := true
		for _, r := range rows {
			if err := meter.pass(scanUnits(1, r.bindings())); err != nil {
				return nil, err
			}
			id, ok := r.Node(sym)
			if !ok {
				// A shared symbol some row leaves unbound: nothing safe to
				// restrict it to, so leave this symbol unseeded.
				bound = false
				break
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
		if !bound {
			continue
		}
		slices.Sort(ids)

		var nc NodeConstraint
		if orig := opt.Nodes[sym]; orig != nil {
			nc = *orig
		}
		if nc.PropIndexed {
			// Already narrowed by a predicate of its own: the seed can only
			// narrow further, never widen past what that predicate allows.
			ids = intersectNodeIDs(nc.PropCandidates, ids)
		}
		nc.PropCandidates, nc.PropIndexed = ids, true
		seeded.Nodes[sym] = &nc
		changed = true
	}
	if !changed {
		return opt, nil
	}
	return &seeded, nil
}

// intersectNodeIDs returns the ids present in both a and b, ascending. b must
// be ascending; a is copied and sorted, since a plan-time candidate list makes
// no ordering promise.
func intersectNodeIDs(a, b []snapshot.NodeID) []snapshot.NodeID {
	sa := append([]snapshot.NodeID(nil), a...)
	sort.Slice(sa, func(i, j int) bool { return sa[i] < sa[j] })
	out := make([]snapshot.NodeID, 0, len(b))
	i, j := 0, 0
	for i < len(sa) && j < len(b) {
		switch {
		case sa[i] < b[j]:
			i++
		case b[j] < sa[i]:
			j++
		default:
			out = append(out, sa[i])
			i++
			j++
		}
	}
	return out
}
