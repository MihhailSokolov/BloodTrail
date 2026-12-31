// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"maps"
	"strings"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql/optimize"
	"github.com/specterops/dawgs/cypher/models/walk"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// translationGapDiverges reports whether the running dawgs puts one of the
// query's WHERE conditions where PostgreSQL answers it differently from the
// Cypher the engine evaluates, or refuses the statement. The engine declines
// such a query rather than model the misplaced condition. Each rule below
// says what dawgs' SQL does, and where the rule declines more than it must;
// all were checked against PostgreSQL's answers under dawgs v0.8.0, v0.9.3
// and v1.0.2.
//
// They come from how dawgs places conditions. It splits a WHERE at its
// top-level AND, never inside parentheses, and applies each conjunct in the
// first step of the clause's patterns at which every variable the conjunct
// names is bound. Three kinds wait longer: a conjunct over both ends of a
// variable-length step, for the SELECT around the recursive CTE; one over
// both ends of a shortest path, for a SELECT after the search; and one that
// holds a pattern predicate, until the clause's patterns are done. Conjuncts
// that name the same variables are merged into one condition, so all of them
// wait when one does. The steps count in the order dawgs walks them, which can
// be the reverse of the written one (gapClause.reversed). And after a WHERE
// with a top-level OR, dawgs v0.x no longer splits (wholeWheres).
//
// A clause the rules cannot read is declined. stages holds the clauses in the
// order dawgs translates them (translationOrder).
func translationGapDiverges(stages []queryStage, d dialect.Dialect) bool {
	whole := wholeWheres(stages, d)
	known := map[string]bool{}    // every binding made so far
	entities := map[string]bool{} // the nodes and relationships among them
	for _, st := range stages {
		filtered := stageFilteredVariables(st)
		idOnly := nodesReadByIDAlone(st)
		carried := map[string]bool{} // the idOnly nodes an earlier clause bound
		pending := false
		for _, rc := range st.reading {
			if rc == nil || rc.Match == nil {
				continue
			}
			clause, ok := readGapClause(rc.Match, whole[rc.Match])
			if !ok {
				return true
			}
			for _, order := range []gapClause{clause, clause.reversed(known)} {
				if conjunctMovesIntoPredicate(order) ||
					searchEndUnfiltered(order) ||
					endFilterWaits(order, d) ||
					boundRootReversed(order, known, filtered) ||
					endsAndEarlierNodeCompared(order, entities, d) ||
					secondSuffixNodeCompared(order, entities, d) ||
					nullFilterReversed(order) ||
					d == dialect.V1 && idComparedAfterItsStep(order, known) {
					return true
				}
			}
			if d == dialect.V1 && carriedIDInList(clause, carried) {
				return true
			}
			for name := range clause.bound {
				if idOnly[name] && !known[name] {
					carried[name] = true
				}
			}
			pending = pending || clause.leavesConjunct()
			for _, part := range rc.Match.Pattern {
				declarePatternBindings(part, known)
				declarePatternBindings(part, entities)
				delete(entities, patternSymbol(part.Variable))
			}
		}
		if st.with != nil {
			if pending && collects(st.with) {
				return true
			}
			entities = carriedEntities(st.with, entities)
			known = withOutputBindings(st.with, known)
		}
	}
	return false
}

// translationOrder returns the query's stages with their MATCH clauses in the
// order dawgs v0.x translates them. Its optimizer moves the most selective of
// a run of MATCH clauses to the front, as far as the variables they share
// allow (ConservativePatternReorderingRule, optimize/reordering.go), and two
// of its habits depend on the order: a top-level OR changes how it splits the
// WHEREs after it (wholeWheres) and where it casts a property in them
// (legacyWheresCast). The rule itself is run, on a copy of the query, rather
// than modelled. dawgs v1.0 has the same rule, but no such habit, and a clause
// never moves ahead of one that binds a variable it names, so the written
// order does there. ok is false when the rule fails.
func translationOrder(q *cypher.RegularQuery, stages []queryStage, d dialect.Dialect) (_ []queryStage, ok bool) {
	several := false
	for _, st := range stages {
		several = several || len(st.reading) > 1
	}
	if d != dialect.Legacy || !several {
		return stages, true
	}
	plan := optimize.Plan{Query: q, Analysis: optimize.Analyze(q)}
	moved, err := optimize.ConservativePatternReorderingRule{}.Apply(&plan)
	if err != nil {
		return nil, false
	}
	if !moved {
		return stages, true
	}
	return planStages(plan.Query.SingleQuery)
}

// wholeWheres returns the MATCH clauses whose WHERE dawgs v0.x takes as one
// condition, its top-level AND included. Its expression tree counts the ORs it
// is inside of and splits an AND only outside all of them, but a top-level OR
// never leaves the count (ConstrainDisjointOperandPair returns before
// disjunctionDepth is lowered). So `WHERE x.v = 1 OR x.v = 2` keeps every AND
// of the later clauses whole. A top-level AND that comes first prevents it: an
// OR after it is counted down again. dawgs v1.0 has no such count.
func wholeWheres(stages []queryStage, d dialect.Dialect) map[*cypher.Match]bool {
	whole := map[*cypher.Match]bool{}
	if d != dialect.Legacy {
		return whole
	}
	splits, joins := false, false
	read := func(where *cypher.Where) {
		if where == nil || splits || joins {
			return
		}
		for _, expr := range where.GetAll() {
			switch expr.(type) {
			case *cypher.Conjunction:
				splits = splits || !joins
			case *cypher.Disjunction:
				joins = joins || !splits
			}
		}
	}
	for _, st := range stages {
		for _, rc := range st.reading {
			if rc != nil && rc.Match != nil {
				whole[rc.Match] = joins
				read(rc.Match.Where)
			}
		}
		if st.with != nil {
			read(st.with.Where)
		}
	}
	return whole
}

// gapClause is a MATCH clause as the rules of this file read it.
type gapClause struct {
	optional  bool
	parts     []gapPart
	conjuncts []gapConjunct
	terms     []cypher.Expression // the operands of the WHERE's top-level AND
	bound     map[string]bool     // every binding the clause makes
}

// gapPart is one pattern of a clause: its first node and its steps, of which
// a pattern of one node has none.
type gapPart struct {
	pattern  *cypher.PatternPart
	node     *cypher.NodePattern
	steps    []gapStep
	shortest bool
}

// gapStep is one relationship of a pattern with the nodes on either side, in
// the pattern's order. expansion marks a range dawgs walks with a recursive CTE.
type gapStep struct {
	left, right *cypher.NodePattern
	rel         *cypher.RelationshipPattern
	expansion   bool
}

func (s gapStep) symbols() (left, rel, right string) {
	return patternSymbol(s.left.Variable), patternSymbol(s.rel.Variable), patternSymbol(s.right.Variable)
}

// gapConjunct is one operand of a WHERE's top-level AND, or all of the WHERE
// where dawgs does not split it (wholeWheres). names holds the
// variables dawgs sees it name (translatedNames), without those only a pattern
// predicate in it names. predicate marks one that holds a pattern predicate,
// and waits one that is applied at the end of the clause because of one: its
// own, or that of a conjunct with the same names.
type gapConjunct struct {
	expr             cypher.Expression
	names            map[string]bool
	predicate, waits bool
}

// readGapClause reads a MATCH clause, whole if dawgs does not split its WHERE
// (wholeWheres); ok is false when it cannot.
func readGapClause(m *cypher.Match, whole bool) (clause gapClause, ok bool) {
	clause = gapClause{optional: m.Optional, bound: clauseBindings(m)}
	for _, pattern := range m.Pattern {
		if pattern == nil || len(pattern.PatternElements) == 0 {
			return clause, false
		}
		part := gapPart{pattern: pattern, shortest: pattern.ShortestPathPattern || pattern.AllShortestPathsPattern}
		if part.node, ok = pattern.PatternElements[0].AsNodePattern(); !ok || part.node == nil {
			return clause, false
		}
		left := part.node
		for i := 1; i+1 < len(pattern.PatternElements); i += 2 {
			rel, relOK := pattern.PatternElements[i].AsRelationshipPattern()
			right, rightOK := pattern.PatternElements[i+1].AsNodePattern()
			if !relOK || !rightOK || rel == nil || right == nil {
				return clause, false
			}
			expansion := rel.Range != nil && (m.Optional || part.shortest || !shortExactRange(rel))
			part.steps = append(part.steps, gapStep{left, right, rel, expansion})
			left = right
		}
		clause.parts = append(clause.parts, part)
	}

	var split func(cypher.Expression)
	split = func(expr cypher.Expression) {
		if conj, isAnd := expr.(*cypher.Conjunction); isAnd && conj != nil {
			for _, sub := range conj.GetAll() {
				split(sub)
			}
			return
		}
		clause.terms = append(clause.terms, expr)
	}
	var conditions []cypher.Expression
	if m.Where != nil {
		conditions = m.Where.GetAll()
	}
	for _, expr := range conditions {
		split(expr)
	}
	if !whole {
		conditions = clause.terms
	}
	ok = true
	for _, expr := range conditions {
		names, read := translatedNames(expr)
		ok = ok && read
		predicate := holds[*cypher.PatternPredicate](expr)
		clause.conjuncts = append(clause.conjuncts, gapConjunct{expr, names, predicate, predicate})
	}
	for i := range clause.conjuncts {
		for _, other := range clause.conjuncts {
			if other.predicate && maps.Equal(other.names, clause.conjuncts[i].names) {
				clause.conjuncts[i].waits = true
			}
		}
	}
	return clause, ok
}

// mayReverse reports whether dawgs may walk a pattern from its last node
// (inboundTraversalReversalCandidate, optimize/direction.go): two or more
// steps, the first a directed range without an upper bound or a variable, from
// a node that is not bound yet, to a last node with an inline map or a
// comparison of its own. dawgs also wants that node to be filtered as well as
// the first one; the rules look at both orders instead of weighing the two.
func (c gapClause) mayReverse(part gapPart, known map[string]bool) bool {
	if c.optional || part.shortest || len(part.steps) < 2 {
		return false
	}
	first, last := part.steps[0].rel, part.steps[len(part.steps)-1].right
	return first.Range != nil && first.Range.EndIndex == nil && first.Direction != graph.DirectionBoth &&
		first.Variable == nil && !known[patternSymbol(part.node.Variable)] &&
		(last.Properties != nil || c.compares(patternSymbol(last.Variable)))
}

// reversed returns the clause with the patterns turned around that mayReverse
// picks.
func (c gapClause) reversed(known map[string]bool) gapClause {
	parts := make([]gapPart, len(c.parts))
	copy(parts, c.parts)
	for i, part := range parts {
		if !c.mayReverse(part, known) {
			continue
		}
		parts[i].node, parts[i].steps = part.steps[len(part.steps)-1].right, nil
		for j := len(part.steps) - 1; j >= 0; j-- {
			step := part.steps[j]
			parts[i].steps = append(parts[i].steps, gapStep{step.right, step.left, step.rel, step.expansion})
		}
	}
	c.parts = parts
	return c
}

// compares reports whether an operand of the WHERE's top-level AND is a
// comparison that names sym alone.
func (c gapClause) compares(sym string) bool {
	for _, term := range c.terms {
		if _, ok := term.(*cypher.Comparison); ok {
			if names, _ := variableReferences(term); len(names) == 1 && names[sym] {
				return true
			}
		}
	}
	return false
}

// translatedNames returns the variables expr names in dawgs' SQL: those of
// variableReferences, except where a variable stands only left of an `IN []`,
// which dawgs writes as the constant false. ok is false when expr cannot be
// walked.
func translatedNames(expr cypher.Expression) (names map[string]bool, ok bool) {
	names, ok = variableReferences(expr)
	uses := map[string]int{}
	ok = visit(expr, func(v *cypher.Variable) { uses[v.Symbol]++ }) && ok
	visit(expr, func(cmp *cypher.Comparison) {
		if len(cmp.Partials) != 1 || cmp.Partials[0].Operator != cypher.OperatorIn {
			return
		}
		if list, isList := unwrapParens(cmp.Partials[0].Right).(*cypher.ListLiteral); isList && list != nil && len(*list) == 0 {
			visit(cmp.Left, func(v *cypher.Variable) { uses[v.Symbol]-- })
		}
	})
	for name := range names {
		if uses[name] <= 0 {
			delete(names, name)
		}
	}
	return names, ok
}

// shortExactRange reports a range dawgs turns into one or two fixed steps
// outside shortest paths and OPTIONAL MATCH: `*1..1` or `*2..2`, directed,
// without a relationship variable (exactRangeExpansionCandidate,
// optimize/lowering_plan.go).
func shortExactRange(rel *cypher.RelationshipPattern) bool {
	return exactRange(rel.Range) && (*rel.Range.StartIndex == 1 || *rel.Range.StartIndex == 2) &&
		rel.Direction != graph.DirectionBoth && rel.Variable == nil
}

// filters reports whether the clause gives the node a filter dawgs applies to
// it alone where the node is read: a label, an inline map or a conjunct over
// just that node.
func (c gapClause) filters(node *cypher.NodePattern) bool {
	if len(node.Kinds) > 0 || node.Properties != nil {
		return true
	}
	sym := patternSymbol(node.Variable)
	for _, conj := range c.conjuncts {
		if !conj.waits && len(conj.names) == 1 && conj.names[sym] {
			return true
		}
	}
	return false
}

// conjunctMovesIntoPredicate: each pattern predicate becomes a subquery,
// built once the clause's patterns are done, and a subquery takes in every
// conjunct whose own predicates are built already. Under a NOT or an OR the
// conjunct no longer filters: `(n.v = 5 OR (n)-[:A]->()) AND NOT
// (n)-[:B]->()` keeps a row unless it has a B edge AND passes the first
// conjunct. Conjuncts that name the same variables outside their predicates
// are one condition to dawgs and stay together, so `(n)-->() AND NOT
// (n)-[:B]->()` holds. Wider than it must be: where the predicate that takes
// the conjunct in is itself ANDed into the WHERE, or is lowered without a
// subquery, the answer is the same.
func conjunctMovesIntoPredicate(clause gapClause) bool {
	var first map[string]bool
	for _, conj := range clause.conjuncts {
		if !conj.predicate {
			continue
		}
		if first == nil {
			first = conj.names
		} else if !maps.Equal(first, conj.names) {
			return true
		}
	}
	return false
}

// searchEndUnfiltered: a shortest path is searched with the filters dawgs has
// for each end alone, and without one on the second-written end the search
// misses paths (finalizeShortestPaths). The planner takes more for such a
// filter than dawgs does: a conjunct that waits, as `(b)-[:R]->()` and any
// `b.v = 1` beside `(b.v = 2 OR (b)-[:R]->())`; one that names nothing, as
// `NOT b.v IN []`; and what an AND in parentheses says about b, as in
// `(a:A AND b:B)`, which is one conjunct over both ends.
func searchEndUnfiltered(clause gapClause) bool {
	for _, part := range clause.parts {
		if part.shortest && len(part.steps) > 0 && !clause.filters(part.steps[len(part.steps)-1].right) {
			return true
		}
	}
	return false
}

// endFilterWaits: `shortestPath((a:A)-[*]->(b:B)) WHERE (a.v = 1 AND b.v =
// 2)`. The planner filters both ends before the search, dawgs its result, so
// PostgreSQL searches from more nodes. If one of them can be both ends it
// raises 22023, unless the clause also says `a <> b`. And v0.x's
// allShortestPaths stops at the overall shortest length, which `a <> b` does
// not change. The error is the same for a condition on one end that waits
// because of a pattern predicate, and for two pattern predicates, one on each
// end (the search itself allows for one); how those change the length of
// v0.x's allShortestPaths is not this rule's to decide. Wider than it must
// be: the ends often share no node, both predicates can be about one end, and
// a pair that passes at the shortest length is found either way.
func endFilterWaits(clause gapClause, d dialect.Dialect) bool {
	for _, part := range clause.parts {
		if !part.shortest {
			continue
		}
		overall := d == dialect.Legacy && part.pattern.AllShortestPathsPattern
		for _, step := range part.steps {
			left, _, right := step.symbols()
			unequal, predicates := false, 0
			for _, conj := range clause.conjuncts {
				terms := flattenTopLevelConjuncts(conj.expr)
				unequal = unequal || hasEndpointInequality(terms, left, right)
				for _, term := range terms {
					if holds[*cypher.PatternPredicate](term) {
						predicates++
					}
				}
			}
			if predicates > 1 && !overall && !unequal {
				return true
			}
			for _, conj := range clause.conjuncts {
				if !conj.names[left] && !conj.names[right] {
					continue
				}
				_, isAnd := unwrapParens(conj.expr).(*cypher.Conjunction)
				if isAnd && len(conj.names) > 1 && (overall || !unequal) ||
					conj.waits && (isAnd || !conj.predicate) && !overall && !unequal {
					return true
				}
			}
		}
	}
	return false
}

// boundRootReversed: `MATCH (b) MATCH (b)-[*]->(c:C) WHERE c.v = 2 AND b.v =
// 1`. A pattern of one variable-length step from a bound node to a new one
// that has an inline map, or a label and a condition, is walked from the new
// node (boundLeftExpansionDirectionDecisionForStep, optimize/
// lowering_plan.go). A conjunct over earlier bindings, or over none, then
// makes the recursive CTE join b where the walk arrives, as `(s0.n0).id`, and
// s0 is not visible in there: "missing FROM-clause entry" (42P01). Only the
// clause's first pattern takes such conjuncts, and an OPTIONAL MATCH is never
// reversed. A path or relationship variable, or a label on the bound node,
// keeps the written direction. A label or map on an earlier node in a later
// pattern of the clause is such a condition too: `MATCH (a) MATCH (b) MATCH
// (b)-[*]->(c:C), (a:A)-->(d) WHERE c.v = 2`. Wider than it must be: dawgs also
// keeps the written direction for a bound node pinned by objectid.
func boundRootReversed(clause gapClause, known, filtered map[string]bool) bool {
	if clause.optional || len(clause.parts) == 0 {
		return false
	}
	part := clause.parts[0]
	if part.shortest || part.pattern.Variable != nil || len(part.steps) != 1 {
		return false
	}
	step := part.steps[0]
	root, _, end := step.symbols()
	if !step.expansion || step.rel.Variable != nil || step.rel.Direction == graph.DirectionBoth ||
		!known[root] || known[end] || root == end ||
		len(step.left.Kinds) > 0 || step.left.Properties != nil {
		return false
	}
	if step.right.Properties == nil && (len(step.right.Kinds) == 0 || !filtered[end]) {
		return false
	}
	for _, conj := range clause.conjuncts {
		if !conj.predicate && covers(known, conj.names) {
			return true
		}
	}
	for _, later := range clause.parts[1:] {
		nodes := []*cypher.NodePattern{later.node}
		for _, step := range later.steps {
			nodes = append(nodes, step.right)
		}
		for _, node := range nodes {
			if known[patternSymbol(node.Variable)] && (len(node.Kinds) > 0 || node.Properties != nil) {
				return true
			}
		}
	}
	return false
}

// endsAndEarlierNodeCompared: `(a)-->(b)-[*]->(c) WHERE a.v = 1 OR b.v = 2 OR
// c.v = 3`. The conjunct waits for the SELECT around the walk, which joins
// the walk's two ends as n1 and n2; a is a column of the earlier frame there,
// but the conjunct still names it n0: 42P01. dawgs v1.0 applies the conjunct
// at a fixed step that follows, if there is one, and v0.x drops it there
// (expansionSuffixDiverges). One that also names something the clause binds
// later is applied later.
func endsAndEarlierNodeCompared(clause gapClause, entities map[string]bool, d dialect.Dialect) bool {
	before := maps.Clone(entities)
	for _, part := range clause.parts {
		for i, step := range part.steps {
			left, rel, right := step.symbols()
			appliedNext := d == dialect.V1 && i+1 < len(part.steps) && !part.steps[i+1].expansion
			if step.expansion && !part.shortest && left != "" && right != "" && !before[right] && !appliedNext {
				for _, conj := range clause.conjuncts {
					if conj.predicate || !conj.names[left] || !conj.names[right] {
						continue
					}
					earlier, later := false, false
					for name := range conj.names {
						if name == left || name == right || name == rel {
							continue
						}
						earlier = earlier || before[name]
						later = later || clause.bound[name] && !before[name]
					}
					if earlier && !later {
						return true
					}
				}
			}
			bind(before, left, rel, right)
		}
		bind(before, patternSymbol(part.node.Variable))
	}
	return false
}

// secondSuffixNodeCompared: `(a)-[*]->(b)-->(c)-->(d) WHERE d <> a`. dawgs
// checks the fixed steps after a variable-length one ahead of time, with an
// `exists (...)` inside the walk, and puts the conditions on their nodes in
// it. One that compares d with anything but d's own relationship names a
// frame that does not exist yet: 42P01. dawgs v1.0 does so for a suffix of
// exactly two directed steps, v0.x for two or more; the suffix ends at a
// step with a range or without a direction. Wider than it must be: a
// condition over d and b alone is placed right in some patterns.
func secondSuffixNodeCompared(clause gapClause, entities map[string]bool, d dialect.Dialect) bool {
	before := maps.Clone(entities)
	for _, part := range clause.parts {
		bind(before, patternSymbol(part.node.Variable))
		for i, step := range part.steps {
			_, rel, right := step.symbols()
			bind(before, rel, right)
			if !step.expansion || part.shortest {
				continue
			}
			length := 0
			for _, next := range part.steps[i+1:] {
				if next.rel.Range != nil || next.rel.Direction == graph.DirectionBoth {
					break
				}
				length++
			}
			if length < 2 || length > 2 && d == dialect.V1 {
				continue
			}
			reached := maps.Clone(before)
			for j, next := range part.steps[i+1 : i+1+length] {
				_, rel, far := next.symbols()
				fresh := far != "" && !reached[far]
				bind(reached, rel, far)
				if j == 0 || !fresh {
					continue
				}
				for _, conj := range clause.conjuncts {
					if conj.predicate || !conj.names[far] {
						continue
					}
					compared, later := false, false
					for name := range conj.names {
						compared = compared || name != far && name != rel
						later = later || clause.bound[name] && !reached[name]
					}
					if compared && !later {
						return true
					}
				}
			}
		}
	}
	return false
}

// idComparedAfterItsStep (dialect.V1): in an ordered comparison with a
// property, or any comparison with a coalesce() of one, dawgs v1.0 writes
// id(a) as `to_jsonb((n0.id)::int8)`, and its rewrite of earlier columns does
// not look inside the cast. That holds in the step
// that reads a from the node or edge table. Applied anywhere else, where a is
// `(s0.n0).id`, the condition names a table that is not there: 42P01. Any
// arithmetic (`id(a) + 1`) is rewritten, and so is dawgs v0.x's plain
// `(...)::int8 > n0.id`. Wider than it must be: `(b)-[*]->(a) WHERE a.v >
// id(a)` with a bound earlier is answered.
func idComparedAfterItsStep(clause gapClause, known map[string]bool) bool {
	for _, conj := range clause.conjuncts {
		ids := idsComparedWithProperties(conj.expr)
		if len(ids) > 0 && (conj.waits || !covers(clause.readWhereApplied(conj.names, known), ids)) {
			return true
		}
	}
	return false
}

// readWhereApplied returns the bindings that are read from the node and edge
// tables where dawgs applies a conjunct over names that does not wait
// (translationGapDiverges). known holds the bindings made before the clause.
func (c gapClause) readWhereApplied(names, known map[string]bool) map[string]bool {
	bound := maps.Clone(known)
	for _, part := range c.parts {
		read := map[string]bool{}
		add := func(syms ...string) {
			for _, sym := range syms {
				if sym != "" && !bound[sym] {
					bound[sym], read[sym] = true, true
				}
			}
		}
		add(patternSymbol(part.node.Variable))
		if len(part.steps) == 0 && covers(bound, names) {
			return read
		}
		for i, step := range part.steps {
			left, rel, right := step.symbols()
			bothEnds := names[left] && names[right] && left != right && !bound[right]
			if step.rel.Range != nil && !step.expansion && *step.rel.Range.StartIndex == 2 {
				// Two fixed steps, the first ending at a node of dawgs' own.
				if covers(bound, names) {
					return read
				}
				read = map[string]bool{}
			}
			add(rel, right)
			if covers(bound, names) {
				if !step.expansion || !bothEnds {
					return read
				}
				if part.shortest || i+1 < len(part.steps) {
					return nil
				}
				return map[string]bool{left: true, right: true}
			}
			read = map[string]bool{}
		}
	}
	return nil
}

// idsComparedWithProperties returns the variables x whose bare id(x) expr
// compares with a property or with a coalesce() that holds one. IN and the
// text operators write no such cast. Neither do `=` and `<>` with a property
// itself, which other rules decline (equalityShapeServed).
func idsComparedWithProperties(expr cypher.Expression) map[string]bool {
	ids := map[string]bool{}
	compared := func(op cypher.Operator, id, other cypher.Expression) {
		switch op {
		case cypher.OperatorEquals, cypher.OperatorNotEquals,
			cypher.OperatorLessThan, cypher.OperatorLessThanOrEqualTo,
			cypher.OperatorGreaterThan, cypher.OperatorGreaterThanOrEqualTo:
		default:
			return
		}
		call, ok := unwrapParens(id).(*cypher.FunctionInvocation)
		if !ok || call == nil || !strings.EqualFold(call.Name, cypher.IdentityFunction) || len(call.Arguments) != 1 {
			return
		}
		switch operand := unwrapParens(other).(type) {
		case *cypher.PropertyLookup:
		case *cypher.FunctionInvocation:
			if !strings.EqualFold(operand.Name, cypher.CoalesceFunction) || !holds[*cypher.PropertyLookup](operand) {
				return
			}
		default:
			return
		}
		if v, ok := unwrapParens(call.Arguments[0]).(*cypher.Variable); ok {
			ids[patternSymbol(v)] = true
		}
	}
	visit(expr, func(cmp *cypher.Comparison) {
		left := cmp.Left
		for _, partial := range cmp.Partials {
			if partial != nil {
				compared(partial.Operator, left, partial.Right)
				compared(partial.Operator, partial.Right, left)
				left = partial.Right
			}
		}
	})
	return ids
}

// leavesConjunct reports whether one of the clause's conjuncts is still
// pending when its patterns are done: one that names both ends of a shortest
// path, or a variable beside a pattern predicate, `a.v = 1 OR (a)-->()`.
func (c gapClause) leavesConjunct() bool {
	for _, conj := range c.conjuncts {
		if conj.predicate && len(conj.names) > 0 {
			return true
		}
	}
	for _, part := range c.parts {
		if !part.shortest {
			continue
		}
		for _, step := range part.steps {
			left, _, right := step.symbols()
			for _, conj := range c.conjuncts {
				if conj.names[left] && conj.names[right] {
					return true
				}
			}
		}
	}
	return false
}

// carriedIDInList (dialect.V1): `MATCH ()-->(a) MATCH (b) WHERE id(a) IN [1]
// RETURN b`. dawgs v1.0 carries a node that is read by its id alone as that
// id, a bigint column of the earlier frame (applyIDOnlyNodeProjection,
// translate/traversal.go), and id(a) after the clause is the column itself.
// Left of an IN it takes the column for the node (rewriteEntityMembership,
// translate/entity_membership.go), finds no list of nodes on the right and
// writes the constant false, for an empty list an array without a type
// (42P18). `=`, the ordered comparisons and `id(a) + 0 IN [1]` read the column
// as the number it is. carried holds such nodes of the clauses before this one
// (nodesReadByIDAlone).
func carriedIDInList(clause gapClause, carried map[string]bool) bool {
	found := false
	for _, conj := range clause.conjuncts {
		visit(conj.expr, func(cmp *cypher.Comparison) {
			left := cmp.Left
			for _, partial := range cmp.Partials {
				if partial == nil {
					continue
				}
				if call, ok := unwrapParens(left).(*cypher.FunctionInvocation); ok && partial.Operator == cypher.OperatorIn {
					found = found || carried[idArgument(call)]
				}
				left = partial.Right
			}
		})
	}
	return found
}

// nodesReadByIDAlone returns the nodes of a query part that dawgs v1.0 may
// carry as a bare id: those of a pattern with a relationship that no other
// pattern repeats, that the part names nowhere but in id(), and whose path it
// does not use. Wider than it must be: the first and the inner nodes of a
// longer pattern are often carried whole.
func nodesReadByIDAlone(st queryStage) map[string]bool {
	uses := map[string]int{}
	for _, expr := range stageExpressions(st) {
		visit(expr, func(v *cypher.Variable) { uses[v.Symbol]++ })
		visit(expr, func(call *cypher.FunctionInvocation) {
			if sym := idArgument(call); sym != "" {
				uses[sym]--
			}
		})
	}
	nodes, patterns := map[string]bool{}, map[string]int{}
	for _, rc := range st.reading {
		if rc == nil || rc.Match == nil {
			continue
		}
		for _, part := range rc.Match.Pattern {
			if part == nil {
				continue
			}
			for _, el := range part.PatternElements {
				node, ok := el.AsNodePattern()
				if !ok || node == nil || patternSymbol(node.Variable) == "" {
					continue
				}
				sym := patternSymbol(node.Variable)
				patterns[sym]++
				nodes[sym] = len(part.PatternElements) > 1 && patterns[sym] == 1 &&
					uses[sym] <= 0 && uses[patternSymbol(part.Variable)] <= 0
			}
		}
	}
	return nodes
}

// idArgument returns the variable x of a call id(x), "" for any other call.
func idArgument(call *cypher.FunctionInvocation) string {
	if call == nil || !strings.EqualFold(call.Name, cypher.IdentityFunction) || len(call.Arguments) != 1 {
		return ""
	}
	v, _ := unwrapParens(call.Arguments[0]).(*cypher.Variable)
	return patternSymbol(v)
}

// collects reports whether a WITH calls collect(). After a clause that leaves
// a conjunct (leavesConjunct) that is another 42P01: dawgs applies it in the
// WITH's own SELECT when that counts or only carries variables, but not when
// it collects. The conjunct then waits for the query's last SELECT, as `n0.id
// <> n1.id`, where neither node is.
func collects(w *cypher.With) bool {
	if w.Projection == nil {
		return false
	}
	found := false
	for _, item := range w.Projection.Items {
		walked := visit(item, func(call *cypher.FunctionInvocation) {
			found = found || strings.EqualFold(call.Name, cypher.CollectFunction)
		})
		found = found || !walked
	}
	return found
}

// nullFilterReversed: `(a)-[*]->(b:B) WHERE null`. The null is a condition on
// the node a, and dawgs walks from b when only b is filtered, which makes the
// null the walk's stop condition: a column `(null)` that PostgreSQL types as
// text and refuses in `where s1.satisfied` (42804). A filter on a goes with
// the null and makes the column a boolean. Only a range that opens the clause
// takes the null. Wider than it must be: with b unfiltered, dawgs walks from
// a and answers, and another constant beside the null makes a boolean too.
func nullFilterReversed(clause gapClause) bool {
	if len(clause.parts) == 0 || clause.parts[0].shortest || len(clause.parts[0].steps) == 0 {
		return false
	}
	first := clause.parts[0].steps[0]
	if !first.expansion || clause.filters(first.left) {
		return false
	}
	for _, conj := range clause.conjuncts {
		if isNullLiteral(conj.expr) {
			return true
		}
	}
	return false
}

// stageFilteredVariables returns the variables the WHEREs of a query part's
// MATCH clauses name, OPTIONAL MATCH left out.
func stageFilteredVariables(st queryStage) map[string]bool {
	filtered := map[string]bool{}
	for _, rc := range st.reading {
		if rc != nil && rc.Match != nil && !rc.Match.Optional && rc.Match.Where != nil {
			for _, expr := range rc.Match.Where.GetAll() {
				names, _ := variableReferences(expr)
				maps.Copy(filtered, names)
			}
		}
	}
	return filtered
}

// carriedEntities returns the names under which a WITH passes on nodes and
// relationships.
func carriedEntities(w *cypher.With, entities map[string]bool) map[string]bool {
	if w.Projection == nil || w.Projection.All {
		return entities
	}
	out := map[string]bool{}
	for _, raw := range w.Projection.Items {
		item, ok := raw.(*cypher.ProjectionItem)
		if !ok || item == nil {
			continue
		}
		if v, isVar := unwrapParens(item.Expression).(*cypher.Variable); isVar && v != nil && entities[v.Symbol] {
			if item.Alias != nil && item.Alias.Symbol != "" {
				out[item.Alias.Symbol] = true
			} else {
				out[v.Symbol] = true
			}
		}
	}
	return out
}

// bind adds the named ones of syms to bound.
func bind(bound map[string]bool, syms ...string) {
	for _, sym := range syms {
		if sym != "" {
			bound[sym] = true
		}
	}
}

// covers reports whether set holds every one of names.
func covers(set, names map[string]bool) bool {
	for name := range names {
		if !set[name] {
			return false
		}
	}
	return true
}

// visit calls f on every node of type T in expr, and reports whether it could
// walk all of expr.
func visit[T cypher.SyntaxNode](expr cypher.SyntaxNode, f func(T)) bool {
	return walk.Cypher(expr, walk.NewSimpleVisitor[cypher.SyntaxNode](func(node cypher.SyntaxNode, _ walk.VisitorHandler) {
		if n, ok := node.(T); ok {
			f(n)
		}
	})) == nil
}

// holds reports whether expr has a node of type T, true when it cannot tell:
// every caller declines on what it looks for.
func holds[T cypher.SyntaxNode](expr cypher.SyntaxNode) bool {
	found := false
	walked := visit(expr, func(T) { found = true })
	return found || !walked
}
