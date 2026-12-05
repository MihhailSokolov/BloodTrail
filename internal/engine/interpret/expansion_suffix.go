// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"strings"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/walk"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// expansionSuffixDiverges reports whether the running dawgs translates a
// variable-length shape of the query so that PostgreSQL answers it wrongly,
// or cannot run it at all. The engine answers these as Cypher does, so it
// declines them rather than model the translation. Every rule is dawgs'
// translation, read from its source and checked against its SQL, with dawgs'
// own variance review numbers where it has one:
//
//   - DAWGS-028, a dropped endpoint conjunct (dialect.Legacy only). For a
//     variable-length step, dawgs v0.x's consumePatternConstraints takes the
//     root out of the visible set after the root's own constraints, so a
//     WHERE conjunct over the root and the relationship or terminal is left
//     over, for the expansion's outer select -- but when a fixed step follows
//     the expansion in the same pattern, that step consumes the conjunct as
//     its left-node constraint, which it renders only as a pattern's first
//     step. The conjunct vanishes from the SQL. dawgs splits only a WHERE's
//     top-level AND, not one in parentheses (its expression tree constrains
//     an AND only at parenthetical depth 0), and a conjunct that also names a
//     node or relationship bound after the step is placed later and kept. An
//     exact range (`*2..2`) is lowered to fixed steps, and an undirected step
//     consumes the same way, so either counts as a fixed step after the
//     expansion. dawgs v1.0 keeps the conjunct.
//   - A bound suffix (both dialects; boundSuffixFails).
//   - DAWGS-030, the aggregate-count lowering (dialect.Legacy only;
//     legacyAggregateCountDiverges).
//
// It reads the query as dawgs does -- MATCH clause by clause, each with its
// own WHERE -- rather than the engine's plan. A walk it cannot finish fails
// closed (declines).
func expansionSuffixDiverges(stages []queryStage, d dialect.Dialect) bool {
	known := map[string]bool{}
	for _, st := range stages {
		refs := stageReferences(st)
		for _, rc := range st.reading {
			if rc == nil || rc.Match == nil {
				continue
			}
			clause := rc.Match
			bound := clauseBindings(clause)
			var conjuncts []map[string]bool
			if d == dialect.Legacy {
				conjuncts = dawgsTopLevelConjuncts(clause.Where)
			}
			for _, part := range clause.Pattern {
				if patternSuffixDiverges(part, clause.Optional, known, bound, conjuncts, refs, d) {
					return true
				}
				declarePatternBindings(part, known)
			}
		}
		if st.with != nil {
			known = withOutputBindings(st.with, known)
		}
	}
	return d == dialect.Legacy && legacyAggregateCountDiverges(stages)
}

// patternSuffixDiverges applies the dropped-conjunct and bound-suffix rules
// (expansionSuffixDiverges) to one pattern part of a MATCH clause. known
// holds the bindings made before the part; clauseBound every binding the
// part's clause makes, so a binding of the clause that is not yet made at a
// step is one made after it; conjuncts the clause's WHERE as dawgs splits
// it, nil entries marking a conjunct whose bindings could not be read (none
// under dialect.V1); refs the variables the query part references
// (stageReferences).
func patternSuffixDiverges(part *cypher.PatternPart, optional bool, known, clauseBound map[string]bool, conjuncts []map[string]bool, refs map[string]bool, d dialect.Dialect) bool {
	if part == nil || part.ShortestPathPattern || part.AllShortestPathsPattern {
		return false
	}
	elements := part.PatternElements
	before := map[string]bool{}
	for sym := range known {
		before[sym] = true
	}
	for i := 0; i+3 < len(elements); i += 2 {
		left, leftOK := elements[i].AsNodePattern()
		rel, relOK := elements[i+1].AsRelationshipPattern()
		right, rightOK := elements[i+2].AsNodePattern()
		next, nextOK := elements[i+3].AsRelationshipPattern()
		if !leftOK || !relOK || !rightOK || !nextOK || left == nil || rel == nil || right == nil || next == nil {
			return true
		}
		leftSym, relSym, rightSym := patternSymbol(left.Variable), patternSymbol(rel.Variable), patternSymbol(right.Variable)
		if rel.Range != nil {
			// The root is bound by an earlier pattern, clause or WITH, or by
			// the pattern's previous step; the terminal by any of those, or by
			// being the root itself (`(a)-->(b)-[*]->(b)`, whose b the
			// previous step binds and `before` does not hold yet).
			rootBound := i > 0 || (leftSym != "" && before[leftSym])
			terminalBound := rightSym != "" && (before[rightSym] || rightSym == leftSym)
			if !optional && rootBound && terminalBound && boundSuffixFails(part, i, refs, d) {
				return true
			}
			if d == dialect.Legacy && (next.Range == nil || exactRange(next.Range) || next.Direction == graph.DirectionBoth) {
				through := map[string]bool{}
				for sym := range before {
					through[sym] = true
				}
				for _, sym := range []string{leftSym, relSym, rightSym} {
					if sym != "" {
						through[sym] = true
					}
				}
				for _, deps := range conjuncts {
					if deps == nil || droppedAfterExpansion(deps, through, clauseBound, leftSym, relSym, rightSym) {
						return true
					}
				}
			}
		}
		for _, sym := range []string{leftSym, relSym} {
			if sym != "" {
				before[sym] = true
			}
		}
	}
	return false
}

// boundSuffixFails reports whether dawgs' expansion-suffix lowering fails on
// the variable-length step at element i, whose root and terminal are both
// already bound (by an earlier pattern, clause or WITH, the root by the
// pattern's previous step, and the terminal also by being that root). The
// lowering joins the bound terminal to the earlier frame from inside the
// recursive CTE, which cannot see it: "missing FROM-clause entry" (42P01),
// raised while PostgreSQL analyses the statement, whatever the data. It applies
// where dawgs counts a fixed suffix (expansionSuffixPushdownLength: the
// directed steps without a range that follow; a step with any range, or an
// undirected one, ends it). dawgs v0.x applies it to every such suffix. dawgs
// v1.0 skips the supplemental filter that fails for a suffix of three or more
// steps whose path, relationships or nodes the query part uses elsewhere
// ("observed", suffixBindingsObserved), and answers those. With a fresh root,
// either release starts the expansion from the bound terminal instead and
// answers (an OPTIONAL MATCH is never lowered); so does dawgs with a root
// carried through WITH and a terminal bound in the same query part, which this
// still declines (an over-decline).
func boundSuffixFails(part *cypher.PatternPart, i int, refs map[string]bool, d dialect.Dialect) bool {
	elements := part.PatternElements
	length := 0
	observed := refs[patternSymbol(part.Variable)]
	for j := i + 3; j+1 < len(elements); j += 2 {
		rel, relOK := elements[j].AsRelationshipPattern()
		node, nodeOK := elements[j+1].AsNodePattern()
		if !relOK || !nodeOK || rel == nil || node == nil || rel.Range != nil || rel.Direction == graph.DirectionBoth {
			break
		}
		length++
		if refs[patternSymbol(rel.Variable)] || refs[patternSymbol(node.Variable)] {
			observed = true
		}
	}
	if length == 0 {
		return false
	}
	return d != dialect.V1 || length < 3 || !observed
}

// stageReferences returns the variables a query part references outside its
// patterns -- in a MATCH clause's WHERE, the WITH or RETURN items, their
// ORDER BY and the WITH's WHERE -- which is what dawgs v1.0 counts as an
// observed binding (collectReferencedSourceIdentifiers counts more, so this
// can only call a suffix unobserved that dawgs observes, which declines). A
// reference the walk cannot read leaves the set empty: nothing observed.
func stageReferences(st queryStage) map[string]bool {
	refs := map[string]bool{}
	add := func(expr cypher.Expression) bool {
		deps, ok := variableReferences(expr)
		for sym := range deps {
			refs[sym] = true
		}
		return ok
	}
	ok := true
	for _, rc := range st.reading {
		if rc != nil && rc.Match != nil && rc.Match.Where != nil {
			for _, expr := range rc.Match.Where.GetAll() {
				ok = add(expr) && ok
			}
		}
	}
	var proj *cypher.Projection
	switch {
	case st.with != nil:
		proj = st.with.Projection
		if st.with.Where != nil {
			for _, expr := range st.with.Where.GetAll() {
				ok = add(expr) && ok
			}
		}
	case st.ret != nil:
		proj = st.ret.Projection
	}
	if proj != nil {
		for _, raw := range proj.Items {
			if item, isItem := raw.(*cypher.ProjectionItem); isItem && item != nil {
				// The alias is a name the projection gives, not a reference.
				ok = add(item.Expression) && ok
			} else {
				ok = add(raw) && ok
			}
		}
		if proj.Order != nil {
			for _, sortItem := range proj.Order.Items {
				if sortItem != nil {
					ok = add(sortItem.Expression) && ok
				}
			}
		}
	}
	if !ok {
		return map[string]bool{}
	}
	delete(refs, "")
	return refs
}

// droppedAfterExpansion reports whether a conjunct over deps is one dawgs
// v0.x drops at the fixed step after an expansion: it names two of the
// expansion's root, relationship and terminal -- any two, as v0.x may start
// the expansion from either end -- and nothing its clause binds after the
// terminal (through holds everything bound up to it).
func droppedAfterExpansion(deps, through, clauseBound map[string]bool, leftSym, relSym, rightSym string) bool {
	named := map[string]bool{}
	for _, sym := range []string{leftSym, relSym, rightSym} {
		if sym != "" && deps[sym] {
			named[sym] = true
		}
	}
	if len(named) < 2 {
		return false
	}
	for sym := range deps {
		if clauseBound[sym] && !through[sym] {
			return false
		}
	}
	return true
}

// exactRange reports whether a variable-length range has one fixed length
// (`*2..2`, `*1..1`), which dawgs v0.x's exact-range lowering turns into
// fixed steps. Over-reading a range as exact only declines more.
func exactRange(r *cypher.PatternRange) bool {
	return r != nil && r.StartIndex != nil && r.EndIndex != nil && *r.StartIndex == *r.EndIndex
}

// dawgsTopLevelConjuncts splits a WHERE the way dawgs' expression tree does:
// into the operands of its top-level AND (a nested bare AND included), never
// through parentheses or any other operator, and returns each operand's
// variable references. An operand whose references cannot be read is a nil
// entry.
func dawgsTopLevelConjuncts(where *cypher.Where) []map[string]bool {
	if where == nil {
		return nil
	}
	var out []map[string]bool
	var split func(cypher.Expression)
	split = func(expr cypher.Expression) {
		if conj, ok := expr.(*cypher.Conjunction); ok && conj != nil {
			for _, sub := range conj.GetAll() {
				split(sub)
			}
			return
		}
		deps, ok := variableReferences(expr)
		if !ok {
			out = append(out, nil)
			return
		}
		out = append(out, deps)
	}
	for _, top := range where.GetAll() {
		split(top)
	}
	return out
}

// variableReferences returns every variable symbol expr names, at any depth
// -- a pattern predicate's endpoints and a list comprehension's own variable
// included; a symbol bound nowhere in the query only ever widens the set,
// which the callers treat as "named nothing they track".
func variableReferences(expr cypher.Expression) (map[string]bool, bool) {
	deps := map[string]bool{}
	if expr == nil {
		return deps, true
	}
	err := walk.Cypher(expr, walk.NewSimpleVisitor[cypher.SyntaxNode](func(node cypher.SyntaxNode, _ walk.VisitorHandler) {
		if v, ok := node.(*cypher.Variable); ok && v != nil && v.Symbol != "" {
			deps[v.Symbol] = true
		}
	}))
	return deps, err == nil
}

// patternSymbol is a pattern variable's symbol, "" for an anonymous one.
func patternSymbol(v *cypher.Variable) string {
	if v == nil {
		return ""
	}
	return v.Symbol
}

// clauseBindings returns every binding a MATCH clause's patterns make: node,
// relationship and path variables.
func clauseBindings(m *cypher.Match) map[string]bool {
	bound := map[string]bool{}
	for _, part := range m.Pattern {
		declarePatternBindings(part, bound)
	}
	return bound
}

// declarePatternBindings adds a pattern part's node, relationship and path
// variables to known.
func declarePatternBindings(part *cypher.PatternPart, known map[string]bool) {
	if part == nil {
		return
	}
	if sym := patternSymbol(part.Variable); sym != "" {
		known[sym] = true
	}
	for _, el := range part.PatternElements {
		if np, ok := el.AsNodePattern(); ok && np != nil {
			if sym := patternSymbol(np.Variable); sym != "" {
				known[sym] = true
			}
		} else if rp, ok := el.AsRelationshipPattern(); ok && rp != nil {
			if sym := patternSymbol(rp.Variable); sym != "" {
				known[sym] = true
			}
		}
	}
}

// withOutputBindings returns the bindings a WITH passes on: each item's alias,
// or the variable it projects bare; everything for `WITH *`.
func withOutputBindings(w *cypher.With, known map[string]bool) map[string]bool {
	if w.Projection == nil || w.Projection.All {
		return known
	}
	out := map[string]bool{}
	for _, raw := range w.Projection.Items {
		item, ok := raw.(*cypher.ProjectionItem)
		if !ok || item == nil {
			continue
		}
		if item.Alias != nil && item.Alias.Symbol != "" {
			out[item.Alias.Symbol] = true
		} else if v, ok := unwrapParens(item.Expression).(*cypher.Variable); ok && v != nil {
			out[v.Symbol] = true
		}
	}
	return out
}

// legacyAggregateCountDiverges recognizes the shape dawgs v0.x's
// aggregate-count lowering (optimize.AggregateTraversalCountShapeForQuery)
// rewrites into candidate_sources/traversal/ranked CTEs,
//
//	MATCH (s...) MATCH (s...)-[...*...]->(t) WITH s, count(t|*) AS c
//	RETURN s[, c] ORDER BY c DESC LIMIT n
//
// and reports whether it answers it wrongly (DAWGS-030): the sources are
// filtered by the first MATCH alone, so a label the second MATCH adds to s
// is dropped, and a terminal written as s is not held to s. (A label the
// first MATCH already requires changes nothing.) dawgs v1.0 refuses the
// lowering for both and translates them as written. The check is a superset
// of v0.x's shape test (it does not re-check the WHERE dependencies, the
// property maps or the projection's spelling), so a query v0.x would not
// lower may decline as well.
func legacyAggregateCountDiverges(stages []queryStage) bool {
	if len(stages) != 2 || stages[0].with == nil || stages[1].ret == nil || len(stages[1].reading) != 0 {
		return false
	}
	ret := stages[1].ret.Projection
	if ret == nil || ret.Order == nil || ret.Limit == nil {
		return false
	}
	reading := stages[0].reading
	if len(reading) != 2 || reading[0] == nil || reading[1] == nil || reading[0].Match == nil || reading[1].Match == nil {
		return false
	}
	first, second := reading[0].Match, reading[1].Match
	if first.Optional || second.Optional || len(first.Pattern) != 1 || len(second.Pattern) != 1 {
		return false
	}
	source := first.Pattern[0]
	if source == nil || len(source.PatternElements) != 1 {
		return false
	}
	sourceNode, ok := source.PatternElements[0].AsNodePattern()
	if !ok || sourceNode == nil || patternSymbol(sourceNode.Variable) == "" {
		return false
	}
	sourceSym := patternSymbol(sourceNode.Variable)

	traversal := second.Pattern[0]
	if traversal == nil || traversal.ShortestPathPattern || traversal.AllShortestPathsPattern || len(traversal.PatternElements) != 3 {
		return false
	}
	left, leftOK := traversal.PatternElements[0].AsNodePattern()
	rel, relOK := traversal.PatternElements[1].AsRelationshipPattern()
	right, rightOK := traversal.PatternElements[2].AsNodePattern()
	if !leftOK || !relOK || !rightOK || left == nil || rel == nil || right == nil || rel.Range == nil || patternSymbol(left.Variable) != sourceSym {
		return false
	}

	with := stages[0].with.Projection
	if with == nil || len(with.Items) != 2 {
		return false
	}
	if item, ok := with.Items[0].(*cypher.ProjectionItem); !ok || item == nil || item.Alias != nil {
		return false
	} else if v, ok := item.Expression.(*cypher.Variable); !ok || v == nil || v.Symbol != sourceSym {
		return false
	}
	item, ok := with.Items[1].(*cypher.ProjectionItem)
	if !ok || item == nil || item.Alias == nil {
		return false
	}
	fi, ok := item.Expression.(*cypher.FunctionInvocation)
	if !ok || fi == nil || !strings.EqualFold(fi.Name, cypher.CountFunction) || fi.Distinct {
		return false
	}

	if patternSymbol(right.Variable) == sourceSym {
		return true
	}
	for _, k := range left.Kinds {
		if !sourceNode.Kinds.ContainsOneOf(k) {
			return true
		}
	}
	return false
}
