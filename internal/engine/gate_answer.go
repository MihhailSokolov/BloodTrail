// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"reflect"
	"strings"

	"github.com/specterops/dawgs/cypher/models/pgsql"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// gate_answer.go reads off a query's translation whether PostgreSQL will
// answer the query as it is written. For some shapes dawgs writes SQL that
// drops a condition, applies it to the wrong rows, or cannot run. The engine
// answers those as Cypher does, so TryCypher leaves them to PostgreSQL.
//
// The check reads the statement and not the query, so it holds for whatever
// the linked dawgs does: a release that translates a shape right has it
// served, and one that extends a mistake to another shape has that declined.

// translatesAsWritten reports whether stmt, the translation of a query under
// dialect d for graph graphID, is free of the mistakes this file knows:
//
//   - a condition used only to pick the nodes a variable-length step starts
//     from, though it is about other nodes too (seedConditionsHold);
//   - a node bound earlier and joined again without being compared with
//     itself (reboundNodesHold);
//   - a condition of the WHERE that ended up inside a pattern predicate
//     (predicatesHoldOwnConditions);
//   - a path assembled from another graph (pathsNameGraph, dialect.V1);
//   - a whole relationship in an array of ids (idArraysHoldIDs);
//   - a join on a table that is only joined later (joinsNameJoinedTables);
//   - a SELECT list wider than PostgreSQL takes (targetListFits).
//
// Every rule was checked against PostgreSQL's answers under dawgs v0.8.0,
// v0.9.3 and v1.0.2 (translated_answer_parity_integration_test.go).
func translatesAsWritten(stmt pgsql.Statement, graphID int32, d dialect.Dialect) bool {
	var nodes []reflect.Value // the ones a rule reads
	walkStatement(stmt, func(node reflect.Value) {
		switch node.Type() {
		case cteType, queryType, selectType, arrayLiteralType, functionCallType, pathEdgesType:
			nodes = append(nodes, node)
		}
	})
	frames := statementFrames(nodes)
	for _, node := range nodes {
		ok := true
		switch node.Type() {
		case queryType:
			query := node.Interface().(pgsql.Query)
			sel, _ := asSelect(query.Body)
			ok = seedConditionsHold(query, frames) && targetListFits(sel, query.OrderBy)
		case selectType:
			sel := node.Interface().(pgsql.Select)
			ok = reboundNodesHold(sel, frames) && predicatesHoldOwnConditions(sel) && joinsNameJoinedTables(sel) && targetListFits(sel, nil)
		case arrayLiteralType:
			ok = idArraysHoldIDs(node.Interface().(pgsql.ArrayLiteral), frames)
		case functionCallType, pathEdgesType:
			ok = d != dialect.V1 || pathsNameGraph(node, graphID)
		}
		if !ok {
			return false
		}
	}
	return true
}

// maxTargetList is the widest SELECT list the engine answers for. PostgreSQL
// refuses more than 1,664 entries (MaxTupleAttributeNumber) in a list, and as
// many columns in a row one step of a plan hands to the next. dawgs carries
// every node and relationship of a pattern from CTE to CTE as one entry, which
// PostgreSQL may take apart into its columns when it merges the CTEs, five for
// a relationship. 256 stays below the limit either way. No query BloodHound
// ships comes near it.
const maxTargetList = 256

// targetListFits reports whether the SELECT list of sel, ordered by orderBy,
// is one PostgreSQL surely takes. The GROUP BY and ORDER BY expressions that
// are not in the list count towards its limit too; here all of them do.
func targetListFits(sel pgsql.Select, orderBy []*pgsql.OrderBy) bool {
	return len(sel.Projection)+len(sel.GroupBy)+len(orderBy) <= maxTargetList
}

var (
	queryType        = reflect.TypeOf(pgsql.Query{})
	selectType       = reflect.TypeOf(pgsql.Select{})
	arrayLiteralType = reflect.TypeOf(pgsql.ArrayLiteral{})
	functionCallType = reflect.TypeOf(pgsql.FunctionCall{})
	pathEdgesType    = reflect.TypeOf(pgsql.EdgeArrayFromPathIDs{})
	cteType          = reflect.TypeOf(pgsql.CommonTableExpression{})
	compoundType     = reflect.TypeOf(pgsql.CompoundIdentifier{})
)

// sqlFrames maps each CTE of a statement that is one SELECT to it. dawgs
// numbers its CTEs, so a name stands for one of them.
type sqlFrames map[pgsql.Identifier]sqlFrame

type sqlFrame struct {
	sel     pgsql.Select
	columns map[pgsql.Identifier]pgsql.Expression // the select list by alias
}

func statementFrames(nodes []reflect.Value) sqlFrames {
	frames := sqlFrames{}
	for _, node := range nodes {
		if node.Type() != cteType {
			continue
		}
		cte := node.Interface().(pgsql.CommonTableExpression)
		sel, ok := asSelect(cte.Query.Body)
		if !ok {
			continue
		}
		columns := map[pgsql.Identifier]pgsql.Expression{}
		for _, item := range sel.Projection {
			switch typed := item.(type) {
			case pgsql.AliasedExpression:
				if typed.Alias.Set {
					columns[typed.Alias.Value] = typed.Expression
				}
			case *pgsql.AliasedExpression:
				if typed != nil && typed.Alias.Set {
					columns[typed.Alias.Value] = typed.Expression
				}
			}
		}
		frames[cte.Alias.Name] = sqlFrame{sel: sel, columns: columns}
	}
	return frames
}

// source returns the frame and expression ref's column is computed in,
// through the frames that only pass it on.
func (frames sqlFrames) source(ref pgsql.CompoundIdentifier) (sqlFrame, pgsql.Expression) {
	for range len(frames) + 1 {
		if len(ref) != 2 {
			break
		}
		frame := frames[ref[0]]
		expr := unwrapPGParens(frame.columns[ref[1]])
		passed, isColumn := expr.(pgsql.CompoundIdentifier)
		if !isColumn {
			return frame, expr
		}
		ref = passed
	}
	return sqlFrame{}, nil
}

// constant reports whether ref's column has the same value in every row: a
// literal, or a column of a frame that has one row (`WITH 5 AS x`, or an
// aggregation without a grouping key).
func (frames sqlFrames) constant(ref pgsql.CompoundIdentifier) bool {
	frame, expr := frames.source(ref)
	if expr == nil {
		return false
	}
	switch typed := expr.(type) {
	case pgsql.TypeCast:
		expr = typed.Expression
	case *pgsql.TypeCast:
		expr = typed.Expression
	}
	switch expr.(type) {
	case pgsql.Literal, *pgsql.Literal, pgsql.Parameter, *pgsql.Parameter:
		return true
	}
	if len(frame.sel.From) == 0 {
		return true
	}
	aggregated, subquery := false, false
	for _, item := range frame.sel.Projection {
		walkStatement(item, func(node reflect.Value) {
			// A subquery's aggregate says nothing about this SELECT.
			subquery = subquery || node.Type() == queryType
			if node.Type() == functionCallType {
				aggregated = aggregated || pgsql.IsAggregateFunction(node.Interface().(pgsql.FunctionCall).Function)
			}
		})
	}
	return aggregated && !subquery && len(frame.sel.GroupBy) == 0
}

// expansionSeedSuffix ends the name of the CTE dawgs selects a
// variable-length step's start nodes in (expansionSeedIdentifier,
// translate/expansion.go).
const expansionSeedSuffix = "_seed"

// seedConditionsHold checks a query that walks a variable-length step. dawgs
// picks the step's start nodes in a seed CTE and joins the walk back to the
// earlier frame by the start node's id. A WHERE condition on the start node
// alone may be left to the seed: it holds for that id wherever it appears. A
// condition that names another column of the earlier frame may not, unless
// that column is the same in every row. The seed keeps the start nodes of the
// rows that satisfy it, and the join then returns every earlier row with such
// a start node, so the condition has to be repeated where the rows are
// joined.
func seedConditionsHold(query pgsql.Query, frames sqlFrames) bool {
	if query.CommonTableExpressions == nil {
		return true
	}
	joined, _ := asSelect(query.Body)
	var applied []pgsql.Expression
	for _, cte := range query.CommonTableExpressions.Expressions {
		if !strings.HasSuffix(cte.Alias.Name.String(), expansionSeedSuffix) {
			continue
		}
		seed, isSelect := asSelect(cte.Query.Body)
		if !isSelect {
			return false
		}
		root := map[pgsql.Identifier]bool{}
		for _, item := range seed.Projection {
			for _, ref := range compoundReferences(item) {
				if len(ref) > 1 {
					root[ref[1]] = true
				}
			}
		}
		earlier := map[pgsql.Identifier]bool{}
		for _, from := range seed.From {
			if table, isTable := tableReference(from.Source); isTable && !table.Binding.Set && len(table.Name) == 1 {
				if _, isFrame := frames[table.Name[0]]; isFrame {
					earlier[table.Name[0]] = true
				}
			}
		}
		for _, condition := range conjuncts(seed.Where) {
			aboutOthers := false
			for _, ref := range compoundReferences(condition) {
				aboutOthers = aboutOthers ||
					len(ref) > 1 && earlier[ref[0]] && !root[ref[1]] && !frames.constant(ref[:2])
			}
			if !aboutOthers {
				continue
			}
			if applied == nil {
				applied = conjuncts(joined.Where)
			}
			if !containsExpression(applied, condition) {
				return false
			}
		}
	}
	return true
}

// reboundNodesHold checks that every node sel reads again from the node
// table, though an earlier frame it selects from already carries it, is the
// node that frame carries: that sel's equalities between ids lead from one to
// the other. dawgs v0.x leaves the comparison out for a range that ends at a
// bound node anywhere but in its pattern's first step, so the range may end
// at any node.
func reboundNodesHold(sel pgsql.Select, frames sqlFrames) bool {
	var (
		carriers []pgsql.Identifier
		read     []pgsql.Identifier
		ids      = idEqualities{}
	)
	for _, from := range sel.From {
		if table, isTable := tableReference(from.Source); isTable && !table.Binding.Set && len(table.Name) == 1 {
			if _, isFrame := frames[table.Name[0]]; isFrame {
				carriers = append(carriers, table.Name[0])
			}
		}
		for _, join := range from.Joins {
			ids.add(join.JoinOperator.Constraint)
			if table, isTable := tableReference(join.Table); isTable {
				if table.Binding.Set {
					read = append(read, table.Binding.Value)
				}
				continue
			}
			if query, alias, isLateral := lateralSubquery(join.Table); isLateral {
				read = append(read, alias)
				if inner, isSelect := asSelect(query.Body); isSelect {
					ids.add(inner.Where)
				}
			}
		}
	}
	if len(carriers) == 0 || len(read) == 0 {
		return true
	}
	ids.add(sel.Where)
	for _, node := range read {
		for _, frame := range carriers {
			if _, carried := frames[frame].columns[node]; carried && !ids.same(node.String(), frame.String()+"."+node.String()) {
				return false
			}
		}
	}
	return true
}

// idEqualities groups the ids a SELECT's conditions make equal. An id is
// named as idTerm names it.
type idEqualities map[string]string

func (e idEqualities) find(term string) string {
	for {
		parent, found := e[term]
		if !found || parent == term {
			return term
		}
		term = parent
	}
}

func (e idEqualities) same(a, b string) bool {
	return e.find(a) == e.find(b)
}

// add records the equalities between ids among the conditions of where.
func (e idEqualities) add(where pgsql.Expression) {
	for _, condition := range conjuncts(where) {
		if comparison, ok := binaryExpression(condition); ok && comparison.Operator == pgsql.OperatorEquals {
			left, leftIsID := idTerm(comparison.LOperand)
			right, rightIsID := idTerm(comparison.ROperand)
			if leftIsID && rightIsID {
				e[e.find(left)] = e.find(right)
			}
		}
	}
}

// idTerm names an id a condition refers to: `n0` for n0.id, `s1.n0` for
// (s1.n0).id and for s1.n0 (a frame may carry a node as its bare id), and
// the column itself (`s3.next_id`, `e1.end_id`) for any other.
func idTerm(expr pgsql.Expression) (string, bool) {
	switch typed := unwrapPGParens(expr).(type) {
	case pgsql.CompoundIdentifier:
		if len(typed) != 2 {
			return "", false
		}
		if typed[1] == pgsql.ColumnID {
			return typed[0].String(), true
		}
		return typed.String(), true
	case pgsql.RowColumnReference:
		if carried, ok := typed.Identifier.(pgsql.CompoundIdentifier); ok && typed.Column == pgsql.ColumnID {
			return carried.String(), true
		}
	case *pgsql.RowColumnReference:
		if typed != nil {
			return idTerm(*typed)
		}
	}
	return "", false
}

// predicatesHoldOwnConditions checks the pattern predicates of sel's WHERE.
// dawgs translates one as `(with s1 as (select ... from edge e1 ...) select
// count(*) > 0 from s1)`, and any condition of the query it has not placed
// yet can land in that inner SELECT: one over both ends of a shortest path
// does. Where the predicate is itself a condition of the WHERE, the two are
// ANDed either way. Under a NOT or an OR they are not.
func predicatesHoldOwnConditions(sel pgsql.Select) bool {
	for _, condition := range conjuncts(sel.Where) {
		if _, isPredicate := patternPredicate(condition); isPredicate {
			continue
		}
		holds := true
		walkStatement(condition, func(node reflect.Value) {
			if !holds || node.Type() != queryType {
				return
			}
			if query, isPredicate := patternPredicate(node.Interface().(pgsql.Query)); isPredicate {
				holds = holdsOwnConditions(query)
			}
		})
		if !holds {
			return false
		}
	}
	return true
}

// patternPredicate returns the query of a pattern predicate: one that counts
// the rows of CTEs of its own.
func patternPredicate(expr pgsql.SyntaxNode) (pgsql.Query, bool) {
	var query pgsql.Query
	switch typed := expr.(type) {
	case pgsql.SyntaxNodeFuture:
		return patternPredicate(typed.Unwrap())
	case *pgsql.Parenthetical:
		if typed == nil {
			return pgsql.Query{}, false
		}
		return patternPredicate(typed.Expression)
	case pgsql.Subquery:
		query = typed.Query
	case *pgsql.Subquery:
		if typed == nil {
			return pgsql.Query{}, false
		}
		query = typed.Query
	case pgsql.Query:
		query = typed
	default:
		return pgsql.Query{}, false
	}
	body, ok := asSelect(query.Body)
	if !ok || query.CommonTableExpressions == nil || len(body.Projection) != 1 {
		return pgsql.Query{}, false
	}
	calls := functionCalls(body.Projection[0])
	return query, len(calls) == 1 && calls[0].Function == pgsql.FunctionCount
}

// holdsOwnConditions reports whether every condition inside a pattern
// predicate names something the predicate itself reads.
func holdsOwnConditions(predicate pgsql.Query) bool {
	for _, cte := range predicate.CommonTableExpressions.Expressions {
		sel, ok := asSelect(cte.Query.Body)
		if !ok {
			return false
		}
		own := map[pgsql.Identifier]bool{}
		for _, from := range sel.From {
			sources := []pgsql.Expression{from.Source}
			for _, join := range from.Joins {
				sources = append(sources, join.Table)
			}
			for _, source := range sources {
				if table, isTable := tableReference(source); isTable && table.Binding.Set {
					own[table.Binding.Value] = true
				}
			}
		}
		for _, condition := range conjuncts(sel.Where) {
			namesOwn := false
			for _, ref := range compoundReferences(condition) {
				namesOwn = namesOwn || own[ref[0]]
			}
			if !namesOwn {
				return false
			}
		}
	}
	return true
}

// pathsNameGraph checks a call of the functions dawgs v1.0 assembles a path
// with, which take the graph to read as their first argument, and the
// expression that reads a path's relationships by id. v1.0.0 to v1.0.2 lose
// the graph id while they translate a pattern predicate as a subquery and
// write graph 0 from then on, which has no relationships: the path is NULL.
func pathsNameGraph(node reflect.Value, graphID int32) bool {
	if node.Type() == pathEdgesType {
		// dawgs v0.x's type has no such field.
		field := node.FieldByName("GraphID")
		if !field.IsValid() {
			return true
		}
		id, ok := field.Interface().(pgsql.Expression)
		return ok && isIntegerLiteral(id, int64(graphID))
	}
	call := node.Interface().(pgsql.FunctionCall)
	switch call.Function.String() {
	case "ordered_edge_ids_to_path", "ordered_edges_to_path", "nodes_to_path":
		return len(call.Parameters) > 0 && isIntegerLiteral(call.Parameters[0], int64(graphID))
	}
	return true
}

// idArraysHoldIDs checks that no bigint array lists a column that holds a
// whole relationship. dawgs v1.0 writes `array [s0.e0]::int8[]` when it walks
// a range from its far end after a fixed step, whether s0.e0 is the
// relationship's id or, because the query returns it, the relationship
// itself, which PostgreSQL cannot cast (42846).
func idArraysHoldIDs(array pgsql.ArrayLiteral, frames sqlFrames) bool {
	if array.CastType != pgsql.Int8Array {
		return true
	}
	for _, value := range array.Values {
		if ref, ok := unwrapPGParens(value).(pgsql.CompoundIdentifier); ok && frames.holdsEdge(ref) {
			return false
		}
	}
	return true
}

// holdsEdge reports whether ref, a frame's column, holds an edgecomposite.
func (frames sqlFrames) holdsEdge(ref pgsql.CompoundIdentifier) bool {
	_, expr := frames.source(ref)
	switch typed := expr.(type) {
	case pgsql.CompositeValue:
		return typed.DataType == pgsql.EdgeComposite
	case *pgsql.CompositeValue:
		return typed != nil && typed.DataType == pgsql.EdgeComposite
	}
	return false
}

// joinsNameJoinedTables checks that no join condition of sel names a table
// sel only joins further on, which PostgreSQL refuses (42P01). dawgs writes
// `from s0 join edge e0 on n1.id = e0.end_id join node n1 on ...` for a fixed
// step from a new node to itself that does not open the statement.
func joinsNameJoinedTables(sel pgsql.Select) bool {
	for _, from := range sel.From {
		later := map[pgsql.Identifier]bool{}
		for i := len(from.Joins) - 1; i >= 0; i-- {
			for _, ref := range compoundReferences(from.Joins[i].JoinOperator.Constraint) {
				if later[ref[0]] {
					return false
				}
			}
			if table, isTable := tableReference(from.Joins[i].Table); isTable && table.Binding.Set {
				later[table.Binding.Value] = true
			}
		}
	}
	return true
}

// conjuncts splits a condition into the operands of its top-level AND,
// through parentheses; nil has none.
func conjuncts(where pgsql.Expression) []pgsql.Expression {
	if where == nil {
		return nil
	}
	where = unwrapPGParens(where)
	if and, ok := binaryExpression(where); ok && and.Operator == pgsql.OperatorAnd {
		return append(conjuncts(and.LOperand), conjuncts(and.ROperand)...)
	}
	return []pgsql.Expression{where}
}

// containsExpression reports whether conditions has want, compared as dawgs'
// syntax trees.
func containsExpression(conditions []pgsql.Expression, want pgsql.Expression) bool {
	for _, condition := range conditions {
		if reflect.DeepEqual(condition, want) {
			return true
		}
	}
	return false
}

func binaryExpression(expr pgsql.Expression) (pgsql.BinaryExpression, bool) {
	switch typed := expr.(type) {
	case pgsql.BinaryExpression:
		return typed, true
	case *pgsql.BinaryExpression:
		if typed != nil {
			return *typed, true
		}
	}
	return pgsql.BinaryExpression{}, false
}

func tableReference(expr pgsql.Expression) (pgsql.TableReference, bool) {
	switch typed := expr.(type) {
	case pgsql.TableReference:
		return typed, true
	case *pgsql.TableReference:
		if typed != nil {
			return *typed, true
		}
	}
	return pgsql.TableReference{}, false
}

// lateralSubquery returns the query and alias of a `lateral (...) alias`.
func lateralSubquery(expr pgsql.Expression) (pgsql.Query, pgsql.Identifier, bool) {
	switch typed := expr.(type) {
	case pgsql.LateralSubquery:
		return typed.Query, typed.Binding.Value, typed.Binding.Set
	case *pgsql.LateralSubquery:
		if typed != nil {
			return typed.Query, typed.Binding.Value, typed.Binding.Set
		}
	}
	return pgsql.Query{}, "", false
}

// compoundReferences collects every non-empty compound identifier (`s0.n1`)
// in node, those of row columns (`(s0.n1).id`) included.
func compoundReferences(node pgsql.SyntaxNode) []pgsql.CompoundIdentifier {
	var refs []pgsql.CompoundIdentifier
	walkStatement(node, func(v reflect.Value) {
		if v.Type() == compoundType && v.Len() > 0 {
			refs = append(refs, v.Interface().(pgsql.CompoundIdentifier))
		}
	})
	return refs
}
