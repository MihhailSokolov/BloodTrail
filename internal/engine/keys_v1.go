// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"reflect"

	"github.com/specterops/dawgs/cypher/models/pgsql"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
)

// translatedColumnNames returns the column names PostgreSQL reports for a
// dawgs v1.0 translation, one per RETURN item, read off the statement's
// final SELECT. columns is the number of RETURN items.
//
// dawgs v1.0's projection path aliases every RETURN item: its alias, or its
// own Cypher text (translateProjectionItem, translate/projection.go), which
// is what the planner's names model. An optimizer lowering can write a
// column itself, though, and the count-store fast path (count_fast_path.go)
// does: `MATCH (n:K) RETURN count(n)` becomes `select count(*)::int8 from
// node n0 ...`, a bare function call PostgreSQL names `count`
// (FigureColname takes the function's name, and the cast does not change
// it), where the projection path would have said `count(n)`. So the
// translation decides, column by column:
//
//   - an aliased column is named by its alias, read as PostgreSQL reads it
//     (interpret.PGColumnNameV1);
//   - a bare function call is named after the function;
//   - any other bare column has no name read here, and the whole statement
//     gives none. A v1.0 translation writes no such column; if a later
//     lowering did, guessing its name could serve a wrong one.
//
// It returns false when the statement is not a query over one SELECT, when
// its select list does not have one column per RETURN item, or when a
// column's name cannot be read as above; the caller declines then. (A test
// pairing dialect.V1 with an older dawgs build meets that last case, since
// those translators leave property reads bare.)
func translatedColumnNames(stmt pgsql.Statement, columns int) ([]string, bool) {
	var body pgsql.SetExpression
	switch typed := stmt.(type) {
	case pgsql.Query:
		body = typed.Body
	case *pgsql.Query:
		if typed == nil {
			return nil, false
		}
		body = typed.Body
	default:
		return nil, false
	}

	var projection pgsql.Projection
	switch typed := body.(type) {
	case pgsql.Select:
		projection = typed.Projection
	case *pgsql.Select:
		if typed == nil {
			return nil, false
		}
		projection = typed.Projection
	default:
		return nil, false
	}
	if len(projection) != columns {
		return nil, false
	}

	names := make([]string, len(projection))
	for i, item := range projection {
		name, ok := translatedColumnName(item)
		if !ok {
			return nil, false
		}
		names[i] = name
	}
	return names, true
}

// translatedColumnName is translatedColumnNames for one select item. An
// AliasedExpression whose alias is unset is written bare, so its expression
// is named as a bare column would be.
func translatedColumnName(item pgsql.Expression) (string, bool) {
	switch typed := item.(type) {
	case pgsql.AliasedExpression:
		if typed.Alias.Set {
			return interpret.PGColumnNameV1(typed.Alias.Value.String())
		}
		return translatedColumnName(typed.Expression)
	case *pgsql.AliasedExpression:
		if typed == nil {
			return "", false
		}
		if typed.Alias.Set {
			return interpret.PGColumnNameV1(typed.Alias.Value.String())
		}
		return translatedColumnName(typed.Expression)
	case pgsql.FunctionCall:
		return bareFunctionColumnName(typed)
	case *pgsql.FunctionCall:
		if typed == nil {
			return "", false
		}
		return bareFunctionColumnName(*typed)
	default:
		return "", false
	}
}

// bareFunctionColumnName is the name PostgreSQL gives an unaliased function
// call: the function's own name. dawgs writes a function's name unquoted,
// so only a lower-case SQL identifier is taken as it stands; a keyword-like
// call written without parentheses (FunctionCall.Bare) is named otherwise
// by PostgreSQL and is refused, as is any other spelling.
func bareFunctionColumnName(call pgsql.FunctionCall) (string, bool) {
	name := call.Function.String()
	if call.Bare || name == "" {
		return "", false
	}
	for i, c := range name {
		if c != '_' && (c < 'a' || c > 'z') && (i == 0 || c < '0' || c > '9') {
			return "", false
		}
	}
	return name, true
}

// translatedOrderFollowsAliases reports whether a dawgs v1.0 translation's
// ORDER BY sorts, for every check, by the RETURN alias the plan sorts by
// (interpret.OrderAliasCheck). The statement's final ORDER BY must have one
// item for each of the query's sortItems ORDER BY items, so that an index
// names the same item on both sides, and its item at the check's index must
// be one of:
//
//   - the alias itself, a bare identifier naming a column of the final
//     SELECT (`order by g`);
//   - the expression the final SELECT writes under that alias, parentheses
//     aside (`order by (((s0.n0).id))` for `id(g) AS i ... ORDER BY (i)`);
//   - under DISTINCT, which dawgs answers by sorting outside an inner
//     SELECT DISTINCT (distinctTailOrderBy, translate/projection.go), a
//     column of that inner select whose expression is the aliased one,
//     parentheses aside (`order by s1.i1`).
//
// Anything else -- a frame column of another value, as `order by s0.n1`
// for the node g where the alias g projects id(u) -- is not the alias, and
// the caller declines. Expressions are compared as dawgs' syntax trees.
func translatedOrderFollowsAliases(stmt pgsql.Statement, sortItems int, checks []interpret.OrderAliasCheck) bool {
	var query pgsql.Query
	switch typed := stmt.(type) {
	case pgsql.Query:
		query = typed
	case *pgsql.Query:
		if typed == nil {
			return false
		}
		query = *typed
	default:
		return false
	}
	outer, ok := asSelect(query.Body)
	if !ok || len(query.OrderBy) != sortItems {
		return false
	}
	for _, check := range checks {
		if check.Index < 0 || check.Index >= len(query.OrderBy) || query.OrderBy[check.Index] == nil {
			return false
		}
		key := unwrapPGParens(query.OrderBy[check.Index].Expression)
		if id, isIdentifier := key.(pgsql.Identifier); isIdentifier {
			if name, named := interpret.PGColumnNameV1(id.String()); named && name == check.Column {
				if _, found := selectItemByColumn(outer.Projection, check.Column); found {
					continue
				}
			}
			return false
		}
		if aliased, found := selectItemByColumn(outer.Projection, check.Column); found &&
			reflect.DeepEqual(unwrapPGParens(aliased), key) {
			continue
		}
		if distinctKeyIsAlias(outer, key, check.Column) {
			continue
		}
		return false
	}
	return true
}

// distinctKeyIsAlias reports whether key, an ORDER BY item of outer, is the
// DISTINCT form of sorting by column: outer selects from one parenthesised
// inner query aliased w, key is w.k, the inner select's column k holds the
// expression the inner select also writes under column, and the outer
// select's column is w.<that inner column>.
func distinctKeyIsAlias(outer pgsql.Select, key pgsql.Expression, column string) bool {
	ref, isRef := key.(pgsql.CompoundIdentifier)
	if !isRef || len(ref) != 2 || len(outer.From) != 1 || len(outer.From[0].Joins) != 0 {
		return false
	}
	var source pgsql.Expression
	switch typed := outer.From[0].Source.(type) {
	case pgsql.AliasedExpression:
		if !typed.Alias.Set || typed.Alias.Value != ref[0] {
			return false
		}
		source = typed.Expression
	case *pgsql.AliasedExpression:
		if typed == nil || !typed.Alias.Set || typed.Alias.Value != ref[0] {
			return false
		}
		source = typed.Expression
	default:
		return false
	}
	var inner pgsql.Query
	switch typed := unwrapPGParens(source).(type) {
	case pgsql.Query:
		inner = typed
	case *pgsql.Query:
		if typed == nil {
			return false
		}
		inner = *typed
	default:
		return false
	}
	innerSelect, ok := asSelect(inner.Body)
	if !ok {
		return false
	}
	carried, found := selectItemByColumn(innerSelect.Projection, ref[1].String())
	if !found {
		return false
	}
	aliased, alias, found := selectItemAliasByColumn(innerSelect.Projection, column)
	if !found || !reflect.DeepEqual(unwrapPGParens(carried), unwrapPGParens(aliased)) {
		return false
	}
	// And column, in the outer select, is that inner column passed through.
	outerItem, found := selectItemByColumn(outer.Projection, column)
	if !found {
		return false
	}
	passed, isRef := unwrapPGParens(outerItem).(pgsql.CompoundIdentifier)
	return isRef && len(passed) == 2 && passed[0] == ref[0] && passed[1] == alias
}

// asSelect returns body as the SELECT it is, value or pointer.
func asSelect(body pgsql.SetExpression) (pgsql.Select, bool) {
	switch typed := body.(type) {
	case pgsql.Select:
		return typed, true
	case *pgsql.Select:
		if typed == nil {
			return pgsql.Select{}, false
		}
		return *typed, true
	}
	return pgsql.Select{}, false
}

// selectItemByColumn returns the expression the select list writes under
// the column named column (interpret.PGColumnNameV1 of its alias), and
// whether exactly one item does.
func selectItemByColumn(projection pgsql.Projection, column string) (pgsql.Expression, bool) {
	expr, _, found := selectItemAliasByColumn(projection, column)
	return expr, found
}

// selectItemAliasByColumn is selectItemByColumn that also returns the
// item's alias as written.
func selectItemAliasByColumn(projection pgsql.Projection, column string) (pgsql.Expression, pgsql.Identifier, bool) {
	var (
		found pgsql.Expression
		alias pgsql.Identifier
		count int
	)
	for _, item := range projection {
		var aliased pgsql.AliasedExpression
		switch typed := item.(type) {
		case pgsql.AliasedExpression:
			aliased = typed
		case *pgsql.AliasedExpression:
			if typed == nil {
				continue
			}
			aliased = *typed
		default:
			continue
		}
		if !aliased.Alias.Set {
			continue
		}
		if name, named := interpret.PGColumnNameV1(aliased.Alias.Value.String()); named && name == column {
			found, alias = aliased.Expression, aliased.Alias.Value
			count++
		}
	}
	return found, alias, count == 1
}

// unwrapPGParens strips every parenthesis around expr.
func unwrapPGParens(expr pgsql.Expression) pgsql.Expression {
	for {
		switch typed := expr.(type) {
		case *pgsql.Parenthetical:
			if typed == nil {
				return expr
			}
			expr = typed.Expression
		default:
			return expr
		}
	}
}
