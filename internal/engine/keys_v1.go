// SPDX-License-Identifier: Apache-2.0

package engine

import (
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
		if !(c == '_' || c >= 'a' && c <= 'z' || i > 0 && c >= '0' && c <= '9') {
			return "", false
		}
	}
	return name, true
}
