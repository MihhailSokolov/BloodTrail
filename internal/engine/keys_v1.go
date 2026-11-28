// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"github.com/specterops/dawgs/cypher/models/pgsql"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
)

// translatedColumnNames returns the column names PostgreSQL reports for a
// dawgs v1.0 translation, one per RETURN item, read off the statement's
// final SELECT. planned holds the names the planner gave the same items
// (interpret.ProjectionOutput.OutputNameV1), in RETURN order.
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
//   - any other bare column keeps the planner's name. A v1.0 translation
//     writes none, so this only covers a test pairing dialect.V1 with an
//     older dawgs build, whose translator leaves some columns bare.
//
// It returns false when the statement is not a query over one SELECT, when
// its select list does not line up with planned, or when an alias is one
// PostgreSQL would reject; the caller declines then.
func translatedColumnNames(stmt pgsql.Statement, planned []string) ([]string, bool) {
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
	if len(projection) != len(planned) {
		return nil, false
	}

	names := make([]string, len(projection))
	for i, item := range projection {
		name, ok := translatedColumnName(item, planned[i])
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
func translatedColumnName(item pgsql.Expression, planned string) (string, bool) {
	switch typed := item.(type) {
	case pgsql.AliasedExpression:
		if typed.Alias.Set {
			return interpret.PGColumnNameV1(typed.Alias.Value.String())
		}
		return translatedColumnName(typed.Expression, planned)
	case *pgsql.AliasedExpression:
		if typed == nil {
			return "", false
		}
		if typed.Alias.Set {
			return interpret.PGColumnNameV1(typed.Alias.Value.String())
		}
		return translatedColumnName(typed.Expression, planned)
	case pgsql.FunctionCall:
		return bareFunctionColumnName(typed)
	case *pgsql.FunctionCall:
		if typed == nil {
			return "", false
		}
		return bareFunctionColumnName(*typed)
	default:
		return planned, true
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
