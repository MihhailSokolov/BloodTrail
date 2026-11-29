// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"strings"
	"unicode/utf8"

	"github.com/specterops/dawgs/cypher/models/cypher"
)

// text_v1.go holds dialect.V1's text, coalesce, null and size() semantics:
// what dawgs v1.0 changed in the SQL it writes for the string predicates,
// for arithmetic over a coalesce(), for equality between two properties and
// for size(). Each function transcribes the SQL dawgs v1.0.0 and v1.0.2 write
// (identical for these shapes), or names the part it does not reproduce;
// eval.go, exec.go (hashJoin) and plan.go call them under dialect.V1 only,
// and dialect.Legacy keeps its own paths.

// stringPredicateV1 is STARTS WITH, ENDS WITH, CONTAINS or =~ as dawgs v1.0
// lowers it (translate/predicate_types.go, typedStringPredicate): an operand
// that is a property or a jsonb value is read as text only behind a string
// type check, and the predicate is wrapped so that anything else is NULL,
//
//	((jsonb_typeof(p -> 'p') = 'string' and (p ->> 'p') like 'a\_c%')
//	  or (not (jsonb_typeof(p -> 'p') = 'string') and null))
//
// (`coalesce(...)::jsonb #>> '{}'` and `jsonb_typeof(coalesce(...))` for a
// coalesce() subject). A missing value (the check is NULL), a JSON null, a
// number, a boolean, a list and an object (the check is false) all make it
// NULL -- never their `->>` text, never an error -- and only a string is
// matched. A text-typed subject (toLower(), toUpper()) has no check: its
// value is a string or SQL NULL, which reads the same way here. NOT is the
// plain negation of this result: dawgs v1.0 no longer rewrites a negated
// predicate to coalesce the property's text with the empty string.
//
// The needle is matched literally. dawgs v1.0 escapes every literal needle's
// LIKE metacharacters, whatever the subject (rewriteStringWildCardLiteral:
// `\` to `\\`, `%` to `\%`, `_` to `\_`), and a needle that is not a literal
// goes through cypher_like_escape() or cypher_starts_with() and friends,
// which compare text; likeNeedle reports no LIKE wildcards under V1.
func stringPredicateV1(val any, ok bool, match func(string) bool) Tri {
	s, isString := val.(string)
	if !ok || !isString {
		return TriNull
	}
	return boolToTri(match(s))
}

// nullifPropertyV1 is dawgs v1.0's `nullif(p -> 'k', 'null'::jsonb)` around a
// plain property it compares with another property by `=` or `<>`
// (translate/expression.go, rewritePropertyLookupOperands): a stored JSON
// null becomes SQL NULL, as a missing key is, so the comparison is NULL. Any
// other operand is returned as it is.
func nullifPropertyV1(expr cypher.Expression, val any, ok bool) (any, bool) {
	if ok && val == nil && isPlainPropertyLookup(expr) {
		return nil, false
	}
	return val, ok
}

// cypherSizeV1 is size() of a property as dawgs v1.0 lowers it,
// `cypher_size(nullif(p -> 'k', 'null'::jsonb))::int8`, over the function in
// drivers/pg/query/sql/schema_up.sql:
//
//	create or replace function public.cypher_size(value jsonb)
//	  returns int8 as
//	$$
//	begin
//	  case jsonb_typeof(value)
//	    when 'null' then return null;
//	    when 'array' then return jsonb_array_length(value);
//	    when 'string' then return char_length(value #>> '{}');
//	    else raise exception 'size requires a string or list' using errcode = '22023';
//	  end case;
//	end;
//	$$ language plpgsql immutable parallel safe strict;
//
// A missing value and a JSON null are NULL (strict, and nullif); a list is its
// length; a string is its length in characters, which for the valid UTF-8 a
// jsonb string always is equals its rune count; a number, a boolean and an
// object are PostgreSQL's error 22023, which declines (ErrRuntimeCast). The
// result is a float64 like every number in this package (evalSizeFunction).
func cypherSizeV1(val any, ok bool) (any, bool, error) {
	if !ok || val == nil {
		return nil, false, nil
	}
	switch v := val.(type) {
	case []any:
		return float64(len(v)), true, nil
	case string:
		return float64(utf8.RuneCountInString(v)), true, nil
	}
	return nil, false, ErrRuntimeCast
}

// coalesceArithmeticV1 reports whether ae has a coalesce() call among its
// direct operands (parentheses aside). dawgs v1.0 types coalesce() jsonb,
// and a jsonb operand makes the whole step cypher_arithmetic
// (translate/arithmetic.go, requiresDynamicArithmetic):
//
//	cypher_arithmetic(coalesce(...), to_jsonb(2::int8), '/')
//
// which computes from the runtime values, not from types fixed at plan time:
// two integer spellings divide as integers and overflow int8 with an error,
// a string partner concatenates under `+` and fails under any other operator,
// and the jsonb result has no unary sign (42883) and no `=` against an int8
// array (an IN list, 42883). The evaluator's arithmetic types each step
// statically (sqlnum.go), as dawgs v0.x does, so `coalesce(n.x, 0.5) / 2` came
// out 1.5 over a stored 3 where PostgreSQL answers 1. The planner declines
// every such expression under dialect.V1; a unary sign over a coalesce() is
// one too, the frontend wrapping its operand in an operator-less
// ArithmeticExpression.
func coalesceArithmeticV1(ae *cypher.ArithmeticExpression) bool {
	if ae == nil {
		return false
	}
	isCoalesce := func(expr cypher.Expression) bool {
		fi, ok := unwrapParens(expr).(*cypher.FunctionInvocation)
		return ok && fi != nil && strings.EqualFold(fi.Name, cypher.CoalesceFunction)
	}
	if isCoalesce(ae.Left) {
		return true
	}
	for _, p := range ae.Partials {
		if p != nil && isCoalesce(p.Right) {
			return true
		}
	}
	return false
}
