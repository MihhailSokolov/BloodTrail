// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"sort"
	"strings"

	"github.com/specterops/dawgs/cypher/models/cypher"
)

// cypher_compare.go holds dialect.V1's ordered comparison: dawgs v1.0 lowers
// `<`, `<=`, `>` and `>=` with a dynamic operand to its own plpgsql function,
//
//	cypher_compare(<left as jsonb>, <right as jsonb>)::int4 < 0
//
// (`<= 0`, `> 0`, `>= 0` for the others), where dawgs v0.x cast the
// property's `->>` text to the other operand's type (castPropertyForOrder).
// The function is identical in v1.0.0 and v1.0.2
// (drivers/pg/query/sql/schema_up.sql):
//
//	create or replace function public.cypher_compare(left_value jsonb, right_value jsonb)
//	  returns int4 as
//	$$
//	declare
//	  value_type text := jsonb_typeof(left_value);
//	  left_length int4;
//	  right_length int4;
//	  comparison int4;
//	begin
//	  if value_type <> jsonb_typeof(right_value) or value_type in ('null', 'object') then
//	    return null;
//	  end if;
//	  if value_type = 'array' then
//	    left_length := jsonb_array_length(left_value);
//	    right_length := jsonb_array_length(right_value);
//	    for idx in 0 .. least(left_length, right_length) - 1 loop
//	      comparison := public.cypher_compare(left_value -> idx, right_value -> idx);
//	      if comparison is null or comparison <> 0 then
//	        return comparison;
//	      end if;
//	    end loop;
//	    return case when left_length < right_length then -1 when left_length > right_length then 1 else 0 end;
//	  end if;
//	  if value_type = 'string' then
//	    return case when (left_value #>> '{}') collate "C" < (right_value #>> '{}') collate "C" then -1
//	      when (left_value #>> '{}') collate "C" > (right_value #>> '{}') collate "C" then 1 else 0 end;
//	  end if;
//	  return case when left_value < right_value then -1 when left_value > right_value then 1 else 0 end;
//	end;
//	$$ language plpgsql immutable parallel safe strict;
//
// The translator decides the route (translate/predicate_types.go,
// rewriteTypedOrdering): an ordered comparison takes cypher_compare when
// either operand, parentheses aside, is a property lookup or a jsonb value,
// and neither is temporal. A property becomes `nullif(p -> 'k', 'null')`, so
// a stored JSON null reaches the function as SQL NULL, like a missing
// property; any other operand becomes to_jsonb(...) of its SQL value. The
// planner serves the route only where every operand is one this package
// reproduces exactly (relationalComparisonSafe): a node property, a string,
// boolean or null literal, or a statically numeric expression.

// jsonbType is a value's jsonb_typeof in this package's value model.
type jsonbType int8

const (
	// jsonbOutside is a Go value the value model does not produce. No
	// served value is one; evalTypedOrder declines it rather than guess.
	jsonbOutside jsonbType = iota
	jsonbNull
	jsonbString
	jsonbNumber
	jsonbBoolean
	jsonbArray
	jsonbObject
)

// jsonbTypeOf returns v's jsonb_typeof: nil is a JSON null, and a number is
// always a float64 here (value.go's package doc).
func jsonbTypeOf(v any) jsonbType {
	switch v.(type) {
	case nil:
		return jsonbNull
	case string:
		return jsonbString
	case float64:
		return jsonbNumber
	case bool:
		return jsonbBoolean
	case []any:
		return jsonbArray
	case map[string]any:
		return jsonbObject
	}
	return jsonbOutside
}

// cypherCompare is dawgs v1.0's cypher_compare(a, b): the sign of a's order
// against b, with ok false where the function returns SQL NULL. aPresent and
// bPresent are EvalValue's ok flags: the function is strict, so a missing
// property, which is SQL NULL, is NULL.
//
//   - Values of different jsonb types are incomparable, and so are two JSON
//     nulls and two objects: NULL.
//   - Numbers compare by value, as jsonb's numeric does: 3 and 3.0 are equal.
//     The float64 is exact for every number a served query compares: the
//     planner declines a property holding a number its float64 does not
//     reproduce (View.NumbersCanonical, checkPropertyLookup), an integer
//     literal or integer result past 2^53 declines (evalLiteralValue,
//     integerArithmetic), and dawgs prints a float literal as the shortest
//     decimal that parses back to its float64 (cypher.FormatFloatLiteral),
//     which orders exactly as the float64 does. The one approximation is
//     datetime()'s epoch accessors: whole seconds here, PostgreSQL's now()
//     with its microseconds there, as under dialect.Legacy.
//   - Strings compare byte by byte, collate "C": Go's string order over
//     UTF-8, whatever the database's own collation is.
//   - Booleans: false before true.
//   - Lists compare element by element; the first pair that is NULL or
//     unequal decides, and a list that runs out first is the smaller.
//
// A Go value outside the value model compares as NULL here; evalTypedOrder
// declines one before it gets here.
func cypherCompare(a, b any, aPresent, bPresent bool) (cmp int, ok bool) {
	if !aPresent || !bPresent {
		return 0, false
	}
	return cypherCompareJSON(a, b)
}

// cypherCompareJSON is cypherCompare over two present values, the function
// body itself. The recursion for list elements calls it directly: an element
// is never SQL NULL (`left_value -> idx` of an index in range is a jsonb
// value, a JSON null element included).
func cypherCompareJSON(a, b any) (int, bool) {
	t := jsonbTypeOf(a)
	if t != jsonbTypeOf(b) {
		return 0, false
	}
	switch t {
	case jsonbArray:
		la, lb := a.([]any), b.([]any)
		for i := 0; i < len(la) && i < len(lb); i++ {
			if c, ok := cypherCompareJSON(la[i], lb[i]); !ok || c != 0 {
				return c, ok
			}
		}
		return compareInt(len(la), len(lb)), true
	case jsonbString:
		return strings.Compare(a.(string), b.(string)), true
	case jsonbNumber:
		return compareFloat(a.(float64), b.(float64)), true
	case jsonbBoolean:
		av, bv := a.(bool), b.(bool)
		switch {
		case av == bv:
			return 0, true
		case bv:
			return -1, true
		default:
			return 1, true
		}
	default:
		// null, object, or a value outside the model.
		return 0, false
	}
}

// typedOrderingOperand reports whether expr makes dawgs v1.0 lower an ordered
// comparison it is an operand of to cypher_compare, among the operands the
// planner serves: a node property, parentheses aside -- `n.x` and `(n.x)`
// alike, which dawgs v0.x told apart (parenthesisedPropertyLookup).
func typedOrderingOperand(expr cypher.Expression) bool {
	return isPlainPropertyLookup(unwrapParens(expr))
}

// typedOrderingLiteral reports whether expr, parentheses aside, is a string,
// boolean or null literal: an operand dawgs v1.0 hands cypher_compare as
// to_jsonb of itself (`(null)::jsonb` for the null), which evalLiteralValue
// reproduces. A number literal is a statically numeric operand instead.
func typedOrderingLiteral(expr cypher.Expression) bool {
	lit, ok := asLiteral(expr)
	if !ok || lit == nil {
		return false
	}
	if lit.Null {
		return true
	}
	switch lit.Value.(type) {
	case string, bool:
		return true
	}
	return false
}

// evalTypedOrder answers `a op b` the way dawgs v1.0 does once it has routed
// the comparison to cypher_compare (evalOrder): NULL wherever the function
// is, otherwise its sign against zero.
func evalTypedOrder(a any, aOk bool, op cypher.Operator, b any, bOk bool) (Tri, error) {
	if (aOk && jsonbTypeOf(a) == jsonbOutside) || (bOk && jsonbTypeOf(b) == jsonbOutside) {
		return TriNull, ErrUnsupported
	}
	c, ok := cypherCompare(a, b, aOk, bOk)
	if !ok {
		return TriNull, nil
	}
	return orderResult(op, c)
}

// typedOrderingServed is relationalComparisonSafe under dialect.V1, given
// whether each operand is statically numeric (isStaticallyNumericScalar).
// Two statically numeric operands compare natively, as under dialect.Legacy.
// Otherwise a node property must be one operand, so that dawgs takes
// cypher_compare, and each operand must be one whose jsonb value this
// package reproduces: a node property, a statically numeric expression --
// a bare numeric WITH alias included, which dawgs v1.0 hands over as
// `to_jsonb(s0.i0::int8)` where v0.x left it untyped -- or a string, boolean
// or null literal (typedOrderingLiteral).
//
// Everything else declines: a coalesce() or arithmetic over a property, a
// WITH-carried property and a list literal are jsonb values too, but the
// evaluator does not produce the jsonb value dawgs v1.0 compares for them
// (coalesce, cypher_arithmetic, a typed SQL array).
func typedOrderingServed(left, right cypher.Expression, leftNumeric, rightNumeric bool) bool {
	if leftNumeric && rightNumeric {
		return true
	}
	leftTyped, rightTyped := typedOrderingOperand(left), typedOrderingOperand(right)
	if !leftTyped && !rightTyped {
		return false
	}
	return (leftTyped || leftNumeric || typedOrderingLiteral(left)) &&
		(rightTyped || rightNumeric || typedOrderingLiteral(right))
}

// holdsTypedOrdering reports whether expr holds an ordered comparison that
// dialect.V1 lowers to cypher_compare (typedOrderingOperand on either side).
func holdsTypedOrdering(expr cypher.Expression) bool {
	switch e := expr.(type) {
	case *cypher.Parenthetical:
		return e != nil && holdsTypedOrdering(e.Expression)
	case *cypher.Negation:
		return e != nil && holdsTypedOrdering(e.Expression)
	case *cypher.Conjunction:
		return e != nil && anyHoldsTypedOrdering(e.GetAll())
	case *cypher.Disjunction:
		return e != nil && anyHoldsTypedOrdering(e.GetAll())
	case *cypher.ExclusiveDisjunction:
		return e != nil && anyHoldsTypedOrdering(e.GetAll())
	case *cypher.FunctionInvocation:
		return e != nil && anyHoldsTypedOrdering(e.Arguments)
	case *cypher.Comparison:
		if e == nil {
			return false
		}
		left := e.Left
		if holdsTypedOrdering(left) {
			return true
		}
		for _, p := range e.Partials {
			if p == nil {
				continue
			}
			switch p.Operator {
			case cypher.OperatorLessThan, cypher.OperatorLessThanOrEqualTo,
				cypher.OperatorGreaterThan, cypher.OperatorGreaterThanOrEqualTo:
				if typedOrderingOperand(left) || typedOrderingOperand(p.Right) {
					return true
				}
			}
			if holdsTypedOrdering(p.Right) {
				return true
			}
			left = p.Right
		}
	}
	return false
}

func anyHoldsTypedOrdering(exprs []cypher.Expression) bool {
	for _, e := range exprs {
		if holdsTypedOrdering(e) {
			return true
		}
	}
	return false
}

// typedOrderingLast reorders a node's pushed predicates, in place and
// stably, so that every one holding a cypher_compare comparison
// (holdsTypedOrdering) comes after the others -- the order PostgreSQL runs
// them in under dialect.V1. predicatesAdmit stops at a row's first predicate
// that is not TRUE, as PostgreSQL's qual evaluation does, and PostgreSQL
// sorts a scan's quals by cost (order_qual_clauses): cypher_compare is a
// plpgsql function of cost 100, so a qual calling it runs after every
// cheaper one, whatever the written order. That matters because a cheaper
// qual can raise an error a cypher_compare qual cannot: in `n.x < 5 AND NOT
// n.x IN [-1.0, 0.0]` the IN casts `(p ->> 'x')::float8` and a list ["1"]
// fails the whole query, while the comparison is merely NULL for it.
// Evaluated first, the comparison dropped the row before the cast ever ran,
// and the engine answered a query PostgreSQL refuses. Under dialect.Legacy
// the comparison is itself a cheap cast, which PostgreSQL keeps in written
// order, so the written order stands there.
func typedOrderingLast(preds []cypher.Expression) {
	sort.SliceStable(preds, func(i, j int) bool {
		return !holdsTypedOrdering(preds[i]) && holdsTypedOrdering(preds[j])
	})
}
