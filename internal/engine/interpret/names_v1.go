// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"strings"
	"unicode/utf8"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/cypher/format"
)

// pgMaxIdentifierBytes is the longest identifier PostgreSQL keeps:
// NAMEDATALEN - 1. Its lexer truncates a longer one, quoted or not.
const pgMaxIdentifierBytes = 63

// truncatePGIdentifier cuts name to the identifier PostgreSQL's lexer keeps:
// its first pgMaxIdentifierBytes bytes, backed off to a character boundary,
// as pg_mbcliplen does in a UTF-8 database. name must be valid UTF-8.
func truncatePGIdentifier(name string) string {
	if len(name) <= pgMaxIdentifierBytes {
		return name
	}
	cut := pgMaxIdentifierBytes
	for cut > 0 && !utf8.RuneStart(name[cut]) {
		cut--
	}
	return name[:cut]
}

// v1RawColumnName returns the output alias dawgs v1.0 writes for a RETURN
// item, before formatting: the explicit alias, as the parser left it (a
// backticked alias keeps its backticks), or else the item's expression as
// dawgs' own Cypher emitter writes it. translateProjectionItem
// (translate/projection.go, identical in dawgs v1.0.0 and v1.0.2) does
// exactly this:
//
//	if !hasAlias {
//		cypherFormat.NewCypherEmitter(false).WriteExpression(&buffer, projectionItem.Expression)
//		alias = pgsql.Identifier(buffer.String())
//	}
//
// The emitter is the one the running build links, which under dialect.V1 is
// v1.0's. An optimizer lowering can bypass this path; the engine reads the
// names back from the translation for that (engine.translatedColumnNames).
func v1RawColumnName(item *cypher.ProjectionItem) (string, bool) {
	if item.Alias != nil {
		return item.Alias.Symbol, true
	}
	var b strings.Builder
	if err := format.NewCypherEmitter(false).WriteExpression(&b, item.Expression); err != nil {
		return "", false
	}
	return b.String(), true
}

// PGColumnNameV1 returns the column name PostgreSQL reports for an output
// alias dawgs v1.0 writes, and false where PostgreSQL would reject the
// alias. dawgs' formatIdentifier (pgsql/format/format.go) writes it:
//
//   - an alias that is one backticked Cypher name is decoded first: the
//     outer backticks go, and a doubled backtick inside becomes one, so
//     `object id` is object id; text that only starts and ends with a
//     backtick, such as `a` + `b`, is not one name and stays as it is;
//   - the result is written unquoted only when it is a lower-case SQL
//     identifier ([a-z_][a-z0-9_$]*), which PostgreSQL keeps as it is, and
//     double-quoted otherwise, which PostgreSQL keeps verbatim too.
//
// So the name is the decoded alias, except where PostgreSQL's lexer
// truncates it to 63 bytes (at a character boundary in a UTF-8 database,
// pg_mbcliplen). An empty name is a zero-length quoted identifier and a
// bare `*`, which formatIdentifier writes unquoted, a syntax error, so both
// are refused; so is text that is not UTF-8, which PostgreSQL would refuse
// in the query itself.
func PGColumnNameV1(alias string) (string, bool) {
	value := alias
	escaped := len(value) >= 2 && value[0] == '`' && value[len(value)-1] == '`'
	if escaped {
		escaped = !strings.Contains(strings.ReplaceAll(value[1:len(value)-1], "``", ""), "`")
	}
	if escaped {
		value = strings.ReplaceAll(value[1:len(value)-1], "``", "`")
	}
	if value == "" || (!escaped && value == "*") || !utf8.ValidString(value) {
		return "", false
	}
	return truncatePGIdentifier(value), true
}

// shadowedBindingReferencedV1 reports whether a RETURN or WITH projection
// aliases an item with the name of a binding it does not itself project
// (`RETURN g.v AS g`, g a node) and then names that binding again, in a
// later item or the ORDER BY. dawgs v1.0 resolves every such later reference
// to the alias's own identifier, which no FROM clause names: `select
// ((s0.n0).properties -> 'v') as g from s0 order by (i0.properties -> 'v')`
// is 42P01, `count(i0)` 42703. PostgreSQL raises either while analysing the
// statement, whatever the graph holds, so it is dawgs' translation that
// fails, and the engine declines rather than answer it (WHITEPAPER §19).
// dawgs v0.x keeps the binding there and stays served. known is the scope
// the projection reads. A path alias is exempt: dawgs v1.0 rebuilds a path
// from its frame columns and never reads it through the alias. A reference
// written before the shadowing item, or an item aliasing a variable as
// itself, keeps the binding. A reference the walk cannot read declines. An
// ORDER BY item that is the shadowed name alone names the alias, which
// dawgs can sort by; orderByNamesV1 has the translation confirm it.
func shadowedBindingReferencedV1(known map[string]symKind, proj *cypher.Projection) bool {
	if proj == nil {
		return false
	}
	shadowed := map[string]bool{}
	names := func(expr cypher.Expression) bool {
		if len(shadowed) == 0 {
			return false
		}
		deps, ok := variableReferences(expr)
		if !ok {
			return true
		}
		for sym := range deps {
			if shadowed[sym] {
				return true
			}
		}
		return false
	}
	for _, raw := range proj.Items {
		item, ok := raw.(*cypher.ProjectionItem)
		if !ok || item == nil {
			continue
		}
		if names(item.Expression) {
			return true
		}
		if item.Alias == nil || item.Alias.Symbol == "" {
			continue
		}
		kind, bound := known[item.Alias.Symbol]
		if !bound || kind == symPath {
			continue
		}
		if v, isVar := unwrapParens(item.Expression).(*cypher.Variable); isVar && v != nil && v.Symbol == item.Alias.Symbol {
			continue
		}
		shadowed[item.Alias.Symbol] = true
	}
	if proj.Order != nil {
		for _, sortItem := range proj.Order.Items {
			if sortItem == nil {
				continue
			}
			// A sort item that is the name itself resolves to the alias that
			// shadows the binding, not through it (orderByNamesV1, which
			// has the translation confirm it).
			if v, isVar := unwrapParens(sortItem.Expression).(*cypher.Variable); isVar && v != nil && shadowed[v.Symbol] {
				continue
			}
			if names(sortItem.Expression) {
				return true
			}
		}
	}
	return false
}

// OrderAliasCheck is one ORDER BY item of a query's final RETURN that the
// plan sorts by the RETURN alias it names, under dialect.V1, where only the
// query's translation says whether PostgreSQL does the same: Index is the
// item's position in the ORDER BY, Column the alias's column name
// (PGColumnNameV1). The engine reads the translation's ORDER BY before it
// serves and declines on a mismatch (engine.translatedOrderFollowsAliases).
type OrderAliasCheck struct {
	Index  int
	Column string
}

// orderByNamesV1 is orderByNameMisresolved under dialect.V1. dawgs v1.0
// resolves a bare ORDER BY name that is a RETURN alias to that alias
// (resolveTailOrderBy, translate/projection.go, identical in dawgs v1.0.0
// and v1.0.2): `order by g`, or under DISTINCT the aliased expression
// carried out of the inner select, as planOrder sorts. It also rewrites a
// parenthesised alias to its expression, and quotes an alias that folding
// would change, so `x` and `X` are two columns. What it does not do:
//
//   - A name PostgreSQL reserves is still written unquoted when it is a
//     lower-case identifier, which is a syntax error (42601) or, for user
//     and the like, a constant sort key. It declines; `Group` is quoted and
//     serves.
//   - Two items with one column name make `order by x` ambiguous (42702).
//     That declines.
//   - Where the name also names a binding of the RETURN's scope and the item
//     carrying the alias is not that binding itself, dawgs' scope usually
//     sorts by the alias (`RETURN g.v AS g ORDER BY g` is `order by g`) but
//     not always: `RETURN g.name AS name, id(u) AS g ORDER BY g` is `order
//     by s0.n1`, the node g. A parenthesised alias is rewritten through the
//     same scope. For these the plan records an OrderAliasCheck, and the
//     engine serves only if the translation sorts by the alias's column or
//     its expression.
//
// A parenthesised name that names no RETURN alias declines, as under
// dialect.Legacy: dawgs sorts by the binding's frame column. So does an
// alias that shadows a carried COUNT, which planOrder sorts by the count, as
// dawgs v0.x does, where dawgs v1.0 sorts by the alias. known is the scope
// the RETURN clause sees, as for orderByNameMisresolved, and countAliases
// the COUNT aliases carried into it. ok is false where the query must
// decline.
func orderByNamesV1(known map[string]symKind, countAliases map[string]bool, ret *cypher.Return) (checks []OrderAliasCheck, ok bool) {
	if ret == nil || ret.Projection == nil || ret.Projection.Order == nil {
		return nil, true
	}
	var items []*cypher.ProjectionItem
	for _, raw := range ret.Projection.Items {
		if item, isItem := raw.(*cypher.ProjectionItem); isItem && item != nil {
			items = append(items, item)
		}
	}
	for i, sortItem := range ret.Projection.Order.Items {
		if sortItem == nil {
			continue
		}
		v, isVar := unwrapParens(sortItem.Expression).(*cypher.Variable)
		if !isVar || v == nil {
			continue
		}
		_, parenthesised := sortItem.Expression.(*cypher.Parenthetical)
		var named *cypher.ProjectionItem
		for _, item := range items {
			if v1ProjectionName(item) == v.Symbol {
				named = item
				break
			}
		}
		if named == nil {
			if parenthesised {
				return nil, false
			}
			continue
		}
		column, valid := PGColumnNameV1(v.Symbol)
		if !valid || (pgUnquotedIdentifierV1(v.Symbol) && pgReservedWords[v.Symbol]) {
			return nil, false
		}
		sameColumn := 0
		for _, item := range items {
			raw, isRaw := v1RawColumnName(item)
			if !isRaw {
				return nil, false
			}
			if name, isName := PGColumnNameV1(raw); isName && name == column {
				sameColumn++
			}
		}
		if sameColumn != 1 {
			return nil, false
		}
		_, bound := known[v.Symbol]
		self, isSelf := unwrapParens(named.Expression).(*cypher.Variable)
		selfReference := isSelf && self != nil && self.Symbol == v.Symbol
		if countAliases[v.Symbol] && !selfReference {
			return nil, false
		}
		if parenthesised || (bound && !selfReference) {
			checks = append(checks, OrderAliasCheck{Index: i, Column: column})
		}
	}
	return checks, true
}

// v1ProjectionName is the name an ORDER BY variable can resolve to a RETURN
// item by under dawgs v1.0: the item's alias, or the symbol of an item that
// is a bare variable. Any other item has none ("").
func v1ProjectionName(item *cypher.ProjectionItem) string {
	if item.Alias != nil {
		return item.Alias.Symbol
	}
	if v, isVar := unwrapParens(item.Expression).(*cypher.Variable); isVar && v != nil {
		return v.Symbol
	}
	return ""
}

// pgUnquotedIdentifierV1 reports whether dawgs v1.0's formatIdentifier
// (pgsql/format/format.go) writes alias unquoted: a lower-case SQL
// identifier, [a-z_][a-z0-9_$]*, that is not one backticked Cypher name.
func pgUnquotedIdentifierV1(alias string) bool {
	if alias == "" {
		return false
	}
	for i, c := range alias {
		valid := c == '_' || ('a' <= c && c <= 'z')
		if i > 0 {
			valid = valid || ('0' <= c && c <= '9') || c == '$'
		}
		if !valid {
			return false
		}
	}
	return true
}
