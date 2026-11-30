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
// itself, keeps the binding. A reference the walk cannot read declines.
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
			if sortItem != nil && names(sortItem.Expression) {
				return true
			}
		}
	}
	return false
}
