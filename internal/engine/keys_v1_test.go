// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"reflect"
	"testing"

	"github.com/specterops/dawgs/cypher/models/pgsql"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTranslatedColumnNames pins how the column names are read off a
// translation's final SELECT: an aliased column by its alias, read as
// PostgreSQL reads it (interpret.PGColumnNameV1); a bare function call by
// its function's name, as PostgreSQL names it (FigureColname; the cast
// dawgs adds does not change that). Any other bare column, a select list
// that does not line up with the RETURN items, or a statement that is not
// one SELECT gives no names: the caller declines rather than guess.
func TestTranslatedColumnNames(t *testing.T) {
	property := &pgsql.BinaryExpression{
		LOperand: pgsql.CompoundIdentifier{"n0", "properties"},
		Operator: pgsql.OperatorJSONField,
		ROperand: pgsql.NewLiteral("name", pgsql.Text),
	}
	count := pgsql.FunctionCall{Function: pgsql.FunctionCount, Parameters: []pgsql.Expression{pgsql.Wildcard{}}, CastType: pgsql.Int8}
	aliased := func(alias string, expr pgsql.Expression) *pgsql.AliasedExpression {
		return &pgsql.AliasedExpression{Expression: expr, Alias: pgsql.AsOptionalIdentifier(pgsql.Identifier(alias))}
	}
	query := func(items ...pgsql.SelectItem) pgsql.Query {
		return pgsql.Query{Body: pgsql.Select{Projection: items}}
	}

	for _, tc := range []struct {
		name    string
		stmt    pgsql.Statement
		columns int
		want    []string
		ok      bool
	}{
		{"aliased", query(aliased("n.name", property), aliased("Total", count)), 2, []string{"n.name", "Total"}, true},
		{"backticked alias", query(aliased("`object id`", property)), 1, []string{"object id"}, true},
		{"value alias", query(pgsql.AliasedExpression{Expression: count, Alias: pgsql.AsOptionalIdentifier("adminCount")}), 1, []string{"adminCount"}, true},
		{"truncated alias", query(aliased("n.averyveryveryveryveryveryveryveryveryveryveryverylongpropertyname", property)), 1,
			[]string{"n.averyveryveryveryveryveryveryveryveryveryveryverylongproperty"}, true},
		// The count-store fast path writes `count(*)::int8` with no alias.
		{"bare count", query(count), 1, []string{"count"}, true},
		{"bare count pointer", query(&count), 1, []string{"count"}, true},
		{"bare count beside an alias", query(aliased("n", pgsql.Identifier("n0")), count), 2, []string{"n", "count"}, true},
		{"bare property", query(property), 1, nil, false},
		{"bare identifier", query(pgsql.Identifier("n0")), 1, nil, false},
		{"unset alias on a property", query(&pgsql.AliasedExpression{Expression: property}), 1, nil, false},
		{"unset alias on a count", query(&pgsql.AliasedExpression{Expression: count}), 1, []string{"count"}, true},
		{"bare keyword call", query(pgsql.FunctionCall{Bare: true, Function: "current_date"}), 1, nil, false},
		{"query pointer", &pgsql.Query{Body: &pgsql.Select{Projection: []pgsql.SelectItem{aliased("n", pgsql.Identifier("n0"))}}}, 1, []string{"n"}, true},
		{"fewer columns than items", query(aliased("n", pgsql.Identifier("n0"))), 2, nil, false},
		{"more columns than items", query(aliased("n", pgsql.Identifier("n0")), aliased("m", pgsql.Identifier("n1"))), 1, nil, false},
		{"alias PostgreSQL rejects", query(aliased("``", property)), 1, nil, false},
		{"not a select", pgsql.Query{Body: pgsql.SetOperation{}}, 1, nil, false},
		{"not a query", pgsql.Insert{}, 1, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := translatedColumnNames(tc.stmt, tc.columns)
			if ok != tc.ok || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("translatedColumnNames = (%q, %v), want (%q, %v)", got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestTryCypherColumnNamesV1 checks the names TryCypher serves under V1
// against the ones dawgs v1.0's translation gives PostgreSQL, the
// count-store fast path included: `MATCH (n:V) RETURN count(n)` is lowered
// to a bare `count(*)`, which PostgreSQL names `count`, where the same
// count under a WHERE keeps the translator's `count(n)`. The translation is
// the running build's, so this runs on a dawgs v1.0 build only; the names
// against PostgreSQL itself are pinned by TestTryCypherKeysMatchOracle.
func TestTryCypherColumnNamesV1(t *testing.T) {
	if graphtest.TestDialect() != dialect.V1 {
		t.Skip("the names come from a dawgs v1.0 translation")
	}
	view := snapshot.NewView(v1ValuesBase(t, `{"name":"a","l":[1,2]}`, `{"name":"b"}`))

	for _, tc := range []struct {
		query string
		want  []string
	}{
		{`MATCH (n:V) RETURN count(n)`, []string{"count"}},
		{`MATCH (n:V) RETURN COUNT(n)`, []string{"count"}},
		{`MATCH (n:V) RETURN count(*)`, []string{"count"}},
		{`MATCH (n:V) RETURN count(n) AS adminCount`, []string{"adminCount"}},
		{`MATCH (n:V) WHERE n.name = 'a' RETURN count(n)`, []string{"count(n)"}},
		{`MATCH (n:V) WHERE n.name = 'a' RETURN COUNT(n)`, []string{"COUNT(n)"}},
		{`MATCH (n:V) RETURN count(DISTINCT n)`, []string{"count(distinct n)"}},
		{`MATCH (n:V) RETURN n.name, count(n)`, []string{"n.name", "count(n)"}},
		{`MATCH ()-[r:R]->() RETURN count(r)`, []string{"count"}},
		{`MATCH (n:V) WHERE n.name = 'a' RETURN n.name, id(n), size(n.l)`, []string{"n.name", "id(n)", "size(n.l)"}},
		{"MATCH (n:V) WHERE n.name = 'a' RETURN n.name AS `object id`, n AS Foo", []string{"object id", "Foo"}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			e, logs := v1ValuesEngine(t, view, dialect.V1)
			result, ok := e.TryCypher(context.Background(), nil, tc.query, nil)
			if !ok {
				t.Fatalf("TryCypher declined, want served\nlog:\n%s", logs.String())
			}
			defer result.Close()
			if !result.Next() {
				t.Fatal("no row")
			}
			if got := result.Keys(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Keys() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestTryCypherColumnNamesV1IgnoreOptimizerSetting serves the count-store
// fast path with the pg driver's optimizer setting off. dawgs v1.0's
// transaction.Query translates Cypher text with the optimizer on whatever
// that setting says (pg.SetOptimizedTranslation reaches only its builder
// queries), so PostgreSQL still names the column `count`; a gate that
// followed the setting would read the unoptimized `count(n)` instead.
func TestTryCypherColumnNamesV1IgnoreOptimizerSetting(t *testing.T) {
	if graphtest.TestDialect() != dialect.V1 {
		t.Skip("the names come from a dawgs v1.0 translation")
	}
	disableOptimizedTranslation(t)
	view := snapshot.NewView(v1ValuesBase(t, `{"name":"a"}`, `{"name":"b"}`))
	e, logs := v1ValuesEngine(t, view, dialect.V1)

	result, ok := e.TryCypher(context.Background(), nil, `MATCH (n:V) RETURN count(n)`, nil)
	if !ok {
		t.Fatalf("TryCypher declined, want served\nlog:\n%s", logs.String())
	}
	defer result.Close()
	if !result.Next() {
		t.Fatal("no row")
	}
	if got, want := result.Keys(), []string{"count"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Keys() = %q, want %q", got, want)
	}
}
