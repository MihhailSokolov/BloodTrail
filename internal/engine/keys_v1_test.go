// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"reflect"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/cypher/models/pgsql"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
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

// TestTranslatedOrderFollowsAliases pins how an ORDER BY item of a dawgs v1.0
// translation is read as sorting by a RETURN alias: the alias itself, the
// expression the final SELECT writes under it (parentheses aside), or,
// under DISTINCT, an inner column carrying that expression. Anything else,
// or an index the ORDER BY does not have, is not the alias.
func TestTranslatedOrderFollowsAliases(t *testing.T) {
	id := pgsql.RowColumnReference{Identifier: pgsql.CompoundIdentifier{"s0", "n0"}, Column: pgsql.ColumnID}
	other := pgsql.CompoundIdentifier{"s0", "n1"}
	aliased := func(alias string, expr pgsql.Expression) *pgsql.AliasedExpression {
		return &pgsql.AliasedExpression{Expression: expr, Alias: pgsql.AsOptionalIdentifier(pgsql.Identifier(alias))}
	}
	ordered := func(body pgsql.SetExpression, keys ...pgsql.Expression) pgsql.Query {
		q := pgsql.Query{Body: body}
		for _, key := range keys {
			q.OrderBy = append(q.OrderBy, &pgsql.OrderBy{Expression: key, Ascending: true})
		}
		return q
	}
	plain := pgsql.Select{Projection: []pgsql.SelectItem{aliased("g", id), aliased("X", other)}}
	distinct := pgsql.Select{
		Projection: []pgsql.SelectItem{aliased("g", pgsql.CompoundIdentifier{"s1", "g"})},
		From: []pgsql.FromClause{{Source: pgsql.AliasedExpression{
			Expression: pgsql.NewParenthetical(pgsql.Query{Body: pgsql.Select{
				Distinct:   true,
				Projection: []pgsql.SelectItem{aliased("g", id), aliased("i1", pgsql.NewParenthetical(id)), aliased("i2", other)},
			}}),
			Alias: pgsql.AsOptionalIdentifier("s1"),
		}}},
	}
	// The outer select names g after another inner column than the
	// aliased one: sorting by the carrier is not sorting by column g.
	misnamed := distinct
	misnamed.Projection = []pgsql.SelectItem{aliased("g", pgsql.CompoundIdentifier{"s1", "i2"})}
	check := func(column string) []interpret.OrderAliasCheck {
		return []interpret.OrderAliasCheck{{Index: 0, Column: column}}
	}

	for _, tc := range []struct {
		name      string
		stmt      pgsql.Statement
		sortItems int
		checks    []interpret.OrderAliasCheck
		want      bool
	}{
		{"the alias", ordered(plain, pgsql.Identifier("g")), 1, check("g"), true},
		{"a quoted alias", ordered(plain, pgsql.Identifier("X")), 1, check("X"), true},
		{"another alias", ordered(plain, pgsql.Identifier("X")), 1, check("g"), false},
		{"an identifier no column has", ordered(plain, pgsql.Identifier("h")), 1, check("h"), false},
		{"the aliased expression", ordered(plain, pgsql.NewParenthetical(pgsql.NewParenthetical(id))), 1, check("g"), true},
		{"another frame column", ordered(plain, other), 1, check("g"), false},
		{"the distinct carrier", ordered(distinct, pgsql.CompoundIdentifier{"s1", "i1"}), 1, check("g"), true},
		{"another distinct column", ordered(distinct, pgsql.CompoundIdentifier{"s1", "i2"}), 1, check("g"), false},
		{"another wrapper", ordered(distinct, pgsql.CompoundIdentifier{"s9", "i1"}), 1, check("g"), false},
		{"an outer column that is not the carried alias", ordered(misnamed, pgsql.CompoundIdentifier{"s1", "i1"}), 1, check("g"), false},
		{"an index past the ORDER BY", ordered(plain, pgsql.Identifier("g")), 1, []interpret.OrderAliasCheck{{Index: 1, Column: "g"}}, false},
		{"query pointer", func() pgsql.Statement { q := ordered(plain, pgsql.Identifier("g")); return &q }(), 1, check("g"), true},
		{"not a query", pgsql.Insert{}, 1, check("g"), false},
		// One translated ORDER BY item per Cypher one, in order, or the
		// index does not name the item the check is about.
		{"more ORDER BY items than the query has", ordered(plain, pgsql.Identifier("g"), pgsql.Identifier("X")), 1, check("g"), false},
		{"fewer ORDER BY items than the query has", ordered(plain, pgsql.Identifier("g")), 2, check("g"), false},
		{"as many ORDER BY items as the query has", ordered(plain, pgsql.Identifier("X"), pgsql.Identifier("g")), 2, []interpret.OrderAliasCheck{{Index: 1, Column: "g"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := translatedOrderFollowsAliases(tc.stmt, tc.sortItems, tc.checks); got != tc.want {
				t.Fatalf("translatedOrderFollowsAliases = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestOrderAliasesFollowDawgsV1Translation runs the plan's ORDER BY checks
// against the linked dawgs v1.0 translator for the shapes whose SQL was
// dumped on v1.0.0 and v1.0.2: every one sorts by the alias, except an
// alias g over id(u) beside the node g, which dawgs sorts by the node.
func TestOrderAliasesFollowDawgsV1Translation(t *testing.T) {
	if graphtest.TestDialect() != dialect.V1 {
		t.Skip("dawgs v1.0's ORDER BY resolution")
	}
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{1: "OBUser", 2: "OBGroup", 3: "OBMemberOf"})
	if err := b.AddNode(1, []snapshot.KindID{1}, []byte(`{"name": "u1"}`)); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	if err := b.AddNode(2, []snapshot.KindID{2}, []byte(`{"name": "g1", "v": 5}`)); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	b.AddEdge(10, 1, 2, 3)
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	view := snapshot.NewView(snap)
	const chain = `MATCH (u:OBUser)-[:OBMemberOf]->(g:OBGroup) `
	for query, want := range map[string]bool{
		`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY g`:                      true,
		`MATCH (g:OBGroup) RETURN DISTINCT g.v AS g ORDER BY g`:             true,
		`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY (g) DESC`:               true,
		`MATCH (g:OBGroup) RETURN DISTINCT g.v AS gv ORDER BY (gv)`:         true,
		`MATCH (g:OBGroup) RETURN id(g) AS i ORDER BY (i)`:                  true,
		`MATCH (g:OBGroup) WITH g, 1 AS k RETURN g.v AS k ORDER BY k`:       true,
		chain + `RETURN count(u) AS u ORDER BY u`:                           true,
		chain + `RETURN g, count(u) AS c ORDER BY (c)`:                      true,
		chain + `RETURN g.name AS name, id(u) AS g ORDER BY g DESC LIMIT 2`: false,
		chain + `RETURN id(u) AS g ORDER BY g`:                              false,
	} {
		t.Run(query, func(t *testing.T) {
			rq, err := frontend.ParseCypher(frontend.NewContext(), query)
			if err != nil {
				t.Fatalf("ParseCypher: %v", err)
			}
			q, ok := interpret.Plan(cypher.Copy(rq), view, dialect.V1)
			if !ok {
				t.Fatalf("Plan declined")
			}
			if len(q.OrderAliasesV1) == 0 {
				t.Fatalf("the plan records no ORDER BY check")
			}
			translation, err := translateAsPG(context.Background(), cypher.Copy(rq), snapshotKindMapper{kinds: view.Kinds()}, 1, dialect.V1)
			if err != nil {
				t.Fatalf("translate: %v", err)
			}
			if got := translatedOrderFollowsAliases(translation.Statement, len(q.Order), q.OrderAliasesV1); got != want {
				t.Fatalf("translatedOrderFollowsAliases = %v, want %v", got, want)
			}
		})
	}
}
