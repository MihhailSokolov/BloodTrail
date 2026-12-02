// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTryCypherOrderByNameResolutionMatchesOracle compares ORDER BY names
// that are both a RETURN alias and something else -- a MATCH variable, a
// carried COUNT or constant, or another alias once PostgreSQL folds it to
// lower case -- with PostgreSQL. dawgs v0.x sorts a bound name by the
// binding (`RETURN g.v AS g ORDER BY g` is `order by s0.n0`) and emits any
// other name as the unquoted alias, so the engine, which sorted by the alias,
// served other rows (`... ORDER BY g LIMIT 1` returned [null] where
// PostgreSQL returns [5]) and served shapes PostgreSQL rejects (42803,
// 42P10, 42702). dawgs v1.0 sorts by the alias almost everywhere, quotes an
// alias folding would change and resolves a parenthesised alias to its
// expression, so under V1 most of these shapes serve.
//
// Row order is compared exactly: every query sorts. A shape the engine can
// not reproduce may decline, but if it is served it must be PostgreSQL's
// answer in PostgreSQL's order, and never where PostgreSQL raises an error;
// the shapes where the alias and the binding agree must stay served (their
// sort keys are unique, so PostgreSQL's order is fully determined).
func TestTryCypherOrderByNameResolutionMatchesOracle(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()
	v1 := graphtest.TestDialect() == dialect.V1

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	user, group, memberOf := graph.StringKind("OBUser"), graph.StringKind("OBGroup"), graph.StringKind("OBMemberOf")
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		nodes := map[string]*graph.Node{}
		for _, n := range []struct {
			name  string
			kind  graph.Kind
			props map[string]any
		}{
			{"u1", user, nil}, {"u2", user, nil}, {"u3", user, nil}, {"u4", user, nil},
			{"g1", group, map[string]any{"v": 5}},
			{"g2", group, map[string]any{"v": nil}},
			{"g3", group, nil},
			{"g4", group, map[string]any{"v": 1}},
		} {
			props := graph.NewProperties().Set("name", n.name)
			for k, v := range n.props {
				props.Set(k, v)
			}
			node, err := tx.CreateNode(props, n.kind)
			if err != nil {
				return err
			}
			nodes[n.name] = node
		}
		for _, e := range [][2]string{
			{"u1", "g1"},
			{"u1", "g2"}, {"u2", "g2"},
			{"u1", "g3"}, {"u2", "g3"}, {"u3", "g3"},
			{"u1", "g4"}, {"u2", "g4"}, {"u3", "g4"}, {"u4", "g4"},
		} {
			if _, err := tx.CreateRelationshipByIDs(nodes[e[0]].ID, nodes[e[1]].ID, memberOf, graph.NewProperties()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// render reads every row in the order the result yields it: a node as
	// its name, a scalar as its Go type and value.
	render := func(result graph.Result) ([]string, error) {
		defer result.Close()
		var rows []string
		for result.Next() {
			row := ""
			for _, v := range result.Values() {
				var node graph.Node
				switch {
				case v == nil:
					row += "null|"
				case isScalarValue(v):
					row += fmt.Sprintf("%T:%v|", v, v)
				case result.Mapper().Map(v, &node) && node.Properties != nil && node.Properties.Exists("name"):
					name, _ := node.Properties.Get("name").String()
					row += "node:" + name + "|"
				default:
					row += fmt.Sprintf("%T:%v|", v, v)
				}
			}
			rows = append(rows, row)
		}
		return rows, result.Error()
	}

	const chain = `MATCH (u:OBUser)-[:OBMemberOf]->(g:OBGroup) `
	const counted = chain + `WITH g, count(u) AS c `
	for _, tc := range []struct {
		query     string
		mustServe bool
	}{
		// The alias shadows a MATCH variable. dawgs v1.0 sorts by the alias
		// (`order by g`), as the engine does, except where its scope keeps
		// the binding: `id(u) AS g` beside g.name is `order by s0.n1`, the
		// node g. Under V1 the engine serves what the translation shows it
		// sorts by the alias.
		{`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY g`, v1},
		{`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY g LIMIT 1`, v1},
		{`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY g DESC`, v1},
		{`MATCH (g:OBGroup) RETURN DISTINCT g.v AS g ORDER BY g`, v1},
		{chain + `RETURN g.name AS name, id(u) AS g ORDER BY g DESC LIMIT 2`, false},
		{chain + `RETURN count(u) AS u ORDER BY u`, v1},
		{chain + `RETURN g, count(u) AS u ORDER BY u DESC`, v1},
		// The alias shadows a carried COUNT or constant. dawgs v1.0 sorts by
		// the alias, while the engine sorts a carried COUNT's name by the
		// count, as v0.x does, so the shadowed COUNT declines under both.
		{counted + `RETURN g.name AS name, g.v AS c ORDER BY c DESC LIMIT 1`, false},
		{counted + `RETURN g.name AS name, g.v AS c ORDER BY c LIMIT 2`, false},
		{counted + `RETURN DISTINCT g.v AS c ORDER BY c`, false},
		{counted + `RETURN g.v AS g ORDER BY g DESC LIMIT 2`, v1},
		{`MATCH (g:OBGroup) WITH g, 1 AS k RETURN g.v AS k ORDER BY k`, v1},
		// Two aliases PostgreSQL folds to one column name. dawgs v1.0
		// quotes an alias that folding would change, so they stay two.
		{`MATCH (g:OBGroup) RETURN g.v AS x, id(g) AS X ORDER BY X DESC`, v1},
		{`MATCH (g:OBGroup) RETURN g.v AS x, id(g) AS X ORDER BY x DESC`, v1},
		{chain + `RETURN g, count(u) AS c, count(DISTINCT u) AS C ORDER BY c DESC`, v1},
		// PostgreSQL accepts this one (c is the binding, so it is not
		// ambiguous); declining it under Legacy is a deliberate over-decline.
		{counted + `RETURN c, g.v AS C ORDER BY c`, v1},
		{counted + `RETURN c, g.v AS C ORDER BY C LIMIT 2`, v1},
		// A parenthesised name: dawgs v0.x emits `order by (i0)` (42703),
		// v1.0 the aliased expression itself.
		{`MATCH (g:OBGroup) RETURN id(g) AS i ORDER BY (i)`, v1},
		{`MATCH (g:OBGroup) RETURN g, id(g) AS i ORDER BY (i) LIMIT 1`, v1},
		{chain + `RETURN g, count(u) AS c ORDER BY (c)`, v1},
		{`MATCH (g:OBGroup) RETURN count(g) AS c ORDER BY (c)`, v1},
		{`MATCH (g:OBGroup) RETURN DISTINCT g.v AS gv ORDER BY (gv) DESC`, v1},
		{`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY (g) DESC LIMIT 2`, v1},
		// A name PostgreSQL reserves, emitted unquoted: 42601, or -- user is
		// current_user there -- a constant sort key.
		{`MATCH (g:OBGroup) RETURN id(g) AS select ORDER BY select`, false},
		{`MATCH (g:OBGroup) RETURN id(g) AS table ORDER BY table`, false},
		{`MATCH (g:OBGroup) RETURN id(g) AS group ORDER BY group DESC`, false},
		{`MATCH (g:OBGroup) RETURN count(g) AS select ORDER BY select`, false},
		{`MATCH (g:OBGroup) RETURN g.v AS left ORDER BY left LIMIT 2`, false},
		{`MATCH (g:OBGroup) RETURN g.v AS user ORDER BY user`, false},
		// The same words with a capital: dawgs v1.0 quotes them, v0.x folds
		// them back to the reserved word.
		{`MATCH (g:OBGroup) RETURN id(g) AS Group ORDER BY Group DESC`, v1},
		{`MATCH (g:OBGroup) RETURN g.v AS User ORDER BY User`, v1},
		{`MATCH (g:OBGroup) RETURN count(g) AS Select ORDER BY Select`, v1},
		// Alias and binding agree: still served.
		{counted + `RETURN g, c ORDER BY c`, true},
		{counted + `RETURN g, c ORDER BY c DESC LIMIT 2`, true},
		{counted + `RETURN g ORDER BY c DESC`, true},
		{counted + `RETURN g.name AS g ORDER BY c`, true},
		{chain + `RETURN g.name AS name, count(u) AS c ORDER BY c DESC`, true},
		{chain + `RETURN g, count(u) AS g2 ORDER BY g2 DESC`, true},
		{`MATCH (g:OBGroup) RETURN g.v AS gv ORDER BY gv`, true},
		// dawgs v1.0 sorts by `i0.properties`, a table no FROM names
		// (42P01): see TestTryCypherShadowedBindingFollowsTheDialect.
		{`MATCH (g:OBGroup) RETURN g.v AS g ORDER BY g.v`, !v1},
		{`MATCH (g:OBGroup) RETURN id(g) AS i ORDER BY i DESC`, true},
		{`MATCH (g:OBGroup) RETURN id(g) AS name ORDER BY name`, true},
		{`MATCH (g:OBGroup) RETURN id(g) AS value ORDER BY value DESC`, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			var (
				served     bool
				engineRows []string
				engineErr  error
			)
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				var result graph.Result
				if result, served = eng.TryCypher(ctx, tx, tc.query, nil); served {
					engineRows, engineErr = render(result)
				}
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (engine): %v", err)
			}
			if !served {
				if tc.mustServe {
					t.Fatalf("TryCypher declined a shape where the alias and the binding agree")
				}
				return
			}
			if engineErr != nil {
				t.Fatalf("served result failed: %v", engineErr)
			}

			var (
				oracleRows []string
				oracleErr  error
			)
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				oracleRows, oracleErr = render(tx.Query(tc.query, map[string]any{}))
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (oracle): %v", err)
			}
			if oracleErr != nil {
				t.Fatalf("engine served %v; PostgreSQL raises an error: %v", engineRows, oracleErr)
			}
			if !reflect.DeepEqual(engineRows, oracleRows) {
				t.Fatalf("engine served %v, PostgreSQL returns %v", engineRows, oracleRows)
			}
		})
	}
}

// TestTryCypherShadowedBindingFollowsTheDialect: once a projection item is
// aliased with the name of a node or relationship it does not itself project
// (`RETURN g.v AS g`), dawgs v1.0 resolves every later reference to that name
// -- in a later item, an aggregate's argument or the ORDER BY -- to the
// alias's own identifier, which no FROM clause names: `select ((s0.n0).
// properties -> 'v') as g from s0 order by (i0.properties -> 'v')`, 42P01
// ("missing FROM-clause entry for table i0"). PostgreSQL raises it while
// analysing the statement, so it fails whatever the graph holds -- over a
// kind no node carries too (asserted below) -- which makes it a translation
// defect: the engine declines these under V1 rather than answer what
// dawgs v1.0 cannot translate. dawgs v0.x keeps the binding (`order by
// ((s0.n0).properties -> 'v')`), and the engine serves its answer.
// Referencing the binding before the shadowing item, or aliasing a variable
// as itself, keeps the binding under both.
func TestTryCypherShadowedBindingFollowsTheDialect(t *testing.T) {
	pgDriver, _, eng, _ := seedPlannerShapeGraph(t, []plannerShapeNode{
		{kinds: []string{"SbUser"}, props: map[string]any{"name": "u1"}},
		{kinds: []string{"SbUser"}, props: map[string]any{"name": "u2"}},
		{kinds: []string{"SbGroup"}, props: map[string]any{"name": "g1", "v": 5}},
		{kinds: []string{"SbGroup"}, props: map[string]any{"name": "g2", "v": 1}},
	}, []plannerShapeEdge{{0, 2, "SbMemberOf"}, {1, 2, "SbMemberOf"}, {1, 3, "SbMemberOf"}})
	v1 := graphtest.TestDialect() == dialect.V1

	// legacy marks the shapes the engine serves under Legacy; it declines
	// the others there for reasons of their own (a sort key it does not
	// project, a WITH that renames).
	shadowed := []struct {
		query  string
		legacy bool
	}{
		{`MATCH (g:SbGroup) RETURN g.v AS g ORDER BY g.v`, true},
		{`MATCH (g:SbGroup) RETURN g.v AS g ORDER BY g.v DESC LIMIT 1`, true},
		{`MATCH (g:SbGroup) RETURN g.v AS g, g.name AS n`, true},
		{`MATCH (u:SbUser)-[:SbMemberOf]->(g:SbGroup) RETURN g.name AS u, count(u) AS c ORDER BY c`, true},
		{`MATCH (u:SbUser)-[r:SbMemberOf]->(g:SbGroup) RETURN u.name AS r, type(r) AS t`, true},
		{`MATCH (g:SbGroup) RETURN g.v AS g ORDER BY toLower(g.name)`, false},
		{`MATCH (g:SbGroup) RETURN id(g) AS g ORDER BY id(g)`, false},
		{`MATCH (g:SbGroup) RETURN DISTINCT g.v AS g ORDER BY g.v`, false},
		{`MATCH (g:SbGroup) WITH g.v AS g, g.name AS n RETURN g, n`, false},
	}
	var cases []typedCase
	for _, tc := range shadowed {
		cases = append(cases, typedCase{tc.query, tc.legacy && !v1})
	}
	assertTypedCasesMatchOracle(t, pgDriver, eng, cases)
	if v1 {
		// 42P01, or 42703 where the alias lands in a column position
		// (`count(i0)`): either way a statement PostgreSQL rejects before
		// reading a row.
		refused := []string{
			`MATCH (g:SbNoSuchKind) RETURN g.v AS g ORDER BY g.v`,
			`MATCH (g:SbNoSuchKind) RETURN g.v AS g, g.name AS n`,
		}
		for _, tc := range shadowed {
			refused = append(refused, tc.query)
		}
		for _, q := range refused {
			if _, pgErr := servedOracleRows(t, pgDriver, q); sqlstateClass(pgErr) != "42" {
				t.Errorf("%s: PostgreSQL returned error %v, want a class 42 SQLSTATE", q, pgErr)
			}
		}
		for _, tc := range shadowed {
			if rows, served := servedTypedRows(t, pgDriver, eng, tc.query); served {
				t.Errorf("%s: served %v under V1, want a decline", tc.query, rows)
			}
		}
	}

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (g:SbGroup) RETURN g.name AS n, g.v AS g`, true},
		{`MATCH (g:SbGroup) RETURN g AS g ORDER BY g.v`, true},
		{`MATCH (g:SbGroup) RETURN g.v AS gv ORDER BY g.v`, true},
		{`MATCH (u:SbUser)-[:SbMemberOf]->(g:SbGroup) RETURN u.name AS g, count(u) AS c ORDER BY c`, true},
	})
}

// servedOracleRows runs query through the plain pg driver and returns its
// rendered rows or its error.
func servedOracleRows(t *testing.T, pgDriver *pg.Driver, query string) ([]string, error) {
	t.Helper()
	var (
		rows []string
		qerr error
	)
	if err := pgDriver.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		rows, qerr = renderTypedRows(tx.Query(query, map[string]any{}))
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction (oracle): %v", err)
	}
	return rows, qerr
}
