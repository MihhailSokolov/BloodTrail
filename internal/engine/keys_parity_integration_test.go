// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTryCypherKeysMatchOracle pins Result.Keys() parity between the engine
// and the pg driver for every projection-naming shape the interpreter
// serves: an explicit alias, a bare variable, and an unaliased property
// lookup (where PostgreSQL emits its placeholder column name, since dawgs
// generates the projection with no SQL alias). The oracle's own Keys()
// are the authority -- including their lifecycle: the pg driver's Keys()
// is populated by Next() (nil before the first call, and never populated
// at all for a zero-row result), so both sides are read the way a real
// caller reads them, before, during and after iteration.
func TestTryCypherKeysMatchOracle(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	kind := graph.StringKind("KeysNode")
	edgeKind := graph.StringKind("KeysEdge")
	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		a, err := tx.CreateNode(graph.NewProperties().Set("name", "alice").Set("objectid", "K-1"), kind)
		if err != nil {
			return err
		}
		b, err := tx.CreateNode(graph.NewProperties().Set("name", "bob").Set("objectid", "K-2"), kind)
		if err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(a.ID, b.ID, edgeKind, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// keysTrace reads a Result the way a caller does, recording Keys() at
	// every lifecycle point: before the first Next(), after each successful
	// Next(), and after Next() has returned false.
	keysTrace := func(result graph.Result) [][]string {
		defer result.Close()
		trace := [][]string{append([]string(nil), result.Keys()...)}
		for result.Next() {
			trace = append(trace, append([]string(nil), result.Keys()...))
		}
		return append(trace, append([]string(nil), result.Keys()...))
	}

	// What a v0.x build declines. Everything else has to be served, or a
	// decline would pass for parity.
	legacyDeclines := map[string]bool{
		`MATCH (n:KeysNode) RETURN id(n)`:                 true,
		`MATCH (n:KeysNode) RETURN toLower(n.name)`:       true,
		"MATCH (n:KeysNode) RETURN n.name AS `object id`": true,
	}
	for _, query := range []string{
		`MATCH (n:KeysNode) RETURN n`,
		`MATCH (n:KeysNode)-[r:KeysEdge]->(m:KeysNode) RETURN n, r, m`,
		`MATCH p = (n:KeysNode)-[:KeysEdge]->(m:KeysNode) RETURN p`,
		`MATCH (n:KeysNode) RETURN n.name`,
		`MATCH (n:KeysNode) RETURN n.name AS name`,
		`MATCH (n:KeysNode) RETURN n, n.name`,
		`MATCH (n:KeysNode) RETURN n.name, n.objectid`,
		`MATCH (n:KeysNode) RETURN toLower(n.name) AS lowered, n`,
		`MATCH (n:KeysNode) RETURN count(n) AS c`,
		// dawgs writes aliases unquoted, so pg folds them to lower case.
		`MATCH (n:KeysNode) RETURN count(n) AS adminCount`,
		`MATCH (n:KeysNode) RETURN n AS Foo`,
		`MATCH (N:KeysNode) RETURN N`,
		// RETURN-position aggregation: pg names an unaliased aggregate
		// after its function and an unaliased property lookup `?column?`,
		// which is where those rules in desugarReturnAggregates come from.
		`MATCH (n:KeysNode) RETURN count(n)`,
		`MATCH (n:KeysNode) RETURN count(*)`,
		`MATCH (n:KeysNode) RETURN n.name, count(n)`,
		`MATCH (n:KeysNode) RETURN n.name, count(n) ORDER BY count(n) DESC`,
		// OPTIONAL MATCH: the unmatched column has to come back as a null
		// with the SAME key and column count as a matched one, or the
		// result shape diverges from pg on exactly the rows the feature
		// exists to produce.
		`MATCH (n:KeysNode) OPTIONAL MATCH (n)-[:KeysEdge]->(m:KeysNode) RETURN n, m`,
		// Zero rows: the oracle never populates Keys at all for these.
		`MATCH (n:KeysNode) WHERE n.name = 'nobody' RETURN n.name`,
		`MATCH (n:KeysNode) WHERE n.name = 'nobody' RETURN n AS renamed`,
		// Shapes whose names differ between dawgs v0.x and v1.0 (spec 3.2,
		// S12): v1.0 names an unaliased item by its own Cypher text and keeps
		// an alias's case, except where its count-store fast path writes a
		// bare count(*), which PostgreSQL names `count`. Each dialect's
		// planner declines what it cannot name.
		`MATCH (n:KeysNode) RETURN COUNT(n)`,
		`MATCH (n:KeysNode) WHERE n.name = 'alice' RETURN count(n)`,
		`MATCH (n:KeysNode) WHERE n.name = 'alice' RETURN COUNT(n)`,
		`MATCH (n:KeysNode) RETURN count(DISTINCT n)`,
		`MATCH ()-[r:KeysEdge]->() RETURN count(r)`,
		`MATCH (n:KeysNode) RETURN (n.name)`,
		`MATCH (n:KeysNode) RETURN n.name AS Total`,
		`MATCH (n:KeysNode) RETURN id(n)`,
		`MATCH (n:KeysNode) RETURN toLower(n.name)`,
		"MATCH (n:KeysNode) RETURN n.name AS `object id`",
	} {
		t.Run(query, func(t *testing.T) {
			var engineTrace [][]string
			var served bool
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				result, ok := eng.TryCypher(ctx, tx, query, nil)
				served = ok
				if !ok {
					return nil
				}
				engineTrace = keysTrace(result)
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (engine): %v", err)
			}
			if !served {
				if graphtest.TestDialect() == dialect.V1 || !legacyDeclines[query] {
					t.Fatalf("declined, so nothing was compared: %s", query)
				}
				t.Skipf("the Legacy planner cannot name this column: %s", query)
			}

			var oracleTrace [][]string
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				oracleTrace = keysTrace(tx.Query(query, map[string]any{}))
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (oracle): %v", err)
			}

			if !reflect.DeepEqual(engineTrace, oracleTrace) {
				t.Fatalf("Keys() lifecycle diverges\nengine: %#v\noracle: %#v\nquery: %s", engineTrace, oracleTrace, query)
			}
		})
	}
}

// keysV1LongProperty is a property whose implicit dawgs v1.0 column name,
// "n." plus the name, is longer than the 63 bytes PostgreSQL keeps of an
// identifier.
const keysV1LongProperty = "averyveryveryveryveryveryveryveryveryveryveryverylongpropertyname"

// TestTryCypherColumnNamesAndTypesMatchOracle compares the column names and
// the values, Go types included, the engine serves with what the pg driver
// returns for the same query, over shapes whose names or types dawgs v1.0
// changed (spec 3.2): S12, an unaliased item named by its own Cypher text,
// an alias's case kept, a backticked alias decoded, a long name truncated,
// and the count-store fast path's bare `count`; S13, size() an int8; S15,
// coalesce() jsonb, the stored value under any default.
//
// Under a dawgs v1.0 build every query marked served must be served, so a
// decline cannot pass for parity. Under a v0.x build a query may decline
// (the Legacy planner cannot name many of these), and whatever it serves
// must match too; legacyFloor is how many it serves.
func TestTryCypherColumnNamesAndTypesMatchOracle(t *testing.T) {
	dsn := graphtest.PGAvailable(t)
	ctx := context.Background()

	pgDriver, pool := graphtest.OpenPG(t, dsn)
	graphtest.WipeGraph(t, pgDriver)

	if err := pgDriver.WriteTransaction(ctx, func(tx graph.Transaction) error {
		n, err := tx.CreateNode(graph.NewProperties().
			Set("name", "v1").Set("objectid", "O-1").Set("z", 0).Set("f", 1.5).Set("t", "7").
			Set("l", []any{1, 2}).Set("m", map[string]any{"a": 1}).Set("s", "[1]").Set("nul", nil).
			Set(keysV1LongProperty, "long"), graph.StringKind("KeysV1Node"))
		if err != nil {
			return err
		}
		peer, err := tx.CreateNode(graph.NewProperties().Set("name", "peer"), graph.StringKind("KeysV1Peer"))
		if err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(n.ID, peer.ID, graph.StringKind("KeysV1Edge"), graph.NewProperties())
		return err
	}); err != nil {
		t.Fatalf("seed graph: %v", err)
	}

	eng := New(pgDriver, pool, Config{Enabled: true, Dialect: graphtest.TestDialect(), Log: testEngineLogger()})
	if err := eng.RebuildNow(ctx, "manual"); err != nil {
		t.Fatalf("RebuildNow: %v", err)
	}

	// drain reads every row and the keys after the first one. A scalar is
	// kept as it came, Go type included; a node, which each side hands over
	// in its own raw form (a decoded JSON object from the v0.x pg driver),
	// is compared through the result's own mapper, the way a caller reads
	// it.
	drain := func(result graph.Result) ([]string, [][]any, error) {
		defer result.Close()
		var (
			keys []string
			rows [][]any
		)
		for result.Next() {
			if keys == nil {
				keys = append([]string{}, result.Keys()...)
			}
			row := append([]any(nil), result.Values()...)
			for i, v := range row {
				switch v.(type) {
				case nil, string, bool, int32, int64, float64, []any:
					continue
				}
				var node graph.Node
				if !result.Mapper().Map(v, &node) {
					if _, isObject := v.(map[string]any); !isObject {
						row[i] = fmt.Sprintf("unmapped %T", v)
					}
					continue
				}
				var props map[string]any
				if node.Properties != nil {
					props = node.Properties.Map
				}
				row[i] = map[string]any{"node": node.ID, "kinds": node.Kinds.Strings(), "properties": props}
			}
			rows = append(rows, row)
		}
		return keys, rows, result.Error()
	}

	const n = `MATCH (n:KeysV1Node) `
	const legacyFloor = 32
	compared := 0
	for _, tc := range []struct {
		query  string
		served bool // under a dawgs v1.0 build
	}{
		{n + `RETURN n.name`, true},
		{n + `RETURN n.name, n.objectid`, true},
		{n + `RETURN (n.name)`, true},
		{n + `RETURN n.name AS Total`, true},
		{n + `RETURN n AS Foo`, true},
		{`MATCH (N:KeysV1Node) RETURN N`, true},
		{n + `RETURN DISTINCT n.name`, true},
		{n + "RETURN n.name AS `object id`", true},
		{n + "RETURN n.name AS `object``id`", true},
		{n + "RETURN n.name AS `select`", true},
		{n + "RETURN n.name AS `Mixed Case`", true},
		{n + `RETURN n.` + keysV1LongProperty, true},
		// 32 two-byte characters: byte 63 falls inside the 32nd, which
		// PostgreSQL drops whole.
		{n + "RETURN n.name AS `" + strings.Repeat("é", 32) + "`", true},
		{n + `RETURN id(n)`, true},
		{n + `RETURN toLower(n.name), toUpper(n.name)`, true},
		{n + `RETURN labels(n)`, true},
		{n + `RETURN 'lit'`, true},
		{n + `RETURN n.f * 2.0`, true},
		{n + `RETURN 2.0 * n.f`, true},
		{`MATCH (a:KeysV1Node)-[r:KeysV1Edge]->(b) RETURN type(r)`, true},
		// S12: counts. The first three and the edge count take the fast path.
		{n + `RETURN count(n)`, true},
		{n + `RETURN COUNT(n)`, true},
		{n + `RETURN count(*)`, true},
		{`MATCH ()-[r:KeysV1Edge]->() RETURN count(r)`, true},
		{n + `RETURN count(n) AS adminCount`, true},
		{n + `WHERE n.name = 'v1' RETURN count(n)`, true},
		{n + `WHERE n.name = 'v1' RETURN COUNT(n)`, true},
		{n + `RETURN count(DISTINCT n)`, true},
		{n + `RETURN n.name, count(n)`, true},
		{n + `RETURN n, count(*)`, true},
		// S13.
		{n + `RETURN size(n.l)`, true},
		{n + `RETURN size(n.l) AS s`, true},
		// S15.
		{n + `RETURN coalesce(n.z, 'none')`, true},
		{n + `RETURN coalesce(n.z, 'none') AS c`, true},
		{n + `RETURN coalesce(n.missing, 'none') AS c`, true},
		{n + `RETURN coalesce(n.nul, 'none') AS c`, true},
		{n + `RETURN coalesce(n.f, 'none') AS c`, true},
		{n + `RETURN coalesce(n.t, 0) AS c`, true},
		{n + `RETURN coalesce(n.missing, 0) AS c`, true},
		{n + `RETURN coalesce(n.missing, n.z) AS c`, true},
		{n + `RETURN coalesce(n.l, 'none') AS c`, true},
		{n + `RETURN coalesce(n.m, 'none') AS c`, true},
		{n + `RETURN coalesce(n.s, 'none') AS c`, true},
		{n + `RETURN coalesce(n.missing, true) AS c`, true},
		{n + `RETURN coalesce(n.missing, 1.5) AS c`, true},
		{n + `RETURN coalesce(n.missing, n.nul) AS c`, true},
		// An integral float literal answer is a float64 in v1.0, which the
		// engine cannot tell from the integer: it declines.
		{n + `RETURN coalesce(n.missing, 2.0) AS c`, false},
		{n + `RETURN coalesce(n.z, 2.0) AS c`, true},
		// A coalesce() carried through WITH is still the jsonb column.
		{n + `WITH n, coalesce(n.z, 'none') AS c RETURN c`, false},
		// Two columns PostgreSQL names alike.
		{n + "RETURN n.name AS x, n.objectid AS `x`", false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			var (
				engKeys []string
				engRows [][]any
				served  bool
			)
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				result, ok := eng.TryCypher(ctx, tx, tc.query, nil)
				if served = ok; !ok {
					return nil
				}
				var err error
				engKeys, engRows, err = drain(result)
				return err
			}); err != nil {
				t.Fatalf("ReadTransaction (engine): %v", err)
			}

			var (
				pgKeys []string
				pgRows [][]any
				pgErr  error
			)
			if err := pgDriver.ReadTransaction(ctx, func(tx graph.Transaction) error {
				pgKeys, pgRows, pgErr = drain(tx.Query(tc.query, map[string]any{}))
				return nil
			}); err != nil {
				t.Fatalf("ReadTransaction (oracle): %v", err)
			}

			if !served {
				if tc.served && graphtest.TestDialect() == dialect.V1 {
					t.Fatalf("declined under dawgs v1.0, want served (oracle keys %q, rows %#v, err %v)", pgKeys, pgRows, pgErr)
				}
				t.Skipf("declined: %s", tc.query)
			}
			compared++
			if pgErr != nil {
				t.Fatalf("engine served keys %q rows %#v where PostgreSQL fails: %v", engKeys, engRows, pgErr)
			}
			if !reflect.DeepEqual(engKeys, pgKeys) {
				t.Fatalf("keys: engine %q, oracle %q", engKeys, pgKeys)
			}
			if !reflect.DeepEqual(engRows, pgRows) {
				t.Fatalf("rows: engine %#v, oracle %#v", engRows, pgRows)
			}
		})
	}
	if compared < legacyFloor {
		t.Fatalf("only %d of these queries were served and compared, want at least %d", compared, legacyFloor)
	}
}
