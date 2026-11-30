// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"
)

// TestTryCypherLongAliasKeysMatchOracle compares the Keys() of a projection
// whose alias is longer than the 63 bytes PostgreSQL keeps of an identifier.
// Under dawgs v0.x the engine folded the alias to lower case but did not
// truncate it, so it reported all 70 characters where PostgreSQL reports 63;
// v1.0 already truncated. Each query must be served under both dialects.
func TestTryCypherLongAliasKeysMatchOracle(t *testing.T) {
	g := seedPathParityGraph(t, twoEdgeKindFixture())
	ctx := context.Background()
	long := "Long" + strings.Repeat("a", 66)
	keys := func(result graph.Result) []string {
		defer result.Close()
		var out []string
		for result.Next() {
			out = append([]string(nil), result.Keys()...)
		}
		return out
	}
	for _, q := range []string{
		`MATCH (n:RU) RETURN n.name AS ` + long,
		`MATCH (` + long + `:RU) RETURN ` + long,
		`MATCH (n:RU) RETURN count(n) AS ` + long,
		`MATCH (n:RU) WITH count(n) AS ` + long + ` RETURN ` + long,
		`MATCH (n:RU) RETURN n.name AS ` + strings.Repeat("a", 62) + `é`,
	} {
		var engineKeys []string
		served := false
		if err := g.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
			if result, ok := g.eng.TryCypher(ctx, tx, q, nil); ok {
				served = true
				engineKeys = keys(result)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !served {
			t.Errorf("engine declined a shape it must serve\nquery: %s", q)
			continue
		}
		var oracleKeys []string
		var oracleErr error
		if err := g.pg.ReadTransaction(ctx, func(tx graph.Transaction) error {
			result := tx.Query(q, map[string]any{})
			oracleKeys = keys(result)
			oracleErr = result.Error()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if oracleErr != nil {
			t.Errorf("PostgreSQL raises %v\nquery: %s", oracleErr, q)
			continue
		}
		if !reflect.DeepEqual(engineKeys, oracleKeys) {
			t.Errorf("Keys() = %q, PostgreSQL %q\nquery: %s", engineKeys, oracleKeys, q)
		}
	}
}
