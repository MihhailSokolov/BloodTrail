// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestTryCypherEntityComparedWithScalarMatchesOracle compares a node or edge
// variable against a scalar, and against a list of scalars, with
// PostgreSQL. dawgs compares the variable's composite value as it is --
// `n0 <> 5`, `n0 = any(array[1, 2]::int8[])` -- which PostgreSQL rejects
// before reading a row: `operator does not exist: node <> integer`
// (42883), or `input of anonymous composite types is not implemented`
// (0A000) for a string, `cannot cast type node to integer` (42846) against
// size(). The planner typed the variable as unknown, which it treated as
// comparable with anything, and the engine served every node for `n <>
// 'a'`. A null, another node and an empty list stay served.
//
// Under dawgs v1.0 the empty list is `array []::anyarray`, which PostgreSQL
// refuses too (42P18); the engine serves the answer the fixture pins, every
// node (TestTryCypherEmptyListMembershipIsPinned).
func TestTryCypherEntityComparedWithScalarMatchesOracle(t *testing.T) {
	pgDriver, _, eng, _ := seedPlannerShapeGraph(t, []plannerShapeNode{
		{kinds: []string{"EcNode"}, props: map[string]any{"name": "a", "tags": []any{"t1", "t2"}}},
		{kinds: []string{"EcNode"}, props: map[string]any{"name": "b"}},
	}, []plannerShapeEdge{{0, 1, "EcRel"}})

	const emptyList = `MATCH (n:EcNode) WHERE NOT n IN [] RETURN n`
	if graphtest.TestDialect() == dialect.V1 {
		if rows, served := servedTypedRows(t, pgDriver, eng, emptyList); !served || !sameRows(rows, []string{"node:a|", "node:b|"}) {
			t.Errorf("%s: served=%v rows %v, want every node", emptyList, served, rows)
		}
		assertPostgresRefuses(t, pgDriver, "42P18", []string{emptyList})
	} else {
		assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{{emptyList, true}})
	}

	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:EcNode) WHERE n = null RETURN n`, true},
		{`MATCH (n:EcNode) WHERE n <> null RETURN n`, true},
		{`MATCH (a)-[:EcRel]->(b) WHERE a <> b RETURN a`, true},

		{`MATCH (n:EcNode) WHERE n = 5 RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n <> 5 RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n = 'x' RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n <> 'a' RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n = true RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n <> false RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n = 1.5 RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n = -1 RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n <> id(n) RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n <> size(n.tags) RETURN n`, false},
		{`MATCH (n:EcNode) WHERE (n) <> 5 RETURN n`, false},
		{`MATCH (n:EcNode) WHERE n IN [1, 2] RETURN n`, false},
		{`MATCH (n:EcNode) WHERE NOT n IN [1, 2] RETURN n`, false},
		{`MATCH (n:EcNode) WHERE NOT n IN ['a'] RETURN n`, false},
		{`MATCH (a)-[r:EcRel]->(b) WHERE r <> 5 RETURN a`, false},
		{`MATCH (a)-[r:EcRel]->(b) WHERE NOT r IN [1] RETURN a`, false},
	})
}
