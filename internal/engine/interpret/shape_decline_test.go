// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// shapeDeclineSnapshot is ten users, each in one group and with an AdminTo
// edge to one computer.
func shapeDeclineSnapshot(t *testing.T) *snapshot.View {
	t.Helper()
	var nodes []execNodeSpec
	var edges []execEdgeSpec
	for i := uint64(0); i < 10; i++ {
		nodes = append(nodes,
			execNodeSpec{id: 100 + 3*i, kinds: []snapshot.KindID{1}},
			execNodeSpec{id: 101 + 3*i, kinds: []snapshot.KindID{2}},
			execNodeSpec{id: 102 + 3*i, kinds: []snapshot.KindID{3}})
		edges = append(edges,
			execEdgeSpec{id: 1000 + i, start: 100 + 3*i, end: 101 + 3*i, kind: 10},
			execEdgeSpec{id: 2000 + i, start: 100 + 3*i, end: 102 + 3*i, kind: 11})
	}
	return buildExecSnapshot(t, map[snapshot.KindID]string{1: "User", 2: "Group", 3: "Computer", 10: "MemberOf", 11: "AdminTo", 12: "Unused"}, nodes, edges)
}

// TestShapeDeclinesBeforeMatching: a pattern the executor cannot run declines
// before any row is matched, wherever it stands in the query. It used to be
// found only when its turn came, after everything before it had been matched
// in full.
func TestShapeDeclinesBeforeMatching(t *testing.T) {
	snap := shapeDeclineSnapshot(t)
	for _, query := range []string{
		// A node carried through WITH and matched again.
		`MATCH (u:User)-[:MemberOf]->(g:Group) WITH u, count(g) AS c MATCH (u)-[:AdminTo]->(h:Computer) RETURN u, h`,
		`MATCH (u:User) WITH u MATCH (u)-[:MemberOf]->(g:Group) RETURN u, g`,
		// A relationship list: in a later component, in an OPTIONAL MATCH,
		// after a WITH, and inside a chain.
		`MATCH (a:User)-[:AdminTo]->(b:Computer) MATCH (u:User)-[r:MemberOf*1..2]->(v:Group) RETURN a, v`,
		`MATCH (u:User) OPTIONAL MATCH (u)-[r:MemberOf*1..2]->(g:Group) RETURN u, g`,
		`MATCH (u:User) WITH u MATCH (a:User)-[r:MemberOf*1..2]->(b:Group) RETURN u, b`,
		`MATCH (u:User)-[:AdminTo]->(c:Computer) MATCH (x:Computer)<-[:AdminTo]-(y:User) MATCH (a:User)-[:MemberOf]->(b:Group)-[r:MemberOf*1..2]->(d:Group) RETURN u, d`,
		// A variable-length step that is not part of a plain chain.
		`MATCH (a:User)-[:AdminTo]->(b:Computer) MATCH (u:User)-[:MemberOf*1..2]->(v:Group) MATCH (u)-[:AdminTo]->(w:Computer) RETURN a, w`,
	} {
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("parse %s: %v", query, err)
		}
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			q, ok := Plan(rq, snap, d)
			if !ok {
				t.Logf("%v does not plan %s", d, query)
				continue
			}
			meter := &workMeter{budget: generousBudget}
			env := &Env{Dialect: d, Snap: snap, CaseMapping: CaseMappingUnicode, meter: meter}
			if _, err := runQuery(env, q, meter); !errors.Is(err, errUnsupportedStep) {
				t.Errorf("%v: err = %v, want errUnsupportedStep\nquery: %s", d, err, query)
			}
			if meter.work != 0 {
				t.Errorf("%v: declined after %d units of work, want none\nquery: %s", d, meter.work, query)
			}
		}
	}
}

// TestShapeOfAPartThatCannotMatchStillServes: a pattern over a relationship
// kind the graph has no edge of produces no rows whatever its shape, so the
// executor answers without running it.
func TestShapeOfAPartThatCannotMatchStillServes(t *testing.T) {
	snap := shapeDeclineSnapshot(t)
	for query, want := range map[string]int{
		`MATCH (a:User)-[r:Unused*1..2]->(b:Group) RETURN b`:                                                 0,
		`MATCH (u:User) OPTIONAL MATCH (u)-[r:Unused*1..2]->(g:Group) RETURN u, g`:                           10,
		`MATCH (u:User) WITH u MATCH (a:User)-[r:Unused*1..2]->(b:Group) RETURN u, b`:                        0,
		`MATCH (u:User)-[:Unused]->(g:Group) WITH u MATCH (a:User)-[r:MemberOf*1..2]->(b:Group) RETURN u, b`: 0,
	} {
		if rs := mustExec(t, snap, query, generousBudget); len(rs.Rows) != want {
			t.Errorf("%d rows, want %d\nquery: %s", len(rs.Rows), want, query)
		}
	}
}
