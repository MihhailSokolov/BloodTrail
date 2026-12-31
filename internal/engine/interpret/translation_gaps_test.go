// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// TestPlanDeclinesTranslationGaps pins, for each rule of translation_gaps.go
// and for finalizeShortestPaths' reading of pattern predicates, the shapes
// the running dawgs answers differently or PostgreSQL rejects, and the
// neighbours it answers alike, which stay planned.
// TestTryCypherTranslationGapsAreDeclined (package engine) holds a few of
// them against PostgreSQL.
func TestPlanDeclinesTranslationGaps(t *testing.T) {
	snap := endpointSuffixSnapshot(t)
	const carried = ` AS k MATCH (x) WHERE x IN k RETURN x`
	const or = `MATCH (x) WHERE x.v = 1 OR x.v = 2 `

	for _, tc := range []struct {
		name string
		// declined is refused under both dialects, v1Declined under
		// dialect.V1 and legacyDeclined under dialect.Legacy only; kept is
		// planned under both. v1Kept is planned under dialect.V1, where
		// dialect.Legacy declines it for a reason of its own.
		declined, v1Declined, legacyDeclined, kept, v1Kept []string
	}{
		{
			name: "a conjunct moved into another conjunct's pattern predicate",
			declined: []string{
				`MATCH (n) WHERE (n.v = 5 AND (n)-[:R]->()) AND NOT (n)-[:T]->() RETURN n`,
				`MATCH (n) WHERE (n.v = 5 OR (n)-[:R]->()) AND NOT (n)-[:T]->() RETURN n`,
				`MATCH (n) WHERE NOT (n)-[:T]->() AND (n.v = 5 OR (n)-[:R]->()) RETURN n`,
				`MATCH (n) WHERE (n)-[:T]->() AND NOT (n.v <> 5 AND (n)-[:R]->()) RETURN n`,
				`MATCH (n) WHERE NOT (n)-[:T]->() AND (n.v = 5 OR (n)--()) RETURN n`,
				`MATCH (a), (b) WHERE (a.v = 5 OR (a)-[:R]->()) AND NOT (b.v < 100 AND (b)-[:T]->()) RETURN a, b`,
				`MATCH (a)-[:R*1..]->(b) WHERE (a.v = 5 OR (a)-[:T]->()) AND NOT (b)-[:T]->() RETURN a, b`,
				// A test against an empty list is a constant to dawgs.
				`MATCH (n) WHERE (n.v IN [] OR (n)-[:R]->()) AND NOT (n.v = 1 AND (n)-[:T]->()) RETURN n`,
			},
			kept: []string{
				`MATCH (n) WHERE n.v = 5 AND (n)-[:R]->() AND NOT (n)-[:T]->() RETURN n`,
				`MATCH (n) WHERE (n.v = 5 AND (n)-[:R]->() AND NOT (n)-[:T]->()) RETURN n`,
				`MATCH (n) WHERE NOT (n)-[:R]->() AND NOT (n)-[:T]->() RETURN n`,
				`MATCH (n) WHERE ((n)-[:R]->() OR (n)-[:U]->()) AND NOT (n)-[:T]->() RETURN n`,
				`MATCH (n) WHERE (n.v = 5 OR (n)-[:R]->()) AND n.v = 7 RETURN n`,
				`MATCH (n) WHERE n.v = 5 OR (n)-[:R]->() AND NOT (n)-[:T]->() RETURN n`,
				// Conjuncts naming the same variables are one constraint.
				`MATCH (n) WHERE (n.v = 5 OR (n)-[:R]->()) AND NOT (n.v = 1 AND (n)-[:T]->()) RETURN n`,
			},
		},
		{
			name: "a shortest path whose end no condition of its own filters in the search",
			declined: []string{
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND (b)-[:R]->() RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND (b)--() RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND NOT (b)-[:T]->() RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND (b.v < 100 OR (b)--()) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND NOT b.v IN [] RETURN a, b`,
				// Conjuncts naming the same variables wait together.
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND b.v < 100 AND (b.v = 1 OR (b)-[:R]->()) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND b:Group AND (b.v = 1 OR (b)-[:R]->()) RETURN a, b`,
			},
			kept: []string{
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE a <> b AND (b)-[:R]->() RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE a <> b AND (b.v = 1 OR (b)-[:R]->()) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND b.v < 100 AND (b)-[:R]->() RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND NOT b:Group RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND NOT b.v IN [5] RETURN a, b`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a <> b AND (a)-[:R]->() RETURN a, b`,
				`MATCH shortestPath((b)<-[:R*1..]-(a:User)) WHERE a <> b AND (b)-[:R]->() RETURN a, b`,
			},
		},
		{
			name: "a shortest path with a filter on an end that waits for the search",
			declined: []string{
				`MATCH shortestPath((a)-[:R*1..]->(b)) WHERE (a:User AND b:Group) RETURN a, b`,
				`MATCH p = shortestPath((a)-[:R*1..]->(b)) WHERE (a:User AND b:Group) RETURN p`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE (a.v < 100 AND b:Group) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND (a.v < 100 AND b.v < 100) RETURN a, b`,
				`MATCH allShortestPaths((a)-[:R*1..]->(b)) WHERE a <> b AND (a:User AND b:Group) RETURN a, b`,
				// Without a <> b the search may meet a node that is both ends.
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE (a:User AND b.v < 100) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE b.v < 100 AND (a.v = 1 AND b.v = 2) RETURN a, b`,
				`MATCH allShortestPaths((a:User)-[:R*1..]->(b:Group)) WHERE (a.v = 1 AND b.v = 2) RETURN a, b`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE (a:User AND (b)-[:R]->()) RETURN a, b`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a:User AND (a.v = 1 OR (a)-[:R]->()) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE (a)-[:R]->() AND (b)-[:T]->() RETURN a, b`,
			},
			legacyDeclined: []string{
				`MATCH allShortestPaths((a:User)-[:R*1..]->(b:Group)) WHERE a <> b AND (a.v = 1 AND b.v = 2) RETURN a, b`,
			},
			kept: []string{
				`MATCH shortestPath((a)-[:R*1..]->(b)) WHERE a:User AND b:Group RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE a <> b AND (b:Group AND b.v < 100) RETURN a, b`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE (a <> b AND a:User AND b.v < 100) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b)) WHERE id(b) <> id(a) AND b.v < 100 AND (a.v = 1 AND b.v = 2) RETURN a, b`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a <> b AND a:User AND (a.v = 1 OR (a)-[:R]->()) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE (a.v = 1 OR b.v = 2) RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE (a)-[:R]->() RETURN a, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE a <> b AND (a)-[:R]->() AND (b)-[:T]->() RETURN a, b`,
				`MATCH (a)-[:R*1..]->(b) WHERE (a:User AND b:Group) RETURN a, b`,
			},
		},
		{
			name: "an expansion from a bound node, started from its filtered end",
			declined: []string{
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND b:Group RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group {v: 2}) WHERE b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c {v: 2}) WHERE b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)<-[:R*0..]-(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*3..3]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND 1 = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v IN [] RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND (b.v = 1 OR c.v IN []) RETURN b, c`,
				`MATCH (a)-[:R]->(b) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND a.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE b.v = 1 MATCH (e) WHERE c.v = 2 RETURN b, c`,
				// A label or map on an earlier node is such a condition.
				`MATCH (a) MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (a:User)-[:T]->(d) WHERE c.v = 2 RETURN a, d`,
				`MATCH (a) MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (d)-[:T]->(a:User) WHERE c.v = 2 RETURN a, d`,
				`MATCH (a) MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (a {v: 1})-[:T]->(d) WHERE c.v = 2 RETURN a, d`,
				`MATCH (a), (b) MATCH (b)-[:R*1..]->(c {v: 2}), (a:User)-[:T]->(d) RETURN a, d`,
				`MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (d)-[:T]->(e)<-[:T]-(b:User) WHERE c.v = 2 RETURN b, d`,
			},
			kept: []string{
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE c.v IN [2] RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group) WHERE b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) WHERE b.v = 1 MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 RETURN b, c`,
				`MATCH (b:User) MATCH p = (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN p`,
				`MATCH (b:User) MATCH (c:Group)-[:R*1..]->(b) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*2..2]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) MATCH (b)-[:R*1..]->(c:Group)-[:T]->(e) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User), (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b:User) OPTIONAL MATCH (b)-[:R*1..]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (b) MATCH (b:User)-[:R*1..]->(c:Group) WHERE c.v = 2 AND b.v = 1 RETURN b, c`,
				`MATCH (a) MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (a)-[:T]->(d) WHERE c.v = 2 RETURN a, d`,
				`MATCH (a) MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (a)-[:T]->(d:User) WHERE c.v = 2 RETURN a, d`,
				`MATCH (a) MATCH (b) MATCH (a:User)-[:T]->(d), (b)-[:R*1..]->(c:Group) WHERE c.v = 2 RETURN a, d`,
				`MATCH (a:User) MATCH (b) MATCH (b)-[:R*1..]->(c:Group), (a)-[:T]->(d) WHERE c.v = 2 RETURN a, d`,
			},
		},
		{
			name: "a condition over both ends of an expansion and an earlier node",
			declined: []string{
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a)-[r:R]->(b)-[:R*1..]->(c) WHERE id(r) = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a) MATCH (b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a), (b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a), (b)-[:R*1..]->(c), (d) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 OR d.v IN [] RETURN a, c`,
				`MATCH (a) MATCH (b)-[:R*0..0]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a) WITH a MATCH (b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
			},
			legacyDeclined: []string{
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c)-[:T]->(d) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
			},
			kept: []string{
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 RETURN a, c`,
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE a.v = 1 OR c.v = 3 RETURN a, c`,
				`MATCH (a), (b)-[:R*1..]->(c), (d) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 OR d.v = 4 RETURN a, c`,
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE a.v = 1 AND b.v = 2 AND c.v = 3 RETURN a, c`,
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 OR (a)-[:T]->() RETURN a, c`,
				`MATCH (b)-[:R*1..]->(c) WHERE b.v = 2 OR c.v = 3 RETURN b, c`,
				`MATCH (a) MATCH (b)-[:R*2..2]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a)-[:R]->(b)-[:R]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
			},
		},
		{
			name: "a condition over the second node of a two-step suffix",
			declined: []string{
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE d <> a RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE d <> c RETURN a, d`,
				`MATCH (a:User)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE d <> b RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[r:R]->(c)-[:T]->(d) WHERE id(r) > 0 OR d.v = 5 RETURN a, d`,
				`MATCH (x)-[:T]->(a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE d <> x RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d), (e) WHERE d <> a OR e.v IN [] RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d)-[:U*1..]->(e) WHERE d <> a RETURN a, d`,
			},
			legacyDeclined: []string{
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d)-[:U]->(e) WHERE d <> a RETURN a, d`,
				`MATCH (a:User)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d)-[:U]->(e) WHERE e <> b RETURN a, d`,
			},
			kept: []string{
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE c <> a RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE a.v = 1 AND d.v = 5 RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[s:T]->(d) WHERE id(s) > 0 OR d.v = 5 RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c) WHERE c <> a RETURN a, c`,
				`MATCH (a)-[:R]->(b)-[:R]->(c)-[:T]->(d) WHERE d <> a RETURN a, d`,
				`MATCH (a)-[:R*2..2]->(b)-[:R]->(c)-[:T]->(d) WHERE d <> a RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c) MATCH (c)-[:T]->(d) WHERE d <> a RETURN a, d`,
				`MATCH (a:User)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d)-[:U*1..]->(e) WHERE e <> d RETURN a, e`,
			},
		},
		{
			name: "a property compared with the id() of a node bound before the condition's step",
			v1Declined: []string{
				`MATCH (a) MATCH (b) WHERE b.v > id(a) RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE id(a) <= b.v RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE coalesce(b.v, 1) = id(a) RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE id(a) <> coalesce(b.v, 1) RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE NOT b.v > (id(a)) OR a.v = 1 RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE a.v > id(a) RETURN a, b`,
				`MATCH (a), (b) WHERE b.v > id(a) RETURN a, b`,
				`MATCH (a) WITH a MATCH (b) WHERE b.v > id(a) RETURN a, b`,
				`MATCH (a)-[:R]->(b)-[:T]->(c) WHERE c.v > id(b) RETURN a, b, c`,
				`MATCH (a)-[r:R]->(b)-[:T]->(c) WHERE c.v > id(r) RETURN a, b, c`,
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE c.v > id(a) RETURN a, b, c`,
				`MATCH (a)-[:R*1..]->(b)-[:T]->(c) WHERE c.v > id(b) RETURN a, b, c`,
				`MATCH (a)-[:R*2..2]->(b) WHERE b.v > id(a) RETURN a, b`,
				`MATCH (x) MATCH (x)-[:R]->(b) WHERE b.v > id(x) RETURN x, b`,
				`MATCH (x) OPTIONAL MATCH (x)-[:R]->(b) WHERE b.v > id(x) RETURN x, b`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE a.v > id(b) RETURN a, b`,
				`MATCH (a) WHERE a.v > id(a) OR (a)-[:R]->() RETURN a`,
				`MATCH (a) WHERE a.v > id(a) AND (a.v = 1 OR (a)-[:R]->()) RETURN a`,
			},
			kept: []string{
				`MATCH (a) WHERE a.v > id(a) RETURN a`,
				`MATCH (a) WHERE a.v > id(a) AND NOT (a)-[:R]->() RETURN a`,
				`MATCH (a) MATCH (b) WHERE a.v > id(b) RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE coalesce(a.v, 1) = id(b) RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE b.v > id(a) + 1 RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE id(b) > id(a) RETURN a, b`,
				`MATCH (a) MATCH (b) WHERE 5 < id(a) RETURN a, b`,
				`MATCH (a)-[r:R]->(b) WHERE b.v > id(a) AND b.v > id(r) RETURN a, b`,
				`MATCH (a)-[:R]->(b)-[:T]->(c) WHERE b.v > id(a) AND a.v > id(c) RETURN a, b, c`,
				`MATCH (a)-[:R*1..]->(b) WHERE b.v > id(a) RETURN a, b`,
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE c.v > id(b) RETURN a, b, c`,
				`MATCH (x) OPTIONAL MATCH (x)-[:R*1..]->(b) WHERE b.v > id(x) RETURN x, b`,
				`MATCH (a)-[:R*1..]->(b), (c) WHERE b.v > id(a) RETURN a, b, c`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE b.v > id(b) RETURN a, b`,
			},
		},
		{
			name: "a list tested for the id() of a node an earlier clause carries as its id alone",
			v1Declined: []string{
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE NOT id(a) IN [1] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE (id(a)) IN [1, 2] AND b.v = 1 RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE b.v = 1 OR id(a) IN [1] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN count(*)`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] WITH b RETURN b`,
				`MATCH ()-[:R]->(a:User {v: 1}) WHERE id(a) > 0 MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH (a)-[:R]->() MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH (x)-[:R]->(a) MATCH (a)-[:T]->(y) WHERE id(x) IN [1] RETURN y`,
				`MATCH (x)-[:R*1..]->(a) MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH (x)-[:R]->(m)-[:T]->(a) MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH p = (x)-[:R]->(a) MATCH q = (b)-[:T]->() WHERE id(a) IN [1] RETURN q`,
				`MATCH ()-[:R]->(a) MATCH (b) MATCH (c) WHERE id(a) IN [1] RETURN c`,
				`MATCH (z) WITH z MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN b`,
				// The alias is another column, not a use of the node.
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN b AS a`,
			},
			kept: []string{
				`MATCH ()-[:R]->(a) WHERE id(a) IN [1] RETURN a`,
				`MATCH ()-[:R]->(a), (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) = 1 RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) = 1 OR id(a) = 2 RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) + 0 IN [1] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(b) IN [1] RETURN b`,
				`MATCH ()-[r:R]->() MATCH (b) WHERE id(r) IN [1] RETURN b`,
				`MATCH (a) MATCH (b) WHERE id(a) IN [1] RETURN b`,
				// Whatever else reads the node carries all of it.
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN a, b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN a.v, b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] AND a.v = 1 RETURN b`,
				`MATCH ()-[:R]->(a) WHERE a.v = 1 MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] WITH b, count(a) AS n RETURN b, n`,
				`MATCH p = ()-[:R]->(a) MATCH (b) WHERE id(a) IN [1] RETURN p, b`,
				// So does a second pattern with the node.
				`MATCH ()-[:R]->(a) MATCH (a)-[:T]->(b) WHERE id(a) IN [1] RETURN b`,
				`MATCH (a), (a)-[:R]->() MATCH (b) WHERE id(a) IN [1] RETURN b`,
				`MATCH (a) WITH a MATCH (a)-[:R]->(b) MATCH (c) WHERE id(a) IN [1] RETURN c`,
			},
		},
		{
			// The rules above, on a pattern dawgs walks from its last node.
			name: "a condition misplaced in a reversed pattern",
			declined: []string{
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c {v: 2}) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c {}) WHERE (b.v = c.v AND a.v = 1) RETURN a, c`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c) WHERE c.v = 2 AND (a.v = 1 OR b.v = 2 OR c.v = 3) RETURN a, c`,
				`MATCH (a)-[:R*1..]->(x)-[:R]->(b)-[:T]->(c)-[:R*1..]->(d {v: 5}) WHERE x.v <> d.v RETURN a, d`,
			},
			v1Declined: []string{
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c {v: 2}) WHERE a.v > id(c) RETURN a, c`,
			},
			legacyDeclined: []string{
				// Bound by the same clause, the first node does not keep the
				// written order.
				`MATCH (a), (a)-[:R*1..]->(b)-[:R]->(c)-[:T*1..]->(d {v: 1}) WHERE (c.v = 1 OR d.v = 2) RETURN a, d`,
			},
			kept: []string{
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c:User) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c) WHERE a.v = 1 AND (a.v = 1 OR b.v = 2 OR c.v = 3) RETURN a, c`,
				`MATCH (a)-[:R*1..3]->(b)-[:R]->(c {v: 2}) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a) MATCH (a)-[:R*1..]->(b)-[:R]->(c {v: 2}) WHERE a.v = 1 OR b.v = 2 OR c.v = 3 RETURN a, c`,
				`MATCH (a) MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T*1..]->(d {v: 1}) WHERE (c.v = 1 OR d.v = 2) RETURN a, d`,
				`MATCH (a)-[:R*1..]->(x)-[:R]->(b)-[:T]->(c)-[:R*1..]->(d) WHERE x.v <> d.v RETURN a, d`,
				`MATCH (a)-[:R*1..]->(b)-[:R]->(c) WHERE a.v > id(c) RETURN a, c`,
			},
		},
		{
			// The rules above, where dawgs v0.x takes a WHERE as one condition.
			name: "an AND after a clause with a top-level OR",
			legacyDeclined: []string{
				or + `MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				or + `WITH x MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				or + `MATCH (a)-[:R]->(b)-[:R*1..]->(c) WHERE a.v = 1 AND b.v = 2 AND c.v = 3 RETURN a, c`,
				or + `MATCH (a)-[:R*1..]->(b)-[:R]->(c)-[:T]->(d) WHERE a.v = 1 AND d.v = 2 RETURN a, d`,
				`MATCH (x) WHERE x.v = 1 AND x.v < 5 OR x.v = 2 MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				`MATCH (x) WHERE NOT x.v = 1 OR x:User MATCH (y) WHERE y.v = 1 MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				// dawgs translates the more selective clause first.
				`MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 MATCH (x {objectid: 'S-1'}) WHERE x.v = 1 OR x.v = 2 RETURN a, c`,
				`MATCH (y) MATCH (y)-[:R*1..2]->(b)-[:T]->(c) WHERE y.v = 1 AND b.v = 2 MATCH (x) WHERE x.v = 1 OR x.v = 2 RETURN y, c`,
				`MATCH (y) WITH y MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 MATCH (x {objectid: 'S-1'}) WHERE x.v = 1 OR x.v = 2 RETURN a, c`,
				`MATCH (n:User) WHERE n.v AND n.w MATCH (x {objectid: 'S-1'}) WHERE x.v = 5 OR x.v = 2 RETURN n, x`,
				`MATCH (m) MATCH (n) WHERE m.v AND n.w MATCH (x) WHERE x.v = 5 OR x.v = 2 RETURN n, x`,
			},
			kept: []string{
				`MATCH (x) WHERE (x.v = 1 OR x.v = 2) MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				`MATCH (x) WHERE x.v = 1 AND x.v < 5 MATCH (y) WHERE y.v = 1 OR y.v = 2 MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				or + `MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 RETURN a, c`,
				or + `MATCH (a)-[:R*1..2]->(b) WHERE a.v = 1 AND b.v = 2 RETURN a, b`,
				or + `MATCH (a)-[:R]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 AND c.v = 3 RETURN a, c`,
				// A clause that is no more selective stays second, and one that
				// is moves ahead of the OR.
				`MATCH (a)-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 MATCH (x:User) WHERE x.v = 1 OR x.v = 2 RETURN a, c`,
				`MATCH (a {objectid: 'S-1'})-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 MATCH (x {objectid: 'S-1'}) WHERE x.v = 1 OR x.v = 2 RETURN a, c`,
				or + `MATCH (a {objectid: 'S-1'})-[:R*1..2]->(b)-[:T]->(c) WHERE a.v = 1 AND b.v = 2 RETURN a, c`,
				`MATCH (n:User) WHERE n.v AND n.w MATCH (x) WHERE x.v = 5 OR x.v = 2 RETURN n, x`,
				`MATCH (n:User) WHERE n.v AND n.w OPTIONAL MATCH (n)-[:R]->(x {objectid: 'S-1'}) WHERE x.v = 5 OR x.v = 2 RETURN n, x`,
				or + `MATCH (n:User {objectid: 'S-1'}) WHERE n.v AND n.w RETURN n, x`,
			},
		},
		{
			name: "COLLECT after a condition that waits for the end of the clause",
			declined: []string{
				`MATCH (a) WHERE a.v = 1 OR (a)-[:R]->() WITH collect(a) AS k MATCH (u) WHERE u IN k RETURN u`,
				`MATCH (a)-[:R]->(b) WHERE (a.v = 1 OR (b)-[:T]->()) WITH b, collect(a) AS k MATCH (u) WHERE u IN k RETURN b, u`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a <> b WITH collect(a)` + carried,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE id(a) <> id(b) AND a.v < 100 WITH COLLECT(b)` + carried,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a <> b WITH count(b) AS n, collect(a)` + carried,
				`MATCH allShortestPaths((a)-[:R*1..]->(b:Group)) WHERE a <> b WITH collect(a)` + carried,
			},
			kept: []string{
				`MATCH (a) WHERE a.v = 1 AND NOT (a)-[:R]->() WITH collect(a) AS k MATCH (u) WHERE u IN k RETURN u`,
				`MATCH (a) WHERE a.v = 1 OR (a)-[:R]->() WITH a MATCH (u) WHERE u.v = a.v RETURN u`,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WITH collect(a)` + carried,
				`MATCH shortestPath((a:User)-[:R*1..]->(b:Group)) WHERE a.v = 1 WITH collect(a)` + carried,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a <> b WITH b, count(a) AS n RETURN b, n`,
				`MATCH shortestPath((a)-[:R*1..]->(b:Group)) WHERE a <> b WITH DISTINCT b RETURN b`,
				`MATCH (a)-[:R*1..]->(b:Group) WHERE a <> b WITH collect(a)` + carried,
			},
		},
		{
			name: "a null condition on an expansion with an unfiltered start",
			declined: []string{
				`MATCH (a)-[:R*1..]->(:Group) WHERE null RETURN a`,
				`MATCH (a)-[:R*2..]->(b:Group) WHERE (null) RETURN a`,
				`MATCH (a)-[:R*1..]->(b) WHERE b.v = 1 AND null RETURN a`,
				`MATCH (a)-[:R*1..]->(b:Group) WHERE a.v = 2 AND null AND (a.v = 1 OR (a)-[:T]->()) RETURN a`,
				`MATCH (a)-[:R*3..3]->(b:Group) WHERE a <> b AND null RETURN a`,
				`MATCH (a)-[:R*1..]->(b:Group)-[:T]->(c) WHERE null RETURN a`,
				`MATCH (x) MATCH (c)-[:R*1..]->(x) WHERE null RETURN x`,
			},
			kept: []string{
				`MATCH (a) WHERE null RETURN a`,
				`MATCH (a)-[:R]->(b:Group) WHERE null RETURN a`,
				`MATCH (a:User)-[:R*1..]->(b:Group) WHERE null RETURN a`,
				`MATCH (a)-[:R*1..]->(b:Group) WHERE a.v = 1 AND null RETURN a`,
				`MATCH (a)-[:R]->(b)-[:R*1..]->(c:Group) WHERE null RETURN a`,
				`MATCH (a)-[:R*2..2]->(b:Group) WHERE null RETURN a`,
				`MATCH (a)-[:R*1..]->(b:Group) WHERE true RETURN a`,
			},
			v1Kept: []string{
				`MATCH (a)-[:R*1..]->(b:Group) WHERE (b.v = 1 OR null) RETURN a`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(queries []string, want bool, dialects ...dialect.Dialect) {
				t.Helper()
				for _, query := range queries {
					rq, err := frontend.ParseCypher(frontend.NewContext(), query)
					if err != nil {
						t.Fatalf("ParseCypher(%q): %v", query, err)
					}
					for _, d := range dialects {
						if _, ok := Plan(rq, snap, d); ok != want {
							t.Errorf("%v: planned %v, want %v: %s", d, ok, want, query)
						}
					}
				}
			}
			check(tc.declined, false, dialect.Legacy, dialect.V1)
			check(tc.v1Declined, false, dialect.V1)
			check(tc.v1Declined, true, dialect.Legacy)
			check(tc.legacyDeclined, false, dialect.Legacy)
			check(tc.legacyDeclined, true, dialect.V1)
			check(tc.kept, true, dialect.Legacy, dialect.V1)
			check(tc.v1Kept, true, dialect.V1)
		})
	}
}
