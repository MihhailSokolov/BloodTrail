// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// The relationship-uniqueness scope and the undirected self-loop rule of each
// dialect (Step.EdgeScope, exec.go's adjacency), run under both dialects on
// every build. The expected rows were read from PostgreSQL under dawgs v0.9.3
// (Legacy) and v1.0.0 and v1.0.2 (V1) on the same fixtures.

const (
	euUser     snapshot.KindID = 1
	euMemberOf snapshot.KindID = 2
	euAdminTo  snapshot.KindID = 3
	euA        snapshot.KindID = 4
	euC        snapshot.KindID = 5
	euE        snapshot.KindID = 6
	euSlNode   snapshot.KindID = 7
	euSlRel    snapshot.KindID = 8
	euSlAux    snapshot.KindID = 9
	euSlOther  snapshot.KindID = 10
	euFiller   snapshot.KindID = 11
)

var euKinds = map[snapshot.KindID]string{
	euUser: "User", euMemberOf: "MemberOf", euAdminTo: "AdminTo", euA: "A", euC: "C", euE: "E",
	euSlNode: "SlNode", euSlRel: "SlRel", euSlAux: "SlAux", euSlOther: "SlOther", euFiller: "Filler",
}

func euNode(id uint64, name string, kinds ...snapshot.KindID) execNodeSpec {
	return execNodeSpec{id, kinds, map[string]any{"name": name}}
}

// edgeUniquenessViews returns the fixture three ways: as a base snapshot; as
// an overlay whose delta touches only two filler nodes, so the fixture's
// adjacency is read from clean base slots; and as an overlay holding every
// fixture edge in its delta, read through the overlay's edge callbacks.
func edgeUniquenessViews(t *testing.T, nodes []execNodeSpec, edges []execEdgeSpec) map[string]*snapshot.View {
	t.Helper()
	nodes = append(append([]execNodeSpec(nil), nodes...),
		euNode(900, "filler0", euFiller), euNode(901, "filler1", euFiller))
	filler := execEdgeSpec{9000, 900, 901, euFiller}

	segment := func(edges []execEdgeSpec) *snapshot.Segment {
		var sb snapshot.SegmentBuilder
		for id, name := range euKinds {
			sb.AddKind(id, name)
		}
		for _, e := range edges {
			sb.AddEdgeState(e.id, e.start, e.end, e.kind)
		}
		return sb.Build()
	}

	views := map[string]*snapshot.View{
		"base":          buildExecSnapshot(t, euKinds, nodes, append(append([]execEdgeSpec(nil), edges...), filler)),
		"overlay/clean": buildExecSnapshot(t, euKinds, nodes, append(append([]execEdgeSpec(nil), edges...), filler)).WithSegment(segment([]execEdgeSpec{{9001, 901, 900, euFiller}})),
		"overlay/delta": buildExecSnapshot(t, euKinds, nodes, []execEdgeSpec{filler}).WithSegment(segment(edges)),
	}
	for name, v := range views {
		if v.Overlay() != strings.HasPrefix(name, "overlay") {
			t.Fatalf("%s: Overlay() = %v", name, v.Overlay())
		}
	}
	return views
}

// edgeUniquenessCase is one query and its rows, sorted, under each dialect:
// each row its columns' values joined by "|".
type edgeUniquenessCase struct {
	query      string
	legacy, v1 []string
}

func runEdgeUniquenessCases(t *testing.T, nodes []execNodeSpec, edges []execEdgeSpec, cases []edgeUniquenessCase) {
	t.Helper()
	views := edgeUniquenessViews(t, nodes, edges)
	for _, tc := range cases {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			want := tc.legacy
			if d == dialect.V1 {
				want = tc.v1
			}
			for viewName, view := range views {
				t.Run(fmt.Sprintf("%v/%s/%s", d, viewName, tc.query), func(t *testing.T) {
					rs, err := Execute(&Env{Dialect: d, Snap: view}, planUnder(t, view, d, tc.query), engineBudgets)
					if err != nil {
						t.Fatalf("Execute: %v", err)
					}
					got := []string{}
					for _, row := range rs.Rows {
						cols := make([]string, len(row))
						for i, v := range row {
							if v.Kind != OutScalar {
								t.Fatalf("column %d is not a scalar: %+v", i, v)
							}
							cols[i] = fmt.Sprint(v.Scalar)
						}
						got = append(got, strings.Join(cols, "|"))
					}
					sort.Strings(got)
					if want == nil {
						want = []string{}
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("rows = %v, want %v", got, want)
					}
				})
			}
		}
	}
}

// TestUndirectedSelfLoopFollowsTheDialectInTheExecutor: an undirected step
// between two variables matches a self-loop x->x once, as (x, x), under V1 and
// never under Legacy -- from either end, in a closing step whose two variables
// are bound to one node, and next to parallel edges of both directions.
func TestUndirectedSelfLoopFollowsTheDialectInTheExecutor(t *testing.T) {
	x, y := euNode(1, "x", euUser), euNode(2, "y", euUser)

	t.Run("loop and one edge", func(t *testing.T) {
		runEdgeUniquenessCases(t, []execNodeSpec{x, y}, []execEdgeSpec{{500, 1, 1, euMemberOf}, {501, 1, 2, euMemberOf}}, []edgeUniquenessCase{
			{`MATCH (n:User)-[:MemberOf]-(g:User) RETURN n.name AS n, g.name AS g`, []string{"x|y", "y|x"}, []string{"x|x", "x|y", "y|x"}},
			{`MATCH (n)-[:MemberOf]-(g:User) WHERE n.name = 'x' RETURN g.name AS g`, []string{"y"}, []string{"x", "y"}},
			{`MATCH (n)-[:MemberOf]-(g:User {name:'x'}) RETURN n.name AS n`, []string{"y"}, []string{"x", "y"}},
			{`MATCH (a:User)-[:MemberOf]->(b:User) MATCH (a)-[:MemberOf]-(b) RETURN a.name AS a, b.name AS b`, []string{"x|y"}, []string{"x|x", "x|y"}},
			{`MATCH (a:User)-[:MemberOf]->(b:User), (a)-[:MemberOf]-(b) RETURN a.name AS a, b.name AS b`, []string{"x|y"}, nil},
		})
	})

	t.Run("loops of two kinds and parallel edges", func(t *testing.T) {
		edges := []execEdgeSpec{{500, 1, 1, euMemberOf}, {502, 1, 1, euAdminTo}, {501, 1, 2, euMemberOf}, {503, 2, 1, euMemberOf}}
		runEdgeUniquenessCases(t, []execNodeSpec{x, y}, edges, []edgeUniquenessCase{
			{`MATCH (n:User)-[:MemberOf]-(g:User) RETURN n.name AS n, g.name AS g`,
				[]string{"x|y", "x|y", "y|x", "y|x"},
				[]string{"x|x", "x|y", "x|y", "y|x", "y|x"}},
			{`MATCH (n:User)-[:MemberOf|AdminTo]-(g:User) RETURN n.name AS n, g.name AS g`,
				[]string{"x|y", "x|y", "y|x", "y|x"},
				[]string{"x|x", "x|x", "x|y", "x|y", "y|x", "y|x"}},
			{`MATCH (a:User)-[:AdminTo]->(b:User) MATCH (a)-[:MemberOf]-(b) RETURN a.name AS a, b.name AS b`, nil, []string{"x|x"}},
			{`MATCH (a:User)-[:AdminTo]->(b:User), (a)-[:MemberOf]-(b) RETURN a.name AS a, b.name AS b`, nil, []string{"x|x"}},
			{`MATCH (n:User)-[:MemberOf]-(g:User)-[:AdminTo]->(h) RETURN n.name AS n, g.name AS g, h.name AS h`,
				[]string{"y|x|x", "y|x|x"},
				[]string{"x|x|x", "y|x|x", "y|x|x"}},
			{`MATCH (n:User {name:'x'})-[:MemberOf]->(m), (n)-[:MemberOf]-(g) RETURN n.name AS n, m.name AS m, g.name AS g`,
				[]string{"x|x|y", "x|x|y", "x|y|y", "x|y|y"},
				[]string{"x|x|y", "x|x|y", "x|y|x", "x|y|y"}},
		})
	})
}

// TestUnrolledRangeSharesNoEdge: dawgs v0.x writes an unnamed `*1..1` or
// `*2..2` as fixed steps (Step.UnrolledRange), so no other step of its
// pattern may use its edges, a range on either side of it included. Two
// ranges it does not unroll may share an edge there. v1.0 lets no two steps
// share one.
func TestUnrolledRangeSharesNoEdge(t *testing.T) {
	x, y, z := euNode(1, "x", euUser), euNode(2, "y", euUser), euNode(3, "z", euUser)
	const names = ` RETURN a.name AS a, b.name AS b, c.name AS c`
	exactThenRange := []string{"x|y|x", "x|y|z", "y|x|y", "y|x|z"}
	runEdgeUniquenessCases(t, []execNodeSpec{x, y, z}, []execEdgeSpec{{500, 1, 2, euE}, {501, 2, 1, euE}, {502, 2, 3, euE}}, []edgeUniquenessCase{
		{`MATCH (a)-[:E*2..2]->(b)-[:E*2..2]->(c)` + names, nil, nil},
		{`MATCH (a)-[:E*2..2]->(b)-[:E*1..2]->(c)` + names, []string{"y|y|z"}, []string{"y|y|z"}},
		{`MATCH (a)-[:E*1..2]->(b)-[:E*2..2]->(c)` + names, []string{"y|x|z"}, []string{"y|x|z"}},
		{`MATCH (a)-[:E*1..1]->(b)-[:E*1..2]->(c)` + names, exactThenRange, exactThenRange},
		{`MATCH (a)-[:E*1..1]->(b)-[:E*1..1]->(c)-[:E*1..1]->(d)` + names, []string{"y|x|y"}, []string{"y|x|y"}},
		{`MATCH (a)-[:E*1..2]->(b)-[:E*1..2]->(c)` + names,
			[]string{"x|x|x", "x|x|y", "x|x|z", "x|y|x", "x|y|y", "x|y|z", "y|x|x", "y|x|y", "y|x|z", "y|y|x", "y|y|y", "y|y|z"},
			[]string{"x|y|x", "x|y|z", "y|x|y", "y|x|z", "y|y|z"}},
	})
}

// TestUndirectedPatternPredicateSelfLoopFollowsTheDialect: `(a)-[:R]-(:Z)`
// counts a's own self-loop under V1, where the edge must join a and the
// labelled end either way round, and not under Legacy, where the labelled end
// must be another node.
func TestUndirectedPatternPredicateSelfLoopFollowsTheDialect(t *testing.T) {
	nodes := []execNodeSpec{
		euNode(1, "loop", euSlNode), euNode(2, "src", euSlNode), euNode(3, "dst", euSlNode),
		euNode(4, "alone", euSlNode), euNode(5, "other", euSlOther),
	}
	edges := []execEdgeSpec{{500, 1, 1, euSlRel}, {501, 2, 3, euSlRel}, {502, 2, 5, euSlAux}, {503, 5, 5, euSlAux}}
	runEdgeUniquenessCases(t, nodes, edges, []edgeUniquenessCase{
		{`MATCH (a:SlNode) WHERE (a)-[:SlRel]-(:SlNode) RETURN a.name AS a`, []string{"dst", "src"}, []string{"dst", "loop", "src"}},
		{`MATCH (a:SlNode) WHERE NOT (a)-[:SlRel]-(:SlNode) RETURN a.name AS a`, []string{"alone", "loop"}, []string{"alone"}},
		{`MATCH (a:SlNode) WHERE (:SlNode)-[:SlRel]-(a) RETURN a.name AS a`, []string{"dst", "src"}, []string{"dst", "loop", "src"}},
		{`MATCH (a:SlNode) WHERE (a)-[]-(:SlNode) RETURN a.name AS a`, []string{"dst", "src"}, []string{"dst", "loop", "src"}},
		{`MATCH (a) WHERE (a)-[:SlAux]-(:SlOther) RETURN a.name AS a`, []string{"src"}, []string{"other", "src"}},
		{`MATCH (a:SlNode) WHERE (a)-[:SlRel]-() RETURN a.name AS a`, []string{"dst", "loop", "src"}, []string{"dst", "loop", "src"}},
	})
}

// TestEdgeUniquenessAcrossPatternsFollowsTheDialectInTheExecutor: x, labelled
// A and C, has one edge to b. Under Legacy two comma-separated patterns may
// both use it, connected or not; under V1 they may not, a variable-length
// pair included. Separate MATCH clauses may under both. With a second such
// node x2, the disjoint patterns pair the two edges with each other only,
// through the cartesian join and through the hash join alike.
func TestEdgeUniquenessAcrossPatternsFollowsTheDialectInTheExecutor(t *testing.T) {
	x, b := euNode(10, "x", euA, euC), euNode(11, "b")

	t.Run("one edge", func(t *testing.T) {
		runEdgeUniquenessCases(t, []execNodeSpec{x, b}, []execEdgeSpec{{600, 10, 11, euE}}, []edgeUniquenessCase{
			{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(b) RETURN a.name AS a, b.name AS b, c.name AS c`, []string{"x|b|x"}, nil},
			{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(d) RETURN a.name AS a, b.name AS b, c.name AS c, d.name AS d`, []string{"x|b|x|b"}, nil},
			{`MATCH (a:A)-[:E*1..2]->(b), (c:C)-[:E*1..2]->(d) RETURN count(*) AS c`, []string{"1"}, []string{"0"}},
			{`MATCH (a:A)-[:E]->(b) MATCH (c:C)-[:E]->(b) RETURN a.name AS a, b.name AS b, c.name AS c`, []string{"x|b|x"}, []string{"x|b|x"}},
			{`MATCH (a:A)-[:E]->(b) MATCH (c:C)-[:E]->(d) RETURN a.name AS a, c.name AS c, d.name AS d`, []string{"x|x|b"}, []string{"x|x|b"}},
		})
	})

	t.Run("two edges", func(t *testing.T) {
		nodes := []execNodeSpec{x, b, euNode(12, "x2", euA, euC)}
		edges := []execEdgeSpec{{600, 10, 11, euE}, {601, 12, 11, euE}}
		runEdgeUniquenessCases(t, nodes, edges, []edgeUniquenessCase{
			{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(d) RETURN a.name AS a, c.name AS c`,
				[]string{"x2|x", "x2|x2", "x|x", "x|x2"}, []string{"x2|x", "x|x2"}},
			{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(d) WHERE b.name = d.name RETURN a.name AS a, c.name AS c`,
				[]string{"x2|x", "x2|x2", "x|x", "x|x2"}, []string{"x2|x", "x|x2"}},
		})
	})
}

// TestEdgeUniquenessBetweenVariableLengthStepsFollowsTheDialectInTheExecutor:
// over a->b, b->c and c->b, two variable-length steps of one MATCH clause may
// share an edge under Legacy and may not under V1, in a chain, across a fixed
// step, after a zero-length step and as two comma-separated patterns; two
// MATCH clauses never constrain each other.
func TestEdgeUniquenessBetweenVariableLengthStepsFollowsTheDialectInTheExecutor(t *testing.T) {
	nodes := []execNodeSpec{euNode(20, "a", euUser), euNode(21, "b"), euNode(22, "c")}
	edges := []execEdgeSpec{{700, 20, 21, euE}, {701, 21, 22, euE}, {702, 22, 21, euE}}
	runEdgeUniquenessCases(t, nodes, edges, []edgeUniquenessCase{
		{`MATCH (a:User)-[:E*1..2]->(y)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"4"}, []string{"3"}},
		{`MATCH (a)-[:E*1..2]->(y)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"12"}, []string{"5"}},
		{`MATCH (a:User)-[:E*1..2]->(y)-[:E*1..2]->(z) RETURN y.name AS y, z.name AS z`,
			[]string{"b|b", "b|c", "c|b", "c|c"}, []string{"b|b", "b|c", "c|b"}},
		{`MATCH (a:User)-[:E*1..]->(y)-[:E*1..]->(z) RETURN count(*) AS c`, []string{"6"}, []string{"3"}},
		{`MATCH (a:User)-[:E*0..2]->(y)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"6"}, []string{"5"}},
		{`MATCH (a:User)-[:E*1..2]->(y)-[:E*1..2]->(z)-[:E*1..2]->(w) RETURN count(*) AS c`, []string{"8"}, []string{"1"}},
		{`MATCH (a:User)-[:E*1..2]->(y)-[:E]->(w)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"2"}, []string{"1"}},
		{`MATCH (a:User)-[:E]->(y)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"2"}, []string{"2"}},
		{`MATCH (a:User)-[:E*1..2]->(y)-[:E]->(z) RETURN count(*) AS c`, []string{"2"}, []string{"2"}},
		{`MATCH (a:User)-[:E*1..2]->(y), (y)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"4"}, []string{"3"}},
		{`MATCH (a:User)-[:E*1..2]->(y) MATCH (y)-[:E*1..2]->(z) RETURN count(*) AS c`, []string{"4"}, []string{"4"}},
	})
}

// TestEdgeScopeFollowsTheDialect pins which Steps the planner puts in one
// EdgeScope: one pattern part under Legacy, one MATCH clause under V1, with
// an OPTIONAL MATCH and the clauses after a WITH their own under both.
// Step.Pattern numbers pattern parts under both. Each signature names the
// Steps' scopes (or patterns) in Step order, a letter per distinct number.
func TestEdgeScopeFollowsTheDialect(t *testing.T) {
	view := buildExecSnapshot(t, euKinds, []execNodeSpec{euNode(10, "x", euA, euC), euNode(11, "b")}, []execEdgeSpec{{600, 10, 11, euE}})

	signature := func(q *Query, field func(*Step) int) string {
		letters := map[int]byte{}
		var sig []byte
		add := func(steps []Step) {
			for i := range steps {
				n := field(&steps[i])
				if _, ok := letters[n]; !ok {
					letters[n] = byte('a' + len(letters))
				}
				sig = append(sig, letters[n])
			}
		}
		for i := range q.Parts {
			add(q.Parts[i].Chains)
			if q.Parts[i].Optional != nil {
				add(q.Parts[i].Optional.Chains)
			}
		}
		return string(sig)
	}

	for _, tc := range []struct {
		query        string
		patterns     string
		legacyScopes string
		v1Scopes     string
	}{
		{`MATCH (a:A)-[:E]->(b)-[:E]->(c) RETURN a`, "aa", "aa", "aa"},
		{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(b) RETURN a`, "ab", "ab", "aa"},
		{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(d), (e)-[:E*1..2]->(f) RETURN a`, "abc", "abc", "aaa"},
		{`MATCH (a:A)-[:E]->(b) MATCH (c:C)-[:E]->(b) RETURN a`, "ab", "ab", "ab"},
		{`MATCH (a:A)-[:E]->(b), (c:C)-[:E]->(b) MATCH (d)-[:E]->(b), (e)-[:E]->(b) RETURN a`, "abcd", "abcd", "aabb"},
		{`MATCH (a:A)-[:E]->(b) OPTIONAL MATCH (b)<-[:E]-(c:C) RETURN a, b, c`, "ab", "ab", "ab"},
		{`MATCH (a:A)-[:E]->(b) WITH a MATCH (c:C)-[:E]->(d), (e)-[:E]->(d) RETURN a, c, d`, "abc", "abc", "abb"},
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			t.Run(fmt.Sprintf("%v/%s", d, tc.query), func(t *testing.T) {
				q := planUnder(t, view, d, tc.query)
				if got := signature(q, func(s *Step) int { return s.Pattern }); got != tc.patterns {
					t.Errorf("patterns %q, want %q", got, tc.patterns)
				}
				want := tc.legacyScopes
				if d == dialect.V1 {
					want = tc.v1Scopes
				}
				if got := signature(q, func(s *Step) int { return s.EdgeScope }); got != want {
					t.Errorf("edge scopes %q, want %q", got, want)
				}
			})
		}
	}

	t.Run("a dialect with neither rule declines", func(t *testing.T) {
		rq, err := frontend.ParseCypher(frontend.NewContext(), `MATCH (a:A)-[:E]->(b) RETURN a`)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := Plan(rq, view, dialect.V1+1); ok {
			t.Fatal("planned under an unrecognised dialect")
		}
	})
}

// TestHashJoinChargesThePairsItDrops: under V1 hashJoin drops a pair whose
// rows used one edge in one scope, and a dropped pair must cost the meter a
// unit as an emitted one does. Otherwise a left row whose edge every row of
// its bucket shares walks the whole bucket for nothing: |left| x |bucket|
// comparisons the budget never sees, where building the buckets and probing
// them charged only |left| + |right|. Here 1,000 x 1,000 pairs, every one
// sharing an edge, must run past a 100,000-unit budget.
func TestHashJoinChargesThePairsItDrops(t *testing.T) {
	snap := buildExecSnapshot(t, euKinds, []execNodeSpec{euNode(1, "x")}, nil)
	rows := func(n int) []*Row {
		out := make([]*Row, n)
		for i := range out {
			r := NewRow()
			r.SetScalar("k", "same")
			r.markEdgeUsed(1, 42)
			out[i] = r
		}
		return out
	}
	key := &cypher.Variable{Symbol: "k"}
	meter := &workMeter{budget: Budgets{MaxRows: 1_000_000, MaxWork: 100_000}}
	out, err := hashJoin(&Env{Dialect: dialect.V1, Snap: snap}, meter, rows(1000), rows(1000), key, key, true)
	if !errors.Is(err, ErrBudget) {
		t.Fatalf("hashJoin returned %d rows, err %v, after %d work units; want ErrBudget", len(out), err, meter.work)
	}
}

// TestEdgeScopeJoinChargesTheComparisonScan: checking a pair for a shared
// edge compares every entry of one row with every entry of the other, and that
// scan is charged at the trail-walk rate whichever row is the long one. A row
// carrying one fixed-step edge paired with rows carrying 2,000-hop trails
// compares 2,000 entries per pair; 100 x 100 such pairs that share nothing
// must run past a 200,000-unit budget, where the pairs alone cost 20,000.
func TestEdgeScopeJoinChargesTheComparisonScan(t *testing.T) {
	trail := make([]patternEdge, 2000)
	for i := range trail {
		trail[i] = patternEdge{scope: 1, identity: uint64(1_000_000 + i)}
	}
	short, long := make([]*Row, 100), make([]*Row, 100)
	for i := range short {
		short[i] = NewRow()
		short[i].markEdgeUsed(1, uint64(i))
		long[i] = NewRow()
		long[i].trailEdges = trail[:len(trail):len(trail)]
	}
	meter := &workMeter{budget: Budgets{MaxRows: 1_000_000, MaxWork: 200_000}}
	out, err := cartesianJoin(&Env{Dialect: dialect.V1}, meter, short, long, true)
	if !errors.Is(err, ErrBudget) {
		t.Fatalf("cartesianJoin returned %d rows, err %v, after %d work units; want ErrBudget", len(out), err, meter.work)
	}
}

// TestCrossClauseJoinSkipsTheEdgeScopeCheck: components of two MATCH clauses
// never share an EdgeScope, so joining them under V1 must not run, or charge,
// the shared-edge check: the join costs exactly what it costs under Legacy.
// The same components written as one clause do share a scope, and there V1
// pays for the check (the control that the measure sees it). Two disjoint
// 7-edge chains give trails long enough for the check to cost work units and
// short enough that no merged row's two trails reach deepTrailHops together,
// so no merged row holds one (holdMergedTrail).
func TestCrossClauseJoinSkipsTheEdgeScopeCheck(t *testing.T) {
	var (
		nodes []execNodeSpec
		edges []execEdgeSpec
	)
	for _, chain := range []struct {
		base  uint64
		start snapshot.KindID
		kind  snapshot.KindID
	}{{100, euA, euE}, {200, euC, euMemberOf}} {
		for i := uint64(0); i <= 7; i++ {
			n := euNode(chain.base+i, fmt.Sprintf("n%d", chain.base+i))
			if i == 0 {
				n.kinds = []snapshot.KindID{chain.start}
			} else {
				edges = append(edges, execEdgeSpec{10*chain.base + i, chain.base + i - 1, chain.base + i, chain.kind})
			}
			nodes = append(nodes, n)
		}
	}
	snap := buildExecSnapshot(t, euKinds, nodes, edges)

	work := func(d dialect.Dialect, query string) int64 {
		t.Helper()
		meter := &workMeter{budget: engineBudgets}
		rs, err := runQuery(&Env{Dialect: d, Snap: snap}, planUnder(t, snap, d, query), meter)
		if err != nil {
			t.Fatalf("%v %s: %v", d, query, err)
		}
		if got := fmt.Sprint(rs.Rows[0][0].Scalar); got != "49" {
			t.Fatalf("%v %s: count %s, want 49", d, query, got)
		}
		return meter.work
	}

	const crossClause = `MATCH (a:A)-[:E*1..7]->(b) MATCH (c:C)-[:MemberOf*1..7]->(d) RETURN count(*) AS n`
	if legacy, v1 := work(dialect.Legacy, crossClause), work(dialect.V1, crossClause); v1 != legacy {
		t.Errorf("two clauses: V1 spent %d work units, Legacy %d; want equal", v1, legacy)
	}
	const oneClause = `MATCH (a:A)-[:E*1..7]->(b), (c:C)-[:MemberOf*1..7]->(d) RETURN count(*) AS n`
	if legacy, v1 := work(dialect.Legacy, oneClause), work(dialect.V1, oneClause); v1 <= legacy {
		t.Errorf("one clause: V1 spent %d work units, Legacy %d; want V1 to pay for the check", v1, legacy)
	}
}

// TestFixedStepChargesTheTrailItScans: under V1 a fixed step after a
// variable-length one checks each candidate edge against the row's trail,
// which has no length cap, so the scan is charged at the trail-walk rate. Ten
// rows carrying a 16,000-hop trail, each fanning out over 100 edges, scan 16
// million trail entries; that must run past a 100,000-unit budget, where
// the candidates and rows alone cost 2,000.
func TestFixedStepChargesTheTrailItScans(t *testing.T) {
	nodes := []execNodeSpec{euNode(1, "hub", euUser)}
	var edges []execEdgeSpec
	for i := 0; i < 100; i++ {
		nodes = append(nodes, euNode(uint64(10+i), fmt.Sprintf("leaf%d", i)))
		edges = append(edges, execEdgeSpec{uint64(5000 + i), 1, uint64(10 + i), euAdminTo})
	}
	snap := buildExecSnapshot(t, euKinds, nodes, edges)
	hub, ok := snap.Dense(1)
	if !ok {
		t.Fatal("hub not in snapshot")
	}

	trail := make([]patternEdge, 16_000)
	for i := range trail {
		trail[i] = patternEdge{scope: 1, identity: uint64(1_000_000 + i)}
	}
	rows := make([]*Row, 10)
	for i := range rows {
		rows[i] = NewRow()
		rows[i].SetNode("y", hub)
		rows[i].trailEdges = trail[:len(trail):len(trail)]
	}
	step := &Step{FromSym: "y", ToSym: "z", Direction: graph.DirectionOutbound, EdgeKinds: []snapshot.KindID{euAdminTo}, EdgeScope: 1}
	meter := &workMeter{budget: Budgets{MaxRows: 1_000_000, MaxWork: 100_000}}
	out, err := expandStep(&Env{Dialect: dialect.V1, Snap: snap}, meter, rows, step, "y", "z", true, nil, "")
	if !errors.Is(err, ErrBudget) {
		t.Fatalf("expandStep returned %d rows, err %v, after %d work units; want ErrBudget", len(out), err, meter.work)
	}
}

// TestJoinHoldsTheTrailsItCopies: under V1 a join that merges a row carrying
// a deep trail into a row of another component copies the trail into every
// merged row, so each copy holds live rows the way a trail row the walk
// emits does. 1,000 node-only rows joined with 10 rows carrying a 1,600-hop
// trail make 10,000 copies of 100 units each: past a 100,000 live-row
// budget, where the 10,000 rows alone fit.
func TestJoinHoldsTheTrailsItCopies(t *testing.T) {
	snap := buildExecSnapshot(t, euKinds, []execNodeSpec{euNode(1, "x")}, nil)
	trail := make([]patternEdge, 1_600)
	for i := range trail {
		trail[i] = patternEdge{scope: 1, identity: uint64(1_000_000 + i)}
	}
	plain, deep := make([]*Row, 1_000), make([]*Row, 10)
	for i := range plain {
		plain[i] = NewRow()
	}
	for i := range deep {
		deep[i] = NewRow()
		deep[i].trailEdges = trail[:len(trail):len(trail)]
	}
	meter := &workMeter{budget: Budgets{MaxRows: 1_000_000, MaxWork: 1 << 40, MaxLiveRows: 100_000}}
	out, err := cartesianJoin(&Env{Dialect: dialect.V1, Snap: snap}, meter, plain, deep, false)
	if !errors.Is(err, ErrBudget) {
		t.Fatalf("cartesianJoin returned %d rows, err %v, holding %d trail units; want ErrBudget", len(out), err, meter.trailRows)
	}
}
