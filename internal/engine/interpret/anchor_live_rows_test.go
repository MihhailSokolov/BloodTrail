// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"fmt"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestAnchorScanRowsAreBoundedByMaxLiveRows pins that the rows an anchor
// scan collects count against MaxLiveRows, like every other materialized
// intermediate row set: two components each held whole before they are
// joined, and one component's scan before its WHERE runs, used to be served
// whatever their size. A streaming caller such as the DISTINCT streamer
// keeps nothing per candidate and stays served.
func TestAnchorScanRowsAreBoundedByMaxLiveRows(t *testing.T) {
	const (
		kiUser  snapshot.KindID = 1
		kiGroup snapshot.KindID = 2
	)
	const n = 1000
	var nodes []execNodeSpec
	for i := 0; i < n; i++ {
		nodes = append(nodes, execNodeSpec{uint64(1 + i), []snapshot.KindID{kiUser}, map[string]any{"name": fmt.Sprintf("u%d", i), "enabled": i%2 == 0}})
	}
	for i := 0; i < n; i++ {
		nodes = append(nodes, execNodeSpec{uint64(10001 + i), []snapshot.KindID{kiGroup}, map[string]any{"name": fmt.Sprintf("g%d", i)}})
	}
	// Exactly one (User, Group) pair shares a name.
	nodes[n].props["name"] = "u0"
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{kiUser: "User", kiGroup: "Group"}, nodes, nil)

	budget := Budgets{MaxRows: 100_000, MaxWork: 1 << 28, MaxLiveRows: 50}
	for _, tc := range []struct {
		query string
		serve bool
	}{
		// Two components joined by an equality: each anchor scan holds n rows.
		{`MATCH (a:User), (b:Group) WHERE a.name = b.name RETURN a.name`, false},
		{`MATCH (a:User) MATCH (b:Group) WHERE a.name = b.name RETURN b.name`, false},
		// One component: the anchor scan holds n rows, the WHERE keeps one.
		{`MATCH (a:User) WHERE a.name = a.name + '' RETURN a.name`, false},
		// Streaming: nothing is held per candidate.
		{`MATCH (a:User) RETURN DISTINCT a.enabled`, true},
		// A pushed predicate is applied before a row is kept.
		{`MATCH (a:User) WHERE a.name = 'u7' RETURN a.name`, true},
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			rs, err := executeUnder(t, snap, d, tc.query, budget)
			switch {
			case tc.serve && err != nil:
				t.Errorf("%s: %s: %v, want served", d, tc.query, err)
			case !tc.serve && !errors.Is(err, ErrBudget):
				t.Errorf("%s: %s: served %d rows (err %v), want ErrBudget: an intermediate row set of %d rows exceeds MaxLiveRows=%d", d, tc.query, liveRowsResultCount(rs), err, n, budget.MaxLiveRows)
			}
		}
	}
}

// TestCorrelationPrebuiltsFitMaxLiveRowsAtScale models BloodHound's two
// shipped "Tier Zero AD principals synchronized with Entra ID" queries at a
// thousandth of a 4.76M-node graph (4,700 Base nodes, 400 AZBase, a
// MaxLiveRows of 2,000 for the production 2,000,000). Both components are
// anchor scans now charged to MaxLiveRows, and each keeps only what its
// pushed predicates admit -- the synced Entra principals and the Tier Zero
// AD principals -- so both queries stay served. The unfiltered correlation,
// which holds every Base node, is refused at that scale and served at a
// thousandth of a 1M-node graph (700 Base, 84 AZBase).
func TestCorrelationPrebuiltsFitMaxLiveRowsAtScale(t *testing.T) {
	const (
		kBase   snapshot.KindID = 1
		kAZBase snapshot.KindID = 2
		kTier0  snapshot.KindID = 3
	)
	kinds := map[snapshot.KindID]string{kBase: "Base", kAZBase: "AZBase", kTier0: "Tag_Tier_Zero"}
	build := func(base, azbase, synced, tier0 int) *snapshot.View {
		var nodes []execNodeSpec
		for i := 0; i < base; i++ {
			ks := []snapshot.KindID{kBase}
			props := map[string]any{"objectid": fmt.Sprintf("S-1-5-21-%d", i)}
			if i < tier0 {
				ks = append(ks, kTier0)
				props["system_tags"] = "admin_tier_0"
			}
			nodes = append(nodes, execNodeSpec{uint64(1 + i), ks, props})
		}
		for i := 0; i < azbase; i++ {
			// Every synced Entra principal points at an AD principal; the
			// first ones at Tier Zero.
			props := map[string]any{"objectid": fmt.Sprintf("AZ-%d", i), "onpremsyncenabled": i < synced}
			if i < synced {
				props["onpremid"] = fmt.Sprintf("S-1-5-21-%d", i/2)
			}
			nodes = append(nodes, execNodeSpec{uint64(1_000_000 + i), []snapshot.KindID{kAZBase}, props})
		}
		return buildExecSnapshot(t, kinds, nodes, nil)
	}
	budget := Budgets{MaxRows: 100_000, MaxWork: 1 << 28, MaxLiveRows: 2_000}

	const (
		agt  = `MATCH (ENTRA:AZBase) MATCH (AD:Base) WHERE (AD:Tag_Tier_Zero) AND ENTRA.onpremsyncenabled = true AND ENTRA.onpremid = AD.objectid RETURN ENTRA LIMIT 100`
		agi  = `MATCH (ENTRA:AZBase) MATCH (AD:Base) WHERE ENTRA.onpremsyncenabled = true AND ENTRA.onpremid = AD.objectid AND COALESCE(AD.system_tags, '') CONTAINS 'admin_tier_0' RETURN ENTRA LIMIT 100`
		bare = `MATCH (E:AZBase) MATCH (A:Base) WHERE E.onpremid = A.objectid RETURN E`
	)
	large := build(4_700, 400, 300, 10)
	small := build(700, 84, 60, 10)
	for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
		for _, q := range []string{agt, agi} {
			rs, err := executeUnder(t, large, d, q, budget)
			if err != nil {
				t.Errorf("%s: shipped correlation declined at scale: %v\nquery: %s", d, err, q)
			} else if got := liveRowsResultCount(rs); got != 20 {
				t.Errorf("%s: %d rows, want 20 (two synced principals per Tier Zero node)\nquery: %s", d, got, q)
			}
		}
		if _, err := executeUnder(t, large, d, bare, budget); !errors.Is(err, ErrBudget) {
			t.Errorf("%s: unfiltered correlation over 5,100 anchor rows: err %v, want ErrBudget", d, err)
		}
		if rs, err := executeUnder(t, small, d, bare, budget); err != nil || liveRowsResultCount(rs) != 60 {
			t.Errorf("%s: unfiltered correlation over 784 anchor rows: %d rows, err %v; want 60 served", d, liveRowsResultCount(rs), err)
		}
	}
}

// executeUnder plans query under d (failing the test on a decline) and
// executes it with budget.
func executeUnder(t *testing.T, snap *snapshot.View, d dialect.Dialect, query string, budget Budgets) (*ResultSet, error) {
	t.Helper()
	rq, err := frontend.ParseCypher(frontend.NewContext(), query)
	if err != nil {
		t.Fatalf("parse %s: %v", query, err)
	}
	q, ok := Plan(rq, snap, d)
	if !ok {
		t.Fatalf("%s: Plan declined %s", d, query)
	}
	return Execute(&Env{Dialect: d, Snap: snap}, q, budget)
}

func liveRowsResultCount(rs *ResultSet) int {
	if rs == nil {
		return 0
	}
	return len(rs.Rows)
}

// TestHeldRowsAreCountedOnce pins matchPart's hold: the rows merged so far
// are charged once while the next component runs. Components run in sorted
// symbol order, so `a` (30 Users) is merged first and held while `b` (one
// Group) is scanned: the peak is 31 rows. Counting the held rows a second
// time, as the set last observed, refused the query at any cap below 60.
func TestHeldRowsAreCountedOnce(t *testing.T) {
	const (
		kiUser  snapshot.KindID = 1
		kiGroup snapshot.KindID = 2
	)
	var nodes []execNodeSpec
	for i := 0; i < 30; i++ {
		nodes = append(nodes, execNodeSpec{uint64(1 + i), []snapshot.KindID{kiUser}, map[string]any{"name": fmt.Sprintf("u%d", i)}})
	}
	nodes = append(nodes, execNodeSpec{uint64(10001), []snapshot.KindID{kiGroup}, map[string]any{"name": "u3"}})
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{kiUser: "User", kiGroup: "Group"}, nodes, nil)

	for _, q := range []string{
		`MATCH (a:User), (b:Group) WHERE a.name = b.name RETURN a.name`,
		`MATCH (b:Group), (a:User) WHERE a.name = b.name RETURN a.name`,
		`MATCH (a:User) MATCH (b:Group) WHERE a.name = b.name RETURN a.name`,
	} {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			for _, tc := range []struct {
				cap   int
				serve bool
			}{{31, true}, {45, true}, {30, false}} {
				budget := Budgets{MaxRows: 100_000, MaxWork: 1 << 28, MaxLiveRows: tc.cap}
				rs, err := executeUnder(t, snap, d, q, budget)
				switch {
				case tc.serve && (err != nil || liveRowsResultCount(rs) != 1):
					t.Errorf("%s: MaxLiveRows=%d: %d rows, err %v; want the one row served\nquery: %s", d, tc.cap, liveRowsResultCount(rs), err, q)
				case !tc.serve && !errors.Is(err, ErrBudget):
					t.Errorf("%s: MaxLiveRows=%d: err %v, want ErrBudget (30 held + 1 scanned)\nquery: %s", d, tc.cap, err, q)
				}
			}
		}
	}
}
