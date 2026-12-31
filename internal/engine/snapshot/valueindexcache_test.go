// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"fmt"
	"hash/maphash"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

// valueIndexBase builds n nodes of kind 1 with the given property bags.
func valueIndexBase(t testing.TB, n int, props func(i int) string) *Snapshot {
	t.Helper()
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "Base"})
	for i := 0; i < n; i++ {
		if err := b.AddNode(uint64(i+1), []KindID{1}, []byte(props(i))); err != nil {
			t.Fatal(err)
		}
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// builtValueIndexes lists the properties s holds an index of, sorted.
func builtValueIndexes(s *Snapshot) []string {
	s.valueIdxMu.Lock()
	defer s.valueIdxMu.Unlock()
	var names []string
	for prop := range s.valueIndexMemo().entries {
		names = append(names, s.Props.names[prop])
	}
	slices.Sort(names)
	return names
}

// TestValueIndexCostsItsPostings: an index costs twelve bytes at most per
// value a node carries. Kept as a map from each value to the nodes carrying
// it, one property every node has a value of its own for took 134 MB at a
// million nodes, and a three-element list 276 MB, beside a replica of 184.
func TestValueIndexCostsItsPostings(t *testing.T) {
	const n = 100_000
	s := valueIndexBase(t, n, func(i int) string {
		return fmt.Sprintf(`{"name":"HOST%07d.CORP.LOCAL","when":%d,"spns":["HOST/C%07d","WSMAN/C%07d","TERMSRV/C%07d"],"enabled":%v}`,
			i, 1700000000+i, i, i, i, i%3 == 0)
	})
	v := NewView(s)
	for _, tc := range []struct {
		name     string
		val      any
		element  bool
		postings int64
		perEach  int64
	}{
		{"name", "HOST0000007.CORP.LOCAL", false, n, 12},
		{"when", float64(1700000007), false, n, 12},
		{"spns", "WSMAN/C0000007", true, 3 * n, 12},
		{"enabled", true, false, n, 4},
	} {
		before := retainedHeap()
		if got, ok := v.ValuePostingCount(tc.name, tc.val, tc.element); !ok || got < 1 {
			t.Fatalf("%s: %d postings, answered %v", tc.name, got, ok)
		}
		kept := retainedHeap() - before
		t.Logf("%s: %d bytes for %d postings", tc.name, kept, tc.postings)
		// Allocations are rounded up to a size class, an eighth at most.
		if limit := tc.postings*tc.perEach*9/8 + 4096; kept > limit {
			t.Errorf("the index of %q keeps %d bytes, want at most %d", tc.name, kept, limit)
		}
	}
	// Values that share a 32-bit hash share its eight bytes. A process's seed
	// decides how many do: ten of these on average, 411 for the worst of
	// 16,000 seeds.
	if used, want := s.valueIdx.used, int64((12+12+3*12+4)*n); used < want-want/100 || used > want+want/20 {
		t.Errorf("the memo charges %d bytes for indexes of %d", used, want)
	}
	runtime.KeepAlive(v)
}

// TestValueIndexMemoIsBounded: the indexes one base keeps stay within a byte
// bound however many properties are asked about, an answer stays complete
// whether its index was kept, evicted and built again, or never built, and a
// property whose index alone exceeds the bound is not answered at all.
func TestValueIndexMemoIsBounded(t *testing.T) {
	const n, props = 2_000, 12
	s := valueIndexBase(t, n, func(i int) string {
		var b strings.Builder
		fmt.Fprintf(&b, `{"wide":[`)
		for k := 0; k < 8; k++ {
			fmt.Fprintf(&b, `%s"E%d-%d"`, strings.Repeat(",", min(k, 1)), i, k)
		}
		b.WriteString(`]`)
		for p := 0; p < props; p++ {
			fmt.Fprintf(&b, `,"p%02d":%d,"s%02d":"v%d"`, p, i%(p+2), p, i%(p+2))
		}
		return b.String() + `}`
	})
	// Room for three indexes of a property every node carries, and not for
	// the list's: 16,000 postings of up to twelve bytes.
	s.valueIdx = newValueIndexCache(3 * (4*n + 1024))
	v := NewView(s)

	r := rand.New(rand.NewSource(1))
	for round := 0; round < 200; round++ {
		p := r.Intn(props)
		name, value := fmt.Sprintf("p%02d", p), r.Intn(p+2)
		got, ok := v.NodesWithValueByName(name, float64(value))
		if !ok {
			t.Fatalf("round %d: %s was not answered", round, name)
		}
		if want := (n - value + p + 1) / (p + 2); len(got) != want {
			t.Fatalf("round %d: %s = %d has %d candidates, want %d", round, name, value, len(got), want)
		}
		match := fmt.Sprintf("v%d", value)
		got, ok = v.NodesMatchingString(fmt.Sprintf("s%02d", p), func(s string) bool { return s == match })
		if want := (n - value + p + 1) / (p + 2); !ok || len(got) != want {
			t.Fatalf("round %d: s%02d matching %s: %d nodes, answered %v, want %d", round, p, match, len(got), ok, want)
		}
		if s.valueIdx.used > s.valueIdx.capBytes {
			t.Fatalf("round %d: %d bytes kept, over the bound of %d", round, s.valueIdx.used, s.valueIdx.capBytes)
		}
		var sum int64
		for el := s.valueIdx.order.Front(); el != nil; el = el.Next() {
			sum += el.Value.(*valueIndex).cost()
		}
		if sum != s.valueIdx.used || s.valueIdx.order.Len() != len(s.valueIdx.entries) || len(s.valueIdx.entries) == 0 {
			t.Fatalf("round %d: %d indexes of %d bytes in %d map entries, charged %d",
				round, s.valueIdx.order.Len(), sum, len(s.valueIdx.entries), s.valueIdx.used)
		}
	}

	kept := builtValueIndexes(s)
	for range 2 {
		if ids, ok := v.NodesWithArrayElementByName("wide", "E7-3"); ok {
			t.Fatalf("an index over the bound answered with %v", ids)
		}
		if c, ok := v.ValuePostingCount("wide", "E7-3", true); ok {
			t.Fatalf("an index over the bound counted %d", c)
		}
	}
	if now := builtValueIndexes(s); !slices.Equal(now, kept) {
		t.Errorf("a property too large to index evicted others: %v, was %v", now, kept)
	}
	prop, _ := v.PropIDByName("wide")
	if _, known := s.memoizedValueIndex(prop); !known {
		t.Error("a property too large to index is not remembered, so every query would try to build it again")
	}
}

// TestValueIndexMemoEvictsTheLeastRecentlyUsed.
func TestValueIndexMemoEvictsTheLeastRecentlyUsed(t *testing.T) {
	const n = 1_000
	s := valueIndexBase(t, n, func(i int) string { return `{"a":true,"b":true,"c":true}` })
	s.valueIdx = newValueIndexCache(2 * (4*n + 1024))
	v := NewView(s)
	for _, name := range []string{"a", "b", "a", "c"} {
		if ids, ok := v.NodesWithValueByName(name, true); !ok || len(ids) != n {
			t.Fatalf("%s: %d nodes, answered %v", name, len(ids), ok)
		}
	}
	if got := builtValueIndexes(s); !slices.Equal(got, []string{"a", "c"}) {
		t.Fatalf("kept %v, want a (used again) and c (just built)", got)
	}
}

// TestValueIndexBoundFollowsTheGraph pins the bound itself.
func TestValueIndexBoundFollowsTheGraph(t *testing.T) {
	for _, tc := range []struct {
		nodes int
		want  int64
	}{{0, 64 << 20}, {1_000_000, 64 << 20}, {1 << 21, 128 << 20}} {
		if got := valueIndexBytes(tc.nodes); got != tc.want {
			t.Errorf("%d nodes: %d bytes, want %d", tc.nodes, got, tc.want)
		}
	}
}

// collidingStrings returns two distinct strings the index hashes alike. The
// hash is 32 bits, so a few hundred thousand strings hold such a pair.
func collidingStrings(t *testing.T) (a, b string) {
	t.Helper()
	seen := make(map[uint32]string)
	for i := 0; i < 10_000_000; i++ {
		s := fmt.Sprintf("value-%d", i)
		h := uint32(maphash.String(textSeed, s))
		if other, ok := seen[h]; ok {
			return other, s
		}
		seen[h] = s
	}
	t.Fatal("no two of ten million strings hash alike")
	return "", ""
}

// TestValueIndexKeepsCollidingValuesApart: two values whose hashes are equal
// share one run of nodes. A lookup may return both -- its caller re-verifies
// -- but must miss neither, and a pattern is asked about each of them.
func TestValueIndexKeepsCollidingValuesApart(t *testing.T) {
	a, b := collidingStrings(t)
	values := []string{a, b, "other"}
	const n = 90
	v := NewView(valueIndexBase(t, n, func(i int) string {
		return fmt.Sprintf(`{"p":%q,"l":[%q,"x"]}`, values[i%3], values[i%3])
	}))
	for k, value := range values {
		var want []NodeID
		for i := k; i < n; i += 3 {
			want = append(want, NodeID(i))
		}
		got, ok := v.NodesMatchingString("p", func(s string) bool { return s == value })
		if !ok || !slices.Equal(got, want) {
			t.Errorf("pattern matching %q alone: %v, answered %v, want %v", value, got, ok, want)
		}
		byValue, ok1 := v.NodesWithValueByName("p", value)
		byElement, ok2 := v.NodesWithArrayElementByName("l", value)
		if !ok1 || !ok2 {
			t.Fatalf("%q: answered %v and %v", value, ok1, ok2)
		}
		for _, id := range want {
			if !slices.Contains(byValue, id) || !slices.Contains(byElement, id) {
				t.Fatalf("%q: node %d is missing from %v or %v", value, id, byValue, byElement)
			}
		}
	}
	both, _ := v.NodesMatchingString("p", func(s string) bool { return s != "other" })
	if len(both) != 2*n/3 || !slices.IsSorted(both) || len(slices.Compact(both)) != 2*n/3 {
		t.Errorf("a pattern matching both of two colliding values yields %v", both)
	}
}

// TestSortedByHashIsStable checks the sort the index is built with.
func TestSortedByHashIsStable(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for _, n := range []int{1, 2, 3, 257, 5_000} {
		for _, distinct := range []int{1, 2, n} {
			hashes := make([]uint64, distinct)
			for i := range hashes {
				hashes[i] = uint64(r.Uint32()) << 32
			}
			in := make([]uint64, n)
			for i := range in {
				in[i] = hashes[r.Intn(distinct)] | uint64(i)
			}
			want := slices.Clone(in)
			slices.Sort(want)
			if got := sortedByHash(in); !slices.Equal(got, want) {
				t.Fatalf("%d entries of %d hashes: out of order", n, distinct)
			}
		}
	}
}

// TestValueIndexesServeConcurrentReaders: queries build, evict and read
// indexes of one base at once, and each still sees a whole answer.
func TestValueIndexesServeConcurrentReaders(t *testing.T) {
	const n, props = 2_000, 6
	s := valueIndexBase(t, n, func(i int) string {
		var b strings.Builder
		b.WriteString(`{"x":1`)
		for p := 0; p < props; p++ {
			fmt.Fprintf(&b, `,"p%d":%d,"s%d":"v%d"`, p, i%(p+2), p, i%(p+2))
		}
		return b.String() + `}`
	})
	s.valueIdx = newValueIndexCache(2 * (4*n + 1024))

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v := NewView(s)
			r := rand.New(rand.NewSource(int64(g)))
			for range 60 {
				p := r.Intn(props)
				value := r.Intn(p + 2)
				want := (n - value + p + 1) / (p + 2)
				if ids, ok := v.NodesWithValueByName(fmt.Sprintf("p%d", p), float64(value)); !ok || len(ids) != want {
					t.Errorf("p%d = %d: %d nodes, answered %v, want %d", p, value, len(ids), ok, want)
				}
				match := fmt.Sprintf("v%d", value)
				if ids, ok := v.NodesMatchingString(fmt.Sprintf("s%d", p), func(s string) bool { return s == match }); !ok || len(ids) != want {
					t.Errorf("s%d matching %s: %d nodes, answered %v, want %d", p, match, len(ids), ok, want)
				}
			}
		}()
	}
	wg.Wait()
}

// TestStringDistinctAtMostKeepsToItsCap: the count is exact only when it is
// within the cap asked for, whatever an earlier question with a larger one
// left behind. The planner asks with the number of values it is prepared to
// run a pattern over.
func TestStringDistinctAtMostKeepsToItsCap(t *testing.T) {
	v := NewView(valueIndexBase(t, 1_000, func(i int) string { return fmt.Sprintf(`{"p":"v%d"}`, i%50) }))
	for _, tc := range []struct {
		cap   int
		exact bool
	}{{5, false}, {1_000, true}, {5, false}, {49, false}, {50, true}} {
		distinct, exact, ok := v.StringDistinctAtMost("p", tc.cap)
		if !ok || exact != tc.exact || (exact && distinct != 50) {
			t.Errorf("cap %d: %d distinct, exact %v, answered %v; want exact %v for 50 values", tc.cap, distinct, exact, ok, tc.exact)
		}
	}
}
