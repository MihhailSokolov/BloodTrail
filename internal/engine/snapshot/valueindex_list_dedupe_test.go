// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// TestValueIndexListDedupeIsLinear: building a property's value index
// deduplicates each list value's elements, so a node is one candidate per
// distinct element. That deduplication compared every element with every
// earlier one -- k(k-1)/2 comparisons for one k-element list, unmetered, on
// the first query that consulted the index (BloodHound's own
// `'RC4-HMAC-MD5' IN u.supportedencryptiontypes` prebuilt among them), and
// under the mutex every value-index lookup on the snapshot waits behind. One
// node carrying 40,000 distinct strings cost 1.2 s; a million would cost
// minutes.
//
// 200,000 elements took about 30 s that way. Deduplicated in linear time it
// takes well under a second, so a bound of ten leaves room for a loaded or
// race-instrumented run while still failing the quadratic version.
func TestValueIndexListDedupeIsLinear(t *testing.T) {
	const k = 200_000
	list := make([]string, k)
	for i := range list {
		list[i] = fmt.Sprintf("v%07d", i)
	}
	bag, err := json.Marshal(map[string]any{"tags": list})
	if err != nil {
		t.Fatal(err)
	}
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "Base"})
	if err := b.AddNode(1, []KindID{1}, bag); err != nil {
		t.Fatal(err)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	v := NewView(snap)

	start := time.Now()
	ids, ok := v.NodesWithArrayElementByName("tags", "v0000001")
	elapsed := time.Since(start)
	if !ok || len(ids) != 1 {
		t.Fatalf("got %v ok=%v, want the one node", ids, ok)
	}
	t.Logf("%d distinct elements on one node: first value-index lookup took %v", k, elapsed)
	if elapsed > 10*time.Second {
		t.Fatalf("indexing one %d-element list took %v; deduplicating its elements must be linear", k, elapsed)
	}
}

// TestValueIndexListDedupeKeepsOnePostingPerDistinctElement pins what the
// deduplication must keep: a node is one candidate per DISTINCT element of
// its list, however often the element repeats, and distinctness follows the
// typed keys -- the string "1" and the number 1 are different elements, 1
// and 1.0 the same one, and so are 0 and -0.
func TestValueIndexListDedupeKeepsOnePostingPerDistinctElement(t *testing.T) {
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "Base"})
	bags := []string{
		`{"tags":["a","b","a",1,"1",1.0,true,true,null,null,0,-0,"a"]}`,
		`{"tags":["b","b","b"]}`,
		`{"tags":[]}`,
		`{"tags":["a"]}`,
	}
	for i, bag := range bags {
		if err := b.AddNode(uint64(i+1), []KindID{1}, []byte(bag)); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	v := NewView(snap)

	for _, tc := range []struct {
		val  any
		want []NodeID
	}{
		{"a", []NodeID{0, 3}},
		{"b", []NodeID{0, 1}},
		{"1", []NodeID{0}},
		{1.0, []NodeID{0}},
		{true, []NodeID{0}},
		{nil, []NodeID{0}},
		{0.0, []NodeID{0}},
		{"c", nil},
	} {
		got, ok := v.NodesWithArrayElementByName("tags", tc.val)
		if !ok {
			t.Fatalf("%#v: not answered", tc.val)
		}
		if fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%#v: got %v, want %v (one posting per node per distinct element)", tc.val, got, tc.want)
		}
	}
}
