// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"fmt"
	"runtime"
	"testing"
)

// deltaPropFixture: a small base whose nodes carry "name", "tags", "num" and
// "baseonly", and an overlay that rewrites one base node and adds one -- each written
// node carrying "name", one of them a numeric "num" and a "tags" list holding
// a number, so the delta's own value-shape flags are set.
func deltaPropFixture(t *testing.T) *View {
	t.Helper()
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "User"})
	for i := 1; i <= 10; i++ {
		bag := fmt.Sprintf(`{"name":"base%d","tags":["t"],"num":"s","baseonly":"b"}`, i)
		if err := b.AddNode(uint64(i), []KindID{1}, []byte(bag)); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	var sb SegmentBuilder
	if err := sb.AddNodeState(3, []KindID{1}, []byte(`{"name":"rewritten","num":5}`)); err != nil {
		t.Fatal(err)
	}
	if err := sb.AddNodeState(1<<40, []KindID{1}, []byte(`{"name":"added","tags":["t",1]}`)); err != nil {
		t.Fatal(err)
	}
	return NewView(snap).WithSegment(sb.Build())
}

// TestDeltaPropPostingsSkipNamesNoDeltaNodeCarries: on an overlay, every
// property question consults the delta's per-name postings, which are
// memoized on the View. They were memoized for EVERY name asked about,
// including names no delta node carries, so a client naming a fresh property
// per query (`WHERE n.nosuch<i> STARTS WITH 'x'`) left an entry behind each
// time, for the View's lifetime, and paid a walk of the whole merged delta to
// build it. A name no live delta node carries now answers from one shared
// empty value without walking or storing anything, and the memo holds only
// names some delta node really carries.
func TestDeltaPropPostingsSkipNamesNoDeltaNodeCarries(t *testing.T) {
	v := deltaPropFixture(t)
	nameID, _ := v.PropIDByName("name")

	before := retainedHeap()
	const names = 20_000
	for i := 0; i < names; i++ {
		absent := fmt.Sprintf("nosuch%06d", i)
		if !v.StringValuesOnly(absent) || !v.StringListValuesOnly(absent) {
			t.Fatalf("%s: a property nothing carries must read as all-string", absent)
		}
		if ids, ok := v.NodesWithStringByName(absent, StringPrefix, "x"); !ok || len(ids) != 0 {
			t.Fatalf("%s: NodesWithStringByName = %v, %v", absent, ids, ok)
		}
		if ids, ok := v.NodesWithValueByName(absent, "x"); !ok || len(ids) != 0 {
			t.Fatalf("%s: NodesWithValueByName = %v, %v", absent, ids, ok)
		}
		if n, ok := v.ValuePostingCount(absent, "x", true); !ok || n != 0 {
			t.Fatalf("%s: ValuePostingCount = %d, %v", absent, n, ok)
		}
		if ids, ok := v.NodesMatchingString(absent, func(string) bool { return true }); !ok || len(ids) != 0 {
			t.Fatalf("%s: NodesMatchingString = %v, %v", absent, ids, ok)
		}
	}
	grown := retainedHeap() - before

	v.deltaPropMu.Lock()
	entries := len(v.deltaProp)
	v.deltaPropMu.Unlock()
	t.Logf("%d absent names asked: %d memo entries, %d bytes retained", names, entries, grown)
	if entries != 0 {
		t.Errorf("the delta postings memo holds %d entries after asking only about names no node carries", entries)
	}
	if grown > 1<<20 {
		t.Errorf("asking about %d absent names retained %d bytes", names, grown)
	}

	// A name the base interned but no delta node carries is answered from the
	// base alone, and leaves nothing either.
	baseOnly, ok := v.PropIDByName("baseonly")
	if !ok {
		t.Fatal("baseonly not interned")
	}
	if n, ok := v.PropCount(baseOnly); !ok || n != 10 {
		t.Errorf("PropCount(baseonly) = %d, %v; want the 10 base carriers", n, ok)
	}
	if has, ok := v.HasStringValue(baseOnly); !ok || !has {
		t.Errorf("HasStringValue(baseonly) = %v, %v; want true", has, ok)
	}
	if !v.StringValuesOnly("baseonly") {
		t.Error(`StringValuesOnly("baseonly") = false, but every carrier holds a string`)
	}
	v.deltaPropMu.Lock()
	entries = len(v.deltaProp)
	v.deltaPropMu.Unlock()
	if entries != 0 {
		t.Errorf("asking about a base-only name left %d memo entries", entries)
	}

	// Carried names still answer from their postings, with exact flags.
	if got, ok := v.NodesWithStringByName("name", StringEquals, "added"); !ok || len(got) != 1 {
		t.Fatalf(`NodesWithStringByName("name" = "added") = %v, %v; want the delta-added node`, got, ok)
	}
	if v.StringValuesOnly("num") {
		t.Error(`StringValuesOnly("num") = true, but a delta node writes it as a number`)
	}
	if v.StringListValuesOnly("tags") {
		t.Error(`StringListValuesOnly("tags") = true, but a delta node's list holds a number`)
	}
	if !v.StringValuesOnly("name") {
		t.Error(`StringValuesOnly("name") = false, but every node writes it as a string`)
	}
	if n, ok := v.PropCount(nameID); !ok || n != 10+2 {
		t.Errorf("PropCount(name) = %d, %v; want the 10 base carriers plus the 2 delta writes", n, ok)
	}
	v.deltaPropMu.Lock()
	entries = len(v.deltaProp)
	v.deltaPropMu.Unlock()
	if entries != 3 {
		t.Errorf("memo holds %d entries after asking about the three carried names; want 3", entries)
	}
	runtime.KeepAlive(v)
}
