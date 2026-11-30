// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// consistencyFixture: four nodes and three edges, every node carrying a list
// and an object property, so each check below has something to corrupt.
//
//	1 -MemberOf(100)-> 2,  3 -AdminTo(200)-> 4,  1 -AdminTo(300)-> 4
func consistencyFixture(t *testing.T) *Snapshot {
	t.Helper()
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "User", 10: "MemberOf", 11: "AdminTo"})
	for i := 1; i <= 4; i++ {
		if err := b.AddNode(uint64(i), []KindID{1}, []byte(`{"tags":["a"],"meta":{"k":1}}`)); err != nil {
			t.Fatal(err)
		}
	}
	b.AddEdge(100, 1, 2, 10)
	b.AddEdge(200, 3, 4, 11)
	b.AddEdge(300, 1, 4, 11)
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	snap.WatermarkLineage = Lineage{1}
	return snap
}

// roundTrip writes snap to a file, with a valid checksum, and reads it back.
func roundTrip(t *testing.T, snap *Snapshot) (*Snapshot, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s.btsnap")
	if err := WriteSnapshotFile(path, snap, Stamp{}); err != nil {
		t.Fatal(err)
	}
	back, _, err := ReadSnapshotFile(path)
	return back, err
}

// propEntryOfKind returns the index of the first property entry of kind.
func propEntryOfKind(t *testing.T, snap *Snapshot, kind uint8) int {
	t.Helper()
	for i, e := range snap.Props.entries {
		if e.kind == kind {
			return i
		}
	}
	t.Fatalf("no entry of kind %d", kind)
	return -1
}

// TestReadSnapshotFileRejectsInconsistentStructure: the structural check
// once verified only that each array's values were in range, never that the
// arrays agree with each other or that list and object bytes are JSON. A
// file edited with its checksum recomputed could therefore describe reverse
// adjacency naming the wrong edges (InEdges then answers wrongly), carry an
// edge-id permutation out of order (EdgeByID, which binary-searches it, then
// misses edges that exist), or hold list bytes that are not JSON (a panic on
// the request path). Each is now refused as ErrCorrupt, like every other
// unusable file, so boot rebuilds from PostgreSQL instead.
func TestReadSnapshotFileRejectsInconsistentStructure(t *testing.T) {
	if back, err := roundTrip(t, consistencyFixture(t)); err != nil || back == nil {
		t.Fatalf("the unedited fixture must load: %v", err)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*Snapshot)
	}{
		{"reverse slots name each other's sources", func(s *Snapshot) {
			// Reverse slot 0 is node 2's in-edge, from node 1; slot 2 is one
			// of node 4's, from node 3. Swap the sources they claim.
			s.InTargets[0], s.InTargets[2] = s.InTargets[2], s.InTargets[0]
		}},
		{"a reverse slot's kind disagrees with its edge", func(s *Snapshot) {
			s.InKinds[0] = 11
		}},
		{"a reverse slot points at an edge into another node", func(s *Snapshot) {
			// Reverse slot 0 belongs to node 2 (target of edge 100); point it
			// at an edge whose target is node 4, keeping InEdgeIdx a
			// permutation by swapping with that edge's own slot.
			j := -1
			for i := range s.InEdgeIdx {
				if s.OutTargets[s.InEdgeIdx[i]] == 3 {
					j = i
					break
				}
			}
			s.InEdgeIdx[0], s.InEdgeIdx[j] = s.InEdgeIdx[j], s.InEdgeIdx[0]
		}},
		{"two reverse slots name the same edge", func(s *Snapshot) {
			// Node 4's two reverse slots both claim edge 300 (from node 1),
			// each consistent on its own; edge 200 is left with none.
			s.InEdgeIdx[2], s.InTargets[2] = s.InEdgeIdx[1], s.InTargets[1]
		}},
		{"edge-id permutation out of order", func(s *Snapshot) {
			s.edgeIDPerm[0], s.edgeIDPerm[1] = s.edgeIDPerm[1], s.edgeIDPerm[0]
		}},
		{"edge-id permutation repeats a slot", func(s *Snapshot) {
			s.edgeIDPerm[1] = s.edgeIDPerm[0]
		}},
		{"two edges share a database id", func(s *Snapshot) {
			s.OutEdgeIDs[s.edgeIDPerm[1]] = s.OutEdgeIDs[s.edgeIDPerm[0]]
		}},
		{"list bytes are not JSON", func(s *Snapshot) {
			e := s.Props.entries[propEntryOfKind(t, s, propKindArray)]
			copy(s.Props.arena[e.ref:e.ref+e.len], `["a"!`[:e.len])
		}},
		{"list bytes are a JSON object", func(s *Snapshot) {
			i := propEntryOfKind(t, s, propKindArray)
			o := s.Props.entries[propEntryOfKind(t, s, propKindObject)]
			s.Props.entries[i].ref, s.Props.entries[i].len = o.ref, o.len
		}},
		{"object bytes are not JSON", func(s *Snapshot) {
			e := s.Props.entries[propEntryOfKind(t, s, propKindObject)]
			s.Props.arena[e.ref+e.len-1] = ','
		}},
		{"object bytes are a JSON list", func(s *Snapshot) {
			i := propEntryOfKind(t, s, propKindObject)
			a := s.Props.entries[propEntryOfKind(t, s, propKindArray)]
			s.Props.entries[i].ref, s.Props.entries[i].len = a.ref, a.len
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := consistencyFixture(t)
			tc.mutate(snap)
			back, err := roundTrip(t, snap)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			t.Logf("refused: %v", err)
			if back != nil {
				t.Error("a rejected file must not yield a snapshot")
			}
		})
	}
}

// TestReadSnapshotFileRejectsOverlappingJSONSpans: checking every list and
// object value's JSON is a pass over the arena only because no writer lets
// two values share bytes. A forged file pointing many entries at one large
// valid span would make that pass quadratic, so spans adding up to more than
// the arena holds are refused before they are parsed.
func TestReadSnapshotFileRejectsOverlappingJSONSpans(t *testing.T) {
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "User"})
	if err := b.AddNode(1, []KindID{1}, []byte(`{"tags":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]}`)); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= 4; i++ {
		if err := b.AddNode(uint64(i), []KindID{1}, []byte(`{"tags":["a"]}`)); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	snap.WatermarkLineage = Lineage{1}
	if back, err := roundTrip(t, snap); err != nil || back == nil {
		t.Fatalf("the unedited fixture must load: %v", err)
	}

	long := snap.Props.entries[0]
	for i := range snap.Props.entries {
		snap.Props.entries[i].ref, snap.Props.entries[i].len = long.ref, long.len
	}
	back, err := roundTrip(t, snap)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	if !strings.Contains(err.Error(), "arena holds") {
		t.Errorf("refused for another reason: %v", err)
	}
	if back != nil {
		t.Error("a rejected file must not yield a snapshot")
	}
}
