// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// Snapshot is an immutable, point-in-time copy of a graph laid out as
// compressed sparse row (CSR) arrays for cache-friendly traversal.
//
// Nodes are addressed by a dense NodeID (0..NodeCount()-1), assigned in
// ascending database-id order at build time. GraphIDs maps a dense NodeID
// back to the database id it was built from.
type Snapshot struct {
	GraphID int32

	GraphIDs []uint64 // dense id -> database id, ascending

	OutOffsets []uint64 // len N+1
	OutTargets []NodeID
	OutKinds   []KindID
	OutEdgeIDs []uint64 // database edge id per forward-CSR slot, aligned with OutTargets/OutKinds

	InOffsets []uint64 // len N+1
	InTargets []NodeID
	InKinds   []KindID
	InEdgeIdx []uint32 // per reverse-CSR slot, index of the same edge in the forward arrays: InTargets[i]'s edge is OutEdgeIDs[InEdgeIdx[i]], kind OutKinds[InEdgeIdx[i]]

	KindOffsets []uint32 // len N+1, into NodeKinds
	NodeKinds   []KindID

	MaxKindID KindID

	// Kinds is the snapshot-owned id<->name table for every kind registered
	// in the database's global `kind` table (see LoadSnapshot), independent
	// of which kinds this particular graph's nodes and edges actually carry.
	// Set via Builder.SetKinds before Build, or read from a snapshot file;
	// never nil after either. A file boot replaces a file's table with its
	// merge with PostgreSQL's (KindTable.MergeNames) before any View is
	// built on the snapshot, and never afterwards.
	Kinds *KindTable

	// Props holds every node's property bag (see props.go), plus the
	// exact-match `objectid` index Cypher predicate evaluation looks nodes
	// up by. Populated from each Builder.AddNode call's propsJSON; never nil
	// after Build.
	Props *PropStore

	// DroppedEdges counts edges dropped at build time because one or both
	// endpoints did not resolve to a staged node. See Builder.Build.
	DroppedEdges int

	BuiltAt time.Time

	// MultiGraph reports whether the source database holds more than one
	// graph with at least one node, as of LoadSnapshot's multi-graph probe.
	// The snapshot itself always holds exactly one graph's nodes and edges
	// (GraphID), while PostgreSQL's reads through dawgs are not scoped by
	// graph, so the engine declines every serving path on such a snapshot
	// (reason multi_graph). Set by LoadSnapshot after Build; false on a
	// Builder-only Snapshot (e.g. in unit tests) that never went through it.
	MultiGraph bool

	// WatermarkLineage is the watermark lineage this snapshot's contents
	// belong to: the lineage PostgreSQL's bloodtrail_watermark row held when
	// they were read (the engine's watermark.go explains lineages). Stamped
	// by the engine's own load, read back from a snapshot file, and carried
	// over by Fold, so a file written from any descendant of a load records
	// the lineage that load saw -- never whatever PostgreSQL holds at save
	// time. Zero means unknown (a Builder-only Snapshot, or a load that
	// could not read it), and a snapshot with no known lineage is never
	// written to a file.
	WatermarkLineage Lineage

	idIndex map[uint64]NodeID

	// kindBitmaps holds the set of nodes carrying each kind, and no entry
	// for a kind no node carries. A kind few nodes carry costs memory by its
	// members, not by the graph -- see nodeKindSets.
	kindBitmaps map[KindID]*Bitset

	// selfLoopKinds holds every edge kind with at least one self-loop edge
	// (start == end) in this snapshot; nil when there are none (the ordinary
	// case). Derived by finalizeDerived on every construction path -- see its
	// doc -- and read through View.SelfLoopHazard.
	selfLoopKinds map[KindID]struct{}

	// edgeKindSeen[k] reports whether kind k labels at least one edge in this
	// snapshot's forward CSR; a kind at or past its length labels none.
	// Derived by finalizeDerived on every construction path, like
	// selfLoopKinds above, but held as a dense slice rather than a map
	// because EVERY edge contributes to it -- a map would cost one write per
	// edge on a multi-million-edge build, where self-loops are rare enough
	// that theirs stays tiny. Read through View.EdgeKindPresent.
	edgeKindSeen []bool

	// stringIdx memoizes per-property value indexes (propindex.go), built
	// lazily on first use rather than at Build time: a deployment queries a
	// handful of properties out of the dozens BloodHound collects, and
	// sorting every one of them eagerly would cost far more than it saves.
	// Guarded by stringIdxMu because a Snapshot is otherwise immutable and
	// shared across concurrently-served queries.
	stringIdxMu sync.Mutex
	stringIdx   map[PropID]*stringIndex

	// valueIdx memoizes per-property EXACT-match postings (valueindex.go),
	// built lazily like stringIdx and guarded for the same reason.
	// distinctCount memoizes a property's EXACT distinct-string-value count
	// once one has been computed -- see stringDistinctAtMost, which abandons
	// the count for a high-cardinality property rather than finishing it.
	distinctMu    sync.Mutex
	distinctCount map[PropID]int
	// distinctAtLeast records a LOWER bound for a property whose count was
	// abandoned, so the walk is not repeated for every later query.
	distinctAtLeast map[PropID]int

	// valueIdxMu guards the memo, which is bounded in bytes (valueindexcache.go);
	// valueIdxBuildMu is held, alone, while an index is built.
	valueIdxBuildMu sync.Mutex
	valueIdxMu      sync.Mutex
	valueIdx        *valueIndexCache

	// valueShape memoizes which JSON types a property's values take
	// (valueshape.go), built lazily like stringIdx and guarded for the same
	// reason.
	valueShapeMu sync.Mutex
	valueShape   map[PropID]valueShape

	// edgeKindIdx memoizes the per-edge-kind endpoint index
	// (edgekindindex.go), built lazily in one pass on first use. Guarded for
	// the same reason stringIdx is: a Snapshot is otherwise immutable and
	// shared across concurrently-served queries.
	edgeKindIdxMu sync.Mutex
	edgeKindIdx   *edgeKindIndex

	// edgeIDPerm holds forward-CSR indices 0..EdgeCount()-1 permuted into
	// ascending OutEdgeIDs order, letting EdgeByID binary-search by database
	// edge id without a separate id->index map.
	edgeIDPerm []uint32
}

// Lineage identifies one watermark lineage: the uuid in PostgreSQL's
// bloodtrail_watermark.lineage column, as its 16 raw bytes.
type Lineage [16]byte

// IsZero reports whether l is the zero value, which no lineage PostgreSQL
// assigns (gen_random_uuid always sets the version bits) and which therefore
// stands for "unknown".
func (l Lineage) IsZero() bool {
	return l == Lineage{}
}

// String formats l the way PostgreSQL prints a uuid, so a logged lineage can
// be compared directly with `select lineage from bloodtrail_watermark`.
func (l Lineage) String() string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", l[0:4], l[4:6], l[6:8], l[8:10], l[10:16])
}

// NodeCount returns the number of nodes in the snapshot.
func (s *Snapshot) NodeCount() int {
	return len(s.GraphIDs)
}

// EdgeCount returns the number of edges in the snapshot.
func (s *Snapshot) EdgeCount() int {
	return len(s.OutTargets)
}

// Dense returns the dense NodeID for a database id, and whether it exists.
func (s *Snapshot) Dense(databaseID uint64) (NodeID, bool) {
	id, ok := s.idIndex[databaseID]
	return id, ok
}

// Out returns slice views over n's outgoing edges: aligned target and kind
// slices, sorted by (target, kind).
func (s *Snapshot) Out(n NodeID) ([]NodeID, []KindID) {
	lo, hi := s.OutOffsets[n], s.OutOffsets[n+1]
	return s.OutTargets[lo:hi], s.OutKinds[lo:hi]
}

// hasEdgeKind reports whether k labels at least one edge in s. False is a
// proof of absence for this snapshot alone; callers that must account for
// later writes go through View.EdgeKindPresent, which also consults the
// segment stack.
func (s *Snapshot) hasEdgeKind(k KindID) bool {
	return k >= 0 && int(k) < len(s.edgeKindSeen) && s.edgeKindSeen[k]
}

// In returns slice views over n's incoming edges: aligned source and kind
// slices, sorted by (source, kind).
func (s *Snapshot) In(n NodeID) ([]NodeID, []KindID) {
	lo, hi := s.InOffsets[n], s.InOffsets[n+1]
	return s.InTargets[lo:hi], s.InKinds[lo:hi]
}

// EdgeByID looks up the forward-CSR slot of the edge with the given database
// id via binary search over edgeIDPerm, a permutation of forward indices
// sorted ascending by OutEdgeIDs and built once at Build time. If found, the
// edge's target and kind are OutTargets[fwdIdx] and OutKinds[fwdIdx]
// (OutEdgeIDs[fwdIdx] == id, by construction). ok is false if no edge in the
// snapshot carries id.
func (s *Snapshot) EdgeByID(id uint64) (fwdIdx uint64, ok bool) {
	n := len(s.edgeIDPerm)
	i := sort.Search(n, func(i int) bool {
		return s.OutEdgeIDs[s.edgeIDPerm[i]] >= id
	})
	if i < n && s.OutEdgeIDs[s.edgeIDPerm[i]] == id {
		return uint64(s.edgeIDPerm[i]), true
	}
	return 0, false
}

// NodesOfKind returns the bitset of dense NodeIDs carrying kind k. It is
// nil-safe: an absent kind yields an empty bitset rather than nil.
func (s *Snapshot) NodesOfKind(k KindID) *Bitset {
	if bm, ok := s.kindBitmaps[k]; ok {
		return bm
	}
	return NewBitset(0)
}

// Approximate per-element byte sizes of the packed arrays, used by
// ApproxBytes. These are fixed sizes for the fixed-width element types
// declared on Snapshot, not runtime-measured.
const (
	bytesPerUint64 = 8
	bytesPerNodeID = 4 // uint32
	bytesPerKindID = 2 // int16
	bytesPerUint32 = 4

	// Rough per-entry overhead estimates for the unexported maps, covering
	// bucket/pointer overhead in addition to the key/value payload.
	approxIdIndexEntryBytes    = 24  // uint64 key + NodeID value + map bucket overhead
	approxKindBitmapEntryBytes = 120 // KindID key + *Bitset pointer + map bucket overhead (24), and the Bitset itself (96)
)

// ApproxBytes estimates the snapshot's resident memory footprint: the sum of
// the packed slices' element sizes plus a rough estimate for the unexported
// index structures.
func (s *Snapshot) ApproxBytes() uint64 {
	var total uint64

	total += uint64(len(s.GraphIDs)) * bytesPerUint64
	total += uint64(len(s.OutOffsets)) * bytesPerUint64
	total += uint64(len(s.OutTargets)) * bytesPerNodeID
	total += uint64(len(s.OutKinds)) * bytesPerKindID
	total += uint64(len(s.OutEdgeIDs)) * bytesPerUint64
	total += uint64(len(s.InOffsets)) * bytesPerUint64
	total += uint64(len(s.InTargets)) * bytesPerNodeID
	total += uint64(len(s.InKinds)) * bytesPerKindID
	total += uint64(len(s.InEdgeIdx)) * bytesPerUint32
	total += uint64(len(s.KindOffsets)) * bytesPerUint32
	total += uint64(len(s.NodeKinds)) * bytesPerKindID
	total += uint64(len(s.edgeIDPerm)) * bytesPerUint32

	total += uint64(len(s.idIndex)) * approxIdIndexEntryBytes

	for _, bm := range s.kindBitmaps {
		total += approxKindBitmapEntryBytes
		total += bm.approxBytes()
	}

	if s.Kinds != nil {
		total += s.Kinds.ApproxBytes()
	}
	if s.Props != nil {
		total += s.Props.ApproxBytes()
	}

	return total
}
