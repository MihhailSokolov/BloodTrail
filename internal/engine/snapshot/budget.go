// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
)

// MinOverlayBytes is the least that View.ApproxBytes grows by when any one
// write is applied to a base of nodes nodes: the segment the write becomes,
// the merged segment every overlay View carries beside it, and the two row
// arrays of the merged adjacency, which are as long as the graph has nodes
// whatever the write touched. The smallest write there is records one edge and
// nothing else. The overlay's bitsets, about a bit per node each, are left
// out: how many of them a write needs depends on the write.
//
// A base that leaves less than this under a memory limit cannot take a single
// write, so it is of no use to a server that will receive one: adopting it
// only leads to the fallback the first write causes, and to the next load.
func MinOverlayBytes(nodes int) uint64 {
	const (
		segment  = approxSegmentBytes + bytesPerUint64 + approxSegEdgeStateMapEntryBytes
		rowBytes = 4 // mergedAdjacency.row's element
		offsets  = 8 // mergedAdjacency.offsets' first element
	)
	return 2*segment + 2*(uint64(nodes)*rowBytes+offsets)
}

// NeededBytes is what a memory limit has to allow for s to be worth adopting:
// its own estimated size and room for one write (MinOverlayBytes).
func (s *Snapshot) NeededBytes() uint64 {
	return s.ApproxBytes() + MinOverlayBytes(s.NodeCount())
}

// BudgetError ends a load whose snapshot is certain not to fit the memory
// limit, however little is still to come.
type BudgetError struct {
	// Nodes and Edges are how many were staged when the load ended; edges no
	// snapshot would keep (Builder.Build) are left out.
	Nodes, Edges int

	// AtLeast is a lower bound of the finished snapshot's NeededBytes, already
	// above Limit.
	AtLeast, Limit uint64
}

func (e *BudgetError) Error() string {
	return fmt.Sprintf("the snapshot needs at least %d bytes after %d nodes and %d edges, over the memory limit of %d", e.AtLeast, e.Nodes, e.Edges, e.Limit)
}

// Budget watches a Builder while a load stages rows into it, and ends the load
// as soon as the snapshot is certain to need more than the limit, rather than
// after all of it has been read and built.
//
// It must never end one that the check of the finished snapshot (NeededBytes)
// would have let through, so it counts only what is sure to be there: every
// array Snapshot.ApproxBytes counts, from the lengths staged so far, and room
// for one write. What depends on the finished graph is left out: the kinds'
// node sets, the objectid index, and the text of the names. It costs a few
// additions per node and one comparison per edge.
//
// The zero limit is no limit.
type Budget struct {
	b     *Builder
	limit uint64

	// edgesFree is how many edges can be staged before the next look.
	edgesFree int

	// looked is how many staged edges have had their ends looked up, and
	// dropped how many of those Build will drop.
	looked, dropped int
}

// NewBudget returns a Budget of limit bytes for what is staged into b.
func NewBudget(b *Builder, limit uint64) *Budget {
	return &Budget{b: b, limit: limit}
}

// bytesPerEdge is what Snapshot.ApproxBytes counts for each edge: OutTargets,
// OutKinds, OutEdgeIDs, InTargets, InKinds, InEdgeIdx and edgeIDPerm.
const bytesPerEdge = 2*(bytesPerNodeID+bytesPerKindID) + bytesPerUint64 + 2*bytesPerUint32

// nodeFloor is a lower bound of the finished snapshot's NeededBytes from the
// nodes staged so far, without any edge. It never shrinks as nodes are added.
func (g *Budget) nodeFloor() uint64 {
	b := g.b
	n := uint64(len(b.ids))
	total := n * (bytesPerUint64 + approxIdIndexEntryBytes)                          // GraphIDs, idIndex
	total += (n + 1) * (2*bytesPerUint64 + 2*bytesPerUint32)                         // OutOffsets, InOffsets, KindOffsets, the property offsets
	total += uint64(len(b.kindsFlat)) * bytesPerKindID                               // NodeKinds
	total += uint64(len(b.propEntries))*bytesPerPropEntry + uint64(len(b.propArena)) // the properties
	total += uint64(len(b.propNames)) * approxPropNameMapEntryBytes                  // their names' index
	return total + MinOverlayBytes(len(b.ids))
}

// NodeStaged is to be called after each node is staged. An error is a
// *BudgetError and ends the load.
func (g *Budget) NodeStaged() error {
	if g.limit == 0 {
		return nil
	}
	if floor := g.nodeFloor(); floor > g.limit {
		return &BudgetError{Nodes: len(g.b.ids), AtLeast: floor, Limit: g.limit}
	}
	return nil
}

// EdgeStaged is to be called after each edge is staged, once every node is.
//
// An edge that names a node which was never staged is dropped by Build and
// must not count. Looking every edge's ends up here would double that work for
// every load, so all of them count at first, and only once that takes the
// estimate past the limit are the ones not yet looked at looked up.
func (g *Budget) EdgeStaged() error {
	staged := len(g.b.edges)
	if g.limit == 0 || staged <= g.edgesFree {
		return nil
	}
	floor := g.nodeFloor()
	if floor > g.limit {
		return &BudgetError{Nodes: len(g.b.ids), AtLeast: floor, Limit: g.limit}
	}
	room := int((g.limit - floor) / bytesPerEdge)
	if staged-g.dropped > room {
		for ; g.looked < staged; g.looked++ {
			if e := g.b.edges[g.looked]; !g.staged(e.start) || !g.staged(e.end) {
				g.dropped++
			}
		}
	}
	if kept := staged - g.dropped; kept > room {
		return &BudgetError{Nodes: len(g.b.ids), Edges: kept, AtLeast: floor + uint64(kept)*bytesPerEdge, Limit: g.limit}
	}
	g.edgesFree = room + g.dropped
	return nil
}

// staged reports whether a node with this database id was staged.
func (g *Budget) staged(id uint64) bool {
	_, ok := slices.BinarySearch(g.b.ids, id)
	return ok
}

// snapshotFileFixedBytes is what a snapshot file holds besides arrays that
// are in memory too: the magic, the header, the counts and lengths, the two
// trailing fields and the checksum (ReadSnapshotFile's format).
const snapshotFileFixedBytes = 7 + (4 + 4 + 8 + 16 + 8 + 8) + 3*8 + 4*8 + (1 + 8) + crc32.Size

// SnapshotFileFloor is a lower bound of the NeededBytes of the snapshot the
// file at path holds, from the file's size and its node count alone, so that a
// file that cannot fit a memory limit is refused before it is read. Everything
// in the file takes at least as much memory as it takes in the file, and the
// index over the node ids, which the file leaves out, comes on top.
//
// Nothing it reads is verified, as with ReadSnapshotFileHeader: it is good for
// refusing a file, and a count the file is too short for is taken as 0, which
// leaves the damage for ReadSnapshotFile to name.
func SnapshotFileFloor(path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("snapshot: SnapshotFileFloor: open: %w", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("snapshot: SnapshotFileFloor: stat: %w", err)
	}
	raw := bufio.NewReader(f)
	if err := readMagic(raw); err != nil {
		return 0, fmt.Errorf("snapshot: SnapshotFileFloor: %w", err)
	}
	if _, err := readHeader(&binReader{r: raw}); err != nil {
		return 0, fmt.Errorf("snapshot: SnapshotFileFloor: %w", err)
	}
	var count [8]byte
	if _, err := io.ReadFull(raw, count[:]); err != nil {
		return 0, fmt.Errorf("snapshot: SnapshotFileFloor: node count: %w", errors.Join(ErrCorrupt, err))
	}

	size := uint64(info.Size())
	if size < snapshotFileFixedBytes {
		return 0, fmt.Errorf("snapshot: SnapshotFileFloor: %w", ErrCorrupt)
	}
	const wireBytesPerNode = 3*bytesPerUint64 + 2*bytesPerUint32
	nodes := binary.LittleEndian.Uint64(count[:])
	if nodes > size/wireBytesPerNode {
		nodes = 0
	}
	return size - snapshotFileFixedBytes + nodes*approxIdIndexEntryBytes + MinOverlayBytes(int(nodes)), nil
}
