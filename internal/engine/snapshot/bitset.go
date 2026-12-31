// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"math/bits"
	"math/rand/v2"
)

type NodeID = uint32
type KindID = int16

// Bitset is a set of dense node ids. NewBitset makes one that Set fills: a bit
// vector, one bit per id it can hold. newSparseBitset wraps a finished list of
// members instead, for a set so small that a bit per node would cost far more
// than its members do. Has, Count and Iterate answer alike for both.
//
// Has and Iterate are written to stay within the compiler's inlining budget,
// and Has to answer a bit vector before it looks at anything else: a scan of
// the graph's edges asks it once per edge.
type Bitset struct {
	words []uint64 // a bit vector's bits; nil for a sparse set
	count int

	// ids holds a sparse set's members, ascending and without repeats, and
	// table the same members plus one (0 marks a free slot), hashed: see
	// newSparseBitset. Both are nil for a bit vector.
	ids   []NodeID
	table []NodeID
	shift uint8 // 32 minus the base-2 logarithm of len(table)
}

// NewBitset creates a bitset for up to n bits (indexed 0 to n-1).
func NewBitset(n int) *Bitset {
	numWords := (n + 63) / 64
	return &Bitset{
		words: make([]uint64, numWords),
		count: 0,
	}
}

// newSparseBitset returns the set of ids, which must be ascending and without
// repeats. The set keeps the slice, and cannot be added to.
//
// Membership is a lookup in an open-addressing hash table at most half full.
// Over a million nodes that costs a scan 4 to 8 ns per question, where a bit
// test costs 1.3 and a binary search of ids cost 36 to 55. ids and table
// together take 12 to 20 bytes per member.
func newSparseBitset(ids []NodeID) *Bitset {
	if len(ids) == 0 {
		return noNodes
	}
	size := bits.Len(uint(2*len(ids) - 1)) // slots: the next power of two
	b := &Bitset{
		ids:   ids,
		count: len(ids),
		table: make([]NodeID, 1<<size),
		shift: uint8(32 - size),
	}
	for _, id := range ids {
		j := id * sparseHash >> b.shift
		for b.table[j] != 0 {
			j = (j + 1) & NodeID(len(b.table)-1)
		}
		b.table[j] = id + 1
	}
	return b
}

// sparseHash is the odd multiplier a sparse set hashes a node id with. It is
// drawn once per process, so that nobody can choose which nodes carry a kind
// to make their ids collide.
var sparseHash = rand.Uint32() | 1

// sparseSet reports whether a set of members among nodes nodes is kept as a
// list of ids rather than as a bit vector: when the vector would have two
// words or more per member. A vector that is kept then takes at most sixteen
// bytes per member and a sparse set twenty, so what a graph's kind sets cost
// is bounded by how many kind labels its nodes carry, however many kinds
// share them.
func sparseSet(members, nodes int) bool {
	return 2*members <= (nodes+63)/64
}

// Set marks the bit at index i as set. Does nothing if i is out of bounds, or
// if the set is sparse.
func (b *Bitset) Set(i NodeID) {
	wordIdx := i / 64
	if wordIdx >= uint32(len(b.words)) {
		return
	}
	bitIdx := i % 64
	mask := uint64(1) << bitIdx
	if (b.words[wordIdx] & mask) == 0 {
		b.count++
	}
	b.words[wordIdx] |= mask
}

// Has returns true if the bit at index i is set, false otherwise.
func (b *Bitset) Has(i NodeID) bool {
	if int(i/64) < len(b.words) {
		return b.words[i/64]&(1<<(i%64)) != 0
	}
	if b.table == nil {
		return false
	}
	for j := i * sparseHash >> b.shift; b.table[j] != 0; j = (j + 1) & NodeID(len(b.table)-1) {
		if b.table[j] == i+1 {
			return true
		}
	}
	return false
}

// Count returns the number of set bits.
func (b *Bitset) Count() int {
	return b.count
}

// Iterate calls fn for each set bit in ascending order. Stops if fn returns false.
func (b *Bitset) Iterate(fn func(NodeID) bool) {
	for i, word := range b.words {
		for word != 0 {
			if !fn(NodeID(i*64 + bits.TrailingZeros64(word))) {
				return
			}
			word &= word - 1
		}
	}
	for _, id := range b.ids {
		if !fn(id) {
			return
		}
	}
}

// approxBytes estimates what the set's members take in memory, in either form.
func (b *Bitset) approxBytes() uint64 {
	return uint64(len(b.words))*bytesPerUint64 + uint64(len(b.ids)+len(b.table))*bytesPerNodeID
}

// KindMask is a dense bit vector for KindIDs from 0 to max (inclusive).
type KindMask struct {
	words []uint64
	max   KindID
}

// NewKindMask creates a mask for kind IDs from 0 to max (inclusive).
func NewKindMask(max KindID) *KindMask {
	numWords := (int(max) + 1 + 63) / 64
	return &KindMask{
		words: make([]uint64, numWords),
		max:   max,
	}
}

// Set marks the kind as set. Does nothing if k < 0 or k > max.
func (m *KindMask) Set(k KindID) {
	if k < 0 || k > m.max {
		return
	}
	wordIdx := int(k) / 64
	bitIdx := int(k) % 64
	m.words[wordIdx] |= uint64(1) << bitIdx
}

// Has returns true if the kind is set, false if k < 0, k > max, or the kind is not set.
func (m *KindMask) Has(k KindID) bool {
	if k < 0 || k > m.max {
		return false
	}
	wordIdx := int(k) / 64
	bitIdx := int(k) % 64
	return (m.words[wordIdx] & (uint64(1) << bitIdx)) != 0
}

// SetAll sets all kinds from 0 to max (inclusive).
func (m *KindMask) SetAll() {
	for i := 0; i < len(m.words); i++ {
		m.words[i] = ^uint64(0)
	}
	// Mask off bits beyond max in the last word.
	if len(m.words) > 0 {
		lastWordBits := (int(m.max) % 64) + 1
		if lastWordBits < 64 {
			m.words[len(m.words)-1] &= (uint64(1) << uint(lastWordBits)) - 1
		}
	}
}
