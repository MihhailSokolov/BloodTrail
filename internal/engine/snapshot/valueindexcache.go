// SPDX-License-Identifier: Apache-2.0

package snapshot

import "container/list"

// valueIndexBytes bounds the memory one base snapshot's value indexes may
// retain, all properties together, for a base of nodeCount nodes: room for
// valueIndexFullLists lists of every node, and never less than
// valueIndexMinBytes.
//
// WHICH properties get indexed is up to whoever writes the queries, and an
// index is as large as the property's values are many. Unbounded, a client
// naming one property after another kept an index of each until the base was
// replaced, outside every limit.
const (
	valueIndexFullLists = 16
	valueIndexMinBytes  = 64 << 20
)

func valueIndexBytes(nodeCount int) int64 {
	return max(valueIndexFullLists*bytesPerNodeID*int64(nodeCount), valueIndexMinBytes)
}

// valueIndexOverhead approximates what an index costs beside its postings:
// its own struct, the map slot and the list element. It is charged so that a
// flood of tiny indexes is bounded too.
const valueIndexOverhead = 384

// valueIndexCache is a byte-bounded, least-recently-used memo of a base's
// value indexes. What happens at the bound never makes an index short:
//
//   - an index that fits is kept, and the least recently used ones make room
//     for it. One that was evicted is built again, whole, when it is next
//     asked for;
//   - an index larger than the whole bound is never built to the end and
//     never used: the property is marked, valueIndexFor answers nil for it,
//     and a query takes the candidates it would take without an index. It is
//     not built for one query and thrown away, because then every query
//     naming the property would pay for it.
//
// An index is immutable, so evicting one only drops the memo's reference: a
// query still holding its postings keeps reading them safely.
type valueIndexCache struct {
	capBytes int64
	used     int64
	entries  map[PropID]*list.Element
	order    list.List // of *valueIndex, most recently used first
	tooLarge map[PropID]struct{}
}

func newValueIndexCache(capBytes int64) *valueIndexCache {
	return &valueIndexCache{
		capBytes: capBytes,
		entries:  make(map[PropID]*list.Element),
		tooLarge: make(map[PropID]struct{}),
	}
}

func (idx *valueIndex) cost() int64 {
	return idx.scalar.bytes() + idx.element.bytes() + valueIndexOverhead
}

// get returns prop's index, marking it most recently used. known is false
// when it has to be built; a nil index that is known is one too large to use.
func (c *valueIndexCache) get(prop PropID) (idx *valueIndex, known bool) {
	if el, ok := c.entries[prop]; ok {
		c.order.MoveToFront(el)
		return el.Value.(*valueIndex), true
	}
	_, known = c.tooLarge[prop]
	return nil, known
}

// put keeps idx, which must not be in the memo and must fit its bound,
// evicting the least recently used indexes until it does.
func (c *valueIndexCache) put(idx *valueIndex) {
	cost := idx.cost()
	for c.used+cost > c.capBytes {
		oldest := c.order.Remove(c.order.Back()).(*valueIndex)
		delete(c.entries, oldest.prop)
		c.used -= oldest.cost()
	}
	c.entries[idx.prop] = c.order.PushFront(idx)
	c.used += cost
}

// valueIndexFor returns prop's index, building it if the memo does not hold
// it. nil means there is none to use: the property is not interned in this
// snapshot at all, or its index is larger than the memo's bound.
//
// One index is built at a time, so what builds need for a moment -- sixteen
// bytes per posting, to sort them -- does not add up across queries. An
// index already in the memo is answered without waiting for a build.
func (s *Snapshot) valueIndexFor(prop PropID) *valueIndex {
	if int(prop) >= len(s.Props.names) {
		return nil
	}
	if idx, known := s.memoizedValueIndex(prop); known {
		return idx
	}

	s.valueIdxBuildMu.Lock()
	defer s.valueIdxBuildMu.Unlock()
	if idx, known := s.memoizedValueIndex(prop); known {
		return idx // built while this call waited
	}
	s.valueIdxMu.Lock()
	limit := s.valueIndexMemo().capBytes
	s.valueIdxMu.Unlock()
	idx := s.buildValueIndex(prop, limit)

	s.valueIdxMu.Lock()
	defer s.valueIdxMu.Unlock()
	if idx == nil {
		s.valueIndexMemo().tooLarge[prop] = struct{}{}
		return nil
	}
	s.valueIndexMemo().put(idx)
	return idx
}

func (s *Snapshot) memoizedValueIndex(prop PropID) (idx *valueIndex, known bool) {
	s.valueIdxMu.Lock()
	defer s.valueIdxMu.Unlock()
	return s.valueIndexMemo().get(prop)
}

// valueIndexMemo returns s's memo, made on first use. valueIdxMu must be held.
func (s *Snapshot) valueIndexMemo() *valueIndexCache {
	if s.valueIdx == nil {
		s.valueIdx = newValueIndexCache(valueIndexBytes(s.NodeCount()))
	}
	return s.valueIdx
}
