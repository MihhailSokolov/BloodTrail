// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// endpointCacheBytes bounds the memory one base snapshot's endpoint-union
// memo may retain, its base unions and every View's merged results together.
//
// The memo exists because the planner and the router ask for the same
// alternation's endpoints several times per query, and a union costs a pass
// over every endpoint of every kind it names. But WHICH alternations get
// asked is up to whoever writes the query, and any user allowed to run
// Cypher can name a fresh one each time -- a relationship list of any kinds
// the database has registered, node kinds included. A memo with no bound let
// each such query pin an endpoint slice the size of the graph's node count
// until the base snapshot was replaced: about 20 MB per query on a
// 4.76-million-node graph, and a few hundred queries to exhaust the process.
//
// 64 MiB holds the largest union a graph of that size can produce three
// times over, so the alternations a deployment actually repeats -- its
// prebuilt queries' -- stay memoized, while one that churns through fresh
// alternations costs each of its queries a rebuild instead of memory.
const endpointCacheBytes = 64 << 20

// endpointCacheEntryOverhead approximates what one memo entry costs beyond its
// ids and key bytes: the map slot, the list element and the entry struct. It
// is charged so that a flood of tiny or empty unions is bounded too.
const endpointCacheEntryOverhead = 160

// endpointCache is a byte-bounded, least-recently-used memo of endpoint id
// sets. Every stored slice is immutable and shared with every caller that
// asked for it; eviction only drops the memo's own reference, so a caller
// still holding an evicted slice keeps reading it safely.
//
// Builds run outside the lock: two readers missing on the same key at once
// may both build it, and the second insert returns the first one's slice.
// That costs a duplicated build, never a wrong answer, and keeps a large
// build from stalling every other lookup on the snapshot behind it.
type endpointCache struct {
	capBytes int64

	mu      sync.Mutex
	used    int64
	entries map[endpointCacheKey]*list.Element
	order   list.List // of *endpointCacheEntry, most recently used first
}

// endpointCacheKey names one memoized set. view is zero for a base
// snapshot's own union, and a View's id (see View.id) for that View's merged
// base-plus-delta result; set is unionKey's encoding of the kind set and
// direction.
type endpointCacheKey struct {
	view uint64
	set  string
}

type endpointCacheEntry struct {
	key   endpointCacheKey
	ids   []NodeID
	bytes int64
}

func newEndpointCache(capBytes int64) *endpointCache {
	return &endpointCache{capBytes: capBytes, entries: make(map[endpointCacheKey]*list.Element)}
}

// get returns the memoized set for key, marking it most recently used.
func (c *endpointCache) get(key endpointCacheKey) ([]NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*endpointCacheEntry).ids, true
}

// put memoizes ids under key, evicting least recently used entries until
// the memo fits its bound, and returns the slice callers should use: ids
// itself, or the set an earlier put already stored for key. A set too large
// to fit even in an empty memo is returned without being stored.
func (c *endpointCache) put(key endpointCacheKey, ids []NodeID) []NodeID {
	// A slice with spare capacity retains all of it; store an exact copy so
	// the bound counts what is actually held.
	if cap(ids)-len(ids) > len(ids)/8 {
		ids = append(make([]NodeID, 0, len(ids)), ids...)
	}
	cost := int64(cap(ids))*bytesPerNodeID + int64(len(key.set)) + endpointCacheEntryOverhead

	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[key]; ok {
		c.order.MoveToFront(el)
		return el.Value.(*endpointCacheEntry).ids
	}
	if cost > c.capBytes {
		return ids
	}
	for c.used+cost > c.capBytes {
		oldest := c.order.Back()
		e := oldest.Value.(*endpointCacheEntry)
		c.order.Remove(oldest)
		delete(c.entries, e.key)
		c.used -= e.bytes
	}
	c.entries[key] = c.order.PushFront(&endpointCacheEntry{key: key, ids: ids, bytes: cost})
	c.used += cost
	return ids
}

// retained reports the bytes the memo currently charges itself.
func (c *endpointCache) retained() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

// viewSeq issues View ids, which key a View's merged results in its base's
// endpoint memo. Zero is never issued: it stands for the base itself.
var viewSeq atomic.Uint64

// unionSortedIDs returns the ascending, duplicate-free union of lists, each
// of which must itself be ascending and duplicate-free. With at most one
// non-empty list it returns that list itself (or nil), so the result may
// alias an input and must be treated as read-only.
//
// The cost is O(total length) either way, with no hashing and no sort over
// the result:
//
//   - when the union is dense relative to the largest id involved, a bitset
//     over that id range is marked and read back, which costs a word per 64
//     ids of range -- at most the total length, by the choice of path;
//   - otherwise a k-way merge pops the smallest head across the lists, a
//     log(k) step per id, k being how many kinds the alternation names.
//
// The result is exactly sized, so a memoized union retains no slack.
func unionSortedIDs(lists [][]NodeID) []NodeID {
	nonEmpty := lists[:0:0]
	total := 0
	var maxID NodeID
	for _, l := range lists {
		if len(l) == 0 {
			continue
		}
		nonEmpty = append(nonEmpty, l)
		total += len(l)
		if last := l[len(l)-1]; last > maxID {
			maxID = last
		}
	}
	switch len(nonEmpty) {
	case 0:
		return nil
	case 1:
		return nonEmpty[0]
	}

	universe := int(maxID) + 1
	if (universe+63)/64 <= total {
		return unionByBitset(nonEmpty, universe)
	}
	return unionByMerge(nonEmpty, total)
}

func unionByBitset(lists [][]NodeID, universe int) []NodeID {
	bits := NewBitset(universe)
	for _, l := range lists {
		for _, id := range l {
			bits.Set(id)
		}
	}
	out := make([]NodeID, 0, bits.Count())
	bits.Iterate(func(id NodeID) bool {
		out = append(out, id)
		return true
	})
	return out
}

// unionByMerge is a k-way merge over a binary min-heap of the lists' heads.
func unionByMerge(lists [][]NodeID, total int) []NodeID {
	heap := make([][]NodeID, len(lists))
	copy(heap, lists)
	less := func(a, b int) bool { return heap[a][0] < heap[b][0] }
	down := func(i int) {
		for {
			smallest := i
			if l := 2*i + 1; l < len(heap) && less(l, smallest) {
				smallest = l
			}
			if r := 2*i + 2; r < len(heap) && less(r, smallest) {
				smallest = r
			}
			if smallest == i {
				return
			}
			heap[i], heap[smallest] = heap[smallest], heap[i]
			i = smallest
		}
	}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		down(i)
	}

	out := make([]NodeID, 0, total)
	for len(heap) > 0 {
		id := heap[0][0]
		if len(out) == 0 || out[len(out)-1] != id {
			out = append(out, id)
		}
		if rest := heap[0][1:]; len(rest) > 0 {
			heap[0] = rest
		} else {
			heap[0] = heap[len(heap)-1]
			heap = heap[:len(heap)-1]
		}
		down(0)
	}
	if len(out) < cap(out) {
		out = append(make([]NodeID, 0, len(out)), out...)
	}
	return out
}
