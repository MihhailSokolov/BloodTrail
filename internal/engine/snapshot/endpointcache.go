// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// endpointCacheBytes bounds the memory one base snapshot's endpoint-union
// memo may retain, its base unions and every View's merged results together,
// for a base of nodeCount nodes: room for endpointCacheFullUnions unions as
// large as the graph allows, and never less than endpointCacheMinBytes.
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
// The bound scales with the graph rather than being one fixed figure because
// what must stay resident does. A full-size union is 4 bytes per node, and
// the alternations a live deployment repeats are its prebuilt queries': the
// 67-kind Active Directory pathfinding list and the 42-kind Azure one, each
// asked in both directions, so four unions on the base and four merged
// copies on the current View. A fixed 64 MiB holds three full-size unions of
// a 4.76-million-node graph, so those eight could not all stay, and every
// query would rebuild some of them. Eight full-size unions, split evenly
// between the base and the View halves (see endpointCache), keep all eight
// resident however large the unions get; on the benchmark's AD-shaped graph
// the AD pair actually takes 1.14 full-size unions per half (79% of nodes
// out, 35% in), leaving room for the smaller prebuilt alternations. The
// total stays proportional to the graph, never to the number of queries.
func endpointCacheBytes(nodeCount int) int64 {
	full := endpointCacheCost(nodeCount, endpointCacheKeyAllowance)
	return max(endpointCacheFullUnions*full, endpointCacheMinBytes)
}

const (
	// endpointCacheFullUnions is how many node-count-sized unions the memo
	// has room for -- see endpointCacheBytes.
	endpointCacheFullUnions = 8

	// endpointCacheKeyAllowance is the key length endpointCacheBytes budgets
	// each full-size union for. The 67-kind list's key is about 400 bytes.
	endpointCacheKeyAllowance = 1024

	// endpointCacheMinBytes is the memo's floor, so a small graph still
	// memoizes its alternations generously.
	endpointCacheMinBytes = 64 << 20
)

// endpointCacheEntryOverhead approximates what one memo entry costs beyond its
// ids and key bytes: the map slot, the list element and the entry struct. It
// is charged so that a flood of tiny or empty unions is bounded too.
const endpointCacheEntryOverhead = 160

// endpointCacheCost is what one memo entry of ids node ids under a key of
// keyLen bytes is charged.
func endpointCacheCost(ids, keyLen int) int64 {
	return int64(ids)*bytesPerNodeID + int64(keyLen) + endpointCacheEntryOverhead
}

// endpointCache is a byte-bounded, least-recently-used memo of endpoint id
// sets. Every stored slice is immutable and shared with every caller that
// asked for it; eviction only drops the memo's own reference, so a caller
// still holding an evicted slice keeps reading it safely.
//
// The bound is split into two halves, each its own LRU: one for base unions,
// one for Views' merged results. Without the split, a write would cost the
// base its unions: every write publishes a new View, whose first query per
// alternation merges the base union into a fresh View entry, and in one LRU
// the base unions -- touched only when a View misses -- would be older than
// the previous View's entries, so they would be what made room. Every write
// would then rebuild them from scratch. Split, a new View's entries evict
// only View entries, the stale previous View's first, and the base unions
// stay put.
//
// Builds run outside the lock: two readers missing on the same key at once
// may both build it, and the second insert returns the first one's slice.
// That costs a duplicated build, never a wrong answer, and keeps a large
// build from stalling every other lookup on the snapshot behind it.
type endpointCache struct {
	mu      sync.Mutex
	entries map[endpointCacheKey]*list.Element
	halves  [2]endpointCacheHalf // [0] base unions, [1] Views' merged results
}

type endpointCacheHalf struct {
	capBytes int64
	used     int64
	order    list.List // of *endpointCacheEntry, most recently used first
}

// endpointCacheKey names one memoized set. view is zero for a base
// snapshot's own union, and a View's id (see View.id) for that View's merged
// base-plus-delta result; set is unionKey's encoding of the kind set and
// direction.
type endpointCacheKey struct {
	view uint64
	set  string
}

// half returns the index of the half key's entry lives in.
func (k endpointCacheKey) half() int {
	if k.view == 0 {
		return 0
	}
	return 1
}

type endpointCacheEntry struct {
	key   endpointCacheKey
	ids   []NodeID
	bytes int64
}

// newEndpointCache returns a memo bounded at capBytes in all, half of it for
// each kind of entry.
func newEndpointCache(capBytes int64) *endpointCache {
	c := &endpointCache{entries: make(map[endpointCacheKey]*list.Element)}
	c.halves[0].capBytes = capBytes / 2
	c.halves[1].capBytes = capBytes - capBytes/2
	return c
}

// get returns the memoized set for key, marking it most recently used.
func (c *endpointCache) get(key endpointCacheKey) ([]NodeID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	c.halves[key.half()].order.MoveToFront(el)
	return el.Value.(*endpointCacheEntry).ids, true
}

// put memoizes ids under key, evicting the least recently used entries of
// key's half until it fits its bound, and returns the slice callers should
// use: ids itself, or the set an earlier put already stored for key. A set
// too large to fit even in an empty half is returned without being stored.
func (c *endpointCache) put(key endpointCacheKey, ids []NodeID) []NodeID {
	// A slice with spare capacity retains all of it; store an exact copy so
	// the bound counts what is actually held.
	if cap(ids)-len(ids) > len(ids)/8 {
		ids = append(make([]NodeID, 0, len(ids)), ids...)
	}
	cost := endpointCacheCost(cap(ids), len(key.set))

	c.mu.Lock()
	defer c.mu.Unlock()
	h := &c.halves[key.half()]
	if el, ok := c.entries[key]; ok {
		h.order.MoveToFront(el)
		return el.Value.(*endpointCacheEntry).ids
	}
	if cost > h.capBytes {
		return ids
	}
	for h.used+cost > h.capBytes {
		oldest := h.order.Back()
		e := oldest.Value.(*endpointCacheEntry)
		h.order.Remove(oldest)
		delete(c.entries, e.key)
		h.used -= e.bytes
	}
	c.entries[key] = h.order.PushFront(&endpointCacheEntry{key: key, ids: ids, bytes: cost})
	h.used += cost
	return ids
}

// retained reports the bytes the memo currently charges itself, both halves.
func (c *endpointCache) retained() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.halves[0].used + c.halves[1].used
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
