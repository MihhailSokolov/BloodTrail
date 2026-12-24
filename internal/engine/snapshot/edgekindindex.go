// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"sort"
	"strconv"
	"strings"
)

// edgeKindIndex answers "which nodes have at least one edge of kind k, in
// this direction" -- the access path PostgreSQL has and this engine did not.
//
// BloodHound's own schema indexes `edge` by kind_id alone
// (edge_kind_id_id_start_id_end_id_index), so PostgreSQL answers a query
// anchored on a rare edge kind with a single btree probe. This engine's
// candidate sources knew about node kinds, ids, objectids and property
// values, but nothing about edge kinds, so the shipped "All Global
// Administrators" prebuilt --
//
//	MATCH p = (:AZBase)-[:AZGlobalAdmin*1..]->(:AZTenant) RETURN p LIMIT 1000
//
// seeded its walk from all 84,481 AZBase nodes to find the ONE AZGlobalAdmin
// edge in the graph, and measured 2.7x slower than the database it replaces.
// A node with no admissible outgoing edge cannot start a match, and this is
// what lets the executor skip it without looking.
//
// Endpoints are stored as sorted, deduplicated dense ids rather than as
// bitmaps. The kinds that matter most here are the sparse ones, where a
// bitmap would cost NodeCount()/8 bytes to represent a handful of nodes; a
// slice costs four bytes per node that actually has such an edge, iterates
// in cache order, and is directly usable as a candidate source.
type edgeKindIndex struct {
	out map[KindID][]NodeID
	in  map[KindID][]NodeID

	// unions memoizes the endpoint set of a kind ALTERNATION, which is what
	// the corpus actually asks for: `[:MemberOf|AdminTo*1..3]` names two
	// kinds and the shipped shortest-path prebuilts name upwards of sixty.
	// Recomputing that union per call meant a pass over every endpoint of
	// every named kind, on a hot path the planner and the router both hit
	// several times per query -- hundreds of thousands of nodes' worth of
	// work to answer a question whose answer never changes for an immutable
	// snapshot. The memo is bounded in bytes, in proportion to the node
	// count (see endpointCacheBytes), and it also holds every View's merged
	// base-plus-delta results, so one bound covers both. nil on a View's
	// delta-side index, which memoizes nothing.
	unions *endpointCache
}

// kindSet returns kinds sorted and without repeats, so every spelling of one
// alternation -- reordered, or naming a kind twice -- shares one memo entry
// and one union. The result is read-only; it may be kinds itself.
func kindSet(kinds []KindID) []KindID {
	if len(kinds) == 1 {
		return kinds
	}
	set := append([]KindID(nil), kinds...)
	sort.Slice(set, func(a, b int) bool { return set[a] < set[b] })
	out := set[:1]
	for _, k := range set[1:] {
		if k != out[len(out)-1] {
			out = append(out, k)
		}
	}
	return out
}

// unionKey identifies one alternation-and-direction for the union memo.
// kinds must already be a kindSet.
func unionKey(kinds []KindID, outgoing bool) string {
	var b strings.Builder
	if outgoing {
		b.WriteByte('o')
	} else {
		b.WriteByte('i')
	}
	for _, k := range kinds {
		b.WriteByte(':')
		b.WriteString(strconv.Itoa(int(k)))
	}
	return b.String()
}

// ensureEdgeKindIndex builds the whole index on first use and memoizes it.
//
// One pass over the forward CSR populates EVERY kind at once, deliberately:
// building per-kind on demand would cost a full CSR pass each time, and the
// queries that need this most are the shipped shortest-path prebuilts whose
// relationship lists name upwards of sixty kinds -- sixty passes where one
// does. Building it eagerly at snapshot construction was the other option and
// is what the string index already rejects for its own reasons: this costs
// one pass over the edges either way, so it is paid once on the first query
// that asks rather than on every snapshot rebuild whether or not anything
// asks.
func (s *Snapshot) ensureEdgeKindIndex() *edgeKindIndex {
	s.edgeKindIdxMu.Lock()
	defer s.edgeKindIdxMu.Unlock()
	if s.edgeKindIdx != nil {
		return s.edgeKindIdx
	}

	idx := &edgeKindIndex{
		out:    make(map[KindID][]NodeID),
		in:     make(map[KindID][]NodeID),
		unions: newEndpointCache(endpointCacheBytes(s.NodeCount())),
	}
	n := s.NodeCount()
	for node := 0; node < n; node++ {
		lo, hi := s.OutOffsets[node], s.OutOffsets[node+1]
		for i := lo; i < hi; i++ {
			k := s.OutKinds[i]
			idx.out[k] = appendDistinctTail(idx.out[k], NodeID(node))
			idx.in[k] = append(idx.in[k], s.OutTargets[i])
		}
	}
	// `out` is already ascending and deduplicated by construction (the outer
	// loop walks nodes in order); `in` is populated in target order, so it
	// needs a sort and a dedupe pass of its own. It has held one id per edge
	// up to here, so what is left is copied out at its own size: kept in
	// place, it would hold four bytes per edge for as long as the base lives.
	for k, ids := range idx.in {
		sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
		distinct := dedupeSorted(ids)
		idx.in[k] = make([]NodeID, len(distinct))
		copy(idx.in[k], distinct)
	}

	s.edgeKindIdx = idx
	return idx
}

// appendDistinctTail appends id unless it already sits at the tail. The
// caller walks nodes in ascending order and appends the same node once per
// outgoing edge, so a tail check is all the deduplication that shape needs.
func appendDistinctTail(ids []NodeID, id NodeID) []NodeID {
	if len(ids) > 0 && ids[len(ids)-1] == id {
		return ids
	}
	return append(ids, id)
}

func dedupeSorted(ids []NodeID) []NodeID {
	if len(ids) < 2 {
		return ids
	}
	out := ids[:1]
	for _, id := range ids[1:] {
		if id != out[len(out)-1] {
			out = append(out, id)
		}
	}
	return out
}

// EdgeKindEndpoints returns the dense ids of every node carrying at least one
// edge whose kind is among kinds, in the direction outgoing selects, and
// whether the question could be answered at all.
//
// The returned slice is READ-ONLY and ASCENDING, and the ordering is part of
// the contract, not a coincidence of how it is built: interpret's
// trailCanContinue decides whether a walk may extend past a node by binary
// searching this slice, so an unsorted one does not merely read oddly, it
// answers "absent" for ids that are present.
//
// That is exactly what a plain concatenation did. The overlay result used to
// be "the base's ids minus the delta's, followed by the delta's" -- each half
// ascending, the join not -- and sort.Search over [5 6 7 2] looking for 2
// lands on index 0 and reports it missing. A node whose only admissible edge
// arrived in a delta segment, with a dense id below the base's endpoints, was
// then judged unable to continue; if it also could not be the pattern's own
// endpoint it was dropped outright, and every path through it disappeared
// from a SERVED answer. Live ingest produces precisely that shape, since it
// keeps adding edges to nodes the base snapshot already holds.
//
// ok is false for an EMPTY kinds list -- the "any relationship type" pattern,
// which every node with any edge satisfies and which therefore narrows
// nothing worth the intersection.
//
// The result is a SUPERSET on an overlay: a delta segment can add an edge of
// a kind the base snapshot never carried, so every endpoint of every
// segment-written edge is unioned in without asking whether the base already
// had it. A tombstoned edge is deliberately NOT removed -- a candidate source
// is allowed to be loose and is never allowed to be short, and the caller
// re-verifies every candidate anyway.
//
// Unions and merged results are memoized, in one byte-bounded memo per base
// snapshot (endpointCache) that every View of that base shares, its merged
// results keyed by the View they belong to. A variable-length walk once
// asked for the merged set once per SEED, and on a graph with an overlay
// that meant rebuilding a map of the delta and a fresh slice of the whole
// base set tens of thousands of times for one query. The bound is what makes
// memoizing safe at all: which alternations get asked is up to the query's
// author, and an unbounded memo let one author pin a node-count-sized slice
// per query. A set the memo has evicted is rebuilt on its next request, at
// the cost of one pass over the endpoints involved.
//
// On an overlay the View's own entry is looked up FIRST, and the base union
// is fetched, or built, only when that misses. Fetching it first -- as this
// once did -- refreshed and if need be rebuilt the base union on every
// call, so a wide alternation kept a near-full-size base entry hot beside
// its merged copy, in each direction: on a 4.76-million-node graph the
// shipped AD pathfinding list alone then wanted more than the memo held.
func (v *View) EdgeKindEndpoints(kinds []KindID, outgoing bool) ([]NodeID, bool) {
	if len(kinds) == 0 {
		return nil, false
	}
	idx := v.base.ensureEdgeKindIndex()
	side := idx.out
	if !outgoing {
		side = idx.in
	}

	set := kindSet(kinds)
	if !v.Overlay() {
		if len(set) == 1 {
			return side[set[0]], true
		}
		return idx.unionFor(side, set, unionKey(set, outgoing)), true
	}

	setKey := unionKey(set, outgoing)
	key := endpointCacheKey{view: v.id, set: setKey}
	if got, ok := idx.unions.get(key); ok {
		return got, true
	}
	var base []NodeID
	if len(set) == 1 {
		base = side[set[0]]
	} else {
		base = idx.unionFor(side, set, setKey)
	}
	delta := v.deltaEdgeEndpointsFor(set, outgoing)
	if len(delta) == 0 {
		// The base set, already memoized (or an index list): nothing new to
		// keep.
		return base, true
	}
	if len(base) == 0 && len(set) == 1 {
		// The delta index's own list for the one kind, likewise.
		return delta, true
	}
	return idx.unions.put(key, mergeSortedIDs(base, delta)), true
}

// mergeSortedIDs unions two ASCENDING id slices into one, dropping
// duplicates. Both inputs come from index structures that sort and dedupe
// their own postings, so the union is a linear merge rather than a
// concatenate-and-sort. With one input empty it returns the other itself.
func mergeSortedIDs(a, b []NodeID) []NodeID {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return b
	}
	out := make([]NodeID, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case b[j] < a[i]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

// unionFor returns the endpoint union for a kind alternation of at least two
// kinds, from the memo when it holds one. kinds must be a kindSet, and
// setKey its unionKey for side's direction.
func (idx *edgeKindIndex) unionFor(side map[KindID][]NodeID, kinds []KindID, setKey string) []NodeID {
	key := endpointCacheKey{set: setKey}
	if got, ok := idx.unions.get(key); ok {
		return got
	}
	lists := make([][]NodeID, 0, len(kinds))
	for _, k := range kinds {
		if ids := side[k]; len(ids) > 0 {
			lists = append(lists, ids)
		}
	}
	merged := unionSortedIDs(lists)
	if len(lists) < 2 {
		// nil, or one kind's own index list: nothing new to keep.
		return merged
	}
	return idx.unions.put(key, merged)
}

// EdgeKindEndpointCount is EdgeKindEndpoints' size without materializing the
// union -- what the cost model asks for, once per candidate symbol per query.
func (v *View) EdgeKindEndpointCount(kinds []KindID, outgoing bool) (int, bool) {
	ids, ok := v.EdgeKindEndpoints(kinds, outgoing)
	if !ok {
		return 0, false
	}
	return len(ids), true
}

// deltaEdgeEndpointsFor returns the endpoints, on the requested side, of every
// delta edge of an admissible kind -- the overlay half of EdgeKindEndpoints'
// superset contract.
//
// Served from a per-View index built once, NOT by walking the merged delta
// per call. The walk is O(every edge any segment wrote), and this is asked
// several times per query by the planner and the router; on a live instance
// carrying a few hundred thousand segment entries that turned a query the
// base index answers from one seed into tens of milliseconds of set-building.
// A View is immutable once published, so one pass serves every query against
// it -- the same bargain ensureEdgeKindIndex makes for the base snapshot.
func (v *View) deltaEdgeEndpointsFor(kinds []KindID, outgoing bool) []NodeID {
	idx := v.ensureDeltaEdgeKindIndex()
	if idx == nil {
		return nil
	}
	side := idx.out
	if !outgoing {
		side = idx.in
	}
	if len(kinds) == 1 {
		return side[kinds[0]]
	}
	// Ascending, like the single-kind case: EdgeKindEndpoints merges this
	// against the base set linearly, and its callers binary-search the result.
	lists := make([][]NodeID, 0, len(kinds))
	for _, k := range kinds {
		lists = append(lists, side[k])
	}
	return unionSortedIDs(lists)
}

// ensureDeltaEdgeKindIndex builds this View's delta-side edge-kind endpoint
// index once and memoizes it. nil when there is no delta at all.
func (v *View) ensureDeltaEdgeKindIndex() *edgeKindIndex {
	v.deltaEdgeIdxOnce.Do(func() {
		v.ensureDelta()
		if v.merged == nil {
			return
		}
		idx := &edgeKindIndex{out: make(map[KindID][]NodeID), in: make(map[KindID][]NodeID)}
		dense := func(dbID uint64) (NodeID, bool) {
			if id, ok := v.base.Dense(dbID); ok {
				return id, true
			}
			id, ok := v.pgToVirtual[dbID]
			return id, ok
		}
		v.merged.IterEdges(func(_ uint64, st EdgeSegState) bool {
			if id, ok := dense(st.StartID); ok {
				idx.out[st.Kind] = append(idx.out[st.Kind], id)
			}
			if id, ok := dense(st.EndID); ok {
				idx.in[st.Kind] = append(idx.in[st.Kind], id)
			}
			return true
		})
		for k, ids := range idx.out {
			sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
			idx.out[k] = dedupeSorted(ids)
		}
		for k, ids := range idx.in {
			sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
			idx.in[k] = dedupeSorted(ids)
		}
		v.deltaEdgeIdx = idx
	})
	return v.deltaEdgeIdx
}

// Warm builds the derived read indexes this snapshot can construct without
// knowing which queries will arrive, so no query pays to construct them.
//
// Writes to a BloodHound database are rare and reads are not, which makes the
// write path the right place to absorb this. Without it the cost lands on
// whichever query happens to touch a structure first -- measured at over
// 200ms for one query on the benchmark graph, and paid again after every
// snapshot rebuild and every compaction, because both produce a new base.
//
// Only the edge-kind index is warmed, and the number-spelling facts. The
// index is bounded (one id per node per relationship kind it carries an edge
// of), it is useful to every pattern query rather than to the ones naming a
// particular property, and it is what the anchor cost model consults for
// EVERY step. The facts are one bool per property, derived in one pass over
// the property store, and every property read asks for them
// (View.NumbersCanonical). Property indexes stay lazy: BloodHound collects
// dozens of properties, a deployment queries a handful, and warming all of
// them would spend memory on the rest.
func (s *Snapshot) Warm() {
	s.ensureEdgeKindIndex()
	s.Props.nonCanonicalNumberProp(0)
}
