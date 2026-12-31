// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"encoding/binary"
	"encoding/json"
	"hash/maphash"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
)

// valueIndex is one property's EXACT-match postings: the nodes carrying each
// distinct value, and -- when the value is a list -- the nodes carrying each
// distinct element.
//
// This is the index PostgreSQL does not have. BloodHound's schema indexes
// `node` only by kind_ids and id; `properties` carries no index at all, not
// GIN, not trigram. So a predicate like
//
//	MATCH (u:Base) WHERE 'RC4-HMAC-MD5' IN u.supportedencryptiontypes
//
// is a sequential scan for pg over every Base node in the graph, and it was a
// scan here too -- the string index covers ordered STRING comparisons, and
// neither a list membership nor a boolean equality is one. Indexing them
// turns the scan into a lookup, which is how this engine gets to be faster
// rather than merely equal on the shapes pg has no answer for.
//
// Only exact matching is offered, deliberately. Ordered comparisons on
// strings already have stringIndex, and an ordered index over mixed-type
// property values would have to reproduce PostgreSQL's jsonb type ordering
// to be useful for anything but equality.
type valueIndex struct {
	prop PropID

	// scalar holds the nodes carrying each value; element does the same for
	// each member of a list value. A node with a list value appears in
	// element once per distinct member and not in scalar at all.
	scalar  postings
	element postings

	// nonString: some node carries the property as a scalar other than a
	// string, a JSON null included.
	nonString bool

	// mixedOnce guards mixed, which runs of scalar hold more than one
	// distinct string -- see mixedRuns.
	mixedOnce sync.Once
	mixed     map[int]struct{}
}

// postings lists the nodes carrying each of a set of values, packed: the
// values' hashes ascending, and per hash one run of ascending node ids.
//
// The value itself is not kept. The property store already holds it, and a
// map from value to nodes held its key a second time, beside a slice and a
// map slot per value: 134 MB for the names of a million nodes, more than
// their text. This takes 4 bytes per node listed and 8 per distinct value.
//
// Two values can share a hash, so a run is a SUPERSET of the nodes carrying
// the value looked up, by about one in four billion per distinct value of the
// property. It is never short, and every caller re-verifies what a candidate
// source returns. The hash is seeded per process (valueSeed), so nobody can
// choose values that collide.
type postings struct {
	hashes []uint32
	starts []uint32 // len(hashes)+1; hashes[i]'s run is nodes[starts[i]:starts[i+1]]
	nodes  []NodeID
}

// newPostings packs entries, each a value's hash in its upper half and the
// id of a node carrying that value in its lower. They must come in ascending
// order of node, no two of them equal, and are used up.
func newPostings(entries []uint64) postings {
	if len(entries) == 0 {
		return postings{}
	}
	entries = sortedByHash(entries)
	distinct := 1
	for i := 1; i < len(entries); i++ {
		if entries[i]>>32 != entries[i-1]>>32 {
			distinct++
		}
	}
	p := postings{
		hashes: make([]uint32, 0, distinct),
		starts: make([]uint32, 0, distinct+1),
		nodes:  make([]NodeID, len(entries)),
	}
	for i, e := range entries {
		if i == 0 || e>>32 != entries[i-1]>>32 {
			p.hashes = append(p.hashes, uint32(e>>32))
			p.starts = append(p.starts, uint32(i))
		}
		p.nodes[i] = NodeID(e)
	}
	p.starts = append(p.starts, uint32(len(entries)))
	return p
}

// sortedByHash returns entries ordered by their upper halves, equal ones
// staying in the order they came in: a radix sort, a byte at a time. The
// result may share entries' storage, and entries is overwritten.
//
// A comparison sort knows nothing of the order the entries already have. It
// made the index of a property with a handful of values, over a million
// nodes, three times as slow to build as the map it replaces.
func sortedByHash(entries []uint64) []uint64 {
	from, to := entries, make([]uint64, len(entries))
	for shift := 32; shift < 64; shift += 8 {
		var next [257]int // next[b+1] counts byte b, then next[b] is where its next entry goes
		for _, e := range from {
			next[int(uint8(e>>shift))+1]++
		}
		for b := 1; b < len(next); b++ {
			next[b] += next[b-1]
		}
		for _, e := range from {
			b := uint8(e >> shift)
			to[next[b]] = e
			next[b]++
		}
		from, to = to, from
	}
	return from
}

// run returns the i'th run of node ids: read-only, shared with every caller.
func (p *postings) run(i int) []NodeID {
	return p.nodes[p.starts[i]:p.starts[i+1]:p.starts[i+1]]
}

// of returns the nodes carrying a value of the given hash, nil when none do.
func (p *postings) of(hash uint32) []NodeID {
	i, ok := slices.BinarySearch(p.hashes, hash)
	if !ok {
		return nil
	}
	return p.run(i)
}

func (p *postings) bytes() int64 {
	return int64(len(p.hashes)+len(p.starts))*bytesPerUint32 + int64(len(p.nodes))*bytesPerNodeID
}

// side returns the postings a lookup reads: element's for list membership,
// scalar's for equality.
func (idx *valueIndex) side(element bool) *postings {
	if element {
		return &idx.element
	}
	return &idx.scalar
}

// valueKey encodes v canonically, matching the equality this package's
// callers actually apply (interpret's jsonbEqual: numbers compare as float64,
// a type mismatch is a definite false, JSON null equals only JSON null).
// ok is false for a composite value, which is not exact-matchable here.
func valueKey(v any) (string, bool) {
	switch val := v.(type) {
	case nil:
		return "z", true
	case bool:
		if val {
			return "b1", true
		}
		return "b0", true
	case float64:
		if val == 0 {
			// -0 and 0 are equal under ==, so they must key identically.
			val = 0
		}
		return "f" + strconv.FormatUint(math.Float64bits(val), 16), true
	case string:
		return "s" + val, true
	default:
		return "", false
	}
}

// valueSeed and textSeed key the hashes postings are stored under: textSeed a
// string's, valueSeed every other scalar's, so the two never meet by design.
var valueSeed, textSeed = maphash.MakeSeed(), maphash.MakeSeed()

// valueHash hashes v so that two values share a hash whenever valueKey gives
// them one key. ok is false for a composite value, as valueKey's is.
func valueHash(v any) (uint32, bool) {
	switch val := v.(type) {
	case nil:
		return scalarHash('z', 0), true
	case bool:
		return boolHash(val), true
	case float64:
		return numberHash(val), true
	case string:
		return uint32(maphash.String(textSeed, val)), true
	default:
		return 0, false
	}
}

func scalarHash(tag byte, payload uint64) uint32 {
	var b [9]byte
	b[0] = tag
	binary.LittleEndian.PutUint64(b[1:], payload)
	return uint32(maphash.Bytes(valueSeed, b[:]))
}

func boolHash(b bool) uint32 {
	if b {
		return scalarHash('b', 1)
	}
	return scalarHash('b', 0)
}

func numberHash(f float64) uint32 {
	if f == 0 {
		f = 0 // -0 and 0 are equal under ==, so they must hash identically
	}
	return scalarHash('f', math.Float64bits(f))
}

// buildValueIndex indexes prop's values, or returns nil when the finished
// index would take more than limit bytes -- in which case it stops as soon as
// it knows.
//
// Built straight off the stored entries rather than through PropStore.Value,
// which boxes every value into an `any` and -- for an ARRAY -- runs
// encoding/json over its raw text. One index over a million-node graph would
// be a million allocations and, for a list property, a million JSON parses;
// measured, that was most of a quarter-second landing on whichever query
// happened to touch the property first.
func (s *Snapshot) buildValueIndex(prop PropID, limit int64) *valueIndex {
	idx := &valueIndex{prop: prop}
	// A posting takes bytesPerNodeID whatever it shares its value with, and
	// postings.starts counts them in a uint32.
	most := min(limit/bytesPerNodeID, math.MaxUint32)

	var scalars, elements []uint64 // newPostings' entries
	var hashes []uint32
	n := s.NodeCount()
	for i := 0; i < n; i++ {
		e, ok := s.Props.entry(NodeID(i), prop)
		if !ok {
			continue
		}
		if e.kind == propKindArray {
			// A node appears once per DISTINCT element: `'x' IN n.prop` is a
			// membership test, so repeats in the stored list would otherwise
			// make the same node a repeated candidate, and a candidate
			// source must be a set. Sorting finds them in k log k; comparing
			// every element with every earlier one, as this once did, cost
			// k(k-1)/2 comparisons for one k-element list -- 1.2 s for
			// 40,000 elements.
			hashes = s.Props.arrayElementHashes(hashes[:0], e)
			slices.Sort(hashes)
			for _, h := range slices.Compact(hashes) {
				elements = append(elements, uint64(h)<<32|uint64(i))
			}
		} else if h, ok := s.Props.entryHash(e); ok {
			idx.nonString = idx.nonString || e.kind != propKindString
			scalars = append(scalars, uint64(h)<<32|uint64(i))
		}
		if int64(len(scalars)+len(elements)) > most {
			return nil
		}
	}

	idx.scalar, idx.element = newPostings(scalars), newPostings(elements)
	if idx.cost() > limit {
		return nil
	}
	return idx
}

// mixedRuns returns which of scalar's runs hold more than one distinct
// string, because their hashes are equal: the runs whose first node cannot
// speak for the others. Read once per index, by NodesMatchingString only, and
// only over a property all of whose scalars are strings.
func (idx *valueIndex) mixedRuns(p *PropStore) map[int]struct{} {
	idx.mixedOnce.Do(func() {
		for i := range idx.scalar.hashes {
			ids := idx.scalar.run(i)
			first, _ := p.stringValue(ids[0], idx.prop)
			for _, id := range ids[1:] {
				if s, _ := p.stringValue(id, idx.prop); s != first {
					if idx.mixed == nil {
						idx.mixed = make(map[int]struct{})
					}
					idx.mixed[i] = struct{}{}
					break
				}
			}
		}
	})
	return idx.mixed
}

// NodesWithValueByName returns the nodes whose property `name` is exactly
// val, and whether the question could be answered.
//
// Resolved by NAME, never by a PropID the caller looked up itself: a PropID
// miss means only that the BASE snapshot never interned the property, which
// says nothing about an overlay's delta -- see NodesWithStringByName, which
// documents what reading that miss as "nothing carries it" cost.
//
// The result is a SUPERSET on an overlay, and callers re-verify every
// candidate, exactly as they do for every other candidate source here.
func (v *View) NodesWithValueByName(name string, val any) ([]NodeID, bool) {
	return v.valuePostings(name, val, false)
}

// NodesWithArrayElementByName returns the nodes whose property `name` is a
// list CONTAINING val -- Cypher's `val IN n.name`.
func (v *View) NodesWithArrayElementByName(name string, val any) ([]NodeID, bool) {
	return v.valuePostings(name, val, true)
}

func (v *View) valuePostings(name string, val any, element bool) ([]NodeID, bool) {
	key, keyable := valueKey(val)
	hash, _ := valueHash(val)
	if !keyable {
		return nil, false
	}

	prop, interned := v.PropIDByName(name)
	var base []NodeID
	if interned {
		idx := v.base.valueIndexFor(prop)
		if idx == nil {
			return nil, false
		}
		base = idx.side(element).of(hash)
	} else if !v.Overlay() {
		// The base never saw this property and there is no delta for a node
		// to be hiding in.
		return nil, true
	}

	if !v.Overlay() {
		return base, true
	}
	// Only the delta nodes whose written value IS the one being asked for --
	// see deltaPropPostings for what unioning every touched node cost.
	return unionDeltaTouched(base, v.deltaPropFor(name).exact(key, element)), true
}

// ValuePostingCount is valuePostings' SIZE without materializing it -- what
// the planner asks first, so it can refuse to build a posting list that is
// larger than the candidate source it would replace.
//
// That gate is not an optimization but a requirement: `n.enabled = true`
// matches most of the graph, and copying and delta-unioning a million-id
// posting list per query to then not use it would cost more than the scan it
// was meant to avoid.
func (v *View) ValuePostingCount(name string, val any, element bool) (int, bool) {
	key, keyable := valueKey(val)
	hash, _ := valueHash(val)
	if !keyable {
		return 0, false
	}
	prop, interned := v.PropIDByName(name)
	n := 0
	if interned {
		idx := v.base.valueIndexFor(prop)
		if idx == nil {
			return 0, false
		}
		n = len(idx.side(element).of(hash))
	} else if !v.Overlay() {
		return 0, true
	}
	if v.Overlay() {
		n += len(v.deltaPropFor(name).exact(key, element))
	}
	return n, true
}

// ValuePopulation reports how many nodes carry prop with an exact-matchable
// value at all -- the size of the source a caller would otherwise scan, used
// to decide whether indexing is worth preferring.
func (v *View) ValuePopulation(name string) (int, bool) {
	prop, interned := v.PropIDByName(name)
	if !interned {
		return 0, false
	}
	idx := v.base.valueIndexFor(prop)
	if idx == nil {
		return 0, false
	}
	total := len(idx.scalar.nodes) + len(idx.element.nodes)
	if v.Overlay() {
		total += v.deltaPropFor(name).count()
	}
	return total, true
}

// entry returns node n's stored value for prop, and whether it has one.
func (p *PropStore) entry(n NodeID, prop PropID) (propEntry, bool) {
	entries := p.entries[p.nodeOffsets[n]:p.nodeOffsets[n+1]]
	i := sort.Search(len(entries), func(i int) bool { return entries[i].prop >= prop })
	if i >= len(entries) || entries[i].prop != prop {
		return propEntry{}, false
	}
	return entries[i], true
}

// entryHash is valueHash of a non-array entry, without boxing it.
func (p *PropStore) entryHash(e propEntry) (uint32, bool) {
	switch e.kind {
	case propKindNull:
		return scalarHash('z', 0), true
	case propKindFalse:
		return boolHash(false), true
	case propKindTrue:
		return boolHash(true), true
	case propKindNumber, propKindNumberNonCanonical:
		return numberHash(e.num), true
	case propKindString:
		return uint32(maphash.String(textSeed, p.stringAt(e.ref, e.len))), true
	default:
		return 0, false
	}
}

// arrayElementHashes appends valueHash of each scalar element of an array
// entry to dst.
//
// A flat array of plain scalars -- which is what BloodHound's list properties
// are -- is read straight out of the arena text. Anything else (an escape
// sequence, a nested array or object) falls back to encoding/json, so the
// fast scanner never has to be right about the hard cases.
func (p *PropStore) arrayElementHashes(dst []uint32, e propEntry) []uint32 {
	raw := p.arena[e.ref : e.ref+e.len]
	if hashes, _, ok := scanFlatArray(dst, raw); ok {
		return hashes
	}
	var v []any
	if err := json.Unmarshal(raw, &v); err != nil {
		return dst
	}
	for _, el := range v {
		if h, ok := valueHash(el); ok {
			dst = append(dst, h)
		}
	}
	return dst
}

// scanFlatArray reads a JSON array of plain scalars, appending valueHash of
// each to dst and reporting whether all of them are strings. ok is false for
// anything it is not certain of, so the caller can fall back.
func scanFlatArray(dst []uint32, raw []byte) (hashes []uint32, stringsOnly, ok bool) {
	stringsOnly = true
	i := 0
	skipSpace := func() {
		for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\n' || raw[i] == '\r') {
			i++
		}
	}
	skipSpace()
	if i >= len(raw) || raw[i] != '[' {
		return dst, false, false
	}
	i++
	for {
		skipSpace()
		if i >= len(raw) {
			return dst, false, false
		}
		if raw[i] == ']' {
			return dst, stringsOnly, true
		}
		switch raw[i] {
		case '"':
			i++
			start := i
			for i < len(raw) && raw[i] != '"' {
				if raw[i] == '\\' {
					return dst, false, false // an escape: let encoding/json decode it
				}
				i++
			}
			if i >= len(raw) {
				return dst, false, false
			}
			dst = append(dst, uint32(maphash.Bytes(textSeed, raw[start:i])))
			i++
		case '[', '{':
			return dst, false, false // nested: not a flat array
		case 't', 'f', 'n':
			stringsOnly = false
			start := i
			for i < len(raw) && raw[i] >= 'a' && raw[i] <= 'z' {
				i++
			}
			switch string(raw[start:i]) {
			case "true":
				dst = append(dst, boolHash(true))
			case "false":
				dst = append(dst, boolHash(false))
			case "null":
				dst = append(dst, scalarHash('z', 0))
			default:
				return dst, false, false
			}
		default:
			stringsOnly = false
			start := i
			for i < len(raw) && raw[i] != ',' && raw[i] != ']' && raw[i] != ' ' {
				i++
			}
			f, err := strconv.ParseFloat(string(raw[start:i]), 64)
			if err != nil {
				return dst, false, false
			}
			dst = append(dst, numberHash(f))
		}
		skipSpace()
		if i < len(raw) && raw[i] == ',' {
			i++
			continue
		}
		if i < len(raw) && raw[i] == ']' {
			return dst, stringsOnly, true
		}
		return dst, false, false
	}
}

// StringDistinctAtMost reports how many DISTINCT string values property
// `name` takes, GIVING UP as soon as the answer exceeds cap: exact is false
// then, and distinct is meaningless.
//
// It exists so a caller holding an expensive per-row predicate -- a regex,
// which neither this engine nor PostgreSQL has an index for -- can find out
// whether the property is low-cardinality enough to evaluate the predicate
// once per distinct VALUE instead of once per node. BloodHound's
// `operatingsystem` takes a few dozen values across hundreds of thousands of
// computers; its `name` takes one per node and is worth no such treatment.
//
// The cap is what makes it safe to ASK. The obvious implementation reads the
// distinct count off the property's value index -- but building that index
// over a property with a million distinct values, purely to discover it has a
// million distinct values and walk away, cost more than the scan the question
// was meant to avoid: it turned two prebuilt regex queries 2-3x SLOWER at
// plan time. Counting with an early abort walks `name` only as far as cap+1
// distinct values and stops.
//
// ok is false when the base snapshot never interned the property.
func (v *View) StringDistinctAtMost(name string, cap int) (distinct int, exact, ok bool) {
	prop, interned := v.PropIDByName(name)
	if !interned {
		return 0, false, false
	}
	d, e := v.base.stringDistinctAtMost(prop, cap)
	return d, e, true
}

// stringDistinctAtMost counts prop's distinct string values up to cap.
//
// BOTH outcomes are memoized, which matters as much as the early abort. An
// exact count is reusable directly; a giving-up answer is recorded as a LOWER
// BOUND, so a later question with a cap at or below it is answered from the
// bound instead of walking the property again. Without that, every regex
// query against a high-cardinality property re-walked it to re-discover the
// same refusal -- measured at ~14ms per query on `name` over the benchmark
// graph's users, which is most of what the abort was introduced to save.
func (s *Snapshot) stringDistinctAtMost(prop PropID, cap int) (int, bool) {
	if cap < 0 {
		return 0, false
	}
	s.distinctMu.Lock()
	if got, ok := s.distinctCount[prop]; ok {
		s.distinctMu.Unlock()
		// An earlier question with a larger cap may have finished a count
		// this one would have given up on.
		return got, got <= cap
	}
	if lower, ok := s.distinctAtLeast[prop]; ok && lower > cap {
		// Already known to hold more distinct values than this cap allows.
		s.distinctMu.Unlock()
		return 0, false
	}
	s.distinctMu.Unlock()

	idx := s.stringIndexFor(prop)
	if idx == nil {
		return 0, false
	}
	seen := make(map[string]struct{})
	for _, id := range idx.present {
		str, ok := s.Props.stringValue(id, prop)
		if !ok {
			continue
		}
		if _, dup := seen[str]; dup {
			continue
		}
		seen[str] = struct{}{}
		if len(seen) > cap {
			s.distinctMu.Lock()
			if s.distinctAtLeast == nil {
				s.distinctAtLeast = make(map[PropID]int)
			}
			if len(seen) > s.distinctAtLeast[prop] {
				s.distinctAtLeast[prop] = len(seen)
			}
			s.distinctMu.Unlock()
			return 0, false
		}
	}

	s.distinctMu.Lock()
	if s.distinctCount == nil {
		s.distinctCount = make(map[PropID]int)
	}
	s.distinctCount[prop] = len(seen)
	s.distinctMu.Unlock()
	return len(seen), true
}

// NodesMatchingString returns every node whose string value for `name`
// satisfies match, by evaluating match ONCE PER DISTINCT VALUE and unioning
// the postings of those that pass.
//
// This is the index PostgreSQL does not have, applied to the predicate it
// most needs one for. `MATCH (c:Computer) WHERE c.operatingsystem =~
// '(?i).*Windows.* (2000|2003|...)'` is a sequential scan for pg over every
// Computer in the graph, running its regex engine once per row; the same
// question asked of the distinct values is a few dozen evaluations plus a
// union of posting lists, whatever the graph's size.
//
// The result is a SUPERSET on an overlay and callers re-verify every
// candidate, exactly as for every other candidate source here: base postings
// are returned whole because a segment may have changed the value behind one,
// and the delta's own string entries are evaluated individually and added.
func (v *View) NodesMatchingString(name string, match func(string) bool) ([]NodeID, bool) {
	prop, interned := v.PropIDByName(name)
	var out []NodeID
	if interned {
		// A LIST value is not in idx.scalar at all -- and `->>` renders it as
		// its JSON text, which the pattern may well match -- so its presence
		// refuses the question just as a non-string scalar does below. So
		// does any value the index could not key (an object). Asked before
		// the index is built, so a refusal does not pay for one.
		if shape, ok := v.base.valueShapeFor(prop); !ok || shape.nonString {
			return nil, false
		}
		idx := v.base.valueIndexFor(prop)
		if idx == nil || idx.nonString {
			// Past the valueShape check above, only a stored JSON null can
			// set the flag. It extracts to SQL NULL and matches no text
			// predicate, so refusing is merely conservative -- the delta
			// side, which asks valueShape's flag alone, lets one through. Any
			// other non-string would be the case the check exists for:
			// interpret declines a string predicate over it, and an index
			// that skipped it would serve a SHORT answer.
			return nil, false
		}
		mixed := idx.mixedRuns(v.base.Props)
		for i := range idx.scalar.hashes {
			ids := idx.scalar.run(i)
			if _, several := mixed[i]; several {
				for _, id := range ids {
					if s, _ := v.base.Props.stringValue(id, prop); match(s) {
						out = append(out, id)
					}
				}
			} else if s, _ := v.base.Props.stringValue(ids[0], prop); match(s) {
				out = append(out, ids...)
			}
		}
		sort.Slice(out, func(a, b int) bool { return out[a] < out[b] })
		out = dedupeSorted(out)
	} else if !v.Overlay() {
		return nil, true
	}
	if !v.Overlay() {
		return out, true
	}

	d := v.deltaPropFor(name)
	var delta []NodeID
	if d != nil {
		if d.nonString {
			// Same refusal as the base side above, from the same valueShape
			// flag: a delta-written non-string value must reach the per-row
			// evaluation that rejects it. The delta's postings cannot stand
			// in for the flag -- an object has no key there and an empty
			// list no element -- and reading them instead let exactly those
			// two slip past, and out of the candidate set.
			return nil, false
		}
		for _, e := range d.strings {
			if match(e.s) {
				delta = append(delta, e.id)
			}
		}
	}
	return unionDeltaTouched(out, delta), true
}
