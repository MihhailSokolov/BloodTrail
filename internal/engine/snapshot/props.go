// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"unicode/utf8"
	"unsafe"
)

// PropID is a dense, interned identifier for a property name, scoped to one
// Snapshot's PropStore (analogous to KindID for kind names).
type PropID uint16

// Property value kinds, stored per entry in propEntry.kind. These mirror
// the JSON value types a PostgreSQL jsonb column round-trips: null, the two
// booleans, number, string, array, and object.
const (
	propKindNull uint8 = iota
	propKindFalse
	propKindTrue
	propKindNumber
	propKindString
	propKindArray
	propKindObject

	// propKindNumberNonCanonical is a number whose stored spelling -- the
	// text PostgreSQL's `->>` returns and every cast of it reads -- is not
	// how this package renders its float64 value (numberSpellingCanonical):
	// 1.0, 2.50, or 9007199254740993, which the float64 holds as
	// 9007199254740992. Its value is still the nearest float64 (num); the
	// spelling is not kept, and the kind exists to mark the property -- see
	// View.NumbersCanonical.
	propKindNumberNonCanonical
)

// propEntry is one property value belonging to one node: which property
// (prop), what kind of JSON value it is (kind), and where its payload
// lives. Scalars that fit in a machine word are stored inline (num for
// numbers; kind alone distinguishes true/false/null). Strings, arrays, and
// objects instead store a byte range [ref, ref+len) into the PropStore's
// shared arena -- for strings, the raw string content; for arrays and
// objects, the raw JSON text, decoded with encoding/json on each access
// (see PropStore.decode).
//
// A node's entries are stored as a contiguous slice (see PropStore.entries
// and nodeOffsets) sorted by prop, so Value can binary-search a single
// node's properties rather than scanning them.
type propEntry struct {
	prop PropID
	kind uint8
	num  float64
	ref  uint32
	len  uint32
}

// PropStore holds every node's property bag in the snapshot, packed into a
// compact columnar form: an interned property-name table, one flat entries
// array (each node's slice sorted by PropID), per-node offsets into it, and
// one shared byte arena backing string and raw-JSON (array/object) values.
// It also carries an exact-match index from the `objectid` property (where
// present and string-valued) to the owning node, since predicates and path
// lookups keyed by objectid are the most common Cypher entry point into a
// BloodHound graph.
//
// A PropStore is built once by Builder.Build and is immutable thereafter,
// which is what makes StringAt-style zero-copy string returns over the
// shared arena safe (see stringAt).
type PropStore struct {
	names []string // dense, indexed by PropID
	ids   map[string]PropID

	entries     []propEntry // all nodes' entries concatenated; each node's slice sorted by prop
	nodeOffsets []uint32    // len NodeCount()+1, into entries

	arena []byte // shared string / raw-JSON byte arena

	// objectIndex maps a string-valued objectid to one node carrying it --
	// the first one encountered during buildPropStore's ascending-NodeID
	// scan. PostgreSQL enforces no uniqueness constraint on objectid, so
	// real BloodHound data can and does contain more than one node sharing
	// the same value; when that happens the colliding value's *complete*
	// node set is additionally recorded in objectIndexDup, and objectIndex
	// keeps just the one arbitrary member for NodeByObjectID's O(1)
	// point-lookup fast path. objectIndexDup is nil (and adds zero memory)
	// whenever every objectid in the snapshot is unique, which is the
	// overwhelming common case.
	objectIndex    map[string]NodeID
	objectIndexDup map[string][]NodeID

	// numberFactsOnce guards nonCanonicalNumber: per PropID, whether any
	// node's value carries a non-canonical number (valueshape.go's
	// nonCanonicalNumberProp), derived in one pass on first use.
	numberFactsOnce    sync.Once
	nonCanonicalNumber []bool
}

// IDByName returns the PropID interned for name, and whether one exists.
func (p *PropStore) IDByName(name string) (PropID, bool) {
	id, ok := p.ids[name]
	return id, ok
}

// Name returns the property name registered for id, or "" if id is out of
// range.
func (p *PropStore) Name(id PropID) string {
	if int(id) >= len(p.names) {
		return ""
	}
	return p.names[id]
}

// Value returns node n's value for property id. The returned any is
// strictly the post-JSON model encoding/json produces by default:
// float64 | string | bool | []any | map[string]any | nil. ok is false only
// when the key is absent from n's bag; a stored JSON null returns (nil,
// true), distinguishable from absence.
func (p *PropStore) Value(n NodeID, id PropID) (any, bool) {
	lo, hi := p.nodeOffsets[n], p.nodeOffsets[n+1]
	entries := p.entries[lo:hi]

	i := sort.Search(len(entries), func(i int) bool { return entries[i].prop >= id })
	if i >= len(entries) || entries[i].prop != id {
		return nil, false
	}
	return p.decode(entries[i]), true
}

// NodeMap returns node n's full property bag as a fresh map on every call,
// suitable for materializing a Cypher node value. It deep-equals what
// json.Unmarshal of the original jsonb bag into a map[string]any would
// produce, including JSON-null keys present with nil values.
func (p *PropStore) NodeMap(n NodeID) map[string]any {
	lo, hi := p.nodeOffsets[n], p.nodeOffsets[n+1]
	entries := p.entries[lo:hi]

	m := make(map[string]any, len(entries))
	for _, e := range entries {
		m[p.names[e.prop]] = p.decode(e)
	}
	return m
}

// nodeMapExact is View.PropNodeMapExact over the base store.
func (p *PropStore) nodeMapExact(n NodeID, decodeJSON func([]byte) (any, error), number func(float64) any) (map[string]any, bool) {
	lo, hi := p.nodeOffsets[n], p.nodeOffsets[n+1]
	return propMapExact(p.entries[lo:hi], p.names, p.arena, p.decode, decodeJSON, number)
}

// propMapExact builds the bag View.PropNodeMapExact describes from one
// node's entries. names and arena are those of the store the entries come
// from, and decode is that store's own decoder, for every value but a list,
// an object, or a number.
func propMapExact(entries []propEntry, names []string, arena []byte, decode func(propEntry) any, decodeJSON func([]byte) (any, error), number func(float64) any) (map[string]any, bool) {
	m := make(map[string]any, len(entries))
	for _, e := range entries {
		switch e.kind {
		case propKindNumberNonCanonical:
			return nil, false
		case propKindNumber:
			m[names[e.prop]] = number(e.num)
		case propKindArray, propKindObject:
			v, err := decodeJSON(arena[e.ref : e.ref+e.len])
			if err != nil {
				return nil, false
			}
			m[names[e.prop]] = v
		default:
			m[names[e.prop]] = decode(e)
		}
	}
	return m, true
}

// NodeByObjectID returns ONE node whose `objectid` property has the exact
// string value v, and whether any match was found. Only nodes whose
// objectid value is a JSON string are indexed; a numeric or otherwise
// non-string objectid never matches.
//
// PostgreSQL enforces no uniqueness constraint on objectid, so more than one
// node can legitimately carry the same value. When that happens,
// NodeByObjectID returns an arbitrary one of them (which one is unspecified
// and must not be relied on) -- it exists purely as an O(1) point-lookup
// convenience for callers that only need *a* witness (e.g. "does this value
// exist at all"). A caller that must not silently drop rows on a duplicate
// -- an anchor scan seeding a candidate set, or a constraint check deciding
// whether a specific node id satisfies an objectid predicate -- must use
// NodesByObjectID instead, which returns every match.
func (p *PropStore) NodeByObjectID(v string) (NodeID, bool) {
	id, ok := p.objectIndex[v]
	return id, ok
}

// NodesByObjectID returns every node whose `objectid` property has the
// exact string value v, and whether any match was found. In the common
// case (v is unique or absent) this costs no more than NodeByObjectID: the
// single match, if any, comes straight from objectIndex with no extra
// lookup or allocation. Only when v collides across more than one node does
// it consult objectIndexDup for the complete set.
func (p *PropStore) NodesByObjectID(v string) ([]NodeID, bool) {
	if dup, ok := p.objectIndexDup[v]; ok {
		return dup, true
	}
	if id, ok := p.objectIndex[v]; ok {
		return []NodeID{id}, true
	}
	return nil, false
}

// decode turns one propEntry into the post-JSON model value Value/NodeMap
// return. Arrays and objects are decoded from their raw JSON arena bytes on
// every call rather than kept resident in decoded form -- this keeps the
// snapshot's steady-state memory to the packed columnar arrays, since
// arrays/objects inside node properties are rare and typically small
// (BloodHound's array-valued properties, e.g. spns/serviceprincipalnames,
// are short lists of strings).
func (p *PropStore) decode(e propEntry) any {
	switch e.kind {
	case propKindNull:
		return nil
	case propKindFalse:
		return false
	case propKindTrue:
		return true
	case propKindNumber, propKindNumberNonCanonical:
		return e.num
	case propKindString:
		return p.stringAt(e.ref, e.len)
	case propKindArray:
		var v []any
		if err := json.Unmarshal(p.arena[e.ref:e.ref+e.len], &v); err != nil {
			// The arena only ever holds valid JSON (see parseNodeProps), so
			// this is a number inside it that no float64 holds -- or, if not
			// that, PropStore's own invariant violated. There is no value to
			// return for either; the serving layer recovers the panic into a
			// decline, and PostgreSQL answers.
			panic(fmt.Sprintf("snapshot: PropStore: array of prop %d does not decode: %s", e.prop, shortText(err.Error())))
		}
		return v
	case propKindObject:
		var v map[string]any
		if err := json.Unmarshal(p.arena[e.ref:e.ref+e.len], &v); err != nil {
			panic(fmt.Sprintf("snapshot: PropStore: object of prop %d does not decode: %s", e.prop, shortText(err.Error())))
		}
		return v
	default:
		return nil
	}
}

// stringAt returns the arena substring [ref, ref+length) as a Go string via
// unsafe.String, aliasing the PropStore's backing arena rather than copying
// it. This is safe only because a PropStore is immutable once Build returns:
// its arena is allocated once and never mutated, appended to, or resized
// afterward, so every string handed out this way remains valid for as long
// as the owning Snapshot (and therefore its arena) is reachable.
func (p *PropStore) stringAt(ref, length uint32) string {
	if length == 0 {
		return ""
	}
	return unsafe.String(&p.arena[ref], length)
}

// Approximate per-entry/per-name-map-entry byte overhead used by
// ApproxBytes. Fixed, non-runtime-measured estimates, in the same spirit as
// Snapshot's and KindTable's own ApproxBytes constants.
const (
	// bytesPerPropEntry is the actual in-memory size of one propEntry
	// (PropID + kind + num + ref + len, with struct padding); computed via
	// unsafe.Sizeof rather than guessed, since propEntry has only
	// fixed-width fields.
	bytesPerPropEntry = uint64(unsafe.Sizeof(propEntry{}))

	approxPropNameMapEntryBytes = 24 // string key + PropID value + map bucket overhead
	approxObjectIndexEntryBytes = 24 // NodeID value + map bucket overhead (key bytes counted via the arena, see below)
)

// ApproxBytes estimates the PropStore's resident memory footprint:
//
//	total = len(arena)                          -- exact: every stored string/raw-JSON byte
//	      + len(entries)      * bytesPerPropEntry -- fixed per-entry overhead
//	      + len(nodeOffsets)  * bytesPerUint32     -- fixed per-node overhead
//	      + sum(len(name) for name in names)       -- interned property names
//	      + len(ids)          * approxPropNameMapEntryBytes
//	      + len(objectIndex)  * approxObjectIndexEntryBytes
//	      + sum(len(ids) for ids in objectIndexDup) * bytesPerUint32 -- dup slots
//
// The objectIndex's string keys are not double-counted: they are produced
// by Value/decode via stringAt, which aliases the arena (see stringAt), so
// their bytes are already counted in len(arena) above -- only the map's own
// per-entry bucket/pointer overhead is added. objectIndexDup is empty (and
// contributes nothing) unless the snapshot actually contains a duplicate
// objectid value; when it does, only the additional NodeIDs beyond the one
// already counted via objectIndex are added, plus the map's own overhead.
func (p *PropStore) ApproxBytes() uint64 {
	var total uint64

	total += uint64(len(p.arena))
	total += uint64(len(p.entries)) * bytesPerPropEntry
	total += uint64(len(p.nodeOffsets)) * bytesPerUint32

	for _, name := range p.names {
		total += uint64(len(name))
	}
	total += uint64(len(p.ids)) * approxPropNameMapEntryBytes

	total += uint64(len(p.objectIndex)) * approxObjectIndexEntryBytes

	total += uint64(len(p.objectIndexDup)) * approxObjectIndexEntryBytes
	for _, ids := range p.objectIndexDup {
		total += uint64(len(ids)) * bytesPerUint32
	}

	return total
}

// parsedProp is one property value from a node's jsonb bag, fully decoded
// and validated by parseNodeProps but not yet committed into a Builder's
// arena or entries array. Keeping parse and commit separate lets AddNode
// validate an entire bag before mutating any Builder state, so a decode
// error leaves the Builder exactly as if AddNode had not been called (see
// Builder.AddNode).
type parsedProp struct {
	name  string
	kind  uint8
	num   float64
	bytes []byte // raw payload for kindString (content) / kindArray / kindObject (raw JSON)
}

// ParsedProps is a node's property bag, already parsed and validated by
// ParseProps, ready to be staged via Builder.AddParsedNode. It carries no
// exported fields: the only thing a caller outside this package can do with
// one is hand it to AddParsedNode.
//
// ParseProps/AddParsedNode exist to split AddNode's two halves -- JSON
// parsing (pure, CPU-bound, safe to run concurrently) and committing into
// the Builder's shared arena/intern table (stateful, must run on one
// goroutine, in strictly ascending databaseID order) -- so a caller loading
// many nodes can parallelize the first half across a worker pool while
// keeping the second on a single, ordered goroutine. See
// internal/engine/load.go's loadNodes for the intended pipeline shape.
type ParsedProps struct {
	parsed []parsedProp
}

// ParseProps parses and validates propsJSON exactly as AddNode does
// internally (see parseNodeProps), without touching any Builder state.
// Unlike AddNode, it is safe to call concurrently from multiple goroutines
// -- it allocates and returns fresh state, touching nothing shared -- which
// is the whole point: pair it with Builder.AddParsedNode to parallelize
// property-bag parsing ahead of Builder's own serial, ordered commit step.
func ParseProps(propsJSON []byte) (ParsedProps, error) {
	parsed, err := parseNodeProps(propsJSON)
	if err != nil {
		return ParsedProps{}, err
	}
	return ParsedProps{parsed: parsed}, nil
}

// parseNodeProps decodes a node's jsonb property bag into parsedProp
// values. propsJSON may be nil, empty or a JSON null, which all mean no
// properties. Malformed JSON is impossible in practice (jsonb guarantees
// valid JSON on the way out of PostgreSQL), but valid jsonb is not always
// something a snapshot can hold: every failure here is a PropertyError.
//
// A number no float64 holds is found here only as a property's own value. One
// inside a list or an object stays in that value's JSON text, and the queries
// that read the value decline (PropStore.decode).
func parseNodeProps(propsJSON []byte) ([]parsedProp, error) {
	if len(propsJSON) == 0 {
		return nil, nil
	}

	var raw map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(propsJSON))
	if err := dec.Decode(&raw); err != nil {
		return nil, propertyBagError(propsJSON, err)
	}

	out := make([]parsedProp, 0, len(raw))
	for name, val := range raw {
		trimmed := bytes.TrimSpace(val)
		pp := parsedProp{name: name}

		if len(trimmed) == 0 {
			pp.kind = propKindNull
			out = append(out, pp)
			continue
		}

		switch trimmed[0] {
		case 'n':
			pp.kind = propKindNull
		case 't':
			pp.kind = propKindTrue
		case 'f':
			pp.kind = propKindFalse
		case '"':
			var s string
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return nil, &PropertyError{problem: fmt.Sprintf("property %q: decode string: %s", shortText(name), shortText(err.Error()))}
			}
			pp.kind = propKindString
			pp.bytes = []byte(s)
		case '[':
			pp.kind = propKindArray
			pp.bytes = trimmed
		case '{':
			pp.kind = propKindObject
			pp.bytes = trimmed
		default:
			var f float64
			if err := json.Unmarshal(trimmed, &f); err != nil {
				return nil, numberPropertyError(name, trimmed)
			}
			pp.kind = propKindNumber
			if !numberSpellingCanonical(trimmed, f) {
				pp.kind = propKindNumberNonCanonical
			}
			pp.num = f
		}
		out = append(out, pp)
	}
	return out, nil
}

// numberSpellingCanonical reports whether a stored JSON number's spelling is
// exactly how this package renders its float64 value f: FormatFloat(f, 'f',
// -1, 64), jsonText's rendering. A jsonb number keeps both its spelling
// (PostgreSQL's `->>` of 1.0 is '1.0', and '1.0'::int8 is an error) and its
// exact value (9007199254740993 stays itself, where the float64 is
// 9007199254740992). Where the renderings agree, the float64 answers every
// comparison, grouping, text rendering and cast of the number as PostgreSQL
// does: the canonical spelling of a float64 is a decimal no other float64
// shares, and parsing it back gives f. The common spelling -- an integer of
// at most 15 digits -- is canonical without rendering anything. PostgreSQL
// never spells a zero with a sign, so "-0" is not canonical either.
func numberSpellingCanonical(text []byte, f float64) bool {
	digits := text
	if len(digits) > 0 && digits[0] == '-' {
		digits = digits[1:]
	}
	if n := len(digits); n > 0 && n <= 15 && (digits[0] != '0' || n == 1) && allDecimalDigits(digits) {
		return len(digits) == len(text) || digits[0] != '0'
	}
	if f == 0 {
		return string(text) == "0"
	}
	return strconv.FormatFloat(f, 'f', -1, 64) == string(text)
}

func allDecimalDigits(b []byte) bool {
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// ErrLimit is wrapped by the error of a snapshot that cannot be built because
// the graph is past what one can address: maxPropID's property names,
// maxPropArena's bytes, or maxRowOffset's property values or kind labels.
// Building it again from the same graph fails the same way.
var ErrLimit = errors.New("the graph is past a limit of the in-memory snapshot")

// PropertyError is the error of a node whose properties PostgreSQL holds and a
// snapshot cannot: a jsonb number is a numeric and can lie outside every
// float64, and a jsonb column holds any JSON value, not only an object. Like
// ErrLimit it is a fact about the graph, not about the attempt: loading the
// same graph again fails the same way, until something rewrites the node.
//
// The number is not rounded to infinity and the property not left out, since
// either would answer queries with something PostgreSQL does not hold.
//
// Its text goes into log lines, so it stays short whatever the row holds: of
// a value only a number is quoted, and that, like the property's name, only
// up to shortText's bound. encoding/json's own errors are not passed on for a
// number, because they quote all of it.
type PropertyError struct{ problem string }

func (e *PropertyError) Error() string { return e.problem }

// propertyBagError is the PropertyError of a property bag that did not decode
// as a JSON object, with encoding/json's reason err.
func propertyBagError(propsJSON []byte, err error) error {
	holds := ""
	if trimmed := bytes.TrimSpace(propsJSON); len(trimmed) > 0 {
		switch c := trimmed[0]; {
		case c == '[':
			holds = "a JSON array"
		case c == '"':
			holds = "a JSON string"
		case c == 't', c == 'f':
			holds = "a JSON boolean"
		case c == '-', c >= '0' && c <= '9':
			holds = "a JSON number"
		}
	}
	if holds == "" {
		return &PropertyError{problem: "the property bag does not decode: " + shortText(err.Error())}
	}
	return &PropertyError{problem: "the property bag is " + holds + ", not an object"}
}

// numberPropertyError is the PropertyError of a property whose number text no
// float64 holds.
func numberPropertyError(name string, text []byte) error {
	return &PropertyError{problem: fmt.Sprintf("property %q holds a number a float64 cannot hold: %s", shortText(name), shortText(string(text)))}
}

// shortText is s for a log line or a panic: whole up to 64 bytes, and past
// that its beginning and its length.
func shortText(s string) string {
	const keep = 64
	if len(s) <= keep {
		return s
	}
	cut := keep
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return fmt.Sprintf("%s... (%d bytes)", s[:cut], len(s))
}

// maxPropID is the largest value PropID (a uint16) can hold, and therefore
// the largest number of distinct property names minus one -- math.MaxUint16
// distinct names (ids 0..maxPropID) is exactly as many as a PropID can ever
// represent.
const maxPropID = math.MaxUint16

// internProp returns the PropID for name, interning it (assigning the next
// dense id) if this is the first time name has been seen by this Builder.
// Returns an error, refusing to intern name at all, if this Builder has
// already interned math.MaxUint16+1 distinct names (PropID's own full
// range): assigning one more would silently wrap PropID(len(b.propNames))
// back to an id already in use, aliasing two entirely different property
// names under the same PropID -- every subsequent Value/NodeMap lookup for
// either name would then read whichever one happened to sort first for a
// given node, a silent correctness corruption, not merely a missing
// feature. A database with more than 65536 distinct property names across
// an entire graph is not something real BloodHound data is expected to
// ever produce, but this Builder had no
// guard against it at all before this fix -- failing loudly here instead
// means Build (and therefore LoadSnapshot) simply refuses the snapshot,
// which leaves the engine with nothing to serve from, so every query
// delegates to PostgreSQL -- this package's and the wider engine's usual
// "reject at build/plan time, delegate" posture, applied one layer
// earlier than usual.
func (b *Builder) internProp(name string) (PropID, error) {
	if id, ok := b.propIDs[name]; ok {
		return id, nil
	}
	if len(b.propNames) > maxPropID {
		return 0, fmt.Errorf("snapshot: internProp: more than %d distinct property names (PropID, a uint16, would wrap): %w", maxPropID+1, ErrLimit)
	}
	if b.propIDs == nil {
		b.propIDs = make(map[string]PropID)
	}
	id := PropID(len(b.propNames))
	b.propNames = append(b.propNames, name)
	b.propIDs[name] = id
	return id, nil
}

// maxPropArena is the largest property arena a snapshot can address.
// propEntry.ref is a uint32, and so is the wire format's field for it, so an
// arena grown past 4 GiB would give every value staged after the boundary a
// wrapped offset pointing at unrelated bytes near the arena's start -- and
// then serve those bytes as the property's value, with no error anywhere.
//
// Refusing to grow past it turns an unaddressable arena into a build
// failure, which the engine answers the way it answers any failed build: by
// leaving the query to PostgreSQL rather than serving something wrong. The
// bound is reachable in principle on a very large graph, since nothing else
// caps the arena (MemoryLimit is checked only after a build, and defaults to
// unlimited).
const maxPropArena = uint64(math.MaxUint32)

// appendPropBytes appends one value's payload to a property arena and
// returns the (ref, len) pair that addresses it, refusing to append at all
// once the result would not fit a uint32 ref. Every arena-backed property
// kind goes through here -- Builder's own staging, Fold's re-staging, and
// SegmentBuilder's -- so the bound is enforced in one place.
func appendPropBytes(arena *[]byte, payload []byte) (ref, length uint32, err error) {
	start := uint64(len(*arena))
	if start+uint64(len(payload)) > maxPropArena {
		return 0, 0, fmt.Errorf("snapshot: property arena would exceed %d bytes (propEntry.ref, a uint32, would wrap): %w", maxPropArena, ErrLimit)
	}
	*arena = append(*arena, payload...)
	return uint32(start), uint32(len(payload)), nil
}

// maxRowOffset is the largest number of property values, and of kind labels,
// a snapshot can hold over all its nodes: PropStore.nodeOffsets and
// Snapshot.KindOffsets count them in a uint32. Past it the offsets would wrap
// and every later node read some other node's row, as with maxPropArena.
const maxRowOffset = uint64(math.MaxUint32)

// nextRowOffset returns the offset that ends a node's row of more entries
// after have earlier ones, or an error once that does not fit. what names the
// entries.
func nextRowOffset(have, more int, what string) (uint32, error) {
	end := uint64(have) + uint64(more)
	if end > maxRowOffset {
		return 0, fmt.Errorf("snapshot: more than %d %s (a row offset, a uint32, would wrap): %w", maxRowOffset, what, ErrLimit)
	}
	return uint32(end), nil
}

// commitNodeProps interns each parsed property's name, appends its payload
// (if any) to the Builder's shared arena, sorts the node's entries by
// PropID, and appends them to the Builder's flat entries/offsets arrays.
// Called only after parseNodeProps has already validated the whole bag, so
// the only way this can now fail is one of the limits ErrLimit lists
// -- and on that error, nothing here has yet been appended to
// b.propEntries/b.propOffsets (entries is a local slice, only committed
// to Builder state once the whole loop succeeds), so the Builder's
// property-storage state is left exactly as it was before this call, the
// same "no partial mutation on error" contract AddNode's own doc promises
// for a parse failure.
func (b *Builder) commitNodeProps(parsed []parsedProp) error {
	end, err := nextRowOffset(len(b.propEntries), len(parsed), "property values")
	if err != nil {
		return err
	}
	entries := make([]propEntry, len(parsed))
	for i, pp := range parsed {
		propID, err := b.internProp(pp.name)
		if err != nil {
			return err
		}
		e := propEntry{prop: propID, kind: pp.kind, num: pp.num}
		switch pp.kind {
		case propKindString, propKindArray, propKindObject:
			ref, length, appendErr := appendPropBytes(&b.propArena, pp.bytes)
			if appendErr != nil {
				return appendErr
			}
			e.ref, e.len = ref, length
		}
		entries[i] = e
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].prop < entries[j].prop })

	b.propEntries = append(b.propEntries, entries...)
	b.propOffsets = append(b.propOffsets, end)
	return nil
}

// buildPropStore copies the Builder's staged property data (copied, not
// aliased, matching how Build copies every other staged slice into the
// Snapshot) into a PropStore whose packed fields -- names, entries,
// nodeOffsets, arena -- are ready, but whose derived fields (ids, the
// name->PropID map; objectIndex/objectIndexDup, the objectid index) are
// not: those are filled in uniformly for every construction path by
// finalizePropStore (see its doc and finalizeDerived's), which Build calls
// right after this.
func (b *Builder) buildPropStore() *PropStore {
	names := append([]string(nil), b.propNames...)
	entries := append([]propEntry(nil), b.propEntries...)
	nodeOffsets := append([]uint32(nil), b.propOffsets...)
	arena := append([]byte(nil), b.propArena...)

	return &PropStore{
		names:       names,
		entries:     entries,
		nodeOffsets: nodeOffsets,
		arena:       arena,
	}
}
