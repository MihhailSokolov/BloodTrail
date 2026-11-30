// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"encoding/json"
	"fmt"
)

// validateSnapshotStructure checks the structural invariants every reader of
// a Snapshot relies on, and which nothing in the wire format itself
// guarantees. ReadSnapshotFile runs it after the CRC32 trailer has verified
// the bytes and before finalizeDerived touches them.
//
// The CRC is a corruption checksum, not a structural check: it proves the
// file is the one that was written, not that the numbers in it describe a
// graph. A file whose bytes were edited and whose CRC was recomputed -- or
// one produced by a future writer with a different idea of the layout --
// otherwise reaches code that indexes straight into these arrays. Two of
// those paths are memory-unsafe rather than merely wrong:
//
//   - PropStore.stringAt hands a property's (ref, len) to unsafe.String,
//     which does not bounds-check the length. A too-large len yields a
//     string aliasing whatever heap follows the arena -- silently serving
//     out-of-bounds memory as a property value, or crashing outright.
//   - An entry's prop is used unchecked as p.names[e.prop] by NodeMap, so
//     an out-of-range id panics on the request path, far from the load that
//     accepted it.
//
// The rest (offsets that do not start at zero, run backwards, or do not end
// at the array they index; targets or edge indices out of range) would panic
// or silently answer the wrong node, on whichever query first happened to
// touch that slot.
//
// Values in range are not enough on their own, because the arrays must also
// agree with each other. The reverse CSR must describe exactly the forward
// CSR's edges, or InEdges hands out the wrong source or kind for an edge;
// edgeIDPerm must list the forward slots in ascending edge-id order, or
// EdgeByID, which binary-searches it, misses edges that exist; and a list or
// object value's bytes must be JSON of that shape, or decoding them panics on
// the request path. validateEdgeAgreement and validatePropStore check these,
// each in one pass over the arrays (and the arena) it covers.
//
// Every violation is reported as ErrCorrupt, so boot treats such a file the
// way it treats any other unusable one: reject it and rebuild from
// PostgreSQL.
func validateSnapshotStructure(s *Snapshot) error {
	n := len(s.GraphIDs)
	e := len(s.OutTargets)

	for _, c := range []struct {
		name string
		got  int
		want int
	}{
		{"OutKinds", len(s.OutKinds), e},
		{"OutEdgeIDs", len(s.OutEdgeIDs), e},
		{"InTargets", len(s.InTargets), e},
		{"InKinds", len(s.InKinds), e},
		{"InEdgeIdx", len(s.InEdgeIdx), e},
		{"edgeIDPerm", len(s.edgeIDPerm), e},
		{"OutOffsets", len(s.OutOffsets), n + 1},
		{"InOffsets", len(s.InOffsets), n + 1},
		{"KindOffsets", len(s.KindOffsets), n + 1},
	} {
		if c.got != c.want {
			return fmt.Errorf("%w: %s has %d entries, want %d", ErrCorrupt, c.name, c.got, c.want)
		}
	}

	if err := validateOffsets64("OutOffsets", s.OutOffsets, e); err != nil {
		return err
	}
	if err := validateOffsets64("InOffsets", s.InOffsets, e); err != nil {
		return err
	}
	if err := validateOffsets32("KindOffsets", s.KindOffsets, len(s.NodeKinds)); err != nil {
		return err
	}

	// Dense ids are assigned in ascending database-id order, and both
	// Snapshot.Dense (through idIndex) and every caller that relies on
	// "dense ascending == database-id ascending" -- traverse's result
	// ordering among them -- depend on it. Equal ids would additionally
	// collapse two dense nodes onto one idIndex entry.
	for i := 1; i < n; i++ {
		if s.GraphIDs[i] <= s.GraphIDs[i-1] {
			return fmt.Errorf("%w: GraphIDs not strictly ascending at %d (%d after %d)", ErrCorrupt, i, s.GraphIDs[i], s.GraphIDs[i-1])
		}
	}

	for i, t := range s.OutTargets {
		if int(t) >= n {
			return fmt.Errorf("%w: OutTargets[%d] = %d, out of range for %d nodes", ErrCorrupt, i, t, n)
		}
	}
	for i, t := range s.InTargets {
		if int(t) >= n {
			return fmt.Errorf("%w: InTargets[%d] = %d, out of range for %d nodes", ErrCorrupt, i, t, n)
		}
	}
	for i, idx := range s.InEdgeIdx {
		if int(idx) >= e {
			return fmt.Errorf("%w: InEdgeIdx[%d] = %d, out of range for %d edges", ErrCorrupt, i, idx, e)
		}
	}
	for i, idx := range s.edgeIDPerm {
		if int(idx) >= e {
			return fmt.Errorf("%w: edgeIDPerm[%d] = %d, out of range for %d edges", ErrCorrupt, i, idx, e)
		}
	}

	if err := validateEdgeAgreement(s); err != nil {
		return err
	}
	return validatePropStore(s.Props, n)
}

// validateEdgeAgreement checks that the arrays describing edges agree with
// each other, once each is known to be in range.
//
// The reverse CSR: every forward edge is named by exactly one reverse slot,
// and that slot sits in its target's section and repeats its source and
// kind. A slot names its edge by forward index (InEdgeIdx), so "exactly one"
// is a bit per edge, and "repeats its source" is a range test -- the forward
// index must fall inside the claimed source's own forward section -- with no
// search. Together these make the reverse arrays a re-indexing of the forward
// ones, which is all InEdges and every backward traversal assume.
//
// edgeIDPerm: database edge ids strictly ascending in permutation order. That
// is what EdgeByID's binary search needs, and it also makes the permutation a
// permutation -- a repeated slot would repeat an id -- and the edge ids
// unique, which PostgreSQL's primary key guarantees for every file this
// package writes.
func validateEdgeAgreement(s *Snapshot) error {
	n := len(s.GraphIDs)
	named := NewBitset(len(s.InEdgeIdx))
	for t := 0; t < n; t++ {
		for i := s.InOffsets[t]; i < s.InOffsets[t+1]; i++ {
			f := s.InEdgeIdx[i]
			if named.Has(f) {
				return fmt.Errorf("%w: reverse slot %d names forward edge %d, which another reverse slot already names", ErrCorrupt, i, f)
			}
			named.Set(f)
			if s.OutTargets[f] != NodeID(t) {
				return fmt.Errorf("%w: reverse slot %d sits under node %d, but forward edge %d points at node %d", ErrCorrupt, i, t, f, s.OutTargets[f])
			}
			if s.InKinds[i] != s.OutKinds[f] {
				return fmt.Errorf("%w: reverse slot %d has kind %d, but forward edge %d has kind %d", ErrCorrupt, i, s.InKinds[i], f, s.OutKinds[f])
			}
			if src := s.InTargets[i]; uint64(f) < s.OutOffsets[src] || uint64(f) >= s.OutOffsets[src+1] {
				return fmt.Errorf("%w: reverse slot %d claims source %d, but forward edge %d is not one of its edges", ErrCorrupt, i, src, f)
			}
		}
	}

	for i := 1; i < len(s.edgeIDPerm); i++ {
		prev, cur := s.OutEdgeIDs[s.edgeIDPerm[i-1]], s.OutEdgeIDs[s.edgeIDPerm[i]]
		if cur <= prev {
			return fmt.Errorf("%w: edgeIDPerm is not in strictly ascending edge-id order at %d (%d after %d)", ErrCorrupt, i, cur, prev)
		}
	}
	return nil
}

// validatePropStore is the half of the structural check that guards memory
// safety: an entry's arena slice is handed to unsafe.String, and its prop id
// indexes the name table directly. It also checks what property lookups
// depend on beyond safety: that each name is registered once, and that a
// node's entries ascend by property id.
func validatePropStore(p *PropStore, n int) error {
	if p == nil {
		return fmt.Errorf("%w: property store missing", ErrCorrupt)
	}
	if len(p.nodeOffsets) != n+1 {
		return fmt.Errorf("%w: property nodeOffsets has %d entries, want %d", ErrCorrupt, len(p.nodeOffsets), n+1)
	}
	if err := validateOffsets32("property nodeOffsets", p.nodeOffsets, len(p.entries)); err != nil {
		return err
	}

	// Property names are unique. finalizePropStore (builder.go) builds the
	// name->PropID map by assigning each name its own index, so a repeated
	// name keeps only the LAST index: every value stored under the earlier
	// id stays reachable by id, from the node's own entries, but not by
	// name -- so IDByName (and View.PropIDByName, and every filter and
	// index built on it) answers with the later id, and a node carrying the
	// earlier one reads as not carrying that property at all. Every writer
	// interns each name once, so only an edited or forged file repeats one.
	// One pass, one map of the names, which finalizePropStore is about to
	// build anyway.
	firstByName := make(map[string]int, len(p.names))
	for i, name := range p.names {
		if first, dup := firstByName[name]; dup {
			return fmt.Errorf("%w: property name %q is registered twice, as ids %d and %d", ErrCorrupt, name, first, i)
		}
		firstByName[name] = i
	}

	// A list or object value is stored as its JSON text and decoded on every
	// read, by decoders that treat a failure as this package's own invariant
	// broken -- PropStore.decode panics. So the text must be valid JSON, and
	// of the shape its kind names: an array's text decoded into a list is an
	// error for an object, and the reverse. Every writer appends each value's
	// bytes separately, so these entries' spans never overlap and their
	// lengths sum to at most the arena's; a file whose spans add up to more
	// is refused rather than validated, which keeps this pass linear in the
	// arena even for a forged file pointing every entry at one large span.
	var jsonBytes uint64
	arenaLen := uint64(len(p.arena))
	names := len(p.names)
	for i, entry := range p.entries {
		if int(entry.prop) >= names {
			return fmt.Errorf("%w: property entry %d names id %d, but only %d names are registered", ErrCorrupt, i, entry.prop, names)
		}
		switch entry.kind {
		case propKindString, propKindArray, propKindObject:
			if uint64(entry.ref)+uint64(entry.len) > arenaLen {
				return fmt.Errorf("%w: property entry %d spans arena bytes [%d,%d) of %d", ErrCorrupt, i, entry.ref, uint64(entry.ref)+uint64(entry.len), arenaLen)
			}
			if entry.kind == propKindString {
				break
			}
			jsonBytes += uint64(entry.len)
			if jsonBytes > arenaLen {
				return fmt.Errorf("%w: list and object values span %d arena bytes or more, but the arena holds %d", ErrCorrupt, jsonBytes, arenaLen)
			}
			if err := validateJSONValue(p.arena[entry.ref:entry.ref+entry.len], entry.kind); err != nil {
				return fmt.Errorf("%w: property entry %d: %v", ErrCorrupt, i, err)
			}
		case propKindNull, propKindFalse, propKindTrue, propKindNumber, propKindNumberNonCanonical:
			// Value kinds carried inline; no arena reference to check.
		default:
			return fmt.Errorf("%w: property entry %d has unknown kind %d", ErrCorrupt, i, entry.kind)
		}
	}

	// A node's entries ascend strictly by property id. PropStore.Value
	// binary-searches them, so an entry out of order makes a property the
	// node carries read as absent -- in every filter on it, and in the
	// objectid index finalizeDerived builds -- and a repeated id leaves one
	// of two values unreachable. Every writer sorts a node's entries, and a
	// jsonb bag cannot repeat a key, so only an edited file breaks this. One
	// sequential pass over the entries.
	for node := 0; node < n; node++ {
		lo, hi := p.nodeOffsets[node], p.nodeOffsets[node+1]
		for i := lo + 1; i < hi; i++ {
			if p.entries[i].prop <= p.entries[i-1].prop {
				return fmt.Errorf("%w: node %d's property entries are out of property-id order (%d after %d)", ErrCorrupt, node, p.entries[i].prop, p.entries[i-1].prop)
			}
		}
	}
	return nil
}

// validateJSONValue checks that raw is one JSON value of the shape kind
// names: an array for propKindArray, an object for propKindObject.
func validateJSONValue(raw []byte, kind uint8) error {
	open, what := byte('['), "list"
	if kind == propKindObject {
		open, what = '{', "object"
	}
	i := 0
	for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\n' || raw[i] == '\r') {
		i++
	}
	if i == len(raw) || raw[i] != open {
		return fmt.Errorf("%s value's bytes are not a JSON %s", what, what)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s value's bytes are not valid JSON", what)
	}
	return nil
}

// validateOffsets64 checks one CSR offset array: it must start at zero, never
// run backwards, and end exactly at the length of the array it indexes.
func validateOffsets64(name string, offsets []uint64, indexed int) error {
	if len(offsets) == 0 {
		return fmt.Errorf("%w: %s is empty", ErrCorrupt, name)
	}
	if offsets[0] != 0 {
		return fmt.Errorf("%w: %s starts at %d, not 0", ErrCorrupt, name, offsets[0])
	}
	for i := 1; i < len(offsets); i++ {
		if offsets[i] < offsets[i-1] {
			return fmt.Errorf("%w: %s runs backwards at %d (%d after %d)", ErrCorrupt, name, i, offsets[i], offsets[i-1])
		}
	}
	if last := offsets[len(offsets)-1]; last != uint64(indexed) {
		return fmt.Errorf("%w: %s ends at %d, but it indexes %d entries", ErrCorrupt, name, last, indexed)
	}
	return nil
}

// validateOffsets32 is validateOffsets64 for the uint32-wide offset arrays.
func validateOffsets32(name string, offsets []uint32, indexed int) error {
	if len(offsets) == 0 {
		return fmt.Errorf("%w: %s is empty", ErrCorrupt, name)
	}
	if offsets[0] != 0 {
		return fmt.Errorf("%w: %s starts at %d, not 0", ErrCorrupt, name, offsets[0])
	}
	for i := 1; i < len(offsets); i++ {
		if offsets[i] < offsets[i-1] {
			return fmt.Errorf("%w: %s runs backwards at %d (%d after %d)", ErrCorrupt, name, i, offsets[i], offsets[i-1])
		}
	}
	if last := offsets[len(offsets)-1]; last != uint32(indexed) {
		return fmt.Errorf("%w: %s ends at %d, but it indexes %d entries", ErrCorrupt, name, last, indexed)
	}
	return nil
}
