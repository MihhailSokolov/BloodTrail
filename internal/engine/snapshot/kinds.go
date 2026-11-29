// SPDX-License-Identifier: Apache-2.0
package snapshot

import (
	"fmt"
	"slices"
)

// KindTable is a snapshot-owned, bidirectional mapping between database kind
// ids and their string names, built once from the PostgreSQL `kind` table's
// entire contents (a global table, not scoped to any one graph -- see
// LoadSnapshot), or merged from a snapshot file's table and PostgreSQL's
// (MergeNames), and immutable thereafter.
//
// Name lookups are O(1) via a dense slice indexed by KindID; ID lookups are
// O(1) via a map keyed by name, for resolving labels and relationship types
// parsed out of Cypher text.
type KindTable struct {
	names []string // dense, indexed by KindID; "" where no kind occupies that id
	ids   map[string]KindID
}

// NewKindTable builds a KindTable from id->name pairs, such as those scanned
// from the `kind` table. A nil or empty pairs is a valid, empty table.
func NewKindTable(pairs map[KindID]string) *KindTable {
	var maxID KindID
	for id := range pairs {
		if id > maxID {
			maxID = id
		}
	}

	names := make([]string, int(maxID)+1)
	ids := make(map[string]KindID, len(pairs))
	for id, name := range pairs {
		if id >= 0 {
			names[id] = name
		}
		ids[name] = id
	}

	return &KindTable{names: names, ids: ids}
}

// Name returns the name registered for id, and whether one was found.
func (t *KindTable) Name(id KindID) (string, bool) {
	if id < 0 || int(id) >= len(t.names) {
		return "", false
	}
	name := t.names[id]
	if name == "" {
		return "", false
	}
	return name, true
}

// ID returns the KindID registered for name, and whether one was found.
func (t *KindTable) ID(name string) (KindID, bool) {
	id, ok := t.ids[name]
	return id, ok
}

// Len returns the number of kinds registered in the table.
func (t *KindTable) Len() int {
	return len(t.ids)
}

// MergeNames returns a new table holding t's kinds plus every pair in byID
// that t lacks. t itself is never changed: a table is shared by every View
// built on its snapshot.
//
// The merge is append-only, the way PostgreSQL's kind table grows: a kind
// keeps its id for good, so a pair can only add to t, never contradict it.
// A pair that does -- an id t holds under another name, or a name t holds
// under another id -- means the two tables describe different kind ids, and
// MergeNames fails rather than choosing a side. So does byID holding one
// name under two ids, which no kind table can.
func (t *KindTable) MergeNames(byID map[KindID]string) (*KindTable, error) {
	pairs := make(map[KindID]string, len(t.ids)+len(byID))
	ids := make(map[string]KindID, len(t.ids)+len(byID))
	for name, id := range t.ids {
		pairs[id] = name
		ids[name] = id
	}

	// In id order, so the clash an error names does not depend on map order.
	added := make([]KindID, 0, len(byID))
	for id := range byID {
		added = append(added, id)
	}
	slices.Sort(added)

	for _, id := range added {
		name := byID[id]
		if have, ok := pairs[id]; ok {
			if have != name {
				return nil, fmt.Errorf("snapshot: kind id %d is %q in the table but %q in the pairs merged into it", id, have, name)
			}
			continue
		}
		if have, ok := ids[name]; ok {
			return nil, fmt.Errorf("snapshot: kind %q is id %d in the table but id %d in the pairs merged into it", name, have, id)
		}
		pairs[id] = name
		ids[name] = id
	}

	return NewKindTable(pairs), nil
}

// NamesMissingFrom returns, sorted, the names of t's kinds that byID does not
// hold under the same id -- the kinds a table byID describes has lost, or
// never had. Empty when byID holds every kind t does.
func (t *KindTable) NamesMissingFrom(byID map[KindID]string) []string {
	var missing []string
	for name, id := range t.ids {
		if have, ok := byID[id]; !ok || have != name {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	return missing
}

// Approximate per-entry/header byte overheads used by ApproxBytes. These are
// rough, fixed estimates rather than runtime-measured sizes, mirroring the
// approach Snapshot.ApproxBytes takes for its own unexported maps.
const (
	approxKindTableMapEntryBytes = 24 // string key + KindID value + map bucket overhead
	bytesPerSliceHeader          = 24 // slice header: data pointer + len + cap
)

// ApproxBytes estimates the table's resident memory footprint: the sum of
// the registered names' byte lengths, plus a rough per-entry overhead for
// the id->name map and the dense names slice's own header.
func (t *KindTable) ApproxBytes() uint64 {
	var total uint64

	total += bytesPerSliceHeader
	for _, name := range t.names {
		total += uint64(len(name))
	}
	total += uint64(len(t.ids)) * approxKindTableMapEntryBytes

	return total
}
