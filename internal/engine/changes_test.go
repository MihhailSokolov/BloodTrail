// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"reflect"
	"testing"

	"github.com/specterops/dawgs/graph"
)

func TestChangeSetEmptyInitially(t *testing.T) {
	var c ChangeSet
	if !c.Empty() {
		t.Fatalf("zero-value ChangeSet.Empty() = false, want true")
	}
	if ok, reasons := c.HasFallback(); ok || reasons != nil {
		t.Fatalf("zero-value ChangeSet.HasFallback() = (%v, %v), want (false, nil)", ok, reasons)
	}
	if got := c.NodeIDs(); got != nil {
		t.Fatalf("NodeIDs() = %v, want nil", got)
	}
	if got := c.NodeObjectIDs(); got != nil {
		t.Fatalf("NodeObjectIDs() = %v, want nil", got)
	}
	if got := c.EdgeIDs(); got != nil {
		t.Fatalf("EdgeIDs() = %v, want nil", got)
	}
	if got := c.EdgeTriples(); got != nil {
		t.Fatalf("EdgeTriples() = %v, want nil", got)
	}
	if got := c.EdgeTriplesByObjectID(); got != nil {
		t.Fatalf("EdgeTriplesByObjectID() = %v, want nil", got)
	}
	if got := c.NodeKindCriteria(); got != nil {
		t.Fatalf("NodeKindCriteria() = %v, want nil", got)
	}
	if got := c.EdgeKindCriteria(); got != nil {
		t.Fatalf("EdgeKindCriteria() = %v, want nil", got)
	}
}

func TestChangeSetRecordNodeIDDedupsAndSorts(t *testing.T) {
	var c ChangeSet
	c.RecordNodeID(graph.ID(5))
	c.RecordNodeID(graph.ID(1))
	c.RecordNodeID(graph.ID(5))

	if c.Empty() {
		t.Fatalf("Empty() = true after RecordNodeID, want false")
	}
	if got, want := c.NodeIDs(), []uint64{1, 5}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeIDs() = %v, want %v", got, want)
	}
}

func TestChangeSetRecordNodeObjectIDDedupsAndSorts(t *testing.T) {
	var c ChangeSet
	c.RecordNodeObjectID("bbb")
	c.RecordNodeObjectID("aaa")
	c.RecordNodeObjectID("bbb")

	if got, want := c.NodeObjectIDs(), []string{"aaa", "bbb"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeObjectIDs() = %v, want %v", got, want)
	}
}

func TestChangeSetRecordEdgeIDDedupsAndSorts(t *testing.T) {
	var c ChangeSet
	c.RecordEdgeID(graph.ID(9))
	c.RecordEdgeID(graph.ID(2))
	c.RecordEdgeID(graph.ID(9))

	if got, want := c.EdgeIDs(), []uint64{2, 9}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EdgeIDs() = %v, want %v", got, want)
	}
}

func TestChangeSetRecordEdgeTripleDedups(t *testing.T) {
	hasSession := graph.StringKind("HasSession")
	adminTo := graph.StringKind("AdminTo")

	var c ChangeSet
	c.RecordEdgeTriple(1, 2, hasSession)
	c.RecordEdgeTriple(1, 2, hasSession) // exact duplicate
	c.RecordEdgeTriple(3, 4, adminTo)

	want := []EdgeTripleRef{
		{Start: 1, End: 2, Kind: hasSession},
		{Start: 3, End: 4, Kind: adminTo},
	}
	if got := c.EdgeTriples(); !reflect.DeepEqual(got, want) {
		t.Fatalf("EdgeTriples() = %+v, want %+v", got, want)
	}
}

func TestChangeSetRecordEdgeTripleByObjectIDDedups(t *testing.T) {
	memberOf := graph.StringKind("MemberOf")

	var c ChangeSet
	c.RecordEdgeTripleByObjectID("s1", "e1", memberOf)
	c.RecordEdgeTripleByObjectID("s1", "e1", memberOf)
	c.RecordEdgeTripleByObjectID("s2", "e2", memberOf)

	want := []EdgeTripleOIDRef{
		{StartOID: "s1", EndOID: "e1", Kind: memberOf},
		{StartOID: "s2", EndOID: "e2", Kind: memberOf},
	}
	if got := c.EdgeTriplesByObjectID(); !reflect.DeepEqual(got, want) {
		t.Fatalf("EdgeTriplesByObjectID() = %+v, want %+v", got, want)
	}
}

func TestChangeSetRecordDeleteNodesByKindsDedupsRegardlessOfOrder(t *testing.T) {
	user := graph.StringKind("User")
	computer := graph.StringKind("Computer")
	base := graph.StringKind("Base")

	var c ChangeSet
	c.RecordDeleteNodesByKinds(graph.Kinds{user, computer}, graph.Kinds{base})
	// Same include set, different slice order -- must still dedup to one
	// entry, since kindsKey sorts before joining.
	c.RecordDeleteNodesByKinds(graph.Kinds{computer, user}, graph.Kinds{base})
	c.RecordDeleteNodesByKinds(graph.Kinds{user}, nil)

	got := c.NodeKindCriteria()
	if len(got) != 2 {
		t.Fatalf("NodeKindCriteria() = %+v, want 2 entries", got)
	}
}

func TestChangeSetRecordDeleteRelationshipsByKindsDedupsRegardlessOfOrder(t *testing.T) {
	hasSession := graph.StringKind("HasSession")
	adminTo := graph.StringKind("AdminTo")

	var c ChangeSet
	c.RecordDeleteRelationshipsByKinds(graph.Kinds{hasSession, adminTo})
	c.RecordDeleteRelationshipsByKinds(graph.Kinds{adminTo, hasSession})

	got := c.EdgeKindCriteria()
	if len(got) != 1 {
		t.Fatalf("EdgeKindCriteria() = %+v, want 1 entry", got)
	}
}

func TestChangeSetRecordFallbackDedups(t *testing.T) {
	var c ChangeSet
	c.RecordFallback("raw SQL")
	c.RecordFallback("raw SQL")
	c.RecordFallback("WithGraph")

	ok, reasons := c.HasFallback()
	if !ok {
		t.Fatalf("HasFallback() ok = false, want true")
	}
	want := []string{"WithGraph", "raw SQL"}
	if !reflect.DeepEqual(reasons, want) {
		t.Fatalf("HasFallback() reasons = %v, want %v", reasons, want)
	}
}

// TestChangeSetAccessorsReturnFreshCopies covers the "caller may freely
// mutate the result" promise every accessor's doc makes: mutating a
// returned slice must not affect a later call.
func TestChangeSetAccessorsReturnFreshCopies(t *testing.T) {
	var c ChangeSet
	c.RecordNodeID(graph.ID(1))
	c.RecordNodeID(graph.ID(2))

	got := c.NodeIDs()
	got[0] = 999

	if again := c.NodeIDs(); reflect.DeepEqual(again, got) {
		t.Fatalf("NodeIDs() result shares storage across calls -- mutation leaked")
	}
}

// TestChangeSetEmbeddedInWriteScopeViaChanges covers the actual integration
// point observers use: WriteScope.Changes() must return a pointer aliasing
// the same storage every time it's called on the same *WriteScope, so a
// sequence of RecordXxx calls from different observer methods (which each
// call scope.Changes() fresh) accumulate onto one ChangeSet rather than
// silently resetting it.
func TestChangeSetEmbeddedInWriteScopeViaChanges(t *testing.T) {
	scope := NewWriteScope()

	scope.Changes().RecordNodeID(graph.ID(1))
	scope.Changes().RecordNodeID(graph.ID(2))

	if got, want := scope.Changes().NodeIDs(), []uint64{1, 2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("scope.Changes().NodeIDs() = %v, want %v", got, want)
	}
	// WriteScope.Empty() is scope.Changes().Empty() -- a write that only
	// ever records into the ChangeSet must still be seen as non-empty (this
	// is exactly what wrote(), write_observer.go, keys on).
	if scope.Empty() {
		t.Fatalf("WriteScope.Empty() = true after RecordNodeID calls, want false")
	}
	if scope.Changes().Empty() {
		t.Fatalf("ChangeSet.Empty() = true after RecordNodeID calls, want false")
	}
}

// TestChangeSetRecordWriteIncompleteDedupsAndIsNotAChange pins the signal
// read-back keys its objectid-endpoint fallback on (readBack, readback.go):
// it says how to read the recorded keys, not that there are any, so it must
// dedup like every other Record* method, stay out of Empty() and keyCount(),
// and never be mistaken for a fallback.
func TestChangeSetRecordWriteIncompleteDedupsAndIsNotAChange(t *testing.T) {
	var c ChangeSet
	if ok, reasons := c.WriteIncomplete(); ok || reasons != nil {
		t.Fatalf("zero-value ChangeSet.WriteIncomplete() = (%v, %v), want (false, nil)", ok, reasons)
	}

	c.RecordWriteIncomplete("BatchOperation: the batch failed: boom")
	c.RecordWriteIncomplete("BatchOperation: the batch failed: boom")
	c.RecordWriteIncomplete("Commit: the flush failed: boom")

	ok, reasons := c.WriteIncomplete()
	if !ok {
		t.Fatalf("WriteIncomplete() ok = false, want true")
	}
	want := []string{"BatchOperation: the batch failed: boom", "Commit: the flush failed: boom"}
	if !reflect.DeepEqual(reasons, want) {
		t.Fatalf("WriteIncomplete() reasons = %v, want %v", reasons, want)
	}

	if !c.Empty() {
		t.Fatalf("Empty() = false after RecordWriteIncomplete alone, want true: the mark records no change of its own")
	}
	if got := c.keyCount(); got != 0 {
		t.Fatalf("keyCount() = %d after RecordWriteIncomplete alone, want 0", got)
	}
	if ok, reasons := c.HasFallback(); ok {
		t.Fatalf("HasFallback() = (%v, %v) after RecordWriteIncomplete alone, want (false, nil)", ok, reasons)
	}
}

// TestChangeSetRecordsIdentityKeys: identity keys -- a node named by one
// property and its JSON value, and an edge triple between two such nodes --
// are deduped, sorted, counted by keyCount (the boot gap's cap) and make the
// ChangeSet non-empty.
func TestChangeSetRecordsIdentityKeys(t *testing.T) {
	var c ChangeSet
	memberOf := graph.StringKind("MemberOf")
	dn := NodeIdentity{Property: "distinguishedname", JSON: `{"Value":"DN=CN=X"}`}
	group := NodeIdentity{Property: "objectid", JSON: `"S-1-5-21-1-2-3-512"`}

	c.RecordNodeIdentity(group)
	c.RecordNodeIdentity(dn)
	c.RecordNodeIdentity(dn)
	c.RecordEdgeTripleByIdentity(dn, group, memberOf)
	c.RecordEdgeTripleByIdentity(dn, group, memberOf)

	if c.Empty() {
		t.Fatal("a ChangeSet with identity keys reports empty")
	}
	if got, want := c.NodeIdentities(), []NodeIdentity{dn, group}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeIdentities() = %v, want %v", got, want)
	}
	if got, want := c.EdgeTriplesByIdentity(), []EdgeTripleIdentityRef{{Start: dn, End: group, Kind: memberOf}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EdgeTriplesByIdentity() = %v, want %v", got, want)
	}
	if got := c.keyCount(); got != 3 {
		t.Fatalf("keyCount() = %d, want 3 (two identities, one triple)", got)
	}
}
