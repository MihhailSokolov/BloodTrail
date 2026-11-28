// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// Kind ids used throughout this file's hand-built snapshot: arbitrary, but
// fixed, so every test can share one snapshot shape and one fake kind
// mapper/resolver pair.
const (
	kindUser     snapshot.KindID = 1
	kindComputer snapshot.KindID = 2
	kindGroup    snapshot.KindID = 3
)

// nodeSpecKindNames maps kindUser/kindComputer/kindGroup to their graph.Kind
// names, the direction e.mapKindNames (TryNodeFetchKinds) needs.
func nodeSpecKindNames() map[snapshot.KindID]graph.Kind {
	return map[snapshot.KindID]graph.Kind{
		kindUser:     graph.StringKind("User"),
		kindComputer: graph.StringKind("Computer"),
		kindGroup:    graph.StringKind("Group"),
	}
}

// fakeKindMapper returns an e.mapKind fake resolving each graph.Kind's name
// via byName, failing the call with an error for any name absent from it --
// mapKind's contract distinguishes "unknown/unmappable kind" from "maps to
// nothing" (see matchConstraint's doc), so this must return an error, not a
// zero KindID, for an unrecognized name.
func fakeKindMapper(byName map[string]snapshot.KindID) func(context.Context, graph.Kind) (int16, error) {
	return func(_ context.Context, kind graph.Kind) (int16, error) {
		id, ok := byName[kind.String()]
		if !ok {
			return 0, fmt.Errorf("fakeKindMapper: no id for kind %s", kind.String())
		}
		return id, nil
	}
}

// fakeResolver returns an e.mapKindNames fake backed by a plain map,
// standing in for the real KindMapper.MapKindIDs call (which needs a live
// PostgreSQL connection): looking up an id absent from byID is a test-setup
// bug, not a case under test, so it fails loudly via t.Fatalf rather than
// returning an error a caller might confuse with a genuine resolver
// failure. Shared with overlay_serving_test.go.
func fakeResolver(t *testing.T, byID map[snapshot.KindID]graph.Kind) func(context.Context, []snapshot.KindID) (graph.Kinds, error) {
	t.Helper()
	return func(_ context.Context, ids []snapshot.KindID) (graph.Kinds, error) {
		kinds := make(graph.Kinds, len(ids))
		for i, id := range ids {
			kind, ok := byID[id]
			if !ok {
				t.Fatalf("fakeResolver: no fake mapping for kind id %d", id)
			}
			kinds[i] = kind
		}
		return kinds, nil
	}
}

// nodeSpecKindByName is fakeKindMapper's counterpart to nodeSpecKindNames,
// the name->id direction e.mapKind needs.
func nodeSpecKindByName() map[string]snapshot.KindID {
	return map[string]snapshot.KindID{"User": kindUser, "Computer": kindComputer, "Group": kindGroup}
}

// buildNodeSpecSnapshot builds the five-node fixture every TryNodeCount/
// TryNodeFetchIDs/TryNodeFetchKinds test in this file shares:
//
//	database id 1: User
//	database id 2: User, Computer
//	database id 3: Computer
//	database id 4: Group
//	database id 5: User, Group
//
// database ids are deliberately non-contiguous with dense NodeIDs already
// (1..5 maps to dense 0..4) so a test can't accidentally pass by conflating
// the two; see snapshot.Builder's doc for the dense-assignment contract.
func buildNodeSpecSnapshot(t *testing.T) *snapshot.Snapshot {
	t.Helper()

	b := snapshot.NewBuilder(1)
	nodes := []struct {
		id    uint64
		kinds []snapshot.KindID
	}{
		{1, []snapshot.KindID{kindUser}},
		{2, []snapshot.KindID{kindUser, kindComputer}},
		{3, []snapshot.KindID{kindComputer}},
		{4, []snapshot.KindID{kindGroup}},
		{5, []snapshot.KindID{kindUser, kindGroup}},
	}
	for _, n := range nodes {
		if err := b.AddNode(n.id, n.kinds, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", n.id, err)
		}
	}

	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snap
}

// newNodeSpecEngine builds an Engine wired for this file's tests: enabled,
// snap adopted, with mapKind/mapKindNames faked via
// nodeSpecKindByName/nodeSpecKindNames (fakeResolver is this file's own
// []KindID->graph.Kinds fake, reused here for e.mapKindNames).
func newNodeSpecEngine(t *testing.T, snap *snapshot.Snapshot) *Engine {
	t.Helper()

	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect()})
	e.mapKind = fakeKindMapper(nodeSpecKindByName())
	e.mapKindNames = fakeResolver(t, nodeSpecKindNames())
	e.snap.Store(snapshot.NewView(snap))
	return e
}

// drainIDs fully drains an *ascending* graph.ID cursor into a plain slice,
// failing the test on a cursor error.
func drainIDs(t *testing.T, cursor graph.Cursor[graph.ID]) []graph.ID {
	t.Helper()
	defer cursor.Close()

	var ids []graph.ID
	for id := range cursor.Chan() {
		ids = append(ids, id)
	}
	if err := cursor.Error(); err != nil {
		t.Fatalf("cursor.Error() = %v, want nil", err)
	}
	return ids
}

// drainKinds is drainIDs' graph.KindsResult equivalent.
func drainKinds(t *testing.T, cursor graph.Cursor[graph.KindsResult]) []graph.KindsResult {
	t.Helper()
	defer cursor.Close()

	var rows []graph.KindsResult
	for row := range cursor.Chan() {
		rows = append(rows, row)
	}
	if err := cursor.Error(); err != nil {
		t.Fatalf("cursor.Error() = %v, want nil", err)
	}
	return rows
}

// idsOf extracts just the ids from a []graph.KindsResult, for comparing
// TryNodeFetchKinds' output against TryNodeFetchIDs' with the same
// assertIDs helper.
func idsOf(rows []graph.KindsResult) []graph.ID {
	ids := make([]graph.ID, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	return ids
}

// assertIDs compares got against want as sets (both sorted first): engine
// output order is a documented ascending-database-id guarantee, but nothing
// about the fixture data here needs the test itself to assume an order
// beyond what dense-NodeID iteration already gives (ascending) -- sorting
// both sides just makes the assertion robust either way.
func assertIDs(t *testing.T, got []graph.ID, want []graph.ID) {
	t.Helper()
	gotSorted := append([]graph.ID(nil), got...)
	wantSorted := append([]graph.ID(nil), want...)
	sort.Slice(gotSorted, func(i, j int) bool { return gotSorted[i] < gotSorted[j] })
	sort.Slice(wantSorted, func(i, j int) bool { return wantSorted[i] < wantSorted[j] })

	if len(gotSorted) != len(wantSorted) {
		t.Fatalf("ids = %v, want %v", got, want)
	}
	for i := range gotSorted {
		if gotSorted[i] != wantSorted[i] {
			t.Fatalf("ids = %v, want %v", got, want)
		}
	}
}

// kindConstraint is a one-line recognize.KindConstraint builder for this
// file's tests: any-of over the given kind names.
func kindConstraint(allOf bool, names ...string) recognize.KindConstraint {
	kinds := make(graph.Kinds, len(names))
	for i, name := range names {
		kinds[i] = graph.StringKind(name)
	}
	return recognize.KindConstraint{Kinds: kinds, AllOf: allOf}
}

// TestTryNodeFetchKindsThreadsCallerContext pins the mapKindNames seam's ctx
// plumbing: the resolver must receive the serving caller's own ctx -- not a
// context.Background() minted along the way -- so the PostgreSQL round trip
// behind a served builder answer honors the request's deadline and
// cancellation.
func TestTryNodeFetchKindsThreadsCallerContext(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))

	type ctxKey struct{}
	callerCtx := context.WithValue(context.Background(), ctxKey{}, "sentinel")

	var got context.Context
	inner := fakeResolver(t, nodeSpecKindNames())
	e.mapKindNames = func(ctx context.Context, ids []snapshot.KindID) (graph.Kinds, error) {
		got = ctx
		return inner(ctx, ids)
	}

	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}
	cursor, ok := e.TryNodeFetchKinds(callerCtx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchKinds: ok = false, want true")
	}
	cursor.Close()

	if got == nil {
		t.Fatalf("mapKindNames was never called")
	}
	if got.Value(ctxKey{}) != "sentinel" {
		t.Fatalf("mapKindNames received a ctx that is not the caller's own")
	}
}

// TestTryNodeQueriesSingleAnyOf covers a single any-of constraint: TryNodeCount,
// TryNodeFetchIDs, and TryNodeFetchKinds must all agree on the User carriers
// (database ids 1, 2, 5).
func TestTryNodeQueriesSingleAnyOf(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeCount: ok = false, want true")
	}
	if count != 3 {
		t.Fatalf("TryNodeCount: count = %d, want 3", count)
	}

	idCursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	assertIDs(t, drainIDs(t, idCursor), []graph.ID{1, 2, 5})

	kindsCursor, ok := e.TryNodeFetchKinds(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchKinds: ok = false, want true")
	}
	rows := drainKinds(t, kindsCursor)
	assertIDs(t, idsOf(rows), []graph.ID{1, 2, 5})
	for _, row := range rows {
		found := false
		for _, k := range row.Kinds {
			if k.String() == "User" {
				found = true
			}
		}
		if !found {
			t.Fatalf("row %+v does not carry User", row)
		}
	}
}

// TestTryNodeQueriesMultiKindAnyOfUnion covers an any-of constraint over two
// kinds: the match set is their union (User: 1,2,5; Group: 4,5 -> 1,2,4,5).
func TestTryNodeQueriesMultiKindAnyOfUnion(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User", "Group")}}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok || count != 4 {
		t.Fatalf("TryNodeCount = (%d, %v), want (4, true)", count, ok)
	}

	cursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	assertIDs(t, drainIDs(t, cursor), []graph.ID{1, 2, 4, 5})
}

// TestTryNodeQueriesAllOfIntersection covers an all-of constraint: only node
// 5 carries both User and Group.
func TestTryNodeQueriesAllOfIntersection(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(true, "User", "Group")}}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok || count != 1 {
		t.Fatalf("TryNodeCount = (%d, %v), want (1, true)", count, ok)
	}

	cursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	assertIDs(t, drainIDs(t, cursor), []graph.ID{5})
}

// TestTryNodeQueriesKindAndIDsIntersect covers a kind constraint combined
// with spec.IDs: the User carriers (1,2,5) intersected with {2,3,5} leaves
// {2,5}.
func TestTryNodeQueriesKindAndIDsIntersect(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{
		Constraints: []recognize.KindConstraint{kindConstraint(false, "User")},
		IDs:         []graph.ID{2, 3, 5},
	}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok || count != 2 {
		t.Fatalf("TryNodeCount = (%d, %v), want (2, true)", count, ok)
	}

	cursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	assertIDs(t, drainIDs(t, cursor), []graph.ID{2, 5})
}

// TestTryNodeQueriesUnknownIDDrops covers an id in spec.IDs that the
// snapshot doesn't recognize: it drops silently rather than erroring or
// widening the match.
func TestTryNodeQueriesUnknownIDDrops(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{
		Constraints: []recognize.KindConstraint{kindConstraint(false, "User")},
		IDs:         []graph.ID{2, 999},
	}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok || count != 1 {
		t.Fatalf("TryNodeCount = (%d, %v), want (1, true)", count, ok)
	}

	cursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	assertIDs(t, drainIDs(t, cursor), []graph.ID{2})
}

// TestTryNodeQueriesNoConstraintDeclines covers the zero-Constraints
// decline: even with spec.IDs set, an id-only node query has no kind to
// prove freshness against and must decline reasonNoKindConstraint.
func TestTryNodeQueriesNoConstraintDeclines(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{IDs: []graph.ID{1, 2}}
	ctx := context.Background()

	if _, ok := e.TryNodeCount(ctx, spec); ok {
		t.Fatalf("TryNodeCount: ok = true, want false (no constraints)")
	}
	if _, ok := e.TryNodeFetchIDs(ctx, spec); ok {
		t.Fatalf("TryNodeFetchIDs: ok = true, want false (no constraints)")
	}
	if _, ok := e.TryNodeFetchKinds(ctx, spec); ok {
		t.Fatalf("TryNodeFetchKinds: ok = true, want false (no constraints)")
	}
}

// TestTryNodeQueriesDisabledDeclines covers cfg.Enabled = false: every entry
// point declines immediately, before ever touching the snapshot (nil here,
// which would otherwise decline reasonNoSnapshot -- proving Enabled is
// actually checked first).
func TestTryNodeQueriesDisabledDeclines(t *testing.T) {
	e := New(nil, nil, Config{Enabled: false})
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}
	ctx := context.Background()

	if _, ok := e.TryNodeCount(ctx, spec); ok {
		t.Fatalf("TryNodeCount: ok = true, want false (disabled)")
	}
	if _, ok := e.TryNodeFetchIDs(ctx, spec); ok {
		t.Fatalf("TryNodeFetchIDs: ok = true, want false (disabled)")
	}
	if _, ok := e.TryNodeFetchKinds(ctx, spec); ok {
		t.Fatalf("TryNodeFetchKinds: ok = true, want false (disabled)")
	}
}

// TestTryNodeQueriesMapKindErrorDeclines covers a mapKind failure: an
// unrecognized kind name declines reasonError rather than being treated as
// "matches nothing" -- the same ambiguity-averse stance
// resolveKindsEndpoint/buildKindMask already take for the path-query side.
func TestTryNodeQueriesMapKindErrorDeclines(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "Nonexistent")}}
	ctx := context.Background()

	if _, ok := e.TryNodeCount(ctx, spec); ok {
		t.Fatalf("TryNodeCount: ok = true, want false (unmappable kind)")
	}
}

// TestTryNodeFetchKindsResolveErrorDeclines covers TryNodeFetchKinds'
// eager-resolution failure path: e.mapKindNames failing for a KindID
// actually present among the matching nodes declines reasonError before any
// cursor is handed back, rather than surfacing mid-stream.
func TestTryNodeFetchKindsResolveErrorDeclines(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	e.mapKindNames = func(_ context.Context, ids []snapshot.KindID) (graph.Kinds, error) {
		return nil, errors.New("boom: kind id resolution failed")
	}

	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}
	if _, ok := e.TryNodeFetchKinds(context.Background(), spec); ok {
		t.Fatalf("TryNodeFetchKinds: ok = true, want false (mapKindNames failed)")
	}
}

// TestTryNodeFetchIDsCloseDoesNotLeakFeeder is this file's cursor-leak
// regression test, modeled on
// TestFetchAllShortestPathsClosesCursorWhenDelegateReturnsEarly
// (engine_serving_integration_test.go): a cursor that is drained partially
// and then Close()d must not leave its feeder goroutine blocked forever.
// Unlike that integration test (which needs a live database to reach a
// served engine.NewPathCursor at all), TryNodeFetchIDs serves entirely from
// a hand-built snapshot, so this runs as a pure unit test.
//
// The fixture is built large enough (well over rowCursorBuffer) that the
// feeder cannot finish submitting every value into the buffered channel
// before the test goroutine stops draining -- otherwise Close() would have
// nothing left to unblock, and the test would pass even with the pre-fix
// unbuffered-and-never-cancelled version of this cursor.
func TestTryNodeFetchIDsCloseDoesNotLeakFeeder(t *testing.T) {
	const nodeCount = rowCursorBuffer * 4

	b := snapshot.NewBuilder(1)
	for i := uint64(1); i <= nodeCount; i++ {
		if err := b.AddNode(i, []snapshot.KindID{kindUser}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", i, err)
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	e := newNodeSpecEngine(t, snap)
	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}

	runtime.GC()
	before := runtime.NumGoroutine()

	const attempts = 20
	for i := 0; i < attempts; i++ {
		cursor, ok := e.TryNodeFetchIDs(context.Background(), spec)
		if !ok {
			t.Fatalf("TryNodeFetchIDs (attempt %d): ok = false, want true", i)
		}

		// Drain a handful of values, then stop early without exhausting
		// Chan() -- the shape that leaked a feeder goroutine before
		// newFeedCursor honored ctx cancellation on Close().
		drained := 0
		for range cursor.Chan() {
			drained++
			if drained >= 3 {
				break
			}
		}
		cursor.Close()
	}

	const slack = 3
	deadline := time.Now().Add(3 * time.Second)
	for {
		runtime.GC()
		after := runtime.NumGoroutine()
		if after <= before+slack {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("feeder goroutines leaked: before=%d after=%d (delta %d over %d attempts)", before, after, after-before, attempts)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestTryNodeQueriesEmptyIDsMatchesNothing covers the nil-vs-empty-IDs contract:
// a non-nil, zero-length IDs slice is a well-formed "matches nothing" spec (e.g.
// id(n)=1 AND id(n)=2). TryNodeCount must return (0, true), and TryNodeFetchIDs
// must yield no rows. This regression test ensures resolveNodeSpec branches on
// spec.IDs != nil instead of len(spec.IDs) > 0.
func TestTryNodeQueriesEmptyIDsMatchesNothing(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	// User kind matches 1, 2, 5, but empty IDs slice means intersection is empty
	spec := recognize.NodeSpec{
		Constraints: []recognize.KindConstraint{kindConstraint(false, "User")},
		IDs:         []graph.ID{},
	}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeCount: ok = false, want true")
	}
	if count != 0 {
		t.Fatalf("TryNodeCount: count = %d, want 0 (empty IDs means matches nothing)", count)
	}

	idCursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	ids := drainIDs(t, idCursor)
	if len(ids) != 0 {
		t.Fatalf("TryNodeFetchIDs: got %v, want empty (empty IDs means matches nothing)", ids)
	}

	kindsCursor, ok := e.TryNodeFetchKinds(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchKinds: ok = false, want true")
	}
	rows := drainKinds(t, kindsCursor)
	if len(rows) != 0 {
		t.Fatalf("TryNodeFetchKinds: got %v, want empty (empty IDs means matches nothing)", rows)
	}
}

// TestTryNodeQueriesNilIDsUnconstrained covers the nil-vs-empty-IDs contract:
// a nil IDs means id() was never constrained, so all kind-matched nodes should
// be returned. This test ensures that after fixing the empty-IDs bug, nil IDs
// still work correctly.
func TestTryNodeQueriesNilIDsUnconstrained(t *testing.T) {
	e := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	// User kind matches 1, 2, 5; nil IDs means all of them pass through
	spec := recognize.NodeSpec{
		Constraints: []recognize.KindConstraint{kindConstraint(false, "User")},
		IDs:         nil,
	}
	ctx := context.Background()

	count, ok := e.TryNodeCount(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeCount: ok = false, want true")
	}
	if count != 3 {
		t.Fatalf("TryNodeCount: count = %d, want 3 (nil IDs means unconstrained)", count)
	}

	idCursor, ok := e.TryNodeFetchIDs(ctx, spec)
	if !ok {
		t.Fatalf("TryNodeFetchIDs: ok = false, want true")
	}
	assertIDs(t, drainIDs(t, idCursor), []graph.ID{1, 2, 5})
}

// ---------------------------------------------------------------------------
// Relationship queries: TryRelCount / TryRelFetchIDs / TryRelFetchTriples /
// TryRelFetchKinds / TryRelQueryRows.
// ---------------------------------------------------------------------------

// Kind ids used by this file's relationship-spec fixture
// (buildRelSpecSnapshot): sharing kindUser/kindComputer/kindGroup above for
// node kinds and adding three edge kinds here, contiguous with them (4, 5,
// 6), out of one shared id space for both node labels and relationship
// types, as a real KindMapper hands them out. The contiguity is only this
// fixture's convenience: a real kind table can have gaps (a burned sequence
// value), and selectKindIDs (serve_builder.go) resolves only the ids the
// snapshot's kind table names, which buildRelSpecSnapshot fills in.
// TestTryRelQueriesResolveOnlyExistingKindIDs covers a gapped table.
const (
	kindMemberOf   snapshot.KindID = 4
	kindAdminTo    snapshot.KindID = 5
	kindHasSession snapshot.KindID = 6
)

// relSpecKindNames extends nodeSpecKindNames with this file's three edge
// kinds, so a single e.mapKindNames fake can resolve both node and edge
// KindIDs, matching how one real KindMapper serves both.
func relSpecKindNames() map[snapshot.KindID]graph.Kind {
	names := nodeSpecKindNames()
	names[kindMemberOf] = graph.StringKind("MemberOf")
	names[kindAdminTo] = graph.StringKind("AdminTo")
	names[kindHasSession] = graph.StringKind("HasSession")
	return names
}

// relSpecKindByName is relSpecKindNames' name->id counterpart, for e.mapKind.
func relSpecKindByName() map[string]snapshot.KindID {
	byName := nodeSpecKindByName()
	byName["MemberOf"] = kindMemberOf
	byName["AdminTo"] = kindAdminTo
	byName["HasSession"] = kindHasSession
	return byName
}

// edgeKinds is kindConstraint's plain-graph.Kinds counterpart, for building
// a RelSpec.EdgeKinds value from bare kind names.
func edgeKinds(names ...string) graph.Kinds {
	kinds := make(graph.Kinds, len(names))
	for i, name := range names {
		kinds[i] = graph.StringKind(name)
	}
	return kinds
}

// buildRelSpecSnapshot builds the five-node, seven-edge fixture every
// TryRelCount/TryRelFetchIDs/TryRelFetchTriples/TryRelFetchKinds/
// TryRelQueryRows test in this file shares:
//
//	database id 1: User
//	database id 2: User
//	database id 3: Computer
//	database id 4: Computer
//	database id 5: Group
//
//	edge id 101: 1 -[MemberOf]->    5
//	edge id 102: 2 -[MemberOf]->    5
//	edge id 103: 1 -[AdminTo]->     3
//	edge id 104: 2 -[AdminTo]->     4
//	edge id 105: 3 -[HasSession]->  1
//	edge id 106: 4 -[HasSession]->  2
//	edge id 107: 1 -[AdminTo]->     4
//
// Node 1 has three outgoing edges (exercising a start-anchored scan's
// multi-slot per-node walk), nodes 4 and 5 each have two incoming edges
// (exercising an end-anchored scan the same way), and the AdminTo kind is
// shared by three edges spanning three different (start, end) pairs, giving
// every kind-mask/endpoint-bitmap/anchor combination this file's tests
// exercise a distinct, hand-checkable expected answer. database ids (both
// node and edge) are deliberately unrelated to dense NodeID/CSR slot order.
func buildRelSpecSnapshot(t *testing.T) *snapshot.Snapshot {
	t.Helper()

	b := snapshot.NewBuilder(1)
	// The kind table names every kind, as a loaded snapshot's does
	// (LoadSnapshot reads the whole kind table): the listings that resolve
	// kind names up front resolve exactly the ids this table holds.
	kindTable := make(map[snapshot.KindID]string, len(relSpecKindNames()))
	for id, kind := range relSpecKindNames() {
		kindTable[id] = kind.String()
	}
	b.SetKinds(kindTable)
	nodes := []struct {
		id    uint64
		kinds []snapshot.KindID
	}{
		{1, []snapshot.KindID{kindUser}},
		{2, []snapshot.KindID{kindUser}},
		{3, []snapshot.KindID{kindComputer}},
		{4, []snapshot.KindID{kindComputer}},
		{5, []snapshot.KindID{kindGroup}},
	}
	for _, n := range nodes {
		if err := b.AddNode(n.id, n.kinds, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", n.id, err)
		}
	}

	edges := []struct {
		id, start, end uint64
		kind           snapshot.KindID
	}{
		{101, 1, 5, kindMemberOf},
		{102, 2, 5, kindMemberOf},
		{103, 1, 3, kindAdminTo},
		{104, 2, 4, kindAdminTo},
		{105, 3, 1, kindHasSession},
		{106, 4, 2, kindHasSession},
		{107, 1, 4, kindAdminTo},
	}
	for _, e := range edges {
		b.AddEdge(e.id, e.start, e.end, e.kind)
	}

	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return snap
}

// newRelSpecEngine is newNodeSpecEngine's RelSpec counterpart: an Engine
// wired with relSpecKindByName/relSpecKindNames instead of
// nodeSpecKindByName/nodeSpecKindNames, otherwise identical.
func newRelSpecEngine(t *testing.T, snap *snapshot.Snapshot) *Engine {
	t.Helper()

	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect()})
	e.mapKind = fakeKindMapper(relSpecKindByName())
	e.mapKindNames = fakeResolver(t, relSpecKindNames())
	e.snap.Store(snapshot.NewView(snap))
	return e
}

// drainTriples is drainIDs' graph.RelationshipTripleResult equivalent.
func drainTriples(t *testing.T, cursor graph.Cursor[graph.RelationshipTripleResult]) []graph.RelationshipTripleResult {
	t.Helper()
	defer cursor.Close()

	var rows []graph.RelationshipTripleResult
	for row := range cursor.Chan() {
		rows = append(rows, row)
	}
	if err := cursor.Error(); err != nil {
		t.Fatalf("cursor.Error() = %v, want nil", err)
	}
	return rows
}

// drainRelKinds is drainTriples' graph.RelationshipKindsResult equivalent.
func drainRelKinds(t *testing.T, cursor graph.Cursor[graph.RelationshipKindsResult]) []graph.RelationshipKindsResult {
	t.Helper()
	defer cursor.Close()

	var rows []graph.RelationshipKindsResult
	for row := range cursor.Chan() {
		rows = append(rows, row)
	}
	if err := cursor.Error(); err != nil {
		t.Fatalf("cursor.Error() = %v, want nil", err)
	}
	return rows
}

// assertTriples compares got against want as sets (both sorted by ID first),
// the graph.RelationshipTripleResult equivalent of assertIDs.
func assertTriples(t *testing.T, got []graph.RelationshipTripleResult, want []graph.RelationshipTripleResult) {
	t.Helper()

	gotSorted := append([]graph.RelationshipTripleResult(nil), got...)
	wantSorted := append([]graph.RelationshipTripleResult(nil), want...)
	sort.Slice(gotSorted, func(i, j int) bool { return gotSorted[i].ID < gotSorted[j].ID })
	sort.Slice(wantSorted, func(i, j int) bool { return wantSorted[i].ID < wantSorted[j].ID })

	if len(gotSorted) != len(wantSorted) {
		t.Fatalf("triples = %+v, want %+v", got, want)
	}
	for i := range gotSorted {
		if gotSorted[i] != wantSorted[i] {
			t.Fatalf("triples = %+v, want %+v", got, want)
		}
	}
}

// TestTryRelQueriesStartAnchoredKindAndFarKindFilter covers a start-anchored
// scan (spec.StartIDs = {1}) with both an edge-kind filter (AdminTo) and a
// far-endpoint (end) kind constraint (Computer): node 1's three outgoing
// edges are MemberOf->5, AdminTo->3, AdminTo->4; only the two AdminTo edges
// survive the kind mask, and both happen to end on a Computer, so both
// survive the far-kind filter too.
func TestTryRelQueriesStartAnchoredKindAndFarKindFilter(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()

	spec := recognize.RelSpec{
		StartIDs:       []graph.ID{1},
		EdgeKinds:      edgeKinds("AdminTo"),
		EndConstraints: []recognize.KindConstraint{kindConstraint(false, "Computer")},
	}

	count, ok := e.TryRelCount(ctx, spec)
	if !ok || count != 2 {
		t.Fatalf("TryRelCount = (%d, %v), want (2, true)", count, ok)
	}

	cursor, ok := e.TryRelFetchTriples(ctx, spec)
	if !ok {
		t.Fatalf("TryRelFetchTriples: ok = false, want true")
	}
	assertTriples(t, drainTriples(t, cursor), []graph.RelationshipTripleResult{
		{ID: 103, StartID: 1, EndID: 3},
		{ID: 107, StartID: 1, EndID: 4},
	})
}

// TestTryRelQueriesEndAnchoredKindAndFarKindFilter is the end-anchored
// mirror: spec.EndIDs = {1}'s only incoming edge is HasSession from node 3,
// and a Computer start constraint keeps it (node 3 is a Computer).
func TestTryRelQueriesEndAnchoredKindAndFarKindFilter(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()

	spec := recognize.RelSpec{
		EndIDs:           []graph.ID{1},
		EdgeKinds:        edgeKinds("HasSession"),
		StartConstraints: []recognize.KindConstraint{kindConstraint(false, "Computer")},
	}

	count, ok := e.TryRelCount(ctx, spec)
	if !ok || count != 1 {
		t.Fatalf("TryRelCount = (%d, %v), want (1, true)", count, ok)
	}

	cursor, ok := e.TryRelFetchTriples(ctx, spec)
	if !ok {
		t.Fatalf("TryRelFetchTriples: ok = false, want true")
	}
	assertTriples(t, drainTriples(t, cursor), []graph.RelationshipTripleResult{
		{ID: 105, StartID: 3, EndID: 1},
	})
}

// TestTryRelQueriesFullScanPairs covers the no-anchor branch: every MemberOf
// edge in the whole snapshot, regardless of source.
func TestTryRelQueriesFullScanPairs(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()

	spec := recognize.RelSpec{EdgeKinds: edgeKinds("MemberOf")}

	count, ok := e.TryRelCount(ctx, spec)
	if !ok || count != 2 {
		t.Fatalf("TryRelCount = (%d, %v), want (2, true)", count, ok)
	}

	cursor, ok := e.TryRelFetchTriples(ctx, spec)
	if !ok {
		t.Fatalf("TryRelFetchTriples: ok = false, want true")
	}
	assertTriples(t, drainTriples(t, cursor), []graph.RelationshipTripleResult{
		{ID: 101, StartID: 1, EndID: 5},
		{ID: 102, StartID: 2, EndID: 5},
	})
}

// TestTryRelQueriesBothAnchorsAnchorOnSmallerSide covers the both-anchored
// branch from both size directions -- once with the smaller anchor set on
// Start, once with it on End -- checking that newRelScanIter's "anchor on
// the smaller side" optimization never changes the answer, only which side
// drives the outer loop.
func TestTryRelQueriesBothAnchorsAnchorOnSmallerSide(t *testing.T) {
	ctx := context.Background()

	// Start (1 id) is smaller than End (2 ids): anchors on Start.
	eStartSmaller := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	specStartSmaller := recognize.RelSpec{
		StartIDs:  []graph.ID{1},
		EndIDs:    []graph.ID{3, 4},
		EdgeKinds: edgeKinds("AdminTo"),
	}
	cursor, ok := eStartSmaller.TryRelFetchTriples(ctx, specStartSmaller)
	if !ok {
		t.Fatalf("TryRelFetchTriples (Start smaller): ok = false, want true")
	}
	assertTriples(t, drainTriples(t, cursor), []graph.RelationshipTripleResult{
		{ID: 103, StartID: 1, EndID: 3},
		{ID: 107, StartID: 1, EndID: 4},
	})

	// End (1 id) is smaller than Start (2 ids): anchors on End.
	eEndSmaller := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	specEndSmaller := recognize.RelSpec{
		StartIDs:  []graph.ID{1, 2},
		EndIDs:    []graph.ID{3},
		EdgeKinds: edgeKinds("AdminTo"),
	}
	cursor, ok = eEndSmaller.TryRelFetchTriples(ctx, specEndSmaller)
	if !ok {
		t.Fatalf("TryRelFetchTriples (End smaller): ok = false, want true")
	}
	assertTriples(t, drainTriples(t, cursor), []graph.RelationshipTripleResult{
		{ID: 103, StartID: 1, EndID: 3},
	})
}

// TestTryRelQueriesEmptyVsNilAnchors covers RelSpec's central nil-vs-
// non-nil-empty contract, independently for StartIDs and EndIDs: a non-nil
// empty slice must match nothing, while nil leaves that endpoint
// unconstrained. This regression-tests resolveRelSpec/newRelScanIter
// branching on `spec.StartIDs != nil`/`spec.EndIDs != nil`, never
// `len(...) > 0`.
func TestTryRelQueriesEmptyVsNilAnchors(t *testing.T) {
	ctx := context.Background()
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))

	// Non-nil, empty StartIDs: matches nothing, even though AdminTo has
	// matches overall.
	specEmptyStart := recognize.RelSpec{StartIDs: []graph.ID{}, EdgeKinds: edgeKinds("AdminTo")}
	if count, ok := e.TryRelCount(ctx, specEmptyStart); !ok || count != 0 {
		t.Fatalf("TryRelCount(empty StartIDs) = (%d, %v), want (0, true)", count, ok)
	}
	idCursor, ok := e.TryRelFetchIDs(ctx, specEmptyStart)
	if !ok {
		t.Fatalf("TryRelFetchIDs(empty StartIDs): ok = false, want true")
	}
	if ids := drainIDs(t, idCursor); len(ids) != 0 {
		t.Fatalf("TryRelFetchIDs(empty StartIDs) = %v, want empty", ids)
	}

	// nil StartIDs: unconstrained, so every AdminTo edge matches (3 total).
	specNilStart := recognize.RelSpec{EdgeKinds: edgeKinds("AdminTo")}
	if count, ok := e.TryRelCount(ctx, specNilStart); !ok || count != 3 {
		t.Fatalf("TryRelCount(nil StartIDs) = (%d, %v), want (3, true)", count, ok)
	}

	// Non-nil, empty EndIDs: matches nothing too.
	specEmptyEnd := recognize.RelSpec{EndIDs: []graph.ID{}, EdgeKinds: edgeKinds("AdminTo")}
	if count, ok := e.TryRelCount(ctx, specEmptyEnd); !ok || count != 0 {
		t.Fatalf("TryRelCount(empty EndIDs) = (%d, %v), want (0, true)", count, ok)
	}
}

// TestTryRelQueriesDisabledDeclines covers cfg.Enabled = false: every
// rel-query entry point declines immediately.
func TestTryRelQueriesDisabledDeclines(t *testing.T) {
	e := New(nil, nil, Config{Enabled: false})
	ctx := context.Background()
	spec := recognize.RelSpec{}

	if _, ok := e.TryRelCount(ctx, spec); ok {
		t.Fatalf("TryRelCount: ok = true, want false (disabled)")
	}
	if _, ok := e.TryRelFetchIDs(ctx, spec); ok {
		t.Fatalf("TryRelFetchIDs: ok = true, want false (disabled)")
	}
	if _, ok := e.TryRelFetchTriples(ctx, spec); ok {
		t.Fatalf("TryRelFetchTriples: ok = true, want false (disabled)")
	}
	if _, ok := e.TryRelFetchKinds(ctx, spec); ok {
		t.Fatalf("TryRelFetchKinds: ok = true, want false (disabled)")
	}
	if _, ok := e.TryRelQueryRows(ctx, spec, recognize.ProjectionStartEnd, false); ok {
		t.Fatalf("TryRelQueryRows: ok = true, want false (disabled)")
	}
}

// TestTryRelQueriesMapKindErrorDeclines covers an unmappable kind name --
// once for spec.EdgeKinds, once for an endpoint KindConstraint -- both must
// decline reasonError rather than being treated as "matches nothing".
func TestTryRelQueriesMapKindErrorDeclines(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()

	edgeSpec := recognize.RelSpec{EdgeKinds: edgeKinds("Nonexistent")}
	if _, ok := e.TryRelCount(ctx, edgeSpec); ok {
		t.Fatalf("TryRelCount: ok = true, want false (unmappable edge kind)")
	}

	endSpec := recognize.RelSpec{EndConstraints: []recognize.KindConstraint{kindConstraint(false, "Nonexistent")}}
	if _, ok := e.TryRelCount(ctx, endSpec); ok {
		t.Fatalf("TryRelCount: ok = true, want false (unmappable end constraint kind)")
	}
}

// TestTryRelFetchKindsResolvesKindNames covers TryRelFetchKinds' happy path:
// every returned row carries the edge's actual database triple plus its
// resolved graph.Kind name.
func TestTryRelFetchKindsResolvesKindNames(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()
	spec := recognize.RelSpec{StartIDs: []graph.ID{1}, EdgeKinds: edgeKinds("AdminTo")}

	cursor, ok := e.TryRelFetchKinds(ctx, spec)
	if !ok {
		t.Fatalf("TryRelFetchKinds: ok = false, want true")
	}
	rows := drainRelKinds(t, cursor)
	if len(rows) != 2 {
		t.Fatalf("TryRelFetchKinds: got %d rows, want 2: %+v", len(rows), rows)
	}
	for _, row := range rows {
		if row.Kind == nil || row.Kind.String() != "AdminTo" {
			t.Fatalf("row %+v: Kind = %v, want AdminTo", row, row.Kind)
		}
		if row.StartID != 1 {
			t.Fatalf("row %+v: StartID = %d, want 1", row, row.StartID)
		}
	}
}

// TestTryRelFetchKindsResolveErrorDeclines covers TryRelFetchKinds' eager
// kind-name resolution failure path: e.mapKindNames failing declines
// reasonError before any cursor is handed back.
func TestTryRelFetchKindsResolveErrorDeclines(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	e.mapKindNames = func(_ context.Context, ids []snapshot.KindID) (graph.Kinds, error) {
		return nil, errors.New("boom: kind id resolution failed")
	}

	spec := recognize.RelSpec{EdgeKinds: edgeKinds("AdminTo")}
	if _, ok := e.TryRelFetchKinds(context.Background(), spec); ok {
		t.Fatalf("TryRelFetchKinds: ok = true, want false (mapKindNames failed)")
	}
}

// TestRowResultDrivesContainerFetchDirectedGraphLoopShape drives a
// ProjectionStartEnd rowResult with the exact consumer loop shape dawgs'
// container.FetchDirectedGraph uses (container/fetch.go): a fixed pair of
// graph.ID targets scanned every row via Scan, inside a plain `for
// result.Next() { ... }` loop -- a fidelity test against the real
// upstream consumer's own loop shape.
func TestRowResultDrivesContainerFetchDirectedGraphLoopShape(t *testing.T) {
	eng := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()
	spec := recognize.RelSpec{EdgeKinds: edgeKinds("MemberOf")}

	result, ok := eng.TryRelQueryRows(ctx, spec, recognize.ProjectionStartEnd, false)
	if !ok {
		t.Fatalf("TryRelQueryRows: ok = false, want true")
	}
	defer result.Close()

	// Verbatim: dawgs container/fetch.go's FetchDirectedGraph consumer loop.
	var pairs [][2]graph.ID
	var s, e graph.ID
	for result.Next() {
		if err := result.Scan(&s, &e); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		pairs = append(pairs, [2]graph.ID{s, e})
	}
	if err := result.Error(); err != nil {
		t.Fatalf("Error() = %v, want nil", err)
	}

	want := [][2]graph.ID{{1, 5}, {2, 5}}
	if len(pairs) != len(want) {
		t.Fatalf("pairs = %v, want %v", pairs, want)
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i][0] < pairs[j][0] })
	for i := range want {
		if pairs[i] != want[i] {
			t.Fatalf("pairs = %v, want %v", pairs, want)
		}
	}
}

// TestRowResultDrivesShallowFetchRelationshipsLoopShape drives a
// ProjectionStepOutbound rowResult with the exact consumer loop shape
// dawgs' traversal.shallowFetchRelationships uses for an outbound step
// (traversal/traversal.go): four fixed targets (graph.ID, graph.Kinds,
// graph.ID, graph.Kind) scanned every row -- the other real-consumer
// fidelity test.
func TestRowResultDrivesShallowFetchRelationshipsLoopShape(t *testing.T) {
	eng := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()
	spec := recognize.RelSpec{StartIDs: []graph.ID{1}, EdgeKinds: edgeKinds("AdminTo")}

	result, ok := eng.TryRelQueryRows(ctx, spec, recognize.ProjectionStepOutbound, false)
	if !ok {
		t.Fatalf("TryRelQueryRows: ok = false, want true")
	}
	defer result.Close()

	type gotRow struct {
		nid graph.ID
		nk  graph.Kinds
		eid graph.ID
		ek  graph.Kind
	}
	var rows []gotRow

	// Verbatim: dawgs traversal/traversal.go's shallowFetchRelationships
	// outbound consumer loop.
	var nodeID graph.ID
	var nodeKinds graph.Kinds
	var edgeID graph.ID
	var edgeKind graph.Kind
	for result.Next() {
		if err := result.Scan(&nodeID, &nodeKinds, &edgeID, &edgeKind); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		rows = append(rows, gotRow{nodeID, append(graph.Kinds(nil), nodeKinds...), edgeID, edgeKind})
	}
	if err := result.Error(); err != nil {
		t.Fatalf("Error() = %v, want nil", err)
	}

	if len(rows) != 2 {
		t.Fatalf("rows = %+v, want 2 rows", rows)
	}
	byEdge := make(map[graph.ID]gotRow, len(rows))
	for _, row := range rows {
		byEdge[row.eid] = row
	}

	r103, ok := byEdge[103]
	if !ok {
		t.Fatalf("rows = %+v, missing edge 103", rows)
	}
	if r103.nid != 3 || r103.ek == nil || r103.ek.String() != "AdminTo" {
		t.Fatalf("row for edge 103 = %+v, want node 3, kind AdminTo", r103)
	}
	if len(r103.nk) != 1 || r103.nk[0].String() != "Computer" {
		t.Fatalf("row for edge 103 node kinds = %v, want [Computer]", r103.nk)
	}

	r107, ok := byEdge[107]
	if !ok {
		t.Fatalf("rows = %+v, missing edge 107", rows)
	}
	if r107.nid != 4 || r107.ek == nil || r107.ek.String() != "AdminTo" {
		t.Fatalf("row for edge 107 = %+v, want node 4, kind AdminTo", r107)
	}
}

// TestTryRelQueryRowsOrderByEdgeIDAscending covers orderByEdgeID=true
// against an anchored (start) scan: node 1's three outgoing edges (101, 103,
// 107, in that ascending order) must be emitted in exactly that order, not
// CSR/(target,kind) scan order.
func TestTryRelQueryRowsOrderByEdgeIDAscending(t *testing.T) {
	eng := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()
	spec := recognize.RelSpec{StartIDs: []graph.ID{1}}

	result, ok := eng.TryRelQueryRows(ctx, spec, recognize.ProjectionStepOutbound, true)
	if !ok {
		t.Fatalf("TryRelQueryRows: ok = false, want true")
	}
	defer result.Close()

	var nodeID graph.ID
	var nodeKinds graph.Kinds
	var edgeID graph.ID
	var edgeKind graph.Kind
	var eids []graph.ID
	for result.Next() {
		if err := result.Scan(&nodeID, &nodeKinds, &edgeID, &edgeKind); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		eids = append(eids, edgeID)
	}
	if err := result.Error(); err != nil {
		t.Fatalf("Error() = %v, want nil", err)
	}

	want := []graph.ID{101, 103, 107}
	if len(eids) != len(want) {
		t.Fatalf("eids = %v, want %v", eids, want)
	}
	for i := range want {
		if eids[i] != want[i] {
			t.Fatalf("eids = %v, want %v (ascending by edge id)", eids, want)
		}
	}
}

// TestTryRelQueryRowsUnsupportedOrderDeclines covers orderByEdgeID=true
// against a fully unconstrained spec (neither StartIDs nor EndIDs
// non-nil): there is no anchored scan to gather and sort, so this must
// decline reasonUnsupportedOrder.
func TestTryRelQueryRowsUnsupportedOrderDeclines(t *testing.T) {
	eng := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()
	spec := recognize.RelSpec{}

	if _, ok := eng.TryRelQueryRows(ctx, spec, recognize.ProjectionStartEnd, true); ok {
		t.Fatalf("TryRelQueryRows: ok = true, want false (unsupported_order, no anchor)")
	}
}

// TestTryRelQueryRowsProjectionMismatchDeclines covers the projection/
// anchor direction constraint: ProjectionStepOutbound requires StartIDs
// non-nil, ProjectionStepInbound requires EndIDs non-nil.
func TestTryRelQueryRowsProjectionMismatchDeclines(t *testing.T) {
	eng := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()

	outboundSpec := recognize.RelSpec{EndIDs: []graph.ID{1}}
	if _, ok := eng.TryRelQueryRows(ctx, outboundSpec, recognize.ProjectionStepOutbound, false); ok {
		t.Fatalf("TryRelQueryRows(StepOutbound, no StartIDs): ok = true, want false")
	}

	inboundSpec := recognize.RelSpec{StartIDs: []graph.ID{1}}
	if _, ok := eng.TryRelQueryRows(ctx, inboundSpec, recognize.ProjectionStepInbound, false); ok {
		t.Fatalf("TryRelQueryRows(StepInbound, no EndIDs): ok = true, want false")
	}
}

// TestTryRelQueriesUnconstrainedRelSpecServesFully covers the regression:
// a fully-unconstrained recognize.RelSpec{} (no EdgeKinds, no StartIDs, no
// EndIDs, no endpoint constraints) must serve the complete edge set against
// a clean snapshot. This proves the engine handles the most permissive query
// shape and returns all edges with their full (start, edgeID, end) triples.
func TestTryRelQueriesUnconstrainedRelSpecServesFully(t *testing.T) {
	e := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	ctx := context.Background()
	spec := recognize.RelSpec{}

	// TryRelCount must return the total edge count (7 edges in the fixture).
	count, ok := e.TryRelCount(ctx, spec)
	if !ok {
		t.Fatalf("TryRelCount: ok = false, want true (unconstrained RelSpec should serve)")
	}
	if count != 7 {
		t.Fatalf("TryRelCount: count = %d, want 7 (all edges in fixture)", count)
	}

	// TryRelFetchTriples must yield exactly every edge's (start, edgeID, end).
	triplesCursor, ok := e.TryRelFetchTriples(ctx, spec)
	if !ok {
		t.Fatalf("TryRelFetchTriples: ok = false, want true (unconstrained RelSpec should serve)")
	}
	triples := drainTriples(t, triplesCursor)
	wantTriples := []graph.RelationshipTripleResult{
		{ID: 101, StartID: 1, EndID: 5},
		{ID: 102, StartID: 2, EndID: 5},
		{ID: 103, StartID: 1, EndID: 3},
		{ID: 104, StartID: 2, EndID: 4},
		{ID: 105, StartID: 3, EndID: 1},
		{ID: 106, StartID: 4, EndID: 2},
		{ID: 107, StartID: 1, EndID: 4},
	}
	assertTriples(t, triples, wantTriples)

	// TryRelQueryRows with ProjectionStartEnd and orderByEdgeID=false
	// must yield every (start, end) pair.
	rowResult, ok := e.TryRelQueryRows(ctx, spec, recognize.ProjectionStartEnd, false)
	if !ok {
		t.Fatalf("TryRelQueryRows: ok = false, want true (unconstrained RelSpec should serve)")
	}
	defer rowResult.Close()

	var pairs [][2]graph.ID
	var s, end graph.ID
	for rowResult.Next() {
		if err := rowResult.Scan(&s, &end); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		pairs = append(pairs, [2]graph.ID{s, end})
	}
	if err := rowResult.Error(); err != nil {
		t.Fatalf("Error() = %v, want nil", err)
	}

	wantPairs := [][2]graph.ID{
		{1, 5}, {2, 5}, {1, 3}, {2, 4}, {3, 1}, {4, 2}, {1, 4},
	}
	if len(pairs) != len(wantPairs) {
		t.Fatalf("pairs = %v, want %v (all 7 edges)", pairs, wantPairs)
	}
	// Sort both for comparison (order may vary, but set must match).
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i][0] != pairs[j][0] {
			return pairs[i][0] < pairs[j][0]
		}
		return pairs[i][1] < pairs[j][1]
	})
	sort.Slice(wantPairs, func(i, j int) bool {
		if wantPairs[i][0] != wantPairs[j][0] {
			return wantPairs[i][0] < wantPairs[j][0]
		}
		return wantPairs[i][1] < wantPairs[j][1]
	})
	for i := range wantPairs {
		if pairs[i] != wantPairs[i] {
			t.Fatalf("pairs = %v, want %v (all 7 edges)", pairs, wantPairs)
		}
	}
}

// TestTryRelFetchIDsCloseDoesNotLeakFeeder is this file's rel-query
// cursor-leak regression test, modeled directly on
// TestTryNodeFetchIDsCloseDoesNotLeakFeeder above: a cursor that is drained
// partially and then Close()d must not leave its feeder goroutine blocked
// forever. The fixture is a long chain (well over rowCursorBuffer edges) so
// the feeder cannot finish submitting every value before the test goroutine
// stops draining.
func TestTryRelFetchIDsCloseDoesNotLeakFeeder(t *testing.T) {
	const edgeCount = rowCursorBuffer * 4

	b := snapshot.NewBuilder(1)
	for i := uint64(1); i <= edgeCount+1; i++ {
		if err := b.AddNode(i, []snapshot.KindID{kindUser}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", i, err)
		}
	}
	for i := uint64(1); i <= edgeCount; i++ {
		b.AddEdge(i, i, i+1, kindMemberOf)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	e := newRelSpecEngine(t, snap)
	spec := recognize.RelSpec{EdgeKinds: edgeKinds("MemberOf")}

	runtime.GC()
	before := runtime.NumGoroutine()

	const attempts = 20
	for i := 0; i < attempts; i++ {
		cursor, ok := e.TryRelFetchIDs(context.Background(), spec)
		if !ok {
			t.Fatalf("TryRelFetchIDs (attempt %d): ok = false, want true", i)
		}

		drained := 0
		for range cursor.Chan() {
			drained++
			if drained >= 3 {
				break
			}
		}
		cursor.Close()
	}

	const slack = 3
	deadline := time.Now().Add(3 * time.Second)
	for {
		runtime.GC()
		after := runtime.NumGoroutine()
		if after <= before+slack {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("feeder goroutines leaked: before=%d after=%d (delta %d over %d attempts)", before, after, after-before, attempts)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestBuilderServingDeclinesInFallback covers the builder-serving path's
// only decline condition left: the engine being in fallback (a write that
// could not be replayed into the replica, apply.go), which serveGate turns
// into a reasonFallback decline for every entry point. There is no
// analogous "survives a write" test alongside this one -- write-through
// means Apply publishes a write into the current View before the writing
// call returns, so a write never makes a View unservable on its own (the
// happy-path tests throughout this file already serve from a View no write
// has ever touched, which is the same View a write-through Apply call would
// leave being served from); fallback is the one exception, and this test is
// its complete coverage.
func TestBuilderServingDeclinesInFallback(t *testing.T) {
	ctx := context.Background()

	nodeEngine := newNodeSpecEngine(t, buildNodeSpecSnapshot(t))
	nodeEngine.state.Store(stateFallback)

	spec := recognize.NodeSpec{Constraints: []recognize.KindConstraint{kindConstraint(false, "User")}}
	if _, ok := nodeEngine.TryNodeCount(ctx, spec); ok {
		t.Fatalf("TryNodeCount in fallback: ok = true, want false")
	}
	if _, ok := nodeEngine.TryNodeFetchIDs(ctx, spec); ok {
		t.Fatalf("TryNodeFetchIDs in fallback: ok = true, want false")
	}
	if _, ok := nodeEngine.TryNodeFetchKinds(ctx, spec); ok {
		t.Fatalf("TryNodeFetchKinds in fallback: ok = true, want false")
	}

	relEngine := newRelSpecEngine(t, buildRelSpecSnapshot(t))
	relEngine.state.Store(stateFallback)
	if _, ok := relEngine.TryRelCount(ctx, recognize.RelSpec{EdgeKinds: edgeKinds("AdminTo")}); ok {
		t.Fatalf("TryRelCount in fallback: ok = true, want false")
	}

	// Recovery restores serving with no rebuild needed for the test's sake:
	// the state flip is the whole gate.
	relEngine.state.Store(stateServing)
	if _, ok := relEngine.TryRelCount(ctx, recognize.RelSpec{EdgeKinds: edgeKinds("AdminTo")}); !ok {
		t.Fatalf("TryRelCount after leaving fallback: ok = false, want true")
	}
}

// TestTryRelQueriesResolveOnlyExistingKindIDs: the kind table's ids are not
// contiguous once a sequence value has been burned (insert_or_get_kind's ON
// CONFLICT DO NOTHING draws one, and so does a rolled-back insert). A
// relationship kinds listing without a kind filter and a step projection
// resolve kind names up front, and must ask the resolver only for ids the
// snapshot's kind table holds: dawgs' MapKindIDs fails, after refetching the
// whole kind table under its lock, on an id that does not exist, which used
// to make both shapes decline on every call.
func TestTryRelQueriesResolveOnlyExistingKindIDs(t *testing.T) {
	const (
		gapUser    snapshot.KindID = 1
		gapAdminTo snapshot.KindID = 4 // ids 2 and 3 were never assigned
	)

	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{gapUser: "User", gapAdminTo: "AdminTo"})
	for _, id := range []uint64{1, 2} {
		if err := b.AddNode(id, []snapshot.KindID{gapUser}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", id, err)
		}
	}
	b.AddEdge(101, 1, 2, gapAdminTo)
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if snap.MaxKindID != gapAdminTo {
		t.Fatalf("snapshot MaxKindID = %d, want %d", snap.MaxKindID, gapAdminTo)
	}

	e := New(nil, nil, Config{Enabled: true, Dialect: graphtest.TestDialect()})
	e.mapKind = fakeKindMapper(map[string]snapshot.KindID{"User": gapUser, "AdminTo": gapAdminTo})
	var resolved []snapshot.KindID
	e.mapKindNames = func(_ context.Context, ids []snapshot.KindID) (graph.Kinds, error) {
		resolved = append(resolved, ids...)
		names := map[snapshot.KindID]string{gapUser: "User", gapAdminTo: "AdminTo"}
		kinds := make(graph.Kinds, len(ids))
		for i, id := range ids {
			name, ok := names[id]
			if !ok {
				return nil, fmt.Errorf("unable to map kind ids: [%d]", id)
			}
			kinds[i] = graph.StringKind(name)
		}
		return kinds, nil
	}
	e.snap.Store(snapshot.NewView(snap))
	ctx := context.Background()

	cursor, ok := e.TryRelFetchKinds(ctx, recognize.RelSpec{})
	if !ok {
		t.Fatalf("TryRelFetchKinds across a kind id gap: ok = false, want true")
	}
	rows := drainRelKinds(t, cursor)
	if len(rows) != 1 || uint64(rows[0].ID) != 101 || rows[0].Kind == nil || rows[0].Kind.String() != "AdminTo" {
		t.Fatalf("TryRelFetchKinds rows = %+v, want one AdminTo edge 101", rows)
	}

	result, ok := e.TryRelQueryRows(ctx, recognize.RelSpec{StartIDs: []graph.ID{1}}, recognize.ProjectionStepOutbound, false)
	if !ok {
		t.Fatalf("TryRelQueryRows step projection across a kind id gap: ok = false, want true")
	}
	defer result.Close()
	var (
		farID    graph.ID
		farKinds graph.Kinds
		relID    graph.ID
		relKind  graph.Kind
	)
	if !result.Next() {
		t.Fatalf("step projection: no row")
	}
	if err := result.Scan(&farID, &farKinds, &relID, &relKind); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if farID != 2 || len(farKinds) != 1 || farKinds[0].String() != "User" || relID != 101 || relKind.String() != "AdminTo" {
		t.Fatalf("step row = (%d, %v, %d, %v), want (2, [User], 101, AdminTo)", farID, farKinds, relID, relKind)
	}

	// Each call resolved exactly the ids the kind table holds.
	want := []snapshot.KindID{gapUser, gapAdminTo, gapUser, gapAdminTo}
	if fmt.Sprint(resolved) != fmt.Sprint(want) {
		t.Fatalf("resolver was asked for ids %v, want %v", resolved, want)
	}
}

// TestTryRelQueriesDeclineWhenKindTableLacksMaxKindID: resolving only the ids
// the kind table holds relies on the table naming every kind the rows carry.
// A table that does not even name the highest carried id (one older than the
// rows it describes) is inconsistent, and the two listings that resolve kind
// names up front must decline it (reasonError) rather than return kinds with
// no name -- the way resolving every id in the range used to fail.
func TestTryRelQueriesDeclineWhenKindTableLacksMaxKindID(t *testing.T) {
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{1: "User"}) // the edge below carries kind 4
	for _, id := range []uint64{1, 2} {
		if err := b.AddNode(id, []snapshot.KindID{1}, nil); err != nil {
			t.Fatalf("AddNode(%d): %v", id, err)
		}
	}
	b.AddEdge(101, 1, 2, 4)
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	e := newRelSpecEngine(t, snap)
	ctx := context.Background()

	if _, ok := e.TryRelFetchKinds(ctx, recognize.RelSpec{}); ok {
		t.Fatalf("TryRelFetchKinds: ok = true, want false (kind table does not name the edge's kind)")
	}
	if _, ok := e.TryRelQueryRows(ctx, recognize.RelSpec{StartIDs: []graph.ID{1}}, recognize.ProjectionStepOutbound, false); ok {
		t.Fatalf("TryRelQueryRows: ok = true, want false (kind table does not name the edge's kind)")
	}
	// A bare id pair names no kinds, so it never consults the kind table.
	if _, ok := e.TryRelQueryRows(ctx, recognize.RelSpec{StartIDs: []graph.ID{1}}, recognize.ProjectionStartEnd, false); !ok {
		t.Fatalf("TryRelQueryRows(start/end): ok = false, want true")
	}
}

// kindIDTop is the highest kind id there is: kind.id is a smallserial, and
// snapshot.KindID is an int16, so 32767 is both the last id the database can
// issue and the value at which a KindID counter's increment wraps.
const kindIDTop = snapshot.KindID(math.MaxInt16)

// kindIDTopDeadline bounds every call the top-of-range tests make. A correct
// call returns in microseconds; the bound only turns a loop that never ends
// into a failure instead of a hung test binary.
const kindIDTopDeadline = 5 * time.Second

// kindIDTopView builds an overlay View whose kind table names exactly the
// given ids and whose highest carried kind is kindIDTop: a base snapshot
// naming every id but the top, and a delta segment that registers the top
// kind and carries a node of it -- how a live database's highest id reaches
// the replica. named must be ascending and end with kindIDTop.
func kindIDTopView(t *testing.T, named []snapshot.KindID) *snapshot.View {
	t.Helper()

	table := make(map[snapshot.KindID]string, len(named))
	for _, id := range named {
		if id != kindIDTop {
			table[id] = fmt.Sprintf("Kind%d", id)
		}
	}
	b := snapshot.NewBuilder(1)
	b.SetKinds(table)
	if err := b.AddNode(1, []snapshot.KindID{named[0]}, []byte(`{}`)); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	var sb snapshot.SegmentBuilder
	sb.AddKind(kindIDTop, fmt.Sprintf("Kind%d", kindIDTop))
	if err := sb.AddNodeState(2, []snapshot.KindID{kindIDTop}, []byte(`{}`)); err != nil {
		t.Fatalf("AddNodeState: %v", err)
	}
	view := snapshot.NewView(base).WithSegment(sb.Build())
	if got := view.MaxKindID(); got != kindIDTop {
		t.Fatalf("View.MaxKindID() = %d, want %d", got, kindIDTop)
	}
	return view
}

// kindIDLoopRunaway is what selectKindIDsCapped's callback panics with.
type kindIDLoopRunaway struct{}

// cappedKindIDSelection is selectKindIDsCapped's outcome: the call's own
// results, or how it was stopped.
type cappedKindIDSelection struct {
	ids     []snapshot.KindID
	err     error
	runaway bool // allow was asked about more kinds than the table names
	timeout bool // the call was still running at the deadline
}

// selectKindIDsCapped runs selectKindIDs(view, ...) on its own goroutine with
// an allow callback that panics on the call past namedKinds. A correct loop
// asks about each named kind once; one that revisits ids (a counter that
// wrapped past its bound) is stopped on its first repeat, after appending
// nothing beyond the kinds already named, so this never lets a runaway loop
// spin or allocate without bound. The deadline covers a loop that never
// reaches allow at all.
func selectKindIDsCapped(view *snapshot.View, namedKinds int) cappedKindIDSelection {
	var (
		result cappedKindIDSelection
		calls  atomic.Int64
	)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		defer func() {
			if r := recover(); r != nil {
				if _, isRunaway := r.(kindIDLoopRunaway); !isRunaway {
					panic(r)
				}
				result.runaway = true
			}
		}()
		result.ids, result.err = selectKindIDs(view, func(snapshot.KindID) bool {
			if calls.Add(1) > int64(namedKinds) {
				panic(kindIDLoopRunaway{})
			}
			return true
		})
	}()

	select {
	case <-finished:
		return result
	case <-time.After(kindIDTopDeadline):
		return cappedKindIDSelection{timeout: true}
	}
}

// TestSelectKindIDsTerminatesAtTheTopOfTheKindIDRange: with the highest carried
// kind at 32767, a `for k := KindID(1); k <= max; k++` counter wraps to
// -32768 instead of leaving the loop, and selectKindIDs then appends the
// named ids again on every lap without end -- an out-of-memory kill for the
// API on a database whose kind ids have run to the top of the smallserial.
// It must return each named id once, ascending, whether the table names a
// few ids or all of them.
func TestSelectKindIDsTerminatesAtTheTopOfTheKindIDRange(t *testing.T) {
	every := make([]snapshot.KindID, 0, math.MaxInt16)
	for id := 1; id <= math.MaxInt16; id++ {
		every = append(every, snapshot.KindID(id))
	}

	for _, tc := range []struct {
		name  string
		named []snapshot.KindID
	}{
		{"sparse table", []snapshot.KindID{1, 4, kindIDTop}},
		{"every id named", every},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := selectKindIDsCapped(kindIDTopView(t, tc.named), len(tc.named))
			switch {
			case res.timeout:
				t.Fatalf("selectKindIDs still running after %v", kindIDTopDeadline)
			case res.runaway:
				t.Fatalf("selectKindIDs did not terminate: it asked about a kind again after all %d named kinds, so its counter wrapped past MaxKindID %d", len(tc.named), kindIDTop)
			case res.err != nil:
				t.Fatalf("selectKindIDs: %v", res.err)
			}
			if !reflect.DeepEqual(res.ids, tc.named) {
				t.Fatalf("selectKindIDs returned %d ids, want the %d named ones in ascending order (first %v, last %v)", len(res.ids), len(tc.named), res.ids[:min(3, len(res.ids))], res.ids[max(0, len(res.ids)-2):])
			}
		})
	}
}

// TestTryRelQueriesServeTheHighestKindID drives the two listings that
// resolve kind names up front, through their public entry points, on a view
// whose delta carries an edge of kind 32767. Each call is bounded by a
// deadline, so a kind id loop that never ends fails the test rather than
// hanging it.
func TestTryRelQueriesServeTheHighestKindID(t *testing.T) {
	base := buildRelSpecSnapshot(t)
	var sb snapshot.SegmentBuilder
	sb.AddKind(kindIDTop, "Owns")
	sb.AddEdgeState(301, 1, 3, kindIDTop)
	view := snapshot.NewView(base).WithSegment(sb.Build())
	if got := view.MaxKindID(); got != kindIDTop {
		t.Fatalf("View.MaxKindID() = %d, want %d", got, kindIDTop)
	}

	byName := relSpecKindByName()
	byName["Owns"] = kindIDTop
	names := relSpecKindNames()
	names[kindIDTop] = graph.StringKind("Owns")
	e := newOverlayTestEngine(t, view, byName, names)
	ctx := context.Background()

	// within runs call on its own goroutine, so a loop that never returns
	// fails the test at the deadline. call records what it saw into locals;
	// the assertions run here, on the test's goroutine.
	within := func(what string, call func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			call()
		}()
		select {
		case <-done:
		case <-time.After(kindIDTopDeadline):
			t.Fatalf("%s still running after %v: its kind id loop does not end at MaxKindID %d", what, kindIDTopDeadline, kindIDTop)
		}
	}

	var (
		kindRows   []graph.RelationshipKindsResult
		kindServed bool
	)
	within("TryRelFetchKinds", func() {
		var cursor graph.Cursor[graph.RelationshipKindsResult]
		if cursor, kindServed = e.TryRelFetchKinds(ctx, recognize.RelSpec{EdgeKinds: edgeKinds("Owns")}); kindServed {
			defer cursor.Close()
			for row := range cursor.Chan() {
				kindRows = append(kindRows, row)
			}
		}
	})
	if !kindServed {
		t.Fatalf("TryRelFetchKinds declined at MaxKindID %d", kindIDTop)
	}
	if len(kindRows) != 1 || uint64(kindRows[0].ID) != 301 || uint64(kindRows[0].StartID) != 1 || uint64(kindRows[0].EndID) != 3 || kindRows[0].Kind == nil || kindRows[0].Kind.String() != "Owns" {
		t.Fatalf("TryRelFetchKinds rows = %+v, want the one Owns edge 301 (1 -> 3)", kindRows)
	}

	var (
		stepRows   []string
		stepServed bool
	)
	within("TryRelQueryRows", func() {
		var result graph.Result
		if result, stepServed = e.TryRelQueryRows(ctx, recognize.RelSpec{StartIDs: []graph.ID{1}}, recognize.ProjectionStepOutbound, true); stepServed {
			defer result.Close()
			var (
				farID    graph.ID
				farKinds graph.Kinds
				relID    graph.ID
				relKind  graph.Kind
			)
			for result.Next() {
				if err := result.Scan(&farID, &farKinds, &relID, &relKind); err != nil {
					stepRows = append(stepRows, "scan error: "+err.Error())
					return
				}
				stepRows = append(stepRows, fmt.Sprintf("%d/%v/%d/%v", farID, farKinds, relID, relKind))
			}
		}
	})
	if !stepServed {
		t.Fatalf("TryRelQueryRows declined at MaxKindID %d", kindIDTop)
	}
	want := []string{"5/[Group]/101/MemberOf", "3/[Computer]/103/AdminTo", "4/[Computer]/107/AdminTo", "3/[Computer]/301/Owns"}
	if !reflect.DeepEqual(stepRows, want) {
		t.Fatalf("TryRelQueryRows rows = %v, want %v", stepRows, want)
	}
}
