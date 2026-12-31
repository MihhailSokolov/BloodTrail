// SPDX-License-Identifier: Apache-2.0

// serve_cypher.go implements the materialization layer between
// the in-memory Cypher interpreter (internal/engine/interpret's Plan/
// Execute) and dawgs' graph.Result contract: turning a snapshot.NodeID/
// interpret.EdgeRef/interpret.PathVal into a full *graph.Node/*graph.
// Relationship/graph.Path, and wrapping a fully-materialized interpret.
// ResultSet as a graph.Result (cypherRowsResult) the way pathResult
// (result.go) and rowResult (rowresult.go) already wrap the engine's two
// earlier serving pipelines.
//
// engine.go's TryCypher wires all of this together, via
// safeExecuteCypher/buildCypherRowsResult, into a served graph.Result.
// Everything here is otherwise pure, snapshot-only
// materialization: no I/O, no PostgreSQL round trip, nothing that can fail
// on its own once built -- the one error a cypherRowsResult reports, as
// rowResult's does, is the request's cancellation while its rows are read.

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// Budget/batch constants for the Cypher interpreter pipeline, whose
// designated home is this file.
//
// The constants below cap what happens to rows and edge lookups after
// planning. The hop count of an unbounded variable-length relationship
// pattern is not one of them: it is the dawgs dialect's
// (dialect.Dialect.ExpansionDepthCap, resolved at plan time by
// interpret.Plan) -- 15 under dawgs v0.x, and none under v1.0, where these
// budgets are what bound a walk.
const (
	// maxCypherRows caps the number of rows a served Cypher query may
	// produce, mirroring interpret.Budgets.MaxRows -- the executor already
	// enforces this during materialization (interpret.ErrBudget), so a
	// caller wiring interpret.Execute for the TryCypher pipeline
	// is expected to pass Budgets{MaxRows: maxCypherRows, ...} rather than
	// leave it unbounded.
	maxCypherRows = 100_000

	// maxCypherWork caps interpret.Budgets.MaxWork, the executor's generic
	// per-query work-unit counter (nodes scanned, adjacency slots inspected,
	// rows produced -- see interpret.Budgets' own doc). 1<<28 is generous
	// enough for any query this interpreter is expected to serve locally
	// while still bounding a pathological pattern (e.g. a dense var-length
	// expansion) well short of the kind of runaway cost that would make
	// local serving slower than simply delegating to PostgreSQL.
	maxCypherWork = 1 << 28

	// maxCypherLiveRows caps what a query holds at once
	// (Budgets.MaxLiveRows): 2,000,000 rows, and as many times
	// interpret.LiveRowBytes, about 2 GB, of rows and what is kept beside
	// them. maxCypherWork above cannot bound memory: it is cumulative and
	// counts adjacency slots alongside rows, so the value that lets a
	// legitimate deep traversal inspect 268M slots also lets a pathological
	// one hold 268M live rows -- tens of gigabytes. That is not
	// hypothetical: the 500k benchmark's heaviest shape
	// (`(u)-[:MemberOf|AdminTo*1..]->(c:Computer)` under an aggregate)
	// peaked at 6.7 GiB and OOM-killed the container rather than declining.
	//
	// 2,000,000 is about four times the largest legitimate intermediate the
	// shipped corpus produces (a ~500k-member group listing). Rows of a one-
	// or two-step pattern take 170 to 1,000 bytes and reach the row limit
	// first; rows a query's text makes wider reach the byte limit first. Past
	// either, PostgreSQL serves the query -- more slowly, but it spills to
	// disk instead of dying.
	maxCypherLiveRows = 2_000_000

	// maxCypherAnswerBytes caps the answer built from a query's rows,
	// together with those rows (materializeCypherRows), at the bytes the
	// query itself may hold.
	maxCypherAnswerBytes = maxCypherLiveRows * interpret.LiveRowBytes

	// edgePropsBatchSize caps how many database edge ids one edge-property
	// hydration query batches into a single `WHERE id = ANY($1)`
	// round trip, mirroring hydrate.go's own edgeBatchSize for node/edge
	// hydration (500 triples there; edge-id-only batches here can run much
	// larger since each bound parameter is a single uint64, not a three-
	// column triple).
	edgePropsBatchSize = 10_000
)

// --- TryCypher pipeline support -------------------------------------------
//
// collectEdgeIDs and cypherExecReason are the two pieces of the
// TryCypher pipeline (engine.go) that are pure functions of an already-
// executed interpret.ResultSet/error rather than engine.Engine methods in
// their own right, so -- like this file's materialization helpers above and
// projectionValueKinds below -- they live here rather than in engine.go
// itself.

// collectEdgeIDs gathers every database edge id any OutEdge or OutPath
// column of rs's rows references, resolved through interpret.EdgeRef's own
// overlay-aware DatabaseID (e.Fwd's forward-CSR index when !snap.Overlay(),
// e.EdgeID directly otherwise -- see EdgeRef's doc) to the database edge id
// materializeEdge/materializePath ultimately need -- exactly the key
// hydrateEdgePropsByID batches on.
//
// The returned slice may contain duplicates (the same edge reached via two
// different rows) and is in no particular order: hydrateEdgePropsByIDBatched
// already deduplicates its input before issuing any query (dedupeUint64s), so
// there is no reason to do that work twice for a query returning one edge or
// path. A row of several gives each edge once: a query can return one path in
// as many columns as it likes, and the ids of all of them would take more than
// the rows they came from. A nil/empty return means rs carries no edge or path
// value at all -- TryCypher's own signal to skip hydration entirely for a
// pure-scalar/node result that never touched anything hydration could affect.
// (Write-through (apply.go) retired the post-hydration recheck this doc used
// to name here -- a published View is immutable and current for the whole life
// of the query that captured it, so there is nothing left to recheck after
// hydration either.)
//
// It fails with ctx's error if the request ends while it runs.
func collectEdgeIDs(ctx context.Context, snap *snapshot.View, rs *interpret.ResultSet) ([]uint64, error) {
	var ids []uint64
	var seen map[uint64]struct{}
	unchecked := 0
	for _, row := range rs.Rows {
		if unchecked += 1 + len(row); unchecked >= cancelCheckInterval {
			unchecked = 0
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		several := edgeColumns(row) > 1
		if several && seen == nil {
			seen = map[uint64]struct{}{}
		}
		add := func(id uint64) {
			if several {
				if _, dup := seen[id]; dup {
					return
				}
				seen[id] = struct{}{}
			}
			ids = append(ids, id)
		}
		for _, v := range row {
			switch v.Kind {
			case interpret.OutEdge:
				add(v.Edge.DatabaseID(snap))
			case interpret.OutPath:
				if v.Path == nil {
					continue
				}
				for _, e := range v.Path.Edges {
					add(e.DatabaseID(snap))
				}
			}
		}
	}
	return ids, nil
}

// edgeColumns is how many of row's columns are an edge or a path.
func edgeColumns(row []interpret.OutVal) int {
	n := 0
	for i := range row {
		if row[i].Kind == interpret.OutEdge || row[i].Kind == interpret.OutPath {
			n++
		}
	}
	return n
}

// projectsEdgeOrPath reports whether q returns an edge or a path: a RETURN
// item that is a bare variable named as a relationship or a path in one of
// q's patterns, OPTIONAL MATCH ones included. Those are the only items
// interpret projects as interpret.OutEdge or OutPath (its projectItem), so
// they are the only ones whose rows hydration completes from PostgreSQL
// (collectEdgeIDs). It is TryCypher's pre-check under write load, so a false
// answer only costs an execution the guard then declines, and a true one
// where the item turns out to hold no edge (a name a later WITH rebinds, an
// OPTIONAL MATCH that matched nothing, no row at all) only declines an
// answer PostgreSQL then gives.
func projectsEdgeOrPath(q *interpret.Query) bool {
	names := map[string]bool{}
	for i := range q.Parts {
		for p := &q.Parts[i]; p != nil; p = p.Optional {
			for _, step := range p.Chains {
				if step.EdgeSym != "" {
					names[step.EdgeSym] = true
				}
				if step.PathSym != "" {
					names[step.PathSym] = true
				}
			}
		}
	}
	for _, item := range q.Returning.Items {
		if v, ok := unwrapParens(item.Expr).(*cypher.Variable); ok && v != nil && names[v.Symbol] {
			return true
		}
	}
	return false
}

// cypherExecReason maps one interpret.Execute error to the TryCypher decline
// reason it logs, per this pinned sentinel-to-reason table:
// interpret.ErrBudget (one of Budgets, or maxCypherAnswerBytes, was exceeded) ->
// reasonBudget; interpret.ErrCollation (the answer depends on PostgreSQL's
// own collation) -> reasonCollation; interpret.ErrSelfEndpoint (mirrors
// servePathQuery's own reasonSelfEndpoint decline, reused rather than
// duplicated) -> reasonSelfEndpoint; interpret.ErrRuntimeCast,
// interpret.ErrNotComparable, and interpret.ErrUnsupported (a runtime type
// mismatch, a non-orderable comparison, and an AST shape the evaluator
// itself does not recognize, respectively -- see each sentinel's own doc in
// interpret/eval.go and interpret/value.go) -> reasonUnsupported, the same
// "delegate, no further diagnosis needed" bucket Plan's own decline already
// uses; interpret.ErrUnknownDialect -> reasonDialect, the reason TryCypher
// itself declines with before executing under dialect.Unknown. It also maps
// buildCypherRowsResult's two errors, which come after execution:
// errCypherPanic -> reasonPanic, as for Execute, and errNumberSpelling ->
// reasonNumberSpelling.
//
// Every other error -- including interpret's own unexported
// errUnsupportedStep sentinel, which exec.go's doc comment deliberately
// keeps unexported so that no caller (this one included) ever special-cases
// it -- falls to reasonError, matching servePathQuery's own identical
// catch-all. This is a deliberate, documented departure from naming
// errUnsupportedStep's bucket "unsupported" explicitly: Go simply has no way
// to errors.Is against an identifier this package does not export, and
// exec.go's own doc explains why that is intentional, not an oversight this
// function should work around (e.g. by matching on err.Error() text, which
// would be one internal rename away from silently breaking). The decline
// behavior -- return false, let the caller delegate to PostgreSQL -- is
// identical either way; only the logged reason attr's exact label differs
// for that one internal case.
func cypherExecReason(err error) string {
	switch {
	case errors.Is(err, errCypherPanic):
		return reasonPanic
	case errors.Is(err, errNumberSpelling):
		return reasonNumberSpelling
	case errors.Is(err, interpret.ErrUnknownDialect):
		return reasonDialect
	case errors.Is(err, interpret.ErrBudget):
		return reasonBudget
	case errors.Is(err, interpret.ErrCollation):
		return reasonCollation
	case errors.Is(err, interpret.ErrSelfEndpoint):
		return reasonSelfEndpoint
	case errors.Is(err, interpret.ErrRuntimeCast), errors.Is(err, interpret.ErrNotComparable), errors.Is(err, interpret.ErrUnsupported):
		return reasonUnsupported
	default:
		return reasonError
	}
}

// errCypherPanic is safeExecuteCypher's own sentinel, wrapped (via %w, so
// errors.Is still finds it) around whatever recover() returned, letting
// cypherExecReason (above) recognize a recovered panic as a distinct
// decline reason (reasonPanic) rather than folding it into the generic
// reasonError bucket.
var errCypherPanic = errors.New("interpret: recovered panic during Execute")

// errNumberSpelling is newCypherRowsResult's refusal under dialect.V1 to
// materialise a node that holds a number whose stored spelling is not the
// canonical rendering of its float64 (snapshot's propKindNumberNonCanonical,
// e.g. 9007199254740993 or 1.0). dawgs v1.0 returns such a number as its
// exact int64, or types it float64 by its spelling, and the replica keeps
// neither, only the float64 and the mark. It also labels a list or object
// the node holds that the v1.0 decoder fails on (PropNodeMapExact refuses
// the bag either way), which declines with the same reason.
// cypherExecReason maps it to reasonNumberSpelling.
var errNumberSpelling = errors.New("engine: a node to return holds a number whose spelling the replica does not keep")

// executeCypher is interpret.Execute, called through this package-level
// variable rather than directly so a test can substitute a function that
// deliberately panics -- proving safeExecuteCypher's recover (below)
// actually converts that into errCypherPanic, without needing to first find
// a genuinely poisonous (*interpret.Query, interpret.Env) pair that
// provokes a real panic from outside the interpret package. Production
// code never reassigns this.
var executeCypher = interpret.Execute

// safeExecuteCypher runs executeCypher (interpret.Execute in production)
// under a recover, converting any panic into a plain error (wrapping
// errCypherPanic) rather than letting it propagate out of TryCypher and
// crash whatever goroutine is holding TryCypher's caller -- a
// fail-safe backstop. This package's interpreter is not proven panic-free
// by construction (unlike interpret.Plan, which already carries its own
// top-level recover), so this and buildCypherRowsResult's identical
// recover on the materialization side (below) together make "a panic
// reaching a caller after TryCypher has already returned true" impossible
// regardless of what future interpreter bug might otherwise cause one.
func safeExecuteCypher(env *interpret.Env, q *interpret.Query, b interpret.Budgets) (rs *interpret.ResultSet, err error) {
	defer func() {
		if r := recover(); r != nil {
			rs, err = nil, fmt.Errorf("%w: %v", errCypherPanic, r)
		}
	}()
	return executeCypher(env, q, b)
}

// --- Node/edge/path materialization -----------------------------------

// materializeNode builds a full graph.Node value for a snapshot's dense
// node id, mirroring what the pg driver would decode from the same node's
// own `node` table row: ID from GraphIDs (the node's database id), Kinds
// resolved from the node's own kind_ids slice (NodeKinds[KindOffsets[n]:
// KindOffsets[n+1]]) through the snapshot's own local KindTable -- in
// exactly the array order Builder.AddNode originally received them,
// matching interpret/eval.go's evalLabelsFunction's identical "no sorting
// or deduplication" contract for labels(n) -- and Properties built directly
// from Props.NodeMap(n) via graph.AsProperties, which aliases the map
// rather than copying it (see graph.AsProperties' doc comment): NodeMap
// already allocates a fresh map on every call, so this aliasing is safe.
//
// A KindID present in NodeKinds that snap.Kinds cannot resolve to a name is
// silently skipped from the result rather than surfaced as a placeholder
// Kind -- mirroring evalLabelsFunction's own identical skip, so labels(n)
// and a materialized node's own Kinds field never disagree. This is
// expected to be unreachable in practice: snap.Kinds is built from the
// database's entire global `kind` table (see LoadSnapshot), independent of
// which kinds any one node happens to carry, so every KindID a node's
// kind_ids slice can contain was already registered there.
//
// This is the node as dialect.Legacy returns it: every number a float64, as
// encoding/json decodes it. materializeNodeAs chooses between it and the V1
// rules.
func materializeNode(snap *snapshot.View, n snapshot.NodeID) *graph.Node {
	return graph.NewNode(graph.ID(snap.GraphID(n)), graph.AsProperties(snap.PropNodeMap(n)), nodeKinds(snap, n)...)
}

// nodeKinds resolves node n's kind ids to kinds, in array order, skipping an
// id the kind table cannot name -- see materializeNode's doc.
func nodeKinds(snap *snapshot.View, n snapshot.NodeID) graph.Kinds {
	kindIDs := snap.KindIDsOf(n)
	kinds := make(graph.Kinds, 0, len(kindIDs))
	for _, id := range kindIDs {
		if name, ok := snap.Kinds().Name(id); ok {
			kinds = append(kinds, graph.StringKind(name))
		}
	}
	return kinds
}

// materializeNodeAs is materializeNode under dialect d's value rules.
// dialect.Legacy is materializeNode itself. dialect.V1 types each property
// value the way dawgs v1.0's JSON codec decodes the node's jsonb
// (nodePropertiesV1), and fails with errNumberSpelling when the node holds
// a number whose spelling the replica does not keep. dialect.Unknown has no
// rule set and fails with interpret.ErrUnknownDialect.
func materializeNodeAs(snap *snapshot.View, n snapshot.NodeID, d dialect.Dialect) (*graph.Node, error) {
	switch d {
	case dialect.Legacy:
		return materializeNode(snap, n), nil
	case dialect.V1:
		props, ok := nodePropertiesV1(snap, n)
		if !ok {
			return nil, errNumberSpelling
		}
		return graph.NewNode(graph.ID(snap.GraphID(n)), graph.AsProperties(props), nodeKinds(snap, n)...), nil
	default:
		return nil, interpret.ErrUnknownDialect
	}
}

// materializeEdge builds a full graph.Relationship for one forward-CSR
// slot: ID/Kind from that slot's own OutEdgeIDs/OutKinds entries, StartID/
// EndID from GraphIDs at the slot's source and target dense ids. props is
// supplied by the caller (the edge-property hydration the TryCypher
// pipeline performs) and passed straight through -- this function never inspects
// edgeProps itself, so an empty, non-nil *graph.Properties (e.g. from a
// test, or from edgePropsFor's own missing-entry fallback below) is exactly
// as valid a props argument as a fully hydrated one.
//
// !snap.Overlay(): e.Fwd is always a *forward* CSR index, whether the edge
// itself was originally discovered by walking a node's outgoing adjacency or
// its incoming one: see EdgeRef's own doc comment (interpret/eval.go) -- a
// reverse-CSR-discovered edge is already translated to its forward index
// via Snap.InEdgeIdx before it ever reaches a Row, so this function (like
// every other reader of an EdgeRef in the interpret package) only ever
// needs to read the forward arrays.
//
// The slot's source node is not itself stored per-slot -- OutTargets/
// OutKinds/OutEdgeIDs are aligned to the *target* side only, addressed by a
// flat forward-CSR index that spans every source node's segment
// contiguously -- so it is recovered by binary-searching OutOffsets, the
// same CSR row-pointer array interpret/eval.go's adjacency walks by adding
// its own loop index to OutOffsets[bound] (see adjCandidate's doc comment
// there). edgeSource below inverts that arithmetic for a caller that has
// only the resulting flat index left.
//
// snap.Overlay(): e.Fwd has no forward-CSR slot to name at all for a delta
// edge (EdgeRef's own doc), so start/end/kind instead resolve through
// snap.EdgeStateByID(e.EdgeID) -- overlay-complete over base, delta-added,
// and delta-upserted edges alike (its own doc). This always hits for an
// EdgeRef this package's own executors produced (it was minted from a live
// OutEdges/InEdges yield against this exact snap), so the miss case is left
// unguarded here the same way Kind's doc explains.
func materializeEdge(snap *snapshot.View, e interpret.EdgeRef, props *graph.Properties) *graph.Relationship {
	var start, end snapshot.NodeID
	var kind snapshot.KindID
	edgeID := e.DatabaseID(snap)
	if !snap.Overlay() {
		fwd := e.Fwd
		start = edgeSource(snap, fwd)
		end = snap.Base().OutTargets[fwd]
		kind = snap.Base().OutKinds[fwd]
	} else {
		start, end, kind, _ = snap.EdgeStateByID(edgeID)
	}
	name, _ := snap.Kinds().Name(kind)

	return graph.NewRelationship(
		graph.ID(edgeID),
		graph.ID(snap.GraphID(start)),
		graph.ID(snap.GraphID(end)),
		props,
		graph.StringKind(name),
	)
}

// edgeSource returns the dense NodeID that owns forward-CSR slot fwd -- the
// unique i such that OutOffsets[i] <= fwd < OutOffsets[i+1]. OutOffsets
// (length NodeCount()+1) is a monotonically non-decreasing prefix sum of
// each node's out-degree by construction (snapshot/builder.go's
// packForward: offsets[i+1] = offsets[i] + degree[i]), so sort.Search can
// find the smallest i with OutOffsets[i+1] > fwd -- exactly that unique
// row, including correctly skipping over any zero-out-degree node whose
// segment is empty (OutOffsets[i] == OutOffsets[i+1]).
func edgeSource(snap *snapshot.View, fwd uint64) snapshot.NodeID {
	n := len(snap.Base().OutOffsets) - 1
	i := sort.Search(n, func(i int) bool { return snap.Base().OutOffsets[i+1] > fwd })
	return snapshot.NodeID(i)
}

// materializePath builds a full graph.Path from a *interpret.PathVal:
// Nodes materialized via materializeNode in traversal order (Nodes[i]
// connected to Nodes[i+1] by Edges[i], per PathVal's own doc comment in
// interpret/exec.go), Edges via materializeEdge. edgeProps supplies each
// edge's properties, keyed by database edge id (e.DatabaseID(snap)) --
// deliberately a plain edge-id key rather than the (start, end, kind)
// triple hydrate.go's older edgeKey uses, since materializeEdge already
// derives start/end/kind from the snapshot alone; the hydration query
// needs nothing more than a `WHERE id = ANY($1)` over the edge table to
// produce this map.
//
// A PathVal edge with no corresponding edgeProps entry gets an empty,
// non-nil *graph.Properties (via edgePropsFor) rather than an error: this
// function has no way to distinguish "not yet hydrated" from "hydrated as
// genuinely empty", and the TryCypher execution model is
// responsible for guaranteeing every edge a materialized path can reference
// was included in that path's own hydration batch before this function is
// ever called -- so a missing entry here would only reflect a caller bug
// upstream, which is not this function's job to detect or report.
//
// A nil p returns the zero graph.Path{} rather than panicking -- purely
// defensive, since nothing in that execution model is expected
// to call this with a nil *PathVal (OutVal.Path is always non-nil whenever
// OutVal.Kind is OutPath).
//
// This is the path as dialect.Legacy returns it; materializePathAs takes the
// dialect.
func materializePath(snap *snapshot.View, p *interpret.PathVal, edgeProps map[uint64]*graph.Properties) graph.Path {
	path, _ := materializePathAs(snap, p, edgeProps, dialect.Legacy) // Legacy never fails
	return path
}

// materializePathAs is materializePath with each node materialised under
// dialect d's value rules (materializeNodeAs), failing as that does. Edge
// properties need no rule of their own: they were read from PostgreSQL
// through the serving pool (servePool), which keeps BloodHound's pool's JSON
// codec and so has already decoded them the way the stock driver does.
func materializePathAs(snap *snapshot.View, p *interpret.PathVal, edgeProps map[uint64]*graph.Properties, d dialect.Dialect) (graph.Path, error) {
	if p == nil {
		return graph.Path{}, nil
	}

	nodes := make([]*graph.Node, len(p.Nodes))
	for i, n := range p.Nodes {
		node, err := materializeNodeAs(snap, n, d)
		if err != nil {
			return graph.Path{}, err
		}
		nodes[i] = node
	}

	edges := make([]*graph.Relationship, len(p.Edges))
	for i, e := range p.Edges {
		edges[i] = materializeEdge(snap, e, edgePropsFor(snap, edgeProps, e))
	}

	return graph.Path{Nodes: nodes, Edges: edges}, nil
}

// edgePropsFor looks up e's hydrated properties in edgeProps by database
// edge id, falling back to a fresh, empty *graph.Properties (never nil)
// when absent. Shared by materializePath (per-edge, for every edge on a
// path) and materializeValue below (for a bare, top-level OutEdge
// projection column) so the two never disagree on the missing-entry
// fallback -- see materializePath's doc for why absence is not treated as
// an error here.
func edgePropsFor(snap *snapshot.View, edgeProps map[uint64]*graph.Properties, e interpret.EdgeRef) *graph.Properties {
	if props, ok := edgeProps[e.DatabaseID(snap)]; ok && props != nil {
		return props
	}
	return graph.NewProperties()
}

// --- Scalar double-decode ------------------------------------------------

// decodeScalarString mirrors dawgs' pg driver's decodeJSONValue string
// branch (drivers/pg/result.go:81-99, dawgs@v0.8.0, through v0.9.3; dawgs
// v1.0 dropped it, so only dialect.Legacy applies it) byte for byte: a scalar
// string whose strings.TrimSpace begins with '{', '[', or '"' is assumed to
// be one more layer of JSON-encoded text -- pg's own jsonb text rendering
// of an object/array/string scalar column -- and is re-parsed via
// json.Unmarshal. On parse failure, or when the trimmed value is empty, or
// when it does not start with one of those three bytes, the original
// string is returned completely unchanged: dawgs' own decodeJSONValue
// reports ok=false in exactly those cases, and its caller (decodeJSONValues)
// then leaves the original raw value in place rather than substituting
// anything -- so mirroring that requires returning the pre-trim, original
// string s itself, not the trimmed copy, whenever decoding does not apply.
func decodeScalarString(s string) any {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) == 0 {
		return s
	}
	switch trimmed[0] {
	case '{', '[', '"':
	default:
		return s
	}

	var decoded any
	if err := json.Unmarshal([]byte(trimmed), &decoded); err == nil {
		return decoded
	}
	return s
}

// --- Projection value-kind resolution ------------------------------------

// valueKind names the pg-parity conversion a materialized scalar column
// needs beyond the interpreter's own value model, in which every number is
// a float64 (interpret/value.go's package doc; evalIDFunction's and
// evalSizeFunction's docs for why the evaluator keeps even integer-valued
// calls float64). Under dialect.Legacy valueDefault applies none: the
// interpreter's post-JSON value (nil | string | float64 | bool | []any |
// map[string]any) passes through materializeScalar unchanged, aside from
// decodeScalarString's double-decode rule, which applies to every kind
// except valueText. Under dialect.V1 a valueDefault column is a jsonb one,
// whose numbers dawgs v1.0's codec types (materializeScalarV1).
//
// Only the integer column types have a kind here. A column PostgreSQL types
// numeric -- datetime().epochseconds/.epochmillis, arithmetic over numeric
// literals alone -- has no float64 rendering that matches it, so Plan
// declines those projections outright (interpret's projectionTypingOK)
// rather than giving them a kind.
type valueKind uint8

const (
	// valueDefault applies to every projection item none of the kinds
	// below claims: a property lookup, a node/edge/path variable, float8
	// arithmetic over a property, labels(), split(), and the like.
	valueDefault valueKind = iota
	// valueText applies to a projection PostgreSQL renders as a `text`
	// column rather than jsonb -- toLower()/toUpper()/coalesce()/type(), a
	// bare string literal (projectsTextColumn), and a bare reference to a
	// WITH-carried string constant (projectionValueKinds). It carries no
	// numeric conversion; what it changes is that the scalar double-decode
	// is NOT applied, matching dawgs' own decode-by-column-type rule.
	// (dawgs v1.0 keeps coalesce() jsonb: projectionValueKindsAs.)
	valueText
	// valueInt64 applies to id(), to a coalesce() dawgs types int8
	// (interpret.CoalesceIsInt8), and to any bare reference (renamed or not)
	// to a COUNT alias, a WITH's or a RETURN aggregate's -- all int8 in pg --
	// and, under dialect.V1, to size() (projectionValueKindsAs).
	valueInt64
	// valueInt32 applies to size() under dialect.Legacy -- pg-parity int32.
	valueInt32
	// valueFloat8 applies to arithmetic, which Plan serves only where
	// PostgreSQL computes it in double precision (interpret's
	// projectionTypingOK): a float8 column. Under dialect.Legacy it is
	// valueDefault, since a jsonb number decodes to a float64 there too;
	// under dialect.V1 it keeps an integral result a float64 where a jsonb
	// column's would be an int64.
	valueFloat8
)

// projectionValueKinds resolves each of q.Returning.Items' pg-parity output
// type, index-aligned with q.Returning.Items -- and therefore with every
// interpret.ResultSet.Keys/Rows[i] column interpret.Execute produces from
// the same *interpret.Query, since Plan/Execute share exactly this column
// ordering (interpret.ResultSet's own doc comment).
//
// ProjectionOutput.BareCallKind ("id" -> valueInt64, "size" -> valueInt32)
// flags the integer-typed calls directly at plan time -- see
// interpret/plan.go's bareCallKind/projectionTypingOK; the datetime() epoch
// accessors it also recognizes never reach a served RETURN, since pg types
// them numeric. COUNT is the exception, and it needs
// a second pass here rather than a BareCallKind of its own: a COUNT never
// reaches RETURN as its own expression. `WITH COUNT(sym) AS alias` flows
// into RETURN as a bare reference to alias, and a RETURN-position
// `RETURN count(x)` is desugared (interpret's desugarReturnAggregates) into
// Query.ReturnGroup plus a RETURN of a bare reference to a synthetic alias.
// Either way the RETURN item is indistinguishable from any other scalar
// carry-over, so this resolver collects every COUNT alias declared by any
// Part's WithClause AND by q.ReturnGroup, and flags a RETURN item as
// valueInt64 whenever its own expression is a bare reference to one of
// them, however deeply parenthesized, and regardless of whether the RETURN
// item renames the column via AS. The executor stores every count as
// float64 (interpret's applyAggregate and runKindCount alike); pg types
// count() as int8, which is the int64 materializeScalar converts it to.
//
// A WITH-carried string constant (`WITH '[1]' AS s`) is the same kind of
// carry-over: PostgreSQL keeps it a text column (`select '[1]' as i0`), so a
// RETURN item that is a bare reference to one, however parenthesized or
// renamed, is valueText and must not be decoded even when its text looks
// like JSON.
//
// A RETURN item that is arithmetic is valueFloat8 (projectsFloat8), which
// only dialect.V1's rules tell apart from valueDefault.
func projectionValueKinds(q *interpret.Query) []valueKind {
	countAliases := map[string]bool{}
	textConstAliases := map[string]bool{}
	groups := make([]*interpret.WithClause, 0, len(q.Parts)+1)
	for i := range q.Parts {
		groups = append(groups, q.Parts[i].With)
	}
	groups = append(groups, q.ReturnGroup)
	for _, wc := range groups {
		if wc == nil {
			continue
		}
		for _, agg := range wc.Aggregates {
			if agg.Count != nil {
				countAliases[agg.Alias] = true
			}
		}
		for _, constant := range wc.Constants {
			if _, isString := constant.Value.(string); isString {
				textConstAliases[constant.Alias] = true
			}
		}
	}

	kinds := make([]valueKind, len(q.Returning.Items))
	for i, item := range q.Returning.Items {
		switch item.BareCallKind {
		case "id":
			kinds[i] = valueInt64
			continue
		case "size":
			kinds[i] = valueInt32
			continue
		}
		if v, ok := unwrapParens(item.Expr).(*cypher.Variable); ok && v != nil {
			if countAliases[v.Symbol] {
				kinds[i] = valueInt64
				continue
			}
			if textConstAliases[v.Symbol] {
				kinds[i] = valueText
				continue
			}
		}
		// `coalesce(n.x, 0)` is `coalesce(...::int8, 0)::int8` in pg: an
		// int8 column, not the text one projectsTextColumn assumes for
		// every coalesce.
		if interpret.CoalesceIsInt8(item.Expr) {
			kinds[i] = valueInt64
			continue
		}
		if projectsTextColumn(item.Expr) {
			kinds[i] = valueText
			continue
		}
		if projectsFloat8(item.Expr) {
			kinds[i] = valueFloat8
		}
	}
	return kinds
}

// projectionValueKindsAs is projectionValueKinds under dialect d. Under
// dialect.Legacy it is projectionValueKinds. dawgs v1.0 changes two column
// types (spec 3.2, S13 and S15):
//
//   - size() is `cypher_size(...)::int8`, an int8 column, where v0.x's
//     `jsonb_array_length(...)::int` is int4. Plan serves size() of a
//     property lookup only, which is the argument v1.0 hands cypher_size;
//     an array-typed argument (`size(split(...))`) would still be
//     `cardinality(...)::int` there.
//   - coalesce() is jsonb (`coalesce(nullif(p -> 'x', 'null'), ...)::jsonb`),
//     where v0.x casts it to text or to the literal's type. Its value is the
//     stored one (interpret's evalCoalesceV1), so the column takes the jsonb
//     rules, valueDefault.
func projectionValueKindsAs(q *interpret.Query, d dialect.Dialect) []valueKind {
	kinds := projectionValueKinds(q)
	if d != dialect.V1 {
		return kinds
	}
	for i, item := range q.Returning.Items {
		if item.BareCallKind == "size" {
			kinds[i] = valueInt64
			continue
		}
		if fi, ok := unwrapParens(item.Expr).(*cypher.FunctionInvocation); ok && fi != nil && strings.EqualFold(fi.Name, cypher.CoalesceFunction) {
			kinds[i] = valueDefault
		}
	}
	return kinds
}

// projectsFloat8 reports whether a RETURN item is arithmetic. Plan serves an
// item holding arithmetic only when the whole item is built from property
// reads and float literals (interpret's isFloat8Arithmetic), so it is
// arithmetic at the top, under any parentheses, and PostgreSQL's column is
// float8.
func projectsFloat8(expr cypher.Expression) bool {
	switch unwrapParens(expr).(type) {
	case *cypher.ArithmeticExpression, *cypher.UnaryAddOrSubtractExpression:
		return true
	}
	return false
}

// projectsTextColumn reports whether dawgs renders this RETURN item as a
// PostgreSQL `text` column rather than a jsonb one -- the distinction that
// decides whether the scalar double-decode applies at all.
//
// dawgs' own decodeJSONValues (drivers/pg/result.go) consults each column's
// DataTypeOID and decodes ONLY JSON/JSONB columns, leaving a text column's
// value exactly as PostgreSQL returned it. decodeScalarString mirrors the
// decode faithfully but was applied to every string regardless of column
// type, so a text-typed projection of a property whose own text happens to
// look like JSON came back decoded here and undecoded from PostgreSQL:
// `toLower(n.name)` over a name of `{"A": 1}` returned map[string]any here
// and the plain string from stock BloodHound, and a name of `"Admins"` lost
// its quotes.
//
// The shapes listed here are the ones dawgs' translator explicitly casts to
// text (toLower/toUpper render as `lower(...)::text`, coalesce sets
// CastType Text, type() is `kind_name(...)::text`) plus a bare string
// literal, which PostgreSQL never types as jsonb. Everything else keeps the
// decode, which is what a bare property lookup -- the jsonb column the rule
// exists for -- needs. A reference to a WITH-carried string constant is text
// too, but only the query knows which aliases are constants, so
// projectionValueKinds handles that one.
func projectsTextColumn(expr cypher.Expression) bool {
	switch e := unwrapParens(expr).(type) {
	case *cypher.FunctionInvocation:
		if e == nil {
			return false
		}
		switch strings.ToLower(e.Name) {
		case cypher.ToLowerFunction, cypher.ToUpperFunction, cypher.CoalesceFunction, cypher.EdgeTypeFunction:
			return true
		}
	case *cypher.Literal:
		if e == nil || e.Null {
			return false
		}
		_, isString := e.Value.(string)
		return isString
	}
	return false
}

// unwrapParens strips any number of *cypher.Parenthetical wrappers off expr,
// mirroring interpret package's own unexported helper of the same name
// (interpret/plan.go) -- duplicated here in miniature rather than exported
// from interpret, since this is the only place in this package that needs
// it and the two packages' own paren-unwrapping needs are otherwise
// unrelated.
func unwrapParens(expr cypher.Expression) cypher.Expression {
	for {
		p, ok := expr.(*cypher.Parenthetical)
		if !ok || p == nil {
			return expr
		}
		expr = p.Expression
	}
}

// materializeScalar converts one interpret.OutScalar value into its final
// projected form: decodeScalarString's double-decode rule is applied first
// (unconditionally, to every string scalar, regardless of vk -- it is
// pg-parity text-column handling, orthogonal to the numeric-type
// conversions below), then vk's int64/int32 conversion is applied if the
// (possibly just-decoded) value is a float64. A vk of valueInt64/valueInt32
// over a non-float64 value (only possible for a NULL/absent bare call
// result, e.g. id(n) can never be absent but a hypothetical future bare
// call might) leaves the value unconverted rather than panicking or
// coercing a NULL into a numeric zero.
//
// These are dialect.Legacy's rules (valueFloat8 among them is valueDefault);
// materializeScalarV1 holds dialect.V1's.
func materializeScalar(v any, vk valueKind) any {
	// Only a jsonb column gets the double-decode: dawgs decodes by column
	// type, so a text-typed projection's value must pass through exactly as
	// PostgreSQL would have returned it (projectsTextColumn).
	if vk != valueText {
		if s, isString := v.(string); isString {
			v = decodeScalarString(s)
		}
	}
	switch vk {
	case valueInt64:
		if f, ok := v.(float64); ok {
			return int64(f)
		}
	case valueInt32:
		if f, ok := v.(float64); ok {
			return int32(f)
		}
	}
	return v
}

// --- cypherRowsResult: graph.Result over a materialized ResultSet --------

// cypherRowsResult implements graph.Result over an interpret.ResultSet
// that has already been fully computed by interpret.Execute -- one row per
// ResultSet.Rows entry, each interpret.OutVal materialized into a *graph.
// Node/*graph.Relationship/graph.Path/converted-scalar column.
//
// Materialization happens EAGERLY, for every row, inside the constructor
// (newCypherRowsResult) rather than lazily inside Next() -- a deliberate
// change from this type's original design: TryCypher builds this result
// under buildCypherRowsResult's own
// recover (below), specifically so that a panic anywhere in
// materialization is caught THERE, before TryCypher ever returns true, not
// later inside some caller's own Next() loop after TryCypher has already
// committed to serving -- at which point a panic would be an unrecoverable
// false serve, not a graceful decline. rs.Rows is already fully resident in
// memory and capped at maxCypherRows (interpret.Execute's own contract),
// so converting every row upfront costs no more than converting them all
// lazily would have anyway for the overwhelmingly common case (ops.
// FetchByQuery always drains a result to completion); the only real
// tradeoff given up is doing that conversion work for a row a caller might
// have abandoned before reaching, which -- unlike the panic safety this
// buys -- has never been a documented guarantee of this type.
//
// The zero value is not useful; construct with newCypherRowsResult.
type cypherRowsResult struct {
	snap      *snapshot.View
	keys      []string
	kinds     []valueKind // index-aligned with the original rows/keys, from projectionValueKinds
	edgeProps map[uint64]*graph.Properties

	// dialect picks the value rules every column is materialised under and
	// the mapper Mapper hands out: dialect.Legacy or dialect.V1, never
	// dialect.Unknown (newCypherRowsResult refuses that).
	dialect dialect.Dialect

	// materialized holds every row's already-converted []any values,
	// index-aligned with keys -- computed once, eagerly, by
	// newCypherRowsResult (see this type's own doc for why).
	materialized [][]any

	// idx is the current row, starting one before the first (-1) --
	// mirroring rowResult's identical "Next() advances before checking
	// bounds" convention (rowresult.go).
	idx int

	// ctx is the request's context, nil for none. Next consults it every
	// cancelCheckInterval rows, as rowResult.Next does, and stops there,
	// recording the cancellation in err.
	ctx       context.Context
	unchecked int

	// done records that Next has returned false -- the rows ran out, the
	// request was cancelled, or Close was called -- after which it returns
	// false for good, as PostgreSQL's result does.
	done bool

	// err is the request's cancellation, once Next has stopped on one.
	err error
}

// newCypherRowsResult wraps rs as a graph.Result, eagerly materializing
// every row right here (see cypherRowsResult's own doc for why). kinds must
// be index-aligned with rs.Keys/rs.Rows[i] -- the caller is expected to have
// produced it via projectionValueKinds(q) against the same *interpret.Query
// that planned rs. edgeProps supplies every path/edge column's relationship
// properties (the edge-property hydration, keyed by database edge id) and may be
// nil or incomplete: edgePropsFor's missing-entry fallback (an empty,
// non-nil *graph.Properties) covers both cases, so a test may pass nil to
// exercise column shapes without hydrating anything.
//
// d picks the value rules (materializeNodeAs, materializeScalar or
// materializeScalarV1) and the mapper. Materialising can fail, which makes
// the whole result a decline: under dialect.V1 a node to return that holds
// a number the replica cannot spell back gives errNumberSpelling, and
// dialect.Unknown, which has no rule set, gives interpret.ErrUnknownDialect.
//
// Callers reached from TryCypher's own pipeline must go through
// buildCypherRowsResult instead of calling this directly, so that a panic
// during the eager materialization this performs is recovered rather than
// escaping to TryCypher's caller -- this function itself does
// NOT recover anything, matching every other constructor in this package;
// test code that calls it directly (as several serve_cypher_test.go cases
// do, deliberately exercising known-good fixtures) gets an ordinary panic
// on a genuine bug, same as before this fix.
func newCypherRowsResult(snap *snapshot.View, rs *interpret.ResultSet, kinds []valueKind, edgeProps map[uint64]*graph.Properties, d dialect.Dialect) (graph.Result, error) {
	return materializeCypherRows(context.Background(), maxCypherAnswerBytes, snap, rs, kinds, edgeProps, d)
}

// materializeCypherRows is newCypherRowsResult for a request: it stops with
// ctx's error if the request ends before every row is built, and with
// interpret.ErrBudget once the answer and the rows it is built from exceed
// maxBytes. A node or relationship is built once for every column and path it
// appears in, so what an answer takes depends on the query's text as well as
// on its rows. The result's Next honours ctx too (cypherRowsResult.ctx).
func materializeCypherRows(ctx context.Context, maxBytes int64, snap *snapshot.View, rs *interpret.ResultSet, kinds []valueKind, edgeProps map[uint64]*graph.Properties, d dialect.Dialect) (graph.Result, error) {
	if d != dialect.Legacy && d != dialect.V1 {
		return nil, interpret.ErrUnknownDialect
	}
	r := &cypherRowsResult{
		snap:      snap,
		keys:      rs.Keys,
		kinds:     kinds,
		edgeProps: edgeProps,
		dialect:   d,
		idx:       -1,
		ctx:       ctx,
	}

	size := rs.Bytes()
	unchecked := 0
	r.materialized = make([][]any, len(rs.Rows))
	for i, row := range rs.Rows {
		if unchecked += 1 + len(row); unchecked >= cancelCheckInterval {
			unchecked = 0
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		values, err := r.materializeRow(row)
		if err != nil {
			return nil, err
		}
		lists := nodesIn(row) > shortAnswerRow
		for _, v := range values {
			size += answerBytes(v, lists)
		}
		if size > maxBytes {
			return nil, interpret.ErrBudget
		}
		r.materialized[i] = values
	}

	return r, nil
}

// answerBytes is what one materialized value holds beside the interface it is
// returned in. A property's text is the snapshot's own (PropStore), so a
// string counts as its header alone. A relationship's properties are shared by
// every row it appears in, and not counted.
//
// A list or object among a node's properties is decoded afresh for each, and
// counted when lists is set. Looking for them costs a seventh of what building
// the node does, which a row of a few nodes (shortAnswerRow) is spared: what
// those take is up to the graph, not to the query's text.
func answerBytes(v any, lists bool) int64 {
	const (
		nodeBytes = 192 // graph.Node, its graph.Properties and an empty map
		edgeBytes = 96
		propBytes = 72 // a map entry at the map's usual fill, and a boxed value
	)
	switch val := v.(type) {
	case *graph.Node:
		n := int64(nodeBytes) + 16*int64(len(val.Kinds))
		if val.Properties != nil {
			n += propBytes * int64(len(val.Properties.Map))
			if lists {
				for _, p := range val.Properties.Map {
					switch p.(type) {
					case []any, map[string]any:
						n += interpret.ValueBytes(p)
					}
				}
			}
		}
		return n
	case *graph.Relationship:
		return edgeBytes
	case graph.Path:
		n := int64(edgeBytes)
		for _, node := range val.Nodes {
			n += 8 + answerBytes(node, lists)
		}
		return n + (8+edgeBytes)*int64(len(val.Edges))
	default:
		return 16 + interpret.ValueBytes(v)
	}
}

// shortAnswerRow is how many nodes a row may return without their lists being
// looked for (answerBytes).
const shortAnswerRow = 8

// nodesIn is how many nodes a row returns, those of its paths included.
func nodesIn(row []interpret.OutVal) int {
	n := 0
	for i := range row {
		switch row[i].Kind {
		case interpret.OutNode:
			n++
		case interpret.OutPath:
			if row[i].Path != nil {
				n += len(row[i].Path.Nodes)
			}
		}
	}
	return n
}

// buildCypherRowsResult wraps materializeCypherRows' eager row
// materialization under a recover, converting any panic there into an
// error wrapping errCypherPanic rather than letting it escape TryCypher --
// see cypherRowsResult's own doc. Its own errors pass through. This is the
// constructor TryCypher's pipeline actually calls; newCypherRowsResult itself
// stays available, unwrapped, for test code exercising known-good fixtures.
//
// ctx is the request's context: the answer stops being built once it ends, and
// the result's Next honours it while the caller reads the rows.
func buildCypherRowsResult(ctx context.Context, snap *snapshot.View, rs *interpret.ResultSet, kinds []valueKind, edgeProps map[uint64]*graph.Properties, d dialect.Dialect) (result graph.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			result, err = nil, fmt.Errorf("%w: materializing the result: %v", errCypherPanic, r)
		}
	}()
	return materializeCypherRows(ctx, maxCypherAnswerBytes, snap, rs, kinds, edgeProps, d)
}

// Next advances to the next row and reports whether one exists. Every
// row's values were already materialized eagerly by newCypherRowsResult
// (see that constructor's own doc for why); this just walks r.materialized.
// Once it has returned false it keeps returning false.
//
// Every cancelCheckInterval rows it first consults the request's context
// and stops there if it is done, recording the cancellation for Error(), as
// rowResult.Next does: the rows are already computed, so nothing else would
// notice that the request behind them is gone, where PostgreSQL's cursor
// reports the cancellation once it reaches the connection.
func (r *cypherRowsResult) Next() bool {
	if r.done {
		return false
	}
	if r.ctx != nil {
		if r.unchecked++; r.unchecked >= cancelCheckInterval {
			r.unchecked = 0
			if err := r.ctx.Err(); err != nil {
				r.err = err
				r.stop()
				return false
			}
		}
	}
	r.idx++
	if r.idx >= 0 && r.idx < len(r.materialized) {
		return true
	}
	r.done = true
	return false
}

// stop ends the result: no current row from here on, and Next returns false.
// Keys stay as they were, set once a row has been read.
func (r *cypherRowsResult) stop() {
	r.done = true
	if r.idx >= 0 {
		r.idx = len(r.materialized)
	}
}

// materializeRow converts one already-planned row of interpret.OutVal into
// its final []any projection, one column at a time via materializeValue,
// failing as that does.
func (r *cypherRowsResult) materializeRow(row []interpret.OutVal) ([]any, error) {
	out := make([]any, len(row))
	for i, v := range row {
		value, err := r.materializeValue(v, r.kindAt(i))
		if err != nil {
			return nil, err
		}
		out[i] = value
	}
	return out, nil
}

// kindAt returns r.kinds[i], or valueDefault if kinds is shorter than the
// row (not expected under newCypherRowsResult's documented contract, but
// harmless to default rather than panic on an index caller error).
func (r *cypherRowsResult) kindAt(i int) valueKind {
	if i < len(r.kinds) {
		return r.kinds[i]
	}
	return valueDefault
}

// materializeValue dispatches one OutVal to the matching materializer
// under r.dialect: OutNode/OutEdge/OutPath ignore vk entirely (it is only
// ever meaningful for OutScalar -- a node/edge/path projection is never one
// of the controller's four bare-call amendment shapes), OutScalar routes
// through materializeScalar (Legacy) or materializeScalarV1. Only a node,
// alone or on a path, can fail (materializeNodeAs).
func (r *cypherRowsResult) materializeValue(v interpret.OutVal, vk valueKind) (any, error) {
	switch v.Kind {
	case interpret.OutNode:
		return materializeNodeAs(r.snap, v.Node, r.dialect)
	case interpret.OutEdge:
		return materializeEdge(r.snap, v.Edge, edgePropsFor(r.snap, r.edgeProps, v.Edge)), nil
	case interpret.OutPath:
		return materializePathAs(r.snap, v.Path, r.edgeProps, r.dialect)
	default: // interpret.OutScalar
		if r.dialect == dialect.V1 {
			return materializeScalarV1(v.Scalar, vk), nil
		}
		return materializeScalar(v.Scalar, vk), nil
	}
}

// Keys names each projection column, in RETURN order -- interpret.
// ResultSet.Keys carries the names (pg's own column naming, see
// ProjectionOutput.OutputName and OutputNameV1; under dialect.V1 TryCypher
// replaces them with the names read off the translation,
// translatedColumnNames), and this mirrors the pg driver's LIFECYCLE
// too (pinned live by TestTryCypherKeysMatchOracle): the pg queryResult only
// populates its keys inside Next(), so Keys() is nil before the first
// Next() call and stays nil forever on a zero-row result; once a row has
// been read, the names persist past exhaustion.
func (r *cypherRowsResult) Keys() []string {
	if r.idx < 0 || len(r.materialized) == 0 {
		return nil
	}
	return r.keys
}

// Values returns the current row's already-materialized values (computed
// eagerly by newCypherRowsResult, not on demand here). Calling Values()
// before any Next() call, or after Next() has returned false, returns nil
// -- matching pathResult/rowResult's identical convention.
func (r *cypherRowsResult) Values() []any {
	if r.idx < 0 || r.idx >= len(r.materialized) {
		return nil
	}
	return r.materialized[r.idx]
}

// Mapper returns a graph.ValueMapper recognizing this result's own
// already-typed raw values: mapPathValue (result.go, shared with
// pathResult) for a graph.Path rawValue into a *graph.Path target,
// mapCypherNodeValue for a *graph.Node rawValue into a *graph.Node target,
// and mapCypherRelationshipValue for a *graph.Relationship rawValue into a
// *graph.Relationship target, plus mapCypherJSONObjectValue for the one
// scalar shape dawgs' own mapper files as a path (a decoded JSON object).
// Every other (rawValue, target) combination is declined by all four --
// including a *graph.Kinds target presented with a node's own rawValue,
// which none of them match -- and dawgs' own defaultMapValue (graph/
// mapper.go), appended automatically by graph.NewValueMapper, has no case at
// all for *graph.Node/*graph.Relationship/graph.Path targets either (see
// mapCypherNodeValue's doc for why), so a plain scalar column (int64/int32/
// float64/string/bool/[]any, or a map[string]any dawgs would not file as a
// path) falls all the way through every MapFunc and reaches
// ops.FetchByQuery's final `else` branch, which wraps it as a graph.Literal
// -- exactly the behavior this mapper's "decline everything else" design is
// aimed at.
//
// Under dialect.V1 the JSON-object rule follows dawgs v1.0's mapper instead
// (mapJSONNodeCompositeV1, mapJSONPathCompositeV1): a decoded integer is an
// int64 there, which a node composite's id accepts.
func (r *cypherRowsResult) Mapper() graph.ValueMapper {
	if r.dialect == dialect.V1 {
		return graph.NewValueMapper(mapPathValue, mapCypherNodeValue, mapCypherRelationshipValue, mapJSONNodeCompositeV1, mapJSONPathCompositeV1)
	}
	return graph.NewValueMapper(mapPathValue, mapCypherNodeValue, mapCypherRelationshipValue, mapCypherJSONObjectValue)
}

// Scan is graph.Result's deprecated convenience method, implemented via
// graph.ScanNextResult -- the same shape pathResult.Scan/rowResult.Scan use.
func (r *cypherRowsResult) Scan(targets ...any) error {
	return graph.ScanNextResult(r, targets...)
}

// Error returns the request's cancellation if Next stopped on one, and
// otherwise nil: a cypherRowsResult is built from an already-computed
// interpret.ResultSet (interpret.Execute's own "fully materialized before any
// row is emitted" contract), so nothing else that could fail is left to
// happen during iteration -- matching rowResult's identical posture.
func (r *cypherRowsResult) Error() error {
	return r.err
}

// Close ends the result: Next returns false from here on, as PostgreSQL's
// result does once its rows are closed. A cypherRowsResult holds no external
// resource (cursor, connection, file, goroutine) to release.
func (r *cypherRowsResult) Close() {
	r.stop()
}

// mapCypherNodeValue is cypherRowsResult's MapFunc for a *graph.Node target.
// A cypherRowsResult row's raw node value is always an already-typed
// *graph.Node (materializeNode's own return type), never a raw driver
// scalar -- so dawgs' own defaultMapValue cannot be relied on alone:
// graph/mapper.go's defaultMapValue has no case at all for a *graph.
// Node target, so without this MapFunc every node-valued row would fall
// through every mapper and reach ops.FetchByQuery's final literal branch,
// silently misclassifying a node as a Literal instead of adding it to
// currentPath.Nodes.
func mapCypherNodeValue(rawValue, target any) bool {
	node, isNode := rawValue.(*graph.Node)
	if !isNode || node == nil {
		return false
	}
	nodeTarget, isNodeTarget := target.(*graph.Node)
	if !isNodeTarget {
		return false
	}
	*nodeTarget = *node
	return true
}

// mapCypherRelationshipValue is mapCypherNodeValue's counterpart for a
// *graph.Relationship target -- see that function's doc comment for why
// dawgs' own defaultMapValue cannot handle this case either.
func mapCypherRelationshipValue(rawValue, target any) bool {
	rel, isRel := rawValue.(*graph.Relationship)
	if !isRel || rel == nil {
		return false
	}
	relTarget, isRelTarget := target.(*graph.Relationship)
	if !isRelTarget {
		return false
	}
	*relTarget = *rel
	return true
}

// mapCypherJSONObjectValue is cypherRowsResult's MapFunc for a *graph.Path
// target presented with a map[string]any -- a decoded JSON object, which is
// what a property lookup yields for an object-valued property or for a
// string property holding object text (decodeScalarString double-decodes
// that on both sides).
//
// It mirrors dawgs' pg mapper (drivers/pg/mapper.go newMapFunc, types.go
// pathComposite.FromMap), which hands ANY map[string]any to the path
// composite: the map becomes an empty graph.Path whenever its "nodes" and
// "edges" keys, if present, hold empty lists, so ops.FetchByQuery -- the
// consumer behind BloodHound's cypher endpoint -- files an ordinary object
// column under Paths, not Literals. The node and edge composites are
// declined for such a map as they are in pg: nodeComposite.FromMap and
// edgeComposite.FromMap both start by reading an integer-typed "id", and
// under dialect.Legacy a decoded JSON number is always a float64. This is
// the Legacy mapper's rule; dialect.V1, where a decoded integer is an int64,
// has its own (mapJSONNodeCompositeV1, mapJSONPathCompositeV1).
//
// TestCypherRowsResultMapperMapsJSONObjectsLikeDawgs runs a corpus of object
// shapes through dawgs' own mapper and this one and compares them, so a
// change in dawgs' rule shows up there.
func mapCypherJSONObjectValue(rawValue, target any) bool {
	object, isObject := rawValue.(map[string]any)
	if !isObject {
		return false
	}

	pathTarget, isPathTarget := target.(*graph.Path)
	if !isPathTarget || !jsonObjectIsEmptyPathComposite(object) {
		return false
	}

	pathTarget.Nodes = make([]*graph.Node, 0)
	pathTarget.Edges = make([]*graph.Relationship, 0)
	return true
}

// jsonObjectIsEmptyPathComposite reports whether dawgs' pathComposite.
// FromMap accepts object as a path with no nodes and no edges: each of the
// "nodes" and "edges" keys is either absent or a []any with no elements.
// Any element would have to be a node or edge composite, which needs an
// integer-typed "id" that decoded JSON cannot carry, so a non-empty list, or
// a value that is not a list at all (a string, an object, null), fails.
func jsonObjectIsEmptyPathComposite(object map[string]any) bool {
	for _, key := range [...]string{"nodes", "edges"} {
		raw, present := object[key]
		if !present {
			continue
		}
		if list, isList := raw.([]any); !isList || len(list) > 0 {
			return false
		}
	}
	return true
}
