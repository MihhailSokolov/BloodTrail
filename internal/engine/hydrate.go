// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/traverse"
)

// edgeBatchSize caps how many (start_id, end_id, kind_id) triples one
// VALUES-list edge query carries. 500 triples is 1500 bound parameters,
// comfortably inside PostgreSQL's per-statement parameter limit while
// keeping each round trip large.
const edgeBatchSize = 500

// edgeKey identifies one edge by the (start, end, kind) triple the edge
// table's unique constraint enforces, using database node ids rather than
// dense snapshot.NodeIDs.
type edgeKey struct {
	start, end uint64
	kind       snapshot.KindID
}

// kindNameResolver names kind ids, in order: the engine's mapKindNames
// (e.kindNamesByID in production), which answers from the View's kind table
// before it reads PostgreSQL's.
type kindNameResolver func(ctx context.Context, ids []snapshot.KindID) (graph.Kinds, error)

// errWriteDuringHydration is the hydration decline a served read gets when a
// write may have reached PostgreSQL without being in the View the read
// captured (writeQuiet, stillQuiet): rows read from PostgreSQL then might
// hold that write while the View's part of the answer does not.
var errWriteDuringHydration = errors.New("engine: a write may have committed outside the captured view; rows read from PostgreSQL now could disagree with it")

// writeQuiet is what a served read samples, just before it captures its
// View, so that once it has read rows from PostgreSQL to complete its answer
// it can tell whether those rows can belong to a different state of the
// graph than the View does (stillQuiet). The replica holds no edge
// properties and pathfinding hydrates whole nodes, so a served answer that
// needs them is part View, part PostgreSQL; it is one PostgreSQL could have
// given only if no write landed in PostgreSQL without being in the View
// while those rows were read.
//
// It needs no hook of its own in the write path, only the order the write
// path already keeps. Every write this driver makes is counted before its
// first statement and until its Apply has run: a bumped write in
// inflightBumps (BumpWatermark adds it before the UPDATE is sent,
// AdvanceWatermark retires it inside Apply), a write whose bump failed in
// dirtyGen ahead of settledDirtyGen (NoteWatermarkBumpFailure, before the
// write's first statement; settleWatermarkFailure, inside Apply or once the
// write is known to have left nothing). Apply bumps applyEpoch and publishes
// its View under applyMu, after retiring the write.
//
// The one other way a write is retired is ResolveAbandonedWrite (watermark.go),
// which retires a bump and settles a failure outside applyMu, moving
// neither applyEpoch nor the View. That is sound only because it is called
// for writes that committed nothing: a write retired there leaves nothing in
// PostgreSQL for the View to lack. So the guard also relies on the root
// package's callers getting that call right -- resolveWriteTransactionFailure
// and settleWriteTransactionPanic (a delegate error or panic, rolled back),
// settleOverrideWrite (an error before the commit step), SetDefaultGraph's
// error branch (no write at all), and settleDeleteFailure's
// deleteNeverExecuted (a delete that provably never reached PostgreSQL) --
// as the replica itself already does: every ambiguous outcome goes to Apply
// with a fallback instead.
type writeQuiet struct {
	// quiet is whether no write was open when sampled: none bumped and
	// unresolved, none whose bump failed still unsettled.
	quiet bool
	epoch uint64
	dirty uint64
}

// sampleWriteQuiet takes a writeQuiet. It must run before the View is
// captured. dirtyGen is read before settledDirtyGen, so equal values mean
// every failure counted up to that read had settled.
func (e *Engine) sampleWriteQuiet() writeQuiet {
	q := writeQuiet{epoch: e.applyEpoch.Load(), dirty: e.dirtyGen.Load()}
	q.quiet = e.inflightBumps.Load() == 0 && e.settledDirtyGen.Load() == q.dirty
	return q
}

// stillQuiet reports whether rows read from PostgreSQL since q was sampled
// (before view was captured) agree with view: whether no write can have
// committed in PostgreSQL that view does not hold. It must run after the
// last such row has been read, and is false, a decline, when:
//
//   - a write was open when q was sampled (q.quiet). It may have committed
//     already, its Apply not yet published, or commit before the rows are
//     read;
//   - an Apply, or another publication, holds applyMu now (TryLock; it is
//     never waited for, and quietCheckMu keeps two served reads' looks from
//     failing each other's);
//   - under applyMu, so no Apply is part-way through: a write has opened
//     and not been applied (inflightBumps), a write's bump has failed
//     (dirtyGen), an Apply has run (applyEpoch), the engine has left
//     SERVING, or a different View has been published.
//
// Soundness, for a write W through this driver whose rows a hydration
// query read, so W committed before stillQuiet runs, and which view lacks.
// W was counted open before its first statement, so before it committed.
// If it was open when q was sampled, q.quiet is false. If it opened later
// with a failed bump, dirtyGen differs. If it opened later with a bump,
// either its Apply has not run yet, so it still counts in inflightBumps, or
// its Apply has run, necessarily after q's applyEpoch read, so applyEpoch
// differs; an Apply cannot be part-way through, since applyMu is held. If it
// was applied in full before q was sampled, view (captured after) holds it,
// unless that Apply left SERVING, which serveState refuses. One more way to
// lack W: W's Apply was
// already running when q was sampled, past retiring W. That Apply cannot
// still be running (TryLock), so it has published a different View, or
// left SERVING, or found nothing to apply. A write retired by
// ResolveAbandonedWrite instead, outside applyMu and with no epoch bump,
// committed nothing (see writeQuiet), so no row read can hold it. Writes
// from outside this driver are outside the replica's model altogether ("One
// writer", WHITEPAPER).
//
// The price is declining an answer that needs PostgreSQL's rows whenever a
// write is in flight; one that needs none -- most Cypher answers holding no
// edge -- is served from the View alone and never asks. An answer whose
// View has a clean point reads its rows inside that point's snapshot instead
// and needs neither check (cleanpoint.go, completeFromPostgres).
func (e *Engine) stillQuiet(q writeQuiet, view *snapshot.View) bool {
	if !q.quiet {
		return false
	}
	e.quietCheckMu.Lock()
	defer e.quietCheckMu.Unlock()
	if !e.applyMu.TryLock() {
		return false
	}
	defer e.applyMu.Unlock()
	return e.inflightBumps.Load() == 0 &&
		e.dirtyGen.Load() == q.dirty &&
		e.applyEpoch.Load() == q.epoch &&
		e.state.Load() == stateServing &&
		e.snap.Load() == view
}

// writeOpenStuckAfter and writeOpenWarnEvery govern the Warn that makes a
// write path stuck "open" visible (writeOpenWatch): served reads declining
// because a write looks open, with nothing about the write path's counters
// moving for writeOpenStuckAfter, log at most once per writeOpenWarnEvery.
// An ingest or analysis keeps applying writes, which moves the counters, so
// it never looks stuck however long it runs.
const (
	writeOpenStuckAfter = 5 * time.Minute
	writeOpenWarnEvery  = time.Minute
)

// writePathState is the part of the write path's state a served read's
// guard looks at (writeQuiet, stillQuiet).
type writePathState struct {
	epoch, inflight, dirty, settled uint64
}

// unsettledFailures is how many bump failures had not settled when s was
// read: dirty less settled. The two are read one after the other, dirty
// first, so a failure recorded and settled between the reads leaves settled
// ahead of dirty; that reads as none, never as the uint64 the subtraction
// would wrap to.
func (s writePathState) unsettledFailures() uint64 {
	if s.settled >= s.dirty {
		return 0
	}
	return s.dirty - s.settled
}

func (e *Engine) loadWritePathState() writePathState {
	return writePathState{
		epoch:    e.applyEpoch.Load(),
		inflight: uint64(e.inflightBumps.Load()),
		dirty:    e.dirtyGen.Load(),
		settled:  e.settledDirtyGen.Load(),
	}
}

// writeOpenWatch makes a write path that stays "open" visible. The guard
// declines any answer that needs PostgreSQL's rows while a write is open
// (and its View has no clean point, which no Apply makes while a write is
// open), so a bump nothing ever resolves (an orphaned inflightBumps entry),
// a bump failure nothing ever settles, or an Apply that never returns would
// stop all such serving silently and for good: every one of those declines
// is a Debug line. It is consulted only on that decline path, never on a
// served read.
type writeOpenWatch struct {
	mu sync.Mutex

	// state is the write path's state at the last such decline, since when
	// it has not changed, and declines how many declines have seen it so.
	state    writePathState
	since    time.Time
	declines uint64

	lastWarn time.Time
}

// note records one decline at now, and reports what to warn about: whether
// state has stayed the same for writeOpenStuckAfter and no Warn has been
// logged for writeOpenWarnEvery, how long it has, and how many declines saw
// it.
func (w *writeOpenWatch) note(state writePathState, now time.Time) (warn bool, stuckFor time.Duration, declines uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.since.IsZero() || state != w.state {
		w.state, w.since, w.declines = state, now, 0
	}
	w.declines++
	stuckFor = now.Sub(w.since)
	if stuckFor < writeOpenStuckAfter || (!w.lastWarn.IsZero() && now.Sub(w.lastWarn) < writeOpenWarnEvery) {
		return false, stuckFor, w.declines
	}
	w.lastWarn = now
	return true, stuckFor, w.declines
}

// declineWriteOpen declines a served read whose answer needs PostgreSQL's
// rows because a write may land, or have landed, outside its View
// (errWriteDuringHydration), and warns, rate-limited, once the write path
// has looked open with nothing moving for writeOpenStuckAfter
// (writeOpenWatch).
func (e *Engine) declineWriteOpen(ctx context.Context) {
	e.decline(ctx, reasonHydration, errWriteDuringHydration)

	state := e.loadWritePathState()
	warn, stuckFor, declines := e.writeOpenWatch.note(state, time.Now())
	if !warn {
		return
	}
	e.cfg.Log.WarnContext(ctx, "bloodtrail: served reads that need PostgreSQL rows keep declining: the write path has looked open, unchanged, for a long time",
		slog.Duration("unchanged_for", stuckFor),
		slog.Uint64("declines", declines),
		slog.Uint64("writes_in_flight", state.inflight),
		slog.Uint64("unsettled_bump_failures", state.unsettledFailures()),
		slog.Uint64("apply_epoch", state.epoch),
		slog.String("consequence", "answers holding edges or paths go to PostgreSQL until a write resolves; a count stuck above zero with no write running means a write was never resolved"),
	)
}

// hydratedNode is one node row as hydrateNodes read it, its kinds still ids.
type hydratedNode struct {
	kindIDs    []snapshot.KindID
	properties map[string]any
}

// hydratedEdge is one edge row as hydrateEdgeBatch read it, its kind still an
// id.
type hydratedEdge struct {
	id, start, end uint64
	kind           snapshot.KindID
	properties     map[string]any
}

// pathRows is every row a shortest-path answer is completed with: the
// database node ids and edge triples its paths reference, each in
// first-seen order (hydrationKeys), and those nodes' and edges' rows.
type pathRows struct {
	nodeIDs  []uint64
	edgeKeys []edgeKey
	nodes    map[uint64]hydratedNode
	edges    map[edgeKey]hydratedEdge
}

// readPathRows reads, on db, the full node and relationship rows that dense
// paths reference (hydrateNodes, hydrateEdges): on the serving path's own
// pool (serveReadPool), never one the caller may already hold a connection
// of, or on that pool's connection inside a clean point's snapshot
// (readInViewSnapshot), with every statement sent unnamed (planSafeDB).
// jsonb property columns are carried through as map[string]any, matching
// what the pg driver itself returns for the same entities.
//
// A node or edge that paths reference but that no longer exists in the
// database (deleted between the snapshot's load and this call) is reported
// as an error rather than silently dropped or substituted.
//
// The rows' kinds are named afterwards, once for every row, by
// pathRows.assemble, after these queries have returned their connection
// (nameHydratedKinds). Naming can reach PostgreSQL (kindNamesByID reads the
// kind table for an id the View lacks), and doing that while a result set or
// a snapshot's transaction still held its connection would hold one
// connection of the pool while waiting for another.
func readPathRows(ctx context.Context, db planSafeDB, snap *snapshot.View, paths []traverse.Path) (pathRows, error) {
	nodeIDs, edgeKeys := hydrationKeys(snap, paths)

	nodeRows, err := hydrateNodes(ctx, db, snap.Base().GraphID, nodeIDs)
	if err != nil {
		return pathRows{}, err
	}

	edgeRows, err := hydrateEdges(ctx, db, snap.Base().GraphID, edgeKeys)
	if err != nil {
		return pathRows{}, err
	}

	return pathRows{nodeIDs: nodeIDs, edgeKeys: edgeKeys, nodes: nodeRows, edges: edgeRows}, nil
}

// assemble names the rows' kinds through kindNames and builds paths' graph
// values from them, with full nodes and relationships.
func (r pathRows) assemble(ctx context.Context, kindNames kindNameResolver, snap *snapshot.View, paths []traverse.Path) (graph.PathSet, error) {
	nodeRows, edgeRows := r.nodes, r.edges

	names, err := nameHydratedKinds(ctx, kindNames, r.nodeIDs, nodeRows, r.edgeKeys)
	if err != nil {
		return nil, err
	}

	nodes := make(map[uint64]*graph.Node, len(nodeRows))
	for id, row := range nodeRows {
		kinds := make(graph.Kinds, len(row.kindIDs))
		for i, kindID := range row.kindIDs {
			kinds[i] = names[kindID]
		}
		nodes[id] = graph.NewNode(graph.ID(id), graph.AsProperties(row.properties), kinds...)
	}

	edges := make(map[edgeKey]*graph.Relationship, len(edgeRows))
	for key, row := range edgeRows {
		edges[key] = graph.NewRelationship(graph.ID(row.id), graph.ID(row.start), graph.ID(row.end), graph.AsProperties(row.properties), names[row.kind])
	}

	out := make(graph.PathSet, len(paths))
	for i, p := range paths {
		gp, err := assemblePath(snap, p, nodes, edges)
		if err != nil {
			return nil, err
		}
		out[i] = gp
	}

	return out, nil
}

// hydrationKeys collects every database node id and (start, end, kind) edge
// triple that paths reference, each deduplicated across all of paths and
// returned in first-seen order.
func hydrationKeys(snap *snapshot.View, paths []traverse.Path) ([]uint64, []edgeKey) {
	seenNodes := make(map[uint64]struct{})
	var nodeIDs []uint64

	seenEdges := make(map[edgeKey]struct{})
	var edgeKeys []edgeKey

	for _, p := range paths {
		for _, dense := range p.Nodes {
			id := snap.GraphID(dense)
			if _, ok := seenNodes[id]; !ok {
				seenNodes[id] = struct{}{}
				nodeIDs = append(nodeIDs, id)
			}
		}

		for i, kind := range p.Kinds {
			key := edgeKey{start: snap.GraphID(p.Nodes[i]), end: snap.GraphID(p.Nodes[i+1]), kind: kind}
			if _, ok := seenEdges[key]; !ok {
				seenEdges[key] = struct{}{}
				edgeKeys = append(edgeKeys, key)
			}
		}
	}

	return nodeIDs, edgeKeys
}

// nameHydratedKinds names every distinct kind id the hydrated rows carry, in
// one kindNames call (resolveKindNameMap: a failure or a short answer is an
// error). The ids are collected in nodeIDs' and then edgeKeys' order; every
// id in either is in its rows map, since hydrateNodes and hydrateEdges fail
// on a missing row, and an edge row's kind is its key's.
func nameHydratedKinds(ctx context.Context, kindNames kindNameResolver, nodeIDs []uint64, nodeRows map[uint64]hydratedNode, edgeKeys []edgeKey) (map[snapshot.KindID]graph.Kind, error) {
	seen := make(map[snapshot.KindID]struct{})
	var ids []snapshot.KindID
	add := func(id snapshot.KindID) {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	for _, id := range nodeIDs {
		for _, kindID := range nodeRows[id].kindIDs {
			add(kindID)
		}
	}
	for _, key := range edgeKeys {
		add(key.kind)
	}

	names, err := resolveKindNameMap(ctx, ids, kindNames)
	if err != nil {
		return nil, fmt.Errorf("engine: hydratePaths: map kinds: %w", err)
	}
	return names, nil
}

// hydrateNodes fetches every node in ids from graphID in one query, keyed by
// database id, erroring if any requested id is missing from the result.
func hydrateNodes(ctx context.Context, db planSafeDB, graphID int32, ids []uint64) (map[uint64]hydratedNode, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	queryIDs := make([]int64, len(ids))
	for i, id := range ids {
		queryIDs[i] = int64(id)
	}

	rows, err := db.Query(ctx, "SELECT id, kind_ids, properties FROM node WHERE graph_id = $1 AND id = ANY($2)", graphID, queryIDs)
	if err != nil {
		return nil, fmt.Errorf("engine: hydratePaths: query nodes: %w", err)
	}
	defer rows.Close()

	out := make(map[uint64]hydratedNode, len(ids))
	for rows.Next() {
		var (
			id      int64
			kindIDs []snapshot.KindID
			row     hydratedNode
		)
		if err := rows.Scan(&id, &kindIDs, &row.properties); err != nil {
			return nil, fmt.Errorf("engine: hydratePaths: scan node: %w", err)
		}
		row.kindIDs = kindIDs
		out[uint64(id)] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("engine: hydratePaths: node rows: %w", err)
	}

	if len(out) != len(ids) {
		return nil, fmt.Errorf("engine: hydratePaths: %d of %d requested nodes not found in the database (deleted since the snapshot was loaded)", len(ids)-len(out), len(ids))
	}

	return out, nil
}

// hydrateEdges fetches every edge in keys from graphID, in batches of at
// most edgeBatchSize triples, keyed by (start, end, kind). It errors if any
// requested triple is missing from the result.
func hydrateEdges(ctx context.Context, db planSafeDB, graphID int32, keys []edgeKey) (map[edgeKey]hydratedEdge, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	out := make(map[edgeKey]hydratedEdge, len(keys))

	for lo := 0; lo < len(keys); lo += edgeBatchSize {
		hi := lo + edgeBatchSize
		if hi > len(keys) {
			hi = len(keys)
		}

		if err := hydrateEdgeBatch(ctx, db, graphID, keys[lo:hi], out); err != nil {
			return nil, err
		}
	}

	if len(out) != len(keys) {
		return nil, fmt.Errorf("engine: hydratePaths: %d of %d requested edges not found in the database (deleted since the snapshot was loaded)", len(keys)-len(out), len(keys))
	}

	return out, nil
}

// hydrateEdgeBatch runs one edge query over a single batch (at most
// edgeBatchSize triples), writing results into out.
func hydrateEdgeBatch(ctx context.Context, db planSafeDB, graphID int32, batch []edgeKey, out map[edgeKey]hydratedEdge) error {
	sql, args := edgeBatchQuery(graphID, batch)

	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("engine: hydratePaths: query edges: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id, start, end int64
			kind           snapshot.KindID
			properties     map[string]any
		)
		if err := rows.Scan(&id, &start, &end, &kind, &properties); err != nil {
			return fmt.Errorf("engine: hydratePaths: scan edge: %w", err)
		}

		key := edgeKey{start: uint64(start), end: uint64(end), kind: kind}
		out[key] = hydratedEdge{id: uint64(id), start: uint64(start), end: uint64(end), kind: kind, properties: properties}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("engine: hydratePaths: edge rows: %w", err)
	}

	return nil
}

// hydrateEdgePropsByID fetches the properties of every edge in ids from
// graphID, keyed by database edge id, in batches of at most
// edgePropsBatchSize (serve_cypher.go's own constant) ids per `WHERE id
// = ANY($1)` round trip. Unlike hydrateNodes/hydrateEdges (which report a
// missing entity as an aggregate count), a missing id here is reported
// individually -- "bloodtrail: edge %d vanished during hydration" -- since
// this is the shape the TryCypher pipeline is expected to surface to a
// caller as a declined query, and a single concrete id is more actionable
// there than a bare count. Duplicate ids in the input are deduplicated
// before any query is issued, so a caller (e.g. multiple paths sharing an
// edge) never pays for or reports the same id twice. An empty ids returns an
// empty, non-nil map without issuing any query.
func hydrateEdgePropsByID(ctx context.Context, db planSafeDB, graphID int32, ids []uint64) (map[uint64]*graph.Properties, error) {
	return hydrateEdgePropsByIDBatched(ctx, db, graphID, ids, edgePropsBatchSize)
}

// hydrateEdgePropsByIDBatched is hydrateEdgePropsByID's implementation with
// an explicit batch size, split out so integration tests can exercise the
// multi-batch path deterministically without seeding edgePropsBatchSize
// (10_000) edges just to cross one batch boundary.
func hydrateEdgePropsByIDBatched(ctx context.Context, db planSafeDB, graphID int32, ids []uint64, batchSize int) (map[uint64]*graph.Properties, error) {
	uniqueIDs := dedupeUint64s(ids)
	if len(uniqueIDs) == 0 {
		return map[uint64]*graph.Properties{}, nil
	}

	out := make(map[uint64]*graph.Properties, len(uniqueIDs))

	for lo := 0; lo < len(uniqueIDs); lo += batchSize {
		hi := lo + batchSize
		if hi > len(uniqueIDs) {
			hi = len(uniqueIDs)
		}

		if err := hydrateEdgePropsBatch(ctx, db, graphID, uniqueIDs[lo:hi], out); err != nil {
			return nil, err
		}
	}

	for _, id := range uniqueIDs {
		if _, ok := out[id]; !ok {
			return nil, fmt.Errorf("bloodtrail: edge %d vanished during hydration", id)
		}
	}

	return out, nil
}

// hydrateEdgePropsBatch runs one `id = ANY($2)` query over a single batch of
// database edge ids, writing decoded properties into out keyed by id.
func hydrateEdgePropsBatch(ctx context.Context, db planSafeDB, graphID int32, batch []uint64, out map[uint64]*graph.Properties) error {
	queryIDs := make([]int64, len(batch))
	for i, id := range batch {
		queryIDs[i] = int64(id)
	}

	rows, err := db.Query(ctx, "SELECT id, properties FROM edge WHERE graph_id = $1 AND id = ANY($2)", graphID, queryIDs)
	if err != nil {
		return fmt.Errorf("engine: hydrateEdgePropsByID: query edge properties: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id         int64
			properties map[string]any
		)
		if err := rows.Scan(&id, &properties); err != nil {
			return fmt.Errorf("engine: hydrateEdgePropsByID: scan edge properties: %w", err)
		}

		out[uint64(id)] = graph.AsProperties(properties)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("engine: hydrateEdgePropsByID: edge property rows: %w", err)
	}

	return nil
}

// dedupeUint64s returns ids with duplicates removed, preserving first-seen
// order, or nil if ids is empty. First-seen order keeps
// hydrateEdgePropsByIDBatched's missing-id error deterministic across
// repeated calls with the same input.
func dedupeUint64s(ids []uint64) []uint64 {
	if len(ids) == 0 {
		return nil
	}

	seen := make(map[uint64]struct{}, len(ids))
	out := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

// edgeBatchQuery builds the parameterized SELECT ... WHERE (start_id,
// end_id, kind_id) IN (VALUES ...) statement for one batch, along with its
// positional arguments ($1 = graphID, the rest batch's triples in order).
// Explicit casts on each VALUES tuple pin pgx's inferred parameter types
// (bigint, bigint, smallint) so the IN comparison type-checks against the
// edge table's columns.
func edgeBatchQuery(graphID int32, batch []edgeKey) (string, []any) {
	var sql strings.Builder
	sql.WriteString("SELECT id, start_id, end_id, kind_id, properties FROM edge WHERE graph_id = $1 AND (start_id, end_id, kind_id) IN (VALUES ")

	args := make([]any, 0, 1+len(batch)*3)
	args = append(args, graphID)

	for i, key := range batch {
		if i > 0 {
			sql.WriteString(", ")
		}
		n := len(args)
		fmt.Fprintf(&sql, "($%d::bigint, $%d::bigint, $%d::smallint)", n+1, n+2, n+3)
		args = append(args, int64(key.start), int64(key.end), key.kind)
	}

	sql.WriteString(")")

	return sql.String(), args
}

// assemblePath builds one graph.Path from p, looking node and edge pointers
// up in the already-hydrated nodes/edges maps by database id / edge key.
// hydrateNodes and hydrateEdges already error out on any globally missing
// entity, so a lookup miss here would indicate an internal bug rather than
// a real deletion; the check stays as cheap insurance against a nil-pointer
// panic.
func assemblePath(snap *snapshot.View, p traverse.Path, nodes map[uint64]*graph.Node, edges map[edgeKey]*graph.Relationship) (graph.Path, error) {
	gp := graph.Path{
		Nodes: make([]*graph.Node, len(p.Nodes)),
		Edges: make([]*graph.Relationship, len(p.Kinds)),
	}

	for i, dense := range p.Nodes {
		id := snap.GraphID(dense)
		node, ok := nodes[id]
		if !ok {
			return graph.Path{}, fmt.Errorf("engine: hydratePaths: node %d missing from hydrated set", id)
		}
		gp.Nodes[i] = node
	}

	for i, kind := range p.Kinds {
		key := edgeKey{start: snap.GraphID(p.Nodes[i]), end: snap.GraphID(p.Nodes[i+1]), kind: kind}
		edge, ok := edges[key]
		if !ok {
			return graph.Path{}, fmt.Errorf("engine: hydratePaths: edge (%d, %d, kind %d) missing from hydrated set", key.start, key.end, key.kind)
		}
		gp.Edges[i] = edge
	}

	return gp, nil
}
