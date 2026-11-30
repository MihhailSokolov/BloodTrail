// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/channels"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// rowCursorBuffer sizes the buffered channel newFeedCursor's feeder
// goroutine submits into. Unlike pathCursor's unbuffered channel (result.go)
// -- fine there because a graph.PathSet is small enough to fully compute
// before streaming even starts -- the builder-serving queries this backs
// (TryNodeFetchIDs, TryNodeFetchKinds, and the rel-query siblings) can
// iterate a snapshot bitset with many thousands of set bits, and a caller
// that reads in small batches (or with per-row work between reads) would
// otherwise force the feeder to resume and block on every single row. A
// modest buffer lets the feeder run ahead of a slower consumer without
// growing unbounded: 256 rows costs nothing measurable next to a snapshot's
// own size, and is large enough to smooth out ordinary per-row consumer
// latency.
const rowCursorBuffer = 256

// cancelCheckInterval is how many rows rowResult.Next returns between two
// consecutive request-context checks, matching the interpreter's own
// work-meter cadence (interpret's exec.go). Batched rather than per row
// because a rel-query result streams a whole edge scan and ctx.Err() takes
// the context's own lock.
const cancelCheckInterval = 1024

// feedCursor implements graph.Cursor[T] over a generic feeder function,
// generalizing pathCursor (result.go) from a fixed pre-computed graph.
// PathSet to any producer shaped like Bitset.Iterate: a function that calls
// a yield callback once per value and stops early if yield returns false.
//
// The zero value is not useful; construct with newFeedCursor.
type feedCursor[T any] struct {
	ctx        context.Context
	cancelFunc context.CancelFunc
	valueC     chan T

	// err is written only by the feeder goroutine, and only before it closes
	// valueC; see pathCursor's identical field for the happens-before
	// argument that makes this safe to read from Error() without a lock,
	// provided the caller only does so after fully draining Chan() (the
	// documented Cursor contract).
	err error
}

// newFeedCursor wraps feed as a graph.Cursor[T]: a feeder goroutine calls
// feed once, passing it a yield closure that submits each value onto a
// buffered channel (rowCursorBuffer deep) via channels.Submit, which honors
// ctx cancellation. yield itself returns false the instant ctx is done, so a
// feed implementation built on top of an early-exit iterator (e.g. Bitset.
// Iterate) naturally stops pulling more values the moment the caller stops
// reading or calls Close() -- exactly the same shape pathCursor.feed gives
// its fixed graph.PathSet, generalized to any push-style producer.
func newFeedCursor[T any](ctx context.Context, feed func(yield func(T) bool)) graph.Cursor[T] {
	cursorCtx, cancel := context.WithCancel(ctx)

	cursor := &feedCursor[T]{
		ctx:        cursorCtx,
		cancelFunc: cancel,
		valueC:     make(chan T, rowCursorBuffer),
	}

	go cursor.feed(feed)

	return cursor
}

// feed runs feed to completion, submitting every yielded value onto
// c.valueC and closing it when done -- either because feed returned on its
// own (the producer is exhausted) or because a submit failed, meaning c.ctx
// was canceled (by the caller passing an already-canceled/expiring ctx to
// newFeedCursor, or by a subsequent Close() call) before the value could be
// delivered.
//
// There is deliberately no separate periodic context check of its own here,
// unlike rowResult.Next's (below): channels.Submit already selects on c.ctx
// alongside the send, so a canceled request stops the feed within a couple
// of values -- a full buffer leaves Done() as the only ready case, and a
// buffer with room makes it one of two, so a stop is immediate or near it --
// and records graph.ErrContextTimedOut for Error(). rowResult has no such
// seam: its rows are pulled synchronously by the caller, with nothing
// watching the context at all.
func (c *feedCursor[T]) feed(feed func(yield func(T) bool)) {
	defer close(c.valueC)

	feed(func(v T) bool {
		if !channels.Submit(c.ctx, c.valueC, v) {
			c.err = graph.ErrContextTimedOut
			return false
		}
		return true
	})
}

// Error returns the error captured while feeding, if any. See err's doc for
// the concurrency contract callers must observe.
func (c *feedCursor[T]) Error() error {
	return c.err
}

// Close cancels the cursor's context, unblocking a feeder goroutine that is
// waiting to submit into a full, unread channel.
func (c *feedCursor[T]) Close() {
	c.cancelFunc()
}

// Chan returns the channel values are fed through.
func (c *feedCursor[T]) Chan() chan T {
	return c.valueC
}

// rowResult implements graph.Result over a relIterator (serve_builder.go's
// shared rel-query scan), rendering each matching relationship as a row
// shaped by proj (recognize.RowProjection). It is TryRelQueryRows'
// pull-based counterpart to the feed cursors above: Next() advances it
// directly, in place, with no feeder goroutine and no channel -- a row here
// is read live off the snapshot's CSR arrays (via it) exactly as the caller
// pulls, which is the same synchronous, no-buffering shape a real
// driver.Result implementation gives ops.FetchByQuery's own `for
// results.Next() { results.Scan(...) }` loop and, one level up, dawgs' own
// container.FetchDirectedGraph and traversal.shallowFetchRelationships (see
// this type's tests, which drive it exactly the way those two do).
//
// Every row is PostgreSQL's row for the same query on the linked dawgs
// version: the same column names (rowKeys), and values of the same Go types
// pgx hands dawgs' result -- int64 ids, a node's kinds as a []any of kind
// names in stored order, a relationship's kind as a string -- so the result
// maps through dawgs' own default value mapper exactly as PostgreSQL's does
// (TestBuilderRowProjectionsMatchPostgreSQL pins all three projections
// against PostgreSQL).
//
// The zero value is not useful; construct with newRowResult.
type rowResult struct {
	snap *snapshot.View
	it   relIterator
	proj recognize.RowProjection

	// keys are the projection's column names, PostgreSQL's (rowKeys). Keys
	// reports them only once a row has been read, as PostgreSQL's result
	// does: it takes them from the first row it reads.
	keys     []string
	keysRead bool

	// ctx is the request's context, nil for none (the zero value, which a
	// test constructing a bare rowResult relies on). Next consults it every
	// cancelCheckInterval rows and stops there, recording the cancellation
	// in err -- see Next and Error.
	ctx       context.Context
	unchecked int

	// kindNames names a snapshot.KindID (a far node's own carried kind, for
	// ProjectionStepOutbound/StepInbound, or the traversed relationship's
	// kind, same two projections). TryRelQueryRows resolves every kind it
	// could need before ever calling newRowResult (see its own doc), so
	// Values() never has anything left that could fail. Left nil for
	// ProjectionStartEnd, which needs no kind names at all.
	kindNames map[snapshot.KindID]string

	// cur/valid hold the most recent relEdge Next() advanced to, and
	// whether one exists -- Values() returns nil unless valid.
	cur   relEdge
	valid bool

	// done records that Next has returned false -- the scan is exhausted,
	// the request was cancelled, or Close was called -- after which it
	// returns false for good, as PostgreSQL's result does.
	done bool

	// err is the request's cancellation, once Next has stopped on one. It is
	// the only error a rowResult can ever report; see Error.
	err error
}

// newRowResult wraps it as a graph.Result, projecting each relEdge it
// produces into the row shape proj names, with d's column names. See
// rowResult's doc for kindNames' contract (a missing entry renders as an
// empty name); snap resolves a relEdge's dense start/end NodeIDs and a far
// node's own kinds back to database ids and kind names. ctx is the
// request's context (nil for none), which Next honors as the PostgreSQL
// cursor this stands in for does.
func newRowResult(ctx context.Context, snap *snapshot.View, it relIterator, proj recognize.RowProjection, kindNames map[snapshot.KindID]graph.Kind, d dialect.Dialect) graph.Result {
	var names map[snapshot.KindID]string
	if kindNames != nil {
		names = make(map[snapshot.KindID]string, len(kindNames))
		for id, kind := range kindNames {
			if kind != nil {
				names[id] = kind.String()
			}
		}
	}
	return &rowResult{snap: snap, it: it, proj: proj, keys: rowKeys(proj, d), kindNames: names, ctx: ctx}
}

// rowKeys returns PostgreSQL's column names for proj on dialect d's dawgs.
// dawgs v0.x names each column after the SQL expression it translates the
// RETURN item to -- "id" for an id, "array" for a node's kind-name array,
// "kind_name" for a relationship's kind -- while dawgs v1.0 names it after
// the Cypher projection item itself, over the builder's fixed variables s,
// e and r.
func rowKeys(proj recognize.RowProjection, d dialect.Dialect) []string {
	if d == dialect.V1 {
		switch proj {
		case recognize.ProjectionStepOutbound:
			return []string{"id(e)", "labels(e)", "id(r)", "type(r)"}
		case recognize.ProjectionStepInbound:
			return []string{"id(s)", "labels(s)", "id(r)", "type(r)"}
		default:
			return []string{"id(s)", "id(e)"}
		}
	}
	switch proj {
	case recognize.ProjectionStepOutbound, recognize.ProjectionStepInbound:
		return []string{"id", "array", "id", "kind_name"}
	default:
		return []string{"id", "id"}
	}
}

// Next advances to the next matching relationship, reporting whether one
// exists. Once it has returned false it keeps returning false.
//
// Every cancelCheckInterval rows it first consults the request's context and
// stops there if it is done, recording the cancellation for Error(): unlike
// the feed cursors, this scan is driven synchronously by the caller's own
// pulls, so nothing else would ever notice that the request behind it is
// gone, and the rows would keep coming where PostgreSQL's cursor fails.
func (r *rowResult) Next() bool {
	if r.done {
		return false
	}
	if r.ctx != nil {
		if r.unchecked++; r.unchecked >= cancelCheckInterval {
			r.unchecked = 0
			if err := r.ctx.Err(); err != nil {
				r.err = err
				r.valid, r.done = false, true
				return false
			}
		}
	}

	edge, ok := r.it.next()
	r.cur, r.valid, r.done = edge, ok, !ok
	if ok {
		r.keysRead = true
	}
	return ok
}

// Keys names each projection's columns as PostgreSQL does (rowKeys), from
// the first row on: nil before any row has been read, and on a result with
// no rows, as PostgreSQL's result reports them.
func (r *rowResult) Keys() []string {
	if !r.keysRead {
		return nil
	}
	return r.keys
}

// Values returns the current row's values, shaped by proj, as PostgreSQL
// returns them: []any{int64(start), int64(end)} for ProjectionStartEnd;
// []any{int64(farID), []any{kind names...}, int64(edgeID), edgeKindName}
// for a step projection, far being the end for StepOutbound and the start
// for StepInbound. Calling Values() before any Next() call, or after Next()
// has returned false, returns nil.
func (r *rowResult) Values() []any {
	if !r.valid {
		return nil
	}

	switch r.proj {
	case recognize.ProjectionStartEnd:
		return []any{int64(r.snap.GraphID(r.cur.start)), int64(r.snap.GraphID(r.cur.end))}

	case recognize.ProjectionStepOutbound:
		return []any{
			int64(r.snap.GraphID(r.cur.end)),
			r.nodeKinds(r.cur.end),
			int64(r.cur.edgeID),
			r.kindNames[r.cur.kind],
		}

	case recognize.ProjectionStepInbound:
		return []any{
			int64(r.snap.GraphID(r.cur.start)),
			r.nodeKinds(r.cur.start),
			int64(r.cur.edgeID),
			r.kindNames[r.cur.kind],
		}

	default:
		return nil
	}
}

// nodeKinds renders dense's own carried kinds (snap.KindIDsOf, in stored
// order) as PostgreSQL's kind-name array: a []any of strings, empty and
// non-nil for a node with no kind.
func (r *rowResult) nodeKinds(dense snapshot.NodeID) []any {
	nodeKindIDs := r.snap.KindIDsOf(dense)
	kinds := make([]any, 0, len(nodeKindIDs))
	for _, kindID := range nodeKindIDs {
		kinds = append(kinds, r.kindNames[kindID])
	}
	return kinds
}

// Mapper returns dawgs' default value mapper. The values are PostgreSQL's
// own raw types (Values), and on those PostgreSQL's mapper (dawgs'
// pg.NewValueMapper) and the default one agree: an int64 id maps through
// AsNumeric, a []any of kind names through AsKinds, and a kind-name string
// to a graph.Kind. The pg mapper's own cases (composites, kind ids as
// int16) never match these values, and the default mapper reads no kind
// cache.
func (r *rowResult) Mapper() graph.ValueMapper {
	return graph.NewValueMapper()
}

// Scan is graph.Result's deprecated convenience method, implemented via
// graph.ScanNextResult -- the one every real consumer
// (container.FetchDirectedGraph, traversal.shallowFetchRelationships)
// actually calls.
func (r *rowResult) Scan(targets ...any) error {
	return graph.ScanNextResult(r, targets...)
}

// Error returns the request's cancellation if Next stopped on one, and
// otherwise nil. Nothing else can fail: TryRelQueryRows resolves every kind
// name a rowResult could ever need (kindNames) before constructing it at all
// (see rowResult's own doc), so no rendering failure is left to happen
// during iteration -- unlike a live PostgreSQL cursor, whose Result
// implementation also surfaces a mid-stream network or decode error here.
func (r *rowResult) Error() error {
	return r.err
}

// Close ends the result: Next returns false from here on, as PostgreSQL's
// result does once its rows are closed. A rowResult holds no external
// resource (cursor, connection, file, goroutine) to release -- Next() reads
// directly off the snapshot's already-resident CSR arrays via r.it.
func (r *rowResult) Close() {
	r.valid, r.done = false, true
}
