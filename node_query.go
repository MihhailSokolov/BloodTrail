// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
)

// recordingNodeQuery wraps a live graph.NodeQuery, recording every criteria
// the caller filters by so a subsequent Count, FetchIDs, or FetchKinds call
// has a chance to recognize the query BloodHound's builder queries construct
// against the bare node variable (recognize.FromNodeCriteria's documented
// shape, e.g. FetchNodeIDsByKind's single KindMatcher, possibly combined with
// an id() filter) and serve it from the in-memory engine.
//
// The embedded graph.NodeQuery is the PostgreSQL transaction's own query,
// built when the owning wrapper is bound to that transaction and otherwise
// the first time a call needs PostgreSQL (inner), so building and serving a
// query never opens the transaction. Every method is overridden for that
// reason, First only to delegate.
//
// The zero value is not useful; construct one via wrappedTransaction's own
// Nodes().
type recordingNodeQuery struct {
	graph.NodeQuery

	tx *wrappedTransaction

	// pending holds the Filter, Filterf, OrderBy, Offset and Limit calls made
	// while the inner query did not exist yet, in call order; inner replays
	// them on it. dawgs' builder methods take what they are given at the
	// call -- Filterf calls its provider, and every criteria is deep-copied
	// (query.Builder.Apply) -- so a call kept here keeps it the same way:
	// Filterf's provider is called when the call is made, and the criteria
	// are copied then (snapshotCriteria). The replay hands the backend those
	// values, and criteria holds the same ones for the engine, so the query
	// PostgreSQL runs is the one the caller built, and the one the engine
	// was offered, whatever the caller changes in between.
	pending []func(graph.NodeQuery) graph.NodeQuery

	// criteria accumulates every Filter/Filterf argument, in call order.
	// Count/FetchIDs/FetchKinds only attempt to recognize and serve the query
	// when exactly one criteria was recorded -- recognize.FromNodeCriteria's
	// accepted shape is always a single conjunction built in one Filter (or
	// Filterf) call, never several composed together (mirrors
	// recordingRelationshipQuery.criteria; see relationship_query.go's doc).
	criteria []graph.Criteria

	// tainted is set by OrderBy, Offset, Limit, Update, Delete, Query, or
	// Fetch: any of these changes what Count/FetchIDs/FetchKinds would need
	// to mean -- an order/offset/limit the engine's own bitset-backed answer
	// does not implement, a mutation that must go straight to PostgreSQL, or
	// caller-supplied final criteria (Query's and Fetch's), which the pg
	// driver applies to this query's builder for good -- so once set the
	// engine must not be consulted for any of the three for the rest of this
	// query's life (mirrors recordingRelationshipQuery.tainted).
	tainted bool
}

// build applies one builder call to the inner query, or keeps it in pending
// until there is one.
func (r *recordingNodeQuery) build(call func(graph.NodeQuery) graph.NodeQuery) {
	if r.NodeQuery == nil {
		r.pending = append(r.pending, call)
		return
	}
	r.NodeQuery = call(r.NodeQuery)
}

// snapshotCriteria is criteria as dawgs' query builder keeps it once a builder
// call has applied it: a deep copy (query.Builder.Apply's cypher.Copy). A
// value cypher.Copy does not know is kept as it is: dawgs' builder meets it
// at the replay as it would have at the call.
func snapshotCriteria(criteria graph.Criteria) graph.Criteria {
	return cypher.Copy(criteria, keepUncopyableCriteria)
}

// snapshotCriteriaList is snapshotCriteria of each of criteria, in a slice of
// its own, so the caller reusing its slice changes nothing either.
func snapshotCriteriaList(criteria []graph.Criteria) []graph.Criteria {
	if criteria == nil {
		return nil
	}
	snapshot := make([]graph.Criteria, len(criteria))
	for i, item := range criteria {
		snapshot[i] = snapshotCriteria(item)
	}
	return snapshot
}

// keepUncopyableCriteria is snapshotCriteria's cypher.Copy extension for a
// value it does not know.
func keepUncopyableCriteria(criteria graph.Criteria) (graph.Criteria, bool) {
	return criteria, true
}

// inner returns the PostgreSQL transaction's own query, building it first if
// it does not exist yet: from the owning wrapper's transaction, opening it if
// nothing has yet (wrappedTransaction.pgTx), with the pending builder calls
// replayed on it. Its error is pgTx's.
func (r *recordingNodeQuery) inner() (graph.NodeQuery, error) {
	if r.NodeQuery == nil {
		tx, err := r.tx.pgTx()
		if err != nil {
			return nil, err
		}
		q := tx.Nodes()
		for _, call := range r.pending {
			q = call(q)
		}
		r.NodeQuery, r.pending = q, nil
	}
	return r.NodeQuery, nil
}

// Filter records criteria and delegates to the inner query, returning this
// same wrapper so the fluent chain keeps flowing through recordingNodeQuery.
// Without an inner query yet, what it records and later replays is a copy
// taken now (pending's doc).
func (r *recordingNodeQuery) Filter(criteria graph.Criteria) graph.NodeQuery {
	if r.NodeQuery == nil {
		criteria = snapshotCriteria(criteria)
	}
	r.criteria = append(r.criteria, criteria)
	r.build(func(q graph.NodeQuery) graph.NodeQuery { return q.Filter(criteria) })
	return r
}

// Filterf calls criteriaDelegate once to record its result. With an inner
// query, it then passes criteriaDelegate itself through to the inner query's
// own Filterf -- rather than a closure fixed to the already-observed value --
// so the inner query's own semantics for calling the provider are
// unaffected. Without one, the provider has been called now, when dawgs'
// Filterf would have called it, and the replay hands the inner query's
// Filterf a provider of a copy of that result, the one the engine is offered
// (pending's doc).
func (r *recordingNodeQuery) Filterf(criteriaDelegate graph.CriteriaProvider) graph.NodeQuery {
	criteria := criteriaDelegate()
	if r.NodeQuery != nil {
		r.criteria = append(r.criteria, criteria)
		r.NodeQuery = r.NodeQuery.Filterf(criteriaDelegate)
		return r
	}
	criteria = snapshotCriteria(criteria)
	r.criteria = append(r.criteria, criteria)
	r.pending = append(r.pending, func(q graph.NodeQuery) graph.NodeQuery {
		return q.Filterf(func() graph.Criteria { return criteria })
	})
	return r
}

// OrderBy taints the query (see tainted's doc) and delegates, copying
// criteria now when there is no inner query yet (pending's doc).
func (r *recordingNodeQuery) OrderBy(criteria ...graph.Criteria) graph.NodeQuery {
	r.tainted = true
	if r.NodeQuery == nil {
		criteria = snapshotCriteriaList(criteria)
	}
	r.build(func(q graph.NodeQuery) graph.NodeQuery { return q.OrderBy(criteria...) })
	return r
}

// Offset taints the query (see tainted's doc) and delegates.
func (r *recordingNodeQuery) Offset(skip int) graph.NodeQuery {
	r.tainted = true
	r.build(func(q graph.NodeQuery) graph.NodeQuery { return q.Offset(skip) })
	return r
}

// Limit taints the query (see tainted's doc) and delegates.
func (r *recordingNodeQuery) Limit(limit int) graph.NodeQuery {
	r.tainted = true
	r.build(func(q graph.NodeQuery) graph.NodeQuery { return q.Limit(limit) })
	return r
}

// Update taints the query (see tainted's doc), notes the write on the owning
// transaction (readWrites' doc, transaction.go), and delegates.
func (r *recordingNodeQuery) Update(properties *graph.Properties) error {
	r.tainted = true
	q, err := r.inner()
	if err != nil {
		return err
	}
	r.tx.writes.note("ReadTransaction: NodeQuery.Update escapes changelog tracking")
	return q.Update(properties)
}

// Delete taints the query (see tainted's doc), notes the write on the owning
// transaction (readWrites' doc, transaction.go), and delegates.
func (r *recordingNodeQuery) Delete() error {
	r.tainted = true
	q, err := r.inner()
	if err != nil {
		return err
	}
	r.tx.writes.note("ReadTransaction: NodeQuery.Delete escapes changelog tracking")
	return q.Delete()
}

// Query taints the query (see tainted's doc) and delegates. Unlike Count/
// FetchIDs/FetchKinds, Query hands the caller a raw graph.Result to project
// however it likes (optionally narrowed further by finalCriteria) -- a shape
// the engine has no fixed answer type for, so it is never a candidate for
// engine service and is tainted unconditionally rather than merely being
// left unintercepted, so that a later Count/FetchIDs/FetchKinds call on the
// same chained query also stops consulting the engine.
//
// finalCriteria carrying an updating clause (hasUpdatingClause,
// write_observer.go) make this call a write -- the pg driver's own Delete
// and Update are built exactly this way -- so it is noted on the owning
// transaction first (readWrites' doc, transaction.go), like Update/Delete.
func (r *recordingNodeQuery) Query(delegate func(results graph.Result) error, finalCriteria ...graph.Criteria) error {
	r.tainted = true
	q, err := r.inner()
	if err != nil {
		return err
	}
	if hasUpdatingClause(finalCriteria) {
		r.tx.writes.note("ReadTransaction: NodeQuery.Query updating clause escapes changelog tracking")
	}
	return q.Query(delegate, finalCriteria...)
}

// Fetch taints the query and notes a write exactly as Query does (see its
// doc): the pg driver appends finalCriteria to Fetch's own RETURN, so they
// stay on this query's builder, and an updating clause among them writes.
// Fetch itself is never served from the engine.
func (r *recordingNodeQuery) Fetch(delegate func(cursor graph.Cursor[*graph.Node]) error, finalCriteria ...graph.Criteria) error {
	r.tainted = true
	q, err := r.inner()
	if err != nil {
		return err
	}
	if hasUpdatingClause(finalCriteria) {
		r.tx.writes.note("ReadTransaction: NodeQuery.Fetch updating clause escapes changelog tracking")
	}
	return q.Fetch(delegate, finalCriteria...)
}

// First delegates to the inner query: it returns a whole node, properties
// included, which the engine never serves.
func (r *recordingNodeQuery) First() (*graph.Node, error) {
	q, err := r.inner()
	if err != nil {
		return nil, err
	}
	return q.First()
}

// Count attempts to serve the query from the engine when nothing has tainted
// it, the owning transaction has not been declined
// (wrappedTransaction.serveable: no WithGraph, no write), and exactly one criteria
// was recorded: recognize.FromNodeCriteria is run against it, and on a
// recognized shape, engine.TryNodeCount is tried. Every other case (tainted,
// declined, criteria count != 1, unrecognized shape, or the engine itself
// declining) falls through to the inner query's own Count.
func (r *recordingNodeQuery) Count() (int64, error) {
	if !r.tainted && r.tx.serveable() && len(r.criteria) == 1 {
		if spec, ok := recognize.FromNodeCriteria(r.criteria[0]); ok {
			if n, served := r.tx.engine.TryNodeCount(r.tx.readContext(), spec); served {
				return n, nil
			}
		}
	}
	q, err := r.inner()
	if err != nil {
		return 0, err
	}
	return q.Count()
}

// FetchIDs attempts to serve the query from the engine under the same
// conditions as Count (see its doc). On a served result, the returned
// graph.Cursor[graph.ID] is handed to delegate exactly as a live database
// cursor would be -- any error delegate returns is propagated unchanged.
//
// The cursor is closed by this method (not by delegate), matching the pg
// driver's own convention and recordingRelationshipQuery.
// FetchAllShortestPaths' identical convention (relationship_query.go): a
// delegate that returns early without fully draining Chan() would otherwise
// leak the feeder goroutine, which blocks forever on an unbuffered send
// until something cancels its context -- only Close() does that.
func (r *recordingNodeQuery) FetchIDs(delegate func(cursor graph.Cursor[graph.ID]) error) error {
	if !r.tainted && r.tx.serveable() && len(r.criteria) == 1 {
		if spec, ok := recognize.FromNodeCriteria(r.criteria[0]); ok {
			if cursor, served := r.tx.engine.TryNodeFetchIDs(r.tx.readContext(), spec); served {
				defer cursor.Close()
				return delegate(cursor)
			}
		}
	}
	q, err := r.inner()
	if err != nil {
		return err
	}
	return q.FetchIDs(delegate)
}

// FetchKinds attempts to serve the query from the engine under the same
// conditions as Count (see its doc). See FetchIDs' doc for the cursor-close
// convention, applied identically here.
func (r *recordingNodeQuery) FetchKinds(delegate func(cursor graph.Cursor[graph.KindsResult]) error) error {
	if !r.tainted && r.tx.serveable() && len(r.criteria) == 1 {
		if spec, ok := recognize.FromNodeCriteria(r.criteria[0]); ok {
			if cursor, served := r.tx.engine.TryNodeFetchKinds(r.tx.readContext(), spec); served {
				defer cursor.Close()
				return delegate(cursor)
			}
		}
	}
	q, err := r.inner()
	if err != nil {
		return err
	}
	return q.FetchKinds(delegate)
}
