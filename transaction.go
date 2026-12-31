// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
)

// servingEngine is the slice of *engine.Engine the read wrappers consult:
// every Try* serving entry point, and nothing that changes engine state. It
// exists so a unit test can observe what the wrappers hand the engine (the
// caller's context, above all) without a live snapshot; production always
// stores the Driver's own *engine.Engine here.
type servingEngine interface {
	TryCypher(ctx context.Context, tx graph.Transaction, text string, params map[string]any) (graph.Result, bool)
	TryAllShortestPaths(ctx context.Context, tx graph.Transaction, pq recognize.PathQuery) (graph.PathSet, bool)
	TryNodeCount(ctx context.Context, spec recognize.NodeSpec) (int64, bool)
	TryNodeFetchIDs(ctx context.Context, spec recognize.NodeSpec) (graph.Cursor[graph.ID], bool)
	TryNodeFetchKinds(ctx context.Context, spec recognize.NodeSpec) (graph.Cursor[graph.KindsResult], bool)
	TryRelCount(ctx context.Context, spec recognize.RelSpec) (int64, bool)
	TryRelFetchIDs(ctx context.Context, spec recognize.RelSpec) (graph.Cursor[graph.ID], bool)
	TryRelFetchTriples(ctx context.Context, spec recognize.RelSpec) (graph.Cursor[graph.RelationshipTripleResult], bool)
	TryRelFetchKinds(ctx context.Context, spec recognize.RelSpec) (graph.Cursor[graph.RelationshipKindsResult], bool)
	TryRelQueryRows(ctx context.Context, spec recognize.RelSpec, proj recognize.RowProjection, orderByEdgeID bool) (graph.Result, bool)
}

var _ servingEngine = (*engine.Engine)(nil)

// wrappedTransaction wraps a read's PostgreSQL transaction so that queries
// running under it get a chance to be served from the in-memory path engine
// instead of PostgreSQL, wherever engine.TryCypher/TryAllShortestPaths
// recognizes and can serve the shape.
//
// The PostgreSQL transaction is opened only when something first needs it
// (pgRead's doc): until then the embedded graph.Transaction is nil, and every
// method that needs one gets it through pgTx, which opens it and binds it
// here. So every graph.Transaction method is overridden, none promoted: the
// four write methods and Raw note the write (readWrites' doc) and delegate,
// Commit and WithGraph delegate, and GraphQueryMemoryLimit answers without
// opening anything. TestWrappersOverrideEveryMethod pins that, so a dawgs
// that adds a method fails the test instead of a promoted call panicking on
// the nil interface.
//
// Like dawgs' own transactions, a wrapper is meant for one goroutine at a
// time. Reads served from memory never wrote it, though, so callers that
// shared one across goroutines for reads met no race in the wrapper itself
// (two declines then share the one PostgreSQL transaction, which is dawgs'
// own concern); binding that transaction on a decline must keep it so. The
// binding is therefore read and written only under pg.mu (pgTx, bound),
// never through the field directly. The rest of the wrapper's state
// (declined, writes) changes only on WithGraph or a write, which were never
// safe to share.
//
// The zero value is not useful; a wrappedTransaction is only ever
// constructed by Driver.ReadTransaction (driver.go), once per delegate
// invocation, so declined never leaks across a dawgs-driven retry of the
// same TransactionDelegate, and by WithGraph.
type wrappedTransaction struct {
	// Transaction is the PostgreSQL transaction this wrapper is bound to:
	// nil until pgTx opens it through pg. Read it through bound or pgTx,
	// which hold pg.mu (the wrapper's doc). A wrapper a unit test builds
	// directly is bound from the start, has no pg, and is never rebound.
	graph.Transaction

	// pg is the PostgreSQL side of the Driver.ReadTransaction call this
	// wrapper belongs to, shared by every wrapper the call hands out.
	pg *pgRead

	engine servingEngine

	// ctx is the context Driver.ReadTransaction was called with, handed to
	// every engine serving call made under this transaction. A served read
	// is not purely in-memory -- hydration reads rows back from PostgreSQL
	// through the engine's own pool -- so serving it under
	// context.Background() ignored the caller's cancellation and deadline,
	// and held a second pooled connection with no bound on it while this
	// transaction already holds one (at MaxConns, a pool that can then wedge
	// on itself). nil only for a wrapper a unit test builds directly;
	// readContext turns that into context.Background().
	ctx context.Context

	// declined is set by WithGraph: a transaction retargeted at a non-default
	// graph is outside what the engine's single-graph snapshot can answer
	// for, so the engine must not serve any further call on it -- Query
	// falls straight through to the inner transaction instead of trying
	// TryCypher, and recordingRelationshipQuery.FetchAllShortestPaths
	// (relationship_query.go) checks it too. Read it through serveable,
	// never directly: a write through this transaction declines it as well.
	declined bool

	// writes is shared by every wrapper one Driver.ReadTransaction call hands
	// out, WithGraph's included -- see readWrites' doc. nil only for a
	// wrapper a unit test builds directly.
	writes *readWrites

	// stableOrAutocommit is readIsolationStable's verdict on the options
	// Driver.ReadTransaction was called with: true when the read runs
	// autocommit (no isolation option) or in a READ WRITE REPEATABLE READ or
	// SERIALIZABLE transaction. Under dawgs v1.0 the engine serves a
	// shortest-path query only when it is true (StableOrAutocommit). The
	// zero value, false, is the conservative one.
	stableOrAutocommit bool
}

// StableOrAutocommit reports stableOrAutocommit to the engine, which reads
// it through its own interface (engine.shortestPathTxStable): dawgs v1.0's
// PostgreSQL refuses shortest-path queries in an explicit transaction below
// REPEATABLE READ.
func (t *wrappedTransaction) StableOrAutocommit() bool { return t.stableOrAutocommit }

// pgTx returns the PostgreSQL transaction this wrapper is bound to, opening
// it first (pgRead.open) if nothing has yet, and binding it. Its error is
// pgRead.open's: the caller's done context, or why the backend could not
// open one. Every caller turns that error into its own return value without
// running anything, and notes no write.
//
// The check, the open and the binding all run under pg.mu
// (pgRead.openLocked), so a concurrent bound sees nil or the bound
// transaction, never a torn write.
func (t *wrappedTransaction) pgTx() (graph.Transaction, error) {
	if t.pg == nil {
		return t.Transaction, nil
	}
	t.pg.mu.Lock()
	defer t.pg.mu.Unlock()
	if t.Transaction == nil {
		tx, err := t.pg.openLocked()
		if err != nil {
			return nil, err
		}
		t.Transaction = tx
	}
	return t.Transaction, nil
}

// bound returns the PostgreSQL transaction this wrapper is bound to, or nil
// when nothing has opened it yet, without opening it. It reads under pg.mu,
// which pgTx binds under; a wrapper with no pg was bound when it was built
// and is never rebound.
func (t *wrappedTransaction) bound() graph.Transaction {
	if t.pg == nil {
		return t.Transaction
	}
	t.pg.mu.Lock()
	defer t.pg.mu.Unlock()
	return t.Transaction
}

// readWrites records the writes made through one Driver.ReadTransaction
// call.
//
// dawgs' pg ReadTransaction is not read-only: it opens no transaction at all
// (drivers/pg/manager.go's SchemaManager.ReadTransaction hands the delegate
// a bare pooled connection -- no BEGIN, let alone BEGIN READ ONLY), so a
// write made through it autocommits statement by statement. Rejecting such
// writes would change behavior upstream BloodHound may depend on (nothing
// proves it never writes inside a ReadTransaction), so they are let through
// and accounted for the way a write made anywhere else is: the first one
// bumps the watermark eagerly (ensureBumped), every one records a ChangeSet
// fallback -- none of these calls tells this package which keys it touched
// -- and Driver.ReadTransaction Applies the scope once the delegate
// returns, whatever it returned, because each write was durable the moment
// its statement ran. Until then the replica cannot reflect them, so a
// write also stops every later engine serve on the same call
// (wrappedTransaction.serveable).
//
// Without this, such a write reached PostgreSQL with no watermark bump and
// no Apply: the replica kept serving the pre-write graph indefinitely, and a
// shutdown snapshot was stamped as matching PostgreSQL's counter.
type readWrites struct {
	eng *engine.Engine
	ctx context.Context

	// scope is nil until the first write.
	scope *engine.WriteScope
}

// note records one write. It runs before the write is delegated: the
// watermark protocol bumps ahead of a write's effect, never after it.
func (w *readWrites) note(reason string) {
	if w == nil {
		return
	}
	if w.scope == nil {
		w.scope = engine.NewWriteScope()
	}
	w.scope.Changes().RecordFallback(reason)
	ensureBumped(w.ctx, w.eng, w.scope)
}

// wrote reports whether any write has been noted.
func (w *readWrites) wrote() bool {
	return w != nil && w.scope != nil
}

// settle Applies the noted writes, if there were any. Driver.ReadTransaction
// calls it once, after its delegate returns. Their outcome counts as unknown
// whatever that delegate returned: it is the only one to have seen the
// writes' own errors, and dawgs' query builder does not report all of them
// (observingNodeQuery.autocommit).
func (w *readWrites) settle() {
	if !w.wrote() || w.eng == nil {
		return
	}
	w.scope.NoteOutcomeUnknown()
	w.eng.Apply(applyContext(w.ctx), w.scope)
}

// serveable reports whether the engine may be consulted for a read on this
// transaction: not once WithGraph has retargeted it (declined's doc), and
// not once anything has written through it (readWrites' doc).
func (t *wrappedTransaction) serveable() bool {
	return !t.declined && !t.writes.wrote()
}

// readContext is the context an engine serving call runs under -- see ctx's
// doc.
func (t *wrappedTransaction) readContext() context.Context {
	return applyContext(t.ctx)
}

// WithGraph delegates to the PostgreSQL transaction (so graph-scoping
// behavior is unchanged), opening it if nothing has yet, and returns a fresh
// wrapper around the result with declined set -- once a transaction has been
// retargeted, the engine must not attempt to serve any query run under it,
// so everything after this needs PostgreSQL anyway.
//
// The receiver is declined too, not just the returned wrapper. dawgs' pg
// transaction retargets itself and returns the same object (it assigns its
// own targetSchema and returns the receiver), so after this call the
// PostgreSQL side of THIS wrapper answers for g as well -- and every query
// wrapper already handed out from it binds that same retargeted
// transaction. Leaving the receiver undeclined let a caller that retargets
// and keeps using its original handle get default-graph answers out of the
// snapshot for a transaction PostgreSQL had moved to another graph.
//
// If the transaction cannot be opened (pgTx), the returned wrapper is bound
// to nothing and shares the receiver's pgRead, so every call on it that
// needs PostgreSQL fails with the same error.
func (t *wrappedTransaction) WithGraph(g graph.Graph) graph.Transaction {
	t.declined = true
	retargeted := &wrappedTransaction{
		pg:                 t.pg,
		engine:             t.engine,
		ctx:                t.ctx,
		declined:           true,
		writes:             t.writes,
		stableOrAutocommit: t.stableOrAutocommit,
	}
	if tx, err := t.pgTx(); err == nil {
		retargeted.Transaction = tx.WithGraph(g)
	}
	return retargeted
}

// CreateNode notes the write (readWrites' doc) and delegates.
func (t *wrappedTransaction) CreateNode(properties *graph.Properties, kinds ...graph.Kind) (*graph.Node, error) {
	tx, err := t.pgTx()
	if err != nil {
		return nil, err
	}
	t.writes.note("ReadTransaction: CreateNode escapes changelog tracking")
	return tx.CreateNode(properties, kinds...)
}

// UpdateNode notes the write (readWrites' doc) and delegates.
func (t *wrappedTransaction) UpdateNode(node *graph.Node) error {
	tx, err := t.pgTx()
	if err != nil {
		return err
	}
	t.writes.note("ReadTransaction: UpdateNode escapes changelog tracking")
	return tx.UpdateNode(node)
}

// CreateRelationshipByIDs notes the write (readWrites' doc) and delegates.
func (t *wrappedTransaction) CreateRelationshipByIDs(startNodeID, endNodeID graph.ID, kind graph.Kind, properties *graph.Properties) (*graph.Relationship, error) {
	tx, err := t.pgTx()
	if err != nil {
		return nil, err
	}
	t.writes.note("ReadTransaction: CreateRelationshipByIDs escapes changelog tracking")
	return tx.CreateRelationshipByIDs(startNodeID, endNodeID, kind, properties)
}

// UpdateRelationship notes the write (readWrites' doc) and delegates.
func (t *wrappedTransaction) UpdateRelationship(relationship *graph.Relationship) error {
	tx, err := t.pgTx()
	if err != nil {
		return err
	}
	t.writes.note("ReadTransaction: UpdateRelationship escapes changelog tracking")
	return tx.UpdateRelationship(relationship)
}

// Raw notes a write unconditionally and delegates: its query is
// driver-specific SQL this package cannot classify (observingTransaction.Raw
// makes the same call on the write side). Nothing upstream runs a graph Raw
// query through the live graph's ReadTransaction today (its only graph Raw
// reads target Neo4j, in the migration tooling), so this costs no rebuilds
// in practice.
func (t *wrappedTransaction) Raw(query string, parameters map[string]any) graph.Result {
	tx, err := t.pgTx()
	if err != nil {
		return graph.NewErrorResult(err)
	}
	t.writes.note("ReadTransaction: Raw escapes changelog tracking")
	return tx.Raw(query, parameters)
}

// Commit delegates to the PostgreSQL transaction, opening it if nothing has
// yet, as committing it would have before it was opened lazily.
func (t *wrappedTransaction) Commit() error {
	tx, err := t.pgTx()
	if err != nil {
		return err
	}
	return tx.Commit()
}

// GraphQueryMemoryLimit is the PostgreSQL transaction's, once there is one,
// and until then the limit the driver gave the backend, which is what its
// transaction reports (pgRead.memoryLimit): the shortest-path engine reads it
// for every query it serves (engine.servePathQuery), which must not open the
// backend.
func (t *wrappedTransaction) GraphQueryMemoryLimit() size.Size {
	if tx := t.bound(); tx != nil {
		return tx.GraphQueryMemoryLimit()
	}
	return t.pg.memoryLimit
}

// Relationships returns a recordingRelationshipQuery, so a subsequent
// FetchAllShortestPaths call has a chance to be served from the engine. It
// wraps the PostgreSQL transaction's own RelationshipQuery when this wrapper
// is bound to one, and otherwise builds it the first time the query needs
// PostgreSQL (recordingRelationshipQuery.inner).
func (t *wrappedTransaction) Relationships() graph.RelationshipQuery {
	q := &recordingRelationshipQuery{tx: t}
	if tx := t.bound(); tx != nil {
		q.RelationshipQuery = tx.Relationships()
	}
	return q
}

// Nodes returns a recordingNodeQuery, so a subsequent Count, FetchIDs, or
// FetchKinds call has a chance to be served from the engine. Like
// Relationships, it wraps the PostgreSQL transaction's own NodeQuery when
// this wrapper is bound to one, and otherwise builds it the first time the
// query needs PostgreSQL (recordingNodeQuery.inner).
func (t *wrappedTransaction) Nodes() graph.NodeQuery {
	q := &recordingNodeQuery{tx: t}
	if tx := t.bound(); tx != nil {
		q.NodeQuery = tx.Nodes()
	}
	return q
}

// Query attempts to serve query/parameters from the engine via TryCypher,
// falling back to the PostgreSQL transaction's own Query, opening it if
// nothing has yet, whenever the engine declines -- disabled, no snapshot,
// unrecognized text, bound parameters, or any other reason (see
// engine.TryCypher's decline reasons) -- or when this transaction is no
// longer serveable (a prior WithGraph, or a write).
//
// Text the engine did not serve is sniffed for an updating clause
// (readQueryMutates) before it goes to PostgreSQL, and noted as a write when
// it has one (readWrites' doc). The sniff runs only on that path: the engine
// never plans an updating clause, so a served query is never a write, and a
// served read does not pay for a second parse.
func (t *wrappedTransaction) Query(query string, parameters map[string]any) graph.Result {
	if t.serveable() {
		if result, served := t.engine.TryCypher(t.readContext(), t, query, parameters); served {
			return result
		}
	}
	tx, err := t.pgTx()
	if err != nil {
		return graph.NewErrorResult(err)
	}
	if readQueryMutates(query) {
		t.writes.note("ReadTransaction: mutating Cypher escapes changelog tracking")
	}
	return tx.Query(query, parameters)
}

// readQueryMutates reports whether Cypher text run through a ReadTransaction
// can write. It parses exactly as the pg driver does before executing
// anything (drivers/pg/compiler.go in the pinned dawgs v0.8.0:
// frontend.ParseCypher with a filterless frontend.NewContext()), so the
// answer is exact: text that fails that parse never reaches PostgreSQL, and
// is no write, and text that passes it writes exactly when it carries an
// updating clause. A parser panic still reports true, the conservative
// answer.
//
// cypherMutates is deliberately not reused here. It parses under
// frontend.DefaultCypherContext, whose filters reject every query with a
// $parameter or a procedure CALL as well as every updating clause -- so it
// reports each of those as mutating, which on this path would turn every
// parameterized read into a replica rebuild.
func readQueryMutates(text string) (mutates bool) {
	defer func() {
		if recover() != nil {
			mutates = true
		}
	}()

	regularQuery, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil || regularQuery == nil || regularQuery.SingleQuery == nil {
		return false
	}
	return singleQueryMutates(regularQuery.SingleQuery)
}
