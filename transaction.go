// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"errors"
	"runtime"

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
// opening anything.
//
// The zero value is not useful; a wrappedTransaction is only ever
// constructed by Driver.ReadTransaction (driver.go), once per delegate
// invocation, so declined never leaks across a dawgs-driven retry of the
// same TransactionDelegate, and by WithGraph.
type wrappedTransaction struct {
	// Transaction is the PostgreSQL transaction this wrapper is bound to:
	// nil until pgTx opens it through pg. A wrapper a unit test builds
	// directly is bound from the start and has no pg.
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
func (t *wrappedTransaction) pgTx() (graph.Transaction, error) {
	if t.Transaction == nil {
		tx, err := t.pg.open()
		if err != nil {
			return nil, err
		}
		t.Transaction = tx
	}
	return t.Transaction, nil
}

// pgRead is the PostgreSQL side of one Driver.ReadTransaction call. The
// backend's ReadTransaction is not called until something first needs
// PostgreSQL (open): a query the engine declines, a write, Raw, a builder
// query the engine does not serve, Commit or WithGraph. A read the engine
// answers whole never calls it, so it pays none of the set-up the backend
// does per transaction -- under dawgs v1.0.2 with traversal limits
// configured, a read and a set_config before the delegate runs and a restore
// after, about half a millisecond -- and holds no pooled connection.
//
// The backend's ReadTransaction runs its delegate inside the call, so open
// runs it on a goroutine of its own (run) whose delegate hands the
// transaction over and waits for the result of the delegate Driver.
// ReadTransaction was given, which keeps running on the caller's goroutine.
// So commit and rollback stay the backend's, decided by that result as
// before, and every PostgreSQL statement of the call runs on that one
// transaction, which keeps dawgs v1.0's one compact-search result per
// transaction. The goroutine never outlives the call: finish, or abandon
// while a panic unwinds, waits for it on every way out.
//
// Like the transaction it stands for, a pgRead is used by one goroutine at
// a time.
type pgRead struct {
	backend     pgBackend
	ctx         context.Context
	options     []graph.TransactionOption
	memoryLimit size.Size

	// tx is the backend's transaction once open received it; err is why open
	// could not, returned by every later open. Once the call has returned,
	// err refuses an open that would otherwise start a goroutine nothing
	// waits for (end).
	tx  graph.Transaction
	err error

	// started is set when open launches run. The backend's delegate hands
	// each transaction over on txs, then waits on results for what the
	// delegate returned; parked is true while it waits. run delivers what
	// the backend's ReadTransaction did on outcome, buffered so run never
	// blocks on it; finished is set once it has been received, when run is
	// gone. final is that outcome.
	started  bool
	txs      chan graph.Transaction
	results  chan error
	outcome  chan backendOutcome
	parked   bool
	finished bool
	final    backendOutcome
}

// backendOutcome is what the backend's ReadTransaction did: returned err, or
// panicked with value (nil for runtime.Goexit).
type backendOutcome struct {
	err      error
	panicked bool
	value    any
}

// rethrow raises a backend panic on the calling goroutine with its own value,
// or ends the goroutine as the backend's runtime.Goexit would have.
func (o backendOutcome) rethrow() {
	if o.value == nil {
		runtime.Goexit()
	}
	panic(o.value)
}

var (
	// errReadDelegatePanicked is what the backend's delegate returns while
	// the delegate Driver.ReadTransaction was given panics, so the backend
	// rolls back and closes the transaction as the panic would have. The
	// panic, not this, reaches the caller.
	errReadDelegatePanicked = errors.New("bloodtrail: read transaction delegate panicked")

	// errNoReadTransaction fails a call that needs PostgreSQL when the
	// backend returned without running its delegate or panicked doing so.
	errNoReadTransaction = errors.New("bloodtrail: PostgreSQL read transaction did not run its delegate")

	// errReadTransactionEnded refuses a call that needs PostgreSQL made
	// through a wrapper after its Driver.ReadTransaction returned.
	errReadTransactionEnded = errors.New("bloodtrail: read transaction has ended")
)

// open returns the backend's transaction, calling the backend's
// ReadTransaction for it the first time with the caller's context and
// options, unchanged. A context already done refuses without calling the
// backend, returning the context's own error -- what the backend would have
// failed with, and what a done context makes the engine decline on. A
// backend that fails before it runs its delegate (acquiring a connection,
// BEGIN, its own set-up) fails this call with its own error, and every later
// one; one that panics there panics here, with its own value.
func (p *pgRead) open() (graph.Transaction, error) {
	if p.tx != nil || p.err != nil {
		return p.tx, p.err
	}
	if err := applyContext(p.ctx).Err(); err != nil {
		p.err = err
		return nil, err
	}

	p.started = true
	p.txs = make(chan graph.Transaction)
	p.results = make(chan error)
	p.outcome = make(chan backendOutcome, 1)
	go p.run()

	select {
	case tx := <-p.txs:
		p.tx, p.parked = tx, true
		return tx, nil
	case out := <-p.outcome:
		p.finished, p.final = true, out
		p.err = out.err
		if p.err == nil || out.panicked {
			p.err = errNoReadTransaction
		}
		if out.panicked {
			p.final = backendOutcome{err: errNoReadTransaction}
			out.rethrow()
		}
		return nil, p.err
	}
}

// run calls the backend's ReadTransaction, on the goroutine open starts, and
// delivers what it did on outcome however it ends. Its delegate hands each
// transaction over and returns whatever it is sent back.
func (p *pgRead) run() {
	var out backendOutcome
	returned := false
	defer func() {
		if !returned {
			out.panicked, out.value = true, recover()
		}
		p.outcome <- out
	}()
	out.err = p.backend.ReadTransaction(p.ctx, func(tx graph.Transaction) error {
		p.txs <- tx
		return <-p.results
	}, p.options...)
	returned = true
}

// finish ends the call once the delegate Driver.ReadTransaction was given
// returned err, and returns the call's result. If the backend was never
// called, that is err. Otherwise err is what the backend's delegate returns,
// so the backend commits or rolls back on it as before, and the result is
// what the backend's ReadTransaction returned -- or its panic, raised here.
// A backend that invokes its delegate again (a retry) has the delegate run
// again on the transaction it hands over, through rerun.
func (p *pgRead) finish(err error, rerun func(graph.Transaction) error) error {
	defer p.end()
	if !p.started {
		return err
	}
	for !p.finished {
		if p.parked {
			p.parked = false
			p.results <- err
		}
		select {
		case tx := <-p.txs:
			p.parked = true
			err = rerun(tx)
		case p.final = <-p.outcome:
			p.finished = true
		}
	}
	if p.final.panicked {
		p.final.rethrow()
	}
	return p.final.err
}

// abandon ends the call while a panic (or runtime.Goexit) from the delegate
// Driver.ReadTransaction was given unwinds through it: the backend's
// delegate returns errReadDelegatePanicked, every time the backend invokes
// it, so the backend closes its transaction without committing, and abandon
// waits for the backend to return. What it did is dropped: the delegate's
// panic is what reaches the caller.
func (p *pgRead) abandon() {
	defer p.end()
	for p.started && !p.finished {
		if p.parked {
			p.parked = false
			p.results <- errReadDelegatePanicked
		}
		select {
		case <-p.txs:
			p.parked = true
		case p.final = <-p.outcome:
			p.finished = true
		}
	}
}

// end refuses every open from now on that would call the backend.
func (p *pgRead) end() {
	if p.tx == nil && p.err == nil {
		p.err = errReadTransactionEnded
	}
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
// calls it once, after its delegate returns.
func (w *readWrites) settle() {
	if !w.wrote() || w.eng == nil {
		return
	}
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
	if t.Transaction != nil {
		return t.Transaction.GraphQueryMemoryLimit()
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
	if t.Transaction != nil {
		q.RelationshipQuery = t.Transaction.Relationships()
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
	if t.Transaction != nil {
		q.NodeQuery = t.Transaction.Nodes()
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
