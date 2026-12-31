// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
)

// ensureBumped bumps the pg watermark counter for scope's write, exactly
// once (WriteScope.Watermark's own bumped flag is the guard) -- called at
// the top of every observer method that is about to reach PostgreSQL with
// a mutating call, so the counter advances before this call's own pg
// effect, per the watermark protocol's spec amendment
// (internal/engine/watermark.go's BumpWatermark doc): the counter must
// still advance even for a write later rolled back, which is only possible
// if it is recorded before, not after, this call's own attempt.
//
// eng == nil is silently a no-op: every construction site under this
// package's control (driver.go's WriteTransaction/BatchOperation, and
// every wrapper's own Nodes()/Relationships()/WithGraph, below) always
// carries a real *engine.Engine, so a nil eng only ever happens in a unit
// test built to exercise ChangeSet recording in isolation, with no engine
// behind it at all (write_observer_test.go's newObservingTransaction and
// its observingNodeQuery/observingRelationshipQuery equivalents) -- the
// same "no database behind it" accommodation engine.claimRebuildLoop's own
// doc already makes for a nil pool.
//
// engine.ErrWatermarkUnavailable is BumpWatermark's own signal that this
// engine was never going to track a watermark at all (no pg pool bound to
// it -- see that error's own doc): distinct from every other bump failure,
// this never logs, never records a ChangeSet fallback, and never opens a
// watermark trust generation, matching the same tolerance the nil-eng branch
// above already gives unit tests (write_observer_test.go's disabledEngine()
// helper is exactly Enabled: false with a nil pool).
//
// ctx's cancellation does not reach the bump: BumpWatermark runs its UPDATE
// on context.WithoutCancel(ctx) under a bound of its own
// (bumpWatermarkTimeout), so a caller that has gone away -- whose write,
// on that same context, cannot land -- gets a successful bump that resolves
// as abandoned, not a failure that deletes the snapshot file.
//
// Any other error is a genuine failure: BumpWatermark's own protocol
// promise is that it never blocks the write it guards, so this logs once
// (every call, including a retry -- see below) and, the first time this
// scope's bump fails, opens a watermark trust generation for this write (via
// eng.NoteWatermarkBumpFailure, which also marks scope as the one thing that
// can later settle it) and records a ChangeSet fallback -- the applier can no
// longer trust a narrow delta for a write whose counter was never recorded,
// and that same fallback record is what starts the rebuild whose adoption
// eventually restores trust (engine.WatermarkTrusted's own doc).
//
// A scope whose bump has already failed once reaches this same default
// branch again on every later mutating call the same transaction/batch
// makes: Watermark's bumped flag never becomes true for a scope whose bump
// keeps failing, so the early-return guard above never fires, and the retry
// fails the identical bump again. eng.NoteWatermarkBumpFailure reports
// whether THIS call is the one that opened the generation (false on every
// such retry, since the scope is already marked -- its own doc); the
// ChangeSet fallback record is only added on that first call, since a scope
// already carrying a fallback record has nothing new for a repeat "watermark:
// bump failed: <err>" reason to add (ChangeSet.HasFallback() already reports
// true, apply.go's own rebuild trigger already fires) -- recording it again
// per retry would only grow scope's fallback reason set for no benefit.
func ensureBumped(ctx context.Context, eng *engine.Engine, scope *engine.WriteScope) {
	if eng == nil || scope == nil {
		return
	}
	if _, bumped := scope.Watermark(); bumped {
		return
	}

	// applyContext, not ctx directly: every call site below passes a
	// wrapper's own ctx field, which -- exactly like observingTransaction/
	// observingBatch's own ctx, applyContext's original callers -- may be
	// nil for a unit test that constructs one of these types directly. A
	// nil eng already short-circuits above for most of those tests (this
	// function's own doc); this guards the remaining case, a real
	// *engine.Engine with no ctx set on the wrapper that reached it.
	ctx = applyContext(ctx)

	counter, err := eng.BumpWatermark(ctx)
	switch {
	case err == nil:
		scope.SetWatermark(counter)
	case errors.Is(err, engine.ErrWatermarkUnavailable):
		// Nothing to do -- see this function's own doc.
	default:
		if eng.NoteWatermarkBumpFailure(ctx, scope, err) {
			scope.Changes().RecordFallback(fmt.Sprintf("watermark: bump failed: %v", err))
		}
	}
}

// resolveAbandonedWrite resolves scope's watermark bookkeeping
// (engine.ResolveAbandonedWrite) without a full Apply, for a write known to
// have produced no committed effect at all: driver.go's WriteTransaction error
// branch, and the error branch of every driver-level method that bumps
// eagerly at its own top (Run, WipeGraph, SetDefaultGraph,
// DeleteNodesByKinds, DeleteRelationshipsByKinds). See that method's own doc
// for both halves it resolves -- a bump that succeeded still has to fold into
// the applied counter, and a bump that FAILED settles here, since a write that
// returned an error left nothing behind for the replica to be missing.
//
// A no-op when eng or scope is nil, mirroring ensureBumped's own tolerance.
func resolveAbandonedWrite(ctx context.Context, eng *engine.Engine, scope *engine.WriteScope) {
	if eng == nil || scope == nil {
		return
	}
	eng.ResolveAbandonedWrite(applyContext(ctx), scope)
}

// nodeIDSymbol and edgeIDSymbol are the Cypher variable symbols dawgs/query's
// query.Node()/query.NodeID() and query.Relationship()/query.RelationshipID()
// constructors attach (query/identifiers.go's NodeSymbol/EdgeSymbol) --
// hardcoded here rather than imported, mirroring relationshipKindMatcherKinds'
// own "r" literal below and its doc's reasoning: this file stays free of a
// dawgs/query import the same way it stays free of a recognize import, since
// nothing here needs that package's general-purpose criteria builders, only
// the two fixed symbols its InIDs helper always uses.
const (
	nodeIDSymbol = "n"
	edgeIDSymbol = "r"
)

// scopeSlot returns where a write wrapper's current WriteScope lives: shared
// when the wrapper was handed out by an observingTransaction/observingBatch
// (Nodes, Relationships, WithGraph), otherwise the wrapper's own scope field.
//
// A handed-out wrapper must reach its owner's scope through the owner's own
// field, never through a copy of the pointer it held when the wrapper was
// made: Commit REPLACES the owner's scope (Apply, then a fresh WriteScope),
// and Driver.WriteTransaction/BatchOperation apply whatever the root
// observer's field holds once the delegate returns. With copied pointers, a
// query held across a Commit (q := b.Nodes(); b.Commit();
// q.Filter(...).Delete()) recorded into the scope that Commit had already
// applied and discarded, and a WithGraph child's own Commit reset only the
// child's copy -- every later write through the child landed in a scope
// nothing ever applied, while the root's (already applied) one was applied
// a second time. Either way a durable write never reached the replica.
func scopeSlot(own, shared **engine.WriteScope) **engine.WriteScope {
	if shared != nil {
		return shared
	}
	return own
}

// observingTransaction wraps a live graph.Transaction so that Driver.
// WriteTransaction (driver.go) can learn -- from the very same calls the
// caller was always going to make -- the ChangeSet (changes.go) Apply
// (apply.go) needs to replay the write into the in-memory engine: the
// actual read-back keys (node/edge database ids, or the objectid values an
// upsert identified its target by), or, where a key can't be pinned down, a
// fallback record naming why. Every override records onto scope before (or,
// for Query, without knowing whether it needs to) delegating to the inner
// transaction; the one call this file does not override
// (GraphQueryMemoryLimit) is promoted straight through by embedding,
// unchanged. Commit IS overridden, below, for its own reason.
//
// The zero value is not useful; construct one with a non-nil scope. scope is
// shared with every observingNodeQuery/observingRelationshipQuery this
// transaction hands out (Nodes/Relationships below) and with the
// observingTransaction WithGraph returns, so every write reachable from one
// WriteTransaction call accumulates onto the one scope Driver.
// WriteTransaction hands to engine.Apply once the call succeeds.
//
// eng is used by Commit alone, to flush scope immediately on a
// delegate-issued mid-transaction commit, mirroring observingBatch's own eng
// field and Commit override (see Commit's doc below) -- it is never
// consulted to decide whether a read can be served from the engine, and no
// method on this type, observingNodeQuery, or observingRelationshipQuery
// ever calls into eng (or any engine) for a read: every one of them wraps
// the driver's raw graph.Transaction/NodeQuery/RelationshipQuery directly
// (Driver.WriteTransaction, driver.go), never a wrappedTransaction/
// recordingNodeQuery/recordingRelationshipQuery (transaction.go,
// node_query.go, relationship_query.go) -- so there is no serving decision
// point anywhere on a WriteTransaction's read path for wrote() (below) to
// guard today. This is a verified, pinned fact, not an assumption: see
// TestWriteTransactionReadAfterWriteDelegatesToPG and
// TestBatchReadAfterWriteDelegatesToPG (staleness_integration_test.go), and
// this type's own wrote() doc, for the full argument.
//
// wrote() is still added, and referenced from a short note on every method
// below where a read flows through this type (Query, Nodes, Relationships),
// as defense against a future change that gives any of these types, or the
// query wrappers they hand out, direct engine access: whoever adds that must
// consult wrote() (or the owning transaction's) first and decline -- fall
// through to the inner, PostgreSQL-backed value -- whenever it reports true,
// the same way recordingNodeQuery/recordingRelationshipQuery already consult
// wrappedTransaction.declined today.
type observingTransaction struct {
	graph.Transaction

	scope *engine.WriteScope

	// shared, when set, points at the scope field of the observer this
	// wrapper was handed out by, and is used in place of scope -- see
	// scopeSlot.
	shared **engine.WriteScope
	eng    *engine.Engine

	// ctx is the context Driver.WriteTransaction was called with, carried
	// here purely so a mid-transaction Commit's engine.Apply call (which
	// reads written keys back from PostgreSQL) runs under the caller's own
	// deadline and cancellation rather than an unbounded one. It may be nil
	// -- unit tests construct this type directly, and nothing else on it
	// needs a context -- which applyContext turns into context.Background().
	ctx context.Context
}

// slotRef and current resolve this wrapper's scope -- see scopeSlot.
func (t *observingTransaction) slotRef() **engine.WriteScope { return scopeSlot(&t.scope, t.shared) }
func (t *observingTransaction) current() *engine.WriteScope  { return *t.slotRef() }

// wrote reports whether this transaction has recorded any write onto scope
// since Driver.WriteTransaction (driver.go) began it -- equivalently,
// whether scope's ChangeSet is non-empty (engine.WriteScope.Empty's doc).
//
// Once wrote() is true, PostgreSQL -- never this package's in-memory engine
// -- is the only source of truth for any further read run against this same
// transaction: the engine's snapshot is only ever brought up to date by the
// Apply call Driver.WriteTransaction (or, for a mid-transaction commit,
// Commit below) makes once a write is known to have landed, so by
// construction it cannot yet reflect a write this same transaction is still
// in the middle of. See the type doc above for why nothing on this type's
// read path actually consults wrote() today, and for exactly which future
// change would need to.
func (t *observingTransaction) wrote() bool {
	return !t.current().Empty()
}

// CreateNode delegates, then, once the delegate reports success, records
// the new node's own database id (only ever known from its return value,
// which this method used to discard) as a ChangeSet read-back key.
//
// An error, or no node, records a fallback instead: dawgs returns the error
// of reading the row its INSERT returned (a number the client cannot decode,
// say) after PostgreSQL ran that INSERT, so nothing names a row that commits
// with the transaction if the caller carries on. A transaction that rolls
// back never applies the record (Driver.WriteTransaction), so the ordinary
// failed create costs nothing.
func (t *observingTransaction) CreateNode(properties *graph.Properties, kinds ...graph.Kind) (*graph.Node, error) {
	ensureBumped(t.ctx, t.eng, t.current())
	node, err := t.Transaction.CreateNode(properties, kinds...)
	if err != nil || node == nil {
		t.current().Changes().RecordFallback(fmt.Sprintf("CreateNode: no id for a row it may have created: %v", err))
		return node, err
	}
	t.current().Changes().RecordNodeID(node.ID)
	return node, nil
}

// UpdateNode records node's own database id as a ChangeSet read-back key
// unconditionally, before delegating: the applier's read-back re-reads
// whatever PostgreSQL's row actually holds after the update, regardless of
// whether this particular call changed labels, properties, or both.
func (t *observingTransaction) UpdateNode(node *graph.Node) error {
	ensureBumped(t.ctx, t.eng, t.current())
	if node != nil {
		t.current().Changes().RecordNodeID(node.ID)
	}
	return t.Transaction.UpdateNode(node)
}

// CreateRelationshipByIDs delegates, then, once the delegate reports
// success, records the new relationship's own database id (only ever known
// from its return value, which this method used to discard) as a ChangeSet
// read-back key -- or a fallback when there is none, for CreateNode's
// reason.
func (t *observingTransaction) CreateRelationshipByIDs(startNodeID, endNodeID graph.ID, kind graph.Kind, properties *graph.Properties) (*graph.Relationship, error) {
	ensureBumped(t.ctx, t.eng, t.current())
	rel, err := t.Transaction.CreateRelationshipByIDs(startNodeID, endNodeID, kind, properties)
	if err != nil || rel == nil {
		t.current().Changes().RecordFallback(fmt.Sprintf("CreateRelationshipByIDs: no id for a row it may have created: %v", err))
		return rel, err
	}
	t.current().Changes().RecordEdgeID(rel.ID)
	return rel, nil
}

// UpdateRelationship records relationship's own database id as a ChangeSet
// read-back key -- unconditionally, before delegating: relationship.ID is
// already known from the argument itself (unlike CreateRelationshipByIDs'
// captured return), so there is no reason to wait on the delegate's outcome
// the way a captured-return call must. A write-through applier needs this
// edge id key every time this call runs, even though it only ever changes
// properties (a graph.Relationship's Kind is fixed at creation).
func (t *observingTransaction) UpdateRelationship(relationship *graph.Relationship) error {
	ensureBumped(t.ctx, t.eng, t.current())
	if relationship != nil {
		t.current().Changes().RecordEdgeID(relationship.ID)
	}
	return t.Transaction.UpdateRelationship(relationship)
}

// Nodes returns an observingNodeQuery wrapping the inner transaction's own
// NodeQuery, so a subsequent Delete()/Update() on it can still reach scope
// -- and, now, still reach eng/ctx so ITS OWN Delete()/Update() can bump
// the watermark eagerly too (a transaction whose only mutating call is a
// NodeQuery delete/update must still have its counter bumped -- see
// observingNodeQuery.Delete/Update's own ensureBumped calls). The returned
// query is never engine-serving-capable today (it wraps the raw NodeQuery
// straight from the driver's transaction, not a recordingNodeQuery) -- see
// the type doc's composition-point note; a future change that gives it one
// must decline whenever wrote() is true.
func (t *observingTransaction) Nodes() graph.NodeQuery {
	return &observingNodeQuery{NodeQuery: t.Transaction.Nodes(), shared: t.slotRef(), eng: t.eng, ctx: t.ctx}
}

// Relationships returns an observingRelationshipQuery wrapping the inner
// transaction's own RelationshipQuery, so a subsequent Delete() or Update()
// on it can still reach scope (and eng/ctx, for the same reason Nodes'
// doc immediately above gives). See that doc for the identical
// composition-point note.
func (t *observingTransaction) Relationships() graph.RelationshipQuery {
	return &observingRelationshipQuery{RelationshipQuery: t.Transaction.Relationships(), shared: t.slotRef(), eng: t.eng, ctx: t.ctx}
}

// Query sniffs query for a Cypher updating clause (cypherMutates) and, if
// found, records a ChangeSet fallback: raw Cypher text can do anything a
// CREATE/SET/REMOVE/DELETE/MERGE clause allows, and nothing short of a full
// recognizer (out of scope here) could say what it actually touched, so
// the only sound answer for the applier is the same one a nil write scope
// gives. query always runs against the inner transaction regardless of what
// cypherMutates reports; the sniff only ever adds a scope mark, never blocks
// or rewrites the call itself.
//
// This method never attempts to serve query from the engine, whether or not
// wrote() is true: t.Transaction is always the driver's raw
// graph.Transaction (Driver.WriteTransaction, driver.go), never a
// wrappedTransaction (transaction.go), so there is no engine.TryCypher call
// on this path to guard -- see the type doc's composition-point note. A
// future change that adds one here (e.g. giving a write transaction's
// not-yet-written reads the same chance ReadTransaction's
// wrappedTransaction.Query already gets) must skip it whenever wrote()
// reports true.
func (t *observingTransaction) Query(query string, parameters map[string]any) graph.Result {
	if cypherMutates(query) {
		t.current().Changes().RecordFallback("Query: mutating Cypher escapes changelog tracking")
		ensureBumped(t.ctx, t.eng, t.current())
	}
	return t.Transaction.Query(query, parameters)
}

// Raw always records a ChangeSet fallback: unlike Query, whose text is at
// least Cypher that cypherMutates can attempt to classify, Raw's query is
// driver-specific (SQL, for the PostgreSQL backend this driver wraps) and
// this package has no way to parse it at all.
func (t *observingTransaction) Raw(query string, parameters map[string]any) graph.Result {
	t.current().Changes().RecordFallback("Raw: driver-specific query escapes changelog tracking")
	ensureBumped(t.ctx, t.eng, t.current())
	return t.Transaction.Raw(query, parameters)
}

// WithGraph records a ChangeSet fallback -- a transaction retargeted at a
// non-default graph is outside anything this package's changelog tracking
// reasons about, mirroring wrappedTransaction.WithGraph's own "declined"
// treatment on the read side -- and returns a fresh observingTransaction
// wrapping the inner WithGraph's result, sharing the *same* scope (so writes
// against the retargeted graph still land in the one WriteScope this
// WriteTransaction call will eventually report) and the same eng (so Commit
// still works correctly on the retargeted wrapper).
func (t *observingTransaction) WithGraph(graphSchema graph.Graph) graph.Transaction {
	t.current().Changes().RecordFallback("WithGraph: graph retarget escapes changelog tracking")
	return &observingTransaction{Transaction: t.Transaction.WithGraph(graphSchema), shared: t.slotRef(), eng: t.eng, ctx: t.ctx}
}

// Commit delegates to the inner transaction's own Commit FIRST, then applies
// the accumulated scope to the engine (eng.Apply), then resets scope to a
// fresh, empty WriteScope. Under the pinned dawgs pg driver, a delegate that
// calls tx.Commit() mid-transaction will cause the outer WriteTransaction's
// final Commit to return ErrTxClosed; writes persist, and this override
// ensures the replica is brought up to date at the commit point. This
// override is therefore defensive today: it guards against the
// mid-transaction commit scenario, matching observingBatch.Commit's pattern,
// though that scenario's actual feasibility under the pg driver remains
// unverified (Driver.WriteTransaction still calls Apply once more after the
// delegate returns, reading this transaction's *current* scope value at that
// point -- which by then may be a different *WriteScope than the one this
// method reset it to here, exactly as intended).
//
// The inner Commit runs BEFORE Apply, and this order is load-bearing, not
// cosmetic: Apply's read-back queries PostgreSQL on the pool, a separate
// connection from this transaction, so a read-back run before this
// transaction's own commit would not see this transaction's own
// still-uncommitted writes at all (read-back is not looking through this
// transaction's own eyes) -- Apply would then read the PRE-write state and
// publish nothing, or the wrong thing, over the current View, and reset
// scope having never actually replayed the write it just discarded. Calling
// Commit first is what makes the write visible to Apply's read-back at all.
//
// Apply itself runs unconditionally, even when the inner Commit returns an
// error. (observingBatch.Commit makes the opposite choice for a batch, whose
// failed buffers stay queued for a later flush -- see its doc.) Read-back
// reads PostgreSQL's own current committed state per key, so applying after
// a failed commit is safe once PostgreSQL has finished with it, which Apply
// waits for unless the error is PostgreSQL's own answer (noteWriteOutcome):
// a key whose write never landed (the whole transaction rolled back) simply
// reads back as it already was, and a key whose write landed via some other
// path this call cannot see is reconciled exactly as if this call had never
// run. A recognized
// kind-scoped delete is a read-back too: its criteria only choose which of
// the View's rows to re-read by id (the engine's viewCandidates). A failed
// Commit still records a fallback first (the in-body comment below), making
// that Apply a rebuild rather than a replay.
//
// A PANIC from the inner Commit is settled the same way (settleCommitPanic,
// deferred below) and is never recovered, so it reaches the caller unchanged.
// pgx's Commit panicking would be a bug rather than an ordinary failure, but
// it is a bug that can land after PostgreSQL made the commit durable, and
// nothing here could tell. Without the settle, that panic unwound through the
// delegate, so Driver.WriteTransaction's own panic settle read it as "the
// delegate panicked" -- a rollback -- and resolved this scope as abandoned:
// the applied watermark would advance past a committed write the replica
// never saw, and a snapshot file could be stamped as matching PostgreSQL.
func (t *observingTransaction) Commit() error {
	returned := false
	defer func() {
		if !returned {
			t.settleCommitPanic()
		}
	}()

	err := t.Transaction.Commit()
	returned = true
	if err != nil {
		// A Commit that returned an error has an AMBIGUOUS outcome: the
		// error can come from PostgreSQL's own COMMIT, whose effect may or
		// may not be durable. Read-back-keyed changes reconcile either way
		// (the doc above), and so does a recognized kind-scoped delete, whose
		// candidates are re-read by id. The fallback dates from when such a
		// delete was replayed as an instruction ("tombstone every edge of
		// these kinds"), which a rolled-back commit would have turned into
		// tombstones for edges PostgreSQL still holds. It is kept as the
		// conservative answer: the rebuild is correct for every change shape
		// under either commit outcome, at the cost of one background rebuild
		// on an error path that is already exceptional.
		t.current().Changes().RecordFallback(fmt.Sprintf("Commit: outcome ambiguous: %v", err))
		_ = noteWriteOutcome(t.current(), err)
	}
	t.eng.Apply(applyContext(t.ctx), t.current())
	*t.slotRef() = engine.NewWriteScope()
	return err
}

// settleCommitPanic settles the scope of a delegate-issued mid-transaction
// Commit that a panic from the inner Commit is unwinding through: the same
// two steps Commit's own failed-commit branch takes, for the same reason --
// the outcome is unknown, so the scope is applied carrying a fallback (making
// that Apply a rebuild) and replaced by a fresh one. See Commit's own doc for
// why a panic cannot be read as a rollback.
//
// Replacing the scope is what keeps the settle single: the panic goes on to
// unwind through Driver.WriteTransaction's own deferred settle, which reads
// observer.scope -- by then the fresh, unbumped, empty one, which
// resolveAbandonedWrite has nothing to resolve in. The reverse pairing is
// unreachable: nothing after the inner Commit here can panic, since
// engine.Apply recovers its own panics (Engine.fallBackOnApplyPanic).
func (t *observingTransaction) settleCommitPanic() {
	t.current().Changes().RecordFallback("Commit: panicked, outcome unknown")
	t.current().NoteOutcomeUnknown()
	t.eng.Apply(applyContext(t.ctx), t.current())
	*t.slotRef() = engine.NewWriteScope()
}

// applyContext returns ctx, or context.Background() when ctx is nil -- the
// case for an observingTransaction/observingBatch constructed directly by a
// unit test rather than by Driver.WriteTransaction/BatchOperation. An apply
// with no caller context of its own is still worth performing; it simply has
// no deadline to inherit.
func applyContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// observingNodeQuery wraps a live graph.NodeQuery so that Delete() and
// Update() -- and a Query() or Fetch() whose final criteria carry an
// updating clause -- can mark scope before delegating. graph.NodeQuery is
// embedded, so every method this file does not override (Count, First,
// FetchIDs, FetchKinds) is promoted straight through to the inner query
// unchanged.
//
// The zero value is not useful; construct one via observingTransaction's own
// Nodes() or observingBatch's own Nodes().
type observingNodeQuery struct {
	graph.NodeQuery

	scope *engine.WriteScope

	// shared, when set, points at the scope field of the observer this
	// wrapper was handed out by, and is used in place of scope -- see
	// scopeSlot.
	shared **engine.WriteScope

	// eng and ctx are Nodes()'s own eng/ctx, carried here purely so
	// Delete()/Update() can bump the watermark eagerly (ensureBumped)
	// before delegating -- the same fields, and the same nil tolerance, as
	// observingTransaction/observingBatch's own eng/ctx.
	eng *engine.Engine
	ctx context.Context

	// criteria accumulates every Filter/Filterf argument, in call order,
	// mirroring observingRelationshipQuery's own field -- see its doc.
	// Delete and Update only attempt to recognize an InIDs-shaped target
	// list when exactly one criteria was recorded; see
	// nodeIDsFromCriteria's doc.
	criteria []graph.Criteria

	// autocommit is set for a query of a batch, whose statements commit by
	// themselves. dawgs' query builder reads such a statement's error before
	// the statement has ended, so Delete, Update and an updating Query return
	// nil even when PostgreSQL refused it or the connection was lost: what
	// they return never proves the outcome (noteOutcome). In a transaction
	// the COMMIT that follows shows it.
	autocommit bool
}

// slotRef and current resolve this wrapper's scope -- see scopeSlot.
func (q *observingNodeQuery) slotRef() **engine.WriteScope { return scopeSlot(&q.scope, q.shared) }
func (q *observingNodeQuery) current() *engine.WriteScope  { return *q.slotRef() }

// noteOutcome marks the scope's outcome as unknown after a write of a batch's
// query, whatever err is, and returns err -- see autocommit.
func (q *observingNodeQuery) noteOutcome(err error) error {
	if q.autocommit {
		q.current().NoteOutcomeUnknown()
	}
	return err
}

// Filter records a copy of criteria taken now (snapshotCriteria) and
// delegates it to the inner query, returning this same wrapper so the fluent
// chain keeps flowing through observingNodeQuery -- without this, a
// subsequent .Delete()/.Update() on the chain's result would reach the inner
// query directly, skipping this wrapper's scope marking entirely. dawgs
// copies the criteria at this same call, so what the caller changes in it
// afterwards reaches neither PostgreSQL nor the record.
func (q *observingNodeQuery) Filter(criteria graph.Criteria) graph.NodeQuery {
	criteria = snapshotCriteria(criteria)
	q.criteria = append(q.criteria, criteria)
	q.NodeQuery = q.NodeQuery.Filter(criteria)
	return q
}

// Filterf calls criteriaDelegate once, as dawgs' own Filterf does, records a
// copy of the result, and hands the inner query's Filterf a provider of that
// copy, so what is recorded is what PostgreSQL runs even if a second call
// would have returned something else (mirroring recordingNodeQuery.Filterf).
func (q *observingNodeQuery) Filterf(criteriaDelegate graph.CriteriaProvider) graph.NodeQuery {
	criteria := snapshotCriteria(criteriaDelegate())
	q.criteria = append(q.criteria, criteria)
	q.NodeQuery = q.NodeQuery.Filterf(func() graph.Criteria { return criteria })
	return q
}

// OrderBy delegates to the inner query and re-wraps the result so the fluent
// chain keeps flowing through observingNodeQuery -- see Filter's doc for why
// that matters. Without this override, the embedded graph.NodeQuery's own
// OrderBy would be promoted straight through and return whatever the inner
// query's OrderBy returns (itself, unwrapped, for the pg driver's own
// NodeQuery), silently detaching the chain from this wrapper: a subsequent
// .Delete() would then land on the inner query directly and scope would
// never learn about it. Unlike recordingRelationshipQuery's identical-shaped
// override on the read side, this does not taint anything -- an observer's
// only job is to keep the chain observed, not to decide whether a later
// call is safe to serve from the engine.
func (q *observingNodeQuery) OrderBy(criteria ...graph.Criteria) graph.NodeQuery {
	q.NodeQuery = q.NodeQuery.OrderBy(criteria...)
	return q
}

// Offset is OrderBy's Offset equivalent; see its doc for why re-wrapping
// (rather than promoting) matters here.
func (q *observingNodeQuery) Offset(skip int) graph.NodeQuery {
	q.NodeQuery = q.NodeQuery.Offset(skip)
	return q
}

// Limit is OrderBy's Limit equivalent; see its doc for why re-wrapping
// (rather than promoting) matters here.
func (q *observingNodeQuery) Limit(limit int) graph.NodeQuery {
	q.NodeQuery = q.NodeQuery.Limit(limit)
	return q
}

// Delete records either a recognized InIDs target list or a fallback
// before delegating: this query's criteria could match nodes of any kind
// the caller didn't explicitly name, and deleting a node cascades to every
// edge incident to it, so a criteria shape nodeIDsFromCriteria does not
// recognize gives the applier no sound way to replay this delete narrowly
// -- RecordFallback is the honest answer (a kind-only node delete goes
// through Driver.DeleteNodesByKinds instead of this query -- see driver.go
// -- so this method's own recognizer only ever needs to look for InIDs, not
// a kind matcher).
func (q *observingNodeQuery) Delete() error {
	ensureBumped(q.ctx, q.eng, q.current())
	if ids, ok := nodeIDsFromCriteria(q.criteria); ok {
		for _, id := range ids {
			q.current().Changes().RecordNodeID(id)
		}
	} else {
		q.current().Changes().RecordFallback("NodeQuery.Delete: unrecognized criteria")
	}
	return q.noteOutcome(q.NodeQuery.Delete())
}

// Update records either a recognized InIDs target list or a fallback
// before delegating, mirroring Delete's own reasoning immediately above.
func (q *observingNodeQuery) Update(properties *graph.Properties) error {
	ensureBumped(q.ctx, q.eng, q.current())
	if ids, ok := nodeIDsFromCriteria(q.criteria); ok {
		for _, id := range ids {
			q.current().Changes().RecordNodeID(id)
		}
	} else {
		q.current().Changes().RecordFallback("NodeQuery.Update: unrecognized criteria")
	}
	return q.noteOutcome(q.NodeQuery.Update(properties))
}

// Query delegates, first bumping the watermark and recording a fallback
// when finalCriteria carry an updating clause (recordUpdatingFinalCriteria):
// the pg driver runs that clause as part of this very query -- its own
// Delete and Update are built exactly this way -- and nothing here can tell
// which rows it touches.
func (q *observingNodeQuery) Query(delegate func(results graph.Result) error, finalCriteria ...graph.Criteria) error {
	if recordUpdatingFinalCriteria(q.ctx, q.eng, q.current(), "NodeQuery.Query", finalCriteria) {
		return q.noteOutcome(q.NodeQuery.Query(delegate, finalCriteria...))
	}
	return q.NodeQuery.Query(delegate, finalCriteria...)
}

// Fetch is Query's cursor-shaped twin: the pg driver appends finalCriteria
// to its own RETURN, so an updating clause among them writes just the same.
func (q *observingNodeQuery) Fetch(delegate func(cursor graph.Cursor[*graph.Node]) error, finalCriteria ...graph.Criteria) error {
	if recordUpdatingFinalCriteria(q.ctx, q.eng, q.current(), "NodeQuery.Fetch", finalCriteria) {
		return q.noteOutcome(q.NodeQuery.Fetch(delegate, finalCriteria...))
	}
	return q.NodeQuery.Fetch(delegate, finalCriteria...)
}

// observingRelationshipQuery wraps a live graph.RelationshipQuery, recording
// every criteria the caller filters by (mirroring relationship_query.go's
// read-side recordingRelationshipQuery) so a subsequent Delete() or Update()
// has a chance to recognize a scoped target and mark (and record) only what
// it actually affects, instead of the fully conservative fallback -- and so a
// Query() whose final criteria carry an updating clause is recorded too.
// graph.RelationshipQuery is embedded, so every method this file does not
// override (Count, First, Fetch, FetchDirection, FetchIDs, FetchTriples,
// FetchKinds, FetchAllShortestPaths) is promoted straight through unchanged;
// none of them takes caller criteria that could carry an updating clause.
//
// The zero value is not useful; construct one via observingTransaction's own
// Relationships() or observingBatch's own Relationships().
type observingRelationshipQuery struct {
	graph.RelationshipQuery

	scope *engine.WriteScope

	// shared, when set, points at the scope field of the observer this
	// wrapper was handed out by, and is used in place of scope -- see
	// scopeSlot.
	shared **engine.WriteScope

	// eng and ctx are Relationships()'s own eng/ctx, carried here purely so
	// Delete()/Update() can bump the watermark eagerly (ensureBumped)
	// before delegating -- the same fields, and the same nil tolerance, as
	// observingTransaction/observingBatch's own eng/ctx.
	eng *engine.Engine
	ctx context.Context

	// criteria accumulates every Filter/Filterf argument, in call order.
	// Delete only attempts to recognize a kind-scoped shape when exactly one
	// criteria was recorded -- the shape edgeKindsFromCriteria (and its
	// eventual replacement, recognize.FromRelCriteria) recognizes is
	// always a single conjunction or bare KindMatcher built in one Filter
	// call, never several composed together.
	criteria []graph.Criteria

	// autocommit is observingNodeQuery's -- see its doc.
	autocommit bool
}

// slotRef and current resolve this wrapper's scope -- see scopeSlot.
func (r *observingRelationshipQuery) slotRef() **engine.WriteScope {
	return scopeSlot(&r.scope, r.shared)
}
func (r *observingRelationshipQuery) current() *engine.WriteScope { return *r.slotRef() }

// noteOutcome is observingNodeQuery.noteOutcome's relationship half.
func (r *observingRelationshipQuery) noteOutcome(err error) error {
	if r.autocommit {
		r.current().NoteOutcomeUnknown()
	}
	return err
}

// Filter records a copy of criteria and delegates it to the inner query,
// returning this same wrapper so the fluent chain keeps flowing through
// observingRelationshipQuery (see observingNodeQuery.Filter's doc for why
// both matter).
func (r *observingRelationshipQuery) Filter(criteria graph.Criteria) graph.RelationshipQuery {
	criteria = snapshotCriteria(criteria)
	r.criteria = append(r.criteria, criteria)
	r.RelationshipQuery = r.RelationshipQuery.Filter(criteria)
	return r
}

// Filterf calls criteriaDelegate once, records a copy of the result and
// hands the inner query's Filterf a provider of that copy; see
// observingNodeQuery.Filterf's doc.
func (r *observingRelationshipQuery) Filterf(criteriaDelegate graph.CriteriaProvider) graph.RelationshipQuery {
	criteria := snapshotCriteria(criteriaDelegate())
	r.criteria = append(r.criteria, criteria)
	r.RelationshipQuery = r.RelationshipQuery.Filterf(func() graph.Criteria { return criteria })
	return r
}

// OrderBy delegates to the inner query and re-wraps the result so the
// fluent chain keeps flowing through observingRelationshipQuery -- mirroring
// observingNodeQuery.OrderBy's identical reasoning (see its doc): without
// this override, the promoted embedded method would return the inner pg
// query unwrapped, and a chain ending in .Delete() after .OrderBy(...) would
// silently skip this wrapper's scope marking. This does not taint the
// query the way recordingRelationshipQuery.OrderBy does on the read side --
// an observer only needs to stay attached to the chain, not to decide
// whether a later call can be served from the engine.
func (r *observingRelationshipQuery) OrderBy(criteria ...graph.Criteria) graph.RelationshipQuery {
	r.RelationshipQuery = r.RelationshipQuery.OrderBy(criteria...)
	return r
}

// Offset is OrderBy's Offset equivalent; see its doc for why re-wrapping
// (rather than promoting) matters here.
func (r *observingRelationshipQuery) Offset(skip int) graph.RelationshipQuery {
	r.RelationshipQuery = r.RelationshipQuery.Offset(skip)
	return r
}

// Limit is OrderBy's Limit equivalent; see its doc for why re-wrapping
// (rather than promoting) matters here.
func (r *observingRelationshipQuery) Limit(limit int) graph.RelationshipQuery {
	r.RelationshipQuery = r.RelationshipQuery.Limit(limit)
	return r
}

// Delete marks scope via relationshipDeleteScope (see its doc for exactly
// which shapes are recognized, and why any conjunct beyond bare relationship
// KindMatchers falls back rather than being ignored). The recognized
// branch's ChangeSet entry is RecordDeleteRelationshipsByKinds(kinds), not
// an enumerated edge id list: relationshipDeleteScope's own recognized shape
// is a kind matcher, not an InIDs target list, so "delete every relationship
// of these kinds" is the operation this delete actually performs. The
// applier turns it into a keyed read-back -- it re-reads, by id, every View
// edge of those kinds (the engine's viewCandidates) and tombstones only the
// ones PostgreSQL no longer holds -- where an id list captured before the
// delete ran could miss an edge another writer created meanwhile. A
// recognized shape whose kind set is empty deleted nothing in PostgreSQL,
// so it records nothing. The unrecognized branch falls back, same as every
// other unrecognized criteria in this file.
//
// Unlike every other observer in this file, the recognized entry is recorded
// only AFTER the delete has actually succeeded, and a failed delete (a
// statement timeout, a deadlock, a reset connection) records a fallback
// instead. That ordering dates from when the entry was an instruction the
// applier carried out against the replica, which a delete that then failed
// would have turned into tombstones for edges PostgreSQL still holds. With
// keyed read-back such a replay would only restage those edges, so the
// order is now merely conservative; the fallback remains the honest
// description of what the replica knows after a failed delete: nothing.
func (r *observingRelationshipQuery) Delete() error {
	ensureBumped(r.ctx, r.eng, r.current())
	kinds, touchAll := relationshipDeleteScope(r.criteria)
	if touchAll {
		r.current().Changes().RecordFallback("RelationshipQuery.Delete: unrecognized criteria")
		return r.noteOutcome(r.RelationshipQuery.Delete())
	}
	if err := r.noteOutcome(r.RelationshipQuery.Delete()); err != nil {
		r.current().Changes().RecordFallback("RelationshipQuery.Delete: delete failed")
		return err
	}
	if len(kinds) > 0 {
		r.current().Changes().RecordDeleteRelationshipsByKinds(kinds)
	}
	return nil
}

// Update records either a recognized InIDs target list or a fallback
// before delegating -- the RelationshipQuery half of
// observingNodeQuery.Update's identical reasoning.
func (r *observingRelationshipQuery) Update(properties *graph.Properties) error {
	ensureBumped(r.ctx, r.eng, r.current())
	if ids, ok := edgeIDsFromCriteria(r.criteria); ok {
		for _, id := range ids {
			r.current().Changes().RecordEdgeID(id)
		}
	} else {
		r.current().Changes().RecordFallback("RelationshipQuery.Update: unrecognized criteria")
	}
	return r.noteOutcome(r.RelationshipQuery.Update(properties))
}

// Query is observingNodeQuery.Query's relationship half -- see its doc.
func (r *observingRelationshipQuery) Query(delegate func(results graph.Result) error, finalCriteria ...graph.Criteria) error {
	if recordUpdatingFinalCriteria(r.ctx, r.eng, r.current(), "RelationshipQuery.Query", finalCriteria) {
		return r.noteOutcome(r.RelationshipQuery.Query(delegate, finalCriteria...))
	}
	return r.RelationshipQuery.Query(delegate, finalCriteria...)
}

// relationshipDeleteScope decides what an observingRelationshipQuery.
// Delete() call's ChangeSet entry should be, given every criteria its
// caller filtered by: the RecordDeleteRelationshipsByKinds entry it feeds
// chooses which View edges the applier re-reads by id (the engine's
// viewCandidates), tombstoning only those PostgreSQL no longer holds. A
// reported kind set that is too WIDE therefore costs only extra re-reads
// (an edge PostgreSQL kept comes back present), while one that is too
// NARROW would leave a deleted edge in the replica; the recognizer below
// still reports the exact set PostgreSQL deletes.
//
// When exactly one criteria was recorded and edgeKindsFromCriteria
// recognizes it, kinds is that result and touchAll is false:
// edgeKindsFromCriteria's own recognized shape (see its doc) is exactly
// "one or more bare relationship KindMatchers, ANDed together with nothing
// else that could narrow the match further", and its result is exactly the
// kinds whose edges PostgreSQL deletes -- so the operation the query
// performs really is "delete every edge of these kinds", which is what the
// applier's read-back needs to cover it. An empty result is exact too: that
// delete matched no edge at all (Delete records nothing for it). Every
// other case -- zero or more than one criteria, an unrecognized shape, or a
// Conjunction carrying any conjunct that is not itself a bare relationship
// KindMatcher -- reports touchAll instead, so the applier falls back to a
// full rebuild rather than guessing.
func relationshipDeleteScope(criteria []graph.Criteria) (kinds graph.Kinds, touchAll bool) {
	if len(criteria) == 1 {
		if ks, ok := edgeKindsFromCriteria(criteria[0]); ok {
			return ks, false
		}
	}
	return nil, true
}

// edgeKindsFromCriteria is a minimal stand-in for a not-yet-written
// recognize.FromRelCriteria: it recognizes just enough of a
// relationship-delete's criteria to scope the delete soundly for
// relationshipDeleteScope's RecordDeleteRelationshipsByKinds ChangeSet
// entry (see its doc), without depending on a recognizer package that
// doesn't exist yet. The reported kinds describe exactly what the delete
// removes. (The applier re-reads every View edge of those kinds, so a
// superset would only cost re-reads; the exact set keeps that cost down.)
//
// Recognized shapes are a bare *cypher.KindMatcher over the relationship
// variable "r" (what dawgs' query.Kind(query.Relationship(), k)/
// query.KindIn(query.Relationship(), ks...) builds), or a
// *cypher.Conjunction all of whose expressions are such KindMatchers --
// nothing else may appear alongside them. The reported kinds are those
// PostgreSQL actually deletes: dawgs translates an edge KindMatcher as
// `kind_id = any(<ids>)` (IsExclusive plays no part for an edge, which has
// exactly one kind), so one matcher selects the edges whose kind is in its
// list -- none at all for an empty list -- and ANDed matchers select only
// the kinds present in EVERY list: the intersection, empty whenever two
// lists are disjoint or one is empty. An empty result means the delete
// matched nothing. (Reporting the union instead made the applier, which then
// carried the criteria out as an instruction, tombstone every edge of every
// listed kind while PostgreSQL kept them.)
//
// This is deliberately NOT the "ignore what you don't recognize, fall back
// to RecordFallback" pattern this file's other recognizers use. A
// Conjunction additionally narrowed by, say, a property filter or an
// endpoint id removes only a SUBSET of the named kinds' edges, so the kinds
// this function would otherwise report describe a SUPERSET of what the
// query actually deletes. Since the applier re-reads its candidates, such a
// superset would no longer tombstone edges PostgreSQL kept; the shape still
// fails the WHOLE Conjunction closed (ok=false), falling back to a rebuild,
// which is conservative: any conjunct that is not itself a bare
// relationship KindMatcher -- whatever kind of expression it is, or a
// KindMatcher over the wrong variable -- is never silently dropped.
//
// Anything else -- a nil criteria, one that isn't a Conjunction or bare
// KindMatcher, a KindMatcher over any variable but "r", an empty
// Conjunction, or a Conjunction containing so much as one conjunct that
// fails the check above -- reports ok=false.
func edgeKindsFromCriteria(criteria graph.Criteria) (graph.Kinds, bool) {
	switch typed := criteria.(type) {
	case *cypher.KindMatcher:
		return relationshipKindMatcherKinds(typed)

	case *cypher.Conjunction:
		if typed == nil || len(typed.Expressions) == 0 {
			return nil, false
		}

		var kinds graph.Kinds
		for i, expr := range typed.Expressions {
			km, isKindMatcher := expr.(*cypher.KindMatcher)
			if !isKindMatcher {
				// A non-KindMatcher sibling narrows the match beyond the
				// kinds alone -- see the doc above for why that makes a
				// kinds-only report unsound.
				return nil, false
			}
			ks, matched := relationshipKindMatcherKinds(km)
			if !matched {
				// A KindMatcher over some other variable (or reference) is
				// exactly as narrowing as any other conjunct type here --
				// fail the whole Conjunction closed rather than dropping
				// just this one.
				return nil, false
			}
			if i == 0 {
				kinds = ks
			} else {
				kinds = intersectKinds(kinds, ks)
			}
		}
		return kinds, true

	default:
		return nil, false
	}
}

// intersectKinds returns the kinds of a whose names also appear in b, in a's
// order: the kinds an edge can carry and still satisfy two ANDed edge
// KindMatchers (edgeKindsFromCriteria's doc).
func intersectKinds(a, b graph.Kinds) graph.Kinds {
	names := make(map[string]struct{}, len(b))
	for _, kind := range b {
		if kind != nil {
			names[kind.String()] = struct{}{}
		}
	}

	var shared graph.Kinds
	for _, kind := range a {
		if kind == nil {
			continue
		}
		if _, ok := names[kind.String()]; ok {
			shared = append(shared, kind)
		}
	}
	return shared
}

// relationshipKindMatcherKinds reports whether km is a KindMatcher over the
// bare relationship variable "r" -- the symbol dawgs/query's
// query.Relationship() constructor attaches (see internal/engine/recognize/
// recognize.go's edgeSymbol constant and matchRelationshipKinds, whose
// AST-matching this is a deliberate copy of, kept local rather than
// exported/imported so this file's dependency on the recognize package's
// surface stays at zero until a real FromRelCriteria exists to call
// instead). A KindMatcher over any other reference (notably the node
// variable "n"), or a nil km, fails.
func relationshipKindMatcherKinds(km *cypher.KindMatcher) (graph.Kinds, bool) {
	if km == nil {
		return nil, false
	}

	variable, isVariable := km.Reference.(*cypher.Variable)
	if !isVariable || variable == nil || variable.Symbol != "r" {
		return nil, false
	}

	return km.Kinds, true
}

// nodeIDsFromCriteria recognizes criteria as exactly one recorded
// criteria, shaped like query.InIDs(query.NodeID(), ids...) -- see
// singleInIDsCriteria's doc for the exact AST shape recognized. Used by
// observingNodeQuery.Delete and Update to record a precise ChangeSet entry
// instead of a bare fallback whenever the caller named specific node ids
// this way (the shape a target-by-id delete or update is expected to use;
// see observingNodeQuery.Delete's own doc for why a kind-scoped node
// delete never reaches this recognizer at all).
func nodeIDsFromCriteria(criteria []graph.Criteria) ([]graph.ID, bool) {
	if len(criteria) != 1 {
		return nil, false
	}
	return singleInIDsCriteria(criteria[0], nodeIDSymbol)
}

// edgeIDsFromCriteria is nodeIDsFromCriteria's relationship equivalent,
// recognizing query.InIDs(query.RelationshipID(), ids...). Used by
// observingRelationshipQuery.Update; observingRelationshipQuery.Delete
// uses relationshipDeleteScope/edgeKindsFromCriteria instead, recognizing a
// kind matcher rather than an id list (see that method's own doc for why).
func edgeIDsFromCriteria(criteria []graph.Criteria) ([]graph.ID, bool) {
	if len(criteria) != 1 {
		return nil, false
	}
	return singleInIDsCriteria(criteria[0], edgeIDSymbol)
}

// singleInIDsCriteria recognizes criteria as exactly the AST shape
// query.InIDs(query.NodeID()/query.RelationshipID(), ids...) builds
// (dawgs' query/model.go and query/identifiers.go): a *cypher.Comparison
// with exactly one partial, operator IN, whose left side is a
// single-argument id() *cypher.FunctionInvocation over a bare *cypher.
// Variable named wantSymbol, and whose right side is a *cypher.Parameter
// wrapping a []graph.ID (query.Parameter's own shape for the ids query.
// InIDs was called with -- see query/model.go's InIDs/Parameter). ok is
// false for any other shape, including a nil criteria, a criteria built by
// hand as raw Cypher text (a bare *cypher.ListLiteral right-hand side, the
// shape parsed Cypher text produces, is deliberately NOT recognized here),
// or an id() call over anything but a bare Variable (e.g. query.StartID()/
// query.EndID(), which wrap a differently-symbolled Variable and are never
// what NodeQuery/RelationshipQuery.Update/Delete criteria in this codebase
// use).
//
// A recognized criteria naming zero ids (an empty, non-nil []graph.ID from
// query.InIDs(query.NodeID()/query.RelationshipID())) still reports ok=true,
// with an empty ids result -- this is deliberate, not an edge case the
// recognizer merely tolerates: nodeIDsFromCriteria/edgeIDsFromCriteria's own
// callers then record nothing beyond this recognized-but-empty target list,
// which is the correct changelog entry for that write, not a fallback --
// an `id IN []` filter matches zero rows, so an empty ChangeSet is the
// truth about what it did.
//
// This is deliberately narrower than dawgs' own more general id-list
// recognition (internal/engine/recognize's unexported, read-path-only
// idListFrom/matchIDIn): mirroring edgeKindsFromCriteria's own doc, this
// file has a long-standing zero-dependency-on-recognize convention, and the
// one shape this package's write path actually needs to recognize --
// ids built by query.InIDs itself, never a hand-rolled Cypher list literal
// -- is exactly this one.
func singleInIDsCriteria(criteria graph.Criteria, wantSymbol string) ([]graph.ID, bool) {
	cmp, isComparison := criteria.(*cypher.Comparison)
	if !isComparison || cmp == nil || len(cmp.Partials) != 1 {
		return nil, false
	}

	partial := cmp.Partials[0]
	if partial == nil || partial.Operator != cypher.OperatorIn {
		return nil, false
	}

	fn, isFunctionInvocation := cmp.Left.(*cypher.FunctionInvocation)
	if !isFunctionInvocation || fn == nil || fn.Name != "id" || len(fn.Arguments) != 1 {
		return nil, false
	}

	variable, isVariable := fn.Arguments[0].(*cypher.Variable)
	if !isVariable || variable == nil || variable.Symbol != wantSymbol {
		return nil, false
	}

	param, isParameter := partial.Right.(*cypher.Parameter)
	if !isParameter || param == nil {
		return nil, false
	}

	ids, isIDSlice := param.Value.([]graph.ID)
	return ids, isIDSlice
}

// observingBatch wraps a live graph.Batch so that Driver.BatchOperation
// (driver.go) can learn the ChangeSet a batch's writes need to be replayed
// into the in-memory engine, the same way observingTransaction does for
// WriteTransaction. graph.Batch has no method this file leaves promoted
// unmodified -- every one of its methods either changes graph data (and so
// needs a ChangeSet entry) or is Commit, which this file overrides for its
// own reason (see Commit's doc) -- so, unlike the other wrappers in this
// file, embedding graph.Batch here exists only to satisfy the interface's
// method set at compile time, not to promote anything.
//
// The zero value is not useful; construct one with a non-nil scope and eng.
// eng is only ever used by Commit, to flush scope immediately rather than
// waiting for the enclosing Driver.BatchOperation call to finish (see
// Commit's doc) -- never to decide whether a read can be served from the
// engine; see observingTransaction's identical doc (write_observer.go above)
// for why, which applies to this type unchanged.
type observingBatch struct {
	graph.Batch

	scope *engine.WriteScope

	// shared, when set, points at the scope field of the observer this
	// wrapper was handed out by, and is used in place of scope -- see
	// scopeSlot.
	shared **engine.WriteScope
	eng    *engine.Engine

	// ctx is Driver.BatchOperation's own context, carried for the same
	// reason (and with the same nil tolerance) as observingTransaction.ctx.
	ctx context.Context
}

// slotRef and current resolve this wrapper's scope -- see scopeSlot.
func (b *observingBatch) slotRef() **engine.WriteScope { return scopeSlot(&b.scope, b.shared) }
func (b *observingBatch) current() *engine.WriteScope  { return *b.slotRef() }

// wrote reports whether this batch has recorded any write onto scope since
// it began (Driver.BatchOperation, driver.go) or since the last Commit
// flush reset it (Commit's own doc) -- equivalently, whether scope is
// non-empty. See observingTransaction.wrote's doc for the full reasoning:
// identical here, substituting "batch" for "transaction" throughout.
func (b *observingBatch) wrote() bool {
	return !b.current().Empty()
}

// CreateNode records a ChangeSet read-back key for the write via
// recordBatchCreateNodeIdentity -- see that function's own doc for exactly
// which of node.ID or an "objectid" property it prefers, and why a create
// that offers neither records a fallback instead of an enumerable key --
// then delegates.
//
// The key is recorded before delegating, whatever the delegate then
// reports: the pinned dawgs v0.8.0 batch appends node to its create buffer
// before it tries to flush (drivers/pg/batch.go's CreateNode), and the
// error a flush reports can come from any buffer, not only this node's. The
// node stays buffered, and a later flush -- another call's, or the batch's
// final Commit -- creates it; recording only on success lost that create.
// A key recorded for a create that never lands is harmless: read-back finds
// no row for it.
func (b *observingBatch) CreateNode(node *graph.Node) error {
	ensureBumped(b.ctx, b.eng, b.current())
	if node != nil {
		recordBatchCreateNodeIdentity(b.current(), node)
	}
	return noteWriteOutcome(b.current(), b.Batch.CreateNode(node))
}

// recordBatchCreateNodeIdentity records observingBatch.CreateNode's
// ChangeSet entry for a create it is about to delegate. Unlike
// observingTransaction.CreateNode's tx-level equivalent, a batch INSERT
// (graph.Batch.CreateNode's own doc: reports success/failure only) never
// returns the row's generated id, so this method must instead look at what
// the caller itself gave node:
//
//   - If node.ID is a real preset id -- neither graph.UnregisteredNodeID,
//     the sentinel graph.PrepareNode assigns every node this codebase
//     constructs for a plain "let the database assign an id" create (see
//     that function's own doc, and this package's own convention, verified
//     against hydrate_integration_test.go's PrepareNode usage), nor 0,
//     which the pg batch treats identically to that sentinel (its
//     flushNodeCreateBuffer routes `node.ID == 0 || node.ID ==
//     graph.UnregisteredNodeID` to the generate-an-id path) -- the caller
//     preset a real id itself. The one caller known to do this is the
//     neo4j-to-PostgreSQL migration tool's own path, which carries over
//     each node's original neo4j id rather than letting a fresh one be
//     assigned; that preset id is exactly what a later read-back needs, so
//     it is recorded via RecordNodeID. Recording id 0 instead would key the
//     read-back on a row that cannot exist, so the applier would find
//     nothing, tombstone nothing, and leave the node PostgreSQL really
//     created absent from the replica with no fallback to correct it.
//   - Otherwise, if node's own Properties carry a string "objectid" value
//     (objectIDFromProperties -- the same low-level read
//     nodeUpsertObjectIDFor's declared-identity check uses, called directly
//     here since a plain create has no IdentityProperties to check at all),
//     that objectid is recorded via RecordNodeObjectID instead: a read-back
//     by objectid finds whatever row the plain INSERT produced, multi-match
//     included, exactly the same way an UpdateNodeBy upsert's own
//     objectid-keyed read-back does.
//   - Otherwise, this create gave the applier no key to re-read the new row
//     by at all, so it records a fallback.
func recordBatchCreateNodeIdentity(scope *engine.WriteScope, node *graph.Node) {
	if node.ID != graph.UnregisteredNodeID && node.ID != 0 {
		scope.Changes().RecordNodeID(node.ID)
		return
	}
	if objectID, ok := objectIDFromProperties(node.Properties); ok {
		scope.Changes().RecordNodeObjectID(objectID)
		return
	}
	scope.Changes().RecordFallback("Batch.CreateNode: no id or objectid to key read-back")
}

// CreateNodes implements graph.NodeBatchCreator, delegating to the inner
// batch's own CreateNodes when it supports that optional bulk-create
// contract (retriever/load.go's own caller-side type assertion, in dawgs,
// is the production shape this mirrors: `creator, ok :=
// batch.(graph.NodeBatchCreator)`). Go interfaces are static -- an
// observingBatch cannot expose CreateNodes only when the inner batch
// happens to -- so this method always exists; when the inner batch does
// NOT implement NodeBatchCreator, it returns a descriptive error instead
// of the ids a caller's own type assertion would otherwise expect, the
// same failure shape retriever/load.go's own assertion-failure branch
// already produces for a batch with no bulk-create support at all.
//
// Once the delegate reports success, every returned id is recorded onto the
// ChangeSet as a read-back key (RecordNodeID) -- the ids are documented to
// align index-for-index with nodes (graph.NodeBatchCreator's own doc:
// "returns generated IDs in input order"), but this only needs the ids
// themselves, not that alignment, so no attempt is made to pair a specific
// id back to a specific input node.
//
// An error records a fallback instead. The pinned dawgs v0.8.0 creates the
// nodes in a transaction of its own (drivers/pg/batch.go's CreateNodes),
// whose COMMIT can fail after PostgreSQL made it durable, and with no ids
// returned nothing names the rows it may have created.
func (b *observingBatch) CreateNodes(nodes []*graph.Node) ([]graph.ID, error) {
	creator, ok := b.Batch.(graph.NodeBatchCreator)
	if !ok {
		return nil, fmt.Errorf("bloodtrail: batch %T does not support correlated bulk node creation", b.Batch)
	}

	// After the type-assertion check, not before: a batch whose inner Batch
	// doesn't support NodeBatchCreator at all never reaches PostgreSQL for
	// this call, so bumping ahead of that check would advance the counter
	// for a call that had no pg effect at all.
	ensureBumped(b.ctx, b.eng, b.current())

	ids, err := creator.CreateNodes(nodes)
	if err != nil {
		b.current().Changes().RecordFallback(fmt.Sprintf("Batch.CreateNodes: outcome ambiguous: %v", err))
		return ids, noteWriteOutcome(b.current(), err)
	}

	for _, id := range ids {
		b.current().Changes().RecordNodeID(id)
	}
	return ids, nil
}

// DeleteNode records id onto the ChangeSet as a read-back key: the applier
// re-reads it from PostgreSQL the same way every other RecordNodeID
// caller's target is re-read, finding it gone and applying the delete.
func (b *observingBatch) DeleteNode(id graph.ID) error {
	ensureBumped(b.ctx, b.eng, b.current())
	b.current().Changes().RecordNodeID(id)
	return noteWriteOutcome(b.current(), b.Batch.DeleteNode(id))
}

// Nodes returns an observingNodeQuery wrapping the inner batch's own
// NodeQuery, exactly as observingTransaction.Nodes does -- including eng/
// ctx, for the same reason (a batch whose only mutating call is a NodeQuery
// delete/update must still have its counter bumped), and the same
// composition-point note: the returned query is never engine-serving-
// capable today, and a future change that gives it one must decline
// whenever wrote() is true.
func (b *observingBatch) Nodes() graph.NodeQuery {
	return &observingNodeQuery{NodeQuery: b.Batch.Nodes(), shared: b.slotRef(), eng: b.eng, ctx: b.ctx, autocommit: true}
}

// Relationships returns an observingRelationshipQuery wrapping the inner
// batch's own RelationshipQuery, exactly as observingTransaction.
// Relationships does. See Nodes' doc immediately above for the identical
// composition-point note.
func (b *observingBatch) Relationships() graph.RelationshipQuery {
	return &observingRelationshipQuery{RelationshipQuery: b.Batch.Relationships(), shared: b.slotRef(), eng: b.eng, ctx: b.ctx, autocommit: true}
}

// UpdateNodeBy records update's ChangeSet entry via recordNodeUpsertIdentity,
// then delegates.
func (b *observingBatch) UpdateNodeBy(update graph.NodeUpdate) error {
	ensureBumped(b.ctx, b.eng, b.current())
	recordNodeUpsertIdentity(b.current(), update)
	return noteWriteOutcome(b.current(), b.Batch.UpdateNodeBy(update))
}

// recordNodeUpsertIdentity records update's ChangeSet entry: RecordNodeObjectID
// when update's identity is recognized (nodeUpsertObjectID's doc), or
// RecordFallback otherwise. Shared by observingBatch.UpdateNodeBy directly,
// and by recordRelationshipUpsertIdentity below for each of
// UpdateRelationshipBy's two endpoints.
func recordNodeUpsertIdentity(scope *engine.WriteScope, update graph.NodeUpdate) {
	if objectID, ok := nodeUpsertObjectID(update); ok {
		scope.Changes().RecordNodeObjectID(objectID)
		return
	}
	scope.Changes().RecordFallback("Batch.UpdateNodeBy: unrecognized identity")
}

// nodeUpsertObjectID recognizes update as identifying its target node by a
// bare "objectid" property: update.IdentityProperties must be exactly
// ["objectid"], and update.Node.Properties must carry a string value under
// that key. Any other shape -- a nil Node, a nil Properties, a different
// or additional identity property, or a non-string/absent objectid value
// -- fails. This mirrors nodeUpsertObjectIDFor's identical logic, factored
// out so both UpdateNodeBy's own identity and UpdateRelationshipBy's two
// endpoint identities (which carry the properties slightly differently --
// Start/End *graph.Node plus Start/EndIdentityProperties, rather than one
// combined NodeUpdate) go through the same recognition rule.
func nodeUpsertObjectID(update graph.NodeUpdate) (string, bool) {
	return nodeUpsertObjectIDFor(update.Node, update.IdentityProperties)
}

// nodeUpsertObjectIDFor is nodeUpsertObjectID's shared implementation; see
// its doc.
func nodeUpsertObjectIDFor(node *graph.Node, identityProperties []string) (string, bool) {
	if node == nil {
		return "", false
	}
	if len(identityProperties) != 1 || identityProperties[0] != "objectid" {
		return "", false
	}
	return objectIDFromProperties(node.Properties)
}

// objectIDFromProperties reads a string "objectid" value off properties,
// reporting ok=false when properties is nil, the key is absent, or the
// stored value isn't a string. This is the shared low-level read behind
// nodeUpsertObjectIDFor's declared-identity check (an UpdateNodeBy/
// UpdateRelationshipBy upsert whose IdentityProperties names "objectid")
// and observingBatch.CreateNode's own undeclared "does this freshly created
// node happen to carry one" probe below -- the latter has no
// IdentityProperties to check at all (CreateNode's caller never sets one),
// so it calls this function directly rather than through
// nodeUpsertObjectIDFor.
func objectIDFromProperties(properties *graph.Properties) (string, bool) {
	if properties == nil {
		return "", false
	}
	value, err := properties.Get("objectid").String()
	if err != nil {
		return "", false
	}
	return value, true
}

// UpdateNodes records each node's own database id as a ChangeSet read-back
// key, then delegates.
func (b *observingBatch) UpdateNodes(nodes []*graph.Node) error {
	ensureBumped(b.ctx, b.eng, b.current())
	for _, node := range nodes {
		if node != nil {
			b.current().Changes().RecordNodeID(node.ID)
		}
	}
	return noteWriteOutcome(b.current(), b.Batch.UpdateNodes(nodes))
}

// CreateRelationship records a ChangeSet edge triple, then delegates.
func (b *observingBatch) CreateRelationship(relationship *graph.Relationship) error {
	ensureBumped(b.ctx, b.eng, b.current())
	if relationship != nil {
		b.current().Changes().RecordEdgeTriple(relationship.StartID, relationship.EndID, relationship.Kind)
	}
	return noteWriteOutcome(b.current(), b.Batch.CreateRelationship(relationship))
}

// CreateRelationshipByIDs records a ChangeSet edge triple, then delegates.
// graph.Batch's own CreateRelationshipByIDs is deprecated in favor of
// CreateRelationship, but this wrapper calls it anyway rather than
// rewriting the call into a CreateRelationship of its own: this method
// exists purely to observe and pass through whatever the caller invoked,
// and the two methods are not documented to behave identically for every
// graph.Batch implementation (graph.Batch's own CreateRelationship carries
// a TODO about incorrect upsert-on-conflict behavior that
// CreateRelationshipByIDs may or may not share) -- silently rerouting the
// call here could change behavior for a Batch implementation this package
// has no way to know about.
//
//nolint:staticcheck // SA1019: deliberate passthrough of a deprecated call, see doc above.
func (b *observingBatch) CreateRelationshipByIDs(startNodeID, endNodeID graph.ID, kind graph.Kind, properties *graph.Properties) error {
	ensureBumped(b.ctx, b.eng, b.current())
	b.current().Changes().RecordEdgeTriple(startNodeID, endNodeID, kind)
	return noteWriteOutcome(b.current(), b.Batch.CreateRelationshipByIDs(startNodeID, endNodeID, kind, properties))
}

// DeleteRelationship records id onto the ChangeSet as a read-back key
// (mirroring DeleteNode's identical reasoning), then delegates.
func (b *observingBatch) DeleteRelationship(id graph.ID) error {
	ensureBumped(b.ctx, b.eng, b.current())
	b.current().Changes().RecordEdgeID(id)
	return noteWriteOutcome(b.current(), b.Batch.DeleteRelationship(id))
}

// UpdateRelationshipBy records update's ChangeSet entry via
// recordRelationshipUpsertIdentity, then delegates.
func (b *observingBatch) UpdateRelationshipBy(update graph.RelationshipUpdate) error {
	ensureBumped(b.ctx, b.eng, b.current())
	recordRelationshipUpsertIdentity(b.current(), update)
	return noteWriteOutcome(b.current(), b.Batch.UpdateRelationshipBy(update))
}

// recordRelationshipUpsertIdentity records update's ChangeSet entry.
// update.Relationship must be non-nil and carry no identity properties of its
// own (dawgs would then match the edge on its properties rather than on its
// endpoints and kind), and both its Start and End endpoints must be named in
// a way read-back can ask PostgreSQL about -- the pg upsert this call mirrors
// upserts both endpoint nodes AND the relationship, so a triple keyed on the
// endpoints is only sound to record when both endpoints are resolvable.
//
// Two shapes are recognized:
//
//   - both endpoints identified by exactly ["objectid"] with a string value
//     (nodeUpsertObjectIDFor), the shape BloodHound's ingest uses for every
//     ordinary relationship: the edge triple and a RecordNodeObjectID for
//     each endpoint, exactly as before;
//   - otherwise, both endpoints identified by one property each with a value
//     JSON can encode (nodeUpsertIdentityFor): the edge triple and both
//     endpoints as identity keys (RecordEdgeTripleByIdentity,
//     RecordNodeIdentity), which read-back resolves by asking PostgreSQL. This
//     is BloodHound's upsert of a group member SharpHound could not resolve to
//     a SID, whose start is identified by distinguishedname (and whose
//     identity values are structs); recording a fallback for it rebuilt the
//     whole replica after every upload carrying one such member.
//
// Any other shape -- including one endpoint not resolvable either way --
// records a single fallback instead.
func recordRelationshipUpsertIdentity(scope *engine.WriteScope, update graph.RelationshipUpdate) {
	if update.Relationship == nil || len(update.IdentityProperties) > 0 {
		scope.Changes().RecordFallback("Batch.UpdateRelationshipBy: unrecognized identity")
		return
	}

	startOID, startOK := nodeUpsertObjectIDFor(update.Start, update.StartIdentityProperties)
	endOID, endOK := nodeUpsertObjectIDFor(update.End, update.EndIdentityProperties)
	if startOK && endOK {
		scope.Changes().RecordEdgeTripleByObjectID(startOID, endOID, update.Relationship.Kind)
		scope.Changes().RecordNodeObjectID(startOID)
		scope.Changes().RecordNodeObjectID(endOID)
		return
	}

	start, startOK := nodeUpsertIdentityFor(update.Start, update.StartIdentityProperties)
	end, endOK := nodeUpsertIdentityFor(update.End, update.EndIdentityProperties)
	if !startOK || !endOK {
		scope.Changes().RecordFallback("Batch.UpdateRelationshipBy: unrecognized identity")
		return
	}
	scope.Changes().RecordEdgeTripleByIdentity(start, end, update.Relationship.Kind)
	scope.Changes().RecordNodeIdentity(start)
	scope.Changes().RecordNodeIdentity(end)
}

// nodeUpsertIdentityFor recognizes node as identified by exactly one property
// whose name engine.IsIdentityProperty accepts and whose value is present, not
// nil, and encodable as JSON other than null: the NodeIdentity it returns
// carries the value encoded the way dawgs encodes the row's properties
// (json.Marshal, pgsql.PropertiesToJSONB). Any other shape fails.
func nodeUpsertIdentityFor(node *graph.Node, identityProperties []string) (engine.NodeIdentity, bool) {
	if node == nil || node.Properties == nil || len(identityProperties) != 1 {
		return engine.NodeIdentity{}, false
	}
	name := identityProperties[0]
	if !engine.IsIdentityProperty(name) || !node.Properties.Exists(name) {
		return engine.NodeIdentity{}, false
	}
	value := node.Properties.Get(name).Any()
	if value == nil {
		return engine.NodeIdentity{}, false
	}
	encoded, err := json.Marshal(value)
	if err != nil || string(encoded) == "null" {
		return engine.NodeIdentity{}, false
	}
	return engine.NodeIdentity{Property: name, JSON: string(encoded)}, true
}

// WithGraph records a ChangeSet fallback and returns a fresh observingBatch
// wrapping the inner WithGraph's result, sharing the same scope -- mirroring
// observingTransaction.WithGraph's identical reasoning.
func (b *observingBatch) WithGraph(graphSchema graph.Graph) graph.Batch {
	b.current().Changes().RecordFallback("WithGraph: graph retarget escapes changelog tracking")
	return &observingBatch{Batch: b.Batch.WithGraph(graphSchema), shared: b.slotRef(), eng: b.eng, ctx: b.ctx}
}

// Commit delegates to the inner batch's own Commit FIRST -- which flushes
// every operation still sitting in the buffer (graph.Batch's own doc on
// Commit: "calls to commit this batch transaction right away") -- then, if
// that succeeded, flushes scope to the engine (eng.Apply(scope)) and resets
// scope to a fresh WriteScope for whatever this batch does next (a failed
// inner Commit: see below). A batch is documented to support being
// committed mid-delegate and continuing to receive more operations
// afterward (dawgs' pg batch implementation executes each
// buffered operation immediately on the connection rather than inside one
// long-lived database transaction, which is what actually makes "commit,
// then keep writing" work at the pg level for a batch in a way it is not
// documented, or verified, to for a plain WriteTransaction -- see driver.go's
// BatchOperation doc for the verified source-level detail), so a caller
// relying on that to make an early chunk of a large batch visible needs the
// engine's replica brought up to date at that same moment, not held back
// until Driver.BatchOperation's own Apply call after the whole batch
// delegate returns. observingTransaction.Commit (write_observer.go above)
// overrides Commit for the same "don't leave a flush invisible" reason,
// without relying on -- or needing -- that same continue-after-commit
// guarantee.
//
// The inner Commit running before Apply is load-bearing, not cosmetic, for
// exactly the same reason as observingTransaction.Commit (see its doc):
// Apply's read-back queries PostgreSQL on the pool, not through this batch's
// own connection, so anything still buffered (not yet flushed because
// batchWriteSize's threshold was never reached) would not exist in
// PostgreSQL at all if Apply ran first -- the inner Commit's own tryFlush is
// what makes it exist before read-back goes looking for it.
//
// A failed inner Commit applies nothing and keeps scope as it is. The pinned
// dawgs v0.8.0 batch (drivers/pg/batch.go) flushes its buffers in turn and
// stops at the first that fails, keeping that buffer and every later one;
// the batch's own final Commit, once the delegate returns nil, flushes them
// then -- as does a later mid-batch Commit that succeeds. Their keys must
// still be in scope when that happens: resetting scope here discarded them,
// so the writes the final flush made durable were never read back. Keeping
// scope also covers every chunk that did flush before the failure: they
// are read back with the rest by whichever Apply comes next -- this
// method's own on a later successful Commit, or Driver.BatchOperation's
// after the delegate returns, which runs whatever the delegate returned.
// Applying now as well would apply scope twice, and Apply retires a
// scope's watermark bump each time it runs. An error that leaves the failed
// flush's outcome open marks scope for whichever Apply that is
// (noteWriteOutcome).
//
// Driver.BatchOperation still calls Apply once more after the delegate
// returns (driver.go), reporting whatever scope accumulated since this
// Commit call (or the whole batch, if Commit was never called mid-delegate)
// -- reading b.scope's current value at that point, which by then may be a
// different *WriteScope than the one this method reset it to, exactly as
// intended.
func (b *observingBatch) Commit() error {
	if err := b.Batch.Commit(); err != nil {
		return noteWriteOutcome(b.current(), err)
	}
	b.eng.Apply(applyContext(b.ctx), b.current())
	*b.slotRef() = engine.NewWriteScope()
	return nil
}

// parseCypherFrontend is cypherMutates' parsing step, factored out into a
// package-level var purely as a test seam: write_observer_test.go's
// TestCypherMutatesRecoversFromPanicByAssumingMutation stubs it to panic
// unconditionally, which is the only reliable way to exercise cypherMutates'
// recover path below -- finding real Cypher text that is actually known to
// crash the dawgs frontend is not a dependency this test wants to take on.
// Production code (Open, indirectly, via observingTransaction.Query) always
// runs with this default value; nothing else in this package ever reassigns
// it.
var parseCypherFrontend = func(text string) (*cypher.RegularQuery, error) {
	return frontend.ParseCypher(frontend.DefaultCypherContext(), text)
}

// cypherMutates parses text via parseCypherFrontend -- the same dawgs Cypher
// frontend package (github.com/specterops/dawgs/cypher/frontend) the engine's
// own Cypher interpreter uses (internal/engine/interpret's Plan, and
// engine.TryCypher itself) -- and reports whether its AST contains any
// updating clause (CREATE, SET,
// REMOVE, DELETE, or MERGE) anywhere in the query body -- in the top-level
// SinglePartQuery, or in any part of a MultiPartQuery (a query with one or
// more WITH boundaries). A parse failure, or a panic from the frontend
// itself (see the recover below), reports true: this is the same
// conservative default Driver.Run's own ChangeSet fallback record gives its
// raw-Cypher callers (driver.go), and text that fails to parse -- or
// crashes parsing -- here is exactly as unknown to this package as it would
// be to whatever eventually rejects it downstream.
//
// This deliberately does not attempt to recognize which specific kinds an
// updating clause touches (unlike edgeKindsFromCriteria above, which does,
// for the one delete shape narrow enough to be worth the effort) -- a
// mutating Cypher statement can create, relabel, or delete nodes and edges
// of arbitrary kinds named anywhere in its pattern or SET/REMOVE items, and
// nothing here attempts to walk that out. observingTransaction.Query calls
// this and records a ChangeSet fallback on true.
//
// mutates is a NAMED return, not a plain bool, and this matters: an unnamed
// return would still let the deferred recover below run on a panic, but the
// function would then hand back whatever the interrupted `return` statement
// was about to produce -- for a bare panic with no preceding return, that is
// bool's zero value, false ("does not mutate"), the exact opposite of the
// conservative answer this doc has always promised. Naming the return and
// assigning mutates = true from inside the deferred recover is what makes a
// panic actually report true instead of silently reporting false.
func cypherMutates(text string) (mutates bool) {
	defer func() {
		// The dawgs frontend is not documented to never panic on malformed
		// input; a recover here keeps a parser surprise from crashing the
		// write path it would otherwise run underneath, converting it into
		// the same conservative "assume it mutates" answer a parse error
		// already gets -- see mutates' own doc above for why this only works
		// because the return value is named.
		if recover() != nil {
			mutates = true
		}
	}()

	regularQuery, err := parseCypherFrontend(text)
	if err != nil || regularQuery == nil || regularQuery.SingleQuery == nil {
		return true
	}

	return singleQueryMutates(regularQuery.SingleQuery)
}

// singleQueryMutates reports whether sq's SinglePartQuery, or any part of
// its MultiPartQuery, carries at least one updating clause. Every clause the
// dawgs Cypher grammar accepts into a SinglePartQuery/MultiPartQueryPart's
// UpdatingClauses slice is a *cypher.UpdatingClause wrapping exactly one of
// *cypher.Create, *cypher.Set, *cypher.Remove, *cypher.Delete, or
// *cypher.Merge (see dawgs' cypher/frontend/query.go, which only ever
// constructs one via NewUpdatingClause before appending it) -- so a
// non-empty UpdatingClauses slice, on its own, already answers "does this
// query mutate" without needing to inspect which of the five clause types
// each element wraps.
func singleQueryMutates(sq *cypher.SingleQuery) bool {
	if sq.SinglePartQuery != nil && len(sq.SinglePartQuery.UpdatingClauses) > 0 {
		return true
	}

	multiPart := sq.MultiPartQuery
	if multiPart == nil {
		return false
	}

	for _, part := range multiPart.Parts {
		if part != nil && len(part.UpdatingClauses) > 0 {
			return true
		}
	}

	return multiPart.SinglePartQuery != nil && len(multiPart.SinglePartQuery.UpdatingClauses) > 0
}

// hasUpdatingClause reports whether criteria -- the finalCriteria a
// NodeQuery/RelationshipQuery Query or Fetch call was given -- carry a
// Cypher updating clause. It mirrors exactly what the pinned dawgs v0.8.0
// query builder (query/builder.go's Builder.Apply) turns into one: a
// *cypher.UpdatingClause (query.Delete, query.SetProperty, query.AddKind and
// the rest), a non-empty []*cypher.UpdatingClause (query.Update,
// query.Updatef), and either of those nested in a []graph.Criteria, which
// Apply flattens.
func hasUpdatingClause(criteria []graph.Criteria) bool {
	for _, criterion := range criteria {
		switch typed := criterion.(type) {
		case *cypher.UpdatingClause:
			return true
		case []*cypher.UpdatingClause:
			if len(typed) > 0 {
				return true
			}
		case []graph.Criteria:
			if hasUpdatingClause(typed) {
				return true
			}
		}
	}
	return false
}

// recordUpdatingFinalCriteria is what the observing query wrappers' Query
// and Fetch do before delegating: when finalCriteria carry an updating
// clause (hasUpdatingClause) the call is a write whose rows nothing here can
// name, so it bumps the watermark (the bump precedes every write's effect)
// and records a fallback on scope. op names the call in the fallback reason.
// It reports whether the call is such a write.
func recordUpdatingFinalCriteria(ctx context.Context, eng *engine.Engine, scope *engine.WriteScope, op string, finalCriteria []graph.Criteria) bool {
	if !hasUpdatingClause(finalCriteria) {
		return false
	}
	ensureBumped(ctx, eng, scope)
	scope.Changes().RecordFallback(op + ": updating clause escapes changelog tracking")
	return true
}
