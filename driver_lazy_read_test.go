// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/specterops/dawgs/cypher/models/cypher"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
)

// countingPGBackend is a pgBackend whose ReadTransaction counts its calls and
// treats its delegate the way dawgs' pg driver does: it hands the delegate
// tx, commits when the delegate returns nil, returns the delegate's error
// otherwise, and closes the transaction on every way out -- a deferred close,
// so a panic unwinding through it closes it too. Only ReadTransaction is
// implemented; every other pgBackend method panics.
type countingPGBackend struct {
	pgBackend

	tx graph.Transaction

	// beginErr is returned before the delegate runs, as a failed acquire or
	// BEGIN is. retries is how many more times the delegate is invoked after
	// an invocation that returned an error. panicAfterDelegate, when non-nil,
	// is panicked with once the delegate has returned, where the commit is.
	beginErr           error
	retries            int
	panicAfterDelegate any

	calls        int
	ctx          context.Context
	options      []graph.TransactionOption
	delegateErrs []error
	commits      int
	closes       int

	// onClose runs inside the deferred close.
	onClose func()
}

func (b *countingPGBackend) ReadTransaction(ctx context.Context, txDelegate graph.TransactionDelegate, options ...graph.TransactionOption) error {
	b.calls++
	b.ctx, b.options = ctx, options
	if b.beginErr != nil {
		return b.beginErr
	}
	defer func() {
		b.closes++
		if b.onClose != nil {
			b.onClose()
		}
	}()
	for attempt := 0; ; attempt++ {
		err := txDelegate(b.tx)
		b.delegateErrs = append(b.delegateErrs, err)
		if b.panicAfterDelegate != nil {
			panic(b.panicAfterDelegate)
		}
		if err == nil {
			b.commits++
			return nil
		}
		if attempt == b.retries {
			return err
		}
	}
}

// lazyServingEngine serves the Cypher texts in cypher and every node count
// (as lazyServedCount), and declines everything else, whatever the context.
type lazyServingEngine struct {
	servingEngine
	cypher map[string]graph.Result
}

// lazyServedCount is the count lazyServingEngine serves.
const lazyServedCount = 7

func (e *lazyServingEngine) TryCypher(_ context.Context, _ graph.Transaction, text string, _ map[string]any) (graph.Result, bool) {
	result, ok := e.cypher[text]
	return result, ok
}

func (e *lazyServingEngine) TryNodeCount(context.Context, recognize.NodeSpec) (int64, bool) {
	return lazyServedCount, true
}

// labelResult is a graph.Result told apart from others by its identity.
type labelResult struct {
	graph.Result
	label string
}

func newLabelResult(label string) *labelResult {
	return &labelResult{Result: graph.NewErrorResult(nil), label: label}
}

// servedKind is a node criteria recognize.FromNodeCriteria accepts, so a
// Count on it reaches lazyServingEngine.
func servedKind() graph.Criteria {
	return query.Kind(query.Node(), graph.StringKind("User"))
}

// lazyFixture is a Driver whose engine serves "served 1", "served 2" and node
// counts, over a countingPGBackend whose transaction answers every Query
// with pgResult.
type lazyFixture struct {
	d        *Driver
	eng      *engine.Engine
	backend  *countingPGBackend
	inner    *fakeTransaction
	nodes    *mockNodeQuery
	served1  *labelResult
	served2  *labelResult
	pgResult *labelResult
}

func newLazyFixture() *lazyFixture {
	f := &lazyFixture{
		eng:      disabledEngine(),
		nodes:    &mockNodeQuery{},
		served1:  newLabelResult("engine 1"),
		served2:  newLabelResult("engine 2"),
		pgResult: newLabelResult("postgresql"),
	}
	f.inner = &fakeTransaction{
		rawResult:           graph.NewErrorResult(nil),
		queryResult:         f.pgResult,
		nodesReturn:         f.nodes,
		relationshipsReturn: &mockRelationshipQuery{},
	}
	f.inner.withGraphReturn = f.inner
	f.backend = &countingPGBackend{tx: f.inner}
	f.d = &Driver{
		engine:     f.eng,
		pgOverride: f.backend,
		servingOverride: &lazyServingEngine{cypher: map[string]graph.Result{
			"served 1": f.served1,
			"served 2": f.served2,
		}},
		graphQueryMemoryLimit: 3 * size.Gibibyte,
		log:                   slog.New(slog.DiscardHandler),
	}
	return f
}

// noGoroutineLeak fails t if more goroutines run once it ends than when it
// started. The backend goroutine of a lazily opened read exits right after
// handing its outcome over, so the count is given a moment to settle.
func noGoroutineLeak(t *testing.T) {
	t.Helper()
	before := runtime.NumGoroutine()
	t.Cleanup(func() {
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<16)
				n := runtime.Stack(buf, true)
				t.Errorf("%d goroutines at the start, %d at the end:\n%s", before, runtime.NumGoroutine(), buf[:n])
				return
			}
			time.Sleep(time.Millisecond)
		}
	})
}

// TestLazyReadServedQueryNeverOpensPostgreSQL: a read the engine answers
// whole never calls the backend's ReadTransaction, so it pays none of
// PostgreSQL's per-transaction set-up.
func TestLazyReadServedQueryNeverOpensPostgreSQL(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delegate func(f *lazyFixture, tx graph.Transaction) error
	}{
		{"a served Cypher query", func(f *lazyFixture, tx graph.Transaction) error {
			if got := tx.Query("served 1", nil); got != f.served1 {
				return fmt.Errorf("Query returned %v, want the engine's result", got)
			}
			return nil
		}},
		{"a served builder count", func(f *lazyFixture, tx graph.Transaction) error {
			n, err := tx.Nodes().Filter(servedKind()).Count()
			if err != nil || n != lazyServedCount {
				return fmt.Errorf("Count = (%d, %v), want (%d, nil)", n, err, lazyServedCount)
			}
			return nil
		}},
		{"nothing at all", func(*lazyFixture, graph.Transaction) error { return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noGoroutineLeak(t)
			f := newLazyFixture()

			if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
				return tc.delegate(f, tx)
			}); err != nil {
				t.Fatalf("ReadTransaction: %v", err)
			}
			if f.backend.calls != 0 {
				t.Fatalf("backend ReadTransaction called %d times, want 0 for a read the engine served", f.backend.calls)
			}
		})
	}
}

// TestLazyReadServedDeclinedServedOpensOnce: the first query the engine
// declines opens the backend, every PostgreSQL statement after it runs on that
// same transaction, served queries around it stay served, and each of the three
// answers comes from where it should.
func TestLazyReadServedDeclinedServedOpensOnce(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()

	var got [4]graph.Result
	var callsBeforeDecline int
	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		got[0] = tx.Query("served 1", nil)
		callsBeforeDecline = f.backend.calls
		got[1] = tx.Query("MATCH (n) RETURN n", nil)
		got[2] = tx.Query("served 2", nil)
		got[3] = tx.Query("MATCH (m) RETURN m", nil)
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}

	if callsBeforeDecline != 0 {
		t.Fatalf("backend called %d times before the first decline, want 0", callsBeforeDecline)
	}
	if f.backend.calls != 1 {
		t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
	}
	want := [4]graph.Result{f.served1, f.pgResult, f.served2, f.pgResult}
	if got != want {
		t.Fatalf("results = %v, want %v", got, want)
	}
	if len(f.inner.queryCalls) != 2 || f.inner.queryCalls[0].query != "MATCH (n) RETURN n" || f.inner.queryCalls[1].query != "MATCH (m) RETURN m" {
		t.Fatalf("PostgreSQL got %v, want exactly the two declined queries, in order", f.inner.queryCalls)
	}
	if f.backend.commits != 1 || f.backend.closes != 1 {
		t.Fatalf("backend commits = %d, closes = %d, want 1 and 1: the delegate's nil reaches the backend as before", f.backend.commits, f.backend.closes)
	}
}

// TestLazyReadWritesSettleAsBefore pins readWrites under a lazily opened
// read, with TestDriverReadTransactionAppliesWritesMadeThroughIt's own
// assertions: a write after a served read opens the backend, stops the engine
// serving the rest of the call, and is applied once the call returns -- after
// the backend has closed its transaction, as before -- whether the delegate
// then fails or not. A call that only reads applies nothing.
func TestLazyReadWritesSettleAsBefore(t *testing.T) {
	for _, w := range readTransactionWrites() {
		for _, delegateFails := range []bool{false, true} {
			name := w.name
			if delegateFails {
				name += ", delegate then fails"
			}
			t.Run(name, func(t *testing.T) {
				noGoroutineLeak(t)
				f := newLazyFixture()
				f.inner.nodesReturn = &fakeNodeQuery{}
				appliedAtClose := uint64(99)
				f.backend.onClose = func() { appliedAtClose = f.eng.ApplyCount() }

				_ = f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
					if got := tx.Query("served 1", nil); got != f.served1 || f.backend.calls != 0 {
						t.Fatalf("before the write: Query = %v with %d backend calls, want served with none", got, f.backend.calls)
					}
					if err := w.write(tx); err != nil {
						t.Fatalf("write: %v", err)
					}
					if tx.(*wrappedTransaction).serveable() {
						t.Fatalf("the engine may still serve reads on a transaction that has written")
					}
					if got := tx.Query("served 1", nil); got != f.pgResult {
						t.Fatalf("after the write: Query = %v, want PostgreSQL's answer", got)
					}
					if delegateFails {
						return errors.New("delegate failed after writing")
					}
					return nil
				})

				if got := f.eng.ApplyCount(); got != 1 {
					t.Fatalf("ApplyCount = %d, want 1: a write through ReadTransaction never reached the engine", got)
				}
				if appliedAtClose != 0 {
					t.Fatalf("ApplyCount was %d when the backend closed, want 0: the writes settle after the backend returns", appliedAtClose)
				}
				if f.backend.calls != 1 {
					t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
				}
			})
		}
	}

	t.Run("reads only", func(t *testing.T) {
		noGoroutineLeak(t)
		f := newLazyFixture()
		if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			_ = tx.Query("served 1", nil)
			_ = tx.Query("MATCH (n) WHERE n.name = $name RETURN n", map[string]any{"name": "a"})
			_, err := tx.Nodes().OrderBy(query.NodeID()).Count()
			return err
		}); err != nil {
			t.Fatalf("ReadTransaction: %v", err)
		}
		if got := f.eng.ApplyCount(); got != 0 {
			t.Fatalf("ApplyCount = %d, want 0 for a transaction that only read", got)
		}
	})
}

// TestLazyReadCancelledContextBeforeFirstDecline: a context that is done by
// the time the engine first declines never reaches the backend. The declined
// call reports the context's own error, and nothing is written.
func TestLazyReadCancelledContextBeforeFirstDecline(t *testing.T) {
	for _, tc := range []struct {
		name    string
		decline func(tx graph.Transaction) error
	}{
		{"Cypher", func(tx graph.Transaction) error { return tx.Query("MATCH (n) RETURN n", nil).Error() }},
		{"builder count", func(tx graph.Transaction) error {
			_, err := tx.Nodes().Filter(servedKind()).OrderBy(query.NodeID()).Count()
			return err
		}},
		{"write", func(tx graph.Transaction) error {
			_, err := tx.CreateNode(graph.NewProperties(), graph.StringKind("User"))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noGoroutineLeak(t)
			f := newLazyFixture()
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			var declinedErr error
			err := f.d.ReadTransaction(ctx, func(tx graph.Transaction) error {
				if got := tx.Query("served 1", nil); got != f.served1 {
					t.Fatalf("Query = %v, want the engine's answer", got)
				}
				declinedErr = tc.decline(tx)
				return declinedErr
			})

			if !errors.Is(declinedErr, context.Canceled) {
				t.Fatalf("declined call returned %v, want the context's own error", declinedErr)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("ReadTransaction returned %v, want the delegate's error", err)
			}
			if f.backend.calls != 0 {
				t.Fatalf("backend ReadTransaction called %d times, want 0 under a done context", f.backend.calls)
			}
			if got := f.eng.ApplyCount(); got != 0 {
				t.Fatalf("ApplyCount = %d, want 0: nothing reached PostgreSQL", got)
			}
		})
	}
}

// TestLazyReadDelegatePanicAfterOpenClosesTheBackend: a delegate that panics
// once the backend is open panics through ReadTransaction with its own value,
// and the backend has closed its transaction, without committing, by then.
func TestLazyReadDelegatePanicAfterOpenClosesTheBackend(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	delegateBug := errors.New("delegate bug")

	recovered := writePathPanicValueOf(func() {
		_ = f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			_ = tx.Query("MATCH (n) RETURN n", nil)
			panic(delegateBug)
		})
	})

	if recovered != delegateBug {
		t.Fatalf("recovered %v, want the delegate's own panic value", recovered)
	}
	if f.backend.calls != 1 || f.backend.closes != 1 {
		t.Fatalf("backend calls = %d, closes = %d, want 1 and 1: the transaction must be closed", f.backend.calls, f.backend.closes)
	}
	if f.backend.commits != 0 {
		t.Fatalf("backend commits = %d: a panicking delegate must not commit", f.backend.commits)
	}
}

// TestLazyReadCancelledContextAfterOpen: once the backend is open, a
// cancellation changes nothing about where queries go. They keep running on
// the open transaction, which answers the done context as PostgreSQL would,
// and the delegate's error reaches the backend.
func TestLazyReadCancelledContextAfterOpen(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := f.d.ReadTransaction(ctx, func(tx graph.Transaction) error {
		_ = tx.Query("MATCH (n) RETURN n", nil)
		cancel()
		f.inner.queryResult = graph.NewErrorResult(ctx.Err())
		return tx.Query("MATCH (m) RETURN m", nil).Error()
	})

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadTransaction returned %v, want the open transaction's context error", err)
	}
	if f.backend.calls != 1 || len(f.inner.queryCalls) != 2 {
		t.Fatalf("backend calls = %d, PostgreSQL queries = %d, want 1 and 2", f.backend.calls, len(f.inner.queryCalls))
	}
	if f.backend.ctx != ctx {
		t.Fatalf("the backend ran under a context other than the caller's")
	}
	if len(f.backend.delegateErrs) != 1 || !errors.Is(f.backend.delegateErrs[0], context.Canceled) || f.backend.closes != 1 {
		t.Fatalf("backend delegate results = %v, closes = %d: the delegate's error must reach the backend", f.backend.delegateErrs, f.backend.closes)
	}
}

// TestLazyReadDelegateErrorBeforeAndAfterOpen: a delegate error is
// ReadTransaction's result either way. Before anything needed PostgreSQL the
// backend is never called; after, the error is what the backend's delegate
// returned, so it rolls back rather than commits, and ReadTransaction returns
// what the backend did.
func TestLazyReadDelegateErrorBeforeAndAfterOpen(t *testing.T) {
	failed := errors.New("delegate failed")

	t.Run("before", func(t *testing.T) {
		noGoroutineLeak(t)
		f := newLazyFixture()
		err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			_ = tx.Query("served 1", nil)
			return failed
		})
		if err != failed || f.backend.calls != 0 {
			t.Fatalf("ReadTransaction = %v with %d backend calls, want the delegate's error and none", err, f.backend.calls)
		}
	})

	t.Run("after", func(t *testing.T) {
		noGoroutineLeak(t)
		f := newLazyFixture()
		err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			_ = tx.Query("MATCH (n) RETURN n", nil)
			return failed
		})
		if err != failed {
			t.Fatalf("ReadTransaction = %v, want the delegate's error", err)
		}
		if len(f.backend.delegateErrs) != 1 || f.backend.delegateErrs[0] != failed || f.backend.commits != 0 || f.backend.closes != 1 {
			t.Fatalf("backend delegate results = %v, commits = %d, closes = %d, want [%v], 0, 1", f.backend.delegateErrs, f.backend.commits, f.backend.closes, failed)
		}
	})
}

// TestLazyReadBackendFailsToOpen: a backend that fails before it runs the
// delegate (a failed acquire or BEGIN) fails the declined call with its own
// error, every later call that needs PostgreSQL too, without being called
// again, and ReadTransaction returns that error as it did when the backend
// opened first.
func TestLazyReadBackendFailsToOpen(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	f.backend.beginErr = errors.New("acquire: connection refused")

	var errs []error
	err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		errs = append(errs, tx.Query("MATCH (n) RETURN n", nil).Error())
		_, countErr := tx.Nodes().OrderBy(query.NodeID()).Count()
		errs = append(errs, countErr)
		if got := tx.Query("served 1", nil); got != f.served1 {
			t.Fatalf("Query = %v, want the engine's answer", got)
		}
		return nil
	})

	if err != f.backend.beginErr {
		t.Fatalf("ReadTransaction = %v, want the backend's error", err)
	}
	if len(errs) != 2 || errs[0] != f.backend.beginErr || errs[1] != f.backend.beginErr {
		t.Fatalf("declined calls returned %v, want the backend's error from each", errs)
	}
	if f.backend.calls != 1 {
		t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
	}
}

// TestLazyReadWithGraphAndNestedReads: WithGraph needs the PostgreSQL
// transaction, so it opens it and retargets it, both wrappers then decline, and
// every statement after it still runs on the one transaction. A read nested
// inside another opens its own backend only if it needs one, whether or not
// the outer read has.
func TestLazyReadWithGraphAndNestedReads(t *testing.T) {
	t.Run("WithGraph", func(t *testing.T) {
		noGoroutineLeak(t)
		f := newLazyFixture()
		if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			_ = tx.Query("served 1", nil)
			child := tx.WithGraph(graph.Graph{Name: "other"})
			if f.inner.withGraphCalls != 1 {
				t.Fatalf("WithGraph reached the backend transaction %d times, want 1", f.inner.withGraphCalls)
			}
			if got := child.Query("served 1", nil); got != f.pgResult {
				t.Fatalf("child Query = %v, want PostgreSQL's answer", got)
			}
			if got := tx.Query("served 2", nil); got != f.pgResult {
				t.Fatalf("receiver Query = %v, want PostgreSQL's answer", got)
			}
			if !child.(*wrappedTransaction).StableOrAutocommit() {
				t.Fatalf("WithGraph dropped the read's isolation")
			}
			return nil
		}); err != nil {
			t.Fatalf("ReadTransaction: %v", err)
		}
		if f.backend.calls != 1 || len(f.inner.queryCalls) != 2 {
			t.Fatalf("backend calls = %d, PostgreSQL queries = %d, want 1 and 2", f.backend.calls, len(f.inner.queryCalls))
		}
	})

	for _, tc := range []struct {
		name               string
		outerDeclines      bool
		innerDeclines      bool
		wantBackendCalls   int
		wantPostgreSQLRuns int
	}{
		{"neither declines", false, false, 0, 0},
		{"only the nested read declines", false, true, 1, 1},
		{"both decline", true, true, 2, 2},
	} {
		t.Run("nested, "+tc.name, func(t *testing.T) {
			noGoroutineLeak(t)
			f := newLazyFixture()
			text := func(declines bool) string {
				if declines {
					return "MATCH (n) RETURN n"
				}
				return "served 1"
			}
			if err := f.d.ReadTransaction(context.Background(), func(outer graph.Transaction) error {
				_ = outer.Query(text(tc.outerDeclines), nil)
				return f.d.ReadTransaction(context.Background(), func(inner graph.Transaction) error {
					_ = inner.Query(text(tc.innerDeclines), nil)
					return nil
				})
			}); err != nil {
				t.Fatalf("ReadTransaction: %v", err)
			}
			if f.backend.calls != tc.wantBackendCalls || len(f.inner.queryCalls) != tc.wantPostgreSQLRuns {
				t.Fatalf("backend calls = %d, PostgreSQL queries = %d, want %d and %d", f.backend.calls, len(f.inner.queryCalls), tc.wantBackendCalls, tc.wantPostgreSQLRuns)
			}
		})
	}
}

// compactSearchTransaction keeps dawgs v1.0's rule of one compact-search
// result per transaction: while a result it returned is open, Query refuses.
type compactSearchTransaction struct {
	*fakeTransaction
	open bool
}

var errCompactSearchOpen = errors.New("close the active compact-search result before executing another query")

func (c *compactSearchTransaction) Query(text string, parameters map[string]any) graph.Result {
	if c.open {
		return graph.NewErrorResult(errCompactSearchOpen)
	}
	c.fakeTransaction.Query(text, parameters)
	c.open = true
	return &compactSearchResult{Result: graph.NewErrorResult(nil), tx: c}
}

type compactSearchResult struct {
	graph.Result
	tx *compactSearchTransaction
}

func (r *compactSearchResult) Close() { r.tx.open = false }

// TestLazyReadOneCompactSearchResultPerTransaction: every PostgreSQL
// statement of a read runs on the one backend transaction, so a declined
// query issued while another's result is open meets PostgreSQL's
// one-result rule exactly as before, and served queries, which never touch
// that transaction, are not refused by it.
func TestLazyReadOneCompactSearchResultPerTransaction(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	compact := &compactSearchTransaction{fakeTransaction: f.inner}
	f.backend.tx = compact

	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		first := tx.Query("MATCH p=allShortestPaths((a)-[*1..]->(b)) RETURN p", nil)
		if got := tx.Query("served 1", nil); got != f.served1 {
			t.Fatalf("served Query = %v while a result is open, want the engine's answer", got)
		}
		if err := tx.Query("MATCH (n) RETURN n", nil).Error(); !errors.Is(err, errCompactSearchOpen) {
			t.Fatalf("second declined query returned %v, want the one-result refusal", err)
		}
		first.Close()
		return tx.Query("MATCH (n) RETURN n", nil).Error()
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}
	if f.backend.calls != 1 {
		t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
	}
}

// TestLazyReadBackendRetryRunsTheDelegateAgain: a backend that invokes its
// delegate again (a retry) gets the delegate run again on the transaction it
// hands over, through a fresh wrapper, so declined does not leak from one
// invocation to the next, while the writes the call made are shared, as
// Driver.ReadTransaction documents.
func TestLazyReadBackendRetryRunsTheDelegateAgain(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	f.backend.retries = 1
	retry := errors.New("serialization failure")

	var wrappers []*wrappedTransaction
	err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		wrapped := tx.(*wrappedTransaction)
		wrappers = append(wrappers, wrapped)
		if len(wrappers) == 1 {
			_ = tx.WithGraph(graph.Graph{Name: "other"})
			if _, err := tx.CreateNode(graph.NewProperties(), graph.StringKind("User")); err != nil {
				return err
			}
			return retry
		}
		if wrapped.declined {
			t.Fatalf("the retried invocation's wrapper is declined: WithGraph leaked from the first")
		}
		if !wrapped.writes.wrote() {
			t.Fatalf("the retried invocation lost the first invocation's write")
		}
		if got := tx.Query("MATCH (n) RETURN n", nil); got != f.pgResult {
			t.Fatalf("Query = %v, want PostgreSQL's answer", got)
		}
		return nil
	})

	if err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}
	if len(wrappers) != 2 || wrappers[0] == wrappers[1] {
		t.Fatalf("delegate invocations = %d, want 2 through distinct wrappers", len(wrappers))
	}
	if f.backend.calls != 1 || f.backend.commits != 1 || len(f.backend.delegateErrs) != 2 || f.backend.delegateErrs[0] != retry {
		t.Fatalf("backend calls = %d, commits = %d, delegate results = %v", f.backend.calls, f.backend.commits, f.backend.delegateErrs)
	}
	if got := f.eng.ApplyCount(); got != 1 {
		t.Fatalf("ApplyCount = %d, want 1", got)
	}
}

// TestLazyReadBackendPanicReachesTheCaller: the backend runs on a goroutine of
// its own once a read needs it, and a panic there -- before it runs the
// delegate, or after, where the commit is -- reaches the caller with its own
// value, after the writes the call made are applied.
func TestLazyReadBackendPanicReachesTheCaller(t *testing.T) {
	t.Run("before the delegate", func(t *testing.T) {
		noGoroutineLeak(t)
		f := newLazyFixture()
		f.d.pgOverride = &panickingPGBackend{}
		var logs bytes.Buffer
		f.d.log = slog.New(slog.NewTextHandler(&logs, nil))
		recovered := writePathPanicValueOf(func() {
			_ = f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
				_ = tx.Query("MATCH (n) RETURN n", nil)
				return nil
			})
		})
		if recovered != driverPanicValue {
			t.Fatalf("recovered %v, want the backend's own panic %q", recovered, driverPanicValue)
		}
		// The re-raised panic's stack shows where BloodTrail raised it; the
		// one that shows where it arose is logged.
		if got := logs.String(); !strings.Contains(got, "level=ERROR") || !strings.Contains(got, "PostgreSQL read transaction panicked") || !strings.Contains(got, "panickingPGBackend") {
			t.Fatalf("want an Error log carrying the backend panic's own stack, got:\n%s", got)
		}
	})

	t.Run("after the delegate", func(t *testing.T) {
		noGoroutineLeak(t)
		f := newLazyFixture()
		f.backend.panicAfterDelegate = driverPanicValue
		recovered := writePathPanicValueOf(func() {
			_ = f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
				_, err := tx.CreateNode(graph.NewProperties(), graph.StringKind("User"))
				return err
			})
		})
		if recovered != driverPanicValue {
			t.Fatalf("recovered %v, want the backend's own panic %q", recovered, driverPanicValue)
		}
		if f.backend.closes != 1 {
			t.Fatalf("backend closes = %d, want 1", f.backend.closes)
		}
		if got := f.eng.ApplyCount(); got != 1 {
			t.Fatalf("ApplyCount = %d, want 1: the write before the panic never reached the engine", got)
		}
	})
}

// TestLazyReadReportsTheMemoryLimitWithoutOpening: the shortest-path engine
// reads GraphQueryMemoryLimit off the transaction it serves, so a wrapper
// answers it from the driver's configuration rather than by opening the
// backend, and from the open transaction once there is one.
func TestLazyReadReportsTheMemoryLimitWithoutOpening(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()

	var before, after size.Size
	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		before = tx.GraphQueryMemoryLimit()
		if f.backend.calls != 0 {
			t.Fatalf("GraphQueryMemoryLimit opened the backend")
		}
		_ = tx.Query("MATCH (n) RETURN n", nil)
		after = tx.GraphQueryMemoryLimit()
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}
	if before != 3*size.Gibibyte || after != f.inner.GraphQueryMemoryLimit() {
		t.Fatalf("GraphQueryMemoryLimit = %v before opening and %v after, want %v and %v", before, after, 3*size.Gibibyte, f.inner.GraphQueryMemoryLimit())
	}
}

// firstNodeQuery is a mockNodeQuery whose First answers, and whose Filter
// keeps the chain on it so a later First reaches it.
type firstNodeQuery struct {
	*mockNodeQuery
	node *graph.Node
}

func (q *firstNodeQuery) Filter(criteria graph.Criteria) graph.NodeQuery {
	q.mockNodeQuery.Filter(criteria)
	return q
}

func (q *firstNodeQuery) First() (*graph.Node, error) { return q.node, nil }

// TestLazyReadBuilderReplaysOnOpen: a builder query made before the backend
// is open records its Filter, Filterf, OrderBy, Offset and Limit calls, and the
// first call that needs PostgreSQL builds the backend's own query from them.
// A Filterf provider is called once, when Filterf is called, and the backend's
// Filterf is handed that result (TestLazyReadReplaysTheQueryAsBuilt). Builder
// methods the wrapper does not intercept (First) reach the backend too.
func TestLazyReadBuilderReplaysOnOpen(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	nodes := &firstNodeQuery{mockNodeQuery: f.nodes, node: &graph.Node{ID: 42}}
	f.inner.nodesReturn = nodes

	providerCalls := 0
	var first *graph.Node
	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		q := tx.Nodes().Filter(servedKind()).Filterf(func() graph.Criteria {
			providerCalls++
			return servedKind()
		}).OrderBy(query.NodeID()).Offset(1).Limit(2)
		if f.backend.calls != 0 {
			t.Fatalf("building a query opened the backend")
		}
		if _, err := q.Count(); err != nil {
			return err
		}
		var err error
		first, err = tx.Nodes().Filter(servedKind()).First()
		return err
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}

	if f.backend.calls != 1 {
		t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
	}
	if len(f.nodes.filterCalls) != 3 || f.nodes.filterfCalls != 1 || f.nodes.orderByCalls != 1 || f.nodes.offsetCalls != 1 || f.nodes.limitCalls != 1 || f.nodes.countCalls != 1 {
		t.Fatalf("backend query got filters %d (Filterf %d), OrderBy %d, Offset %d, Limit %d, Count %d", len(f.nodes.filterCalls), f.nodes.filterfCalls, f.nodes.orderByCalls, f.nodes.offsetCalls, f.nodes.limitCalls, f.nodes.countCalls)
	}
	if providerCalls != 1 {
		t.Fatalf("Filterf provider called %d times, want 1, when Filterf was called", providerCalls)
	}
	if first == nil || first.ID != 42 {
		t.Fatalf("First = %v, want the backend's node", first)
	}
}

// TestLazyReadHandsTheBackendTheCallersContextAndOptions: the lazily opened
// backend runs under the caller's context with the caller's options,
// unchanged, and the wrapper knows the read's isolation before anything is
// opened.
func TestLazyReadHandsTheBackendTheCallersContextAndOptions(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	ctx := context.WithValue(context.Background(), ctxKey{}, "caller")
	options := []graph.TransactionOption{isolationOption(pgx.ReadCommitted)}

	if err := f.d.ReadTransaction(ctx, func(tx graph.Transaction) error {
		if tx.(*wrappedTransaction).StableOrAutocommit() {
			t.Fatalf("StableOrAutocommit = true for a READ COMMITTED read")
		}
		_ = tx.Query("MATCH (n) RETURN n", nil)
		return nil
	}, options...); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}

	if f.backend.ctx != ctx {
		t.Fatalf("the backend ran under a context other than the caller's")
	}
	if len(f.backend.options) != len(options) || reflect.ValueOf(f.backend.options[0]).Pointer() != reflect.ValueOf(options[0]).Pointer() {
		t.Fatalf("the backend got options %v, want the caller's %v", f.backend.options, options)
	}
}

// TestLazyReadUnopenedWrappersOverrideEveryMethod: until PostgreSQL is
// opened, a wrapper's embedded transaction and a recording query's embedded
// query are nil, so each must answer every method of its interface itself and
// never promote one. Every method is called, with zero arguments (functions
// that return zero values), on unopened ones under a done context, which
// refuses the open: none may panic, and none may reach the backend.
func TestLazyReadUnopenedWrappersOverrideEveryMethod(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	unopened := func() *wrappedTransaction {
		return &wrappedTransaction{pg: &pgRead{backend: f.backend, ctx: ctx}, engine: &lazyServingEngine{}, ctx: ctx, declined: true}
	}

	for _, tc := range []struct {
		iface  reflect.Type
		target func() any
	}{
		{reflect.TypeOf((*graph.Transaction)(nil)).Elem(), func() any { return unopened() }},
		{reflect.TypeOf((*graph.NodeQuery)(nil)).Elem(), func() any { return unopened().Nodes() }},
		{reflect.TypeOf((*graph.RelationshipQuery)(nil)).Elem(), func() any { return unopened().Relationships() }},
	} {
		for i := 0; i < tc.iface.NumMethod(); i++ {
			name := tc.iface.Method(i).Name
			t.Run(tc.iface.Name()+"."+name, func(t *testing.T) {
				method := reflect.ValueOf(tc.target()).MethodByName(name)
				args := make([]reflect.Value, 0, method.Type().NumIn())
				for j := 0; j < method.Type().NumIn(); j++ {
					if method.Type().IsVariadic() && j == method.Type().NumIn()-1 {
						break
					}
					args = append(args, zeroArgument(method.Type().In(j)))
				}
				if recovered := writePathPanicValueOf(func() { method.Call(args) }); recovered != nil {
					t.Fatalf("%s panicked on an unopened wrapper: %v", name, recovered)
				}
			})
		}
	}
	if f.backend.calls != 0 {
		t.Fatalf("backend ReadTransaction called %d times under a done context, want 0", f.backend.calls)
	}
}

// promotedOnly embeds graph.Transaction and declares one method of its own:
// the negative control of TestWrappersOverrideEveryMethod.
type promotedOnly struct {
	graph.Transaction
}

func (*promotedOnly) Commit() error { return nil }

// methodsNotDeclared lists the methods of iface that typ, a pointer type,
// does not declare itself: the ones promoted from an embedded field. The
// compiler writes a promoted method as a wrapper with no source position
// (runtime.Frame file "<autogenerated>"), where a declared one has the file
// it is written in.
func methodsNotDeclared(iface, typ reflect.Type) []string {
	var promoted []string
	for i := 0; i < iface.NumMethod(); i++ {
		name := iface.Method(i).Name
		method, ok := typ.MethodByName(name)
		if !ok {
			promoted = append(promoted, name+" (missing)")
			continue
		}
		fn := runtime.FuncForPC(method.Func.Pointer())
		if fn == nil {
			promoted = append(promoted, name+" (no function)")
			continue
		}
		if file, _ := fn.FileLine(fn.Entry()); !strings.HasSuffix(file, ".go") {
			promoted = append(promoted, name)
		}
	}
	return promoted
}

// TestWrappersOverrideEveryMethod: every method of graph.Transaction,
// graph.NodeQuery and graph.RelationshipQuery is declared on the wrapper
// that embeds it, none promoted. The embedded interface is nil until
// PostgreSQL is opened (wrappedTransaction's doc), so a promoted method
// panics on its first call; a dawgs that adds a method to one of these
// interfaces fails here, naming the method, when it is vetted. A new method
// gets an override that opens PostgreSQL the way its siblings do (pgTx, or
// the recording query's inner). TestLazyReadUnopenedWrappersOverrideEveryMethod
// calls each method to the same end; this reads the method sets, so it does
// not depend on what a call does. promotedOnly checks the reading itself.
func TestWrappersOverrideEveryMethod(t *testing.T) {
	transaction := reflect.TypeOf((*graph.Transaction)(nil)).Elem()
	if got := methodsNotDeclared(transaction, reflect.TypeOf(&promotedOnly{})); len(got) != transaction.NumMethod()-1 || slices.Contains(got, "Commit") {
		t.Fatalf("promotedOnly: %v reported promoted, want every graph.Transaction method but Commit; the check cannot tell promoted methods apart", got)
	}

	for _, tc := range []struct {
		iface   reflect.Type
		wrapper reflect.Type
	}{
		{transaction, reflect.TypeOf(&wrappedTransaction{})},
		{reflect.TypeOf((*graph.NodeQuery)(nil)).Elem(), reflect.TypeOf(&recordingNodeQuery{})},
		{reflect.TypeOf((*graph.RelationshipQuery)(nil)).Elem(), reflect.TypeOf(&recordingRelationshipQuery{})},
	} {
		if promoted := methodsNotDeclared(tc.iface, tc.wrapper); len(promoted) != 0 {
			t.Errorf("%s promotes %v from its embedded %s, which is nil until PostgreSQL is opened: declare each on the wrapper", tc.wrapper, promoted, tc.iface)
		}
	}
}

// TestLazyReadBindingIsRaceFree: a wrapper is for one goroutine at a time,
// but reads served from memory never wrote it, so sharing one for reads was
// race-free before PostgreSQL was opened lazily. A decline now binds the
// opened transaction (pgTx); that write, and every read of the binding
// (bound), hold pg.mu. Under -race, this fails if any of them touches the
// field directly while another goroutine declines on the same wrapper.
func TestLazyReadBindingIsRaceFree(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()

	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		start := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			<-start
			for i := 0; i < 50; i++ {
				_ = tx.GraphQueryMemoryLimit()
				_ = tx.Nodes()
				_ = tx.Relationships()
			}
		}()
		close(start)
		result := tx.Query("declined", nil)
		result.Close()
		<-done
		if got := tx.GraphQueryMemoryLimit(); got != f.inner.GraphQueryMemoryLimit() {
			t.Fatalf("GraphQueryMemoryLimit() after the open = %v, want the backend transaction's %v", got, f.inner.GraphQueryMemoryLimit())
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}
	if f.backend.calls != 1 {
		t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
	}
}

// zeroArgument is the zero value of typ, except that a function is one
// returning its own results' zero values.
func zeroArgument(typ reflect.Type) reflect.Value {
	if typ.Kind() != reflect.Func {
		return reflect.Zero(typ)
	}
	return reflect.MakeFunc(typ, func([]reflect.Value) []reflect.Value {
		results := make([]reflect.Value, typ.NumOut())
		for i := range results {
			results[i] = reflect.Zero(typ.Out(i))
		}
		return results
	})
}

// replayNodeQuery is a backend node query that logs every call it gets, in
// order, and keeps what each builder call was handed the way dawgs does: a
// Filterf provider is called at the call, and criteria are deep-copied then.
// Count and Fetch answer.
type replayNodeQuery struct {
	graph.NodeQuery

	calls   []string
	filters []graph.Criteria
	orders  [][]graph.Criteria
}

func (q *replayNodeQuery) Filter(criteria graph.Criteria) graph.NodeQuery {
	q.calls = append(q.calls, "Filter")
	q.filters = append(q.filters, cypher.Copy(criteria))
	return q
}

func (q *replayNodeQuery) Filterf(provider graph.CriteriaProvider) graph.NodeQuery {
	q.calls = append(q.calls, "Filterf")
	q.filters = append(q.filters, cypher.Copy(provider()))
	return q
}

func (q *replayNodeQuery) OrderBy(criteria ...graph.Criteria) graph.NodeQuery {
	q.calls = append(q.calls, "OrderBy")
	q.orders = append(q.orders, copyEach(criteria))
	return q
}

func (q *replayNodeQuery) Offset(skip int) graph.NodeQuery {
	q.calls = append(q.calls, fmt.Sprintf("Offset(%d)", skip))
	return q
}

func (q *replayNodeQuery) Limit(limit int) graph.NodeQuery {
	q.calls = append(q.calls, fmt.Sprintf("Limit(%d)", limit))
	return q
}

func (q *replayNodeQuery) Count() (int64, error) {
	q.calls = append(q.calls, "Count")
	return 11, nil
}

func (q *replayNodeQuery) Fetch(func(graph.Cursor[*graph.Node]) error, ...graph.Criteria) error {
	q.calls = append(q.calls, "Fetch")
	return nil
}

// copyEach is cypher.Copy of each of criteria, as dawgs' builder copies an
// order's items.
func copyEach(criteria []graph.Criteria) []graph.Criteria {
	copied := make([]graph.Criteria, len(criteria))
	for i, item := range criteria {
		copied[i] = cypher.Copy(item)
	}
	return copied
}

// replayRelationshipQuery is replayNodeQuery's relationship counterpart.
type replayRelationshipQuery struct {
	graph.RelationshipQuery

	filters []graph.Criteria
	orders  [][]graph.Criteria
}

func (q *replayRelationshipQuery) Filter(criteria graph.Criteria) graph.RelationshipQuery {
	q.filters = append(q.filters, cypher.Copy(criteria))
	return q
}

func (q *replayRelationshipQuery) Filterf(provider graph.CriteriaProvider) graph.RelationshipQuery {
	q.filters = append(q.filters, cypher.Copy(provider()))
	return q
}

func (q *replayRelationshipQuery) OrderBy(criteria ...graph.Criteria) graph.RelationshipQuery {
	q.orders = append(q.orders, copyEach(criteria))
	return q
}

func (q *replayRelationshipQuery) Count() (int64, error) { return 11, nil }

// specRecordingEngine declines everything, recording the kinds of every
// node or relationship count it is offered.
type specRecordingEngine struct {
	servingEngine
	offered []graph.Kinds
}

func (e *specRecordingEngine) TryCypher(context.Context, graph.Transaction, string, map[string]any) (graph.Result, bool) {
	return nil, false
}

func (e *specRecordingEngine) TryNodeCount(_ context.Context, spec recognize.NodeSpec) (int64, bool) {
	e.offered = append(e.offered, spec.ConstraintKinds())
	return 0, false
}

func (e *specRecordingEngine) TryRelCount(_ context.Context, spec recognize.RelSpec) (int64, bool) {
	e.offered = append(e.offered, spec.EdgeKinds)
	return 0, false
}

// matcherKinds is the kinds of a *cypher.KindMatcher criteria, nil for any
// other.
func matcherKinds(criteria graph.Criteria) graph.Kinds {
	if matcher, ok := criteria.(*cypher.KindMatcher); ok {
		return matcher.Kinds
	}
	return nil
}

// TestLazyReadReplaysTheQueryAsBuilt: dawgs takes what a builder call is
// given at the call -- Filterf calls its provider, and every criteria is
// deep-copied -- so a builder query must hand the backend the query as it
// stood at each call, whatever the caller changes before the call that runs
// it, and the engine must be offered that same query, so the two cannot
// answer different questions. That holds for a query made before PostgreSQL
// is open, whose calls are replayed, and for one made after (bound), whose
// calls reach the backend at once; for node and relationship queries; and for
// a Filterf provider that returns something else when called again.
func TestLazyReadReplaysTheQueryAsBuilt(t *testing.T) {
	user, mutated := graph.StringKind("User"), graph.StringKind("Mutated")

	// changing is a Filterf provider whose answer changes on every call but
	// the first, and once its kind is set to mutated.
	changing := func(kind *graph.Kind) graph.CriteriaProvider {
		calls := 0
		return func() graph.Criteria {
			if calls++; calls > 1 {
				return query.Kind(query.Node(), mutated)
			}
			return query.Kind(query.Node(), *kind)
		}
	}
	changingRel := func(kind *graph.Kind) graph.CriteriaProvider {
		calls := 0
		return func() graph.Criteria {
			if calls++; calls > 1 {
				return query.Kind(query.Relationship(), mutated)
			}
			return query.Kind(query.Relationship(), *kind)
		}
	}

	cases := []struct {
		name string
		// build makes the builder calls, then changes what they were given,
		// and returns the call that runs the query.
		build func(tx graph.Transaction) (terminal func() error)
		// offered: the terminal call offers the engine the query first.
		offered bool
		// nodeFilter, relFilter and order name what the backend must have
		// been handed as it stood at the builder call.
		nodeFilter, relFilter, nodeOrder, relOrder bool
	}{
		{
			name: "node Filter, the criteria change, a declined Count",
			build: func(tx graph.Transaction) func() error {
				criteria := query.Kind(query.Node(), user)
				q := tx.Nodes().Filter(criteria)
				criteria.Kinds[0] = mutated
				return func() error { _, err := q.Count(); return err }
			},
			offered: true, nodeFilter: true,
		},
		{
			name: "node Filterf, the provider changes, a declined Count",
			build: func(tx graph.Transaction) func() error {
				kind := user
				q := tx.Nodes().Filterf(changing(&kind))
				kind = mutated
				return func() error { _, err := q.Count(); return err }
			},
			offered: true, nodeFilter: true,
		},
		{
			name: "node Filterf, the criteria it returned change, a declined Count",
			build: func(tx graph.Transaction) func() error {
				criteria := query.Kind(query.Node(), user)
				q := tx.Nodes().Filterf(func() graph.Criteria { return criteria })
				criteria.Kinds[0] = mutated
				return func() error { _, err := q.Count(); return err }
			},
			offered: true, nodeFilter: true,
		},
		{
			name: "node Filter and OrderBy, both change, Fetch",
			build: func(tx graph.Transaction) func() error {
				criteria := query.Kind(query.Node(), user)
				order := query.Order(query.NodeID(), query.Ascending())
				q := tx.Nodes().Filter(criteria).OrderBy(order)
				criteria.Kinds[0] = mutated
				order.Ascending = false
				return func() error { return q.Fetch(func(graph.Cursor[*graph.Node]) error { return nil }) }
			},
			nodeFilter: true, nodeOrder: true,
		},
		{
			name: "node Filterf, the provider changes, Fetch",
			build: func(tx graph.Transaction) func() error {
				kind := user
				q := tx.Nodes().Filterf(changing(&kind))
				kind = mutated
				return func() error { return q.Fetch(func(graph.Cursor[*graph.Node]) error { return nil }) }
			},
			nodeFilter: true,
		},
		{
			name: "relationship Filter, the criteria change, a declined Count",
			build: func(tx graph.Transaction) func() error {
				criteria := query.Kind(query.Relationship(), user)
				q := tx.Relationships().Filter(criteria)
				criteria.Kinds[0] = mutated
				return func() error { _, err := q.Count(); return err }
			},
			offered: true, relFilter: true,
		},
		{
			name: "relationship Filterf, the provider changes, a declined Count",
			build: func(tx graph.Transaction) func() error {
				kind := user
				q := tx.Relationships().Filterf(changingRel(&kind))
				kind = mutated
				return func() error { _, err := q.Count(); return err }
			},
			offered: true, relFilter: true,
		},
		{
			name: "relationship Filterf, the criteria it returned change, a declined Count",
			build: func(tx graph.Transaction) func() error {
				criteria := query.Kind(query.Relationship(), user)
				q := tx.Relationships().Filterf(func() graph.Criteria { return criteria })
				criteria.Kinds[0] = mutated
				return func() error { _, err := q.Count(); return err }
			},
			offered: true, relFilter: true,
		},
		{
			name: "relationship Filter and OrderBy, both change, an ordered Count",
			build: func(tx graph.Transaction) func() error {
				criteria := query.Kind(query.Relationship(), user)
				order := query.Order(query.RelationshipID(), query.Ascending())
				q := tx.Relationships().Filter(criteria).OrderBy(order)
				criteria.Kinds[0] = mutated
				order.Ascending = false
				return func() error { _, err := q.Count(); return err }
			},
			relFilter: true, relOrder: true,
		},
	}

	for _, bound := range []bool{false, true} {
		for _, tc := range cases {
			name := "before PostgreSQL is open, " + tc.name
			if bound {
				name = "after PostgreSQL is open, " + tc.name
			}
			t.Run(name, func(t *testing.T) {
				noGoroutineLeak(t)
				f := newLazyFixture()
				nodes, rels := &replayNodeQuery{}, &replayRelationshipQuery{}
				f.inner.nodesReturn, f.inner.relationshipsReturn = nodes, rels
				eng := &specRecordingEngine{}
				f.d.servingOverride = eng

				if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
					if bound {
						_ = tx.Query("MATCH (n) RETURN n", nil)
					}
					return tc.build(tx)()
				}); err != nil {
					t.Fatalf("ReadTransaction: %v", err)
				}

				check := func(what string, filters []graph.Criteria) {
					t.Helper()
					if len(filters) != 1 || !reflect.DeepEqual(matcherKinds(filters[0]), graph.Kinds{user}) {
						t.Fatalf("PostgreSQL's %s query was handed %d filters, the first of kinds %v, want one, of kind %s as it stood at the builder call", what, len(filters), firstKinds(filters), user)
					}
				}
				checkOrder := func(what string, orders [][]graph.Criteria) {
					t.Helper()
					if len(orders) != 1 || len(orders[0]) != 1 {
						t.Fatalf("PostgreSQL's %s query was handed orders %v, want one", what, orders)
					}
					if item, ok := orders[0][0].(*cypher.SortItem); !ok || !item.Ascending {
						t.Fatalf("PostgreSQL's %s query was handed order %#v, want the ascending sort as it stood at the builder call", what, orders[0][0])
					}
				}
				if tc.nodeFilter {
					check("node", nodes.filters)
				}
				if tc.relFilter {
					check("relationship", rels.filters)
				}
				if tc.nodeOrder {
					checkOrder("node", nodes.orders)
				}
				if tc.relOrder {
					checkOrder("relationship", rels.orders)
				}
				if tc.offered && (len(eng.offered) != 1 || !reflect.DeepEqual(eng.offered[0], graph.Kinds{user})) {
					t.Fatalf("the engine was offered %v, want kind %s, what PostgreSQL was handed", eng.offered, user)
				}
			})
		}
	}
}

// TestLazyReadReplaysInCallOrder: the recorded builder calls reach the
// backend's query in the order they were made, before the call that needed
// PostgreSQL.
func TestLazyReadReplaysInCallOrder(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	backendQuery := &replayNodeQuery{}
	f.inner.nodesReturn = backendQuery

	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		_, err := tx.Nodes().Limit(2).Filter(servedKind()).OrderBy(query.NodeID()).Filterf(servedKind).Offset(1).Count()
		return err
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}
	want := []string{"Limit(2)", "Filter", "OrderBy", "Filterf", "Offset(1)", "Count"}
	if !reflect.DeepEqual(backendQuery.calls, want) {
		t.Fatalf("backend query got %v, want %v", backendQuery.calls, want)
	}
}

// TestLazyReadDelegatePanicInARetriedInvocation: a delegate that panics when
// the backend invokes it again panics through ReadTransaction with its own
// value, and the backend closes its transaction without committing.
func TestLazyReadDelegatePanicInARetriedInvocation(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	f.backend.retries = 1
	delegateBug := errors.New("delegate bug on retry")

	invocations := 0
	recovered := writePathPanicValueOf(func() {
		_ = f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
			invocations++
			if invocations == 1 {
				_ = tx.Query("MATCH (n) RETURN n", nil)
				return errors.New("serialization failure")
			}
			panic(delegateBug)
		})
	})

	if recovered != delegateBug {
		t.Fatalf("recovered %v, want the retried delegate's own panic value", recovered)
	}
	if invocations != 2 || f.backend.calls != 1 || f.backend.closes != 1 || f.backend.commits != 0 {
		t.Fatalf("invocations = %d, backend calls = %d, closes = %d, commits = %d, want 2, 1, 1, 0", invocations, f.backend.calls, f.backend.closes, f.backend.commits)
	}
}

// goexitPGBackend calls runtime.Goexit in ReadTransaction, before or after
// running its delegate.
type goexitPGBackend struct {
	pgBackend
	tx            graph.Transaction
	afterDelegate bool
}

func (b *goexitPGBackend) ReadTransaction(_ context.Context, txDelegate graph.TransactionDelegate, _ ...graph.TransactionOption) error {
	if b.afterDelegate {
		_ = txDelegate(b.tx)
	}
	runtime.Goexit()
	return nil
}

// TestLazyReadBackendGoexitEndsTheCallersGoroutine: a backend that calls
// runtime.Goexit, on the goroutine it now runs on, ends the caller's goroutine
// as it did when it ran there, with the call's deferred work done and nothing
// left running.
func TestLazyReadBackendGoexitEndsTheCallersGoroutine(t *testing.T) {
	for _, afterDelegate := range []bool{false, true} {
		t.Run(fmt.Sprintf("after the delegate: %v", afterDelegate), func(t *testing.T) {
			noGoroutineLeak(t)
			f := newLazyFixture()
			f.d.pgOverride = &goexitPGBackend{tx: f.inner, afterDelegate: afterDelegate}
			var logs bytes.Buffer
			f.d.log = slog.New(slog.NewTextHandler(&logs, nil))

			returned, done := false, make(chan struct{})
			go func() {
				defer close(done)
				_ = f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
					_, err := tx.CreateNode(graph.NewProperties(), graph.StringKind("User"))
					return err
				})
				returned = true
			}()
			<-done

			if returned {
				t.Fatalf("ReadTransaction returned; the backend's Goexit must end the caller's goroutine")
			}
			if got := logs.String(); !strings.Contains(got, "PostgreSQL read transaction called runtime.Goexit") || !strings.Contains(got, "goexitPGBackend") || strings.Contains(got, "panicked") {
				t.Fatalf("want an Error log naming the Goexit, with its stack, and no panic, got:\n%s", got)
			}
			if wantApplied := uint64(0); afterDelegate {
				if got := f.eng.ApplyCount(); got != 1 {
					t.Fatalf("ApplyCount = %d, want 1: the write before the Goexit never reached the engine", got)
				}
			} else if got := f.eng.ApplyCount(); got != wantApplied {
				t.Fatalf("ApplyCount = %d, want %d: nothing was written", got, wantApplied)
			}
		})
	}
}

// TestLazyReadDelegateRecoveringAnOpenPanic: a delegate that recovers the
// backend's panic from the call that opened it carries on, every later call
// that needs PostgreSQL fails with errNoReadTransaction, and so does
// ReadTransaction.
func TestLazyReadDelegateRecoveringAnOpenPanic(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	f.d.pgOverride = &panickingPGBackend{}

	var recovered any
	var later error
	err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		recovered = writePathPanicValueOf(func() { _ = tx.Query("MATCH (n) RETURN n", nil) })
		later = tx.Query("MATCH (m) RETURN m", nil).Error()
		if got := tx.Query("served 1", nil); got != f.served1 {
			t.Fatalf("Query = %v, want the engine's answer", got)
		}
		return nil
	})

	if recovered != driverPanicValue {
		t.Fatalf("recovered %v, want the backend's own panic %q", recovered, driverPanicValue)
	}
	if later != errNoReadTransaction || err != errNoReadTransaction {
		t.Fatalf("later call = %v, ReadTransaction = %v, want errNoReadTransaction from both", later, err)
	}
}

// TestLazyReadRefusedOpenIsTheResult: a delegate that swallows the done
// context's refusal still gets that error from ReadTransaction, as it did
// when the backend opened, and failed, first.
func TestLazyReadRefusedOpenIsTheResult(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := f.d.ReadTransaction(ctx, func(tx graph.Transaction) error {
		_ = tx.Query("MATCH (n) RETURN n", nil)
		return nil
	})
	if !errors.Is(err, context.Canceled) || f.backend.calls != 0 {
		t.Fatalf("ReadTransaction = %v with %d backend calls, want the context's error and none", err, f.backend.calls)
	}
}

// TestLazyReadConcurrentOpensShareOneBackend: wrappers are for one goroutine
// at a time, but two goroutines that both need PostgreSQL at once still get
// one backend transaction between them, which the call releases.
func TestLazyReadConcurrentOpensShareOneBackend(t *testing.T) {
	noGoroutineLeak(t)
	f := newLazyFixture()
	f.inner.queryResult = graph.NewErrorResult(nil)

	if err := f.d.ReadTransaction(context.Background(), func(tx graph.Transaction) error {
		read := tx.(*wrappedTransaction).pg
		start := make(chan struct{})
		opened := make(chan graph.Transaction, 2)
		for i := 0; i < 2; i++ {
			go func() {
				<-start
				backendTx, _ := read.open()
				opened <- backendTx
			}()
		}
		close(start)
		if first, second := <-opened, <-opened; first == nil || first != second {
			t.Fatalf("concurrent opens got %v and %v, want the one backend transaction", first, second)
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction: %v", err)
	}
	if f.backend.calls != 1 {
		t.Fatalf("backend ReadTransaction called %d times, want 1", f.backend.calls)
	}
}

// firstKinds is matcherKinds of the first of filters, nil if there is none.
func firstKinds(filters []graph.Criteria) graph.Kinds {
	if len(filters) == 0 {
		return nil
	}
	return matcherKinds(filters[0])
}
