// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"
)

// pgRead is the PostgreSQL side of one Driver.ReadTransaction call. The
// backend's ReadTransaction is not called until something first needs
// PostgreSQL (open): a query the engine declines, a write, Raw, a builder
// query the engine does not serve, Commit or WithGraph. A read the engine
// answers whole never calls it, so it pays none of the set-up the backend
// does per transaction -- under dawgs v1.0.2 with traversal limits
// configured, a read and a set_config before the delegate runs and a restore
// after, about half a millisecond -- and holds no connection of its own.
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
// a time. open is guarded all the same (mu), so code that breaks that rule
// can never start a second backend transaction, whose delegate nothing
// would ever release: a second caller waits for the first open and shares
// its transaction, as it shared the one transaction before.
type pgRead struct {
	backend     pgBackend
	ctx         context.Context
	options     []graph.TransactionOption
	memoryLimit size.Size
	log         *slog.Logger

	// mu guards open against a concurrent open, and against finish and
	// abandon (seal), which wait for an open in progress to complete. It
	// also guards the transaction each wrappedTransaction of the call binds
	// (wrappedTransaction.pgTx and bound).
	mu sync.Mutex

	// tx is the backend's transaction once open received it; err is why open
	// could not, returned by every later open. Once the call has returned,
	// err refuses an open that would otherwise start a goroutine nothing
	// waits for (seal).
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
// backend that fails before it runs its delegate (rendering the options,
// acquiring a connection, BEGIN, its own set-up) fails this call with its
// own error, and every later one; one that panics there panics here, with
// its own value.
func (p *pgRead) open() (graph.Transaction, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.openLocked()
}

// openLocked is open for a caller that holds mu (wrappedTransaction.pgTx,
// which binds the result under the same lock).
func (p *pgRead) openLocked() (graph.Transaction, error) {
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
// transaction over and returns whatever it is sent back. A panic, or a
// runtime.Goexit, is logged with its stack here, the only place that stack
// exists: it is raised again on the caller's goroutine
// (backendOutcome.rethrow).
func (p *pgRead) run() {
	var out backendOutcome
	returned := false
	defer func() {
		if !returned {
			recovered := recover()
			out.panicked, out.value = true, recovered
			if recovered == nil {
				// It did not return, yet nothing panicked (a nil panic
				// recovers as a *runtime.PanicNilError): runtime.Goexit.
				p.logger().ErrorContext(applyContext(p.ctx), "bloodtrail: PostgreSQL read transaction called runtime.Goexit",
					slog.String("stack", string(debug.Stack())),
				)
			} else {
				p.logger().ErrorContext(applyContext(p.ctx), "bloodtrail: PostgreSQL read transaction panicked",
					slog.Any("panic", recovered),
					slog.String("stack", string(debug.Stack())),
				)
			}
		}
		p.outcome <- out
	}()
	out.err = p.backend.ReadTransaction(p.ctx, func(tx graph.Transaction) error {
		p.txs <- tx
		return <-p.results
	}, p.options...)
	returned = true
}

// logger is log, or slog.Default() for a pgRead built without one.
func (p *pgRead) logger() *slog.Logger {
	if p.log != nil {
		return p.log
	}
	return slog.Default()
}

// finish ends the call once the delegate Driver.ReadTransaction was given
// returned err, and returns the call's result. If the backend was never
// called, that is err -- unless a call that needed PostgreSQL was refused
// (open's done context), whose error it is then, as when the backend failed
// before running the delegate. Otherwise err is what the backend's delegate
// returns, so the backend commits or rolls back on it as before, and the
// result is what the backend's ReadTransaction returned -- or its panic,
// raised here. A backend that invokes its delegate again (a retry) has the
// delegate run again on the transaction it hands over, through rerun.
func (p *pgRead) finish(err error, rerun func(graph.Transaction) error) error {
	started, refused := p.seal()
	if !started {
		if refused != nil {
			return refused
		}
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
	if started, _ := p.seal(); !started {
		return
	}
	for !p.finished {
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

// seal refuses every open from now on that would call the backend, once any
// open in progress has completed, and reports whether the backend was
// started and, if it was not, the error a refused open returned.
func (p *pgRead) seal() (started bool, refused error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	started, refused = p.started, p.err
	if p.tx == nil && p.err == nil {
		p.err = errReadTransactionEnded
	}
	return started, refused
}
