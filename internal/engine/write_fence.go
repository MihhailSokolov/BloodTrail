// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// The write fence.
//
// Everything that brings the replica up to date after a write -- Apply's
// read-back, a fallback's load -- reads PostgreSQL's committed state, so it
// is right only once PostgreSQL has finished with the write. A write call
// that ended in PostgreSQL's own answer has that property. One that ended in
// an error of the client's does not: when a context is cancelled or a
// connection is lost, pgx gives the connection up and returns at once, while
// the server may still be running the statement it had received, and may
// commit it later. A snapshot taken before that commit misses the write, and
// nothing would ever read it again: the change log is spent, the watermark
// counter it bumped is accounted for, and a snapshot file saved from such a
// replica is stamped as matching PostgreSQL.
//
// So the driver marks such a write's scope (WriteScope.NoteOutcomeUnknown),
// and Apply holds a marked scope back until no transaction is left that
// could be the abandoned one (fenceWrite). Nothing on the client side knows
// which server process that is, so the fence asks the server: pg_locks and
// pg_stat_activity show every transaction that is running a statement and
// what it has locked. It takes no lock itself and waits for the transactions
// it saw, not for a quiet database, so other writers cannot starve it.
//
// It relies on one property of pgx: a connection that failed is never used
// again (PgConn.asyncClose), so the abandoned process had received at most
// one more statement -- a flush that commits by itself, or a COMMIT. A
// process that is idle, in a transaction or out of one, therefore has
// nothing of it left to commit.
//
// What it cannot see is a statement the server has not begun to read yet.
// writeFenceSettle is the time it allows for one still on its way.

const (
	// writeFenceSettle is how long after a write call failed the fence takes
	// its first look: time for a statement already sent to reach its server
	// process and be started, one lost packet's retransmission (200 ms on
	// Linux) included.
	writeFenceSettle = 250 * time.Millisecond

	// writeFenceBound is how long the fence holds the writing caller before
	// the replica stops serving and a background goroutine takes the wait
	// over (deferWrite). An abandoned statement normally ends within
	// milliseconds, since pgx also asks the server to cancel it.
	writeFenceBound = 5 * time.Second

	// writeFenceShutdownGrace replaces that bound once the engine is
	// stopping, and bounds how long a shutdown save waits for the writes
	// still open (AwaitOpenWrites): well inside Driver.Close's own bound on
	// the save, so the save still has time to run.
	writeFenceShutdownGrace = 2 * time.Second

	// writeFencePollMin and writeFencePollMax bound the time between two
	// looks, which doubles from one to the other.
	writeFencePollMin = 10 * time.Millisecond
	writeFencePollMax = 200 * time.Millisecond

	// writeFenceMaxFailures is how many looks in a row may fail before the
	// wait gives up: one more than the write path's pool has connections, so
	// connections lost together with the write's own do not count as
	// PostgreSQL being unreachable.
	writeFenceMaxFailures = writePathPoolConns + 1

	// writeFenceClockSlack is added to a write's age when it is compared with
	// a statement's, which the server measures by its own clock.
	writeFenceClockSlack = time.Second
)

// writeFences is the engine's record of the writes whose fence has not been
// confirmed.
type writeFences struct {
	mu sync.Mutex

	// deferred are the scopes deferWrite holds back, and confirmed is closed
	// when the last of them has been applied; nil while there is none.
	// confirming is set while confirmDeferredWrites runs.
	deferred   []*WriteScope
	confirmed  chan struct{}
	confirming bool

	// orphansGone is set once the writes a previous process may have left
	// behind have ended (awaitOrphanedWrites).
	orphansGone atomic.Bool

	// bound overrides writeFenceBound when positive. Only a test sets it.
	bound time.Duration

	// looks counts the looks taken, for tests: an ordinary write takes none.
	looks atomic.Uint64
}

// fenceWrite holds a write whose outcome is unknown back until PostgreSQL has
// finished with it, and reports whether Apply may go on. It is one check for
// every other write, and for an engine that keeps no replica.
//
// The wait does not follow ctx's cancellation, which is usually what made the
// outcome unknown. When it ends without an answer -- the bound passed,
// PostgreSQL is unreachable, the engine is stopping -- the scope is handed to
// deferWrite and must not be applied now.
func (e *Engine) fenceWrite(ctx context.Context, scope *WriteScope) bool {
	if scope == nil {
		return true
	}
	failedAt, unknown := scope.OutcomeUnknown()
	if !unknown || e.pool == nil || !e.cfg.Enabled || e.dialectOff() {
		return true
	}

	bound := writeFenceBound
	if e.fences.bound > 0 {
		bound = e.fences.bound
	}
	waitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
	defer cancel()
	defer context.AfterFunc(e.bgCtx, func() { time.AfterFunc(writeFenceShutdownGrace, cancel) })()

	err := sleepContext(waitCtx, writeFenceSettle-time.Since(failedAt))
	if err == nil {
		err = e.awaitWriters(waitCtx, scope.age)
	}
	if err != nil {
		e.deferWrite(ctx, scope, err)
		return false
	}
	scope.outcomeSettled()
	return true
}

// deferWrite takes over a write whose fence was not confirmed: the replica
// stops serving, since the write may commit any moment without reaching it,
// and nothing that could make it serve again happens before the write has
// been applied. Its watermark counter stays unresolved, so no snapshot file
// is saved; a load that is running is not adopted, because the epoch moved;
// and none begins, because the scope is on the deferred list
// (epochForLoad reads the two in the opposite order). The scope is then
// applied by confirmDeferredWrites -- unless the engine is stopping, when it
// stays deferred and the next process's own load starts afresh.
func (e *Engine) deferWrite(ctx context.Context, scope *WriteScope, cause error) {
	// The load that follows reads everything, so the keys are not needed any
	// more, and a database that stays unreachable must not pile them up.
	scope.replaceChangesWithFallback(fmt.Sprintf("a write's outcome became known only after the fence gave up: %v", cause))

	e.applyMu.Lock()
	defer e.applyMu.Unlock()

	e.fences.mu.Lock()
	e.fences.deferred = append(e.fences.deferred, scope)
	if e.fences.confirmed == nil {
		e.fences.confirmed = make(chan struct{})
	}
	start := !e.fences.confirming && e.bgCtx.Err() == nil
	if start {
		e.fences.confirming = true
	}
	e.fences.mu.Unlock()

	e.applyEpoch.Add(1)
	e.withdrawCleanPoints()
	if e.state.CompareAndSwap(stateServing, stateFallback) {
		e.cfg.Log.WarnContext(ctx, "bloodtrail: fallback entered",
			slog.String("reason", fmt.Sprintf("a write failed with its outcome unknown, and PostgreSQL has not finished with it: %v", cause)))
	}
	if start {
		go e.confirmDeferredWrites()
	}
}

// confirmDeferredWrites waits for the deferred writes' transactions to end
// and then applies the writes, whose fallback starts the recovery load. It
// ends when none is left or the engine stops.
func (e *Engine) confirmDeferredWrites() {
	backoff := fallbackRetryInterval
	for {
		e.fences.mu.Lock()
		scopes := e.fences.deferred[:len(e.fences.deferred):len(e.fences.deferred)]
		if len(scopes) == 0 {
			e.fences.confirming = false
			close(e.fences.confirmed)
			e.fences.confirmed = nil
			e.fences.mu.Unlock()
			return
		}
		e.fences.mu.Unlock()

		oldest := scopes[0]
		for _, scope := range scopes {
			if scope.age() > oldest.age() {
				oldest = scope
			}
		}
		if err := e.awaitWriters(e.bgCtx, oldest.age); err != nil {
			e.cfg.Log.DebugContext(e.bgCtx, "bloodtrail: could not confirm that PostgreSQL has finished with a failed write", slog.Any("error", err))
			if sleepContext(e.bgCtx, backoff) != nil {
				return
			}
			_, backoff = fallbackRetryDelay(false, backoff)
			continue
		}
		backoff = fallbackRetryInterval

		for _, scope := range scopes {
			scope.outcomeSettled()
			e.Apply(e.bgCtx, scope)
		}
		e.fences.mu.Lock()
		e.fences.deferred = e.fences.deferred[len(scopes):]
		e.fences.mu.Unlock()
	}
}

// epochForLoad returns the apply epoch a load that begins now is adopted by
// (adoptRebuiltView), once no write is deferred and the writes of a previous
// process have ended: a load that began earlier could miss them. deferWrite
// lists its scope before it moves the epoch and this reads the epoch before
// the list, so a write deferred in between is either seen here or refuses
// the adoption.
func (e *Engine) epochForLoad(ctx context.Context) (uint64, error) {
	if err := e.awaitOrphanedWrites(ctx); err != nil {
		return 0, err
	}
	for {
		epoch := e.applyEpoch.Load()
		e.fences.mu.Lock()
		confirmed := e.fences.confirmed
		e.fences.mu.Unlock()
		if confirmed == nil {
			return epoch, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-confirmed:
		}
	}
}

// awaitOrphanedWrites waits, once per engine and before its first load, for
// the transactions that are writing the graph at that moment. A process that
// was killed, or that stopped with a write's outcome unknown, leaves its last
// statement running on the server, where it can commit after this process has
// loaded the graph; no Apply of this process would ever read it back. (A
// snapshot file needs no such wait: the orphan's watermark counter is already
// past the file's.)
//
// A catalog query PostgreSQL itself refuses is logged and not waited for:
// that will not change, and the replica must still be able to load.
func (e *Engine) awaitOrphanedWrites(ctx context.Context) error {
	if e.pool == nil || e.fences.orphansGone.Load() {
		return nil
	}
	// The wait has no bound, so a longer one says why nothing is served yet.
	defer time.AfterFunc(writeFenceSettle, func() {
		e.cfg.Log.InfoContext(ctx, "bloodtrail: the first load waits for a write PostgreSQL is still running",
			slog.String("consequence", "PostgreSQL answers every query until that write has ended and the graph is loaded"))
	}).Stop()
	if err := e.awaitWriters(ctx, nil); err != nil {
		var refused *pgconn.PgError
		if !errors.As(err, &refused) {
			return fmt.Errorf("engine: wait for the writes of a previous process: %w", err)
		}
		e.cfg.Log.WarnContext(ctx, "bloodtrail: cannot tell whether a previous process left a write running",
			slog.String("consequence", "a write that commits after this load began is missing from the replica until the next one"),
			slog.Any("error", err))
	}
	e.fences.orphansGone.Store(true)
	return nil
}

// AwaitOpenWrites gives the writes still open when the engine is stopped a
// moment to settle: a shutdown cancels them, which leaves their outcome
// unknown and their watermark counters unresolved until the fence has
// confirmed them, and the save that follows (SaveSnapshot) is refused while
// any counter is. It returns at once when nothing is open or no file would be
// saved, and gives up on a write that was deferred.
func (e *Engine) AwaitOpenWrites(ctx context.Context) {
	if !e.cfg.Enabled || e.cfg.SnapshotDir == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, writeFenceShutdownGrace)
	defer cancel()
	for e.inflightBumps.Load() > 0 {
		e.fences.mu.Lock()
		deferred := len(e.fences.deferred) > 0
		e.fences.mu.Unlock()
		if deferred || sleepContext(ctx, writeFencePollMin) != nil {
			return
		}
	}
}

// awaitWriters looks at the transactions running in the database and returns
// once none of those the first look saw could still commit a write
// (serverTransaction.mayCommit). age is how long ago the write in question
// began, asked anew at every look; nil asks for the writers of any age.
func (e *Engine) awaitWriters(ctx context.Context, age func() time.Duration) error {
	var (
		// waiting holds the transactions still waited for, and whether the
		// last look found each only reading.
		waiting  map[serverTransactionKey]bool
		looked   bool
		failures int
		poll     = writeFencePollMin
	)
	for {
		transactions, err := e.lookAtTransactions(ctx)
		if err != nil {
			if failures++; failures >= writeFenceMaxFailures || ctx.Err() != nil {
				return err
			}
		} else {
			failures = 0
			still := make(map[serverTransactionKey]bool)
			for _, tx := range transactions {
				onlyRead, known := waiting[tx.key]
				if looked && !known || !tx.mayCommit(age) {
					continue
				}
				// Two looks in a row: a writing statement takes the locks of
				// the tables it reads and of the one it writes one after the
				// other.
				if tx.onlyReads && onlyRead {
					continue
				}
				still[tx.key] = tx.onlyReads
			}
			waiting, looked = still, true
			if len(waiting) == 0 {
				return nil
			}
		}
		if err := sleepContext(ctx, poll); err != nil {
			return fmt.Errorf("%d transactions may still commit: %w", len(waiting), err)
		}
		poll = min(2*poll, writeFencePollMax)
	}
}

// serverTransactionKey names one transaction of one server process.
type serverTransactionKey struct {
	pid                int32
	virtualTransaction string
}

// serverTransaction is what one look saw of a transaction.
type serverTransaction struct {
	key serverTransactionKey

	// state is pg_stat_activity's, empty when this role may not see it.
	state string

	// statementAge is how long ago its current statement began.
	statementAge time.Duration

	// writes is whether it holds, or waits for, the lock that a statement
	// writing the node or edge table takes. onlyReads is whether it has locked
	// some table and shows no sign of writing those: a statement that has
	// locked nothing yet can still turn out to be a write, since PostgreSQL
	// reads a statement's parameters, which for a large batch takes seconds,
	// before it locks anything.
	writes, onlyReads bool
}

// mayCommit reports whether tx can be the abandoned transaction of a write
// that began age ago: whether it is running a statement that began since.
// With a nil age it reports whether tx is writing the graph.
//
// A transaction whose state is hidden, by another role's ownership or by
// track_activities being off, counts while it holds a writing lock.
func (tx serverTransaction) mayCommit(age func() time.Duration) bool {
	switch {
	case strings.HasPrefix(tx.state, "idle"):
		return false
	case age == nil || tx.state == "" || tx.state == "disabled":
		return tx.writes
	}
	return tx.statementAge <= age()+writeFenceClockSlack
}

// serverTransactionsSQL reads every transaction open in this database but its
// own. A process running one always holds the lock on its own virtual
// transaction id, which is what this starts from.
//
// The locks that count as writing are the one INSERT, UPDATE, DELETE and
// MERGE take and the one TRUNCATE takes. The levels between them belong to
// VACUUM, ANALYZE and index builds, which change no row.
//
// PostgreSQL makes a commit visible before it releases the transaction's
// locks, so a snapshot taken after a transaction is gone from here holds what
// it wrote.
const serverTransactionsSQL = `
with graph_table as materialized (
	select t.oid from (values (to_regclass('node')::oid), (to_regclass('edge')::oid)) as t (oid) where t.oid is not null
	union
	select i.inhrelid from pg_inherits i where i.inhparent in (to_regclass('node')::oid, to_regclass('edge')::oid)
), held as materialized (
	select l.pid, l.virtualtransaction, l.locktype, l.virtualxid, l.relation, l.mode, l.granted
	from pg_locks l
	where l.pid <> pg_backend_pid()
	  and (l.locktype = 'virtualxid'
	    or l.locktype = 'relation' and l.relation >= 16384
	      and l.database = (select d.oid from pg_database d where d.datname = current_database()))
), table_lock as (
	select h.pid,
	       bool_or(h.mode in ('RowExclusiveLock', 'AccessExclusiveLock') and h.relation in (select g.oid from graph_table g)) as writes,
	       bool_and(h.granted) as granted
	from held h
	where h.locktype = 'relation'
	group by h.pid
)
select h.pid, h.virtualtransaction, coalesce(a.state, ''),
       coalesce(extract(epoch from clock_timestamp() - a.query_start), 0)::float8,
       coalesce(l.writes, false),
       coalesce(l.granted and not l.writes, false)
from held h
join pg_stat_activity a on a.pid = h.pid
left join table_lock l on l.pid = h.pid
where h.locktype = 'virtualxid' and h.virtualxid = h.virtualtransaction
  and a.datname = current_database()
  and coalesce(a.backend_type, 'client backend') = 'client backend'`

// lookAtTransactions runs serverTransactionsSQL on the write path's own pool,
// so a caller that still holds a connection of BloodHound's waits for no
// second one of it (writePathPool).
func (e *Engine) lookAtTransactions(ctx context.Context) ([]serverTransaction, error) {
	e.fences.looks.Add(1)
	rows, err := e.writePool.db(e.pool, e.cfg.Log).Query(ctx, serverTransactionsSQL)
	if err != nil {
		return nil, fmt.Errorf("read the open transactions: %w", err)
	}
	defer rows.Close()
	var transactions []serverTransaction
	for rows.Next() {
		var (
			tx      serverTransaction
			seconds float64
		)
		if err := rows.Scan(&tx.key.pid, &tx.key.virtualTransaction, &tx.state, &seconds, &tx.writes, &tx.onlyReads); err != nil {
			return nil, fmt.Errorf("read the open transactions: %w", err)
		}
		tx.statementAge = time.Duration(seconds * float64(time.Second))
		transactions = append(transactions, tx)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the open transactions: %w", err)
	}
	return transactions, nil
}

// sleepContext waits for d, not at all when it is not positive, and returns
// ctx's error when ctx ends first.
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
