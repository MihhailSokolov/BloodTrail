// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// A served answer that needs rows from PostgreSQL -- a Cypher row's edge
// properties, a shortest path's nodes and edges -- takes the rest of itself
// from the View it captured. writeQuiet and stillQuiet serve such an answer
// only if no write can have landed in PostgreSQL outside that View while the
// rows were read, which during an upload, with a write open nearly all the
// time, is almost never.
//
// A clean point serves it anyway. At the end of an Apply, under applyMu, the
// writer that called it is blocked in that call, and during an upload that is
// usually the only writer there is: no write is open. That is the instant at
// which the published View holds exactly what PostgreSQL holds. markCleanPoint
// captures it as a PostgreSQL snapshot (pg_export_snapshot, on a connection
// of its own, snapshotExporter), and pairs the snapshot with the View. A
// served read whose captured View is that View reads its rows inside the
// snapshot (readInViewSnapshot, SET TRANSACTION SNAPSHOT), so they describe
// the View's state whatever has committed since, and needs no stillQuiet.
//
// Soundness. The snapshot S is exported first, and only then is the write
// path read: no write open (inflightBumps zero, dirtyGen equal to
// settledDirtyGen, dirtyGen read last), the engine SERVING, the View still
// current. A write W through this driver that committed before S was counted
// open before its first statement (writeQuiet's doc), so before S. Since then
// it can have been retired only by an Apply, which must have finished before
// this one took applyMu -- so its effect is in the View -- or by
// ResolveAbandonedWrite, which is reserved for writes that committed nothing.
// So a write path read as quiet after S means every write in S is in the
// View; and every write in the View was applied, so committed, before this
// Apply ended, so before S. The View and S hold the same state. That is
// stillQuiet's own argument, made at one instant; it rests on the same
// premises ("One writer", ResolveAbandonedWrite's callers).
//
// A pair stays true once made: the View is immutable, and so is what S shows.
// Withdrawing a pair -- rotation, the idle close, the hard cap, a publication
// other than Apply's (withdrawCleanPoints), entering FALLBACK, a refused
// import -- only stops new reads from using it, and ending S's transaction
// only bounds how long PostgreSQL holds it; a read already holding the pair
// either imports S in time or is refused, which is never a wrong answer.
// The answer is linearised at S: every write whose call returned before the
// read began published a View before returning, so it is in the View the
// read captured, and every write that committed after S is still open,
// concurrent with the read.
//
// Everything PostgreSQL or a connection pooler refuses fails closed: an
// export that fails makes no pair, and a snapshot import that fails sends the
// read down writeQuiet's path, which declines while a write is open.

// cleanPointIdleClose, cleanPointHardCap, cleanPointRecheck,
// cleanPointIOBound and cleanPointRetryAfter bound the exporter
// (snapshotExporter). A held snapshot holds back vacuum's horizon and makes a
// REINDEX CONCURRENTLY or CREATE INDEX CONCURRENTLY wait for it, so its
// transaction never outlives its use for long: each Apply ends the previous
// one, one is ended once it has been held cleanPointIdleClose with no write
// open and no Apply running (writeQuiet's path serves then), and none is held
// past cleanPointHardCap whatever is going on. The export is one round trip
// under applyMu, which every write waits on, bounded by cleanPointIOBound;
// the connection it runs on is made before Apply takes applyMu
// (prepareCleanPoint), bounded by cleanPointConnectBound. After a connection
// or an export is refused, none is tried for cleanPointRetryAfter.
const (
	cleanPointIdleClose    = 30 * time.Second
	cleanPointHardCap      = 5 * time.Minute
	cleanPointRecheck      = 5 * time.Second
	cleanPointIOBound      = time.Second
	cleanPointConnectBound = 5 * time.Second
	cleanPointRetryAfter   = 30 * time.Second
)

// errViewSnapshotRefused marks a read that could not start inside its
// clean point's snapshot: PostgreSQL or a connection pooler refused the
// import, or there was no serving pool of its own to run it on. The read
// then takes writeQuiet's path instead.
var errViewSnapshotRefused = errors.New("engine: the clean point's snapshot could not be imported")

// errViewSnapshotGone is the refusal that says the snapshot itself no longer
// exists (snapshotGone), not merely that this read could not reach it.
var errViewSnapshotGone = fmt.Errorf("%w: the snapshot no longer exists", errViewSnapshotRefused)

// snapshotGone reports whether err, from SET TRANSACTION SNAPSHOT, says the
// snapshot no longer exists: its exporting transaction or backend has ended.
// PostgreSQL 18 reports a missing snapshot as SQLSTATE 42704, earlier
// releases as 22023 (which also covers an identifier it cannot parse), and
// 55000 when the snapshot's file outlived its process. Anything else -- a
// connection that failed, a pooler that refuses transactions -- concerns
// the read, not the snapshot.
func snapshotGone(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "42704", "22023", "55000":
		return true
	}
	return false
}

// connectSnapshotExporter opens the exporter's connection. A package-level
// var only as a test seam: production always runs with this value.
var connectSnapshotExporter = pgx.ConnectConfig

// trackSnapshotExporter is called with the engine whose exporter has just
// opened a connection. A test seam, so the fixture every PostgreSQL test
// goes through can close it when the test ends, as it closes the engine's
// pools; production never reassigns it.
var trackSnapshotExporter = func(*Engine) {}

// cleanPoint is a published View and the identifier of a PostgreSQL snapshot
// that holds exactly the state it holds (see the doc above). gen is the
// exporter generation that exported it.
type cleanPoint struct {
	view *snapshot.View
	id   string
	gen  uint64
}

// snapshotExporter is the one connection that holds a clean point's
// snapshot: a transaction at REPEATABLE READ, READ ONLY, that has exported
// its snapshot and stays open, idle, until the next clean point replaces it
// or a bound ends it (cleanPointIdleClose, cleanPointHardCap). It is a
// connection of its own, made from the main pool's configuration, never one
// of BloodHound's pool, the write path's or the serving path's: it is held
// for as long as its snapshot is, and taking it from a pool would shrink
// that pool for as long. Its own statements wait on nothing but PostgreSQL,
// and take no lock on any table.
//
// mu guards every field but ready, and is taken under applyMu
// (markCleanPoint) or on its own (prepareCleanPoint, the timer, a withdrawal's
// release, closeSnapshotExporter); nothing holding it ever waits for applyMu
// (reapCleanPoint only tries it), so the two cannot deadlock. Nothing holding
// it connects to PostgreSQL either: prepareCleanPoint connects between two
// holds.
type snapshotExporter struct {
	mu sync.Mutex

	conn *pgx.Conn
	inTx bool // conn holds an open transaction that exported a snapshot

	// ready is conn != nil, readable without mu: prepareCleanPoint's fast
	// path, on every Apply.
	ready atomic.Bool

	// connecting is set while prepareCleanPoint connects, outside mu, so
	// two Applies never connect at once; exported records that conn has
	// exported a snapshot before (export's failure handling).
	connecting, exported bool

	gen    uint64
	madeAt time.Time
	timer  *time.Timer

	retryAfter time.Time
	lastWarn   time.Time
	closed     bool
}

// CleanPointStats counts what clean points did since the engine started:
// clean points made, snapshots exported but discarded because a write opened
// before the check (Unclean), exports that failed or were refused, served
// answers whose rows were read inside a clean point's snapshot
// (SnapshotReads), those of them that finished while a write was open
// (WriteOpenReads), snapshot imports refused, clean points withdrawn with
// their snapshot released early (Released: withdrawCleanPoint), and exporter
// transactions ended by the idle close or the hard cap.
type CleanPointStats struct {
	Made, Unclean, ExportFailed                  uint64
	SnapshotReads, WriteOpenReads, ImportRefused uint64
	Released, IdleClosed, HardCapped             uint64
	LastExport, LongestExport                    time.Duration
}

// cleanPointCounters is CleanPointStats as the engine keeps it.
type cleanPointCounters struct {
	made, unclean, exportFailed            atomic.Uint64
	snapshotReads, writeOpenReads, refused atomic.Uint64
	released, idleClosed, hardCapped       atomic.Uint64
	lastExport, longestExport              atomic.Int64
}

// CleanPointStats returns the engine's clean-point counters.
func (e *Engine) CleanPointStats() CleanPointStats {
	c := &e.cleanPointCounters
	return CleanPointStats{
		Made:           c.made.Load(),
		Unclean:        c.unclean.Load(),
		ExportFailed:   c.exportFailed.Load(),
		SnapshotReads:  c.snapshotReads.Load(),
		WriteOpenReads: c.writeOpenReads.Load(),
		ImportRefused:  c.refused.Load(),
		Released:       c.released.Load(),
		IdleClosed:     c.idleClosed.Load(),
		HardCapped:     c.hardCapped.Load(),
		LastExport:     time.Duration(c.lastExport.Load()),
		LongestExport:  time.Duration(c.longestExport.Load()),
	}
}

// idleClose and hardCap are the exporter's bounds: cleanPointIdleClose and
// cleanPointHardCap, unless a test shortened them on this engine.
func (e *Engine) idleClose() time.Duration {
	if e.cleanPointIdleClose > 0 {
		return e.cleanPointIdleClose
	}
	return cleanPointIdleClose
}

func (e *Engine) hardCap() time.Duration {
	if e.cleanPointHardCap > 0 {
		return e.cleanPointHardCap
	}
	return cleanPointHardCap
}

// writesQuiet reports whether no write is open: none bumped and unresolved,
// none whose bump failed still unsettled.
//
// settledDirtyGen is read first and dirtyGen last. Both only grow and
// settledDirtyGen never exceeds dirtyGen, so equal values mean that no
// failure was unsettled at any instant between the two reads, the one at
// which inflightBumps was read included. The other way round, a write whose
// bump fails and is abandoned between the reads (ResolveAbandonedWrite
// settles outside applyMu) makes up for one still open, and the two compare
// equal with that write open.
func (e *Engine) writesQuiet() bool {
	settled := e.settledDirtyGen.Load()
	return e.inflightBumps.Load() == 0 && e.dirtyGen.Load() == settled
}

// markCleanPoint makes a clean point for the current View when no write is
// open, and otherwise withdraws a pair whose View is no longer current. It
// must run under applyMu, at the end of an Apply that returns normally with
// the engine SERVING -- Apply's two such returns call it directly. Never
// from a deferred call: an Apply that panics has already retired a write that
// committed and was never applied, so the write path would read as quiet
// while the View lacks that write (fallBackOnApplyPanic).
func (e *Engine) markCleanPoint(ctx context.Context) {
	start := time.Now()
	view := e.snap.Load()
	x := &e.exporter
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return
	}

	if e.pool == nil || !e.cfg.Enabled || e.dialectOff() || view == nil || e.state.Load() != stateServing || !e.writesQuiet() {
		// A write is open: no clean point now. A pair whose View is still
		// current stays (this Apply published nothing); any other serves no
		// read any more, so its snapshot is not held for nothing.
		if cp := e.cleanPair.Load(); cp == nil || cp.view != view {
			e.cleanPair.Store(nil)
			x.endTransaction(ctx)
		}
		return
	}

	e.cleanPair.Store(nil)
	if x.conn == nil {
		// prepareCleanPoint made none before this Apply took applyMu (one
		// is being retried later, or another Apply was making it).
		// Connecting here would hold up every write.
		return
	}
	if e.beforeSnapshotExport != nil {
		e.beforeSnapshotExport()
	}

	ioCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanPointIOBound)
	id, err := x.export(ioCtx)
	cancel()
	if err != nil {
		// A connection that has exported before and fails now has most
		// likely been closed under it (an idle-transaction timeout, a pooler
		// dropping it), so the next Apply connects afresh; one that never
		// exported is being refused outright, so that is backed off.
		if !x.exported {
			x.retryAfter = start.Add(cleanPointRetryAfter)
		}
		x.drop()
		e.cleanPointCounters.exportFailed.Add(1)
		e.logExportFailure(ctx, x, err, time.Now())
		return
	}
	x.exported = true

	if e.afterSnapshotExport != nil {
		e.afterSnapshotExport()
	}
	if !e.writesQuiet() || e.state.Load() != stateServing || e.snap.Load() != view {
		// A write opened between the export and this check: S may hold
		// what the View lacks.
		e.cleanPointCounters.unclean.Add(1)
		x.endTransaction(ctx)
		return
	}

	x.gen++
	x.madeAt = start
	gen := x.gen
	if x.timer != nil {
		x.timer.Stop()
	}
	x.timer = time.AfterFunc(e.idleClose(), func() { e.reapCleanPoint(gen) })
	e.cleanPair.Store(&cleanPoint{view: view, id: id, gen: gen})
	e.cleanPointCounters.made.Add(1)

	took := time.Since(start)
	e.cleanPointCounters.lastExport.Store(int64(took))
	for {
		longest := e.cleanPointCounters.longestExport.Load()
		if int64(took) <= longest || e.cleanPointCounters.longestExport.CompareAndSwap(longest, int64(took)) {
			break
		}
	}
	e.cfg.Log.DebugContext(ctx, "bloodtrail: clean point made", slog.Duration("duration", took))
}

// logExportFailure logs a failed connection or export at now: at Warn at most
// once every cleanPointRetryAfter, whatever succeeded in between, and
// otherwise at Debug. A deployment that refuses exports (a connection pooler
// in statement mode, say), or one whose idle-transaction timeout keeps
// closing the exporter's connection, then says so once every 30 s rather than
// on every Apply. Called with x.mu held.
func (e *Engine) logExportFailure(ctx context.Context, x *snapshotExporter, err error, now time.Time) {
	if !x.lastWarn.IsZero() && now.Sub(x.lastWarn) < cleanPointRetryAfter {
		e.cfg.Log.DebugContext(ctx, "bloodtrail: clean point export failed", slog.Any("error", err))
		return
	}
	x.lastWarn = now
	e.cfg.Log.WarnContext(ctx, "bloodtrail: could not export a PostgreSQL snapshot for served reads",
		slog.Any("error", err),
		slog.String("consequence", "answers that need PostgreSQL's rows decline while a write is open and no snapshot is held; a refused connection or export is retried after 30 s, a lost one at the next Apply; logged at most every 30 s"),
	)
}

// export ends x's previous transaction, if any, begins a new one and exports
// its snapshot, returning the snapshot's identifier: one round trip, the
// statements sent together as one simple query. Called with x.mu held and
// x.conn set; on an error the caller drops the connection, whose state is
// then unknown.
func (x *snapshotExporter) export(ctx context.Context) (string, error) {
	sql := "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT pg_export_snapshot()"
	if x.inTx {
		sql = "COMMIT; " + sql
	}
	x.inTx = false
	results, err := x.conn.PgConn().Exec(ctx, sql).ReadAll()
	if err != nil {
		return "", fmt.Errorf("export a snapshot: %w", err)
	}
	x.inTx = true
	last := results[len(results)-1]
	if len(last.Rows) != 1 || len(last.Rows[0]) != 1 {
		return "", fmt.Errorf("pg_export_snapshot returned %d rows", len(last.Rows))
	}
	id := string(last.Rows[0][0])
	if !validSnapshotID(id) {
		return "", fmt.Errorf("pg_export_snapshot returned %q, not a snapshot identifier", id)
	}
	return id, nil
}

// prepareCleanPoint makes sure the exporter has a connection before Apply
// takes applyMu, so that connecting -- a handshake with PostgreSQL that can
// be slow -- never holds up every other write. It connects only when none is
// open, the engine could use one, no other Apply is connecting, and no
// refusal is being backed off; a connection that fails counts and is logged
// as a failed export, and is backed off like one. The fast path, a
// connection already open, is one atomic load. Never panics: Apply calls it
// before its own recovery is in place, after its write has committed.
func (e *Engine) prepareCleanPoint(ctx context.Context) {
	x := &e.exporter
	if x.ready.Load() || e.pool == nil || !e.cfg.Enabled || e.dialectOff() {
		return
	}
	x.mu.Lock()
	if x.closed || x.conn != nil || x.connecting || time.Now().Before(x.retryAfter) {
		x.mu.Unlock()
		return
	}
	x.connecting = true
	x.mu.Unlock()

	var (
		conn *pgx.Conn
		err  error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				conn, err = nil, fmt.Errorf("connect panicked: %v", r)
			}
		}()
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanPointConnectBound)
		defer cancel()
		// The pool's own BeforeConnect runs first, as it does for every
		// connection the pool opens: BloodHound puts a fresh token into the
		// config there under enable_rds_iam_auth, and the password stored in
		// the pool's config is the one it started with, long expired.
		cfg := e.pool.Config()
		cc := cfg.ConnConfig
		if cfg.BeforeConnect != nil {
			if err = cfg.BeforeConnect(cctx, cc); err != nil {
				return
			}
		}
		cc.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
		conn, err = connectSnapshotExporter(cctx, cc)
	}()

	x.mu.Lock()
	defer x.mu.Unlock()
	x.connecting = false
	switch {
	case err != nil:
		x.retryAfter = time.Now().Add(cleanPointRetryAfter)
		e.cleanPointCounters.exportFailed.Add(1)
		e.logExportFailure(ctx, x, fmt.Errorf("connect: %w", err), time.Now())
	case x.closed:
		cctx, cancel := context.WithTimeout(context.Background(), cleanPointIOBound)
		_ = conn.Close(cctx)
		cancel()
	default:
		x.conn, x.exported = conn, false
		x.ready.Store(true)
		trackSnapshotExporter(e)
	}
}

// validSnapshotID reports whether id has the shape of what pg_export_snapshot
// returns (hex groups and a counter, separated by dashes), and so is safe to
// put into SET TRANSACTION SNAPSHOT's quoted literal, which takes no
// parameter.
func validSnapshotID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if (c < '0' || c > '9') && (c < 'A' || c > 'F') && (c < 'a' || c > 'f') && c != '-' {
			return false
		}
	}
	return true
}

// endTransaction ends x's exported transaction, if one is open, so
// PostgreSQL stops holding its snapshot; a failure drops the connection,
// which ends it too. Called with x.mu held.
func (x *snapshotExporter) endTransaction(ctx context.Context) {
	if x.timer != nil {
		x.timer.Stop()
		x.timer = nil
	}
	if x.conn == nil || !x.inTx {
		return
	}
	ioCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanPointIOBound)
	defer cancel()
	if _, err := x.conn.Exec(ioCtx, "COMMIT"); err != nil {
		x.drop()
		return
	}
	x.inTx = false
}

// drop closes x's connection, ending any transaction on it. Called with x.mu
// held.
func (x *snapshotExporter) drop() {
	if x.timer != nil {
		x.timer.Stop()
		x.timer = nil
	}
	if x.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), cleanPointIOBound)
		_ = x.conn.Close(ctx)
		cancel()
	}
	x.conn, x.inTx, x.exported = nil, false, false
	x.ready.Store(false)
}

// cleanPointReapDecision decides whether an exporter transaction age old is
// ended now and, if not, how long to wait before asking again: at
// hardCap, always; at once, when its snapshot serves no read any more
// (useful false); at idleClose, once no write is open and no Apply is
// running (idle), since writeQuiet's path serves then.
func cleanPointReapDecision(age time.Duration, useful, idle bool, idleClose, hardCap time.Duration) (end bool, wait time.Duration) {
	if age >= hardCap || !useful || (idle && age >= idleClose) {
		return true, 0
	}
	wait = min(cleanPointRecheck, idleClose)
	if age < idleClose {
		wait = idleClose - age
	}
	return false, min(wait, hardCap-age)
}

// reapCleanPoint is the exporter's timer for generation gen: it ends the
// transaction once cleanPointReapDecision says so, withdrawing its pair, and
// otherwise arms itself again.
func (e *Engine) reapCleanPoint(gen uint64) {
	x := &e.exporter
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed || x.gen != gen || !x.inTx {
		return
	}

	// Idle means no write open and no Apply running: an Apply running now
	// makes its own clean point when it ends, and the snapshot is what
	// serves reads until then. applyMu is only tried, never waited for.
	idle, useful := false, true
	if e.applyMu.TryLock() {
		idle = e.writesQuiet()
		cp := e.cleanPair.Load()
		useful = cp != nil && cp.gen == gen && cp.view == e.snap.Load() && e.state.Load() == stateServing
		e.applyMu.Unlock()
	}

	age := time.Since(x.madeAt)
	end, wait := cleanPointReapDecision(age, useful, idle, e.idleClose(), e.hardCap())
	if !end {
		x.timer = time.AfterFunc(wait, func() { e.reapCleanPoint(gen) })
		return
	}
	if cp := e.cleanPair.Load(); cp != nil && cp.gen == gen {
		e.cleanPair.CompareAndSwap(cp, nil)
	}
	if age >= e.hardCap() {
		e.cleanPointCounters.hardCapped.Add(1)
	} else {
		e.cleanPointCounters.idleClosed.Add(1)
	}
	x.endTransaction(e.bgCtx)
}

// closeSnapshotExporter withdraws any clean point and closes the exporter's
// connection for good; later Applies make no clean point. Driver.Close
// reaches it through CloseServeReadPool. Idempotent.
func (e *Engine) closeSnapshotExporter() {
	x := &e.exporter
	x.mu.Lock()
	defer x.mu.Unlock()
	x.closed = true
	e.cleanPair.Store(nil)
	x.drop()
}

// withdrawCleanPoint withdraws cp if it is still the clean point, and has
// PostgreSQL stop holding its snapshot: on a goroutine of its own, since a
// withdrawal can run under applyMu, and ending the transaction is a round
// trip. A clean point made since keeps its snapshot (releaseCleanPoint).
func (e *Engine) withdrawCleanPoint(cp *cleanPoint) {
	if cp != nil && e.cleanPair.CompareAndSwap(cp, nil) {
		e.cleanPointCounters.released.Add(1)
		go e.releaseCleanPoint(cp.gen)
	}
}

// withdrawCleanPoints withdraws whatever clean point there is. A background
// compaction's publication and a reload's adoption call it, and so does
// entering FALLBACK: none makes a clean point, and the View one was paired
// with is no longer the one a read captures. A segment-stack collapse does
// not: it runs inside Apply, whose markCleanPoint follows at once and
// rotates or ends the pair itself, where a withdrawal's release could take
// the exporter first and add a round trip under applyMu; and the snapshot
// file is adopted only while there is no View yet, so no clean point. Correct
// answers never depend on any of this, since a read uses only the pair of the
// very View it captured; it releases the snapshot sooner than the reaper
// would.
func (e *Engine) withdrawCleanPoints() {
	e.withdrawCleanPoint(e.cleanPair.Load())
}

// releaseCleanPoint ends the exporter's transaction for the withdrawn clean
// point of generation gen, unless a newer one has been made since.
func (e *Engine) releaseCleanPoint(gen uint64) {
	x := &e.exporter
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed || x.gen != gen {
		return
	}
	x.endTransaction(e.bgCtx)
}

// cleanPointFor returns the clean point paired with view, or nil: a read may
// use only the snapshot paired with the very View it captured.
func (e *Engine) cleanPointFor(view *snapshot.View) *cleanPoint {
	if cp := e.cleanPair.Load(); cp != nil && cp.view == view {
		return cp
	}
	return nil
}

// readInViewSnapshot runs read on one connection of the serving path's own
// pool, inside a transaction that sees exactly cp's snapshot: REPEATABLE
// READ, READ ONLY, its snapshot imported (SET TRANSACTION SNAPSHOT) as its
// first statement, both sent as one round trip. The rows read therefore
// describe the state cp.view holds.
//
// It returns an error wrapping errViewSnapshotRefused, having run nothing of
// read, when the transaction cannot start: no serving pool of its own (it
// never runs on BloodHound's pool), no connection, or PostgreSQL or a pooler
// refusing the import -- the exporter's transaction has ended, the import
// reached another server, a pooler refuses transactions. Any other error is
// read's, or the commit's.
//
// The connection is held for read's statements, one after another, and
// nothing else: read must not wait for anything while it runs (it reads rows
// by key; naming kinds, which can need another connection of this pool,
// comes after). A connection left inside a transaction by a failure is
// destroyed on release rather than returned to the pool.
func (e *Engine) readInViewSnapshot(ctx context.Context, cp *cleanPoint, read func(db planSafeDB) error) error {
	db := e.servePool()
	if db.pool == nil || db.pool == e.pool {
		return fmt.Errorf("%w: the serving path has no pool of its own", errViewSnapshotRefused)
	}
	conn, err := db.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", errViewSnapshotRefused, err)
	}
	defer conn.Release()
	if e.beforeSnapshotImport != nil {
		if err := e.beforeSnapshotImport(); err != nil {
			return fmt.Errorf("%w: %w", errViewSnapshotRefused, err)
		}
	}

	if _, err := conn.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '"+cp.id+"'"); err != nil {
		rollbackViewSnapshotRead(conn)
		if snapshotGone(err) {
			return fmt.Errorf("%w: %w", errViewSnapshotGone, err)
		}
		return fmt.Errorf("%w: %w", errViewSnapshotRefused, err)
	}
	if err := read(planSafeDB{mode: db.mode, conn: conn.Conn()}); err != nil {
		rollbackViewSnapshotRead(conn)
		return err
	}
	if _, err := conn.Exec(ctx, "COMMIT"); err != nil {
		rollbackViewSnapshotRead(conn)
		return fmt.Errorf("engine: commit a read inside the view's snapshot: %w", err)
	}
	return nil
}

// rollbackViewSnapshotRead ends a failed snapshot read's transaction so its
// connection can go back to the pool; if even that fails, the release
// destroys the connection (it is not idle).
func rollbackViewSnapshotRead(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanPointIOBound)
	defer cancel()
	_, _ = conn.Exec(ctx, "ROLLBACK")
}

// completeFromPostgres reads the rows that complete a served answer over
// snap (read) so that they describe the state snap holds, and reports
// whether it did; on false it has already declined. With a clean point for
// snap (cp), read runs inside its snapshot, whatever writes are open. Without
// one, or if the snapshot's import is refused, it takes writeQuiet's path:
// declined if a write was open when snap was captured, else read on the
// serving pool and checked with stillQuiet.
func (e *Engine) completeFromPostgres(ctx context.Context, quiet writeQuiet, cp *cleanPoint, snap *snapshot.View, read func(db planSafeDB) error) bool {
	if cp != nil {
		err := e.readInViewSnapshot(ctx, cp, read)
		if errors.Is(err, errViewSnapshotRefused) && ctx.Err() == nil {
			// An Apply that published nothing may have replaced cp, ending
			// its snapshot, after this read took it: the clean point that
			// replaced it is paired with the same View, so it holds the same
			// state. Tried once.
			if next := e.cleanPointFor(snap); next != nil && next != cp {
				cp = next
				err = e.readInViewSnapshot(ctx, cp, read)
			}
		}
		if err == nil {
			writeOpen := !e.writesQuiet()
			e.cleanPointCounters.snapshotReads.Add(1)
			if writeOpen {
				e.cleanPointCounters.writeOpenReads.Add(1)
			}
			e.cfg.Log.DebugContext(ctx, "bloodtrail: answer completed inside a clean point", slog.Bool("write_open", writeOpen))
			return true
		}
		if !errors.Is(err, errViewSnapshotRefused) {
			e.decline(ctx, reasonHydration, err)
			return false
		}
		e.cleanPointCounters.refused.Add(1)
		e.cfg.Log.DebugContext(ctx, "bloodtrail: clean point snapshot refused", slog.Any("error", err))
		// Withdrawn only if it is still the current pair, and the read's
		// own request is still live: one already replaced was refused
		// because its exporter moved on, which is expected, and a request
		// cancelled meanwhile failed for its own reason. Withdrawing stops
		// new reads using it. Its snapshot is released too only when
		// PostgreSQL says it is gone already: a refusal that is this read's
		// own (a connection of the serving pool that failed, say) must not
		// end the snapshot under reads that are about to import it.
		if ctx.Err() == nil {
			if errors.Is(err, errViewSnapshotGone) {
				e.withdrawCleanPoint(cp)
			} else {
				e.cleanPair.CompareAndSwap(cp, nil)
			}
		}
	}
	if !quiet.quiet {
		e.declineWriteOpen(ctx)
		return false
	}
	if err := read(e.servePool()); err != nil {
		e.decline(ctx, reasonHydration, err)
		return false
	}
	if !e.stillQuiet(quiet, snap) {
		e.declineWriteOpen(ctx)
		return false
	}
	return true
}
