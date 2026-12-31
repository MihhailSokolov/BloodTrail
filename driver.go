// SPDX-License-Identifier: Apache-2.0

// Package bloodtrail is a DAWGS graph database driver for BloodHound CE.
//
// The driver embeds the PostgreSQL driver, which stays the system of record
// for every write. Reads run under ReadTransaction get a chance to be
// served instead from an in-memory path engine (internal/engine), whose
// snapshot Start loads once at boot and every subsequent write replays
// into directly (write-through, engine/apply.go) -- there is no separate
// rebuild cadence to fall behind; whenever the engine cannot -- or, per
// BLOODTRAIL_ENGINE, must not -- serve a query, it falls straight through
// to PostgreSQL, so results are always correct even while the engine's
// snapshot is cold, in fallback, or disabled.
package bloodtrail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/specterops/dawgs"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// DriverName is the value BloodHound's graph_driver setting selects.
const DriverName = "bloodtrail"

// snapshotSaveTimeout bounds only the shutdown snapshot save's PostgreSQL
// reads -- the single-row watermark read and, once that proves converged,
// the id sequence positions the file is stamped with (saveSnapshotProbe,
// internal/engine/persist.go) -- see Close's own doc for why those reads run
// on a context deliberately detached from the shutdown's own cancellation
// in the first place, and for why the fold and file write that follow them
// (snapshot.Fold, snapshot.WriteSnapshotFile) take no context at all and so
// are bounded by neither this constant nor anything else, regardless of how
// large the graph being saved is.
//
// Sized to stay comfortably inside a default container stop grace period
// (`docker stop` and `docker compose restart` both allow 10s before
// SIGKILL) so that, in the one case THIS timeout exists for -- a database
// that has stopped answering that watermark read -- the read gives up on
// its own and lets the rest of the shutdown finish, rather than being
// killed partway through it. It says nothing about whether the unbounded
// fold+write that follow a successful read fit inside that same grace
// period at scale: measured at ~350ms for 167K nodes/955K edges
// (bench/applybench), a figure that does not bound larger graphs, so a
// SIGKILL can still land mid-write for one -- safely for the .btsnap file
// itself (WriteSnapshotFile's temp-file-plus-rename, per Close's own doc),
// but not without leaving a stray temp file behind. That leftover is what
// internal/engine/boot.go's sweepStaleSnapshotTempFiles reaps at the next
// boot, rather than something this timeout attempts to prevent.
const snapshotSaveTimeout = 5 * time.Second

// Version is stamped by the image build (see build/build-image.sh).
var Version = "dev"

// Driver wraps the PostgreSQL driver. Embedding the concrete type promotes
// every method, including the capability methods BloodHound discovers
// through graph.AsDriver (KindMapper, OptimizeStorage, and the five
// overridden below). ReadTransaction, WriteTransaction, BatchOperation and
// Close are overridden to wire the in-memory engine into the
// read/write/lifecycle path; Run, WipeGraph, SetDefaultGraph,
// DeleteNodesByKinds and DeleteRelationshipsByKinds are overridden
// separately because embedding has no virtual dispatch -- each of those,
// called on the embedded *pg.Driver, resolves internally to the
// *pg.Driver's own WriteTransaction (Run, WipeGraph), ReadTransaction
// (SetDefaultGraph), or a raw pooled connection (the two Delete* methods),
// never to this package's own WriteTransaction override, so without an
// explicit override here none of the five would ever reach engine.Apply().
// RefreshKinds is overridden because it is how BloodHound says it changed
// rows of the kind table itself, whose names the replica holds too.
// OptimizeStorage and AssertSchema/kind assertion are deliberately left
// promoted unmodified: neither one changes graph data the engine's replica
// would have to reflect. AssertSchema does set the default graph, but only
// the first time one is set: dawgs records a driver's default graph once
// (SchemaManager.setDefaultGraph returns early once one is set, in every
// supported version), and no replica is loaded before then, so it never
// changes the graph a View mirrors
// (TestAssertSchemaCannotRetargetTheDefaultGraph).
type Driver struct {
	*pg.Driver
	settings Settings
	engine   *engine.Engine

	// graphQueryMemoryLimit is the dawgs.Config.GraphQueryMemoryLimit Open
	// built the embedded driver with, which is what every one of its
	// transactions reports from GraphQueryMemoryLimit. A read wrapper reports
	// it without opening a PostgreSQL transaction (pgRead).
	graphQueryMemoryLimit size.Size

	// log is the logger Open built for the engine (buildLogger), which the
	// driver's own logging uses too. nil for a Driver a unit test builds,
	// which logs to slog.Default().
	log *slog.Logger

	// pgOverride, when non-nil, stands in for the embedded driver in every
	// call backend makes. Only unit tests set it: the outcomes the overrides
	// below branch on (a write that failed after it may have committed, a
	// delegate that ran) cannot be produced on demand by a live PostgreSQL.
	pgOverride pgBackend

	// servingOverride, when non-nil, stands in for engine in the read
	// wrappers ReadTransaction hands out. Only unit tests set it, to have a
	// read served without a loaded replica.
	servingOverride servingEngine
}

// pgBackend is the slice of *pg.Driver the overrides below call through.
type pgBackend interface {
	ReadTransaction(ctx context.Context, txDelegate graph.TransactionDelegate, options ...graph.TransactionOption) error
	WriteTransaction(ctx context.Context, txDelegate graph.TransactionDelegate, options ...graph.TransactionOption) error
	SetDefaultGraph(ctx context.Context, graphSchema graph.Graph) error
	DefaultGraph() (model.Graph, bool)
	DeleteNodesByKinds(ctx context.Context, includeAny graph.Kinds, excludeAny graph.Kinds) error
	DeleteRelationshipsByKinds(ctx context.Context, kinds graph.Kinds) error
	RefreshKinds(ctx context.Context) error
}

// backend is the embedded PostgreSQL driver, or pgOverride when a test set
// one.
func (d *Driver) backend() pgBackend {
	if d.pgOverride != nil {
		return d.pgOverride
	}
	return d.Driver
}

// serving is the engine the read wrappers consult, or servingOverride when
// a test set one.
func (d *Driver) serving() servingEngine {
	if d.servingOverride != nil {
		return d.servingOverride
	}
	return d.engine
}

// Settings returns the driver's parsed configuration.
func (s *Driver) Settings() Settings {
	return s.settings
}

func init() {
	dawgs.Register(DriverName, Open)
}

// linkedDialect is dialect.Linked, called through a variable so a test can
// stand in a dawgs version the table does not know. Production code never
// reassigns it.
var linkedDialect = dialect.Linked

// debugOverrideHandler lets an explicitly-set BLOODTRAIL_LOG_LEVEL force
// additional log levels through slog.Default()'s existing handler without
// narrowing it: Enabled reports true whenever either the wrapped handler
// would already accept the record, or the record's level meets h.level.
//
// This is an OR, not a replacement, deliberately: it only ever widens
// whatever already configures slog.Default() (in production, BloodHound's
// own bhlog package, gated by its own independent log-level config; in
// tests, installLogCapture in engine_serving_integration_test.go and its
// staleness_integration_test.go counterpart, which set slog.Default() to a
// Debug-level handler directly and must keep working unmodified by this).
// Setting BLOODTRAIL_LOG_LEVEL=debug only ever adds visibility for
// BloodTrail's own Debug-level lines (e.g. "bloodtrail: builder engine
// served"); it can't be used to suppress logging BloodHound's own
// configuration already enables, matching Settings' documented promise not
// to touch BloodHound's configuration.
//
// buildLogger (below) is what makes "unset is a no-op" actually true: Open
// only ever constructs a debugOverrideHandler when settings.LogLevelSet is
// true. Without that gate, settings.LogLevel's zero-adjacent default of
// slog.LevelInfo would itself act as an implicit floor -- silently
// re-widening a deployment that turned its ambient logging down to Warn or
// Error back up to Info for every BloodTrail line. This type's own Enabled
// method has no way to tell "explicitly Info" apart from "defaulted to
// Info", so that distinction has to be enforced by never constructing the
// wrapper at all when it doesn't apply -- see Settings.LogLevelSet's doc.
//
// Handle is left promoted from the embedded Handler: none of the standard
// library handlers (nor bhlog's contextHandler, which BloodHound wraps them
// in) re-check level inside Handle, so a record this Enabled waves through
// is written unconditionally.
type debugOverrideHandler struct {
	slog.Handler
	level slog.Level
}

func (h debugOverrideHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.level || h.Handler.Enabled(ctx, level)
}

// WithAttrs and WithGroup re-wrap the derived handler so the override
// survives deriving a child handler (e.g. a future cfg.Log.With(...)):
// without these, the embedded slog.Handler's own WithAttrs/WithGroup would
// return a plain, un-overridden handler, silently dropping
// BLOODTRAIL_LOG_LEVEL's effect on anything logged through the derived
// logger.
func (h debugOverrideHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return debugOverrideHandler{Handler: h.Handler.WithAttrs(attrs), level: h.level}
}

func (h debugOverrideHandler) WithGroup(name string) slog.Handler {
	return debugOverrideHandler{Handler: h.Handler.WithGroup(name), level: h.level}
}

// buildLogger builds the *slog.Logger Open hands to the engine, applying
// debugOverrideHandler over base only when settings.LogLevelSet is true --
// i.e. only when BLOODTRAIL_LOG_LEVEL was explicitly present and valid in
// the environment. When it is false, base is used unwrapped: leaving
// BLOODTRAIL_LOG_LEVEL unset must be a genuine no-op, never an implicit
// "widen to Info" (see debugOverrideHandler's doc and
// Settings.LogLevelSet's).
func buildLogger(settings Settings, base slog.Handler) *slog.Logger {
	if !settings.LogLevelSet {
		return slog.New(base)
	}
	return slog.New(debugOverrideHandler{Handler: base, level: settings.LogLevel})
}

// Open is the dawgs.DriverConstructor for BloodTrail. It requires the same
// dawgs.Config BloodHound builds for the PostgreSQL driver, pool included.
//
// The engine answers with the rules of the dawgs version this binary links
// (dialect.Linked). A version missing from the dialect table turns the engine
// off -- delegate mode, exactly as BLOODTRAIL_ENGINE=off: no replica is
// loaded and every call goes to PostgreSQL -- and with the engine configured
// on, Open logs that at Error, naming the version. A known version is
// confirmed later by the engine itself, which runs the startup self-check
// (engine.CheckDialect) once dawgs' schema exists and before its first load;
// a mismatch turns the engine off for good.
func Open(ctx context.Context, cfg dawgs.Config) (graph.Database, error) {
	settings, err := SettingsFromEnv(os.LookupEnv)
	if err != nil {
		return nil, fmt.Errorf("bloodtrail: %w", err)
	}

	if cfg.Pool == nil {
		return nil, errors.New("bloodtrail: a PostgreSQL connection pool is required (dawgs.Config.Pool is nil)")
	}

	backend, err := dawgs.Open(ctx, pg.DriverName, cfg)
	if err != nil {
		return nil, fmt.Errorf("bloodtrail: opening PostgreSQL backend: %w", err)
	}

	pgDriver, ok := backend.(*pg.Driver)
	if !ok {
		_ = backend.Close(ctx)
		return nil, fmt.Errorf("bloodtrail: unexpected PostgreSQL driver type %T", backend)
	}

	logger := buildLogger(settings, slog.Default().Handler())

	rules := linkedDialect()
	if settings.Engine && rules == dialect.Unknown {
		version, _ := dialect.LinkedDawgsVersion()
		logger.ErrorContext(ctx, "bloodtrail: dawgs version not recognised, engine disabled",
			slog.String("dawgs", version),
		)
	}

	// Every way rules can end up Unknown disables the engine here, in one
	// place: an engine that cannot say whose answers it reproduces has no use
	// for a replica. The serving paths' own Unknown checks (reason "dialect")
	// stay behind this as a second line.
	enabled := settings.Engine && rules != dialect.Unknown

	eng := engine.New(pgDriver, cfg.Pool, engine.Config{
		Enabled:        enabled,
		Dialect:        rules,
		MemoryLimit:    settings.MemoryLimit,
		SnapshotDir:    settings.SnapshotDir,
		CompactEntries: settings.CompactEntries,
		CompactBytes:   settings.CompactBytes,
		Log:            logger,
	})
	// A driver-scoped background context, deliberately not ctx: the boot-load
	// goroutine Start launches must outlive this Open call and keep running
	// for as long as the driver itself is open, regardless of whether the
	// caller's ctx is later canceled. Close stops it via engine.Stop.
	eng.Start(context.Background())

	mode := "delegate"
	if enabled {
		mode = "engine"
	}

	logger.InfoContext(ctx, "BloodTrail driver active",
		slog.String("version", Version),
		slog.String("mode", mode),
		slog.String("backend", pg.DriverName),
		slog.Bool("engine", enabled),
	)

	return &Driver{Driver: pgDriver, settings: settings, engine: eng, graphQueryMemoryLimit: cfg.GraphQueryMemoryLimit, log: logger}, nil
}

// ReadTransaction runs txDelegate with a wrappedTransaction, giving every
// read a chance to be served from the in-memory engine instead of the
// embedded PostgreSQL driver. The driver's own read transaction is opened
// only when something first needs PostgreSQL -- a query the engine declines,
// a write, Raw, a builder query it does not serve -- with ctx and options
// unchanged, so a read the engine answers whole never opens one and pays
// none of its per-transaction set-up (pgRead's doc). txDelegate itself runs
// on the calling goroutine, and what it returns is what the driver's own
// delegate returns, so the driver commits or rolls back on it as before; the
// call then returns what the driver's ReadTransaction did, or, if nothing
// opened it, what txDelegate returned (or a refused open's error, below).
//
// So whatever the driver's ReadTransaction checks before it runs its
// delegate is checked only then too. An option it cannot render (one that
// replaces the driver configuration, say) no longer fails this call before
// txDelegate runs: it fails the first call that needs PostgreSQL, then this
// call with the same error, and a read the engine answers whole never meets
// it.
//
// A fresh wrapper is constructed for every invocation of txDelegate -- the
// first, and a retried one, should the embedded driver ever invoke its
// delegate again (pgRead.finish) -- so wrapper state (declined) never leaks
// from one invocation to another.
//
// Every wrapper carries ctx, so an engine-served read honors the caller's
// cancellation and deadline exactly as a PostgreSQL read would
// (wrappedTransaction.ctx's doc); a ctx already done when PostgreSQL is first
// needed fails that call with ctx's error, and so this call too, and never
// opens the driver's transaction (pgRead.open). The wrappers also share one
// readWrites, which is built outside the delegate -- unlike declined, a write
// is durable the moment it runs, so it must survive a retried invocation --
// and settled after the call whatever it returned, once the driver's own
// transaction has closed (readWrites' doc: dawgs' pg ReadTransaction is not
// read-only, and a write through it has to reach the replica like any
// other).
//
// The settle is deferred so it also runs while a panic from the delegate
// unwinds through here: the writes it made are just as durable, and the
// panic, which is never recovered here, reaches the caller unchanged, after
// the driver's own transaction has closed without committing
// (pgRead.abandon). A panic in the driver's own ReadTransaction reaches the
// caller with its own value too, raised from the call that opened it or
// from here; its stack, which only its own goroutine has, is logged at Error
// (pgRead.run).
//
// Every wrapper also carries whether options leave the read autocommit or in
// a READ WRITE REPEATABLE READ or SERIALIZABLE transaction
// (readIsolationStable): under dawgs v1.0 PostgreSQL refuses shortest-path
// queries in any other explicit transaction, so the engine declines them
// there.
func (d *Driver) ReadTransaction(ctx context.Context, txDelegate graph.TransactionDelegate, options ...graph.TransactionOption) error {
	writes := &readWrites{eng: d.engine, ctx: ctx}
	defer writes.settle()
	stable := readIsolationStable(options)
	read := &pgRead{backend: d.backend(), ctx: ctx, options: options, memoryLimit: d.graphQueryMemoryLimit, log: d.log}
	wrap := func(tx graph.Transaction) *wrappedTransaction {
		return &wrappedTransaction{Transaction: tx, pg: read, engine: d.serving(), ctx: ctx, writes: writes, stableOrAutocommit: stable}
	}

	returned := false
	defer func() {
		if !returned {
			read.abandon()
		}
	}()
	err := read.finish(txDelegate(wrap(nil)), func(tx graph.Transaction) error {
		return txDelegate(wrap(tx))
	})
	returned = true
	return err
}

// readIsolationStable reports whether a ReadTransaction opened with options
// runs autocommit or in a READ WRITE REPEATABLE READ or SERIALIZABLE
// transaction. It applies options to a fresh pg.Config the way the pg
// driver's renderConfig does (read-only access, no isolation level) and reads
// what they leave. dawgs v1.0 opens an explicit transaction exactly when an
// isolation level is set, with the access mode the options leave: its own
// OptionSetTransactionIsolation switches REPEATABLE READ and SERIALIZABLE to
// READ WRITE, but a hand-built option can set either level and keep READ
// ONLY. PostgreSQL refuses shortest-path queries in a READ ONLY transaction
// (engine.shortestPathTxStable), and v1.0.0 also prepares its shortest-path
// workspaces inside a READ ONLY one, so only no isolation level (autocommit,
// where the access mode is never used) or REPEATABLE READ/SERIALIZABLE with
// any access mode but READ ONLY counts as stable. An option that panics or
// replaces the driver config leaves the read's isolation unknown, which
// counts as not stable. dawgs v0.x reads with the same Config, and the engine
// ignores the verdict under it.
func readIsolationStable(options []graph.TransactionOption) (stable bool) {
	defer func() {
		if recover() != nil {
			stable = false
		}
	}()

	cfg := graph.TransactionConfig{DriverConfig: &pg.Config{Options: pgx.TxOptions{AccessMode: pgx.ReadOnly}}}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	pgCfg, ok := cfg.DriverConfig.(*pg.Config)
	if !ok || pgCfg == nil {
		return false
	}
	switch pgCfg.Options.IsoLevel {
	case "":
		return true
	case pgx.RepeatableRead, pgx.Serializable:
		return pgCfg.Options.AccessMode != pgx.ReadOnly
	}
	return false
}

// WriteTransaction runs txDelegate against the embedded PostgreSQL driver --
// writes always go straight to PostgreSQL, the system of record -- with the
// delegate's tx wrapped in an observingTransaction (write_observer.go) that
// records, into a single WriteScope shared for the life of this call, both
// which kinds the delegate's calls touched and the change log (ChangeSet)
// naming every key they wrote. On success that scope is handed to
// engine.Apply, which reads those keys back from PostgreSQL and publishes
// the resulting delta into the in-memory replica before this method returns
// -- so the very next query already sees this transaction's writes.
//
// A transaction that rolled back is not applied: it left PostgreSQL exactly
// as it was, so there is no committed effect to replay. (BatchOperation
// differs -- see its own doc -- because a batch's earlier chunks are already
// durable by the time a later one fails.)
//
// The error branch splits on WHERE the error arose, because only one of the
// two sources proves a rollback. A delegate-returned error means the
// embedded driver rolled the transaction back: resolveAbandonedWrite
// (write_observer.go) resolves the eager bump without an Apply -- the
// watermark protocol's own spec amendment (internal/engine/watermark.go's
// BumpWatermark doc) requires the pg counter to advance even for a write
// that rolled back, so that bump has to be recorded in e.appliedWatermark's
// ledger and retire its e.inflightBumps entry regardless, and a bump that
// FAILED has to settle its own trust generation -- a rolled-back transaction
// has no committed effect for a read-back to replay. But an error with a
// SUCCESSFUL delegate arose in the embedded driver's own final Commit, whose
// outcome is ambiguous (the write may be durable, or become so later); that
// branch records a fallback and Applies instead -- unless the transaction
// wrote nothing at all, see resolveWriteTransactionFailure's doc. observer is
// nil only if d.Driver.WriteTransaction's own delegate closure never ran at
// all, which every supported dawgs version does only on an error it returns
// before opening the transaction (no configuration, no connection); both
// branches check it all the same, and the success branch then has nothing to
// apply.
//
// observer is declared once, outside the delegate closure below, then
// reconstructed fresh inside it on every invocation -- matching
// BatchOperation's "declared outside, built inside" pattern (see its doc).
// This method's final Apply call reads observer.scope's *current* value,
// which observingTransaction.Commit may have already reset to a fresh,
// still-accumulating WriteScope (by a delegate-issued mid-transaction commit)
// by the time txDelegate returns. Reading through observer, rather than a
// separately captured scope variable, is what makes that reset visible here;
// see observingTransaction.Commit's own doc. Unlike BatchOperation, which
// builds the observer once outside the closure (same scope across retries),
// WriteTransaction builds a fresh observer inside the closure per invocation
// (each attempt gets a fresh scope -- deliberately tighter).
//
// Forward-looking guard note, watermark protocol specifically: "a fresh
// scope per invocation" is exactly what would ORPHAN a bump if
// d.Driver.WriteTransaction (the embedded pg driver) ever retried txDelegate
// internally -- e.g. on a serialization failure -- rather than invoking it
// at most once per call, as every supported dawgs version does
// (SchemaManager.WriteTransaction: acquire, begin, run the delegate once,
// commit). A retried attempt #2 would construct its
// own fresh WriteScope (line below), ensureBumped its own eager bump, and
// overwrite the `observer` variable this method reads -- so attempt #1's own
// bump, if it landed before the retry, would never be resolved by the
// success or error branch below at all: its e.inflightBumps entry would
// never be retired, permanently breaking watermarkConverged (watermark.go's
// own doc), and its counter value would never be recorded in
// e.appliedWatermark's ledger.
//
// A second, independent consequence of the same orphaning: if attempt #1's
// bump instead FAILED (rather than succeeded), its scope's bump-failure mark
// (WriteScope.markWatermarkBumpFailed, changes_scope.go) is orphaned right
// alongside it. That mark is the only thing settleWatermarkFailure/
// ResolveAbandonedWrite could ever consume to retire the dirtyGen generation
// NoteWatermarkBumpFailure already opened for attempt #1 -- but attempt #1's
// own scope is never seen by the success/error branch below either (only
// attempt #2's `observer` is), so nothing ever calls either settling method
// on it. dirtyGen would have advanced with no corresponding settledDirtyGen
// increment ever possible, permanently distrusting the engine (WatermarkTrusted's
// own doc: dirtyGen == resolvedGen can never hold again). Both consequences
// fail CLOSED, not open -- a permanently unresolved inflightBumps entry keeps
// watermarkConverged false forever, and a permanently unsettled generation
// keeps WatermarkTrusted false forever, so a retry of this shape could make
// this engine wrongly distrust a good snapshot, never wrongly trust a bad
// one.
//
// BatchOperation does not share either risk -- its observer/scope is built
// ONCE outside its own delegate closure (see its doc), so ensureBumped's
// own bumped-flag guard correctly skips re-bumping on any retry the
// embedded driver's BatchOperation might perform, and a scope whose mark it
// already set stays that same scope across every retry, so it is still the
// one the eventual success/error branch settles. If the pinned dawgs pg
// driver ever starts retrying WriteTransaction's delegate internally, this
// method would need to stop reconstructing a fresh WriteScope per
// invocation (or otherwise resolve every attempt's own bump AND its own
// bump-failure mark, not just the last attempt's) before either could be
// trusted.
//
// A panic unwinding through the embedded driver's WriteTransaction -- from
// the delegate, or from the embedded driver itself -- is settled by a
// deferred settleWriteTransactionPanic and otherwise left alone: nothing
// here recovers it, so it reaches the caller unchanged. Without that, the
// eager bump of a transaction whose delegate panicked stayed in flight
// forever.
func (d *Driver) WriteTransaction(ctx context.Context, txDelegate graph.TransactionDelegate, options ...graph.TransactionOption) error {
	var (
		observer         *observingTransaction
		delegateErr      error
		delegateReturned bool
		returned         bool
	)
	defer func() {
		if !returned {
			settleWriteTransactionPanic(ctx, d.engine, observer, delegateReturned, delegateErr)
		}
	}()
	err := d.backend().WriteTransaction(ctx, func(tx graph.Transaction) error {
		observer = &observingTransaction{Transaction: tx, scope: engine.NewWriteScope(), eng: d.engine, ctx: ctx}
		delegateReturned = false
		delegateErr = txDelegate(observer)
		delegateReturned = true
		return delegateErr
	}, options...)
	returned = true
	if err != nil {
		resolveWriteTransactionFailure(ctx, d.engine, observer, delegateErr, err)
		return err
	}
	if observer != nil {
		d.engine.Apply(ctx, observer.scope)
	}
	return nil
}

// settleWriteTransactionPanic settles the engine's accounting for a
// Driver.WriteTransaction call that a panic (or runtime.Goexit) is unwinding
// through, split by where it arose:
//
//   - observer == nil: the delegate closure never ran; nothing was bumped.
//   - the delegate panicked: the embedded driver's deferred Close rolls the
//     transaction back, so nothing it wrote is durable -- resolveAbandonedWrite
//     settles the eager bump. A delegate-issued mid-transaction Commit has
//     already applied everything before it and replaced the scope, so what
//     this branch settles is only what the delegate wrote after that commit.
//     That holds for a panic from such a Commit's own inner commit too --
//     which may come after PostgreSQL made it durable, and so must not be
//     read as a rollback: observingTransaction.Commit settles that scope as
//     the unknown outcome it is, and replaces it, before the panic ever
//     reaches here (settleCommitPanic, write_observer.go).
//   - the delegate returned and the embedded driver panicked afterwards:
//     settled exactly as if it had returned an error instead --
//     resolveWriteTransactionFailure, whose delegate-error branch is a
//     rollback and whose other branch is the ambiguous final COMMIT.
func settleWriteTransactionPanic(ctx context.Context, eng *engine.Engine, observer *observingTransaction, delegateReturned bool, delegateErr error) {
	if observer == nil {
		return
	}
	if !delegateReturned {
		resolveAbandonedWrite(ctx, eng, observer.scope)
		return
	}
	resolveWriteTransactionFailure(ctx, eng, observer, delegateErr, errors.New("panicked after the delegate returned"))
}

// resolveWriteTransactionFailure settles the engine's accounting for a
// Driver.WriteTransaction call whose OUTER call errored, split three ways
// (see WriteTransaction's doc for the full reasoning):
//
//   - observer == nil: the delegate closure never ran (e.g. BEGIN failed) --
//     no scope exists, nothing was bumped, nothing to resolve.
//   - delegateErr != nil: the delegate's own error made the embedded driver
//     roll back -- resolveAbandonedWrite settles the eager bump without an
//     Apply, since a rolled-back transaction left no committed effect.
//   - delegateErr == nil: the error arose AFTER the delegate, in the
//     embedded driver's own final Commit, whose outcome is AMBIGUOUS: the
//     error can come from PostgreSQL's COMMIT itself, and the write may be
//     durable. Assuming rollback would leave the replica permanently missing
//     a committed write while trusting its own watermark accounting. Record
//     a fallback and Apply instead: the rebuild reloads PostgreSQL's actual
//     outcome whichever way the commit went, and Apply resolves the bump
//     through the ordinary path. PostgreSQL may even still be running that
//     COMMIT, so unless the error is its answer the scope is marked for
//     Apply to wait for it first, which a load begun right away could miss
//     (noteWriteOutcome). (The same reasoning as
//     observingTransaction.Commit's own failed-commit branch, which covers a
//     DELEGATE-issued commit; this covers the embedded driver's final one,
//     which no wrapper ever sees).
//
// Except when the scope is empty and was never bumped: every mutating call
// an observer makes bumps first (ensureBumped), and a bump that fails
// records a fallback, so such a scope means no write reached PostgreSQL
// since the transaction began (or since a delegate-issued Commit applied
// and replaced the scope). There is nothing whose outcome is unknown, so it
// resolves as abandoned -- a read-only transaction whose COMMIT failed (a
// client that went away, say) no longer costs a fallback and a full
// rebuild.
func resolveWriteTransactionFailure(ctx context.Context, eng *engine.Engine, observer *observingTransaction, delegateErr, outerErr error) {
	if observer == nil {
		return
	}
	if _, bumped := observer.scope.Watermark(); delegateErr == nil && (bumped || !observer.scope.Empty()) {
		observer.scope.Changes().RecordFallback(fmt.Sprintf("WriteTransaction: commit outcome ambiguous: %v", outerErr))
		_ = noteWriteOutcome(observer.scope, outerErr)
		eng.Apply(ctx, observer.scope)
		return
	}
	resolveAbandonedWrite(ctx, eng, observer.scope)
}

// BatchOperation runs batchDelegate against the embedded PostgreSQL driver,
// the same way WriteTransaction does for a graph.Batch instead of a
// graph.Transaction: the delegate's batch is wrapped in an observingBatch
// (write_observer.go), which also gets d.engine directly -- unlike a
// transaction, a batch documents that Commit may be called mid-delegate to
// flush early and keep receiving operations, so observingBatch.Commit applies
// its own accumulated scope at that moment instead of waiting for this
// method's own call below. observer is declared once, outside the delegate
// closure below, so that this method's final Apply call reads observer.scope's
// *current* value -- which observingBatch.Commit may have already reset to a
// fresh, still-accumulating WriteScope by the time batchDelegate returns.
//
// Apply runs whether or not the delegate reported an error, unlike
// WriteTransaction's success-only call, because a batch's chunks are
// durable as they flush, not held back for one final commit the way a
// transaction's writes are. Verified against the pinned dawgs v0.8.0 pg
// driver source rather than assumed: pg.newBatch (drivers/pg/batch.go:59-73)
// builds its transaction wrapper with allocateTransaction=false
// (batch.go:60), so transaction.tx (drivers/pg/transaction.go) stays nil for
// the whole batch; transaction.driver() (transaction.go:75-85) returns the
// raw pooled connection, not a *pgx.Tx, whenever tx is nil, so every
// buffered flush (batch.go's tryFlush and the flushNode*/flushRelationship*
// helpers it calls) executes directly on the connection under PostgreSQL's
// ordinary per-statement autocommit -- there is no single transaction
// wrapping the whole delegate that a later failure could roll back. This is
// also why batch.Commit's own call to transaction.Commit (batch.go:860-866)
// is a no-op: transaction.Commit (transaction.go:300-306) only calls
// tx.Commit when tx is non-nil. (The one exception, batch.largeUpdate
// (batch.go:174-219), used only when a single UpdateNodes call exceeds
// LargeNodeUpdateThreshold = 1,000,000 nodes, opens its own real *pgx.Tx for
// that one call's staging-table COPY+MERGE and commits or rolls it back
// atomically -- but that transaction is scoped to a single flush unit, not
// the whole batch delegate, so it does not contradict "no transaction wraps
// the whole batch": a call that fails there rolls back only its own
// staging-table work, and whatever flushed via ordinary tryFlush calls
// before or after it is durable regardless.)
//
// So whatever chunks flushed before a delegate failure are already durable
// in PostgreSQL, and skipping the apply would leave the replica missing
// them. Applying is safe for the operations that did NOT land, too, and
// this safety does not actually depend on the autocommit-vs-transactional
// question above -- because read-back reads PostgreSQL's own committed
// state per key -- a key whose write never landed simply reads back as it
// already was (or as absent), never as the write that failed. But a key can
// also have NOT LANDED YET: when a flush's context is cancelled or its
// connection is lost, pgx returns at once, and PostgreSQL may commit that
// flush afterwards. Every call that ends in anything but PostgreSQL's own
// answer therefore marks the scope (noteWriteOutcome), and Apply waits for
// PostgreSQL to finish with it before it reads anything back. The one key
// shape where "absent" is ambiguous rather than benign reads the delegate's
// own outcome to resolve it: settleBatchOutcome marks the scope before the
// apply, and read-back keys its objectid-endpoint fallback on that mark.
//
// The same holds when a panic unwinds through the embedded driver's
// BatchOperation: the chunks flushed before it are durable. A deferred
// Apply covers that path too, with a fallback recorded first -- a panic can
// land between a write and its record (a kind-scoped delete records only
// after it returns) -- and nothing here recovers the panic, so it reaches
// the caller unchanged. Without that, those chunks were never applied and
// the batch's eager bump stayed in flight forever.
func (d *Driver) BatchOperation(ctx context.Context, batchDelegate graph.BatchDelegate, options ...graph.BatchOption) error {
	observer := &observingBatch{scope: engine.NewWriteScope(), eng: d.engine, ctx: ctx}
	returned := false
	defer func() {
		if !returned {
			observer.scope.Changes().RecordFallback("BatchOperation: panicked before the batch finished")
			observer.scope.NoteOutcomeUnknown()
			d.engine.Apply(ctx, observer.scope)
		}
	}()
	var delegateErr error
	err := d.Driver.BatchOperation(ctx, func(batch graph.Batch) error {
		observer.Batch = batch
		delegateErr = batchDelegate(observer)
		return delegateErr
	}, options...)
	returned = true
	if delegateErr == nil {
		// The batch's own final flush. What the delegate called has marked
		// the scope itself.
		_ = noteWriteOutcome(observer.scope, err)
	}
	settleBatchOutcome(observer.scope, err)
	d.engine.Apply(ctx, observer.scope)
	return err
}

// settleBatchOutcome tells the apply below whether the batch it is applying
// returned cleanly. This is the one Apply call site in this package that runs
// after a non-nil error WITHOUT a fallback (every other one either applies
// only on success, or records a fallback first: resolveWriteTransactionFailure,
// settleOverrideWrite, settleOverridePanic, settleDeleteFailure,
// observingTransaction.Commit and this method's own panic defer), and
// deliberately so -- a batch's chunks are durable as they flush, so skipping
// the apply would lose the ones that did, while a fallback would rebuild the
// whole replica after every failed ingest batch.
//
// Read-back needs the distinction, for exactly one key shape: an
// objectid-keyed edge endpoint that resolves to no node. After a clean commit
// that is a race it cannot name its way out of and must fail closed on; after
// an error it is the expected, benign outcome of a node that was never
// created. See ChangeSet.RecordWriteIncomplete and internal/engine's readBack
// ("The one fallback this records"). Marking is additive and asks Apply for
// nothing: a scope that already carries a fallback enters fallback regardless.
//
// err is the only evidence available here, and it is not perfect: a delegate
// that swallows a failed mid-batch Commit's error (observingBatch.Commit
// applies nothing and keeps the scope on that path) reports clean, and such a
// scope's unresolvable endpoint then costs a fallback it did not strictly
// need. That is the safe direction -- an unnecessary rebuild, never a missing
// row -- and it takes a delegate that discards an error BloodHound's own
// ingest propagates.
func settleBatchOutcome(scope *engine.WriteScope, err error) {
	if err == nil {
		return
	}
	scope.Changes().RecordWriteIncomplete(fmt.Sprintf("BatchOperation: the batch failed: %v", err))
}

// Close stops the engine's background goroutines (boot load, fallback
// recovery), waits briefly for the writes the shutdown itself has just
// cancelled to settle (engine.AwaitOpenWrites; the save is refused while one
// is open), then gives the engine one best-effort chance to persist its
// current View to a snapshot file (engine.SaveSnapshot) while the embedded
// PostgreSQL driver -- and therefore its connection pool -- is still open,
// then closes the engine's write-path and serving-path pools
// (engine.CloseWritePool, engine.CloseServeReadPool) and finally that
// driver, so no engine goroutine outlives the driver.
//
// SaveSnapshot's own error is deliberately ignored here, not just left
// unlogged: it already logs (Warn) any failure itself, and a snapshot file
// is purely an optimization for the NEXT boot (BLOODTRAIL_SNAPSHOT_DIR
// unset, or a save that fails outright, simply means the next boot falls
// back to its own PostgreSQL rebuild, exactly as it always has) -- never a
// reason a graceful shutdown should block or report an error of its own.
//
// # Why the save does not run on ctx
//
// ctx here is, in production, ALWAYS already cancelled. BloodHound's
// bootstrap.Initializer.Launch (upstream cmd/api/src/bootstrap/
// initializer.go) builds a single signal-driven daemon context, defers this
// Close against it, and blocks on it:
//
//	ctx = NewDaemonContext(parentCtx)   // cancelled by SIGTERM/SIGINT
//	defer databaseConnections.Graph.Close(ctx)
//	...
//	<-ctx.Done()                        // the signal arrives -> shutdown
//
// The cancellation is the very thing that releases that wait and so reaches
// this deferred call: on any signal-driven shutdown -- which is every
// ordinary container stop, `docker compose restart` included -- there is no
// path here on which ctx is still live.
//
// Handing that context to SaveSnapshot made the shutdown save impossible
// rather than merely slower. The save's own probe runs a live PostgreSQL
// watermark round trip (internal/engine/persist.go's saveSnapshotProbe ->
// ReadWatermark) to learn the counter to stamp the file with; a cancelled
// context fails that query before it reaches the database, and
// watermarkConverged reports (0, false) for any read error, which fails
// saveSnapshotPreconditionsFor. So every graceful shutdown declined to
// write, logging only a Debug "snapshot file not written" with
// converged=false -- no error, no warning, and BLOODTRAIL_SNAPSHOT_DIR
// silently never producing a file outside of a compaction's own save
// (internal/engine/compact.go). context.WithoutCancel detaches the save
// from that cancellation; it is the shutdown's LAST piece of work, not
// something the shutdown is waiting to abandon.
//
// snapshotSaveTimeout then re-bounds it, so detaching cannot turn a wedged
// database into a shutdown that hangs until the container runtime's own
// SIGKILL. In practice it bounds only the wait for open writes, which has a
// shorter bound of its own, and that watermark round trip: the fold
// and the file write past it (snapshot.Fold, snapshot.WriteSnapshotFile)
// take no context at all, and WriteSnapshotFile is temp-file-plus-rename,
// so even a SIGKILL landing mid-write leaves a stray .tmp rather than a
// half-written .btsnap a later boot could read.
func (d *Driver) Close(ctx context.Context) error {
	d.engine.Stop()

	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), snapshotSaveTimeout)
	d.engine.AwaitOpenWrites(saveCtx)
	_ = d.engine.SaveSnapshot(saveCtx)
	cancel()

	// Only now: an Apply the save waited for may have been reading back on
	// the write path's pool (engine.Stop's doc).
	d.engine.CloseWritePool()
	d.engine.CloseServeReadPool()

	return d.Driver.Close(ctx)
}

// Run executes query against the embedded PostgreSQL driver and notifies the
// engine of the write once it completes successfully, the same way
// WriteTransaction does. This override exists because embedding has no
// virtual dispatch: pg.Driver.Run calls its own WriteTransaction internally
// (a concrete, same-package call), which would never reach Driver's override
// above and so would never invalidate the engine's snapshot without this.
//
// The scope handed to Apply carries a ChangeSet fallback record: raw Cypher
// run outside a transaction is exactly as opaque to this package's tracking
// as observingTransaction.Query's own mutating-Cypher sniff
// (write_observer.go) already treats a mutating statement inside a
// transaction, so the two are recorded the same way. That fallback record is
// what makes Apply give up on replaying this write narrowly and rebuild the
// replica instead (engine.enterFallback), which is the only sound answer
// for a write nothing in this package can describe.
//
// ensureBumped runs first, before the statement even attempts its own pg
// effect -- the watermark protocol's spec amendment (internal/engine/
// watermark.go's BumpWatermark doc) requires every mutating entry point to
// bump eagerly, this one included.
//
// The body is pg.Driver.Run's own (drivers/pg/driver.go in the pinned dawgs
// v0.8.0: one Raw statement inside the embedded driver's WriteTransaction),
// reproduced rather than called because calling it hides WHERE an error
// arose, and only one of the two places proves nothing committed -- see
// settleOverrideWrite.
//
// A panic unwinding through this call settles the same way an error from the
// same place would (the deferred call below), and is never recovered, so it
// reaches the caller unchanged. Without that, the eager bump of a write that
// panicked stayed in flight for the life of the process: the watermark never
// converged again and no snapshot file could be written, by this shutdown or
// any compaction before it.
func (d *Driver) Run(ctx context.Context, query string, parameters map[string]any) error {
	const fallbackReason = "Run: raw Cypher outside a transaction escapes changelog tracking"

	scope := engine.NewWriteScope()
	ensureBumped(ctx, d.engine, scope)

	reachedCommit := false
	returned := false
	defer func() {
		if !returned {
			settleOverrideWrite(ctx, d.engine, scope, errOverrideWritePanicked, reachedCommit, fallbackReason)
		}
	}()

	err := d.backend().WriteTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Raw(query, parameters)
		defer result.Close()

		if err := result.Error(); err != nil {
			return err
		}
		reachedCommit = true
		return nil
	})
	returned = true
	settleOverrideWrite(ctx, d.engine, scope, err, reachedCommit, fallbackReason)
	return err
}

// WipeGraph truncates the graph through the embedded PostgreSQL driver and
// notifies the engine of the write once it completes successfully. Without
// this override -- BloodHound's "clear database" action -- the engine would
// keep serving shortest paths through data PostgreSQL no longer has. See
// Run's doc for why an override is needed at all, for why the scope handed
// to Apply carries a ChangeSet fallback rather than replaying anything
// narrowly, for why ensureBumped runs first, for why the body is
// pg.Driver.WipeGraph's own (the pinned dawgs v0.8.0's, truncate then the
// retain delegate, inside the embedded driver's WriteTransaction), and for
// how a panic unwinding through it is settled.
func (d *Driver) WipeGraph(ctx context.Context, retain graph.TransactionDelegate) error {
	const fallbackReason = "WipeGraph: full graph truncation escapes changelog tracking"

	scope := engine.NewWriteScope()
	ensureBumped(ctx, d.engine, scope)

	reachedCommit := false
	returned := false
	defer func() {
		if !returned {
			settleOverrideWrite(ctx, d.engine, scope, errOverrideWritePanicked, reachedCommit, fallbackReason)
		}
	}()

	err := d.backend().WriteTransaction(ctx, func(tx graph.Transaction) error {
		result := tx.Raw("truncate table node, edge;", nil)

		// Close before issuing further statements: a pgx transaction shares a
		// single connection and cannot run the retain delegate's queries
		// while these rows remain open.
		result.Close()

		if err := result.Error(); err != nil {
			return fmt.Errorf("truncating graph tables: %w", err)
		}

		if retain != nil {
			if err := retain(tx); err != nil {
				return err
			}
		}
		reachedCommit = true
		return nil
	})
	returned = true
	settleOverrideWrite(ctx, d.engine, scope, err, reachedCommit, fallbackReason)
	return err
}

// errOverrideWritePanicked stands in for the error a driver-level write would
// have returned had it returned at all, so a panic unwinding through Run or
// WipeGraph settles through the very same split an error does
// (settleOverrideWrite): their reachedCommit flag already says whether the
// statement itself was the thing that failed, and it says it just as
// truthfully for a panic as for an error.
var errOverrideWritePanicked = errors.New("panicked before the write returned")

// settleOverridePanic settles the engine's accounting for a driver-level
// write that a panic -- or runtime.Goexit -- is unwinding through, where the
// panic proves nothing about whether the write took effect, or still will,
// even though an ERROR from the same call would have: SetDefaultGraph's error
// branch knows the retarget did not happen, and settleDeleteFailure
// recognizes the errors dawgs produces before the delete statement is sent,
// but a panic carries no such evidence and can have arisen after either took
// effect. So it records reason as a ChangeSet fallback and Applies: the
// rebuild reloads whatever PostgreSQL actually holds, and the eager bump
// resolves through the ordinary path instead of staying in flight for the
// life of the process. Nothing here recovers the panic, so it reaches the
// caller unchanged.
func settleOverridePanic(ctx context.Context, eng *engine.Engine, scope *engine.WriteScope, reason string) {
	scope.Changes().RecordFallback(reason)
	scope.NoteOutcomeUnknown()
	eng.Apply(ctx, scope)
}

// settleOverrideWrite settles the engine's accounting for Run or WipeGraph
// once the embedded WriteTransaction returned err, the same three-way split
// resolveWriteTransactionFailure makes for WriteTransaction itself:
//
//   - err == nil: the write committed; record fallbackReason and Apply.
//   - err != nil and !reachedCommit: the statement itself failed (or the
//     delegate never ran at all -- no connection, no BEGIN), and the embedded
//     driver rolled back or never began, so nothing is durable --
//     resolveAbandonedWrite settles the eager bump without an Apply.
//   - err != nil and reachedCommit: the error came from the embedded
//     driver's own final COMMIT, whose outcome is AMBIGUOUS -- the truncate
//     may well be durable. Resolving that as abandoned (as both methods once
//     did for every error) advanced the applied watermark past a write the
//     replica never saw: the engine then claimed convergence while still
//     serving the pre-truncate graph, and a shutdown snapshot was stamped as
//     matching PostgreSQL. Record the fallback and Apply instead: once
//     PostgreSQL has finished with the COMMIT (noteWriteOutcome), the
//     rebuild reloads whatever it holds, whichever way the commit went.
func settleOverrideWrite(ctx context.Context, eng *engine.Engine, scope *engine.WriteScope, err error, reachedCommit bool, fallbackReason string) {
	if err != nil && !reachedCommit {
		resolveAbandonedWrite(ctx, eng, scope)
		return
	}
	scope.Changes().RecordFallback(fallbackReason)
	if err != nil {
		scope.Changes().RecordFallback(fmt.Sprintf("commit outcome ambiguous: %v", err))
		_ = noteWriteOutcome(scope, err)
	}
	eng.Apply(ctx, scope)
}

// SetDefaultGraph asks the embedded PostgreSQL driver to retarget its
// default graph and notifies the engine of the write once it completes
// successfully. See Run's doc for why an override is needed at all:
// pg.Driver.SetDefaultGraph resolves internally to the *pg.Driver's own
// ReadTransaction (drivers/pg/manager.go's SchemaManager.SetDefaultGraph), a
// concrete, same-package call that never reaches this package's own
// WriteTransaction override.
//
// The call writes nothing to PostgreSQL. Every supported dawgs version
// records a driver's default graph once and ignores a later one
// (SchemaManager.setDefaultGraph), and no replica is loaded before one is
// set, so a successful call either set the first default graph or left the
// one there was in place: it changes nothing the replica mirrors. That is
// what BloodHound's own call does -- it names its default graph this way at
// every start with its migrations disabled, instead of asserting the
// schema. So when the default graph after the call is the one before it, or
// the first one (defaultGraphKept), and any published view is of that graph
// (Engine.ViewGraphMatches), the call settles as a write with no effect
// (resolveAbandonedWrite): no Apply, so it neither poisons the boot write
// buffer nor costs the snapshot file at startup. Recording a fallback here
// rejected the file and paid a full rebuild on every such start.
//
// Anything else -- a dawgs that honoured a retarget, or a view of another
// graph -- records a ChangeSet fallback, exactly like Run/WipeGraph (so
// Apply rebuilds rather than guesses): retargeting the default graph changes
// which nodes, edges, and kinds "the graph" even refers to, which is
// outside anything this package's write tracking (write_observer.go's
// WriteScope/ChangeSet) reasons about -- the same "outside what tracking
// can reason about" call observingTransaction.WithGraph and
// observingBatch.WithGraph (write_observer.go) already make for a
// mid-transaction graph retarget. ensureBumped runs first, as Run's doc
// describes, whichever way the call settles.
//
// Unlike Run and WipeGraph, EVERY error here proves the call had no effect,
// so resolveAbandonedWrite settles all of them: the call's only effect is
// the in-process default-graph assignment (SchemaManager.setDefaultGraph),
// which the pinned dawgs v0.8.0 makes only after the graph lookup succeeded
// and immediately before its delegate returns nil -- it writes nothing to
// PostgreSQL at all.
//
// A PANIC gets the fallback instead (settleOverridePanic, deferred below): it
// can arise after that same in-process assignment -- from the embedded
// driver's own connection release, say -- which would leave the engine
// serving a View of the graph that was default before. Settling it as
// abandoned, the way an error is, would keep that View. The panic is not
// recovered, so it reaches the caller unchanged.
func (d *Driver) SetDefaultGraph(ctx context.Context, graphSchema graph.Graph) error {
	const fallbackReason = "SetDefaultGraph: default graph retarget escapes changelog tracking"

	scope := engine.NewWriteScope()
	ensureBumped(ctx, d.engine, scope)

	returned := false
	defer func() {
		if !returned {
			settleOverridePanic(ctx, d.engine, scope, fallbackReason)
		}
	}()

	before, hadBefore := d.backend().DefaultGraph()
	err := d.backend().SetDefaultGraph(ctx, graphSchema)
	returned = true
	if err != nil {
		resolveAbandonedWrite(ctx, d.engine, scope)
		return err
	}
	if after, hasAfter := d.backend().DefaultGraph(); defaultGraphKept(before, hadBefore, after, hasAfter) && d.engine.ViewGraphMatches(after.ID) {
		resolveAbandonedWrite(ctx, d.engine, scope)
		return nil
	}
	scope.Changes().RecordFallback(fallbackReason)
	d.engine.Apply(ctx, scope)
	return nil
}

// defaultGraphKept reports whether a successful SetDefaultGraph left the
// driver on a default graph no replica can have been loaded from some other
// graph than: it set the first one (before it there was none, and no load
// runs without one), or it left the one there was in place. Every supported
// dawgs makes the default immutable once set (SchemaManager.setDefaultGraph),
// so this is what a real call always reports; a dawgs that honoured a
// retarget reports false, and SetDefaultGraph falls back.
func defaultGraphKept(before model.Graph, hadBefore bool, after model.Graph, hasAfter bool) bool {
	return hasAfter && (!hadBefore || before.ID == after.ID)
}

// RefreshKinds reloads the embedded PostgreSQL driver's kind cache and then
// has the engine check the kind names its replica holds
// (engine.Engine.CheckKinds): BloodHound calls it after it added, renamed or
// deleted rows of the kind table on a connection of its own, which nothing
// else here sees. A renamed or deleted kind the replica names enters fallback
// before this returns, so the next query already answers with PostgreSQL's
// names; kinds only added cost one query.
//
// The check runs, and the driver's own error comes back unchanged, whether or
// not the reload succeeded: the change has committed either way, and dawgs
// drops cached names before it reloads them, so a reload that failed is made
// up for by a later lookup.
//
// This is no write, so there is nothing to bump the watermark for
// (ensureBumped): no row of the graph changed. A snapshot file saved from a
// view with the old names, before this call or after it, is refused by the
// next boot, which compares the two kind tables too (mergeFileKinds).
func (d *Driver) RefreshKinds(ctx context.Context) error {
	err := d.backend().RefreshKinds(ctx)
	d.engine.CheckKinds(ctx)
	return err
}

// DeleteNodesByKinds deletes nodes through the embedded PostgreSQL driver
// (a raw pooled connection, not a WriteTransaction/BatchOperation call) and
// notifies the engine of the write once it completes successfully via a
// ChangeSet kind-scoped delete criteria. The applier does not carry the
// criteria out against the replica: it uses them to choose the View's
// candidate nodes -- those includeAny/excludeAny match, by dawgs' own rule
// (apply.go's viewCandidates) -- and re-reads them by id, tombstoning only
// those PostgreSQL no longer holds, with the cascade to every edge incident
// to a deleted node, which the applier's own tombstoneNodeWithCascade
// derives directly from the View rather than needing this call to report
// anything about edges at all. See Run's doc for why an override is needed
// at all and why ensureBumped runs first, settleDeleteFailure for how an
// error is settled, and settleOverridePanic for a panic.
func (d *Driver) DeleteNodesByKinds(ctx context.Context, includeAny graph.Kinds, excludeAny graph.Kinds) error {
	scope := engine.NewWriteScope()
	ensureBumped(ctx, d.engine, scope)

	returned := false
	defer func() {
		if !returned {
			settleOverridePanic(ctx, d.engine, scope, "DeleteNodesByKinds: panicked, outcome unknown")
		}
	}()

	err := d.backend().DeleteNodesByKinds(ctx, includeAny, excludeAny)
	returned = true
	if err != nil {
		settleDeleteFailure(ctx, d.engine, scope, "DeleteNodesByKinds", err)
		return err
	}
	scope.Changes().RecordDeleteNodesByKinds(includeAny, excludeAny)
	d.engine.Apply(ctx, scope)
	return nil
}

// DeleteRelationshipsByKinds deletes relationships through the embedded
// PostgreSQL driver (a raw pooled connection, not a
// WriteTransaction/BatchOperation call) and notifies the engine of the write
// once it completes successfully via a ChangeSet kind-scoped delete
// criteria: unlike DeleteNodesByKinds, deleting relationships has no
// cascade -- removing an edge never removes a node or any other edge -- so
// kinds fully describes what this call could possibly have touched. See
// DeleteNodesByKinds' doc for the rest.
func (d *Driver) DeleteRelationshipsByKinds(ctx context.Context, kinds graph.Kinds) error {
	scope := engine.NewWriteScope()
	ensureBumped(ctx, d.engine, scope)

	returned := false
	defer func() {
		if !returned {
			settleOverridePanic(ctx, d.engine, scope, "DeleteRelationshipsByKinds: panicked, outcome unknown")
		}
	}()

	err := d.backend().DeleteRelationshipsByKinds(ctx, kinds)
	returned = true
	if err != nil {
		settleDeleteFailure(ctx, d.engine, scope, "DeleteRelationshipsByKinds", err)
		return err
	}
	scope.Changes().RecordDeleteRelationshipsByKinds(kinds)
	d.engine.Apply(ctx, scope)
	return nil
}

// settleDeleteFailure settles the engine's accounting for a Delete*ByKinds
// call that returned err.
//
// The pinned dawgs v0.8.0 runs both deletes as one autocommitted statement
// on a pooled connection (drivers/pg/driver.go's execDelete: conn.Exec, no
// transaction), so an error from the statement itself -- a cancelled
// context, a dropped connection -- can arrive AFTER PostgreSQL applied the
// delete, or while it is still at it. Only errors that provably arose before
// the statement was sent resolve as abandoned (deleteNeverExecuted); every
// other one records a fallback and Applies, so the rebuild reloads what
// PostgreSQL holds once it has finished (noteWriteOutcome). The recognized
// kind-scoped delete is not recorded on that path: the fallback's rebuild
// already reloads every row, so the criteria would add nothing. (Recording it
// would be harmless too: a criteria is applied as a keyed read-back of the
// View's candidates, so a delete that did not happen only restages rows
// PostgreSQL still has.)
func settleDeleteFailure(ctx context.Context, eng *engine.Engine, scope *engine.WriteScope, op string, err error) {
	if deleteNeverExecuted(err) {
		resolveAbandonedWrite(ctx, eng, scope)
		return
	}
	scope.Changes().RecordFallback(fmt.Sprintf("%s: outcome ambiguous: %v", op, err))
	_ = noteWriteOutcome(scope, err)
	eng.Apply(ctx, scope)
}

// deleteNeverExecuted reports whether err, returned by the embedded driver's
// DeleteNodesByKinds or DeleteRelationshipsByKinds, provably arose before
// the delete statement reached PostgreSQL. It recognizes only what the
// pinned dawgs v0.8.0 (drivers/pg/driver.go) produces before execDelete's
// conn.Exec: a connection that was never established (*pgconn.ConnectError,
// e.g. from the kind-cache refresh or the pool), execDelete's own
// "acquire connection for ..." wrap, and DeleteNodesByKinds' refusal to
// exclude undefined kinds. Anything else -- including a message a future
// dawgs rewords -- is treated as possibly executed: that costs one rebuild,
// where guessing the other way would leave the replica silently stale.
func deleteNeverExecuted(err error) bool {
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	msg := err.Error()
	return strings.HasPrefix(msg, "acquire connection for ") ||
		strings.HasPrefix(msg, "cannot exclude undefined kinds from node delete")
}
