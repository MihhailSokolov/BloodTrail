// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/specterops/dawgs/cypher/frontend"
	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/traverse"
)

// Config configures an Engine.
type Config struct {
	// Enabled gates whether TryAllShortestPaths ever attempts to serve a
	// query. false declines every call immediately (reason "disabled").
	Enabled bool

	// Dialect is the dawgs dialect whose answers the engine reproduces, the
	// linked dawgs version's (dialect.Linked, set by the driver's Open). The
	// zero value, dialect.Unknown, declines every serve attempt of an enabled
	// engine (reason "dialect"): the engine never serves on behalf of a
	// dawgs version it has not vetted.
	Dialect dialect.Dialect

	// MemoryLimit bounds a rebuilt snapshot's approximate resident size
	// (BLOODTRAIL_MEMORY_LIMIT). Zero means unbounded.
	MemoryLimit size.Size

	// SnapshotDir enables the snapshot-file boot/save cycle
	// (BLOODTRAIL_SNAPSHOT_DIR) when non-empty: Start's boot-load goroutine
	// tries loading <SnapshotDir>/graph-<id>.btsnap before falling back to
	// a full PostgreSQL rebuild (boot.go's tryLoadSnapshotFile), and
	// SaveSnapshot (persist.go) writes that same file back on a clean
	// shutdown. Empty (the zero value) disables the feature outright: no
	// file is ever read or written, and snapshotFilePath (boot.go) reports
	// so via its own ok return.
	SnapshotDir string

	// CompactEntries and CompactBytes (BLOODTRAIL_COMPACT_ENTRIES/_BYTES)
	// bound how large the write-through delta layered on the engine's
	// current View may grow, in entries and approximate bytes
	// respectively, before a background compaction folds it back into the
	// base snapshot (compact.go's maybeStartCompaction/deltaSize). Zero on
	// either field means "no bound on that dimension" -- the same
	// convention MemoryLimit uses below -- so a Config that leaves both at
	// their zero value (every existing unit test in this package that
	// never mentions compaction) never triggers one; production defaults
	// to DefaultCompactEntries/DefaultCompactBytes (compact.go) via
	// settings.go.
	CompactEntries int
	CompactBytes   size.Size

	// Log receives the engine's rebuild/serve/decline events. New defaults
	// this to slog.Default() when nil, so a zero Config is still safe to
	// log with.
	Log *slog.Logger
}

// Engine is BloodTrail's in-memory graph replica: a snapshot.Snapshot loaded
// from PostgreSQL (RebuildNow), kept current by replaying every committed
// write into it as a delta segment (Apply, apply.go), and served for
// TryAllShortestPaths/TryCypher/the builder-serving entry points while the
// engine is in stateServing.
//
// The replica is never knowingly stale: a write either replays into it
// before the writing call returns, or -- when it cannot be replayed --
// trips the engine into stateFallback, where every query goes to PostgreSQL
// until a background rebuild restores a trustworthy snapshot (enterFallback).
//
// The zero value is not usable; construct with New. Every exported method is
// safe for concurrent use. The current View is stored atomically and
// published only under applyMu, so concurrent queries from many request
// goroutines -- including queries concurrent with an Apply or a RebuildNow --
// are expected and safe: each one runs against whichever immutable View it
// loaded.
type Engine struct {
	pgDriver *pg.Driver
	pool     *pgxpool.Pool
	cfg      Config

	// gate caches what TryCypher reads off a query's translation
	// (gate_cache.go).
	gate gateCache

	snap atomic.Pointer[snapshot.View]

	// state is the serving state (stateServing/stateFallback, apply.go),
	// read by every serving entry point through serveState and written by
	// enterFallback and the fallback recovery goroutine. Its zero value is
	// stateServing: a fresh Engine is willing to serve, and is stopped from
	// actually doing so only by having no snapshot yet.
	state atomic.Int32

	// dialectState is the startup self-check's verdict on cfg.Dialect:
	// dialectPending until confirmDialect decides it, then dialectConfirmed
	// or dialectRejected for the rest of the engine's life.
	//
	// Invariant: no snapshot is published unless the dialect is confirmed.
	// Both load paths, rebuildOnce and tryLoadSnapshotFile, call
	// confirmDialect before they load, whoever calls them (the boot load, the
	// fallback recovery, RebuildNow); every other publication (Apply,
	// compaction) derives from a View one of them published.
	//
	// A rejected dialect also puts the engine in delegate mode for good:
	// every serving entry point declines with reasonDialect, and Apply and
	// the rebuild paths do nothing, as when !cfg.Enabled. cfg.Dialect keeps
	// its configured value; the state only adds "off". Read it through
	// confirmDialect and dialectOff.
	dialectState atomic.Int32

	// caseMapping is the database ctype's interpret.CaseMapping, which every
	// served query evaluates toLower()/toUpper() by: CaseMappingNone (zero)
	// until checkCaseMapping (case_mapping_check.go) records the verdict.
	caseMapping atomic.Uint32

	// dialectMu runs confirmDialect's check one caller at a time: whoever
	// finds the state pending probes under it, and a concurrent caller waits
	// for that verdict instead of probing again. The wait is not
	// context-aware: a waiting caller blocks until the probing one is done,
	// however its own context ends. dialectCheckTimeout (dialect_check.go)
	// bounds the probes at 30 s and caseMappingCheckTimeout
	// (case_mapping_check.go) the case-mapping check that follows them under
	// the same lock at another 30 s, so the wait is at most 60 s.
	dialectMu sync.Mutex

	// dialectCheckFailures counts the runs of the self-check that ended
	// without a verdict because a probe could not run (confirmDialect);
	// guarded by dialectMu. dialectCheckAttemptsOverride replaces
	// dialectCheckAttempts as the limit on them when positive; only a test
	// sets it.
	dialectCheckFailures         int
	dialectCheckAttemptsOverride int

	// applyMu serializes Apply calls with each other and with a rebuild's
	// own publish step (adoptRebuiltView), so that two writes can never
	// derive Views from the same base and drop one another's delta, and a
	// rebuild can never overwrite a delta it did not include.
	applyMu sync.Mutex

	// applyEpoch counts Apply calls. A rebuild reads it before it starts
	// loading and compares it again before publishing (adoptRebuiltView):
	// an unchanged value proves no write was applied while the load ran, and
	// therefore that the freshly loaded snapshot cannot be missing one.
	applyEpoch atomic.Uint64

	// bootGap buffers the writes that arrive while no View exists yet, so
	// the boot's snapshot-file attempt can adopt the file despite them by
	// replaying their ChangeSets onto it (bootgap.go,
	// adoptSnapshotFileView). Armed by Start when the snapshot-file feature
	// is on, disarmed the moment it can no longer matter -- the file
	// attempt concluding, or any View being adopted -- after which every
	// Apply pays one atomic load here and nothing more.
	bootGap bootGapBuffer

	// atStart is where PostgreSQL stood when Start ran, before this process
	// could write anything (captureStartState, watermark.go), or nil when it
	// was not captured. Stored once, before Start launches the boot-load
	// goroutine that reads it.
	atStart atomic.Pointer[startState]

	// fallbackRebuilding is set while EITHER of the engine's two
	// retry-until-adopted rebuild loops -- Start's boot-load goroutine
	// (runBootLoad, boot.go) or the fallback recovery goroutine
	// (runFallbackRebuild, apply.go) -- is running. Both claim it through
	// the same method (claimRebuildLoop, apply.go) before launching, so at
	// most one of the two is ever running regardless of which reaches it
	// first, and a burst of failing writes starts one recovery rebuild
	// rather than one per write.
	fallbackRebuilding atomic.Bool

	// lastTrustRebuildNano and trustRebuildPending are the trust-rebuild
	// rate limiter's state (requestTrustRebuild, apply.go): the UnixNano of
	// the last trust-restoring rebuild launch, and whether one delayed
	// launcher goroutine is already waiting out the interval. Only
	// trust-only launches -- engine serving, settledDirtyGen ahead of
	// resolvedDirtyGen -- go through them; genuine fallback recovery is
	// never rate-limited.
	lastTrustRebuildNano atomic.Int64
	trustRebuildPending  atomic.Bool

	// rebuildLoopStarts counts every claim claimRebuildLoop keeps: each time
	// its CAS on fallbackRebuilding wins and the claim is not then given
	// back to a rejected dialect -- i.e. every relaunch of either
	// retry-until-adopted rebuild loop, regardless of which of the two
	// triggered it. It only ever increases, and the increment happens
	// synchronously in the claiming goroutine, before that goroutine's own
	// "go" statement runs the loop itself. That is what makes it useful for
	// a test asserting "a relaunch happened": unlike fallbackRebuilding,
	// which the spawned loop goroutine can legitimately clear again moments
	// later (e.g. because bgCtx is already cancelled), this can never move
	// backwards, so reading it before and after is race-free regardless of
	// how the spawned goroutine happens to be scheduled. Nothing in
	// production reads it; it exists purely for test observability.
	rebuildLoopStarts atomic.Uint64

	// rebuildRequests counts the requests for a fresh load from PostgreSQL:
	// every startFallbackRebuild call (apply.go), whether it launches a loop
	// or joins the one already running. rebuildRequestsServed is the largest
	// value of it an adopted rebuild read before its load began, written only
	// under applyMu (adoptRebuiltViewFrom). A request it covers was made
	// before that load read PostgreSQL, so the adopted replica answers it.
	// rebuildLoopNeeded (apply.go) compares the two: they are what tells a
	// rebuild loop that a request no serving state records -- a snapshot
	// save's (persist.go) -- is still waiting for a load.
	rebuildRequests       atomic.Uint64
	rebuildRequestsServed atomic.Uint64

	// compacting is set while a background compaction (compact.go) is
	// running, claimed via the same CAS pattern fallbackRebuilding uses but
	// kept as its own, separate flag: a compaction and a fallback rebuild
	// are unrelated operations, and serializing them against each other
	// through a shared flag would be pure unneeded contention -- the two are
	// instead kept from racing destructively by adoptCompaction's own
	// state/base rechecks at publish time (compact.go's own doc walks
	// through why that is enough).
	compacting atomic.Bool
	// folding is the segments the running compaction captured, which a
	// segment-stack collapse leaves alone (collapseSegmentStackIfNeeded);
	// nil when none runs. Set by claimCompaction, cleared by
	// releaseCompaction.
	folding atomic.Pointer[[]*snapshot.Segment]

	// bgCtx/bgCancel scope the engine's own background work (the fallback
	// recovery goroutine, and a running compaction) to the engine's
	// lifetime rather than to any one caller's request context: the write
	// whose failure tripped the fallback has long returned by the time
	// recovery finishes, and its ctx being cancelled says nothing about
	// whether the replica should recover. Stop cancels bgCtx, which is what
	// makes an in-flight recovery goroutine -- and a compaction, at its own
	// next checkpoint, compact.go's runCompaction -- exit promptly.
	bgCtx    context.Context
	bgCancel context.CancelFunc

	// watermarkLost is set while a bump has found bloodtrail_watermark's row
	// gone and no rebuild has made it again (recreateLostWatermark,
	// watermark.go): the lineage the replica was loaded in before that, zero
	// if it had none. nil otherwise.
	watermarkLost atomic.Pointer[snapshot.Lineage]

	// overBudget records whether the most recent RebuildNow refused to
	// adopt its freshly loaded snapshot because ApproxBytes() exceeded
	// cfg.MemoryLimit. Boot load and the fallback recovery goroutine
	// (boot.go, apply.go) read this after every RebuildNow call, via
	// fallbackRetryDelay, to decide whether to back off their retry.
	overBudget atomic.Bool

	// limitPause spaces out the loads that writes over cfg.MemoryLimit cause
	// (limit_pause.go).
	limitPause limitPause

	// rebuildPanicked records whether the most recent RebuildNow ended in a
	// recovered panic (recoverRebuildPanic, background_panic.go). Boot load
	// and the fallback recovery goroutine read it after every RebuildNow
	// call, via loadRetryDelayAfter (boot.go), for the same reason they read
	// overBudget: a panic that depends on the data recurs on every attempt,
	// so retrying it on the seconds-scale backoff only re-runs a full load
	// -- and logs a full stack -- for a result already known.
	rebuildPanicked atomic.Bool

	// refusalLastLoggedNano rate-limits RebuildNow's "snapshot rebuild
	// refused" warning (shouldLogRefusal), stored as UnixNano so it can be
	// read/written with a plain atomic rather than a mutex-guarded
	// time.Time; 0 means "never logged", so the very first refusal always
	// logs.
	refusalLastLoggedNano atomic.Int64

	// rebuildAttempts counts every RebuildNow call that actually reached
	// LoadSnapshot, refused or not. Nothing in production reads it; it
	// exists purely for test observability, through RebuildCount, for the
	// write-through tests' central claim that a write is served without any
	// rebuild at all.
	rebuildAttempts atomic.Uint64

	// compactionCount counts every background compaction actually adopted
	// (compact.go's adoptCompaction, on its success path only -- a
	// discarded or failed fold never increments this). Nothing in
	// production reads it; it exists purely for test observability, through
	// CompactionCount, mirroring RebuildCount/ApplyCount's identical role --
	// the compactor's own tests assert "exactly one compaction ran" against
	// this rather than inferring it from timing.
	compactionCount atomic.Uint64

	// appliedWatermark is the ledger of pg watermark counter values this
	// engine can account for (watermarkLedger, watermark.go): every value up
	// to the first one nobody accounted for yet, plus the values resolved
	// out of order above it. A value is accounted for once a bumped
	// WriteScope's Apply/AdvanceWatermark resolved it, or once an adopted
	// snapshot's rebase covered it. Deliberately not the highest value
	// resolved: that absorbed values this engine never resolved (another
	// server's bumps, a bump still on the wire) into convergence.
	appliedWatermark watermarkLedger

	// inflightBumps counts every bump whose write has not yet been resolved
	// by Apply or AdvanceWatermark: incremented before BumpWatermark's own
	// UPDATE is even sent (and decremented again when it fails), decremented
	// exactly once per bumped scope by AdvanceWatermark. Zero is the value
	// watermarkConverged requires: nonzero means some write's pg watermark
	// counter may already have advanced while that write's own effect
	// (committed or rolled back) is not yet known to be reconciled.
	inflightBumps atomic.Int64

	// writePool is the small pool the write path's own statements -- the
	// eager watermark bump and Apply's read-back -- run on, so they never
	// draw a second connection from e.pool while their caller holds one
	// (writePathPool, writepool.go). Closed by CloseWritePool.
	writePool writePathPool

	// fences holds the failed writes PostgreSQL may not have finished with
	// (fenceWrite, write_fence.go).
	fences writeFences

	// kindRefreshes counts CheckKinds calls, so that a load can tell that one
	// was made since it began (recheckKinds).
	kindRefreshes atomic.Uint64

	// edgeKeys is the edge table's unique-key layout, read once from the
	// catalog for the lookups by (start, end, kind) that read-back and
	// hydration make (edgeTripleSQL, edgekey.go).
	edgeKeys edgeKeyLayoutCache

	// readBackTimeout overrides applyReadBackTimeout (apply.go), the bound
	// on Apply's read-back, when positive. Only a test sets it.
	readBackTimeout time.Duration

	// watermarkRebaseMu makes a rebuild's adoption and the ledger rebase
	// that goes with it one step to a convergence read
	// (readWatermarkConvergence): held for writing across adoptRebuiltView
	// and the rebase (adoptRebuiltViewAndRebase), for reading across the
	// in-flight and ledger loads.
	// Without it a reading between the two could see the adopted view with
	// the ledger not yet caught up to it -- only a needless "not converged",
	// but one a caller cannot tell apart from a real one. Taken before
	// applyMu, never while holding it.
	watermarkRebaseMu sync.RWMutex

	// dirtyGen, settledDirtyGen and resolvedDirtyGen are the watermark
	// protocol's trust generations (watermark.go). Trust is COMPUTED from
	// them -- WatermarkTrusted, whose doc carries the full soundness
	// argument -- and never stored, so nothing can ever clear a trust flag
	// out from under a write that is still in flight. All three are
	// monotonically increasing, and the invariant
	// resolvedDirtyGen <= settledDirtyGen <= dirtyGen holds at all times.
	//
	//   - dirtyGen counts every genuine watermark failure this engine has
	//     ever seen, ONCE PER WRITE SCOPE: a write scope's first eager bump
	//     failure (NoteWatermarkBumpFailure -- never ErrWatermarkUnavailable,
	//     which means this engine was never tracking a watermark at all)
	//     advances it, but that same scope's later mutating calls, which keep
	//     retrying the identical failing bump (ensureBumped's own
	//     bumped-exactly-once guard has no way to skip a bump that never
	//     succeeded), do not advance it again -- gated by the scope's own
	//     mark transitioning at most once (WriteScope.markWatermarkBumpFailed,
	//     changes_scope.go). A failed watermark-table DDL exec
	//     (ensureWatermarkTable) also advances it, unconditionally (it guards
	//     no scope to gate on). Each such failure means the pg watermark
	//     counter and this engine's own bookkeeping may have silently
	//     diverged -- a write may have landed in PostgreSQL without ever
	//     being counted -- which a snapshot-file writer must never trust as
	//     convergence even if the numbers happen to line up again by
	//     coincidence.
	//   - settledDirtyGen counts those same failures, ALSO once per write
	//     scope (the scope's mark is consumed, not merely read,
	//     WriteScope.takeWatermarkBumpFailure), once the write each one
	//     guarded is SETTLED in PostgreSQL: committed (its Apply ran) or
	//     known to have produced nothing (its driver-level call returned an
	//     error, ResolveAbandonedWrite). A DDL failure guards no write at
	//     all, so it settles itself immediately. Because both counters move
	//     by exactly one per failing scope, settledDirtyGen == dirtyGen means
	//     "every failure ever noted belongs to a write whose outcome is
	//     already final in PostgreSQL" -- a claim that would not hold if
	//     dirtyGen counted failing BUMP ATTEMPTS instead of failing SCOPES,
	//     since one scope's bump can be retried (and fail again) many times
	//     across a transaction's/batch's later mutating calls while only ever
	//     settling once.
	//   - resolvedDirtyGen is the largest settledDirtyGen value that was
	//     read BEFORE the load of a snapshot this engine went on to ADOPT
	//     (rebuildOnce/adoptRebuiltView). It is the only one of the three
	//     that is not advanced by a failure at all: it is advanced purely by
	//     evidence -- an adopted snapshot whose load began after those
	//     failures' writes had already settled, and which therefore contains
	//     them.
	dirtyGen         atomic.Uint64
	settledDirtyGen  atomic.Uint64
	resolvedDirtyGen atomic.Uint64

	// mapKind resolves a graph.Kind name to its KindID for every serving
	// path: the builder's (serve_builder.go: TryNodeCount/TryNodeFetchIDs/
	// TryNodeFetchKinds and the rel-query siblings) and servePathQuery's
	// (resolveKindsEndpoint, buildKindMask). A field rather than a direct
	// call purely so unit tests can fake kind-name resolution without a live
	// PostgreSQL connection, since these methods are themselves the entry
	// points under test, with no wrapper to hand a fake resolver into at the
	// call site. New defaults this to e.kindIDByName (below).
	mapKind func(ctx context.Context, kind graph.Kind) (int16, error)

	// mapKindNames resolves KindIDs back to their graph.Kind names, as
	// e.kindNamesByID (below) would. Same seam, same motivation, and same
	// New default (e.kindNamesByID) as mapKind above, just for the opposite
	// direction -- needed by the builder's kind listings (TryNodeFetchKinds,
	// TryRelFetchKinds, TryRelQueryRows) and by path hydration
	// (servePathQuery's pathRows.assemble) to name the kinds they return. Takes
	// the serving request's own ctx so a PostgreSQL round trip behind a
	// served answer honors the caller's deadline/cancellation.
	mapKindNames func(ctx context.Context, ids []snapshot.KindID) (graph.Kinds, error)

	// readPool is the small pool the serving path's own PostgreSQL reads --
	// hydration, and kind-table lookups for a kind the View does not name --
	// run on, so a served read never draws a second connection from e.pool
	// while its caller holds one (serveReadPool, servepool.go). Closed by
	// CloseServeReadPool.
	readPool serveReadPool

	// quietCheckMu runs stillQuiet's (hydrate.go) look under applyMu one
	// served read at a time, so that its TryLock on applyMu fails only while
	// a publication holds it, never because another served read is taking the
	// same look. Held for a handful of atomic loads; taken before applyMu,
	// and never while anything else is held.
	quietCheckMu sync.Mutex

	// writeOpenWatch warns when served reads keep declining because the
	// write path looks open with nothing moving (hydrate.go).
	writeOpenWatch writeOpenWatch

	// cleanPair is the published View paired with a PostgreSQL snapshot
	// that holds exactly its state, or nil (cleanpoint.go). Stored by
	// markCleanPoint under applyMu, withdrawn by anyone.
	cleanPair atomic.Pointer[cleanPoint]

	// exporter holds cleanPair's snapshot (cleanpoint.go).
	exporter snapshotExporter

	cleanPointCounters cleanPointCounters

	// cleanPointIdleClose and cleanPointHardCap shorten the exporter's
	// bounds when positive; only tests set them.
	cleanPointIdleClose, cleanPointHardCap time.Duration

	// beforeSnapshotExport and afterSnapshotExport, when set, run inside
	// markCleanPoint just before the snapshot is exported and just after,
	// before the write path is read: test seams that place a write
	// deterministically. Nil in production.
	beforeSnapshotExport, afterSnapshotExport func()

	// beforeSnapshotImport, when set, runs in readInViewSnapshot once the
	// read holds its connection, before the import, and an error from it
	// is that read's own refusal: a test seam. Nil in production.
	beforeSnapshotImport func() error
}

// New constructs an Engine bound to pgDriver/pool. It does not load a
// snapshot: every serving entry point declines (reason "no_snapshot") until
// RebuildNow succeeds at least once.
func New(pgDriver *pg.Driver, pool *pgxpool.Pool, cfg Config) *Engine {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	e := &Engine{pgDriver: pgDriver, pool: pool, cfg: cfg}
	e.bgCtx, e.bgCancel = context.WithCancel(context.Background())
	e.mapKind = e.kindIDByName
	e.mapKindNames = e.kindNamesByID
	return e
}

// kindNamesByID resolves KindIDs back to their graph.Kind names, in ids'
// order -- mapKindNames' production default (New, above).
//
// The serving View's kind table answers first. dawgs only ever adds rows to
// PostgreSQL's kind table; BloodHound also renames and deletes rows, on a
// connection of its own, and calls RefreshKinds after it, which ends the
// serving of a View whose names no longer match (CheckKinds). So an id the
// View names is named the same in PostgreSQL, up to the moment between such
// a change and that call, where the stock driver's kind cache is behind too.
// The View names every kind its nodes and edges carry: the load reads
// the whole table, a snapshot-file boot merges it into the file's
// (mergeFileKinds), and the applier registers each kind a write introduces.
// The View read is the current one, not the one a query captured: hydration
// names the kinds of rows it has just read from PostgreSQL, and the current
// View is at least as new as any captured one.
//
// The ids the View does not name are read from the kind table itself, in one
// query on the serving path's own pool (readKindTable over servePool), never
// through the pg driver's kind mapper: a miss in that mapper's per-instance
// cache reaches PostgreSQL through a connection of BloodHound's pool, which a
// served read must not wait for while its caller may hold one
// (serveReadPool), and dawgs v1.0 answers a missed id with an error instead
// of rereading the table. An id no kind row holds is an error, as a failed
// query is: the caller declines either way. The caller's ctx bounds the
// query.
func (e *Engine) kindNamesByID(ctx context.Context, ids []snapshot.KindID) (graph.Kinds, error) {
	kinds := make(graph.Kinds, len(ids))

	var (
		missing   []snapshot.KindID
		missingAt []int
	)
	var table *snapshot.KindTable
	if view := e.snap.Load(); view != nil {
		table = view.Kinds()
	}
	for i, id := range ids {
		if table != nil {
			if name, ok := table.Name(id); ok {
				kinds[i] = graph.StringKind(name)
				continue
			}
		}
		missing = append(missing, id)
		missingAt = append(missingAt, i)
	}
	if len(missing) == 0 {
		return kinds, nil
	}

	db := e.servePool()
	if db.pool == nil {
		return nil, fmt.Errorf("engine: kindNamesByID: kind ids %v are not in the view, and there is no pool to read the kind table on", missing)
	}
	names, _, err := readKindTable(ctx, db, "SELECT id, name FROM kind WHERE id = ANY($1::int2[])", missing)
	if err != nil {
		return nil, fmt.Errorf("engine: kindNamesByID: %w", err)
	}
	for j, i := range missingAt {
		name, ok := names[missing[j]]
		if !ok {
			return nil, fmt.Errorf("engine: kindNamesByID: no kind row holds id %d", missing[j])
		}
		kinds[i] = graph.StringKind(name)
	}
	return kinds, nil
}

// kindIDByName resolves a kind name to its KindID -- mapKind's production
// default (New, above), the name-to-id direction of kindNamesByID, on the
// same rules: the current View's kind table first (a name the View holds
// has that id in PostgreSQL, by the same argument), then one kind-table
// query on the serving path's own pool, never the pg driver's kind mapper.
// A name the kind table holds no row for is an error, errKindUnregistered,
// as a failed query is, and every caller declines on either except
// buildKindMask, which under dialect.V1 knows what PostgreSQL makes of a
// relationship kind that does not exist.
func (e *Engine) kindIDByName(ctx context.Context, kind graph.Kind) (int16, error) {
	name := kindName(kind)
	if view := e.snap.Load(); view != nil {
		if id, ok := view.Kinds().ID(name); ok {
			return id, nil
		}
	}

	db := e.servePool()
	if db.pool == nil {
		return 0, fmt.Errorf("engine: kindIDByName: kind %q is not in the view, and there is no pool to read the kind table on", name)
	}
	_, ids, err := readKindTable(ctx, db, "SELECT id, name FROM kind WHERE name = ANY($1::text[])", []string{name})
	if err != nil {
		return 0, fmt.Errorf("engine: kindIDByName: %w", err)
	}
	id, ok := ids[name]
	if !ok {
		return 0, fmt.Errorf("engine: kindIDByName: %q: %w", name, errKindUnregistered)
	}
	return id, nil
}

// errKindUnregistered reports that PostgreSQL's kind table was read and holds
// no row for a name.
var errKindUnregistered = errors.New("no kind row holds this name")

// kindsUnregistered returns nil when PostgreSQL's kind table holds none of
// names, and an error when it holds one or could not be read.
//
// A View learns a kind with the first row carrying it or at a load, so it
// lags the kind table without missing an edge, and a kind it does not name
// has no edge in it. What it cannot rule out is a name PostgreSQL holds after
// all, most of all a kind it knows by the name it had before a rename. One
// query, on the serving path's own pool, once per query naming such a kind;
// nothing is kept, since the kind can be registered at any time.
func (e *Engine) kindsUnregistered(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	db := e.servePool()
	if db.pool == nil {
		return fmt.Errorf("engine: kindsUnregistered: kinds %q are not in the view, and there is no pool to read the kind table on", names)
	}
	_, ids, err := readKindTable(ctx, db, "SELECT id, name FROM kind WHERE name = ANY($1::text[])", names)
	if err != nil {
		return fmt.Errorf("engine: kindsUnregistered: %w", err)
	}
	if len(ids) > 0 {
		return fmt.Errorf("engine: kindsUnregistered: the kind table holds %d of the kinds %q, which the view does not", len(ids), names)
	}
	return nil
}

// ApplyCount returns how many times Apply (apply.go) has been called,
// successfully or not: Apply bumps applyEpoch unconditionally, before any of
// its own early returns can fire, so this is an external, black-box way to
// prove "Apply ran" (or "did not run yet"). It exists purely for test
// observability -- the root package's driver tests assert a mutating
// capability method calls Apply on success and does not on error, and
// write_observer_test.go pins Apply's own call-ordering guarantees (e.g.
// that it runs after, not before, a delegate-issued mid-transaction commit)
// -- neither of which can reach the unexported applyEpoch field directly
// from outside this package.
func (e *Engine) ApplyCount() uint64 {
	return e.applyEpoch.Load()
}

// RebuildCount returns how many times the engine has loaded a snapshot from
// PostgreSQL (every RebuildNow call that reached LoadSnapshot, adopted or
// not). It exists for test observability: the write-through tests' central
// claim is that a write is served from the replica with no rebuild in
// between, which is exactly "this count did not change".
func (e *Engine) RebuildCount() uint64 {
	return e.rebuildAttempts.Load()
}

// CompactionCount returns how many background compactions have actually
// been adopted (compact.go's adoptCompaction). Test observability only --
// see compactionCount's own doc.
func (e *Engine) CompactionCount() uint64 {
	return e.compactionCount.Load()
}

// ViewGraphMatches reports whether the replica mirrors the graph graphID
// names: no view is published yet, or the published one was loaded from that
// graph. Driver.SetDefaultGraph asks before it settles a call as having no
// effect; the check runs under applyMu, so it sees the view an Apply or an
// adoption publishes either before or after it, never half of one. A nil
// engine mirrors nothing, so it matches.
func (e *Engine) ViewGraphMatches(graphID int32) bool {
	if e == nil {
		return true
	}
	e.applyMu.Lock()
	defer e.applyMu.Unlock()
	view := e.snap.Load()
	return view == nil || view.Base().GraphID == graphID
}

// CheckKinds compares the kinds the serving View names with PostgreSQL's
// kind table, and enters fallback if one of them has another name there or is
// gone. Driver.RefreshKinds calls it: BloodHound renames and deletes kind
// rows on a connection of its own (an asset group tag's kind follows the
// tag), which moves no watermark and runs no Apply, and then calls
// RefreshKinds. A View kept past that would go on answering to the old name.
//
// The View is taken first and PostgreSQL read afterwards. A View only ever
// names kinds whose rows had committed when it was built, so one the later
// read lacks, or holds under another name, has really changed. Rows
// PostgreSQL has and the View lacks are kinds added since, which contradict
// nothing (kindIDByName and the read-back look those up): BloodHound calls
// RefreshKinds after every registration, during ingest too, and that must
// cost no more than this one query. The View is taken under applyMu, so an
// Apply that read a new kind's row before the change has published it, and
// is compared, and a later one reads the row as it is now.
//
// The change has committed whether or not the caller is still waiting, so
// the query runs as Apply's read-back does: not on ctx's cancellation but
// under applyReadBackBound, cut short once the engine is stopping
// (cutShortAtShutdown), and a failure enters fallback, since nothing
// then vouches for the View's names. It runs on the serving path's pool
// (servePool), never on BloodHound's: a caller can hold a connection of that
// one, as an ingest batch registering its kinds does.
//
// Fallback is entered through Apply, whose epoch bump also refuses a rebuild
// that read the kind table before the change and is still loading. A load
// that is under way when there is nothing to compare, or nothing differs, is
// not refused: it finds the call counted and compares once it is adopted
// (recheckKinds).
func (e *Engine) CheckKinds(ctx context.Context) {
	if !e.cfg.Enabled || e.dialectOff() {
		return
	}
	e.kindRefreshes.Add(1)
	e.compareKinds(ctx)
}

// recheckKinds is called once a load has been adopted, with the kindRefreshes
// it read before it began: it compares the adopted View's kinds if CheckKinds
// has been called since, which may have been after the load read the kind
// table. A call counted too late for this one finds the View serving and
// compares it itself: it counts first and looks at the View afterwards, under
// the applyMu every adoption holds.
func (e *Engine) recheckKinds(ctx context.Context, refreshes uint64) {
	if e.kindRefreshes.Load() != refreshes {
		e.compareKinds(ctx)
	}
}

// compareKinds is CheckKinds' comparison; it does nothing while the engine
// serves no View.
func (e *Engine) compareKinds(ctx context.Context) {
	e.applyMu.Lock()
	view, serving := e.serveState()
	e.applyMu.Unlock()
	if !serving {
		return
	}

	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.applyReadBackBound())
	defer cancel()
	defer e.cutShortAtShutdown(cancel)()
	var reason string
	if pgKinds, err := queryKindTable(readCtx, e.servePool()); err != nil {
		reason = fmt.Sprintf("RefreshKinds: could not compare the replica's kinds with PostgreSQL's: %v", err)
	} else if changed := view.Kinds().NamesMissingFrom(pgKinds); len(changed) > 0 {
		named := changed[:min(len(changed), missingKindsLogged)]
		reason = fmt.Sprintf("RefreshKinds: kinds the replica names were renamed or deleted in PostgreSQL (%d): %s", len(changed), strings.Join(named, ", "))
	} else {
		return
	}

	scope := NewWriteScope()
	scope.Changes().RecordFallback(reason)
	e.Apply(ctx, scope)
}

// Fresh returns the engine's current View and whether the engine is
// currently willing to serve from it: a snapshot has been adopted and the
// engine is in stateServing.
//
// The first return value distinguishes the two reasons a false comes back:
// nil means no snapshot has ever been adopted (no rebuild has succeeded, or
// every attempt so far exceeded MemoryLimit); a non-nil View with false means
// the engine is in fallback, replaying-into-the-replica having failed for
// some write, until the recovery rebuild completes (apply.go).
//
// Kept as a small test-observability wrapper around serveState now that the
// poller -- its last production caller -- is retired: integration tests
// across this package and the root package still use it to assert that
// boot load or fallback recovery actually converged on a serving snapshot.
// Serving paths use serveState directly, which answers the same question
// without this method's "freshness" framing, retired along with the
// generation/marks staleness checks it used to report on.
func (e *Engine) Fresh() (*snapshot.View, bool) {
	return e.serveState()
}

// serveState returns the View a query should run against, and whether the
// engine may serve that query at all: a snapshot must have been adopted, and
// the engine must be in stateServing.
//
// This is the single serving gate every entry point shares. It replaced the
// generation/marks freshness checks retired with write-through: a published
// View already reflects every committed write (Apply publishes before the
// writing call returns), so there is no staleness left for a query to check
// against -- only whether the replica is trustworthy at all right now.
//
// The View is returned even when ok is false, so a caller can tell
// "no snapshot yet" (nil) from "in fallback" (non-nil) when choosing its
// decline reason.
func (e *Engine) serveState() (*snapshot.View, bool) {
	return servableView(e.state.Load, e.snap.Load)
}

// servableView is serveState's decision over its two loads, taken as
// functions so a test can land an adoption between them.
//
// The state is read BEFORE the View, and that order is the whole point.
// The View and the state are two separate atomics, and the one transition
// back into stateServing -- adoptRebuiltView ending a fallback -- stores the
// rebuilt View first and flips the state second. Reading the View first
// could therefore pair the View from before the fallback, which lacks the
// write whose failed Apply tripped it (and whose call has already
// returned), with the serving state the adoption has just restored. Read
// state first, a serving answer means the adoption's View store is already
// visible, so the View read next is that one or a later one. The other
// transition, serving to fallback, publishes no View: a caller that read
// serving just before it serves the View it then reads, which is
// indistinguishable from having run just before the failing write.
func servableView(loadState func() int32, loadView func() *snapshot.View) (*snapshot.View, bool) {
	serving := loadState() == stateServing
	view := loadView()
	return view, view != nil && serving
}

// RebuildNow loads a fresh snapshot.Snapshot from PostgreSQL and, if its
// approximate size and room for one write fit within cfg.MemoryLimit and no
// write was applied while it was loading, adopts it atomically as the
// engine's current View.
//
// It is the thin, error-only wrapper every caller outside this file uses;
// rebuildOnce carries the whole implementation, plus the "was it actually
// adopted" answer that boot load (Start, boot.go) and the fallback recovery
// goroutine (apply.go) need to decide whether to keep retrying.
func (e *Engine) RebuildNow(ctx context.Context, trigger string) error {
	_, err := e.rebuildOnce(ctx, trigger)
	return err
}

// rebuildOnce is RebuildNow's implementation, additionally reporting whether
// the freshly loaded snapshot was actually adopted as the engine's current
// View. adopted is false, with a nil error, in the two ways a successful load
// can still fail to be published: it exceeded cfg.MemoryLimit, or a write was
// applied while it was loading (see adoptRebuiltView).
//
// trigger names why this call is happening (triggerStartup from Start's
// boot-load goroutine, triggerFallback from the fallback recovery goroutine,
// or the literal "manual" every other caller uses -- boot.go's
// triggerStartup doc explains why that one has no shared named constant);
// it is logged verbatim in the "trigger" attr on the success, refusal, and
// not-adopted log lines below, so log consumers can tell a boot-load
// rebuild from a recovery or manual one.
//
// A snapshot that does not fit a nonzero cfg.MemoryLimit together with room
// for one write (Snapshot.NeededBytes) is dropped rather than adopted, and the
// load is ended as soon as that is certain (snapshot.Budget). Without the
// room, the first write after the adoption would trip the limit and cost
// another load, and so would the first write after that one. Whatever View
// was previously current (nil or otherwise) stays current, and the refusal is
// remembered via overBudget for the caller (boot load or fallback recovery,
// via fallbackRetryDelay) to back off on. This is not treated as a failure --
// nothing went wrong with the load -- so the error return stays nil.
//
// The refusal warning itself is rate-limited (shouldLogRefusal): the very
// first refusal always logs, and any later refusal logs again only if at
// least refusalLogInterval has passed since the last one logged --
// regardless of whether the calls in between were a retry against the exact
// same reading or a genuinely new attempt. This caps log volume for a
// sustained over-budget condition without depending on the caller's own
// retry backoff to do it alone.
//
// A panic on the rebuild's own goroutine -- in the snapshot build, the size
// check or the adoption -- is recovered into an error and a fallback
// (recoverRebuildPanic, background_panic.go) rather than ending the process.
// The load's own worker goroutines (loadNodes streams, parses and stages
// rows on an errgroup, which does not propagate a panic to its waiter) are
// covered where they run instead, and arrive here as this load's error
// (goRecovered, load.go).
func (e *Engine) rebuildOnce(ctx context.Context, trigger string) (adopted bool, err error) {
	// No snapshot is published unless the dialect is confirmed
	// (dialectState): this runs the self-check if no load has yet.
	if !e.confirmDialect(ctx) {
		return false, e.dialectRefusal()
	}
	defer e.recoverRebuildPanic(ctx, trigger, &adopted, &err)
	// Cleared per attempt, exactly as overBudget is, so both describe only
	// the rebuild that just ran; recoverRebuildPanic sets it on its way out.
	e.rebuildPanicked.Store(false)
	start := time.Now()
	// Before everything the load is judged by, so that all of it, the load's
	// own read of the counter and the lineage included, sees the row.
	e.recreateLostWatermark(ctx)
	// Read BEFORE the load begins: see adoptRebuiltView for why an unchanged
	// epoch at publish time proves this snapshot cannot be missing an applied
	// write. Not before PostgreSQL has finished with every write whose outcome
	// is unknown, which Apply has not seen yet (epochForLoad).
	epoch, err := e.epochForLoad(ctx)
	if err != nil {
		return false, err
	}
	// Also read before the load begins, and deliberately AFTER epoch: this is
	// the watermark trust generation an adoption resolves (adoptRebuiltView,
	// below). Reading it before LoadSnapshot is what gives it its meaning --
	// every watermark failure counted in it belongs to a write whose outcome
	// was already final in PostgreSQL when this value was read, so a load
	// starting after that read sees those writes' committed rows. Reading it
	// after epoch is what keeps a failure that settles DURING this load from
	// being silently skipped: Apply settles a failure before it bumps
	// applyEpoch (apply.go), so a settle this read missed necessarily bumped
	// the epoch after this call read it, and the adoption below is refused
	// rather than wrongly resolving a generation it does not contain. See
	// WatermarkTrusted (watermark.go) for the whole argument.
	settledGen := e.settledDirtyGen.Load()
	kindRefreshes := e.kindRefreshes.Load() // before the load too (recheckKinds)
	// Read before the load begins too, so every request it counts was made
	// before the load read PostgreSQL (rebuildRequestsServed's doc).
	pre := rebuildStart{
		epoch:      epoch,
		settledGen: settledGen,
		requests:   e.rebuildRequests.Load(),
		fromLoop:   trigger == triggerStartup || trigger == triggerFallback,
	}
	// Deferred (not incremented up front) so that by the time a test
	// observes rebuildAttempts advance, this call's logging decision
	// (shouldLogRefusal or the InfoContext below) has already run --
	// otherwise a test polling rebuildAttempts could race ahead of a still
	// in-flight LoadSnapshot and observe the count before the corresponding
	// log line (if any) was actually emitted. One exception: on a panic,
	// recoverRebuildPanic -- deferred earlier, so it runs later -- logs its
	// own line after this increment.
	defer e.rebuildAttempts.Add(1)

	// The watermark lineage is read only when a snapshot file could ever be
	// written from this snapshot or a descendant of it (loadSnapshot's doc).
	// Failing to read it costs nothing but that file, which is exactly why
	// it is said out loud: SaveSnapshot skips a snapshot with no lineage at
	// Debug, and nothing else would tell an operator why the file stopped
	// being written. The counter is always read: an adoption rebases the
	// watermark ledger to it (below).
	snap, loaded, err := loadSnapshotFn(ctx, e.pgDriver, e.pool, true, e.cfg.SnapshotDir != "", uint64(e.cfg.MemoryLimit))
	if over := (*snapshot.BudgetError)(nil); errors.As(err, &over) {
		e.refuseOverBudget(ctx, trigger, over.Nodes, over.Edges, over.AtLeast, false)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("engine: RebuildNow: %w", err)
	}
	if loaded.lineageErr != nil {
		e.cfg.Log.WarnContext(ctx, "bloodtrail: could not read the watermark lineage; no snapshot file will be written from this rebuild",
			slog.Any("error", loaded.lineageErr),
			slog.String("trigger", trigger),
		)
	}

	if needed := snap.NeededBytes(); e.cfg.MemoryLimit > 0 && needed > uint64(e.cfg.MemoryLimit) {
		e.refuseOverBudget(ctx, trigger, snap.NodeCount(), snap.EdgeCount(), needed, true)
		return false, nil
	}
	e.overBudget.Store(false)

	notAdopted := func() (bool, error) {
		e.cfg.Log.DebugContext(ctx, "bloodtrail: snapshot rebuild not adopted: a write was applied while it loaded",
			slog.String("trigger", trigger),
			slog.Duration("duration", time.Since(start)),
		)
		return false, nil
	}
	superseded := func() (bool, error) {
		e.cfg.Log.DebugContext(ctx, "bloodtrail: snapshot rebuild not adopted: another adoption already did its job",
			slog.String("trigger", trigger),
			slog.Duration("duration", time.Since(start)),
		)
		return false, nil
	}

	// The warm below runs outside applyMu (warmNewBase), so a write can land
	// during it and make the adoption discard the load anyway -- the same
	// window a long load already has. Checking the epoch first, one atomic
	// read, keeps that window from also covering a load an Apply has
	// overtaken already: warming one would be seconds of work the adoption
	// throws away. adoptRebuiltView still checks under the lock, which is
	// what makes the adoption sound.
	if e.applyEpoch.Load() != epoch {
		return notAdopted()
	}
	// A loop's load nothing needs any more is refused at adoption
	// (adoptRebuiltViewFrom); skip the warm it would throw away too.
	if pre.fromLoop && !e.rebuildLoopNeeded() {
		return superseded()
	}
	warmNewBase(snap)

	// An adopted snapshot also rebases the watermark ledger to the counter
	// its load read (adoptRebuiltViewAndRebase, watermark.go).
	if !e.adoptRebuiltViewAndRebaseFrom(ctx, snapshot.NewView(snap), pre, loaded) {
		if pre.fromLoop && !e.rebuildLoopNeeded() {
			return superseded()
		}
		return notAdopted()
	}

	e.cfg.Log.InfoContext(ctx, "bloodtrail: snapshot rebuilt",
		slog.Int("nodes", snap.NodeCount()),
		slog.Int("edges", snap.EdgeCount()),
		slog.Uint64("bytes", snap.ApproxBytes()),
		slog.Duration("duration", time.Since(start)),
		slog.String("trigger", trigger),
	)
	e.recheckKinds(ctx, kindRefreshes)
	return true, nil
}

// refuseOverBudget records that a load's snapshot does not fit
// cfg.MemoryLimit (overBudget), and says so at most once per
// refusalLogInterval. nodes and edges are what was read, needed is what the
// limit would have to be, and complete is false for a load that was ended
// before it had read everything, where all three are only a lower bound.
func (e *Engine) refuseOverBudget(ctx context.Context, trigger string, nodes, edges int, needed uint64, complete bool) {
	e.overBudget.Store(true)
	if !e.shouldLogRefusal() {
		return
	}
	e.cfg.Log.WarnContext(ctx, "bloodtrail: snapshot rebuild refused: exceeds memory limit",
		slog.Int("nodes", nodes),
		slog.Int("edges", edges),
		slog.Uint64("needed", needed),
		slog.Uint64("limit", uint64(e.cfg.MemoryLimit)),
		slog.Bool("read_all", complete),
		slog.String("trigger", trigger),
		slog.String("hint", memoryLimitHint),
	)
}

// memoryLimitHint is what an operator can do about a cfg.MemoryLimit that is
// too low, for the log lines that say it is.
const memoryLimitHint = "raise BLOODTRAIL_MEMORY_LIMIT above the needed bytes, or remove it"

// adoptRebuiltView publishes view as the engine's current View, but only if
// no Apply has run since epoch was read -- which rebuildOnce reads before it
// starts loading.
//
// This is what keeps a rebuild from silently discarding a written-through
// delta. A rebuild's snapshot reflects PostgreSQL as of the moment its read
// transaction began; a write that commits after that moment is invisible to
// it, while that write's own Apply has already published (or is about to
// publish) a delta segment over the OLD View. Storing the rebuilt snapshot
// unconditionally would drop that segment and serve a replica missing a
// committed write.
//
// The epoch comparison is the proof, and it is conservative in the safe
// direction. Apply bumps applyEpoch before it does anything else to the
// replica, and only once PostgreSQL has finished with its write (deferWrite,
// for a write it could not wait for, moves the epoch and holds later loads
// back); so an unchanged epoch means every write applied so far had already
// committed before this load's read
// transaction began, and is therefore included in the loaded snapshot. A
// changed epoch may or may not mean a write is actually missing -- an Apply
// for a write that committed before the load began also changes it -- so the
// rebuild is simply retried, never wrongly published.
//
// Publishing under applyMu is what makes the check meaningful: it serializes
// with Apply's own publish, so no Apply can slip between the comparison and
// the Store.
//
// Adoption is also what ENDS a fallback, whoever triggered the rebuild --
// the recovery goroutine, boot load, or a manual call. The reasoning is the
// same epoch argument: an adopted snapshot holds every write committed before
// its load began, and the epoch check rules out any write applied since, so
// the replica is complete and current again regardless of which write
// originally tripped the fallback. Tying recovery to adoption rather than to
// one goroutine is what keeps "the engine is serving again" a property of
// the data, not of who happened to reload it.
//
// settledGen is the watermark trust generation rebuildOnce read before this
// snapshot's load began (see its own doc for why "before" is load-bearing,
// and WatermarkTrusted's for the full argument). Adoption -- and ONLY
// adoption, never a load that was refused or dropped -- advances
// resolvedDirtyGen to it, which is the sole way a watermark failure is ever
// resolved. The monotonic max is what keeps a slow rebuild that started
// before a faster one from ever regressing it; every write to
// resolvedDirtyGen happens here, under applyMu, so the load/store pair needs
// no CAS loop of its own.
//
// A rebuild run by one of the two retry loops (pre.fromLoop) is refused, too,
// once nothing needs it any more (rebuildLoopNeeded, apply.go): another
// adoption -- a manual RebuildNow -- has already ended the fallback, resolved
// the trust generations and served every request while it loaded. Adopting
// it would only replace the View under a query that captured it. The check
// runs under applyMu, where the state and the epoch cannot change under it.
func (e *Engine) adoptRebuiltView(ctx context.Context, view *snapshot.View, epoch uint64, settledGen uint64) bool {
	return e.adoptRebuiltViewFrom(ctx, view, rebuildStart{epoch: epoch, settledGen: settledGen})
}

// rebuildStart is what rebuildOnce reads before its load begins, for the
// adoption to check against: applyEpoch and settledDirtyGen (adoptRebuiltView's
// doc), rebuildRequests (rebuildRequestsServed's doc), and whether one of the
// two retry loops runs the rebuild.
type rebuildStart struct {
	epoch      uint64
	settledGen uint64
	requests   uint64
	fromLoop   bool
}

// adoptRebuiltViewFrom is adoptRebuiltView with everything rebuildOnce read
// before its load; see adoptRebuiltView's doc.
func (e *Engine) adoptRebuiltViewFrom(ctx context.Context, view *snapshot.View, pre rebuildStart) bool {
	e.applyMu.Lock()
	defer e.applyMu.Unlock()

	if e.applyEpoch.Load() != pre.epoch {
		return false
	}
	if pre.fromLoop && !e.rebuildLoopNeeded() {
		return false
	}
	// The derived read indexes are built before the base is published,
	// rather than left for whichever query arrives first -- see
	// Snapshot.Warm. rebuildOnce has built them already, outside this lock
	// (warmNewBase), so this finds them done.
	view.Base().Warm()
	e.snap.Store(view)
	e.withdrawCleanPoints()
	e.resolvedDirtyGen.Store(maxWatermark(e.resolvedDirtyGen.Load(), pre.settledGen))
	e.rebuildRequestsServed.Store(maxWatermark(e.rebuildRequestsServed.Load(), pre.requests))

	// A pg-loaded snapshot read post-write state, so whatever the boot gap
	// buffer was still holding is already in this view -- disarm it rather
	// than let it accumulate until the file attempt gets around to
	// concluding (bootgap.go's deactivate doc).
	e.bootGap.deactivate()

	// Only after the View store above: serveState reads the state first and
	// relies on a serving state never becoming visible before the View it
	// serves (servableView).
	if e.state.CompareAndSwap(stateFallback, stateServing) {
		e.cfg.Log.InfoContext(ctx, "bloodtrail: fallback exited")
	}
	// A loop still waiting to do what this adoption has just done must look
	// again and end, rather than hold its gate until the pause is over.
	e.limitPause.end()
	return true
}

// refusalLogInterval rate-limits RebuildNow's "snapshot rebuild refused"
// warning (shouldLogRefusal): a sustained over-budget condition should not
// spam the log on every retry attempt.
const refusalLogInterval = 10 * time.Minute

// shouldLogRefusal reports whether RebuildNow's memory-limit refusal warning
// should be logged now: true the very first time it is ever called (the
// zero value of refusalLastLoggedNano means "never logged"), then at most
// once per refusalLogInterval after that, regardless of how many refused
// RebuildNow calls happen in between -- a pure sliding window, with no
// notion of a successful rebuild "resetting" the window. A stamp ahead of the
// clock means the clock was set back since, and counts as an elapsed interval
// too (trustRebuildDelay, apply.go, for the same reason).
func (e *Engine) shouldLogRefusal() bool {
	last := e.refusalLastLoggedNano.Load() // before the clock, as trustRebuildDelay's callers do
	now := time.Now()
	if elapsed := now.Sub(time.Unix(0, last)); last != 0 && elapsed >= 0 && elapsed < refusalLogInterval {
		return false
	}
	e.refusalLastLoggedNano.Store(now.UnixNano())
	return true
}

// Decline reasons TryAllShortestPaths and TryCypher log at Debug under the
// "reason" attr.
const (
	reasonDisabled = "disabled"
	// reasonDialect fires on every serving path, right after reasonDisabled,
	// when cfg.Dialect is dialect.Unknown (the linked dawgs version is not in
	// the dialect table) or the startup self-check rejected it (dialectOff):
	// the engine does not know which answers PostgreSQL gives and must not
	// answer for it.
	reasonDialect    = "dialect"
	reasonNoSnapshot = "no_snapshot"
	// reasonFallback fires whenever the engine is in stateFallback (apply.go):
	// some write could not be replayed into the in-memory replica, so the
	// replica is not known to match PostgreSQL and nothing may be served from
	// it until the recovery rebuild completes. It is the single reason that
	// replaced the retired freshness declines ("stale", from the
	// write-generation check, and "kind_stale", from the kind-scoped marks):
	// with write-through, a published View already reflects every committed
	// write, so a query is never declined for being behind -- only for the
	// replica being untrustworthy as a whole.
	reasonFallback     = "fallback"
	reasonUnresolvable = "unresolvable"
	reasonTooLarge     = "too_large"
	reasonMemoryLimit  = "memory_limit"
	reasonHydration    = "hydration"
	reasonError        = "error"
	// reasonSelfEndpoint fires when the resolved roots and terminals share a
	// node and pq.ExcludeSelf is false: PostgreSQL's own shortest-path query
	// aborts entirely the instant a root that is also a terminal has an
	// outgoing edge (see traverse.SelfEndpointConflict's doc for the underlying
	// SQL guard), so the engine declines outright rather than risk serving
	// an answer PostgreSQL itself cannot produce for the same request.
	reasonSelfEndpoint = "self_endpoint"
	// reasonParams is TryCypher-only: a non-empty params map means the
	// caller intends to bind $parameters, which BloodHound's cypher endpoint
	// (ops.FetchByQuery) never sends on its own -- it always calls
	// tx.Query(query, map[string]any{}) -- so a non-empty map can only mean
	// a caller bound $parameters the interpreter has no way to honor
	// (interpret.Plan's accepted shape rejects any $parameter reference
	// outright, so this is also a cheap, snapshot-free pre-check before
	// parsing is even attempted).
	reasonParams = "params"
	// reasonUnsupported is TryCypher-only: covers a text holding a NUL byte,
	// which PostgreSQL refuses wherever it stands, a text that fails to
	// parse at all (frontend.ParseCypher, the same dawgs Cypher frontend and
	// zero-filter *frontend.Context the real pg-backed driver's own
	// compileText uses -- see drivers/pg/compiler.go@v0.8.0 -- returned an
	// error) and a text that parses but interpret.Plan declines (ok=false):
	// all mean exactly the same thing to a caller of TryCypher --
	// "delegate the whole query to PostgreSQL, which will parse/plan it
	// itself" -- and PostgreSQL's own driver re-parses the identical text
	// from scratch, so a parse failure's own error content is deliberately
	// never logged here (only the fact that this reason fired); logging it
	// would just duplicate whatever error the caller's own eventual
	// PostgreSQL round trip already surfaces.
	reasonUnsupported = "unsupported"
	// reasonMultiGraph fires on every serving path -- TryCypher,
	// servePathQuery, and every builder entry point (serveGate) -- when
	// snapshot.LoadSnapshot flagged the database as holding nodes in more than
	// one graph (Snapshot.MultiGraph). PostgreSQL's reads are not scoped by
	// graph (dawgs' translator uses the graph id only for CREATE), so a count,
	// listing or path query there spans every graph, while the replica holds
	// only the default graph: serving from it would answer short. Declining
	// hands the query to PostgreSQL, which sees all of them.
	reasonMultiGraph = "multi_graph"
	// reasonTranslateGate is TryCypher-only: translateGateOK (gate.go)
	// reported that dawgs' own PostgreSQL translator would not also accept
	// this query, so serving it from memory could produce a result
	// PostgreSQL itself would never return. See gate.go's package doc for
	// why this check exists at all. It also fires when the translation is one
	// PostgreSQL answers otherwise than the query is written
	// (translatesAsWritten, gate_answer.go), or unrolls other ranges into
	// fixed steps than the plan expects (gateQuestion.unrolledRanges).
	reasonTranslateGate = "translate_gate"
	// reasonShortestSemantics: PostgreSQL's answer to the query's shortest paths
	// is not one the engine reproduces. In TryCypher, the query plans an
	// allShortestPaths() step but its translation does not say which of
	// PostgreSQL's answers it gets (traverse.ModeAll or traverse.ModeAllPerPair)
	// -- its asp harnesses disagree, it has none, or (dialect.V1) it calls one
	// whose answer the engine does not reproduce (harnessSemantics, gate.go) --
	// or the answer is the overall shortest one and the WHERE holds a pattern
	// predicate (interpret.Query.AllShortestPathsHavePatternPredicate). Under
	// dialect.V1 it also covers a shortest-path query, Cypher or
	// FetchAllShortestPaths, in a read transaction PostgreSQL refuses shortest
	// paths in (shortestPathTxStable).
	reasonShortestSemantics = "shortest_semantics"
	// reasonBudget is TryCypher-only: interpret.Execute reported
	// interpret.ErrBudget -- the query's row or work budget (maxCypherRows/
	// maxCypherWork, serve_cypher.go) was exceeded during materialization.
	reasonBudget = "budget"
	// reasonCollation is TryCypher-only: interpret.Execute reported
	// interpret.ErrCollation -- an ORDER BY or comparison whose result
	// depends on PostgreSQL's own collation (string ordering), which this
	// interpreter never attempts to reproduce locally.
	reasonCollation = "collation"
	// reasonPanic is TryCypher-only: safeExecuteCypher or
	// buildCypherRowsResult (serve_cypher.go) recovered a panic that
	// occurred while executing the query or materializing its result -- a
	// fail-safe backstop. This is deliberately never
	// expected to fire in practice (every panic this recovers from would
	// itself be a bug elsewhere in the interpreter/materialization layer),
	// but its existence is what makes "a panic reaching TryCypher's caller
	// after TryCypher has already returned true" impossible regardless of
	// what future such bug might otherwise cause one -- an unrecoverable
	// false serve, unlike every other decline reason here, which merely
	// falls back to PostgreSQL.
	reasonPanic = "panic"
	// reasonNumberSpelling is TryCypher-only, under dialect.V1: the answer
	// returns a node (alone or on a path) holding a number whose stored
	// spelling is not the canonical rendering of its float64 -- 9007199254740993,
	// 9223372036854775807, 1.0 -- so the replica, which keeps only the
	// float64, cannot give it back as dawgs v1.0 does: an exact int64, or a
	// float64 because of its spelling (errNumberSpelling, serve_cypher.go).
	// Under dialect.Legacy PostgreSQL returns the float64 too, so this never
	// fires there.
	reasonNumberSpelling = "number_spelling"
	// reasonColumnNames is TryCypher-only, under dialect.V1: the column
	// names cannot be read off the query's translation -- its final SELECT
	// does not list one column per RETURN item, names one with an alias
	// PostgreSQL would reject, or leaves one bare that is not a function
	// call (translatedColumnNames, keys_v1.go).
	reasonColumnNames = "column_names"
	// reasonSortKey is TryCypher-only, under dialect.V1: the plan sorts by a
	// RETURN alias that also names a binding, or that the ORDER BY writes in
	// parentheses, and the query's translation does not sort by that alias
	// or its expression (interpret.Query.OrderAliasesV1,
	// translatedOrderFollowsAliases in keys_v1.go).
	reasonSortKey = "sort_key"
	// reasonUnknownKind is TryCypher-only, under dialect.V1: a relationship
	// pattern names a kind the View does not hold, and PostgreSQL's kind
	// table holds it, or could not be read (interpret.Query.
	// UnregisteredEdgeKinds, kindsUnregistered).
	reasonUnknownKind = "unknown_kind"
)

// TryAllShortestPaths attempts to serve pq entirely from the engine's
// current snapshot, returning (paths, true) on success. It returns
// (nil, false) whenever the engine cannot, or chooses not to, serve the
// query itself, in which case the caller must delegate to PostgreSQL. Every
// decline is logged at Debug with a "reason" attr (see the reason* consts
// above); a successful serve is logged at Info.
//
// The actual pipeline lives in servePathQuery, shared with TryCypher; see
// its doc for the seven numbered steps.
func (e *Engine) TryAllShortestPaths(ctx context.Context, tx graph.Transaction, pq recognize.PathQuery) (graph.PathSet, bool) {
	start := time.Now()

	hydrated, served := e.servePathQuery(ctx, tx, pq)
	if !served {
		return nil, false
	}

	e.cfg.Log.InfoContext(ctx, "bloodtrail: path engine served",
		slog.String("mode", modeLabel(pq.Mode)),
		slog.Int("paths", len(hydrated)),
		slog.Duration("duration", time.Since(start)),
	)

	return hydrated, true
}

// cypherServedLogMessage is the exact message TryCypher logs, at Debug --
// the spec'd level for cypher serving, one level quieter than
// servePathQuery's own Info "bloodtrail: path engine served" line (a cypher
// query is expected to run far more often than a shortest-path one, the
// same volume argument serve_builder.go's own Debug-level served line makes)
// -- whenever it serves a query entirely from the interpreter/snapshot, so
// an e2e/observability test can grep for it. It gets its own distinct
// marker text rather than reusing servePathQuery's: unlike that pipeline,
// TryCypher no longer routes through servePathQuery at all, so the two
// entry points' served events need to stay independently distinguishable
// in the log regardless of level.
const cypherServedLogMessage = "bloodtrail: cypher engine served"

// TryCypher attempts to serve text (a Cypher query string, as sent to
// BloodHound's cypher endpoint) entirely from the engine's current snapshot,
// returning (result, true) on success. It returns (nil, false) whenever the
// engine cannot, or chooses not to, serve the query itself, in which case
// the caller must delegate to PostgreSQL -- always correct, since every
// decline below either means the interpreter never claimed to support this
// shape, or means dawgs' own PostgreSQL translator itself would not accept
// it either (translateGateOK), or means only PostgreSQL can settle the
// question authoritatively (an engine in fallback, a collation-dependent
// comparison).
//
// tx is accepted purely to keep this signature identical to
// TryAllShortestPaths' and to wrappedTransaction.Query's one call site
// (transaction.go): unlike the retired recognize.FromCypher/servePathQuery
// pipeline (which used tx for live-PG Criteria endpoint resolution),
// interpret.Plan/Execute never touch a transaction at all -- the
// interpreter's entire read happens against the in-memory snapshot, so tx
// goes completely unused here.
//
// params must be empty (nil or a zero-length map) to be served -- see
// reasonParams' own doc for why a non-empty map can only mean unhonorable
// bound parameters.
//
// Pipeline (each step's failure declines with its own reason -- see the
// reason* consts above -- logged at Debug by e.decline; every false return
// leaves the caller to delegate to PostgreSQL, which is always correct):
//
//  1. cfg.Enabled -- decline reasonDisabled, matching servePathQuery's own
//     identical first check: an operator disabling the engine must disable
//     every serving path, cypher included, not just TryAllShortestPaths.
//     Then cfg.Dialect -- decline reasonDialect under dialect.Unknown or a
//     rejected dialect (dialectOff), the same pair of checks every serving
//     path opens with.
//
//  2. len(params) > 0 -- decline reasonParams.
//
//  3. text holds a NUL byte, which PostgreSQL accepts in no statement and
//     no parameter, or fails to parse (frontend.ParseCypher, the same
//     zero-filter *frontend.Context and dawgs Cypher frontend the real
//     pg-backed driver's own compileText uses) -- decline
//     reasonUnsupported, logging only the reason, never the parse error's
//     own content (see reasonUnsupported's doc).
//
//  4. no snapshot has ever been adopted (serveState returns a nil View) --
//     decline reasonNoSnapshot.
//
//  5. interpret.Plan(rq, snap, cfg.Dialect) not ok -- decline
//     reasonUnsupported.
//
//  6. snap.MultiGraph -- decline reasonMultiGraph.
//
//  7. translateGate(ctx, cypher.Copy(rq), snap, cfg.Dialect) not ok -- decline
//     reasonTranslateGate. The verdict, and what the steps below read off
//     the translation, is cached per query text and reused while every
//     input of the translation is unchanged (gateCache, gate_cache.go). For
//     a query that plans an allShortestPaths()
//     step, the same translation also says how PostgreSQL resolves it
//     (harnessSemantics), which the interpreter must follow
//     (Env.AllShortestPerPair); a translation with no asp harness, or with
//     harnesses that disagree, declines reasonShortestSemantics. A *copy*
//     of rq is handed to the gate, never rq
//     itself: dawgs' own translator's optimizer can mutate the AST it is
//     given in place (translateGateOK's own doc), and interpret.Plan's
//     Query IR (already built from rq at step 5) holds direct pointers into
//     rq's own WHERE expression nodes for interpret.Execute to evaluate at
//     step 8 -- handing the gate rq itself could silently corrupt those
//     nodes out from under Execute before it ever runs. See
//     TestTranslateGateOKCopyLeavesOriginalASTUntouched and
//     TestQueryIRIndependentOfASTCopyMutation (gate_test.go) for the
//     regression tests proving this can never leak into a served result.
//     Under dialect.V1 the same translation also names the columns
//     (translatedColumnNames), since an optimizer lowering can name one
//     differently from the projection path the planner models; names it
//     cannot read decline reasonColumnNames. It also says what an ORDER BY
//     name the plan could not settle on its own sorts by
//     (Query.OrderAliasesV1); one that is not the alias declines
//     reasonSortKey.
//     Under dialect.V1, a query whose text names a shortest path, run in a
//     read transaction PostgreSQL refuses shortest paths in, declines
//     reasonShortestSemantics first (shortestPathTxStable).
//
//  8. the engine is in fallback (serveState's own bool, captured at step 4
//     alongside the View) -- decline reasonFallback. Deliberately checked
//     here, after the gate rather than immediately after step 4, preserving
//     the pipeline order the retired freshness check had: whether to even
//     attempt planning and gating a query does not depend on the serving
//     state, only whether to actually execute it against snap does. With
//     write-through, snap is not a might-be-behind copy that a concurrent
//     write invalidates mid-query -- it is an immutable View that was current
//     when this call captured it, and a write landing during execution
//     publishes a NEW View for the next query rather than making this one
//     wrong. The one re-check is step 10's, for the part of the answer read
//     from PostgreSQL rather than from snap.
//     Then, under dialect.V1, a relationship kind the plan found missing from
//     snap must be missing from PostgreSQL's kind table too
//     (kindsUnregistered) -- decline reasonUnknownKind.
//
//  9. interpret.Execute, run via safeExecuteCypher (serve_cypher.go) rather
//     than called directly -- its sentinel errors map to specific reasons
//     (see cypherExecReason), any other error declines reasonError, and a
//     recovered PANIC (a fail-safe backstop: this
//     interpreter is not proven panic-free by construction, and a panic
//     reaching a caller after TryCypher has already returned true would be
//     an unrecoverable false serve) declines reasonPanic.
//
//  10. Collect every database edge id any OutEdge/OutPath column in the
//     result references (collectEdgeIDs); if any exist, hydrate their
//     properties (hydrateEdgePropsByID) -- decline reasonHydration on
//     failure. Edge properties are the one thing the replica does not hold,
//     so this round trip reads them straight from PostgreSQL, on the serving
//     path's own pool (servePool). The rows must describe the state of the
//     graph snap does (completeFromPostgres): they are read inside the
//     snapshot of snap's clean point when it has one (cleanpoint.go), and
//     otherwise this also declines reasonHydration when a write may have
//     committed in PostgreSQL without being in snap: one open when snap was
//     captured (writeQuiet, sampled just before step 4), or one opened or
//     applied since (stillQuiet, after the round trip).
//
//  11. Build the served result via buildCypherRowsResult (serve_cypher.go),
//     which -- the same recovered-panic fail-safe as step 9 -- eagerly materializes
//     every row right there, under its own recover, rather than the lazy,
//     one-row-at-a-time materialization a graph.Result normally performs
//     inside Next(): a panic during materialization must be caught HERE,
//     before TryCypher returns true, not later inside some caller's own
//     Next() loop after TryCypher already committed to serving. Declines
//     reasonPanic on a panic; rows are already capped at maxCypherRows, so
//     materializing all of them upfront costs nothing eager evaluation
//     wouldn't have cost lazily anyway. Values are materialised under
//     cfg.Dialect's rules, and under dialect.V1 a node to return that holds
//     a number the replica cannot spell back declines reasonNumberSpelling.
//
// A successful serve logs cypherServedLogMessage at Debug.
func (e *Engine) TryCypher(ctx context.Context, tx graph.Transaction, text string, params map[string]any) (graph.Result, bool) {
	start := time.Now()

	if !e.cfg.Enabled {
		e.decline(ctx, reasonDisabled, nil)
		return nil, false
	}
	if e.cfg.Dialect == dialect.Unknown || e.dialectOff() {
		e.decline(ctx, reasonDialect, nil)
		return nil, false
	}

	if len(params) > 0 {
		e.decline(ctx, reasonParams, nil)
		return nil, false
	}

	if strings.IndexByte(text, 0) >= 0 {
		e.decline(ctx, reasonUnsupported, nil)
		return nil, false
	}

	rq, err := frontend.ParseCypher(frontend.NewContext(), text)
	if err != nil || rq == nil {
		e.decline(ctx, reasonUnsupported, nil)
		return nil, false
	}

	// Sampled before the View is captured: see writeQuiet.
	quiet := e.sampleWriteQuiet()
	snap, serving := e.serveState()
	if snap == nil {
		e.decline(ctx, reasonNoSnapshot, nil)
		return nil, false
	}
	// The clean point paired with snap, if any (cleanpoint.go): rows read
	// inside its snapshot describe snap's state whatever writes are open.
	cp := e.cleanPointFor(snap)

	q, ok := interpret.Plan(rq, snap, e.cfg.Dialect)
	if !ok {
		e.decline(ctx, reasonUnsupported, nil)
		return nil, false
	}

	if snap.MultiGraph() {
		e.decline(ctx, reasonMultiGraph, nil)
		return nil, false
	}

	// The gate translates a fresh copy, never rq itself -- see this
	// method's own step 7 doc -- or reuses the verdict of an earlier
	// translation with the same inputs (gate_cache.go).
	verdict := e.gate.gateVerdictFor(ctx, text, rq, snap, e.cfg.Dialect, gateQuestion{
		allShortest:    q.HasAllShortestPaths(),
		unrolledRanges: q.UnrolledRanges(),
		columns:        len(q.Returning.Items),
		sortItems:      len(q.Order),
		orderChecks:    q.OrderAliasesV1,

		unregisteredEdgeKinds: q.UnregisteredEdgeKinds,
	})
	if !verdict.translated || !verdict.asWritten {
		e.decline(ctx, reasonTranslateGate, nil)
		return nil, false
	}
	if e.cfg.Dialect != dialect.Legacy && !shortestPathTxStable(tx) && mentionsShortestPath(text) {
		e.decline(ctx, reasonShortestSemantics, nil)
		return nil, false
	}
	perPair := false
	if q.HasAllShortestPaths() {
		switch verdict.semantics {
		case allShortestOverall:
			// The shortest length is the one over the pairs the search is
			// given, and PostgreSQL's search is not given the pairs a pattern
			// predicate leaves, but all of them.
			if q.AllShortestPathsHavePatternPredicate() {
				e.decline(ctx, reasonShortestSemantics, nil)
				return nil, false
			}
		case allShortestPerPair:
			perPair = true
		default:
			e.decline(ctx, reasonShortestSemantics, nil)
			return nil, false
		}
	}
	var columnNames []string
	if e.cfg.Dialect == dialect.V1 {
		if !verdict.namesOK {
			e.decline(ctx, reasonColumnNames, nil)
			return nil, false
		}
		columnNames = verdict.columnNames
		if !verdict.orderOK {
			e.decline(ctx, reasonSortKey, nil)
			return nil, false
		}
	}

	if !serving {
		e.decline(ctx, reasonFallback, nil)
		return nil, false
	}

	// Asked after snap was captured, and nothing more is needed: a kind with
	// an edge in snap is one snap names, whatever became of its row since.
	if err := e.kindsUnregistered(ctx, q.UnregisteredEdgeKinds); err != nil {
		e.decline(ctx, reasonUnknownKind, err)
		return nil, false
	}

	// An answer that returns an edge or a path is completed with PostgreSQL's
	// rows, which the guard below refuses whenever a write was open when snap
	// was captured and snap has no clean point: decline it now rather than
	// execute it for nothing. The guard after the round trip is what makes
	// serving sound; this only saves the work under write load.
	if !quiet.quiet && cp == nil && projectsEdgeOrPath(q) {
		e.declineWriteOpen(ctx)
		return nil, false
	}

	env := &interpret.Env{Snap: snap, Now: time.Now(), Dialect: e.cfg.Dialect, CaseMapping: e.caseMappingVerdict(), AllShortestPerPair: perPair, Ctx: ctx}
	rs, err := safeExecuteCypher(env, q, interpret.Budgets{MaxRows: maxCypherRows, MaxWork: maxCypherWork, MaxLiveRows: maxCypherLiveRows})
	if err != nil {
		e.decline(ctx, cypherExecReason(err), err)
		return nil, false
	}
	if columnNames != nil {
		rs.Keys = columnNames
	}

	var edgeProps map[uint64]*graph.Properties
	edgeIDs, err := collectEdgeIDs(ctx, snap, rs)
	if err != nil {
		e.decline(ctx, cypherExecReason(err), err)
		return nil, false
	}
	if len(edgeIDs) > 0 {
		// Edge properties are the one part of an edge the replica does not
		// hold, so they are read from PostgreSQL directly. The rest of the
		// row comes from snap, so the two must describe one state of the
		// graph: a write that committed in PostgreSQL without being in snap
		// would pair its edge properties with snap's older nodes. Read
		// inside snap's clean point, or declined unless no write can have
		// done so (completeFromPostgres).
		graphID := snap.Base().GraphID
		if !e.completeFromPostgres(ctx, quiet, cp, snap, func(db planSafeDB) (err error) {
			edgeProps, err = hydrateEdgePropsByID(ctx, db, graphID, edgeIDs)
			return err
		}) {
			return nil, false
		}
	}

	result, err := buildCypherRowsResult(ctx, snap, rs, projectionValueKindsAs(q, e.cfg.Dialect), edgeProps, e.cfg.Dialect)
	if err != nil {
		e.decline(ctx, cypherExecReason(err), err)
		return nil, false
	}

	// A query that ran a shortest-path search also names the strategy that
	// served it (traverse.Strategy), so a deployment can tell which one a
	// slow or surprising answer took; every other served line is unchanged.
	if strategy := rs.ShortestPathStrategy; strategy != traverse.StrategyNone {
		e.cfg.Log.DebugContext(ctx, cypherServedLogMessage,
			slog.String("op", "cypher"),
			slog.Int("rows", len(rs.Rows)),
			slog.Duration("duration", time.Since(start)),
			slog.String("strategy", string(strategy)),
		)
	} else {
		e.cfg.Log.DebugContext(ctx, cypherServedLogMessage,
			slog.String("op", "cypher"),
			slog.Int("rows", len(rs.Rows)),
			slog.Duration("duration", time.Since(start)),
		)
	}

	return result, true
}

// stableReadReporter is implemented by the root package's read wrapper,
// which knows the options its ReadTransaction was opened with.
type stableReadReporter interface {
	// StableOrAutocommit reports whether the read runs with no explicit
	// transaction or in a READ WRITE REPEATABLE READ or SERIALIZABLE one.
	StableOrAutocommit() bool
}

// shortestPathTxStable reports whether dawgs v1.0's PostgreSQL runs
// shortest-path queries in the read transaction tx belongs to. A read opened
// with no isolation option runs autocommit there, and dawgs' own
// OptionSetTransactionIsolation gives REPEATABLE READ or SERIALIZABLE a READ
// WRITE transaction; both run them. An explicit transaction at a lower level,
// or at either of those two with READ ONLY kept, is READ ONLY, and every v1.0
// shortest-path function creates temporary tables, so PostgreSQL refuses
// each such query with SQLSTATE 25006 (and, in dawgs v1.0.2, would translate
// allShortestPaths with its legacy lowering besides). The engine must not
// answer what PostgreSQL refuses. A transaction that does not report (a bare
// dawgs transaction a test or tool passes in) counts as stable: production
// reads always reach the engine through the reporting wrapper, and those
// callers open their reads without options. Under dialect.Legacy the
// transaction does not matter and this is not consulted.
func shortestPathTxStable(tx graph.Transaction) bool {
	if reporter, ok := tx.(stableReadReporter); ok {
		return reporter.StableOrAutocommit()
	}
	return true
}

// mentionsShortestPath reports whether Cypher text contains "shortestpath"
// in any letter case: the test dawgs v1.0's transaction.Query applies
// (sqlGenerationQueryClass) before it prepares the shortest-path workspaces,
// which already fails in a READ ONLY transaction. Every shortestPath() and
// allShortestPaths() pattern passes it.
func mentionsShortestPath(text string) bool {
	return strings.Contains(strings.ToLower(text), "shortestpath")
}

// servePathQuery is the pipeline TryAllShortestPaths and TryCypher both
// serve a recognized recognize.PathQuery through, returning (paths, true) on
// success and (nil, false) the instant any step declines (each decline
// already logged at Debug by the failing step; callers add nothing further
// on the false path).
//
// Pipeline:
//  0. ctx.Err() -- decline "error" for a request that is already cancelled
//     or past its deadline, before any work, and thread ctx into the
//     traversal (traverse.Query.Ctx) so one cancelled part-way through
//     stops at the traversal's next check. Without this a cancelled request
//     was traversed and hydrated in full and answered, where the PostgreSQL
//     shortest-path query this stands in for answers the same context with
//     its cancellation -- which is what the wrapper's fallback then
//     returns. Checked first, mirroring TryNodeCount/TryRelCount
//     (serve_builder.go).
//  1. cfg.Enabled, cfg.Dialect, then serveState() -- decline "disabled" /
//     "dialect" / "no_snapshot" / "fallback" -- then snap.MultiGraph() --
//     decline "multi_graph".
//     Under dialect.V1, also decline "shortest_semantics" in a read
//     transaction PostgreSQL refuses shortest paths in
//     (shortestPathTxStable). Then decline "hydration" (declineWriteOpen)
//     if a write was open when snap was captured (writeQuiet, sampled just
//     before serveState) and the answer cannot use a clean point -- snap
//     has none (cleanpoint.go), or the query has a criteria endpoint --
//     before any endpoint is resolved: step 6's guard would refuse whatever
//     path the search found.
//  2. Resolve pq.Start/pq.End into traverse.Endpoint values (decline
//     "unresolvable" on error, including an e.mapKind failure for a
//     Kinds-constrained endpoint -- see resolveKindsEndpoint's doc).
//  3. Unless pq.ExcludeSelf, decline "self_endpoint" if the resolved roots
//     and terminals share a node with an outgoing edge
//     (traverse.SelfEndpointConflict): PostgreSQL's own shortest-path query
//     cannot serve that request either, so the engine defers rather than
//     risk an answer PostgreSQL itself would refuse. Under dialect.V1 a
//     shared node declines whether or not it has an outgoing edge
//     (traverse.EndpointsIntersect): dawgs v1.0.2 refuses every such pair,
//     and v1.0.0's answer for one without an edge (nothing) is what
//     PostgreSQL gives the declined call.
//  4. Build the edge KindMask from pq.EdgeKinds (decline "error" if mapping
//     one of pq.EdgeKinds through e.mapKind fails). Take the hop
//     bound from the dialect (Dialect.ExpansionDepthCap); one that is not
//     positive declines "dialect".
//  5. traverse.AllShortestPaths (decline "too_large" / "memory_limit" /
//     "error").
//  6. Hydrate the resulting dense paths into graph.Path values, on the
//     serving path's own pool (servePool), inside the snapshot of snap's
//     clean point when it has one, naming their kinds through
//     e.mapKindNames, View first (kindNamesByID), once the rows are read
//     (decline "hydration" on error).
//
// snap is an immutable View that was current the moment step 1 captured it,
// and every committed write publishes a new View of its own (apply.go)
// rather than invalidating an in-flight query's, so the traversal itself
// needs no re-check. Step 6's rows are another matter: they are read from
// PostgreSQL after the traversal, and must describe the state of the graph
// snap does, as must an endpoint step 2 looks up in PostgreSQL by criteria.
// When snap has a clean point (cleanpoint.go), step 6 reads its rows inside
// the clean point's snapshot, which holds exactly snap's state, so they need
// no further check (completeFromPostgres). Otherwise, and always for an
// answer with a criteria endpoint (looked up outside that snapshot), a
// non-empty answer, or any answer with such an endpoint, declines
// "hydration" when a write may have committed in PostgreSQL without being in
// snap: one open when snap was captured (writeQuiet, sampled just before
// it), or one opened or applied since (stillQuiet, after the hydration).
// The first is known before any work, so step 1 declines on it already, for
// every request, an answer with no path and no criteria endpoint included.
func (e *Engine) servePathQuery(ctx context.Context, tx graph.Transaction, pq recognize.PathQuery) (graph.PathSet, bool) {
	if err := ctx.Err(); err != nil {
		e.decline(ctx, reasonError, err)
		return nil, false
	}

	if !e.cfg.Enabled {
		e.decline(ctx, reasonDisabled, nil)
		return nil, false
	}
	if e.cfg.Dialect == dialect.Unknown || e.dialectOff() {
		e.decline(ctx, reasonDialect, nil)
		return nil, false
	}

	// Sampled before the View is captured: see writeQuiet.
	quiet := e.sampleWriteQuiet()
	snap, serving := e.serveState()
	if !serving {
		reason := reasonFallback
		if snap == nil {
			reason = reasonNoSnapshot
		}
		e.decline(ctx, reason, nil)
		return nil, false
	}

	if snap.MultiGraph() {
		e.decline(ctx, reasonMultiGraph, nil)
		return nil, false
	}

	if e.cfg.Dialect != dialect.Legacy && !shortestPathTxStable(tx) {
		e.decline(ctx, reasonShortestSemantics, nil)
		return nil, false
	}

	// An endpoint given by criteria is looked up in PostgreSQL, through tx
	// (resolveCriteriaEndpoint), so the answer is then part PostgreSQL even
	// when no path is found, and needs the same guard as hydration's rows.
	// That lookup runs outside any clean point's snapshot, so such an answer
	// never uses one.
	readsPG := criteriaEndpoint(pq.Start) || criteriaEndpoint(pq.End)
	cp := e.cleanPointFor(snap)
	if readsPG {
		cp = nil
	}

	// A path found is completed with PostgreSQL's rows (step 6), which the
	// guard there refuses whenever a write was open when snap was captured
	// and snap has no clean point: decline now rather than search for
	// nothing. (An answer with no path would have needed no rows; under
	// write load it goes to PostgreSQL too.) The guard after hydration is
	// what makes serving sound; this only saves the work.
	if !quiet.quiet && cp == nil {
		e.declineWriteOpen(ctx)
		return nil, false
	}

	roots, err := resolveEndpoint(ctx, tx, e.mapKind, snap, pq.Start)
	if err != nil {
		e.decline(ctx, reasonUnresolvable, err)
		return nil, false
	}
	terminals, err := resolveEndpoint(ctx, tx, e.mapKind, snap, pq.End)
	if err != nil {
		e.decline(ctx, reasonUnresolvable, err)
		return nil, false
	}

	if !pq.ExcludeSelf {
		conflict := traverse.SelfEndpointConflict
		if e.cfg.Dialect != dialect.Legacy {
			// dawgs v1.0.2's all_shortest_paths_dag_v2 refuses a pair whose
			// start is its end before it searches, outgoing edge or not
			// (step 3 above).
			conflict = traverse.EndpointsIntersect
		}
		if conflict(snap, roots, terminals) {
			e.decline(ctx, reasonSelfEndpoint, nil)
			return nil, false
		}
	}

	edgeKinds, err := buildKindMask(ctx, e.mapKind, snap.MaxKindID(), pq.EdgeKinds, e.cfg.Dialect)
	if err != nil {
		e.decline(ctx, reasonError, err)
		return nil, false
	}

	// The dialect's hop bound: 15 for dawgs v0.x's pathfinding, none for
	// v1.0's, which only its traversal budget stops. A bound that is not
	// positive (dialect.Unknown, which step 1 already declined) declines here
	// too, rather than reaching traverse, which reads zero as 15.
	maxDepth := e.cfg.Dialect.ExpansionDepthCap()
	if maxDepth <= 0 {
		e.decline(ctx, reasonDialect, nil)
		return nil, false
	}

	tq := traverse.Query{
		Roots:       roots,
		Terminals:   terminals,
		Kinds:       edgeKinds,
		Mode:        convertMode(pq.Mode),
		ExcludeSelf: pq.ExcludeSelf,
		MaxDepth:    maxDepth,
		Limit:       pq.Limit,
		MemoryLimit: uint64(tx.GraphQueryMemoryLimit()),
		Ctx:         ctx,
	}

	dense, err := traverse.AllShortestPaths(snap, tq)
	if err != nil {
		switch {
		case errors.Is(err, traverse.ErrTooLarge):
			e.decline(ctx, reasonTooLarge, nil)
		case errors.Is(err, traverse.ErrMemoryLimit):
			// The in-memory engine's own budget was exceeded. Rather than
			// surface this to the caller as an error, decline so the query
			// falls back to PostgreSQL, which enforces its own graph query
			// memory limit independently.
			e.decline(ctx, reasonMemoryLimit, nil)
		default:
			e.decline(ctx, reasonError, err)
		}
		return nil, false
	}

	// The paths come from snap, their nodes and edges from PostgreSQL, so the
	// two must describe one state of the graph: read inside snap's clean
	// point, or with no write open at capture (or the search would not
	// have run) and none since (completeFromPostgres). No path means no
	// hydration, and nothing to disagree with unless an endpoint was read
	// from PostgreSQL.
	if len(dense) == 0 {
		if readsPG && !e.stillQuiet(quiet, snap) {
			e.declineWriteOpen(ctx)
			return nil, false
		}
		return nil, true
	}
	// How the edges are looked up by triple (edgeTripleLookup) is settled
	// first, on the serving pool, while no connection of it is held: the
	// layout's catalog read, the first time, takes one of its own, and the
	// default graph's partition is read under dawgs' schema lock, which a
	// dawgs v0.x kind insert holds while it waits on BloodHound's pool. Read
	// inside the clean point's transaction instead, either would wait for
	// something while that transaction holds its connection.
	lookup := e.edgeTripleLookup(ctx, e.servePool(), snap.Base().GraphID)
	var rows pathRows
	if !e.completeFromPostgres(ctx, quiet, cp, snap, func(db planSafeDB) (err error) {
		rows, err = readPathRows(ctx, db, lookup, snap, dense)
		return err
	}) {
		return nil, false
	}
	// Kinds are named only now, once the rows' connection is back: naming
	// can take another connection of the serving pool.
	hydrated, err := rows.assemble(ctx, e.mapKindNames, snap, dense)
	if err != nil {
		e.decline(ctx, reasonHydration, err)
		return nil, false
	}

	return hydrated, true
}

// decline logs one Debug "bloodtrail: path engine declined" event. err is
// optional context (the underlying failure for reasonUnresolvable, reasonHydration,
// and reasonError); every other reason logs with just the reason attr.
func (e *Engine) decline(ctx context.Context, reason string, err error) {
	attrs := make([]any, 0, 2)
	attrs = append(attrs, slog.String("reason", reason))
	if err != nil {
		attrs = append(attrs, slog.Any("error", err))
	}
	e.cfg.Log.DebugContext(ctx, "bloodtrail: path engine declined", attrs...)
}

// resolveEndpoint translates a recognized recognize.Endpoint into the
// traverse.Endpoint the in-memory engine understands, following the
// priority order recognize.Endpoint documents: explicit IDs first (Criteria
// is ignored if a query somehow carries both, mirroring traverse.Endpoint's
// own IDs-over-Bits precedence), then Criteria, then Kinds, then
// unconstrained.
//
// Two branches can fail: Criteria runs a live query through tx, and Kinds
// maps each label through mapKind, which fails for a kind the kind table
// does not hold as well as for a lookup that could not run (see
// resolveKindsEndpoint's doc). The IDs branch never errors --
// including an id that snap doesn't recognize, which correctly narrows the
// endpoint to zero matches (see resolveIDEndpoint) rather than failing the
// call -- nor does the unconstrained default branch.
func resolveEndpoint(ctx context.Context, tx graph.Transaction, mapKind func(context.Context, graph.Kind) (int16, error), snap *snapshot.View, ep recognize.Endpoint) (traverse.Endpoint, error) {
	switch {
	case len(ep.IDs) > 0:
		return resolveIDEndpoint(snap, ep.IDs), nil
	case ep.Criteria != nil:
		return resolveCriteriaEndpoint(ctx, tx, snap, ep.Criteria)
	case len(ep.Kinds) > 0:
		return resolveKindsEndpoint(ctx, mapKind, snap, ep.Kinds)
	default:
		return traverse.Endpoint{}, nil
	}
}

// criteriaEndpoint reports whether resolveEndpoint resolves ep through its
// Criteria branch, the one that reads PostgreSQL.
func criteriaEndpoint(ep recognize.Endpoint) bool {
	return len(ep.IDs) == 0 && ep.Criteria != nil
}

// resolveIDEndpoint maps ep's explicit database ids to their dense NodeIDs,
// deduplicating and sorting ascending (traverse.Endpoint.IDs' documented
// contract). An id absent from snap -- deleted, or never existed -- is
// dropped rather than erroring: it must narrow the endpoint towards zero
// matches, not fall back to the unconstrained "match everything" meaning a
// nil IDs slice carries. So the returned slice is always non-nil, even when
// every id drops out, matching PostgreSQL finding no paths for a node id
// that does not exist.
func resolveIDEndpoint(snap *snapshot.View, ids []graph.ID) traverse.Endpoint {
	seen := make(map[snapshot.NodeID]struct{}, len(ids))
	dense := make([]snapshot.NodeID, 0, len(ids))

	for _, id := range ids {
		if d, ok := snap.Dense(uint64(id)); ok {
			if _, dup := seen[d]; !dup {
				seen[d] = struct{}{}
				dense = append(dense, d)
			}
		}
	}

	sort.Slice(dense, func(i, j int) bool { return dense[i] < dense[j] })

	return traverse.Endpoint{IDs: dense}
}

// resolveCriteriaEndpoint runs criteria through tx -- the same live
// transaction the caller is querying under, so it sees the same data a
// PostgreSQL fallback would -- to collect matching database ids, then
// Dense-maps them exactly like resolveIDEndpoint: unknown ids are dropped,
// and the result is always a non-nil IDs slice, even when criteria matches
// nothing.
//
// ctx is accepted (unused) to keep the same signature shape as
// resolveEndpoint's other branches; tx already carries its own context from
// when the caller's transaction was opened.
func resolveCriteriaEndpoint(_ context.Context, tx graph.Transaction, snap *snapshot.View, criteria graph.Criteria) (traverse.Endpoint, error) {
	var dbIDs []graph.ID

	err := tx.Nodes().Filter(criteria).FetchIDs(func(cursor graph.Cursor[graph.ID]) error {
		for id := range cursor.Chan() {
			dbIDs = append(dbIDs, id)
		}
		return cursor.Error()
	})
	if err != nil {
		return traverse.Endpoint{}, fmt.Errorf("engine: resolveEndpoint: filter nodes: %w", err)
	}

	dense := make([]snapshot.NodeID, 0, len(dbIDs))
	for _, id := range dbIDs {
		if d, ok := snap.Dense(uint64(id)); ok {
			dense = append(dense, d)
		}
	}
	sort.Slice(dense, func(i, j int) bool { return dense[i] < dense[j] })

	return traverse.Endpoint{IDs: dense}, nil
}

// resolveKindsEndpoint intersects the NodesOfKind bitmap for every kind in
// kinds: a node pattern like (n:A:B) requires ALL of its labels at once, so
// multiple kinds narrow the match rather than widen it.
//
// mapKind (e.mapKind, kindIDByName in production) failing for one of kinds
// declines the whole call (distinct from an empty-but-successful result)
// rather than treating the failure as "this label matches zero nodes": it
// fails both for a kind the kind table holds no row for and for a lookup
// that could not run at all (the database is unreachable, the request was
// cancelled), and silently collapsing the latter to "zero matches" would
// confidently report no paths where the truth is simply unknown. Declining
// is the safe choice either way -- the caller falls back to PostgreSQL,
// which answers a genuinely unknown label on its own -- so the only cost is
// the rarer, slower fallback path for that case.
func resolveKindsEndpoint(ctx context.Context, mapKind func(context.Context, graph.Kind) (int16, error), snap *snapshot.View, kinds graph.Kinds) (traverse.Endpoint, error) {
	bitmaps := make([]*snapshot.Bitset, 0, len(kinds))
	for _, kind := range kinds {
		kindID, err := mapKind(ctx, kind)
		if err != nil {
			return traverse.Endpoint{}, fmt.Errorf("engine: resolveKindsEndpoint: map kind %s: %w", kind, err)
		}
		bitmaps = append(bitmaps, snap.NodesOfKind(kindID))
	}

	if len(bitmaps) == 1 {
		return traverse.Endpoint{Bits: bitmaps[0]}, nil
	}
	return traverse.Endpoint{Bits: intersectBitmaps(snap.NodeCount(), bitmaps)}, nil
}

// intersectBitmaps returns a fresh Bitset (sized for n dense NodeIDs)
// holding the intersection of every bitmap in bitmaps. It iterates whichever
// input bitmap is smallest, so the cost is proportional to the smallest
// candidate set rather than to n.
func intersectBitmaps(n int, bitmaps []*snapshot.Bitset) *snapshot.Bitset {
	smallest := bitmaps[0]
	for _, bm := range bitmaps[1:] {
		if bm.Count() < smallest.Count() {
			smallest = bm
		}
	}

	result := snapshot.NewBitset(n)
	smallest.Iterate(func(id snapshot.NodeID) bool {
		for _, bm := range bitmaps {
			if bm != smallest && !bm.Has(id) {
				return true
			}
		}
		result.Set(id)
		return true
	})

	return result
}

// buildKindMask translates pq.EdgeKinds into the traverse.KindMask
// AllShortestPaths expects: an empty EdgeKinds means "every kind allowed"
// (SetAll); otherwise every kind must map to a KindID known to the database.
//
// A mapKind failure declines the whole call rather than silently leaving
// that kind unset in the mask, for the same reason resolveKindsEndpoint
// declines rather than treating the failure as "matches nothing": leaving
// the kind unset on any error risked quietly serving an incomplete edge-kind
// filter (fewer kinds allowed than the query asked for) instead of falling
// back to PostgreSQL. See resolveKindsEndpoint's doc for the full reasoning.
//
// The one failure that is an answer is errKindUnregistered under dialect.V1:
// PostgreSQL holds no such kind, and dawgs v1.0 filters a builder query on
// the kinds that remain (`kind_id = any(...)`), so the kind stays unset. A
// mask with none set admits no edge, as `any('{}')` does.
func buildKindMask(ctx context.Context, mapKind func(context.Context, graph.Kind) (int16, error), maxKindID snapshot.KindID, edgeKinds graph.Kinds, d dialect.Dialect) (*snapshot.KindMask, error) {
	mask := snapshot.NewKindMask(maxKindID)

	if len(edgeKinds) == 0 {
		mask.SetAll()
		return mask, nil
	}

	for _, kind := range edgeKinds {
		kindID, err := mapKind(ctx, kind)
		if d == dialect.V1 && errors.Is(err, errKindUnregistered) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("engine: buildKindMask: map kind %s: %w", kind, err)
		}
		mask.Set(kindID)
	}

	return mask, nil
}

// convertMode translates recognize.Mode to traverse.Mode. The two types are
// deliberately kept separate (see the recognize package doc, which avoids a
// recognize<->traverse import cycle). recognize.ModeAll is per pair by
// contract, so it maps to traverse.ModeAllPerPair; recognize.FromCriteria
// only ever recognizes a single root/terminal pair, where that is also
// PostgreSQL's allShortestPaths answer (traverse.ModeAllPerPair's doc).
func convertMode(m recognize.Mode) traverse.Mode {
	if m == recognize.ModeOne {
		return traverse.ModeOne
	}
	return traverse.ModeAllPerPair
}

// modeLabel renders m for the "bloodtrail: path engine served" log line.
func modeLabel(m recognize.Mode) string {
	if m == recognize.ModeOne {
		return "one"
	}
	return "all"
}
