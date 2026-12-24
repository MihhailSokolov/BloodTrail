// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// warmNewBase builds a new base snapshot's derived indexes
// (snapshot.Snapshot.Warm) before the base is adopted, and outside applyMu:
// a rebuild's freshly loaded base (rebuildOnce), a compaction's folded one
// (foldAndAdoptCompaction) and a snapshot file's (adoptSnapshotFileView).
// The adoptions still warm the base they publish, under the lock, and find
// the work done.
//
// The warm reads the whole edge-kind column: 351 ms measured at 3M edges,
// and so seconds at the 49M edges of the largest graph measured. Done under
// applyMu, every
// write's Apply waited for it; out here only the adoption that follows
// waits, and nothing else is reading this base yet. The cost is a wider
// window for the adoption's own checks to fail in: a write that lands during
// the warm discards a rebuild, and a rebuild adopted during it discards a
// fold, both after the work. Each caller checks those conditions first,
// with an atomic read, and skips the warm when its adoption is already
// bound to fail; what can still slip into the warm itself costs CPU, and no
// write any time.
//
// A variable only so that a test can see where it runs.
var warmNewBase = (*snapshot.Snapshot).Warm

// maxSegments bounds how many delta Segments Apply lets a View's overlay
// stack grow to before collapsing it, synchronously, into one merged
// Segment (collapseSegmentStackIfNeeded). Every overlay accessor's first read
// of a View pays for a full MergeSegments pass over the whole stack
// (View.ensureDelta, snapshot/view.go) -- bounding the stack bounds that
// one-time cost, independent of how large cfg.CompactEntries/CompactBytes
// are set: compaction (this file's OTHER size bound) runs far less often
// and rebases onto a fresh base entirely, so this bound exists purely to
// keep the stack itself from growing unboundedly large in between two
// compactions.
//
// 32 is a deliberately generous bound -- far above what any single
// Apply-per-write workload should reach between two compactions at the
// default thresholds below -- chosen so this collapse is a rare safety
// net, not a steady-state cost center.
const maxSegments = 32

// DefaultCompactEntries and DefaultCompactBytes are
// BLOODTRAIL_COMPACT_ENTRIES/BLOODTRAIL_COMPACT_BYTES's built-in defaults
// (settings.go, root package): the delta size -- summed across every
// Segment layered on the engine's current View, in entries
// (Segment.NodeCount()+EdgeCount(), tombstones included) and approximate
// bytes (Segment.ApproxBytes()) -- past which maybeStartCompaction spawns a
// background compaction (see deltaSize and compactionThresholdExceeded).
//
// Exported, rather than kept as unexported constants private to this file,
// so the root package's settings.go can default to them directly instead
// of duplicating the numbers: both packages then have exactly one place,
// this one, that states what "large" means for a delta.
//
// The entries default is evidence-based (measured 2026-09-12; pinned by
// TestMeasuredCompactDefaults). What the threshold actually controls is the
// per-write cost of the delta: every Apply publishes a fresh View, whose
// first overlay read -- made by the NEXT Apply's own segment build, under
// applyMu -- re-runs MergeSegments over the whole accumulated delta
// (snapshot/view.go's per-View memos; README.md's "Delta reads cost
// O(total delta)" section). BenchmarkFirstOverlayRead
// (snapshot/view_overlay_bench_test.go) measured that cost linear at
// roughly 290ns per delta entry (M3 Pro): ~4.7ms at 16Ki entries, ~21ms at
// 64Ki, ~74ms at 256Ki, ~303ms at 1Mi. The previous provisional default of
// 1,000,000 therefore allowed the merge alone to reach ~300ms per write --
// two orders of magnitude over the write's own measured work -- before a
// fold reclaimed it. 65,536 caps that exposure at ~21ms, the same class as
// one write's own read-back and apply cost, while still sitting 2.7-5x
// above the ~12-24K entries bench/applybench measured a full ingest
// actually accumulating -- so routine operation still never folds, exactly
// the profile every applybench number was measured under. Folding more
// often under sustained bulk writes costs nothing extra per fold: a fold's
// ~25-28s at 5M is dominated by rebuilding the base, independent of the
// delta that tipped it (bench/applybench/README.md).
//
// The bytes default stays a coarse memory guard, not a tuning point: it
// allows 8 KiB per entry at the entries default, so at ordinary bag sizes the
// entries side trips first. What reaches it is a delta of oversized property
// bags, or one whose writes keep rewriting the same nodes: that adds few
// entries, but superseded bags stay in memory with whatever else their write
// left current (Segment.ApproxBytes), until a fold.
const (
	DefaultCompactEntries = 65_536
	DefaultCompactBytes   = 512 * size.Mebibyte
)

// deltaSize sums the entries (NodeCount()+EdgeCount(), tombstones
// included -- cheap, since both are just len() of the Segment's own id
// slices) and ApproxBytes() of every Segment in segs, without merging them
// first, unconditionally computing both numbers.
//
// This is a trigger heuristic, not the compaction itself: double-counting
// an id two segments both touch costs nothing worse than a slightly eager
// trigger, and computing this sum is far cheaper than computing (or
// reusing) the fully merged delta just to decide whether it is time to
// replace it with one.
//
// Unconditionally computing both numbers is the right cost model HERE --
// runCompaction's own one-time "compaction started" log line, below -- but
// not for maybeStartCompaction's per-Apply trigger check: a compaction is
// already committed to running by the time runCompaction calls this, so a
// complete log line is worth the (now O(#segments), since
// Segment.ApproxBytes is memoized -- see its own doc) cost of computing
// both. See deltaEntries/deltaBytes below for the two halves
// maybeStartCompaction calls separately, and in cheapest-first order, on
// every single Apply regardless of whether anything is actually about to
// trigger.
func deltaSize(segs []*snapshot.Segment) (entries int, bytes uint64) {
	for _, seg := range segs {
		entries += seg.NodeCount() + seg.EdgeCount()
		bytes += seg.ApproxBytes()
	}
	return entries, bytes
}

// deltaEntries sums just the entry counts (NodeCount()+EdgeCount(),
// tombstones included) of every Segment in segs -- a len() read per
// segment, so this alone costs O(#segments) regardless of how large any
// individual segment's own node/edge maps or property bags are.
// maybeStartCompaction's own cost model (see its doc) computes this FIRST,
// before ever touching ApproxBytes.
func deltaEntries(segs []*snapshot.Segment) int {
	var entries int
	for _, seg := range segs {
		entries += seg.NodeCount() + seg.EdgeCount()
	}
	return entries
}

// deltaBytes sums ApproxBytes() of every Segment in segs. Segment.ApproxBytes
// is itself memoized at construction time (see its own doc), so this costs
// O(#segments), not O(total delta size) -- but maybeStartCompaction still
// only calls it when cfg.CompactBytes > 0 AND the entries side alone did not
// already trip the threshold (see its doc): a sum a caller can skip entirely
// still costs strictly less than one it has to compute, memoized or not.
func deltaBytes(segs []*snapshot.Segment) uint64 {
	var bytes uint64
	for _, seg := range segs {
		bytes += seg.ApproxBytes()
	}
	return bytes
}

// compactionThresholdExceeded reports whether entries/bytes have grown past
// the given compaction thresholds. Extracted as a pure function for direct
// unit testing, mirroring this package's other pure-decision extractions
// (saveSnapshotPreconditionsFor, fallbackRetryDelay, relaunchAfterAdoption,
// bootGapCoveredAt).
//
// Zero on either threshold means "no bound on that dimension" -- the same
// convention Config.MemoryLimit already uses (apply.go's own
// `if e.cfg.MemoryLimit > 0` guard) -- so an Engine built with a zero-value
// Config (every unit test in this package that constructs one with
// `Config{}` or `Config{Enabled: true}` and never mentions compaction at
// all) never trips this: both checks below are skipped entirely rather
// than comparing against a zero threshold that any nonempty delta would
// exceed. Production defaults to nonzero values for both (settings.go), so
// this only ever behaves as "never compact" for a Config that explicitly,
// or by test omission, leaves both at zero.
//
// maybeStartCompaction leans on that same zero-means-unbounded convention to
// check the two dimensions SEPARATELY rather than always computing both up
// front: passing 0 for whichever threshold it isn't ready to check yet (its
// own doc) disables that half of this function for that call, without this
// function needing a third mode of its own -- the "both zero" row this
// type's own unit test already pins is exactly the behavior that makes a
// single-dimension call safe.
func compactionThresholdExceeded(compactEntries int, compactBytes size.Size, entries int, bytes uint64) bool {
	if compactEntries > 0 && entries > compactEntries {
		return true
	}
	if compactBytes > 0 && bytes > uint64(compactBytes) {
		return true
	}
	return false
}

// collapseSegmentStackIfNeeded is the synchronous half of this file's two size
// bounds: once view's segment stack has grown past maxSegments, it
// collapses the stack into one merged Segment (MergeSegments --
// oldest first, newest wins, exactly like the lazy per-read collapse every
// overlay accessor already performs, snapshot/view.go's ensureDelta) and
// publishes the result as the engine's new current View, replacing view.
//
// Called from Apply, still under applyMu, immediately after view itself
// was published (maintainAfterPublish, below): cheap (MergeSegments costs
// O(total entries across at most maxSegments+1 segments) -- a small, fixed
// amount of work under a lock every write already holds) and
// content-neutral (a merged stack and an unmerged one are equivalent under
// every View accessor -- MergeSegments' own doc), so folding it into the
// same critical section that just published view needs no synchronization
// of its own beyond that lock.
//
// While a background compaction runs, the segments it captured (e.folding)
// are left as they are, and it is the ones added since that are counted and
// merged: adoptCompaction only adopts a fold whose segments are still, by
// pointer, the start of the stack (segmentsAfter). On a large graph a fold
// takes tens of seconds, so were the whole stack replaced here, writes that
// keep arriving would have every fold discarded, and the delta would never be
// compacted while they do. The stack then holds at most maxSegments+1
// captured segments and as many new ones, which costs a reader no more than
// the same entries in fewer segments would.
//
// Returns the View the caller should treat as current from this point on:
// either view unchanged (the common case), or the freshly collapsed and
// already-published replacement.
func (e *Engine) collapseSegmentStackIfNeeded(ctx context.Context, view *snapshot.View) *snapshot.View {
	segs := view.Segments()
	tail := segs
	if folding := e.folding.Load(); folding != nil {
		if added, ok := segmentsAfter(segs, *folding); ok {
			tail = added
		}
	}
	if len(tail) <= maxSegments {
		return view
	}

	merged := snapshot.NewView(view.Base())
	for _, seg := range segs[:len(segs)-len(tail)] {
		merged = merged.WithSegment(seg)
	}
	merged = merged.WithSegment(snapshot.MergeSegments(tail))
	// The base is the one view already had, warm since it was adopted; the
	// View is new, and so are its overlay projections, which are built here
	// rather than by the next query -- see View.Warm, and Apply, which warms
	// every View it publishes for the same reason.
	merged.Warm()
	e.snap.Store(merged)
	// No withdrawCleanPoints: see its doc for why a collapse leaves the
	// clean point to the markCleanPoint that follows it.

	e.cfg.Log.DebugContext(ctx, "bloodtrail: segment stack merged",
		slog.Int("segments_before", len(segs)),
		slog.Int("segments_after", merged.SegmentCount()),
	)
	return merged
}

// maybeStartCompaction spawns the background compaction goroutine
// (runCompaction) exactly when four things all hold, checked in an order
// deliberately chosen so each is at least as cheap to rule out as the one
// before it: no compaction is already running (e.compacting.Load(), a
// single atomic read, checked FIRST -- see below for why); the engine is
// actually serving right now (state == stateServing -- a fallback recovery
// rebuild is about to load a whole fresh base of its own, which would make
// any compaction against the CURRENT base pointless work before it even
// starts); view's delta has grown past cfg.CompactEntries or
// cfg.CompactBytes; and, last, the `compacting` CAS itself (deliberately its
// own flag, separate from fallbackRebuilding: a compaction and a fallback
// rebuild are unrelated operations that happen to share nothing but the
// applyMu they each eventually take to publish, so serializing them against
// EACH OTHER via a shared flag, rather than only against a same-kind
// sibling, would be pure unneeded contention -- the two are kept from racing
// destructively by adoptCompaction's own state/base rechecks at publish time
// instead, not by preventing them from ever overlapping in the first
// place).
//
// This whole method is called from Apply's own tail, still under applyMu,
// on EVERY single Apply, regardless of whether anything is actually about
// to trigger -- so its cost in the common case (no compaction due) is this
// method's entire concern, not a footnote. The compacting.Load() bail is
// checked before this method ever touches view.Segments() at all,
// specifically because every other check below costs at least O(#segments):
// a compaction already running (the overwhelmingly common state in between
// two triggers, once one has fired) makes every one of them -- walking
// view's own segment slice, summing entry counts, possibly summing
// ApproxBytes too -- pure repeated work for as long as that compaction
// takes, for a CAS that was always going to fail anyway. The entries/bytes
// check itself is layered the same way: deltaEntries (len()-cheap:
// NodeCount()+EdgeCount() per segment) is computed and checked against
// cfg.CompactEntries FIRST; deltaBytes only runs at all when
// cfg.CompactBytes > 0 AND the entries side did not already trip the
// threshold on its own (deltaEntries'/deltaBytes' own docs) -- a sum this
// method can skip entirely still costs strictly less than one it has to
// compute, independent of whether Segment.ApproxBytes is itself memoized
// (it is; see its own doc).
//
// Called right after publishing (and, where it fired, after
// collapseSegmentStackIfNeeded has already run) -- so the (base, segments) pair
// captured here for the spawned goroutine is exactly what the very next
// reader would see, and capturing it under the same lock that serializes
// every publish is what makes the capture race-free: no OTHER Apply can
// still be appending to view's own segments slice concurrently
// (WithSegment never mutates a View in place -- snapshot/view.go's own
// package doc), only ever build a newer View of its own on top of it.
//
// A fallback entered WHILE a compaction this call just started is running
// is NOT prevented here -- state is only checked at trigger time, not for
// the spawned goroutine's whole lifetime -- it is instead caught by
// adoptCompaction's own state recheck at publish time, which discards the
// fold rather than adopt it over a replica that might no longer be
// trustworthy. See that method's doc.
func (e *Engine) maybeStartCompaction(ctx context.Context, view *snapshot.View) {
	if e.compacting.Load() {
		return
	}
	if e.state.Load() != stateServing {
		return
	}

	segs := view.Segments()
	if len(segs) == 0 {
		return
	}

	entries := deltaEntries(segs)
	tripped := compactionThresholdExceeded(e.cfg.CompactEntries, 0, entries, 0)

	var bytes uint64
	if !tripped && e.cfg.CompactBytes > 0 {
		bytes = deltaBytes(segs)
		tripped = compactionThresholdExceeded(0, e.cfg.CompactBytes, 0, bytes)
	}
	if !tripped {
		return
	}

	if !e.claimCompaction(segs) {
		return
	}

	e.cfg.Log.DebugContext(ctx, "bloodtrail: compaction triggered",
		slog.Int("segments", len(segs)),
		slog.Int("entries", entries),
		slog.Uint64("bytes", bytes),
	)
	go e.runCompaction(view.Base(), segs)
}

// claimCompaction claims the one compaction that may run at a time, for the
// fold of segs, and reports whether it did. The caller holds applyMu, so no
// collapse can come between its reading segs off the View and this.
func (e *Engine) claimCompaction(segs []*snapshot.Segment) bool {
	if !e.compacting.CompareAndSwap(false, true) {
		return false
	}
	e.folding.Store(&segs)
	return true
}

// releaseCompaction gives the claim up. The segments go first: once
// compacting is false, a new claim may store its own.
func (e *Engine) releaseCompaction() {
	e.folding.Store(nil)
	e.compacting.Store(false)
}

// maintainAfterPublish runs the two size-triggered maintenance steps every
// successful publish must consider, in order. It is Apply's own tail
// (apply.go), and also this package's synthetic-apply test seam
// (compact_test.go, compact_race_test.go): those tests drive a "write" by
// building a Segment directly and publishing it exactly the way Apply
// does, bypassing read-back (which needs a live PostgreSQL pool Apply's own
// unit tests likewise cannot stand up -- see e.g. apply_test.go's
// nil-pool Engines) -- so this method is what lets them exercise the real
// trigger/merge/compaction logic rather than a reimplementation of it.
//
// view must already be the engine's current, published View (e.snap.Store
// already called) when this runs, and the caller must still hold applyMu:
// see collapseSegmentStackIfNeeded's and maybeStartCompaction's own docs for
// why both size checks need to run inside that same critical section.
func (e *Engine) maintainAfterPublish(ctx context.Context, view *snapshot.View) {
	current := e.collapseSegmentStackIfNeeded(ctx, view)
	e.maybeStartCompaction(ctx, current)
}

// segmentsAfter reports whether current's first len(captured) elements are
// IDENTICAL to captured -- same length, same *Segment pointers, in the same
// order -- and if so, returns the suffix beyond that prefix: every segment
// appended to the View since captured was taken.
//
// Pointer identity, not deep equality, is the right check, and is sound
// because of one property View.WithSegment guarantees by construction
// (snapshot/view.go): WithSegment always allocates a fresh backing array and
// copies the receiver's own elements into its prefix verbatim; it never
// mutates or reorders them. So for any two Views descended from the same
// lineage PURELY through WithSegment calls, one's segments slice is always
// either an exact prefix of the other's (by pointer, element for element) or
// the two have diverged onto different bases entirely (a rebuild).
//
// The other way for a stack to change is collapseSegmentStackIfNeeded, which
// REPLACES segments with one freshly merged Segment over the same base. It
// leaves the ones a running compaction captured alone, so adoptCompaction,
// whose caller has already ruled out another base, finds a mismatch only if
// something published a stack without regard to the fold. That is reported
// as "no valid tail" rather than guessed at.
func segmentsAfter(current, captured []*snapshot.Segment) (tail []*snapshot.Segment, ok bool) {
	if len(current) < len(captured) {
		return nil, false
	}
	for i, seg := range captured {
		if current[i] != seg {
			return nil, false
		}
	}
	return current[len(captured):], true
}

// adoptCompaction publishes folded -- Fold(capturedBase, capturedSegs)'s
// result, computed outside applyMu by runCompaction -- as the engine's new
// base, carrying forward (rebased onto it) whatever segments were appended
// to the View while that fold ran. Reports whether it actually adopted.
//
// Three checks, any one of which refuses adoption and discards the fold
// entirely (logged by the caller, runCompaction) rather than publish
// something unsound:
//
//  1. current.Base() must still be capturedBase, by pointer. A rebuild
//     (adoptRebuiltView, engine.go) publishes a whole new base loaded
//     fresh from PostgreSQL, completely independent of the one this
//     compaction folded; adopting this fold over that base would silently
//     discard every write the rebuild's own base already reflects but this
//     fold never saw.
//  2. state must be stateServing. An engine that fell into fallback while
//     this fold ran carries a View that is not known to match PostgreSQL
//     (apply.go's enterFallback) -- exactly the same reasoning
//     saveSnapshotPreconditionsFor's own doc walks through for SaveSnapshot,
//     applied here to a compaction's adoption instead of a file write.
//     Refusing is always safe: the recovery rebuild that follows publishes
//     its own trustworthy base regardless of what this compaction does.
//  3. segmentsAfter(current.Segments(), capturedSegs) must find capturedSegs
//     as an exact, identical prefix. A collapse during the fold keeps them
//     (collapseSegmentStackIfNeeded), so this guards against anything else
//     that would replace what was folded.
//
// No epoch check, and deliberately: applyEpoch exists so a rebuild can tell
// whether a WRITE landed while it loaded (adoptRebuiltView's own doc) --
// compaction folds no new write into anything, it only repacks writes
// already published, so it neither needs to consult applyEpoch nor may
// advance it (advancing it would make a concurrent rebuild's own epoch
// check spuriously see "a write happened" and retry for no reason, even
// though nothing this compaction did could ever be the write such a retry
// would be looking for).
//
// pending is the fold's own carry-over (snapshot.FoldWithPendingEdges): the
// captured delta edges whose endpoint no write had delivered yet, which the
// folded base cannot hold. It goes beneath the tail -- it is older than
// everything the tail holds, so a tail record for the same edge wins, as it
// would have in the uncompacted stack -- and the two are published as one
// merged segment. Without it, an endpoint arriving in the tail (or in any
// later write) would find its edge gone for good, although PostgreSQL has
// it.
//
// Publishing carries no segments forward when both are empty (the
// overwhelmingly common case: nothing else was appended during the fold, and
// no captured edge was waiting on an endpoint), producing a bare
// NewView(folded) rather than an overlay View wrapping one pointlessly empty
// merged segment.
func (e *Engine) adoptCompaction(capturedBase *snapshot.Snapshot, capturedSegs []*snapshot.Segment, folded *snapshot.Snapshot, pending *snapshot.Segment) bool {
	e.applyMu.Lock()
	defer e.applyMu.Unlock()

	current := e.snap.Load()
	if current == nil || current.Base() != capturedBase {
		return false
	}
	if e.state.Load() != stateServing {
		return false
	}

	tail, ok := segmentsAfter(current.Segments(), capturedSegs)
	if !ok {
		return false
	}

	carried := tail
	if pending != nil {
		carried = append([]*snapshot.Segment{pending}, tail...)
	}
	newView := snapshot.NewView(folded)
	if len(carried) > 0 {
		newView = newView.WithSegment(snapshot.MergeSegments(carried))
	}
	// A fold produces a NEW base snapshot, whose indexes are built before
	// it is published rather than by the next query -- see Snapshot.Warm.
	// foldAndAdoptCompaction has built them already, outside this lock
	// (warmNewBase), so the base's Warm here finds them done. When a tail or
	// pending edges are carried the published View is an overlay again, and
	// its own projections, which depend on that tail, are built here
	// (View.Warm).
	newView.Base().Warm()
	newView.Warm()
	e.snap.Store(newView)
	e.withdrawCleanPoints()
	e.compactionCount.Add(1)
	return true
}

// runCompaction is the compaction goroutine body maybeStartCompaction
// spawns: fold (capturedBase, capturedSegs) into one fresh Snapshot outside
// applyMu (Fold is a pure, read-only pass over its inputs -- nothing about
// it needs the lock, and holding it across a fold this size would block
// every Apply for as long as the fold takes, defeating the entire point of
// running compaction in the background), then hand the result to
// adoptCompaction to publish -- or discard, per its own checks.
//
// Two bgCtx checks bound how much of this a shutdown-in-flight (Stop,
// boot.go) actually still does: one before the fold starts, one after it
// finishes but before adoption. Stop's own contract is "cancel, do not
// wait" (its own doc), and this goroutine is not made an exception to
// that: instead of Stop blocking on it, this is written to notice bgCtx's
// cancellation at its own next checkpoint and quietly discard whatever it
// was doing -- exactly the shape runFallbackRebuild's and runBootLoad's own
// context checks already have. The one place this cannot help is the fold
// itself: Fold is a single CPU-bound pass with no cancellation points of
// its own, so a Stop landing mid-fold is only noticed once that fold
// returns, not before -- acceptable, since the fold's cost is bounded by
// the very delta size that triggered this compaction, never unbounded.
//
// `compacting` is always cleared before this goroutine's last possible
// action, one way or another, so a failed or discarded compaction never
// wedges every future trigger shut -- but WHEN it clears differs by exit
// path, deliberately. Every early return (both bgCtx checks, a Fold
// failure, adoptCompaction's own refusal, and a panic recovered from any of
// those steps -- all inside foldAndAdoptCompaction) clears it via the
// deferred call at the top, right there at that return, since none of those
// paths does anything further this flag needs to keep excluded. The one path
// that reaches adoption successfully clears it EXPLICITLY, right after
// adoptCompaction returns true and BEFORE the save below runs (the
// deferred call at the top still fires when this goroutine actually
// returns, but by then it is a harmless no-op second Store(false) on an
// already-false flag) -- letting a fresh trigger (maybeStartCompaction, on
// the very next Apply) start a NEW compaction while THIS goroutine's own
// post-adoption save is still running, rather than block behind it purely
// because they happen to share this goroutine.
//
// That early release is safe specifically because of two things true
// together: (1) the save below, saveSnapshotAfterCompaction, no longer
// folds a View under applyMu the way the shutdown caller's SaveSnapshot
// still may (saveSnapshotCommit's own doc, persist.go) -- it writes a file
// only when the tail is already empty, so it never blocks a concurrently
// running NEW compaction's own applyMu-guarded adoption behind a fold of
// arbitrary size; and (2) every actual correctness question -- whether a
// fold is still valid to adopt, whether a save still reflects the engine's
// CURRENT state -- is answered independently by adoptCompaction's own
// pointer/state checks and saveSnapshotCommit's own epoch check, neither of
// which consults `compacting` at all. `compacting` exists purely to avoid
// wasted, duplicate background work (two folds racing pointlessly over
// updated data), never as a correctness guard substituting for those two --
// so a NEW compaction starting while this one's save is still in flight is
// exactly the ordinary "two independent applyMu-guarded operations
// interleave safely" case those checks already exist to make safe, not a
// new race this change introduces. (The file WRITE itself, if both saves
// somehow overlap, is no different: WriteSnapshotFile, persist.go, writes
// to a fresh temp file and renames it into place atomically, so the worst
// two overlapping writers can do to each other is decide, via whichever
// rename lands last, which of two self-consistent, watermark-stamped files
// survives -- never a corrupt one; the boot's watermark-gap check
// (bootGapCoveredAt, boot.go) tolerates either outcome the same way it
// already tolerates a save that simply never ran this cycle.)
func (e *Engine) runCompaction(capturedBase *snapshot.Snapshot, capturedSegs []*snapshot.Segment) {
	// The gate is released exactly once, by whichever of the two paths below
	// gets there first: the explicit early release on the adopted path, or
	// this deferred one on every return before it. Releasing twice is not
	// harmless -- the second Store(false) lands after the early release has
	// already let a NEW compaction claim the gate, so it clears a claim that
	// belongs to a goroutine still running, and the next Apply past the
	// threshold starts a third fold alongside it. Two concurrent folds are
	// two full base rebuilds and two whole-graph copies resident at once,
	// one of which adoptCompaction then throws away.
	released := false
	defer func() {
		if !released {
			e.releaseCompaction()
		}
	}()

	start := time.Now()
	entries, bytes := deltaSize(capturedSegs)
	e.cfg.Log.InfoContext(e.bgCtx, "bloodtrail: compaction started",
		slog.Int("segments", len(capturedSegs)),
		slog.Int("entries", entries),
		slog.Uint64("bytes", bytes),
	)

	folded, carriedEdges, adopted := e.foldAndAdoptCompaction(capturedBase, capturedSegs, start)
	if !adopted {
		return
	}

	// Release the trigger gate BEFORE the save -- see this method's own
	// doc for exactly why that ordering is safe. Marking it released keeps
	// the deferred release above from firing a second time once this
	// goroutine finally returns, by which point the gate may belong to a
	// newer compaction.
	released = true
	e.releaseCompaction()

	// carried_edges is what explains a post-compaction save that is skipped
	// although nothing is wrong: a delta edge whose endpoint has not arrived
	// is re-carried by every compaction (adoptCompaction's pending), so the
	// adopted View always has a segment, and a save that requires an empty
	// delta is skipped (saveSnapshotAfterCompaction, persist.go). The delta
	// that triggered this compaction looks the same from outside whether or
	// not anything was carried, so without this attribute the two cases are
	// indistinguishable in the log.
	//
	// It is no longer what distinguishes a skip that repeats forever: the
	// save itself now recognizes a delta of nothing but unresolvable edges
	// -- the one a fold carries forward in full however often it runs -- and
	// says so at Warn, asking for the rebuild that clears it
	// (noteSkippedCompactionSave, persist.go). This number still says how
	// much is being carried while that is in flight, and across the
	// ordinary, transient carry it reports on every fold.
	e.cfg.Log.InfoContext(e.bgCtx, "bloodtrail: compaction finished",
		slog.Int("nodes", folded.NodeCount()),
		slog.Int("edges", folded.EdgeCount()),
		slog.Int("carried_edges", carriedEdges),
		slog.Duration("duration", time.Since(start)),
	)

	if err := e.saveSnapshotAfterCompaction(e.bgCtx); err != nil {
		e.cfg.Log.WarnContext(e.bgCtx, "bloodtrail: compaction snapshot save failed", slog.Any("error", err))
	}
}

// foldAndAdoptCompaction is runCompaction's fold and publish -- everything
// but the snapshot-file save that follows a successful adoption -- including
// both of its bgCtx checkpoints. It returns the folded snapshot, how many
// delta edges the adoption had to carry forward because their endpoint has
// not arrived (adoptCompaction's pending; see runCompaction's own log line
// for why that count is worth reporting), and whether adoptCompaction
// adopted it; every way of not adopting is logged here.
//
// A panic anywhere in it -- the fold itself, or the tail merge and Warm
// passes inside the adoption -- is recovered and becomes a fallback
// (backgroundPanicked, background_panic.go) instead of ending the process:
// runCompaction is a goroutine of its own, so nothing else could recover it.
// The save stays outside this recover on purpose: saveSnapshotPrepare
// (persist.go) releases applyMu explicitly rather than in a defer, so a panic
// recovered from inside its critical section would leave the lock every
// write takes held for good -- worse than the crash the recover exists to
// prevent.
func (e *Engine) foldAndAdoptCompaction(capturedBase *snapshot.Snapshot, capturedSegs []*snapshot.Segment, start time.Time) (folded *snapshot.Snapshot, carriedEdges int, adopted bool) {
	defer func() {
		if r := recover(); r != nil {
			_ = e.backgroundPanicked(e.bgCtx, "compaction", r)
			folded, carriedEdges, adopted = nil, 0, false
		}
	}()

	if e.bgCtx.Err() != nil {
		e.cfg.Log.InfoContext(e.bgCtx, "bloodtrail: compaction discarded", slog.String("reason", "engine stopping"))
		return nil, 0, false
	}

	folded, pending, err := snapshot.FoldWithPendingEdges(capturedBase, capturedSegs)
	if err != nil {
		e.foldFailed(capturedBase, err)
		return nil, 0, false
	}

	if e.bgCtx.Err() != nil {
		e.cfg.Log.InfoContext(e.bgCtx, "bloodtrail: compaction discarded", slog.String("reason", "engine stopping"))
		return nil, 0, false
	}

	// Outside applyMu: see warmNewBase. Skipped for a fold adoptCompaction
	// is already bound to discard -- its base replaced by a rebuild, or the
	// engine in fallback -- which one atomic read each tells; adoptCompaction
	// checks both again, and the segment stack, under the lock.
	if current := e.snap.Load(); current != nil && current.Base() == capturedBase && e.state.Load() == stateServing {
		warmNewBase(folded)
	}

	if !e.adoptCompaction(capturedBase, capturedSegs, folded, pending) {
		e.cfg.Log.InfoContext(e.bgCtx, "bloodtrail: compaction discarded",
			slog.String("reason", "base or segment stack changed while folding"),
			slog.Duration("duration", time.Since(start)),
		)
		return nil, 0, false
	}
	if pending != nil {
		carriedEdges = pending.EdgeCount()
	}
	return folded, carriedEdges, true
}

// foldFailed handles a fold that returned an error rather than a snapshot.
// The error is a property of what was folded -- more distinct property names
// than one snapshot can index, or a property arena past its size limit -- so
// the next fold of the same base and delta would fail the same way. Serving
// on would leave a delta nothing can ever compact, growing with every write
// and folded again at each one past the threshold. So it enters fallback, as
// a panic in the fold does: the rebuild loads a base from what PostgreSQL
// holds now, without the delta and without whatever only its superseded
// states still named. If that load fails too, the recovery loop retries it on
// its own backoff and every query goes to PostgreSQL meanwhile
// (runFallbackRebuild, apply.go).
//
// An error of a fold adoptCompaction would have discarded anyway is only
// logged as discarded, on the same terms: the engine is stopping, or it no
// longer serves from capturedBase, so a rebuild has replaced it or is about
// to. A segment stack that merely collapsed meanwhile is not such a case: it
// still holds the captured delta, which still cannot be folded.
func (e *Engine) foldFailed(capturedBase *snapshot.Snapshot, err error) {
	discarded := func(reason string) {
		e.cfg.Log.InfoContext(e.bgCtx, "bloodtrail: compaction discarded",
			slog.String("reason", reason),
			slog.Any("error", err),
		)
	}
	if e.bgCtx.Err() != nil {
		discarded("engine stopping")
		return
	}

	e.applyMu.Lock()
	defer e.applyMu.Unlock()

	if current := e.snap.Load(); current == nil || current.Base() != capturedBase || e.state.Load() != stateServing {
		discarded("base or segment stack changed while folding")
		return
	}
	e.cfg.Log.WarnContext(e.bgCtx, "bloodtrail: compaction failed", slog.Any("error", err))
	e.enterFallback(e.bgCtx, fmt.Sprintf("compaction failed: %v", err))
}
