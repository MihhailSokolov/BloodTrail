// SPDX-License-Identifier: Apache-2.0

// Package traverse implements kind-filtered BFS and shortest-path
// enumeration over an in-memory snapshot.Snapshot. Its semantics mirror
// BloodHound's PostgreSQL path-finding driver: traversals never exceed the
// query's hop bound (Query.MaxDepth), zero-length paths are never produced,
// and parallel edges admitted under different allowed kinds yield distinct
// co-minimal paths.
package traverse

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// MaxDepth is the hop bound of a Query that leaves MaxDepth zero: dawgs
// v0.x's translateDefaultMaxTraversalDepth. The engine never relies on it --
// its callers set Query.MaxDepth from the dawgs dialect, which under dawgs
// v1.0 is no cap at all -- so only benchmarks and this package's own tests
// do.
const MaxDepth = 15

// MaxRepresentableDepth is the deepest traversal this package can search.
// scratch.dist holds one int8 per node, and bfsFrom writes d+1 into it, so
// 127 is the largest hop count that survives the store; past it the value
// wraps negative and BFS distances stop meaning anything.
//
// A bound beyond it -- one written into the query text (interpret's planner
// passes an explicit `*1..N` through unclamped, because the pg driver honors
// it as well), or the uncapped bound of dawgs v1.0 -- is searched to this
// depth, and AllShortestPaths declines the query (ErrTooLarge) only when
// that search is cut short here: it ends with nodes still on the frontier
// and no answer yet. A search that runs out of nodes first was never
// bounded by the store, and its answer is exact.
const MaxRepresentableDepth = 127

// Path is one enumerated path. Nodes always has at least two entries (zero-
// length paths are never produced); Kinds holds the edge kind chosen for
// each hop, so len(Kinds) == len(Nodes)-1.
type Path struct {
	Nodes []snapshot.NodeID
	Kinds []snapshot.KindID
}

// scratch holds per-query BFS distance buffers reused across runs via the
// epoch trick: dist[v] is valid iff mark[v] == epoch. reset invalidates
// every previously written distance in O(1) without zeroing the backing
// arrays.
type scratch struct {
	mark  []uint32
	dist  []int8
	epoch uint32
}

// newScratch allocates a scratch sized for n nodes (snapshot.NodeCount()).
// Distances are unset until the first reset followed by set.
func newScratch(n int) *scratch {
	return &scratch{
		mark: make([]uint32, n),
		dist: make([]int8, n),
	}
}

// scratchBytes is what one scratch sized for n nodes costs: a uint32 mark
// plus an int8 distance per node. The slice headers themselves are a
// constant few words and are ignored. Used to charge a strategy's scratch
// set against the query's memory limit before allocating it (memBudget.
// reserve).
func scratchBytes(n int) uint64 {
	return uint64(n) * 5
}

// reset invalidates every distance written since the previous reset.
//
// The epoch wrapping back to zero is the one value that cannot be used: a
// brand-new scratch's mark array is all zeros, and a pooled scratch
// (scratchPool, below) can carry marks written billions of resets ago, so
// an epoch of zero would resurrect every one of those as a valid distance.
// Wrap is once per 2^32 resets -- unreachable for the per-query scratches
// this package used to allocate, reachable in principle for a pooled one in
// a long-lived process -- and handled by clearing the marks once and
// skipping zero, which preserves "mark[v] == epoch means written since the
// last reset" across the wrap.
func (s *scratch) reset() {
	s.epoch++
	if s.epoch == 0 {
		clear(s.mark)
		s.epoch = 1
	}
}

// scratchPool recycles scratch buffers across AllShortestPaths calls.
//
// A scratch is sized to the snapshot's node count -- 5 bytes per node, so
// ~24 MB at 5M nodes, and strategy A takes three of them -- and before this
// pool existed, every call allocated its own fresh set. The zeroed pages a
// fresh multi-megabyte allocation hands back are not free: the cost (zero
// fill on span reuse, page faults on first touch) is paid during the BFS,
// in proportion to how much of the graph the query actually reaches, which
// concentrated tens of milliseconds of pure allocator work onto exactly
// the hub-heavy queries that already do the most traversal -- measured as
// the difference between bench/pathbench's passing and failing p95 runs at
// 5M scale. The epoch trick was designed for reuse; the pool is what makes
// the reuse actually span queries.
//
// get returns a scratch with at least n valid slots, reusing a pooled one
// when it is big enough (every consumer resets before writing, bfsFrom's
// own doc, so no stale state survives into a reuse -- see reset for the
// one wrap-around case) and dropping under-sized ones for the GC: a pool
// hit after a snapshot grew would otherwise index out of range. put gives
// one back; a scratch must not be used after being put.
var scratchPool sync.Pool

func getScratch(n int) *scratch {
	if v := scratchPool.Get(); v != nil {
		if sc := v.(*scratch); len(sc.mark) >= n {
			return sc
		}
	}
	return newScratch(n)
}

func putScratch(sc *scratch) {
	scratchPool.Put(sc)
}

// get returns v's distance and whether it has been set since the last
// reset.
func (s *scratch) get(v snapshot.NodeID) (int8, bool) {
	if s.mark[v] != s.epoch {
		return 0, false
	}
	return s.dist[v], true
}

// set records v's distance for the current epoch.
func (s *scratch) set(v snapshot.NodeID, d int8) {
	s.mark[v] = s.epoch
	s.dist[v] = d
}

// memBudget tracks approximate bytes a query holds, erroring once accounting
// would exceed limit. A zero limit is unbounded. Guarded by mu so a single
// budget can be shared across strategy B's parallel workers.
//
// Two kinds of bytes, accounted separately because they come and go on
// different schedules:
//
//   - used is enumerate's OUTPUT, added per completed path and forgotten
//     wholesale by reset when the overall-shortest mode discards the paths
//     collected so far.
//   - reserved is scratch a strategy holds for its whole run, whatever
//     happens to the output -- strategy B's one distance buffer per
//     small-side element, which bfsSmallSide allocates before the merge and
//     releases only after it (see strategySmallSide). reset leaves it alone
//     precisely because discarding paths does not free it.
//
// The limit covers their sum: both are resident at the same time.
// scratchLimit, when positive, also caps reserved on its own (Query.
// ScratchLimit).
type memBudget struct {
	mu                    sync.Mutex
	limit, used, reserved uint64
	scratchLimit          uint64
}

// add accounts n more bytes of output, returning ErrMemoryLimit without
// recording the addition if that would exceed the budget's limit.
func (b *memBudget) add(n uint64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 && b.reserved+b.used+n > b.limit {
		return ErrMemoryLimit
	}
	b.used += n
	return nil
}

// reserve accounts n bytes of scratch a strategy is about to allocate and
// hold for its whole run, returning false without recording it if that
// would exceed the budget's limit, or the scratch alone would exceed
// scratchLimit. The caller is expected to decline the whole query rather
// than allocate the scratch anyway -- which is what this exists to prevent,
// so the reservation is taken before that allocation.
//
// There is no matching release, and none is needed: a memBudget is built per
// AllShortestPaths call and the scratch outlives every phase charged against
// it, so the reservation is correct for the budget's whole life.
func (b *memBudget) reserve(n uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 && b.reserved+b.used+n > b.limit {
		return false
	}
	if b.scratchLimit > 0 && b.reserved+n > b.scratchLimit {
		return false
	}
	b.reserved += n
	return true
}

// reset forgets every OUTPUT byte accounted so far, for a caller that has
// just discarded every path those bytes were charged for
// (shortestLevel.admit). Reservations survive it: the scratch they stand for
// is still allocated.
func (b *memBudget) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used = 0
}

// ErrMemoryLimit is returned by enumerate when accounting a completed path
// would exceed the memBudget's limit.
var ErrMemoryLimit = errors.New("bloodtrail: path engine memory limit exceeded")

// ErrWorkLimit is returned by AllShortestPathsCounted when the search's work
// passes Query.WorkLimit. It wraps ErrTooLarge: like every other refusal of
// the search, it means "too large for the engine, ask PostgreSQL".
var ErrWorkLimit = fmt.Errorf("%w: work limit exceeded", ErrTooLarge)

// searchWork counts the work one AllShortestPathsCounted call does, against
// Query.WorkLimit. The unit is interpret's work meter's (exec.go's
// workMeter): one per node a search expands plus one per adjacency slot it
// inspects there, one per node an enumeration pops, one per (root, terminal)
// pair strategy A considers, and one per distance lookup a merge phase makes.
// A whole-graph BFS therefore costs NodeCount()+EdgeCount() at most, the
// per-run estimate interpret's strategyBudgetOverrides dispatches on.
//
// used is atomic because strategy B's BFS workers share one counter. They
// charge it once per BFS level, and the sequential phases batch their
// per-step charges (workTally), so nothing here sits on the per-edge path:
// the visit loops count a node's whole adjacency slice in one addition. A
// limit of zero or less is unbounded; a nil searchWork counts nothing.
type searchWork struct {
	limit int64
	used  atomic.Int64
}

// charge adds n units, returning ErrWorkLimit once the total is past the
// limit. Once past, every later charge and err fails too: used only grows.
func (w *searchWork) charge(n int64) error {
	if w == nil {
		return nil
	}
	if used := w.used.Add(n); w.limit > 0 && used > w.limit {
		return ErrWorkLimit
	}
	return nil
}

// err is ErrWorkLimit when the total is already past the limit. A search
// whose step stopped early on the limit leaves partial results behind (a
// BFS cut off mid-graph, say), so every caller of such a step checks this
// before reading them.
func (w *searchWork) err() error {
	return w.charge(0)
}

// total is the work counted so far.
func (w *searchWork) total() int64 {
	if w == nil {
		return 0
	}
	return w.used.Load()
}

// workTally batches a sequential loop's per-step charges into one charge
// every cancelCheckInterval units, the cadence of interpret's own work
// meter, so a step costs an addition and a comparison rather than an atomic
// operation. A loop flushes it when it ends, however it ends: until then the
// pending units are not in the shared total, so a search can run past the
// limit by up to one batch before it stops -- and AllShortestPathsCounted's
// final check still sees every unit.
type workTally struct {
	w       *searchWork
	pending int64
}

// add counts n units, charging the batch once it is full.
func (t *workTally) add(n int64) error {
	t.pending += n
	if t.pending < cancelCheckInterval {
		return nil
	}
	return t.flush()
}

// flush charges whatever is pending.
func (t *workTally) flush() error {
	n := t.pending
	t.pending = 0
	return t.w.charge(n)
}

// cancelCheckInterval is how many cheap merge-phase iterations pass between
// two consecutive request-context checks. It matches interpret's own work
// meter cadence (exec.go's workMeter.spend): frequent enough that a
// cancelled request stops within a bounded amount of work, rare enough that
// the check never shows up on a per-node walk.
const cancelCheckInterval = 1024

// cancelCheck carries a Query's own request context (Query.Ctx) into a
// strategy's enumeration loops, so a cancelled caller gets its cancellation
// instead of an answer -- the way the PostgreSQL read this package stands in
// for answers that same context. A nil cancelCheck, and one over a nil
// context, never fails: a traversal with no context runs exactly as it did
// before this existed.
//
// It is deliberately NOT safe for concurrent use (unchecked is a plain
// counter). Every cancelCheck lives inside one sequential loop; strategy B's
// parallel BFS fan-out (bfsSmallSide) gives each worker its own.
type cancelCheck struct {
	ctx       context.Context
	unchecked int
}

// err is the request context's error, checked unconditionally. Used where a
// single iteration is itself expensive -- one pair's bidirectional search,
// one full BFS run -- so the check's own cost is immaterial beside it.
func (c *cancelCheck) err() error {
	if c == nil || c.ctx == nil {
		return nil
	}
	return c.ctx.Err()
}

// step charges one cheap iteration and returns the request context's error
// once every cancelCheckInterval of them. Used in the merge phases, whose
// loops walk one whole endpoint set -- up to every node in the snapshot --
// doing a single distance lookup per step.
func (c *cancelCheck) step() error {
	if c == nil || c.ctx == nil {
		return nil
	}
	c.unchecked++
	if c.unchecked < cancelCheckInterval {
		return nil
	}
	c.unchecked = 0
	return c.ctx.Err()
}

// Budgets bounding AllShortestPaths's strategy dispatch: PairBudget caps how
// many (root, terminal) pairs strategy A will run pairPaths over; SideBudget
// caps how many full-graph BFS runs strategy B will perform, one per
// element of whichever endpoint is smaller.
//
// These are package-level defaults, used whenever a Query leaves its own
// PairBudget/SideBudget fields at zero -- see that struct's doc comment for
// how a caller can override them for one call without changing these
// constants (and therefore without touching every other caller's dispatch
// behavior, including this package's own tests and bench/adgen/README.md's
// documented "SideBudget=16" benchmark calibration).
const (
	PairBudget = 4096 // max |roots|x|terminals| for per-pair strategy
	SideBudget = 16   // max full-BFS runs from the constrained side
)

// Mode selects which shortest paths AllShortestPaths returns.
type Mode int

const (
	// ModeAll returns every path of the query's overall shortest length
	// (allShortestPaths): a pair whose own shortest path is longer than the
	// shortest any pair has contributes nothing. dawgs' pg driver answers
	// allShortestPaths this way unless it resolves pairs one by one (see
	// ModeAllPerPair): unidirectional_asp_harness, and
	// bidirectional_asp_harness without a pair filter, expand from the whole
	// root set at once and return at the first depth where any root reaches
	// any terminal (drivers/pg/query/sql/schema_up.sql, v0.8.0). See
	// shortestLevel.
	ModeAll Mode = iota
	// ModeOne returns a single shortest path per pair (cypher
	// shortestPath()), however long each pair's is: dawgs' sp harness keeps
	// a visited set per root and keeps expanding until every root has
	// found its terminals.
	ModeOne
	// ModeAllPerPair returns every shortest path of every pair, each pair at
	// its own length: bidirectional_asp_harness's answer when the translator
	// hands it a pair filter, which it resolves pair by pair
	// (resolved_pair_depths). It equals ModeAll whenever every pair that
	// has a path sits at the same distance, a single pair included.
	ModeAllPerPair
)

// shortestLevel carries ModeAll's one-length-for-the-whole-query rule
// through a strategy's enumeration loop, which meets pairs in output order
// rather than in order of length. best is the shortest pair length (in
// hops) admitted so far, 0 before the first.
type shortestLevel struct {
	best int
}

// admit reports whether a pair whose shortest path is d hops long belongs in
// the result. A pair strictly shorter than every one before it starts the
// result over: sink is emptied and budget cleared of the discarded paths'
// bytes, so a Limit already reached at a longer length never keeps a
// shorter pair out. d < 1 (no path, or the zero-length self pair no
// strategy ever emits) is never admitted.
func (l *shortestLevel) admit(d int, sink *pathSink, budget *memBudget) bool {
	switch {
	case d < 1:
		return false
	case l.best == 0 || d < l.best:
		l.best = d
		sink.reset()
		budget.reset()
		return true
	default:
		return d == l.best
	}
}

// final reports whether no later pair can beat the current length: one hop
// is the shortest a path can be, so a full result at one hop is the answer.
func (l *shortestLevel) final() bool {
	return l.best == 1
}

// Endpoint constrains one side (roots or terminals) of a Query. At most one
// of IDs and Bits is meaningful at a time; IDs takes precedence when both
// are set. Neither set (both nil) means unconstrained: every node in the
// snapshot.
type Endpoint struct {
	IDs  []snapshot.NodeID // explicit dense ids, ascending; nil => use Bits
	Bits *snapshot.Bitset  // kind-derived set; nil together with IDs => unconstrained
}

// Unconstrained reports whether e matches every node in the snapshot.
func (e Endpoint) Unconstrained() bool {
	return e.IDs == nil && e.Bits == nil
}

// Count returns the number of dense ids e matches, given the snapshot's
// total node count.
func (e Endpoint) Count(total int) int {
	switch {
	case e.IDs != nil:
		return len(e.IDs)
	case e.Bits != nil:
		return e.Bits.Count()
	default:
		return total
	}
}

// Iterate calls fn for each dense id e matches, in ascending order, against
// s. Stops early if fn returns false.
//
// The IDs and Bits branches are unconditional passthroughs regardless of
// s.Overlay(). Bits is always a NodesOfKind bitmap, already overlay-correct
// by construction -- every bit it sets is, by buildKindBitmap's own
// construction, for a node whose effective state is non-tombstoned, so it
// never carries a dead id (snapshot.View.NodesOfKind's own doc).
//
// IDs does not carry the same guarantee. It is populated by more than one
// caller, and not every caller resolves liveness first: interpret/
// expand.go's resolveEndpointSet does (via scanAnchorVisit's own
// Alive-skip), but engine.go's resolveIDEndpoint and resolveCriteriaEndpoint
// -- servePathQuery's shortestPath()/allShortestPaths() endpoint resolvers
// -- do not. Both map a database id to its dense id via snap.Dense alone,
// which deliberately still resolves a tombstoned base node's id (Dense's
// own doc: a tombstone hides a node, it does not remove its id mapping), so
// a dead id can legitimately appear in IDs, not just in theory.
//
// This is harmless, not a gap this function needs to close: every consumer
// of the id Iterate hands out reaches it through OutEdges/InEdges (or
// through Alive itself), and OutEdges/InEdges both yield nothing at all for
// a non-Alive node (their own doc's opening line) -- so a dead IDs entry
// simply contributes no edges/paths, exactly as PostgreSQL would find none
// through a deleted node id. IDs is left as a pure passthrough here, with no
// added Alive check, on that basis -- not because every producer already
// guarantees liveness.
//
// Only the unconstrained default -- "every dense id" -- gets an explicit
// check here: s.NodeCount() grows to keep a tombstoned base node's dense id
// occupied (snapshot.View.Alive's doc), so iterating the full range verbatim
// would hand a dead id to fn as if it were a real match.
func (e Endpoint) Iterate(s *snapshot.View, fn func(snapshot.NodeID) bool) {
	switch {
	case e.IDs != nil:
		for _, id := range e.IDs {
			if !fn(id) {
				return
			}
		}
	case e.Bits != nil:
		e.Bits.Iterate(fn)
	default:
		total := s.NodeCount()
		overlay := s.Overlay()
		for i := 0; i < total; i++ {
			id := snapshot.NodeID(i)
			if overlay && !s.Alive(id) {
				continue
			}
			if !fn(id) {
				return
			}
		}
	}
}

// Has reports whether e matches id. IDs is documented as ascending, so the
// IDs branch binary-searches rather than scanning; the Bits branch defers to
// snapshot.Bitset.Has (O(1)); the unconstrained default matches every id.
func (e Endpoint) Has(id snapshot.NodeID) bool {
	switch {
	case e.IDs != nil:
		i := sort.Search(len(e.IDs), func(i int) bool { return e.IDs[i] >= id })
		return i < len(e.IDs) && e.IDs[i] == id
	case e.Bits != nil:
		return e.Bits.Has(id)
	default:
		return true
	}
}

// SelfEndpointConflict reports whether roots and terminals share a dense id
// that has at least one outgoing edge in s (of any kind, not just those the
// query's own KindMask allows -- see below for why). It iterates whichever
// side Count(s.NodeCount()) reports as smaller and probes it against the
// other via Has, checking s.Out only for an id that is actually a member of
// both sides, so the cost is bounded by the smaller side's size plus one
// Out lookup per overlapping id.
//
// This exists to let servePathQuery match a real constraint of PostgreSQL's
// own shortest-path implementation: a root node that is also a terminal
// aborts its recursive seed query the moment that node has an outgoing edge
// (shortest_path_self_endpoint_error, raised from the very first BFS hop --
// see dawgs's cypher/models/pgsql/test/translation_cases/shortest_paths.sql
// and drivers/pg/query/sql/schema_up.sql). That failure is unconditional
// for the whole query, not scoped to the offending pair, and it fires for
// both FetchAllShortestPaths's single-pair shape and a Cypher
// shortestPath()/allShortestPaths() form with no explicit `n <> m` filter
// (Query.ExcludeSelf false) -- exactly the two shapes this engine serves.
//
// The check deliberately ignores the query's edge-kind restriction even
// though PostgreSQL's own trigger may well be scoped to it (the seed join's
// WHERE clause could short-circuit the self-check away for a row a kind
// filter already excludes -- the translation this project can inspect
// doesn't settle it either way for every query shape). Any-kind out-degree
// is a superset of kind-restricted out-degree, so this can only make the
// engine decline in strictly more cases than a kind-scoped check would,
// never fewer: if PostgreSQL's trigger does turn out to be kind-scoped, the
// worst outcome is an unnecessary decline (a query PostgreSQL would have
// served itself falls back to it and gets the same right answer); the
// alternative -- a kind-scoped check that turns out too narrow -- would let
// the exact bug this function exists to close back in, silently serving an
// answer for a request PostgreSQL cannot. Callers should decline outright
// whenever SelfEndpointConflict is true and ExcludeSelf is false, rather
// than trying to reproduce PostgreSQL's trigger any more precisely:
// declining is always at least as correct, since PostgreSQL is the fallback
// either way and returns the same answer (error or otherwise) whether or
// not the engine attempted the query first.
func SelfEndpointConflict(s *snapshot.View, roots, terminals Endpoint) bool {
	total := s.NodeCount()

	small, big := roots, terminals
	if terminals.Count(total) < roots.Count(total) {
		small, big = terminals, roots
	}

	conflict := false
	small.Iterate(s, func(id snapshot.NodeID) bool {
		if !big.Has(id) {
			return true
		}
		hasOut := false
		if !s.Overlay() {
			targets, _, _ := s.Out(id)
			hasOut = len(targets) > 0
		} else {
			s.OutEdges(id, func(snapshot.NodeID, snapshot.KindID, uint64) bool {
				hasOut = true
				return false
			})
		}
		if hasOut {
			conflict = true
			return false
		}
		return true
	})
	return conflict
}

// EndpointsIntersect reports whether roots and terminals share a dense id at
// all -- SelfEndpointConflict without its outgoing-edge requirement. It
// iterates whichever side Count(s.NodeCount()) reports as smaller and probes
// it against the other via Has.
func EndpointsIntersect(s *snapshot.View, roots, terminals Endpoint) bool {
	total := s.NodeCount()

	small, big := roots, terminals
	if terminals.Count(total) < roots.Count(total) {
		small, big = terminals, roots
	}

	found := false
	small.Iterate(s, func(id snapshot.NodeID) bool {
		if big.Has(id) {
			found = true
			return false
		}
		return true
	})
	return found
}

// Query describes an AllShortestPaths request.
type Query struct {
	Roots, Terminals Endpoint
	Kinds            *snapshot.KindMask // nil => every kind allowed
	Mode             Mode
	ExcludeSelf      bool // s<>t: skip pairs with r==t (zero-length paths are never produced regardless)
	MaxDepth         int  // hop bound; 0 => the MaxDepth constant (the engine always sets it)
	Limit            int  // 0 => unbounded
	MemoryLimit      uint64

	// Ctx, when set, is the context of the request this traversal serves:
	// AllShortestPaths refuses to start once it is done, and a traversal
	// already running stops at its next check, returning the context's own
	// error (context.Canceled, context.DeadlineExceeded). nil means no
	// context, which is exactly how every caller behaved before this field
	// existed. Without it a cancelled request was traversed in full and
	// answered, where the PostgreSQL shortest-path query this stands in for
	// answers the same context with its cancellation.
	//
	// The checks sit once per (root, terminal) pair in strategy A, once per
	// small-side BFS element in strategy B, and once every
	// cancelCheckInterval iterations of a merge phase's endpoint walk --
	// never on the per-node/per-edge path, which is the steady-state overlay
	// read path on 5M-node graphs and must not pay for this. That bounds
	// what a cancelled request can still spend at one full BFS (or one
	// pair's bidirectional search plus its enumeration), the same unit
	// PairBudget/SideBudget already dispatch on.
	Ctx context.Context

	// PairBudget/SideBudget, when positive, override this package's own
	// PairBudget/SideBudget constants for this call's strategy dispatch
	// only (see AllShortestPaths). Zero (the default) leaves the package
	// constants in effect exactly as before this field existed -- every
	// caller that never sets these (servePathQuery, pathbench, and every
	// test in this package) keeps today's dispatch behavior unconditionally.
	//
	// PairBudget/SideBudget bound how much *preparatory* pair/BFS work a
	// strategy is willing to attempt before a single row exists -- a
	// different axis from Limit/MemoryLimit, which bound the *output* --
	// so a caller that already tracks its own meaningful, per-query work
	// budget (see internal/engine/interpret's Budgets/workMeter) can use
	// these fields to keep a query whose actual affordable search cost is
	// larger than these scale-agnostic package constants from being
	// spuriously declined ErrTooLarge. See
	// internal/engine/interpret/expand.go's strategyBudgetOverrides for the
	// one caller that sets these today, and its doc comment for the
	// investigation that motivated this field.
	PairBudget int
	SideBudget int

	// WorkLimit, when positive, bounds the work the search may do, counted
	// in searchWork's unit (one per node expanded plus one per adjacency slot
	// inspected, and so on). A search past it stops at its next check -- the
	// end of a BFS level, the end of a pair, a batch of enumeration or merge
	// steps -- and fails with ErrWorkLimit. Zero is unbounded, which is how
	// servePathQuery and this package's own tests run.
	//
	// PairBudget and SideBudget only decide whether a strategy is tried;
	// before this field, nothing bounded what the tried strategy then did.
	// Strategy A searches up to PairBudget pairs, each a bidirectional search
	// and two depth-capped BFS runs, and none of that reached the caller's
	// work budget: 4096 pairs over a large graph walked hundreds of times the
	// work budget interpret allows a whole query. AllShortestPathsCounted
	// reports the work done, so the caller charges it too.
	WorkLimit int64

	// ScratchLimit, when positive, caps strategy B's scratch reservation on
	// its own, on top of the MemoryLimit check the reservation always makes
	// (memBudget.reserve). Zero leaves MemoryLimit as the only check.
	//
	// It exists because a caller may size MemoryLimit for its OUTPUT, by the
	// longest path the query can return -- interpret's shortestPathBudget
	// does -- and the scratch does not grow with path length: it is 5 bytes
	// per node of the whole snapshot per small-side element, whatever the
	// depth. Under dawgs v1.0 an unbounded pattern is reckoned at
	// MaxRepresentableDepth, and an explicit bound can ask for as much,
	// which gave the scratch up to 6.6 times the room the same budgets give
	// a 15-hop path, enough that on a sparse graph the reservation refused
	// nothing.
	ScratchLimit uint64

	// LimitIsCap says Limit is the caller's own budget cut-off rather than
	// the query's LIMIT: a caller that gets Limit paths back declines the
	// query, since it can afford one fewer (interpret's
	// expandShortestPathComponent sets Limit to its row cap plus one when no
	// LIMIT of the query's own was pushed in). A strategy may then fail with
	// ErrTooLarge as soon as it knows it would reach Limit, without building
	// the paths. strategyLevels does, on the pairs one level of one seed
	// adds.
	LimitIsCap bool
}

// ErrTooLarge is returned by AllShortestPaths when a Query is too large for
// any of the in-memory engine's strategies; the caller is expected to
// delegate the query to PostgreSQL instead.
var ErrTooLarge = errors.New("bloodtrail: query too large for the path engine")

// AllShortestPaths picks a strategy:
//
//	A. both sides materialize to <= PairBudget pairs: iterate pairs in
//	   (root, terminal) ascending dense order, pairPaths each, respecting
//	   Limit.
//	B. one side materializes to <= SideBudget ids and the other is larger
//	   or unconstrained: one full BFS per small-side element (parallel
//	   across GOMAXPROCS goroutines, each with its own scratch), then
//	   enumerate grouped by (root asc, terminal asc) until Limit. Also
//	   ErrTooLarge when that scratch set alone does not fit MemoryLimit --
//	   see strategySmallSide.
//	D. ModeOne only, and only with a WorkLimit (which bounds it) and at
//	   least one side constrained: strategyLevels, level by level from the
//	   smaller constrained side with one scratch buffer, stopping at Limit.
//	C. otherwise: return ErrTooLarge (caller delegates to PostgreSQL).
//
// Strategies A and B order results by (root dense id, terminal dense id);
// depths within a pair are equal by construction, and in ModeAll across
// pairs too (see ModeAll). Dense ascending == database-id ascending because
// the snapshot loads nodes ordered by id. Strategy D orders them by (depth,
// seed, discovery) instead -- see strategyLevels for why that, cut at Limit,
// is an answer PostgreSQL gives.
//
// q.Ctx, when set, fails the call with the request context's own error --
// before any work if it is already done, and at the next check of whichever
// strategy ran otherwise. See Query.Ctx. q.WorkLimit, when set, bounds the
// work the search does; AllShortestPathsCounted reports that work too.
func AllShortestPaths(s *snapshot.View, q Query) ([]Path, error) {
	paths, _, err := AllShortestPathsCounted(s, q)
	return paths, err
}

// AllShortestPathsCounted is AllShortestPaths, also reporting the work the
// search did (Query.WorkLimit's unit), whether it succeeded or not. See
// AllShortestPathsReported.
func AllShortestPathsCounted(s *snapshot.View, q Query) ([]Path, int64, error) {
	paths, report, err := AllShortestPathsReported(s, q)
	return paths, report.Work, err
}

// Strategy names the strategy AllShortestPaths dispatched a query to, in the
// words the engine's served log line uses for it.
type Strategy string

const (
	// StrategyNone: the query declined before any strategy ran (ErrTooLarge
	// from the dispatch itself, or a request already cancelled).
	StrategyNone Strategy = ""
	// StrategyPairs is strategy A (strategyPairs).
	StrategyPairs Strategy = "pairs"
	// StrategySmallSide is strategy B (strategySmallSide).
	StrategySmallSide Strategy = "small_side"
	// StrategyLevels is strategy D (strategyLevels).
	StrategyLevels Strategy = "levels"
)

// Report is what a search says about itself besides its paths: the work it
// did, in Query.WorkLimit's unit, and the strategy it ran. Both are set
// whether the search succeeded or not.
type Report struct {
	Work     int64
	Strategy Strategy
}

// AllShortestPathsReported is AllShortestPaths, also returning its Report.
// A search whose work passed q.WorkLimit fails with ErrWorkLimit whatever
// its strategy returned: the check below is the backstop that keeps a result
// a search stopped short of, or finished only by running past the limit,
// from ever being returned as an answer.
func AllShortestPathsReported(s *snapshot.View, q Query) ([]Path, Report, error) {
	work := &searchWork{limit: q.WorkLimit}
	paths, strategy, err := allShortestPaths(s, q, work)
	if err == nil {
		err = work.err()
	}
	if errors.Is(err, ErrWorkLimit) {
		paths = nil
	}
	return paths, Report{Work: work.total(), Strategy: strategy}, err
}

// allShortestPaths is AllShortestPaths' strategy dispatch, counting into
// work and naming the strategy it ran.
func allShortestPaths(s *snapshot.View, q Query, work *searchWork) ([]Path, Strategy, error) {
	if err := (&cancelCheck{ctx: q.Ctx}).err(); err != nil {
		return nil, StrategyNone, err
	}

	n := s.NodeCount()

	maxDepth := q.MaxDepth
	if maxDepth <= 0 {
		maxDepth = MaxDepth
	}
	// A bound past what an int8 distance can hold is searched only to
	// MaxRepresentableDepth: every search below clamps itself there (bfsFrom,
	// pairShortest), and the query declines (ErrTooLarge) when that clamp,
	// rather than the graph, ended the search. Searching on would make every
	// answer wrong rather than merely incomplete: the wrapped distances made
	// strategy A prune at the first hop (a 128-hop chain yielded zero paths
	// where one exists) and strategy B read a wrapped 0 as the seed's own
	// distance, emitting paths that start at some unrelated node instead of
	// the query's root. Declining hands the query to PostgreSQL, which
	// honors the bound.

	// q.Kinds nil means "every kind allowed" (the field's own doc); bfs.go's
	// five kinds.Has(k) consumption sites treat a nil kinds exactly that way,
	// so no mask needs to be built here at all. Building one used to require
	// sizing it to s.Base().MaxKindID+SetAll(), which silently excluded any
	// kind first introduced by a delta segment after the base snapshot was
	// built (KindMask.Set/Has both no-op above the mask's own ceiling) --
	// an untyped shortestPath()/allShortestPaths() whose only admissible
	// edges were all delta-added returned zero paths instead of the real
	// ones. Passing kinds through unchanged removes the ceiling instead of
	// trying to widen it.
	kinds := q.Kinds

	budget := &memBudget{limit: q.MemoryLimit, scratchLimit: q.ScratchLimit}

	pairBudget := int64(PairBudget)
	if q.PairBudget > 0 {
		pairBudget = int64(q.PairBudget)
	}
	sideBudget := SideBudget
	if q.SideBudget > 0 {
		sideBudget = q.SideBudget
	}

	rootsUnconstrained := q.Roots.Unconstrained()
	termsUnconstrained := q.Terminals.Unconstrained()
	rootCount := q.Roots.Count(n)
	termCount := q.Terminals.Count(n)

	switch {
	case !rootsUnconstrained && !termsUnconstrained && int64(rootCount)*int64(termCount) <= pairBudget:
		paths, err := strategyPairs(s, q, kinds, maxDepth, budget, work)
		return paths, StrategyPairs, err
	case !rootsUnconstrained && rootCount <= sideBudget:
		paths, err := strategySmallSide(s, q, kinds, maxDepth, budget, true, work)
		return paths, StrategySmallSide, err
	case !termsUnconstrained && termCount <= sideBudget:
		paths, err := strategySmallSide(s, q, kinds, maxDepth, budget, false, work)
		return paths, StrategySmallSide, err
	case q.Mode == ModeOne && q.WorkLimit > 0 && (!rootsUnconstrained || !termsUnconstrained):
		seedRoots := !rootsUnconstrained && (termsUnconstrained || rootCount <= termCount)
		paths, err := strategyLevels(s, q, kinds, maxDepth, budget, seedRoots, work)
		return paths, StrategyLevels, err
	default:
		return nil, StrategyNone, ErrTooLarge
	}
}

// pathCap returns the cap to pass to pairPaths/enumerate for their next
// call, and whether limit is already satisfied (in which case the caller
// should stop iterating entirely — no further calls for any remaining
// pair/root/terminal).
//
// pairEnumerate and enumerate's shared stop condition is sink.n == cap,
// checked against the sink's cumulative path count across every pair or BFS
// element a strategy merges — not a per-call counter. So cap must be an
// absolute target ("stop once total output reaches N"), never a delta
// relative to this call ("N more from here"): a delta compared against a
// cumulative counter either overruns (the delta is counted from 0 while the
// sink already holds prior pairs' paths) or, once have exceeds limit/2,
// never fires at all, letting a call run unbounded.
//
// limit<=0 means the query has no Limit. oneMore restricts the upcoming
// call to contribute at most one additional path — ModeOne's "one path per
// pair/root" — expressed as have+1 (not a bare 1) so it composes with
// output already collected by earlier pairs/elements; when limit is also
// set, the tighter of the two absolute targets wins.
func pathCap(limit, have int, oneMore bool) (cap int, done bool) {
	if limit > 0 && have >= limit {
		return 0, true
	}
	cap = limit
	if oneMore {
		if next := have + 1; cap <= 0 || next < cap {
			cap = next
		}
	}
	return cap, false
}

// strategyPairs implements strategy A: iterate every (root, terminal) pair
// in ascending dense order and run pairPaths on each, sharing one set of
// scratch buffers and stopping once Limit is reached. In ModeAll a pair is
// only enumerated at the query's overall shortest length (shortestLevel),
// and a Limit reached at a longer length keeps the scan going.
func strategyPairs(s *snapshot.View, q Query, kinds *snapshot.KindMask, maxDepth int, budget *memBudget, work *searchWork) ([]Path, error) {
	n := s.NodeCount()
	scF, scT, scTmp := getScratch(n), getScratch(n), getScratch(n)
	defer putScratch(scF)
	defer putScratch(scT)
	defer putScratch(scTmp)
	oneMore := q.Mode == ModeOne
	cancel := &cancelCheck{ctx: q.Ctx}

	sink := &pathSink{}
	var callErr error
	var level shortestLevel

	q.Roots.Iterate(s, func(r snapshot.NodeID) bool {
		stopOuter := false
		q.Terminals.Iterate(s, func(t snapshot.NodeID) bool {
			// One pair is this strategy's unit of work -- a whole
			// bidirectional search plus its enumeration -- so the request's
			// context and the work limit are checked once per pair,
			// unconditionally (Query.Ctx, Query.WorkLimit).
			err := cancel.err()
			if err == nil {
				err = work.charge(1)
			}
			if err != nil {
				callErr = err
				stopOuter = true
				return false
			}
			if q.ExcludeSelf && r == t {
				return true
			}
			if q.Mode == ModeAll {
				// A pair longer than the length already admitted can only be
				// rejected, so its search stops there instead of at maxDepth.
				depth := maxDepth
				if level.best > 0 && level.best < depth {
					depth = level.best
				}
				D, cut := pairShortest(s, r, t, kinds, depth, scF, scT, scTmp, work)
				if err := work.err(); err != nil {
					callErr = err
					stopOuter = true
					return false
				}
				if cut {
					callErr = ErrTooLarge
					stopOuter = true
					return false
				}
				if !level.admit(D, sink, budget) {
					return true
				}
				cap, done := pathCap(q.Limit, sink.n, false)
				if done {
					stopOuter = level.final()
					return !stopOuter
				}
				if err := pairEnumerate(s, r, t, D, kinds, cap, budget, scF, scT, sink, work); err != nil {
					callErr = err
					stopOuter = true
					return false
				}
				return true
			}
			cap, done := pathCap(q.Limit, sink.n, oneMore)
			if done {
				stopOuter = true
				return false
			}
			if err := pairPaths(s, r, t, kinds, maxDepth, cap, budget, scF, scT, scTmp, sink, work); err != nil {
				callErr = err
				stopOuter = true
				return false
			}
			return true
		})
		return !stopOuter && callErr == nil
	})

	if callErr != nil {
		return sink.paths(), callErr
	}
	return sink.paths(), nil
}

// smallSideDist is one small-side element's BFS result: dists holds either
// distances-from-elem (elem is a root) or distances-to-elem (elem is a
// terminal), matching bfsFrom's forward parameter used to compute it.
type smallSideDist struct {
	elem  snapshot.NodeID
	dists *scratch
}

// bfsSmallSide runs one full bfsFrom per element of elems (elems must
// already be in ascending order), in parallel across
// min(GOMAXPROCS, len(elems)) workers. Each worker owns and writes only the
// scratch buffers for the elements it is assigned, so no synchronization is
// needed beyond the fan-out/fan-in itself: results[i] is written by exactly
// one goroutine before g.Wait returns.
//
// ctx is the request's context (Query.Ctx), nil for none: each worker checks
// it once per element, before starting that element's BFS, so a cancelled
// request stops within one BFS run instead of finishing every element it was
// assigned. A worker that fails stops its siblings at the same point (the
// shared stop flag below). One full BFS is this strategy's unit of work,
// which is why the check sits here and not inside bfsFrom's own per-node
// walk (Query.Ctx).
//
// The workers share work, charged once per BFS level (bfsFrom): a BFS that
// takes the total past Query.WorkLimit stops at the end of that level, its
// worker fails with ErrWorkLimit, and the others stop at their own next
// level, since every charge past the limit fails.
//
// The returned results slice is always complete in length and must be
// recycled by the caller even when the error is non-nil -- an aborted worker
// simply leaves zero-value (nil dists) entries behind, exactly as the
// workers<1 path already did.
func bfsSmallSide(ctx context.Context, s *snapshot.View, elems []snapshot.NodeID, forward bool, kinds *snapshot.KindMask, maxDepth int, work *searchWork) ([]smallSideDist, error) {
	n := s.NodeCount()
	results := make([]smallSideDist, len(elems))

	workers := runtime.GOMAXPROCS(0)
	if workers > len(elems) {
		workers = len(elems)
	}
	if workers < 1 {
		return results, nil
	}

	chunk := (len(elems) + workers - 1) / workers

	// stop is set by the first worker that fails: once one BFS has been cut
	// short (ErrTooLarge), or the request is done, the query declines
	// whatever the others find, so they stop at their next element instead
	// of finishing their chunks, and Wait returns that first error. A flag
	// rather than errgroup.WithContext: a derived context would answer Err()
	// for the request, and every check in this package reads the request's
	// own Err().
	var (
		g    errgroup.Group
		stop atomic.Bool
	)
	for w := 0; w < workers; w++ {
		lo := w * chunk
		hi := lo + chunk
		if hi > len(elems) {
			hi = len(elems)
		}
		if lo >= hi {
			continue
		}
		g.Go(func() error {
			// Its own cancelCheck: the type is not safe for concurrent use,
			// and ctx.Err() is.
			cancel := &cancelCheck{ctx: ctx}
			for i := lo; i < hi; i++ {
				if stop.Load() {
					return nil
				}
				if err := cancel.err(); err != nil {
					stop.Store(true)
					return err
				}
				sc := getScratch(n)
				deepest := bfsFrom(s, elems[i], forward, kinds, maxDepth, sc, work)
				results[i] = smallSideDist{elem: elems[i], dists: sc}
				// A BFS the work limit stopped left its distances partial.
				if err := work.err(); err != nil {
					stop.Store(true)
					return err
				}
				// Nodes still at MaxRepresentableDepth with the bound past
				// it: the search stopped at what scratch.dist can hold, not
				// at the bound, so the distances it left are incomplete.
				if deepest == MaxRepresentableDepth && maxDepth > MaxRepresentableDepth {
					stop.Store(true)
					return ErrTooLarge
				}
			}
			return nil
		})
	}

	// bfsFrom itself cannot fail; a worker returns the request context's own
	// error, ErrWorkLimit, or ErrTooLarge for a search cut short at
	// MaxRepresentableDepth.
	return results, g.Wait()
}

// materialize collects e's matched dense ids, in ascending order, into a
// slice.
func materialize(e Endpoint, s *snapshot.View) []snapshot.NodeID {
	elems := make([]snapshot.NodeID, 0, e.Count(s.NodeCount()))
	e.Iterate(s, func(id snapshot.NodeID) bool {
		elems = append(elems, id)
		return true
	})
	return elems
}

// strategySmallSide implements strategy B. It runs one full BFS per element
// of whichever endpoint is smaller (smallIsRoots selects which), in
// parallel via bfsSmallSide, then enumerates paths in a strictly ordered
// sequential merge phase so output order (and Limit truncation) is
// independent of goroutine scheduling.
//
// The scratch set this holds -- one distance buffer per small-side element,
// live from bfsSmallSide's fan-out until the merge below has returned -- is
// charged to the query's own memory limit (budget.reserve), and capped by
// Query.ScratchLimit when the caller sets one, before any of THAT set is
// allocated, and the whole query declines ErrTooLarge if it does not fit, so
// the caller delegates to PostgreSQL instead. The small-side id
// slice materialize builds just above is deliberately left out of the
// reservation: the reservation needs its length, and the slice is 8 bytes
// per element against the scratch's 5*NodeCount bytes per element, so it is
// strictly smaller than one buffer of the set it precedes. Nothing bounded that set
// before: Query.SideBudget caps how many BFS runs a caller will attempt, and
// the package default of 16 keeps the set small, but a caller that raises it
// from its own work budget (interpret's strategyBudgetOverrides) grows the
// set with it -- at the interpreter's default work budget, up to roughly
// 1.3 GB on a sparse graph, since each buffer costs 5 bytes per node of the
// WHOLE snapshot however few nodes the search reaches. No documented budget
// was exceeded by that; nothing accounted for it either.
//
// strategyPairs' own three scratches are deliberately not reserved: three is
// a constant, not something a caller's budget can scale.
func strategySmallSide(s *snapshot.View, q Query, kinds *snapshot.KindMask, maxDepth int, budget *memBudget, smallIsRoots bool, work *searchWork) ([]Path, error) {
	small := q.Terminals
	if smallIsRoots {
		small = q.Roots
	}
	elems := materialize(small, s)

	if !budget.reserve(scratchBytes(s.NodeCount()) * uint64(len(elems))) {
		return nil, ErrTooLarge
	}

	// small side = roots -> forward BFS (dist-from-root) per root.
	// small side = terminals -> reverse BFS (dist-to-terminal) per terminal.
	results, bfsErr := bfsSmallSide(q.Ctx, s, elems, smallIsRoots, kinds, maxDepth, work)
	// The merge phases below are the scratches' last readers; recycle them
	// once whichever merge ran has returned (scratchPool's own doc). A nil
	// dists exists on the workers<1 path and wherever a worker stopped on a
	// cancelled request, both of which leave zero-value entries behind. The
	// defer is registered before bfsErr is inspected so the scratches a
	// stopped fan-out did allocate are still recycled.
	defer func() {
		for _, res := range results {
			if res.dists != nil {
				putScratch(res.dists)
			}
		}
	}()
	if bfsErr != nil {
		return nil, bfsErr
	}

	if smallIsRoots {
		return mergeSmallRoots(s, q, kinds, budget, results, work)
	}
	return mergeSmallTerminals(s, q, kinds, budget, results, work)
}

// mergeSmallRoots merges strategy B's per-root BFS results (small side =
// roots) into output ordered by (root asc, terminal asc). Because the small
// side already equals the output's outer grouping key, no cross-element
// merge is needed: each root's full contribution is emitted before moving
// to the next. Per root r, distances are FROM r, so each reached terminal
// is enumerated backward over the In-CSR mirror (enumerate's forward=false)
// and reversed into a root-to-terminal Path. ModeAll admits pairs through
// shortestLevel, exactly as strategyPairs does.
func mergeSmallRoots(s *snapshot.View, q Query, kinds *snapshot.KindMask, budget *memBudget, results []smallSideDist, work *searchWork) ([]Path, error) {
	oneMore := q.Mode == ModeOne
	cancel := &cancelCheck{ctx: q.Ctx}
	tally := &workTally{w: work}
	sink := &pathSink{}
	var callErr error
	var level shortestLevel

	for _, res := range results {
		r, sc := res.elem, res.dists
		stop := false
		q.Terminals.Iterate(s, func(t snapshot.NodeID) bool {
			// This walk covers the whole terminal side -- up to every node
			// in the snapshot -- at one distance lookup per step, so the
			// request's context and the work limit are checked on the
			// batched cadence rather than per terminal (Query.Ctx,
			// workTally).
			err := cancel.step()
			if err == nil {
				err = tally.add(1)
			}
			if err != nil {
				callErr = err
				stop = true
				return false
			}
			if q.ExcludeSelf && r == t {
				return true
			}
			d, reached := sc.get(t)
			if !reached {
				return true
			}
			if q.Mode == ModeAll {
				if !level.admit(int(d), sink, budget) {
					return true
				}
				cap, done := pathCap(q.Limit, sink.n, false)
				if done {
					stop = level.final()
					return !stop
				}
				if err := enumerate(s, t, sc, kinds, cap, budget, sink, false, work); err != nil {
					callErr = err
					stop = true
					return false
				}
				return true
			}
			cap, done := pathCap(q.Limit, sink.n, oneMore)
			if done {
				stop = true
				return false
			}
			if err := enumerate(s, t, sc, kinds, cap, budget, sink, false, work); err != nil {
				callErr = err
				stop = true
				return false
			}
			return true
		})
		if stop {
			break
		}
	}
	if err := tally.flush(); callErr == nil {
		callErr = err
	}

	if callErr != nil {
		return sink.paths(), callErr
	}
	return sink.paths(), nil
}

// mergeSmallTerminals merges strategy B's per-terminal BFS results (small
// side = terminals) into output ordered by (root asc, terminal asc). Unlike
// mergeSmallRoots, the small side here is the output's inner key, so the
// merge walks roots ascending over the union of every element's reached
// roots, and for each root walks the (already-ascending) small-side list
// checking each element's distance buffer for reachability. Per terminal
// x, distances are TO x, so each reached root is enumerated forward over
// the Out-CSR (enumerate's forward=true), enumerate's own original
// direction. ModeAll admits pairs through shortestLevel, exactly as
// strategyPairs does.
func mergeSmallTerminals(s *snapshot.View, q Query, kinds *snapshot.KindMask, budget *memBudget, results []smallSideDist, work *searchWork) ([]Path, error) {
	oneMore := q.Mode == ModeOne
	cancel := &cancelCheck{ctx: q.Ctx}
	tally := &workTally{w: work}
	sink := &pathSink{}
	var callErr error
	var level shortestLevel

	q.Roots.Iterate(s, func(r snapshot.NodeID) bool {
		// This walk covers the whole root side -- up to every node in the
		// snapshot -- at one distance lookup per small-side element, so the
		// request's context is checked on the batched cadence rather than
		// per root (Query.Ctx), and the lookups are charged in batches
		// (workTally).
		if err := cancel.step(); err != nil {
			callErr = err
			return false
		}
		for _, res := range results {
			if err := tally.add(1); err != nil {
				callErr = err
				return false
			}
			t, sc := res.elem, res.dists
			if q.ExcludeSelf && r == t {
				continue
			}
			d, reached := sc.get(r)
			if !reached {
				continue
			}
			if q.Mode == ModeAll {
				if !level.admit(int(d), sink, budget) {
					continue
				}
				cap, done := pathCap(q.Limit, sink.n, false)
				if done {
					if level.final() {
						return false
					}
					continue
				}
				if err := enumerate(s, r, sc, kinds, cap, budget, sink, true, work); err != nil {
					callErr = err
					return false
				}
				continue
			}
			cap, done := pathCap(q.Limit, sink.n, oneMore)
			if done {
				return false
			}
			if err := enumerate(s, r, sc, kinds, cap, budget, sink, true, work); err != nil {
				callErr = err
				return false
			}
		}
		return callErr == nil
	})
	if err := tally.flush(); callErr == nil {
		callErr = err
	}

	if callErr != nil {
		return sink.paths(), callErr
	}
	return sink.paths(), nil
}
