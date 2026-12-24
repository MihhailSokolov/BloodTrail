// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// newDialectServingEngine builds an enabled engine with dialect d over the relationship fixture
// (buildRelSpecSnapshot), logging at Debug into the returned builder. The pg driver is a bare one
// (nil pool): every call below serves from the replica or declines before reaching it.
func newDialectServingEngine(t *testing.T, d dialect.Dialect) (*Engine, *strings.Builder) {
	t.Helper()

	logs := &strings.Builder{}
	e := New(pg.NewDriver(size.Gibibyte, nil), nil, Config{
		Enabled: true,
		Dialect: d,
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	e.mapKind = fakeKindMapper(relSpecKindByName())
	e.mapKindNames = fakeResolver(t, relSpecKindNames())
	e.snap.Store(snapshot.NewView(buildRelSpecSnapshot(t)))
	return e, logs
}

// markDialectConfirmed records a confirmed dialect on e, for a test about loading that runs with
// a stubbed loader and no PostgreSQL for the self-check to probe. Such a test already stores a
// replica directly, which in production only a confirmed dialect can publish (dialectState).
func markDialectConfirmed(e *Engine) {
	e.dialectState.Store(dialectConfirmed)
}

// requireDialectDecline fails t unless logs' only decline names reasonDialect.
func requireDialectDecline(t *testing.T, logs string) {
	t.Helper()

	matches := declineReasonAttr.FindAllStringSubmatch(logs, -1)
	if len(matches) != 1 || matches[0][1] != reasonDialect {
		t.Fatalf("decline reasons = %v, want exactly one %q\nlog:\n%s", matches, reasonDialect, logs)
	}
}

// TestTryCypherDeclinesWithUnknownDialect: an engine whose dawgs version is not in the dialect
// table does not know which answers PostgreSQL gives, so it must not serve a query it would
// otherwise serve, and must say why.
func TestTryCypherDeclinesWithUnknownDialect(t *testing.T) {
	ctx := context.Background()
	const text = `MATCH (n:User) RETURN count(n)`

	known, _ := newDialectServingEngine(t, graphtest.TestDialect())
	result, ok := known.TryCypher(ctx, nil, text, nil)
	if !ok {
		t.Fatalf("declined under the linked dialect: the query no longer shows the decline below is about the dialect")
	}
	result.Close()

	unknown, logs := newDialectServingEngine(t, dialect.Unknown)
	if result, ok := unknown.TryCypher(ctx, nil, text, nil); ok {
		result.Close()
		t.Fatalf("served under the Unknown dialect")
	}
	requireDialectDecline(t, logs.String())

	// TryCypher declines before Execute could refuse, but the refusal maps to the same reason.
	if got := cypherExecReason(interpret.ErrUnknownDialect); got != reasonDialect {
		t.Fatalf("cypherExecReason(ErrUnknownDialect) = %q, want %q", got, reasonDialect)
	}
}

// TestTryCypherDeclinesANULInTheText: PostgreSQL accepts no statement and no parameter holding a
// NUL byte, so a query with one in a string or a name fails there, whatever it asks.
func TestTryCypherDeclinesANULInTheText(t *testing.T) {
	e, logs := newDialectServingEngine(t, graphtest.TestDialect())
	for _, text := range []string{
		"MATCH (n:User) WHERE n.name <> 'a%sb' RETURN count(n)",
		"MATCH (n:User) WHERE n.`a%sb` IS NULL RETURN count(n)",
		"MATCH (`a%sb`:User) RETURN count(`a%sb`)",
	} {
		without := strings.ReplaceAll(text, "%s", "")
		result, ok := e.TryCypher(context.Background(), nil, without, nil)
		if !ok {
			t.Fatalf("%s: declined, so the decline below would show nothing", without)
		}
		result.Close()

		mark := logs.Len()
		if result, ok := e.TryCypher(context.Background(), nil, strings.ReplaceAll(text, "%s", "\x00"), nil); ok {
			result.Close()
			t.Errorf("%q: served with a NUL in place of %%s", text)
			continue
		}
		matches := declineReasonAttr.FindAllStringSubmatch(logs.String()[mark:], -1)
		if len(matches) != 1 || matches[0][1] != reasonUnsupported {
			t.Errorf("%q: decline reasons = %v, want exactly one %q", text, matches, reasonUnsupported)
		}
	}
}

// TestBuilderAndPathServingDeclineWithUnknownDialect is TestTryCypherDeclinesWithUnknownDialect
// for every builder-serving entry point and the shortest-path pipeline.
func TestBuilderAndPathServingDeclineWithUnknownDialect(t *testing.T) {
	for _, tc := range builderAndPathEntryPoints(context.Background()) {
		t.Run(tc.name, func(t *testing.T) {
			known, _ := newDialectServingEngine(t, graphtest.TestDialect())
			if !tc.serve(known) {
				t.Fatalf("declined under the linked dialect: the fixture no longer reaches the serving path")
			}

			unknown, logs := newDialectServingEngine(t, dialect.Unknown)
			if tc.serve(unknown) {
				t.Fatalf("served under the Unknown dialect")
			}
			requireDialectDecline(t, logs.String())
		})
	}
}

// rejectedDialectEngine is newDialectServingEngine with the linked dialect after the startup
// self-check rejected it, its log reset so it holds only what follows the rejection.
func rejectedDialectEngine(t *testing.T) (*Engine, *strings.Builder) {
	t.Helper()

	e, logs := newDialectServingEngine(t, graphtest.TestDialect())
	e.rejectDialect(context.Background(), []string{"probe: observed something"})
	logs.Reset()
	return e, logs
}

// TestRejectedDialectTurnsTheEngineOff: once the startup self-check has rejected the dialect, the
// engine is in delegate mode for good. It logs the rejection once, keeps cfg.Dialect as
// configured, drops the boot gap buffer, never loads, ignores writes, and declines every query
// with "dialect" even over a replica it already holds.
func TestRejectedDialectTurnsTheEngineOff(t *testing.T) {
	ctx := context.Background()

	e, logs := newDialectServingEngine(t, graphtest.TestDialect())
	e.bootGap.activate()
	e.rejectDialect(ctx, []string{"probe A: observed x"})
	e.rejectDialect(ctx, []string{"probe B: observed y"})
	if !e.dialectOff() {
		t.Fatal("dialectOff() = false after rejectDialect")
	}
	if n := strings.Count(logs.String(), "bloodtrail: dawgs behaviour does not match the expected rules, engine disabled"); n != 1 ||
		!strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "probe A: observed x") {
		t.Fatalf("want exactly one Error log carrying the first rejection's mismatches, got %d:\n%s", n, logs.String())
	}
	if e.cfg.Dialect != graphtest.TestDialect() {
		t.Fatalf("cfg.Dialect = %s after the rejection, want it left at %s", e.cfg.Dialect, graphtest.TestDialect())
	}
	if e.bootGap.active.Load() {
		t.Fatal("the boot gap buffer is still armed after the rejection")
	}

	if e.claimRebuildLoop() {
		t.Fatal("claimRebuildLoop() = true after the rejection")
	}
	if err := e.RebuildNow(ctx, "manual"); !errors.Is(err, errDialectRejected) {
		t.Fatalf("RebuildNow() = %v, want errDialectRejected", err)
	}
	if got := e.RebuildCount(); got != 0 {
		t.Fatalf("RebuildCount() = %d after the rejection, want 0", got)
	}

	// A nil scope sends an enabled engine into fallback; a rejected one ignores it.
	e.Apply(ctx, nil)
	if e.state.Load() != stateServing || strings.Contains(logs.String(), "fallback entered") {
		t.Fatalf("Apply acted on a write after the rejection:\n%s", logs.String())
	}

	t.Run("TryCypher", func(t *testing.T) {
		e, logs := rejectedDialectEngine(t)
		if result, ok := e.TryCypher(ctx, nil, `MATCH (n:User) RETURN count(n)`, nil); ok {
			result.Close()
			t.Fatal("served after the rejection")
		}
		requireDialectDecline(t, logs.String())
	})
	for _, tc := range builderAndPathEntryPoints(ctx) {
		t.Run(tc.name, func(t *testing.T) {
			e, logs := rejectedDialectEngine(t)
			if tc.serve(e) {
				t.Fatal("served after the rejection")
			}
			requireDialectDecline(t, logs.String())
		})
	}
}

// TestRejectedDialectStopsTheFallbackLoop: a fallback recovery loop that finds the dialect
// rejected stops and releases its claim, instead of retrying a load that can only be refused.
func TestRejectedDialectStopsTheFallbackLoop(t *testing.T) {
	e, logs := rejectedDialectEngine(t)
	t.Cleanup(e.Stop)
	e.fallbackRebuilding.Store(true)

	done := make(chan struct{})
	go func() {
		e.runFallbackRebuild()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runFallbackRebuild still running 5s after the dialect was rejected")
	}
	if e.fallbackRebuilding.Load() {
		t.Fatal("the stopped loop kept its claim on fallbackRebuilding")
	}
	if strings.Contains(logs.String(), "fallback rebuild failed") || e.RebuildCount() != 0 {
		t.Fatalf("the loop tried to load (RebuildCount %d):\n%s", e.RebuildCount(), logs.String())
	}
}

// TestUnknownDialectIsRejectedWithoutProbing: an Unknown dialect has nothing to confirm. The first
// load decides it rejected, without probing (the bare driver here could not answer) and without
// logging, and the load is refused.
func TestUnknownDialectIsRejectedWithoutProbing(t *testing.T) {
	e, logs := newDialectServingEngine(t, dialect.Unknown)
	logs.Reset()
	if err := e.RebuildNow(context.Background(), "manual"); !errors.Is(err, errDialectRejected) {
		t.Fatalf("RebuildNow() = %v, want errDialectRejected", err)
	}
	if !e.dialectOff() || e.RebuildCount() != 0 {
		t.Fatalf("dialectOff() = %v, RebuildCount() = %d; want true, 0", e.dialectOff(), e.RebuildCount())
	}
	if logs.Len() != 0 {
		t.Fatalf("the rejection of an Unknown dialect logged:\n%s", logs.String())
	}
}

// readIsolationStubTx is a transaction that reports whether its read runs
// autocommit or at REPEATABLE READ/SERIALIZABLE (StableOrAutocommit), the
// way the root package's read wrapper does. An ID-endpoint path query reads
// only the memory limit from it.
type readIsolationStubTx struct {
	graph.Transaction
	stable bool
}

func (readIsolationStubTx) GraphQueryMemoryLimit() size.Size { return size.Gibibyte }

func (s readIsolationStubTx) StableOrAutocommit() bool { return s.stable }

// requireOnlyDecline fails t unless logs' only decline names reason.
func requireOnlyDecline(t *testing.T, logs, reason string) {
	t.Helper()

	matches := declineReasonAttr.FindAllStringSubmatch(logs, -1)
	if len(matches) != 1 || matches[0][1] != reason {
		t.Fatalf("decline reasons = %v, want exactly one %q\nlog:\n%s", matches, reason, logs)
	}
}

// TestShortestPathsNeedAStableReadUnderV1: under dawgs v1.0, PostgreSQL
// refuses every shortest-path query in an explicit transaction below
// REPEATABLE READ (v1.0 opens it READ ONLY, and its shortest-path functions
// create temporary tables), so the engine declines those queries there
// (shortest_semantics) rather than answer them; other queries still serve.
// A transaction that reports nothing, as a test's bare dawgs transaction,
// counts as autocommit. Under dawgs v0.x the transaction does not matter.
func TestShortestPathsNeedAStableReadUnderV1(t *testing.T) {
	ctx := context.Background()
	d := graphtest.TestDialect()

	cypherCases := []struct{ name, text string }{
		{"allShortestPaths", `MATCH p = allShortestPaths((s:User)-[:AdminTo*1..]->(e:Computer)) RETURN s, e`},
		{"shortestPath", `MATCH p = shortestPath((s:User)-[:AdminTo*1..]->(e:Computer)) RETURN e`},
	}
	for _, tc := range cypherCases {
		t.Run("cypher/"+tc.name, func(t *testing.T) {
			for _, tx := range []graph.Transaction{nil, readIsolationStubTx{stable: true}} {
				e, logs := newDialectServingEngine(t, d)
				result, ok := e.TryCypher(ctx, tx, tc.text, nil)
				if !ok {
					t.Fatalf("declined in a stable read (%T):\n%s", tx, logs.String())
				}
				result.Close()
			}

			e, logs := newDialectServingEngine(t, d)
			result, ok := e.TryCypher(ctx, readIsolationStubTx{stable: false}, tc.text, nil)
			if d == dialect.Legacy {
				if !ok {
					t.Fatalf("declined under dawgs v0.x, whose shortest paths do not depend on the transaction:\n%s", logs.String())
				}
				result.Close()
				return
			}
			if ok {
				result.Close()
				t.Fatalf("served in a read PostgreSQL refuses shortest paths in")
			}
			requireOnlyDecline(t, logs.String(), reasonShortestSemantics)
		})
	}

	t.Run("cypher/no shortest path", func(t *testing.T) {
		e, logs := newDialectServingEngine(t, d)
		result, ok := e.TryCypher(ctx, readIsolationStubTx{stable: false}, `MATCH (n:User) RETURN count(n)`, nil)
		if !ok {
			t.Fatalf("declined a query without a shortest path:\n%s", logs.String())
		}
		result.Close()
	})

	// Node 5 has no outgoing edge, so (5 -> 1) serves an empty answer
	// without hydrating anything from PostgreSQL.
	pathQuery := recognize.PathQuery{Start: recognize.Endpoint{IDs: []graph.ID{5}}, End: recognize.Endpoint{IDs: []graph.ID{1}}}
	t.Run("builder", func(t *testing.T) {
		e, logs := newDialectServingEngine(t, d)
		if _, ok := e.TryAllShortestPaths(ctx, readIsolationStubTx{stable: true}, pathQuery); !ok {
			t.Fatalf("declined in a stable read:\n%s", logs.String())
		}

		e, logs = newDialectServingEngine(t, d)
		_, ok := e.TryAllShortestPaths(ctx, readIsolationStubTx{stable: false}, pathQuery)
		if d == dialect.Legacy {
			if !ok {
				t.Fatalf("declined under dawgs v0.x:\n%s", logs.String())
			}
			return
		}
		if ok {
			t.Fatalf("served in a read PostgreSQL refuses shortest paths in")
		}
		requireOnlyDecline(t, logs.String(), reasonShortestSemantics)
	})
}

// TestBuilderSelfPairUnderV1: dawgs v1.0.2's FetchAllShortestPaths refuses
// every pair whose start is its end (SQLSTATE 22023), outgoing edge or not;
// v0.x and v1.0.0 refuse one only when the node has an outgoing edge. Node 5
// has none, so under v1.0 the engine declines the pair (self_endpoint),
// which hands the caller whichever answer the linked dawgs gives, and under
// v0.x it serves the empty answer as before.
func TestBuilderSelfPairUnderV1(t *testing.T) {
	ctx := context.Background()
	d := graphtest.TestDialect()
	pathQuery := recognize.PathQuery{Start: recognize.Endpoint{IDs: []graph.ID{5}}, End: recognize.Endpoint{IDs: []graph.ID{5}}}

	e, logs := newDialectServingEngine(t, d)
	paths, ok := e.TryAllShortestPaths(ctx, readIsolationStubTx{stable: true}, pathQuery)
	if d == dialect.Legacy {
		if !ok || len(paths) != 0 {
			t.Fatalf("TryAllShortestPaths = %v, %v; want an empty served answer under dawgs v0.x:\n%s", paths, ok, logs.String())
		}
		return
	}
	if ok {
		t.Fatalf("served a pair whose start is its end")
	}
	requireOnlyDecline(t, logs.String(), reasonSelfEndpoint)
}
