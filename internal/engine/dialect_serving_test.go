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
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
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
