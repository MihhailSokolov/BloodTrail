// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"log/slog"
	"strings"
	"testing"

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

// requireDialectDecline fails t unless logs' only decline names reasonDialect.
func requireDialectDecline(t *testing.T, logs string) {
	t.Helper()

	matches := multiGraphDeclineReason.FindAllStringSubmatch(logs, -1)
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
