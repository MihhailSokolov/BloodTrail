// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// cliqueHeapCeiling is how far the heap may grow while TryCypher refuses an
// uncapped walk over the clique. The walk's own state stays at tens of
// megabytes (maxCypherLiveRows at one row per deep frame); the rest is
// garbage the collector has not reached yet.
const cliqueHeapCeiling = 1 << 30

// TestUncappedExpansionOverACliqueDeclinesWithBudget runs `*1..` over a
// 2,000-node clique (an edge from every node to every other) through
// TryCypher under V1, which has no hop cap. The trail walk goes deep, the
// budgets the engine serves Cypher with (maxCypherWork, maxCypherLiveRows)
// must refuse it, so the query declines with "budget" and goes to
// PostgreSQL, and the heap must not grow past cliqueHeapCeiling first. The
// walk runs under graphtest.HeapGrowthUnder, so budgets that failed to stop
// it would end in a different decline, not an exhausted machine.
//
// A dialect.V1 engine names its columns from a dawgs v1.0 translation, so on
// a v0.x build it declines (column_names) before executing anything; the
// interpreter's own TestUncappedTrailWalkStaysWithinBudgets covers the walk
// on every build.
func TestUncappedExpansionOverACliqueDeclinesWithBudget(t *testing.T) {
	if graphtest.TestDialect() != dialect.V1 {
		t.Skipf("dialect.V1 needs a dawgs v1.0 build; this one is %s", graphtest.TestDialect())
	}
	if testing.Short() {
		t.Skip("builds a 4-million-edge clique")
	}

	const nodes = 2000
	kinds := map[snapshot.KindID]string{1: "User", 2: "MemberOf"}
	b := snapshot.NewBuilder(1)
	b.SetKinds(kinds)
	for i := 0; i < nodes; i++ {
		if err := b.AddNode(uint64(i+1), []snapshot.KindID{1}, []byte(fmt.Sprintf(`{"name":"c%d"}`, i))); err != nil {
			t.Fatalf("AddNode: %v", err)
		}
	}
	id := uint64(nodes + 1)
	for i := 0; i < nodes; i++ {
		for j := 0; j < nodes; j++ {
			if i != j {
				b.AddEdge(id, uint64(i+1), uint64(j+1), 2)
				id++
			}
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	logs := &strings.Builder{}
	e := New(pg.NewDriver(size.Gibibyte, nil), nil, Config{
		Enabled: true,
		Dialect: dialect.V1,
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	e.snap.Store(snapshot.NewView(snap))

	for _, text := range []string{
		`MATCH (a:User {name:'c0'})-[:MemberOf*1..]->(b) RETURN count(b)`,
		`MATCH (a)-[:MemberOf*1..]->(b:User {name:'c0'}) RETURN count(a)`,
	} {
		t.Run(text, func(t *testing.T) {
			mark := len(logs.String())
			var served bool
			peak := graphtest.HeapGrowthUnder(cliqueHeapCeiling, func(ctx context.Context) {
				var result graph.Result
				if result, served = e.TryCypher(ctx, nil, text, nil); served {
					result.Close()
				}
			})
			if served {
				t.Fatalf("TryCypher served the walk")
			}
			reasons := declineReasonAttr.FindAllStringSubmatch(logs.String()[mark:], -1)
			if len(reasons) != 1 || reasons[0][1] != reasonBudget {
				t.Fatalf("decline reasons = %v, want exactly one %q (heap grew %d MiB)", reasons, reasonBudget, peak>>20)
			}
			if peak > cliqueHeapCeiling {
				t.Fatalf("heap grew %d MiB before the decline, want at most %d MiB", peak>>20, cliqueHeapCeiling>>20)
			}
			t.Logf("declined %q with the heap %d MiB above its start", reasonBudget, peak>>20)
		})
	}
	if strings.Contains(logs.String(), cypherServedLogMessage) {
		t.Fatalf("a served line was logged:\n%s", logs.String())
	}
}
