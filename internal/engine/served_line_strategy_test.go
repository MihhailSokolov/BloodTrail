// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/specterops/dawgs/drivers/pg"
	"github.com/specterops/dawgs/util/size"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestCypherServedLineNamesOnlyAShortestPathStrategy pins the served line's
// strategy attribute: a query that ran a shortest-path search names the
// strategy that answered it, and a query without one carries no strategy at
// all, so its line is what it was before the attribute existed. Neither
// query returns a path or an edge, so both are served without PostgreSQL.
func TestCypherServedLineNamesOnlyAShortestPathStrategy(t *testing.T) {
	const (
		kTarget snapshot.KindID = 1
		kE      snapshot.KindID = 2
	)
	b := snapshot.NewBuilder(1)
	b.SetKinds(map[snapshot.KindID]string{kTarget: "Target", kE: "E"})
	id := uint64(1)
	for i := 0; i < 20; i++ {
		source, target := id, id+1
		if err := b.AddNode(source, nil, []byte(fmt.Sprintf(`{"name":"s%d"}`, i))); err != nil {
			t.Fatal(err)
		}
		if err := b.AddNode(target, []snapshot.KindID{kTarget}, []byte(fmt.Sprintf(`{"name":"t%d"}`, i))); err != nil {
			t.Fatal(err)
		}
		b.AddEdge(1000+id, source, target, kE)
		id += 2
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}

	logs := &strings.Builder{}
	e := New(pg.NewDriver(size.Gibibyte, nil), nil, Config{
		Enabled: true,
		Dialect: graphtest.TestDialect(),
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	e.snap.Store(snapshot.NewView(snap))

	strategyAttr := regexp.MustCompile(`strategy=(\S+)`)
	for _, tc := range []struct {
		text, want string
	}{
		{`MATCH (n:Target) RETURN count(n)`, ""},
		{`MATCH (s)-[:E]->(t:Target) RETURN count(t)`, ""},
		// 20 targets, every node a start: strategy B, its side budget lifted
		// by this small graph's generous work budget.
		{`MATCH p = shortestPath((s)-[:E*1..]->(t:Target)) WHERE s<>t RETURN count(t)`, "small_side"},
	} {
		t.Run(tc.text, func(t *testing.T) {
			mark := len(logs.String())
			result, served := e.TryCypher(context.Background(), nil, tc.text, nil)
			if !served {
				t.Fatalf("declined:\n%s", logs.String()[mark:])
			}
			var count int64
			for result.Next() {
				if err := result.Scan(&count); err != nil {
					t.Fatal(err)
				}
			}
			result.Close()
			if count != 20 {
				t.Fatalf("count %d, want 20", count)
			}
			var lines []string
			for _, line := range strings.Split(logs.String()[mark:], "\n") {
				if strings.Contains(line, cypherServedLogMessage) {
					lines = append(lines, line)
				}
			}
			if len(lines) != 1 {
				t.Fatalf("%d served lines, want 1:\n%s", len(lines), logs.String()[mark:])
			}
			got := ""
			if m := strategyAttr.FindStringSubmatch(lines[0]); m != nil {
				got = m[1]
			}
			if got != tc.want {
				t.Fatalf("served line %q names strategy %q, want %q", lines[0], got, tc.want)
			}
			for _, attr := range []string{"op=cypher", "rows=1", "duration="} {
				if !strings.Contains(lines[0], attr) {
					t.Fatalf("served line %q lacks %s", lines[0], attr)
				}
			}
		})
	}
}
