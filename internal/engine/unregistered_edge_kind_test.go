// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// TestGateTranslatesPlannedUnregisteredEdgeKinds: the gate lets dawgs see a
// kind as missing only when the plan reported that name as an unregistered
// edge kind. What dawgs makes of it is its own: v1.0 translates the query,
// v0.x rejects it. Every other unknown name fails the translation under both.
func TestGateTranslatesPlannedUnregisteredEdgeKinds(t *testing.T) {
	view := snapshot.NewView(gateTestSnapshot(t))
	d := graphtest.TestDialect()

	for _, tc := range []struct {
		name         string
		text         string
		unregistered []string
		want         bool
	}{
		{"one of two kinds", `MATCH (n:User)-[:MemberOf|Missing]->(m) RETURN n`, []string{"Missing"}, d == dialect.V1},
		{"the only kind", `MATCH (n:User)-[:Missing]->(m) RETURN n`, []string{"Missing"}, d == dialect.V1},
		{"not reported by the plan", `MATCH (n:User)-[:MemberOf|Missing]->(m) RETURN n`, nil, false},
		{"another name reported", `MATCH (n:User)-[:MemberOf|Missing]->(m) RETURN n`, []string{"Other"}, false},
		{"only one of two reported", `MATCH (n:User)-[:Other|Missing]->(m) RETURN n`, []string{"Other"}, false},
		{"unknown label beside it", `MATCH (n:Unknown)-[:Missing]->(m) RETURN n`, []string{"Missing"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rq, err := frontend.ParseCypher(frontend.NewContext(), tc.text)
			if err != nil {
				t.Fatalf("ParseCypher(%q): %v", tc.text, err)
			}
			verdict, _ := translateForVerdict(context.Background(), rq, view, d, textTranslationOptions(d),
				gateQuestion{columns: 1, unregisteredEdgeKinds: tc.unregistered})
			if verdict.translated != tc.want {
				t.Errorf("translated = %v, want %v\nquery: %s", verdict.translated, tc.want, tc.text)
			}
		})
	}
}

// TestTryCypherDeclinesUnconfirmedEdgeKind: the View not naming a kind does
// not show that PostgreSQL does not either, so an engine that cannot ask it
// declines.
func TestTryCypherDeclinesUnconfirmedEdgeKind(t *testing.T) {
	logs := &bytes.Buffer{}
	e := New(nil, nil, Config{
		Enabled: true,
		Dialect: graphtest.TestDialect(),
		Log:     slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	e.snap.Store(snapshot.NewView(gateTestSnapshot(t)))
	e.state.Store(stateServing)

	want := reasonUnknownKind
	if graphtest.TestDialect() == dialect.Legacy {
		// dawgs v0.x fails the query, so it is never planned.
		want = reasonUnsupported
	}
	if _, served := e.TryCypher(context.Background(), nil, `MATCH (n:User)-[:MemberOf|Missing]->(m) RETURN n`, nil); served {
		t.Fatal("TryCypher served a query whose unknown edge kind nothing confirmed")
	}
	matches := declineReasonAttr.FindAllStringSubmatch(logs.String(), -1)
	if len(matches) != 1 || matches[0][1] != want {
		t.Fatalf("decline reasons = %v, want exactly one %q", matches, want)
	}
}
