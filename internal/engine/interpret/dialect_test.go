// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// dialectTestSnapshot is one User node, enough for `MATCH (n:User) RETURN n` to plan and return a
// row under a known dialect.
func dialectTestSnapshot(t *testing.T) *snapshot.View {
	t.Helper()
	return buildExecSnapshot(t,
		map[snapshot.KindID]string{1: "User"},
		[]execNodeSpec{{id: 1, kinds: []snapshot.KindID{1}, props: map[string]any{"name": "alice"}}},
		nil)
}

const dialectTestQuery = `MATCH (n:User) RETURN n`

// TestPlanRefusesUnknownDialect: the zero Dialect is Unknown, an unvetted dawgs version, and the
// planner must not produce a plan for it, however ordinary the query.
func TestPlanRefusesUnknownDialect(t *testing.T) {
	snap := dialectTestSnapshot(t)
	rq, err := frontend.ParseCypher(frontend.NewContext(), dialectTestQuery)
	if err != nil {
		t.Fatalf("ParseCypher: %v", err)
	}

	if _, ok := Plan(rq, snap, dialect.Legacy); !ok {
		t.Fatalf("Plan under Legacy: not served; the query no longer shows the refusal below is about the dialect")
	}
	if q, ok := Plan(rq, snap, dialect.Unknown); ok || q != nil {
		t.Fatalf("Plan under Unknown = (%v, %v), want (nil, false)", q, ok)
	}
}

// TestExecuteRefusesUnknownDialect: an Env whose Dialect was never set must not run a query, even
// one planned under a known dialect.
func TestExecuteRefusesUnknownDialect(t *testing.T) {
	snap := dialectTestSnapshot(t)
	q := planQuery(t, snap, dialectTestQuery)

	rs, err := Execute(&Env{Dialect: dialect.Legacy, Snap: snap}, q, generousBudget)
	if err != nil || len(rs.Rows) != 1 {
		t.Fatalf("Execute under Legacy = (%v, %v), want one row; the refusal below would prove nothing", rs, err)
	}

	rs, err = Execute(&Env{Dialect: dialect.Unknown, Snap: snap}, q, generousBudget)
	if !errors.Is(err, ErrUnknownDialect) || rs != nil {
		t.Fatalf("Execute under Unknown = (%v, %v), want (nil, ErrUnknownDialect)", rs, err)
	}
}
