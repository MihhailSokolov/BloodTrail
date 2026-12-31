// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
)

// endingContext is a context whose Err turns into a cancellation after left
// calls: one that ends while a query runs, without a clock.
type endingContext struct {
	context.Context
	left int
}

func (c *endingContext) Err() error {
	if c.left <= 0 {
		return context.Canceled
	}
	c.left--
	return nil
}

// residualConditions holds one query for every place that filters rows by a
// WHERE condition over more than one symbol. The %s takes further terms of
// it, which read the symbols a and b.
var residualConditions = map[string]string{
	"one MATCH":          `MATCH (a:User)-[:MemberOf]->(b:Group) WHERE a.v = b.v%s RETURN count(a)`,
	"after a WITH":       `MATCH (z:Computer {v: 1}) WITH z MATCH (a:User)-[:MemberOf]->(b:Group) WHERE a.v = b.v%s RETURN a`,
	"in an OPTIONAL":     `MATCH (a:User) OPTIONAL MATCH (a)-[:MemberOf]->(b:Group) WHERE a.v = b.v%s RETURN count(b)`,
	"under a LIMIT":      `MATCH (a:User)-[:MemberOf]->(b:Group) WHERE a.v = b.v%s RETURN a LIMIT 100000`,
	"LIMIT after a WITH": `MATCH (z:Computer {v: 1}) WITH z MATCH (a:User)-[:MemberOf]->(b:Group) WHERE a.v = b.v%s RETURN a LIMIT 100000`,
	"DISTINCT":           `MATCH (a:User)-[:MemberOf]->(b:Group) WHERE a.v = b.v%s RETURN DISTINCT a`,
}

// TestResidualConditionCostsWork: filtering rows by a condition costs work for
// every row and every part of the condition, wherever the rows are filtered.
func TestResidualConditionCostsWork(t *testing.T) {
	snap := rowSizeSnapshot(t)
	const terms = 200
	for name, query := range residualConditions {
		for _, d := range []dialect.Dialect{dialect.Legacy, dialect.V1} {
			work := func(extra string) int64 {
				rs, meter, err := execDialect(t, snap, d, nil, strings.Replace(query, "%s", extra, 1), Budgets{})
				if err != nil {
					t.Fatalf("%s, %v: %v", name, d, err)
				}
				if len(rs.Rows) == 0 {
					t.Fatalf("%s, %v: no rows", name, d)
				}
				return meter.work
			}
			short := work("")
			long := work(strings.Repeat(" AND a.v = b.v", terms))
			// A term is a comparison of two property lookups: half a unit is
			// well under what it costs to evaluate.
			if long-short < rowSizeUsers*terms/2 {
				t.Errorf("%s, %v: %d units with one term, %d with %d more, over %d rows", name, d, short, long, terms, rowSizeUsers)
			}
		}
	}
}

// TestResidualConditionStopsWhenCancelled: a request cancelled while its rows
// are being filtered stops within the next 1,024 units of work, as anywhere
// else in the query.
func TestResidualConditionStopsWhenCancelled(t *testing.T) {
	snap := rowSizeSnapshot(t)
	long := strings.Repeat(" AND a.v = b.v", 200)
	for name, query := range residualConditions {
		text := strings.Replace(query, "%s", long, 1)
		counting := &endingContext{Context: context.Background(), left: 1 << 30}
		_, meter, err := execDialect(t, snap, dialect.V1, counting, text, Budgets{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		checks := 1<<30 - counting.left
		// One check every 1,024 units; a row's own charge can overshoot that.
		if want := int(meter.work / 2048); checks < want {
			t.Errorf("%s: the context was read %d times over %d units of work, want at least %d", name, checks, meter.work, want)
		}
		ending := &endingContext{Context: context.Background(), left: checks / 2}
		_, stopped, err := execDialect(t, snap, dialect.V1, ending, text, Budgets{})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s: err = %v for a request cancelled half-way, want context.Canceled", name, err)
		}
		if stopped.work > meter.work*3/4 {
			t.Errorf("%s: a request cancelled half-way did %d of %d units of work", name, stopped.work, meter.work)
		}
	}
}
