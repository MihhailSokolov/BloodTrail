// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"fmt"
	"strings"
	"testing"

	"github.com/specterops/dawgs/graph"
	"github.com/specterops/dawgs/query"

	bloodtrail "github.com/MihhailSokolov/BloodTrail"
	"github.com/MihhailSokolov/BloodTrail/internal/graphtest"
)

// emptyConjunctionShapes returns every criteria tree of one to maxChildren
// children under a top-level conjunction, each child a condition ("k"), an
// empty conjunction ("()"), a conjunction of one condition ("(k)") or one
// holding an empty conjunction beside or without a condition.
func emptyConjunctionShapes(maxChildren int) [][]string {
	children := []string{"k", "()", "(k)", "(())", "(k())", "(()k)"}
	var shapes [][]string
	level := [][]string{nil}
	for n := 0; n < maxChildren; n++ {
		var next [][]string
		for _, prefix := range level {
			for _, child := range children {
				next = append(next, append(append([]string(nil), prefix...), child))
			}
		}
		shapes = append(shapes, next...)
		level = next
	}
	return shapes
}

func emptyConjunctionCriteria(shape []string, condition func() graph.Criteria) graph.Criteria {
	parts := make([]graph.Criteria, 0, len(shape))
	for _, child := range shape {
		switch child {
		case "k":
			parts = append(parts, condition())
		case "()":
			parts = append(parts, query.And())
		case "(k)":
			parts = append(parts, query.And(condition()))
		case "(())":
			parts = append(parts, query.And(query.And()))
		case "(k())":
			parts = append(parts, query.And(condition(), query.And()))
		case "(()k)":
			parts = append(parts, query.And(query.And(), condition()))
		}
	}
	return query.And(parts...)
}

// TestBuilderEmptyConjunctionsMatchPostgreSQL compares builder counts whose
// criteria hold empty nested conjunctions with the stock driver's. dawgs v0.x
// refuses to translate some of them, so the engine must not answer those.
func TestBuilderEmptyConjunctionsMatchPostgreSQL(t *testing.T) {
	d, bt, buf, ctx := openApplyDriver(t)
	oracle, _ := graphtest.OpenPG(t, graphtest.PGAvailable(t))
	nodeKind, edgeKind := graph.StringKind("EmptyConjunctionNode"), graph.StringKind("EmptyConjunctionEdge")
	if err := oracle.WriteTransaction(ctx, func(tx graph.Transaction) error {
		a, err := tx.CreateNode(graph.NewProperties(), nodeKind)
		if err != nil {
			return err
		}
		b, err := tx.CreateNode(graph.NewProperties(), nodeKind)
		if err != nil {
			return err
		}
		_, err = tx.CreateRelationshipByIDs(a.ID, b.ID, edgeKind, graph.NewProperties())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := bloodtrail.TestingEngine(d).RebuildNow(ctx, "manual_test"); err != nil {
		t.Fatal(err)
	}

	count := func(db graph.Database, rel bool, criteria graph.Criteria) (n int64, err error) {
		_ = db.ReadTransaction(ctx, func(tx graph.Transaction) error {
			if rel {
				n, err = tx.Relationships().Filter(criteria).Count()
			} else {
				n, err = tx.Nodes().Filter(criteria).Count()
			}
			return nil
		})
		return n, err
	}

	for _, rel := range []bool{false, true} {
		condition := func() graph.Criteria { return query.Kind(query.Node(), nodeKind) }
		what := "nodes"
		if rel {
			condition = func() graph.Criteria { return query.Kind(query.Relationship(), edgeKind) }
			what = "relationships"
		}
		served, refused := 0, 0
		for _, shape := range emptyConjunctionShapes(3) {
			before := markerCount(buf, "builder engine served")
			got, gotErr := count(bt, rel, emptyConjunctionCriteria(shape, condition))
			byEngine := markerCount(buf, "builder engine served") > before
			want, wantErr := count(oracle, rel, emptyConjunctionCriteria(shape, condition))
			if byEngine {
				served++
			}
			if wantErr != nil {
				refused++
			}
			if g, w := fmt.Sprint(got, gotErr), fmt.Sprint(want, wantErr); g != w {
				t.Errorf("%s And(%s): got %s (served %v), PostgreSQL %s", what, strings.Join(shape, ","), g, byEngine, w)
			}
			// Two kind conditions on one relationship, and nodes without any
			// condition, are declined for reasons of their own.
			flat := strings.Join(shape, "")
			conditions := strings.Count(flat, "k")
			if strings.Count(flat, "()") < 2 && ((rel && conditions < 2) || (!rel && conditions > 0)) && !byEngine {
				t.Errorf("%s And(%s): not served, want the engine to keep answering up to one empty conjunction", what, strings.Join(shape, ","))
			}
		}
		t.Logf("%s: %d served, %d refused by the stock driver", what, served, refused)
		if served == 0 {
			t.Errorf("%s: the engine served nothing, so nothing was compared", what)
		}
	}
}
