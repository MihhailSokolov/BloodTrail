// SPDX-License-Identifier: Apache-2.0

package bloodtrail

import (
	"context"
	"errors"
	"testing"

	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
)

// defaultGraphBackend is a pgBackend whose SetDefaultGraph behaves the way
// dawgs' does: it looks the named graph up (an unknown name is an error) and
// records it as the default, but only the first time -- unless mutable, which
// stands in for a dawgs that honoured a retarget. Every other pgBackend method
// is unused and panics through the nil embedded interface.
type defaultGraphBackend struct {
	pgBackend
	graphs  map[string]model.Graph
	current model.Graph
	has     bool
	mutable bool
}

func (b *defaultGraphBackend) SetDefaultGraph(_ context.Context, schema graph.Graph) error {
	g, ok := b.graphs[schema.Name]
	if !ok {
		return errors.New("no rows in result set")
	}
	if !b.has || b.mutable {
		b.current, b.has = g, true
	}
	return nil
}

func (b *defaultGraphBackend) DefaultGraph() (model.Graph, bool) { return b.current, b.has }

func newDefaultGraphBackend(mutable bool) *defaultGraphBackend {
	return &defaultGraphBackend{
		graphs:  map[string]model.Graph{"a": {ID: 1, Name: "a"}, "b": {ID: 2, Name: "b"}},
		mutable: mutable,
	}
}

// TestSetDefaultGraphThatCannotRetargetIsNotApplied: a SetDefaultGraph that
// sets the first default graph, or leaves the one there was in place, wrote
// nothing and changed nothing the replica mirrors. It must settle without an
// Apply: an Apply carries a fallback, which at startup poisons the boot write
// buffer and costs the snapshot file (BloodHound makes exactly this call at
// every start with its migrations disabled).
func TestSetDefaultGraphThatCannotRetargetIsNotApplied(t *testing.T) {
	cases := []struct {
		name  string
		calls []string
	}{
		{"the first default graph", []string{"a"}},
		{"the same default graph again", []string{"a", "a"}},
		{"another graph, which dawgs ignores once a default is set", []string{"a", "b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := disabledEngine()
			d := &Driver{engine: eng, pgOverride: newDefaultGraphBackend(false)}
			before := eng.ApplyCount()
			for _, name := range tc.calls {
				if err := d.SetDefaultGraph(context.Background(), graph.Graph{Name: name}); err != nil {
					t.Fatalf("SetDefaultGraph(%q): %v", name, err)
				}
			}
			if after := eng.ApplyCount(); after != before {
				t.Fatalf("Apply ran %d time(s) for a SetDefaultGraph that could not retarget, want none", after-before)
			}
		})
	}
}

// TestSetDefaultGraphThatRetargetsFallsBack: a dawgs that honoured a second
// SetDefaultGraph naming another graph would change which graph "the graph"
// is; that keeps the fallback (an Apply carrying it).
func TestSetDefaultGraphThatRetargetsFallsBack(t *testing.T) {
	eng := disabledEngine()
	d := &Driver{engine: eng, pgOverride: newDefaultGraphBackend(true)}

	if err := d.SetDefaultGraph(context.Background(), graph.Graph{Name: "a"}); err != nil {
		t.Fatalf("SetDefaultGraph(a): %v", err)
	}
	before := eng.ApplyCount()
	if err := d.SetDefaultGraph(context.Background(), graph.Graph{Name: "b"}); err != nil {
		t.Fatalf("SetDefaultGraph(b): %v", err)
	}
	if eng.ApplyCount() != before+1 {
		t.Fatal("a SetDefaultGraph that retargeted the default graph was not applied as a fallback")
	}
}

// TestDefaultGraphKept pins defaultGraphKept's table.
func TestDefaultGraphKept(t *testing.T) {
	a, b := model.Graph{ID: 1, Name: "a"}, model.Graph{ID: 2, Name: "b"}
	cases := []struct {
		name                string
		before              model.Graph
		hadBefore, hasAfter bool
		after               model.Graph
		want                bool
	}{
		{"first set", model.Graph{}, false, true, a, true},
		{"unchanged", a, true, true, a, true},
		{"retargeted", a, true, true, b, false},
		{"none after a successful call", model.Graph{}, false, false, model.Graph{}, false},
	}
	for _, tc := range cases {
		if got := defaultGraphKept(tc.before, tc.hadBefore, tc.after, tc.hasAfter); got != tc.want {
			t.Errorf("%s: defaultGraphKept = %v, want %v", tc.name, got, tc.want)
		}
	}
}
