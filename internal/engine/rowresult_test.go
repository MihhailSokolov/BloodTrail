// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"reflect"
	"testing"

	"github.com/specterops/dawgs/graph"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/recognize"
)

// TestRowResultMapperMapsPostgreSQLValueTypes pins that rowResult's Mapper
// -- dawgs' default value mapper -- maps the raw value types rowResult.Values
// produces, which are PostgreSQL's (int64 ids, a []any of kind names, a
// kind-name string), into every target dawgs' consumers scan into
// (*graph.ID, *graph.Kinds, *graph.Kind) and into the plain integers
// PostgreSQL's ids also map to.
func TestRowResultMapperMapsPostgreSQLValueTypes(t *testing.T) {
	mapper := (&rowResult{}).Mapper()

	var id graph.ID
	if ok := mapper.Map(int64(42), &id); !ok || id != 42 {
		t.Fatalf("Map(int64(42), *graph.ID) = (%v, %d), want (true, 42)", ok, id)
	}
	var i64 int64
	if ok := mapper.Map(int64(42), &i64); !ok || i64 != 42 {
		t.Fatalf("Map(int64(42), *int64) = (%v, %d), want (true, 42)", ok, i64)
	}

	var kinds graph.Kinds
	if ok := mapper.Map([]any{"User", "Computer"}, &kinds); !ok || !reflect.DeepEqual(kinds.Strings(), []string{"User", "Computer"}) {
		t.Fatalf("Map([User Computer], *graph.Kinds) = (%v, %v), want (true, [User Computer])", ok, kinds)
	}
	kinds = nil
	if ok := mapper.Map([]any{}, &kinds); !ok || kinds == nil || len(kinds) != 0 {
		t.Fatalf("Map([], *graph.Kinds) = (%v, %#v), want (true, empty)", ok, kinds)
	}

	var kind graph.Kind
	if ok := mapper.Map("AdminTo", &kind); !ok || kind == nil || kind.String() != "AdminTo" {
		t.Fatalf("Map(AdminTo, *graph.Kind) = (%v, %v), want (true, AdminTo)", ok, kind)
	}
}

// TestRowResultKeysArePostgreSQLs pins every projection's column names to
// PostgreSQL's on both dialects, and their lifecycle to PostgreSQL's result:
// none until a row has been read, then kept past the last row.
func TestRowResultKeysArePostgreSQLs(t *testing.T) {
	for _, tc := range []struct {
		proj recognize.RowProjection
		d    dialect.Dialect
		want []string
	}{
		{recognize.ProjectionStartEnd, dialect.Legacy, []string{"id", "id"}},
		{recognize.ProjectionStepOutbound, dialect.Legacy, []string{"id", "array", "id", "kind_name"}},
		{recognize.ProjectionStepInbound, dialect.Legacy, []string{"id", "array", "id", "kind_name"}},
		{recognize.ProjectionStartEnd, dialect.V1, []string{"id(s)", "id(e)"}},
		{recognize.ProjectionStepOutbound, dialect.V1, []string{"id(e)", "labels(e)", "id(r)", "type(r)"}},
		{recognize.ProjectionStepInbound, dialect.V1, []string{"id(s)", "labels(s)", "id(r)", "type(r)"}},
	} {
		if got := rowKeys(tc.proj, tc.d); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("rowKeys(%d, %s) = %q, want %q", tc.proj, tc.d, got, tc.want)
		}
	}

	empty := newRowResult(nil, nil, &sliceRelIter{}, recognize.ProjectionStartEnd, nil, dialect.Legacy)
	if empty.Keys() != nil {
		t.Fatalf("Keys() before Next = %q, want nil", empty.Keys())
	}
	if empty.Next() || empty.Keys() != nil {
		t.Fatalf("an empty result's Keys() = %q after Next, want nil", empty.Keys())
	}
}
