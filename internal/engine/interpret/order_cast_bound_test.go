// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestCastPropertyForOrderBoundsAtTwoPow53 pins castPropertyForOrder's two
// different 2^53 bounds as deliberate, so a later tidy-up cannot "make them
// consistent" by widening the number branch -- which would turn a safe
// decline into a wrong answer.
//
// jsonb keeps an integer exactly and `->>` hands PostgreSQL its exact text,
// so pg's `(properties ->> 'x')::int8` separates 9007199254740992 from
// 9007199254740993. A stored NUMBER reaches this package only after
// json.Unmarshal has rounded it to a float64, where both texts collapse onto
// 2^53 (asserted below, not assumed), so the integer cast must decline from
// 2^53 up. A stored STRING is never rounded: 2^53 parses exactly and is
// served, and only 2^53+1 loses a digit and declines.
func TestCastPropertyForOrderBoundsAtTwoPow53(t *testing.T) {
	// The premise: the decode this package's stored numbers go through
	// cannot tell 2^53 from 2^53+1.
	var bag map[string]any
	if err := json.Unmarshal([]byte(`{"a":9007199254740992,"b":9007199254740993}`), &bag); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if bag["a"] != bag["b"] {
		t.Fatalf("decoded %v and %v separately; the number branch's bound rests on them collapsing", bag["a"], bag["b"])
	}

	for name, tc := range map[string]struct {
		v       any
		want    any
		wantErr error
	}{
		"stored number below 2^53":         {float64(maxExactInt - 1), float64(maxExactInt - 1), nil},
		"stored number at 2^53 declines":   {float64(maxExactInt), nil, ErrRuntimeCast},
		"stored string below 2^53":         {"9007199254740991", float64(maxExactInt - 1), nil},
		"stored string at 2^53 is served":  {"9007199254740992", float64(maxExactInt), nil},
		"stored string past 2^53 declines": {"9007199254740993", nil, ErrRuntimeCast},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := castPropertyForOrder(tc.v, false)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("castPropertyForOrder(%#v) = (%v, %v), want %v", tc.v, got, err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("castPropertyForOrder(%#v) = (%v, %v), want (%v, nil)", tc.v, got, err, tc.want)
			}
		})
	}
}

// TestOrderCastsAPropertyBesideANull: PostgreSQL casts the property of
// `(p ->> 'v')::int > jsonb_array_length(p -> 'l')::int` whether or not
// size() is NULL, so a value the cast rejects fails the statement on a node
// that has no list as well. A missing property is NULL and casts.
func TestOrderCastsAPropertyBesideANull(t *testing.T) {
	const kiUser snapshot.KindID = 1
	kinds := map[snapshot.KindID]string{kiUser: "User"}
	matching := execNodeSpec{1, []snapshot.KindID{kiUser}, map[string]any{"v": 5, "l": []any{"a"}}}

	for name, props := range map[string]map[string]any{
		"text":        {"v": "abc"},
		"fraction":    {"v": 5.5},
		"past int4":   {"v": 3000000000},
		"a JSON null": {"v": "abc", "l": nil},
	} {
		snap := buildExecSnapshot(t, kinds, []execNodeSpec{matching, {2, []snapshot.KindID{kiUser}, props}}, nil)
		for _, query := range []string{
			`MATCH (n:User) WHERE n.v > size(n.l) RETURN n`,
			`MATCH (n:User) WHERE size(n.l) < n.v RETURN n`,
		} {
			if err := execExpectErr(t, snap, query, generousBudget); !errors.Is(err, ErrRuntimeCast) {
				t.Errorf("%s, %s: got %v, want %v", name, query, err, ErrRuntimeCast)
			}
		}
	}

	snap := buildExecSnapshot(t, kinds, []execNodeSpec{
		matching,
		{2, []snapshot.KindID{kiUser}, map[string]any{"v": 7}},
		{3, []snapshot.KindID{kiUser}, map[string]any{"l": []any{}}},
		{4, []snapshot.KindID{kiUser}, map[string]any{"v": nil}},
	}, nil)
	got, served := servedIDs(t, snap, `MATCH (n:User) WHERE n.v > size(n.l) RETURN n`)
	if !served || !reflect.DeepEqual(got, []uint64{1}) {
		t.Errorf("castable values beside a null: served %v, %v; want [1], true", got, served)
	}
}

// TestSignOfZeroFollowsPostgres: only float8 has a negative zero. The text
// '-0' cast to float8 is one, and a minus sign over an integer or a numeric
// zero -- every number literal is one or the other -- is plain zero.
func TestSignOfZeroFollowsPostgres(t *testing.T) {
	const kiZero snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{kiZero: "Zero"}, []execNodeSpec{
		{1, []snapshot.KindID{kiZero}, map[string]any{"text": "-0", "zero": 0, "one": 1}},
	}, nil)
	for _, tc := range []struct {
		expr     string
		negative bool
	}{
		{`n.text * 1.0`, true},
		{`n.text * 1.0 + 0.0`, false},
		{`n.zero * 1.0`, false},
		{`n.zero * -1.5`, true},
		{`n.one * -0.0`, false},
		{`n.one * -(0.0)`, false},
		{`n.one * 1.0 * -(n.zero * 1.0)`, true},
	} {
		q := planQuery(t, snap, `MATCH (n:Zero) RETURN `+tc.expr+` AS x`)
		rs, err := Execute(&Env{Dialect: dialect.Legacy, Snap: snap}, q, generousBudget)
		if err != nil || len(rs.Rows) != 1 {
			t.Errorf("%s: %v rows, error %v; want one row", tc.expr, rs, err)
			continue
		}
		f, isNum := rs.Rows[0][0].Scalar.(float64)
		if !isNum || f != 0 || math.Signbit(f) != tc.negative {
			t.Errorf("%s = %v; want a zero with negative = %v", tc.expr, rs.Rows[0][0].Scalar, tc.negative)
		}
	}
}
