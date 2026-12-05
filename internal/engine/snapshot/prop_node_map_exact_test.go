// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

// recordingNumber stands for a caller's number typing in PropNodeMapExact,
// so a test sees which float64 each scalar number reached it as.
func recordingNumber(f float64) any {
	return fmt.Sprintf("number:%v", f)
}

// recordingJSONDecoder returns a decodeJSON for PropNodeMapExact that hands
// back each list or object's JSON text as a string, so a test sees exactly
// the bytes the view passed it.
func recordingJSONDecoder(raw []byte) (any, error) {
	return "json:" + string(raw), nil
}

// TestPropNodeMapExact checks the accessor a caller with its own JSON
// decoder reads a node's bag through: lists and objects reach the decoder as
// the stored JSON text, verbatim; a scalar number reaches the caller's
// number typing as its float64; other values are PropNodeMap's; a number
// whose spelling is not canonical refuses the bag, base and delta alike.
func TestPropNodeMapExact(t *testing.T) {
	b := NewBuilder(1)
	b.SetKinds(map[KindID]string{1: "N"})
	mustAddNodeJSON(t, b, 1, []KindID{1}, `{"i":5,"f":1.5,"s":"[1]","t":true,"n":null,"l":[1, 5.0, 9007199254740993],"m":{"a": 2.50}}`)
	mustAddNodeJSON(t, b, 2, []KindID{1}, `{"x":5.0}`)
	mustAddNodeJSON(t, b, 3, []KindID{1}, `{"x":9007199254740993}`)
	base, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	wantFirst := map[string]any{
		"i": "number:5", "f": "number:1.5", "s": "[1]", "t": true, "n": nil,
		"l": "json:[1, 5.0, 9007199254740993]",
		"m": `json:{"a": 2.50}`,
	}

	var seg SegmentBuilder
	mustAddNodeState(t, &seg, 4, []KindID{1}, `{"i":5,"f":1.5,"s":"[1]","t":true,"n":null,"l":[1, 5.0, 9007199254740993],"m":{"a": 2.50}}`)
	mustAddNodeState(t, &seg, 5, []KindID{1}, `{"x":9223372036854775807}`)
	mustAddNodeState(t, &seg, 6, []KindID{1}, `{"name":"plain"}`)
	seg.TombstoneNode(2)
	view := NewView(base).WithSegment(seg.Build())

	for _, tc := range []struct {
		name   string
		view   *View
		dbID   uint64
		want   map[string]any
		wantOK bool
	}{
		{"base node", NewView(base), 1, wantFirst, true},
		{"base node, 5.0", NewView(base), 2, nil, false},
		{"base node, beyond 2^53", NewView(base), 3, nil, false},
		{"base node under an overlay", view, 1, wantFirst, true},
		{"base node, beyond 2^53, under an overlay", view, 3, nil, false},
		{"tombstoned base node, 5.0", view, 2, map[string]any{}, true},
		{"delta node", view, 4, wantFirst, true},
		{"delta node, int64 max", view, 5, nil, false},
		{"delta node, no numbers", view, 6, map[string]any{"name": "plain"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, ok := tc.view.Dense(tc.dbID)
			if !ok {
				t.Fatalf("node %d not in the view", tc.dbID)
			}
			got, ok := tc.view.PropNodeMapExact(n, recordingJSONDecoder, recordingNumber)
			if ok != tc.wantOK {
				t.Fatalf("PropNodeMapExact ok = %v, want %v (bag %#v)", ok, tc.wantOK, got)
			}
			if ok && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("PropNodeMapExact = %#v, want %#v", got, tc.want)
			}
		})
	}

	// A decoder error refuses the bag too.
	n, _ := NewView(base).Dense(1)
	if got, ok := NewView(base).PropNodeMapExact(n, func([]byte) (any, error) { return nil, errors.New("no") }, recordingNumber); ok {
		t.Fatalf("PropNodeMapExact with a failing decoder = (%#v, true), want refused", got)
	}
}
