// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
)

// maxPropertyErrorText is as much text as one property error may take in a
// log line: a value can be megabytes long.
const maxPropertyErrorText = 300

// propertyErrorOf runs load, which must fail with a PropertyError, and
// returns its text, checking that it is bounded.
func propertyErrorOf(t *testing.T, load func() error) string {
	t.Helper()
	err := load()
	var propErr *PropertyError
	if !errors.As(err, &propErr) {
		t.Fatalf("got error %v, want a *PropertyError", err)
	}
	if len(err.Error()) > maxPropertyErrorText {
		t.Errorf("the error is %d bytes long, want at most %d: %.400s", len(err.Error()), maxPropertyErrorText, err.Error())
	}
	return err.Error()
}

// TestUnholdablePropertiesArePropertyErrors: a jsonb number is a numeric and
// can be far outside a float64, and a jsonb column can hold something other
// than an object. A snapshot can hold neither, and says so with an error type
// of its own and a short rendering of what it met, on the load path and on the
// write path alike.
func TestUnholdablePropertiesArePropertyErrors(t *testing.T) {
	big := "1" + strings.Repeat("0", 400) // PostgreSQL's own spelling of 1e400
	longName := strings.Repeat("é", 100_000)
	for _, tc := range []struct {
		name, props string
		want        []string
	}{
		{"a number past float64", `{"objectid":"a","v":` + big + `}`, []string{`"v"`, "10000", "401 bytes"}},
		{"a negative one", `{"v":-` + big + `}`, []string{`"v"`, "-10000", "402 bytes"}},
		{"a megabyte of digits", `{"v":` + strings.Repeat("9", 1<<20) + `.5}`, []string{`"v"`, "99999", "1048578 bytes"}},
		{"under a very long name", `{"` + longName + `":` + big + `}`, []string{"éé", "401 bytes"}},
		{"a list instead of an object", `["` + strings.Repeat("secret", 1000) + `"]`, []string{"array"}},
		{"a string instead of an object", `"` + strings.Repeat("secret", 1000) + `"`, []string{"string"}},
		{"a number instead of an object", big, []string{"number"}},
		{"a boolean instead of an object", ` true`, []string{"boolean"}},
		{"no JSON at all", `{"a":` + strings.Repeat("x", 1000), []string{"property bag"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for path, load := range map[string]func() error{
				"ParseProps":   func() error { _, err := ParseProps([]byte(tc.props)); return err },
				"AddNode":      func() error { return NewBuilder(1).AddNode(7, nil, []byte(tc.props)) },
				"AddNodeState": func() error { return (&SegmentBuilder{}).AddNodeState(7, nil, []byte(tc.props)) },
			} {
				text := propertyErrorOf(t, load)
				for _, want := range tc.want {
					if !strings.Contains(text, want) {
						t.Errorf("%s: %q does not mention %q", path, text, want)
					}
				}
				if strings.Contains(text, "secret") {
					t.Errorf("%s: %q quotes a value that is not a number", path, text)
				}
			}
		})
	}
}

// TestHoldablePropertiesStayAccepted: the largest numbers a float64 holds, one
// too small for it (which rounds to 0 and is marked as such), and a JSON null
// in place of the object are no errors.
func TestHoldablePropertiesStayAccepted(t *testing.T) {
	for _, props := range []string{
		``, `{}`, `null`,
		fmt.Sprintf(`{"v":%.0f}`, math.MaxFloat64),
		fmt.Sprintf(`{"v":-%.0f}`, math.MaxFloat64),
		`{"v":0.` + strings.Repeat("0", 400) + `1}`,
	} {
		parsed, err := ParseProps([]byte(props))
		if err != nil {
			t.Errorf("ParseProps(%.40s): %v", props, err)
			continue
		}
		for _, p := range parsed.parsed {
			if math.IsInf(p.num, 0) || math.IsNaN(p.num) {
				t.Errorf("ParseProps(%.40s) stored %v", props, p.num)
			}
		}
	}
}

// TestDecodePanicTextIsBounded: a list or object is kept as JSON text and
// decoded when it is read, so a number past float64 inside one is met only
// then. Reading it panics, which its callers turn into a decline; the panic's
// text ends up in a log line and must not carry the whole value.
func TestDecodePanicTextIsBounded(t *testing.T) {
	big := "1" + strings.Repeat("0", 1<<16)
	for _, props := range []string{`{"v":[` + big + `]}`, `{"v":{"a":` + big + `}}`} {
		b := NewBuilder(1)
		if err := b.AddNode(7, nil, []byte(props)); err != nil {
			t.Fatalf("AddNode: %v", err)
		}
		s, err := b.Build()
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		sb := &SegmentBuilder{}
		if err := sb.AddNodeState(7, nil, []byte(props)); err != nil {
			t.Fatalf("AddNodeState: %v", err)
		}
		overlay := NewView(s).WithSegment(sb.Build())
		for name, v := range map[string]*View{"base": NewView(s), "delta": overlay} {
			func() {
				defer func() {
					r := recover()
					if r == nil {
						t.Errorf("%s: reading a value no float64 holds returned one", name)
						return
					}
					if text := fmt.Sprint(r); len(text) > maxPropertyErrorText {
						t.Errorf("%s: the panic's text is %d bytes long, want at most %d", name, len(text), maxPropertyErrorText)
					}
				}()
				v.PropNodeMap(0)
			}()
		}
	}
}

// TestAnObjectIDThatIsNotTextDoesNotStopALoad: only text can be looked up by
// objectid, so the index over it must not decode a list or an object, whose
// numbers no float64 may hold.
func TestAnObjectIDThatIsNotTextDoesNotStopALoad(t *testing.T) {
	b := NewBuilder(1)
	for id, props := range []string{
		`{"objectid": "S-1"}`,
		`{"objectid": ["S-1", 1e400]}`,
		`{"objectid": {"a": 1e400}}`,
		`{"objectid": 7}`,
	} {
		if err := b.AddNode(uint64(id+1), nil, []byte(props)); err != nil {
			t.Fatalf("AddNode(%s): %v", props, err)
		}
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if n, ok := snap.Props.NodeByObjectID("S-1"); !ok || snap.GraphIDs[n] != 1 {
		t.Errorf("NodeByObjectID(S-1) = %d, %v; want the node with id 1", n, ok)
	}
}
