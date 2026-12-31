// SPDX-License-Identifier: Apache-2.0

package engine

import "testing"

// TestFindObjectID: whatever else a node's properties hold, the search finds
// the objectid the node has.
func TestFindObjectID(t *testing.T) {
	for _, tc := range []struct{ name, props string }{
		{"first", `{"objectid": "S-1-5-21-1", "samaccountname": "a"}`},
		{"last", `{"name": "a", "objectid": "S-1-5-21-1"}`},
		{"empty", `{"objectid": ""}`},
		{"escaped", `{"objectid": "a\"b\\c\u0001"}`},
		{"other scripts", `{"objectid": "ü世"}`},
		{"compact", `{"name":"a","objectid":"S-1-5-21-1"}`},
		{"also in a nested object before it", `{"a": {"objectid": "x"}, "objectid": "y"}`},
		{"also in a nested object after it", `{"objectid": "y", "zzzzzzzzz": [{"objectid": "x"}]}`},
		{"quoted inside another value", `{"name": "\"objectid\": \"x\"", "objectid": "y"}`},
		{"a longer key", `{"objectid": "y", "the objectid": "x"}`},
		{"another type", `{"objectid": 5}`},
		{"none", `{"name": "a"}`},
		{"no properties", ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, wantOK := objectIDFromProps([]byte(tc.props))
			if got, ok := findObjectID([]byte(tc.props)); got != want || ok != wantOK {
				t.Errorf("got %q, %v, want %q, %v", got, ok, want, wantOK)
			}
		})
	}
}
