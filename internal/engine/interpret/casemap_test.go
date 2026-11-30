// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"strings"
	"testing"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestCaseMappingServed pins which of Go's case mappings each verdict
// vouches for. ASCII maps alike under every ctype but a Turkic one;
// CaseMappingUnicode adds every character Unicode 14.0 assigned, as long as
// Go's result is one too: U+019B and U+0264 gained an uppercase in Unicode
// 16.0 and U+A7D3 in 17.0, which older C libraries do not map.
func TestCaseMappingServed(t *testing.T) {
	for _, tc := range []struct {
		in             string
		upper          bool
		ascii, unicode bool
	}{
		{"Admin@Corp.Local", false, true, true},
		{"admin", true, true, true},
		{"", false, true, true},
		{"JOSÉ", false, false, true},
		{"ǅ", true, false, true},
		{"İ", false, false, true},
		{"ⰯⱟꟀꟁ", false, false, true}, // Unicode 14.0 pairs
		{"ƛ", true, false, false},    // upper is U+A7DC, Unicode 16.0
		{"ƛ", false, false, true},    // lower is itself
		{"ɤ", true, false, false},    // upper is U+A7CB, Unicode 16.0
		{"ꟓ", true, false, false},    // upper is U+A7D2, Unicode 17.0
		{"Ƛ", false, false, false},   // assigned in 16.0
		{"\U0001e030", false, false, false},
		{"\U0010ffff", false, false, true}, // private use, identity everywhere
	} {
		out := strings.ToLower(tc.in)
		if tc.upper {
			out = strings.ToUpper(tc.in)
		}
		for _, v := range []struct {
			m    CaseMapping
			want bool
		}{{CaseMappingNone, false}, {CaseMappingASCII, tc.ascii}, {CaseMappingUnicode, tc.unicode}} {
			if got := caseMappingServed(v.m, tc.in, out); got != v.want {
				t.Errorf("caseMappingServed(%s, %q -> %q) = %v, want %v", v.m, tc.in, out, got, v.want)
			}
		}
	}
}

// TestCaseMappingFollowsTheVerdict pins the evaluator's side: a toLower()
// or toUpper() the verdict does not vouch for declines with ErrCaseMapping,
// which is a collation refusal; under CaseMappingNone a query that maps case
// anywhere -- a `(?i)` regular expression included, whose plan-time anchor
// matched stored values by Go's folding -- declines before it runs, even
// over no rows.
func TestCaseMappingFollowsTheVerdict(t *testing.T) {
	const kU snapshot.KindID = 1
	snap := buildExecSnapshot(t, map[snapshot.KindID]string{kU: "U"}, []execNodeSpec{
		{1, []snapshot.KindID{kU}, map[string]any{"s": "IIS", "t": "JOSÉ"}},
		{2, []snapshot.KindID{kU}, map[string]any{"s": "wise", "t": "ƛ"}},
	}, nil)
	served := func(m CaseMapping, query string) (int, error) {
		t.Helper()
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("parse %s: %v", query, err)
		}
		q, ok := Plan(rq, snap, dialect.Legacy)
		if !ok {
			t.Fatalf("Plan declined %s", query)
		}
		rs, err := Execute(&Env{Dialect: dialect.Legacy, Snap: snap, CaseMapping: m}, q, generousBudget)
		if err != nil {
			return 0, err
		}
		return len(rs.Rows), nil
	}
	for _, tc := range []struct {
		query                string
		none, ascii, unicode bool // served under each verdict
	}{
		{`MATCH (n:U) WHERE toLower(n.s) = 'iis' RETURN n.s`, false, true, true},
		{`MATCH (n:U) WHERE toUpper(n.s) CONTAINS 'WISE' RETURN n.s`, false, true, true},
		{`MATCH (n:U) WHERE n.s =~ '(?i)iis' RETURN n.s`, false, true, true},
		{`MATCH (n:U) WHERE n.s = 'zz' AND toLower(n.s) = 'zz' RETURN n.s`, false, true, true},
		{`MATCH (n:U) WHERE n.s = 'zz' AND n.s =~ '(?i)zz' RETURN n.s`, false, true, true},
		{`MATCH (n:U) WHERE n.s = 'IIS' RETURN toLower(n.t) AS t`, false, false, true},
		{`MATCH (n:U) WHERE n.s = 'wise' RETURN toLower(n.t) AS t`, false, false, true},
		{`MATCH (n:U) WHERE n.s = 'wise' RETURN toUpper(n.t) AS t`, false, false, false},
		{`MATCH (n:U) WHERE n.s =~ 'II.*' RETURN n.s`, true, true, true},
	} {
		for _, v := range []struct {
			m    CaseMapping
			want bool
		}{{CaseMappingNone, tc.none}, {CaseMappingASCII, tc.ascii}, {CaseMappingUnicode, tc.unicode}} {
			_, err := served(v.m, tc.query)
			switch {
			case v.want && err != nil:
				t.Errorf("%s: %s: %v, want served", v.m, tc.query, err)
			case !v.want && !errors.Is(err, ErrCaseMapping):
				t.Errorf("%s: %s: err %v, want ErrCaseMapping", v.m, tc.query, err)
			case !v.want && !errors.Is(err, ErrCollation):
				t.Errorf("%s: %s: ErrCaseMapping does not wrap ErrCollation", v.m, tc.query)
			}
		}
	}
}
