// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"errors"
	"strings"
	"testing"
	"unicode"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestCaseMappingServed pins which of Go's case mappings each verdict
// vouches for. ASCII maps alike under every ctype but a Turkic one;
// CaseMappingUnicode adds every character Unicode 14.0 assigned, except the
// four whose mapping changed after it: U+019B and U+0264 gained an
// uppercase in Unicode 16.0, U+A7D3 and U+A7D5 in 17.0. Those are refused
// as arguments in either direction, so the answer does not depend on which
// of those versions the Go release building the engine has (Go 1.26 has
// Unicode 15.0 and leaves them unmapped; Go 1.27 has 17.0).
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
		{"ƛ", true, false, false},    // upper is U+A7DC since Unicode 16.0
		{"ƛ", false, false, false},   // lower is itself, but the character changed
		{"ɤ", true, false, false},    // upper is U+A7CB since Unicode 16.0
		{"ɤ", false, false, false},
		{"ꟓ", true, false, false}, // upper is U+A7D2 since Unicode 17.0
		{"ꟕ", true, false, false}, // upper is U+A7D4 since Unicode 17.0
		{"aƛ", false, false, false},
		{"Ƛ", false, false, false}, // assigned in 16.0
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
		{`MATCH (n:U) WHERE n.s = 'wise' RETURN toLower(n.t) AS t`, false, false, false},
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

// TestCaseMappingRepertoireIsToolchainIndependent pins that the Unicode
// verdict serves a mapping only where every Go release this module can be
// built with agrees: none of the refused characters is mapped by one and
// not by another, so whatever Go maps them to, they are refused.
func TestCaseMappingRepertoireIsToolchainIndependent(t *testing.T) {
	if !goCaseTablesVetted {
		t.Fatalf("Go's Unicode tables are %s, older than the 14.0 the verdict assumes", unicode.Version)
	}
	for r := range caseMappingUnstable {
		for _, out := range []string{strings.ToLower(string(r)), strings.ToUpper(string(r))} {
			if caseMappingServed(CaseMappingUnicode, string(r), out) {
				t.Errorf("U+%04X -> %q is served; its mapping depends on the Unicode version", r, out)
			}
		}
	}
	for version, want := range map[string]bool{"13.0.0": false, "14.0.0": true, "15.0.0": true, "17.0.0": true, "": false, "x": false} {
		if got := unicodeVersionAtLeast(version, 14); got != want {
			t.Errorf("unicodeVersionAtLeast(%q, 14) = %v, want %v", version, got, want)
		}
	}
}
