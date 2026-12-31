// SPDX-License-Identifier: Apache-2.0

package interpret

import (
	"testing"
)

// TestPgRegexCompatibleRefusesDialectDifferences pins which patterns the
// gate admits. Each refused one means something else to PostgreSQL than to
// Go (pinned against PostgreSQL by TestTryCypherRegexDialectMatchesOracle):
// a POSIX bracket construct, a bound pg rejects or reads differently, and
// non-ASCII text under (?i).
func TestPgRegexCompatibleRefusesDialectDifferences(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		want    bool
	}{
		{`^[[:alpha:]]+$`, false},
		{`^[a[:digit:]]$`, false},
		{`^[[.a.]]$`, false},
		{`^[[=a=]]$`, false},
		{`^[^[:space:]]$`, false},
		{`[abc`, false},
		{`a{256}`, false},
		{`a{0,256}`, false},
		{`a{1`, false},
		{`a{1,`, false},
		{`a{1,2`, false},
		{`a{2x}`, false},
		{`a{01}`, false},
		{`a{3,2}`, false},
		{`(?i)^JOSÉ$`, false},
		{`^*a`, false},
		{`$*a`, false},
		{`a|^+`, false},
		{`a$?`, false},
		{`^{2}a`, false},
		{`(?i)^*a`, false},
		// PostgreSQL: "regular expression is too complex", from some count on.
		{`(^|$){100}`, false},
		{`a|(b|$|^){40,}`, false},
		{`((^|$){10}){10}`, false},
		{"(?i)\u212a", false},

		{`^a{255}$`, true},
		{`^a{0}$`, true},
		{`^a{1,}$`, true},
		{`^a{2,3}$`, true},
		{`a{`, true},
		{`a{,3}`, true},
		{`a{x}`, true},
		{`{`, true},
		{`[{1]`, true},
		{`[]a]`, true},
		{`[^]a]`, true},
		{`10[.]0`, true},
		{`[:a]`, true},
		{`^JOSÉ$`, true},
		{`(^)*a`, true},
		{`(^|b)a{2}$`, true},
		{`([$^]|a){40}`, true},
		{`[^*]a`, true},
		{`^{,2}a`, true},
		{`^a$`, true},
		{`(?i).*Windows.* (2000|2003|2008|2012|xp|vista|7|8|me|nt).*`, true},
		{`(10.0.19044|10.0.22000|6.1.7601).?.*`, true},
	} {
		if got := PgRegexCompatible(tc.pattern); got != tc.want {
			t.Errorf("PgRegexCompatible(%q) = %v, want %v", tc.pattern, got, tc.want)
		}
	}
}

// TestPgRegexCompatibleRefusesRangeThenDash pins the decline of a bracket
// expression in which a completed range is followed by `-` and another
// member: PostgreSQL's lexer reads that `-` as a range operator where a
// member must start and rejects the pattern ("invalid character range",
// 2201B), while Go reads a literal `-`. The `-` placements both read alike
// stay admitted: first, last, as a range's endpoint and as its start.
func TestPgRegexCompatibleRefusesRangeThenDash(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		want    bool
	}{
		{`[a-c-e]`, false},
		{`[a-z0-9-.]+`, false},
		{`(?i)[a-z0-9-.]+`, false},
		{`[A-Z0-9-_]+[.]CORP[.]LOCAL`, false},
		{`[0-9-z]`, false},
		{`[^a-c-e]`, false},
		{`[a-a-a]`, false},
		{`[*-+-,]`, false},
		{`[]-a-c]`, false},
		{`[--a-c]`, false},
		{`[a-é-z]`, false},
		{`x[a-c-e]y[a-z]`, false},

		{`[a-z0-9-]`, true},
		{`[-a]`, true},
		{`[^-a]`, true},
		{`[a-]`, true},
		{`[a-c-]`, true},
		{`[--/]`, true},
		{`[!--]`, true},
		{`[!---]`, true},
		{`[%--a]`, true},
		{`[%--a-c]`, true},
		{`[]-a]`, true},
		{`[^]-a]`, true},
		{`[a-]]`, true},
		{`[-]`, true},
		{`[à-ÿ-]`, true},
		{`[a-z][-a]`, true},
		{`[a-z]-[0-9]`, true},
	} {
		if got := PgRegexCompatible(tc.pattern); got != tc.want {
			t.Errorf("PgRegexCompatible(%q) = %v, want %v", tc.pattern, got, tc.want)
		}
	}
}

// TestRegexMatcherFoldsCaseAsPostgres checks the answers PostgreSQL gives
// for the two non-ASCII runes Go's case folding maps onto ASCII letters.
func TestRegexMatcherFoldsCaseAsPostgres(t *testing.T) {
	for _, tc := range []struct {
		pattern, subject string
		want             bool
	}{
		{`(?i)k`, "\u212a", false},
		{`(?i)k`, "K", true},
		{`(?i)^[^k]$`, "\u212a", true},
		{`(?i)^[^k]$`, "K", false},
		{`(?i)^[a-z]$`, "\u017f", false},
		{`(?i)s`, "\u017f", false},
		{`(?i).*windows.*`, "Window\u017f", false},
		{`(?i).*windows.*`, "WINDOWS é", true},
		{`k`, "\u212a", false},
	} {
		m, err := NewRegexMatcher(tc.pattern)
		if err != nil {
			t.Fatalf("NewRegexMatcher(%q): %v", tc.pattern, err)
		}
		if got := m.MatchString(tc.subject); got != tc.want {
			t.Errorf("%q =~ %q = %v, want %v", tc.subject, tc.pattern, got, tc.want)
		}
	}
}
