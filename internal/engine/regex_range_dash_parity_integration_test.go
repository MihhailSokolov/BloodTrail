// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import "testing"

// TestTryCypherRegexRangeThenDashMatchesOracle compares a bracket expression
// in which a range is followed by `-` and another member -- the common
// hostname class `[A-Z0-9-_]` -- with PostgreSQL, which rejects the pattern
// ("invalid character range", 2201B) where Go reads a literal `-` and the
// engine served rows. The `-` placements PostgreSQL accepts stay served.
func TestTryCypherRegexRangeThenDashMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"RxHost", map[string]any{"hn": "WS-01.CORP.LOCAL"}},
		{"RxHost", map[string]any{"hn": "SRV_02.CORP.LOCAL"}},
		{"RxHost", map[string]any{"hn": "db.corp.local"}},
	})
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (c:RxHost) WHERE c.hn =~ '[A-Z0-9-_]+[.]CORP[.]LOCAL' RETURN c.hn`, false},
		{`MATCH (c:RxHost) WHERE c.hn =~ '(?i)[a-z0-9-.]+' RETURN c.hn`, false},
		{`MATCH (c:RxHost) WHERE toLower(c.hn) =~ '[a-z0-9-.]+[.]corp[.]local' RETURN c.hn`, false},
		{`MATCH (c:RxHost) WHERE NOT c.hn =~ '[A-Z0-9-_]+[.]CORP[.]LOCAL' RETURN c.hn`, false},

		{`MATCH (c:RxHost) WHERE c.hn =~ '[A-Z0-9_-]+[.]CORP[.]LOCAL' RETURN c.hn`, true},
		{`MATCH (c:RxHost) WHERE c.hn =~ '[-A-Z0-9_]+[.]CORP[.]LOCAL' RETURN c.hn`, true},
		{`MATCH (c:RxHost) WHERE c.hn =~ '(?i)[a-z0-9.-]+' RETURN c.hn`, true},
	})
}
