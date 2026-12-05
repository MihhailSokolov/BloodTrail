// SPDX-License-Identifier: Apache-2.0

//go:build integration

package engine

import (
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
)

// TestTryCypherCaseMappingMatchesOracle compares toLower() and toUpper()
// with PostgreSQL's lower() and upper(), which follow the database's ctype:
// C maps ASCII letters only, a Turkic locale maps `I` to `ı`, and a libc
// UTF-8 ctype maps by its own Unicode tables. Go's mapping matched only the
// last, and only for characters its Unicode version and the database's
// agree on. Run it against databases of different ctypes: whatever the
// engine serves must be PostgreSQL's answer, the ASCII cases are served
// wherever ASCII maps as in Go, and Latin-1 text is served on a vetted libc
// UTF-8 ctype. Characters Unicode 14.0 had not assigned, as an argument or
// as Go's result (U+019B and U+A7D3 gained an uppercase in 16.0 and 17.0),
// are never mapped in Go.
func TestTryCypherCaseMappingMatchesOracle(t *testing.T) {
	pgDriver, eng := seedTypedGraph(t, []typedNode{
		{"CmUser", map[string]any{"s": "JOSÉ@CORP.LOCAL"}},
		{"CmUser", map[string]any{"s": "ÉLODIE@CORP.LOCAL"}},
		{"CmUser", map[string]any{"s": "admin@corp.local"}},
		{"CmUser", map[string]any{"s": "ƛ"}},          // λ with stroke: an uppercase since Unicode 16.0
		{"CmUser", map[string]any{"s": "ꟓ"}},          // double thorn: an uppercase since Unicode 17.0
		{"CmUser", map[string]any{"s": "\U0001e030"}}, // Cyrillic modifier, Unicode 15.0
		{"CmLatin", map[string]any{"s": "JOSÉ@CORP.LOCAL"}},
		{"CmLatin", map[string]any{"s": "élodie@corp.local"}},
		{"CmAscii", map[string]any{"s": "Admin@Corp.Local"}},
		{"CmAscii", map[string]any{"s": "IIS"}},
		{"CmAscii", map[string]any{"s": "wise"}},
	})
	caseMapping := eng.caseMappingVerdict()
	t.Logf("case mapping verdict: %s", caseMapping)
	asciiServed := caseMapping != interpret.CaseMappingNone
	unicodeServed := caseMapping == interpret.CaseMappingUnicode
	assertTypedCasesMatchOracle(t, pgDriver, eng, []typedCase{
		{`MATCH (n:CmUser) WHERE toLower(n.s) CONTAINS 'josé' RETURN n.s`, false},
		{`MATCH (n:CmUser) WHERE toLower(n.s) STARTS WITH 'é' RETURN n.s`, false},
		{`MATCH (n:CmUser) RETURN n.s AS s, toLower(n.s) AS l, toUpper(n.s) AS u`, false},
		{`MATCH (n:CmUser) WHERE toUpper(n.s) = 'ADMIN@CORP.LOCAL' RETURN n.s`, false},
		{`MATCH (n:CmUser) WHERE toUpper(n.s) = '꟒' RETURN n.s`, false},
		{`MATCH (n:CmUser) WHERE toUpper(n.s) = 'Ƛ' RETURN n.s`, false},

		{`MATCH (n:CmLatin) WHERE toLower(n.s) CONTAINS 'josé' RETURN n.s`, unicodeServed},
		{`MATCH (n:CmLatin) RETURN n.s AS s, toLower(n.s) AS l, toUpper(n.s) AS u`, unicodeServed},

		{`MATCH (n:CmAscii) RETURN n.s AS s, toLower(n.s) AS l, toUpper(n.s) AS u`, asciiServed},
		{`MATCH (n:CmAscii) WHERE toLower(n.s) = 'iis' RETURN n.s`, asciiServed},
		{`MATCH (n:CmAscii) WHERE toUpper(n.s) CONTAINS 'WISE' RETURN n.s`, asciiServed},
		{`MATCH (n:CmAscii) WHERE n.s =~ '(?i)iis' RETURN n.s`, asciiServed},
	})
}
