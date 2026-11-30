// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/specterops/dawgs/cypher/frontend"

	"github.com/MihhailSokolov/BloodTrail/internal/engine/dialect"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/interpret"
	"github.com/MihhailSokolov/BloodTrail/internal/engine/snapshot"
)

// TestCaseMappingVerdict pins how the startup check classifies a database:
// ASCII letters that do not map, or match case-insensitively, as in Go (a
// Turkic locale, under libc or ICU) leave nothing served; a vetted libc
// UTF-8 ctype on a vetted glibc that maps the sample as Go does serves
// Unicode 14.0; everything else serves ASCII.
func TestCaseMappingVerdict(t *testing.T) {
	vetted := caseMappingObservation{
		provider: "c", ctype: "en_US.utf8", encoding: "UTF8", glibc: "2.41",
		asciiLower: "abcdefghijklmnopqrstuvwxyz", asciiUpper: "ABCDEFGHIJKLMNOPQRSTUVWXYZ", asciiFolds: true,
		sampleLower: strings.ToLower(caseMappingSample), sampleUpper: strings.ToUpper(caseMappingSample),
	}
	for _, tc := range []struct {
		name string
		edit func(*caseMappingObservation)
		want interpret.CaseMapping
	}{
		{"en_US.utf8 on glibc 2.41", func(*caseMappingObservation) {}, interpret.CaseMappingUnicode},
		{"en_US.UTF-8 on glibc 2.36", func(o *caseMappingObservation) { o.ctype, o.glibc = "en_US.UTF-8", "2.36" }, interpret.CaseMappingUnicode},
		{"en_GB.utf8 on glibc 2.35", func(o *caseMappingObservation) { o.ctype, o.glibc = "en_GB.utf8", "2.35" }, interpret.CaseMappingUnicode},
		{"glibc 2.31", func(o *caseMappingObservation) { o.glibc = "2.31" }, interpret.CaseMappingASCII},
		{"glibc 2.42", func(o *caseMappingObservation) { o.glibc = "2.42" }, interpret.CaseMappingASCII},
		{"no library version", func(o *caseMappingObservation) { o.glibc = "" }, interpret.CaseMappingASCII},
		{"C ctype", func(o *caseMappingObservation) { o.ctype, o.glibc = "C", "" }, interpret.CaseMappingASCII},
		{"C.utf8 ctype", func(o *caseMappingObservation) { o.ctype, o.glibc = "C.utf8", "" }, interpret.CaseMappingASCII},
		{"de_DE.utf8 ctype", func(o *caseMappingObservation) { o.ctype = "de_DE.utf8" }, interpret.CaseMappingASCII},
		{"ICU provider", func(o *caseMappingObservation) { o.provider, o.locale, o.glibc = "i", "en-US", "153.128" }, interpret.CaseMappingASCII},
		{"builtin provider", func(o *caseMappingObservation) { o.provider, o.locale, o.glibc = "b", "C.UTF-8", "1" }, interpret.CaseMappingASCII},
		{"LATIN1 encoding", func(o *caseMappingObservation) { o.encoding = "LATIN1" }, interpret.CaseMappingASCII},
		{"full case mapping of the sample", func(o *caseMappingObservation) {
			o.sampleUpper = strings.ReplaceAll(o.sampleUpper, "ß", "SS")
		}, interpret.CaseMappingASCII},
		{"Turkic lower", func(o *caseMappingObservation) { o.asciiLower = strings.ReplaceAll(o.asciiLower, "i", "ı") }, interpret.CaseMappingNone},
		{"Turkic upper", func(o *caseMappingObservation) { o.asciiUpper = strings.ReplaceAll(o.asciiUpper, "I", "İ") }, interpret.CaseMappingNone},
		{"Turkic regular expressions", func(o *caseMappingObservation) { o.asciiFolds = false }, interpret.CaseMappingNone},
	} {
		o := vetted
		tc.edit(&o)
		if got := o.verdict(); got != tc.want {
			t.Errorf("%s: verdict %s, want %s", tc.name, got, tc.want)
		}
	}
}

// TestCaseMappingSampleIsServed pins that the sample the check compares is
// one the Unicode verdict serves: a sample character the interpreter would
// refuse anyway would make a vetted database fail its own check for nothing.
func TestCaseMappingSampleIsServed(t *testing.T) {
	view := snapshot.NewView(gateTestSnapshot(t))
	for _, fn := range []string{"toLower", "toUpper"} {
		query := "RETURN " + fn + "('" + caseMappingSample + "') AS x"
		rq, err := frontend.ParseCypher(frontend.NewContext(), query)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		// Legacy rather than graphtest.TestDialect: a test binary built by Go
		// 1.26 carries no dependency versions, so the linked dialect reads
		// as Unknown there, and the sample's mapping does not depend on it.
		q, ok := interpret.Plan(rq, view, dialect.Legacy)
		if !ok {
			t.Fatalf("Plan declined %s", query)
		}
		env := &interpret.Env{Snap: view, Now: time.Now(), Dialect: dialect.Legacy, CaseMapping: interpret.CaseMappingUnicode}
		rs, err := interpret.Execute(env, q, interpret.Budgets{MaxRows: 10, MaxWork: 1 << 20})
		if err != nil {
			t.Fatalf("%s(sample) under the Unicode verdict: %v", fn, err)
		}
		want := strings.ToLower(caseMappingSample)
		if fn == "toUpper" {
			want = strings.ToUpper(caseMappingSample)
		}
		if len(rs.Rows) != 1 || rs.Rows[0][0].Scalar != want {
			t.Fatalf("%s(sample) = %v, want %q", fn, rs.Rows, want)
		}
	}
}

func TestCaseMappingGlibcVetted(t *testing.T) {
	for version, want := range map[string]bool{
		"2.35": true, "2.36": true, "2.41": true, " 2.38 ": true,
		"2.34": false, "2.42": false, "3.0": false, "": false, "2": false, "153.128": false, "2.x": false,
	} {
		if got := caseMappingGlibcVetted(version); got != want {
			t.Errorf("caseMappingGlibcVetted(%q) = %v, want %v", version, got, want)
		}
	}
}
