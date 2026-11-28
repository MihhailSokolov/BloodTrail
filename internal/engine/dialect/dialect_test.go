// SPDX-License-Identifier: Apache-2.0
package dialect

import (
	"math"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	// Build info lists only modules with a package linked into the binary, and this package
	// does not import dawgs itself, so link one the way the engine does.
	_ "github.com/specterops/dawgs/graph"
)

func TestFromDawgsVersion(t *testing.T) {
	for v, want := range map[string]Dialect{
		"v0.8.0": Legacy, "v0.8.1": Legacy, "v0.9.0": Legacy, "v0.9.3": Legacy,
		"v1.0.0": V1, "v1.0.2": V1,
		"v1.0.1": Unknown, "v0.9.1": Unknown, "v0.10.0": Unknown, "v0.7.0": Unknown,
		"v1.0.3": Unknown, "(devel)": Unknown, "": Unknown,
	} {
		if got := FromDawgsVersion(v); got != want {
			t.Errorf("%s: got %v want %v", v, got, want)
		}
	}
}

func TestZeroValueIsUnknown(t *testing.T) {
	var d Dialect
	if d != Unknown {
		t.Fatalf("zero Dialect is %v, want Unknown", d)
	}
}

func TestStringAndDepthCap(t *testing.T) {
	for _, tc := range []struct {
		d    Dialect
		name string
		cap  int
	}{
		{Unknown, "unknown", 0},
		{Legacy, "legacy", 15},
		{V1, "v1", math.MaxInt32},
	} {
		if got := tc.d.String(); got != tc.name {
			t.Errorf("String(%d) = %q, want %q", tc.d, got, tc.name)
		}
		if got := tc.d.ExpansionDepthCap(); got != tc.cap {
			t.Errorf("%v ExpansionDepthCap = %d, want %d", tc.d, got, tc.cap)
		}
	}
}

// The table must hold exactly go.mod's dawgs plus build/build-image.sh's
// dawgs_tested_versions, so vetting a version and teaching the engine its
// rules cannot drift apart.
func TestTableMatchesTestedVersions(t *testing.T) {
	t.Skip("enabled by Task 17")

	mod, err := os.ReadFile("../../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^\s*github\.com/specterops/dawgs\s+(\S+)`).FindSubmatch(mod)
	if m == nil {
		t.Fatal("no dawgs requirement in go.mod")
	}
	set := map[string]bool{string(m[1]): true}

	script, err := os.ReadFile("../../../build/build-image.sh")
	if err != nil {
		t.Fatal(err)
	}
	s := regexp.MustCompile(`(?m)^dawgs_tested_versions\(\)\s*\{\s*echo\s+"([^"]*)"`).FindSubmatch(script)
	if s == nil {
		t.Fatal("no dawgs_tested_versions in build/build-image.sh")
	}
	for _, v := range strings.Fields(string(s[1])) {
		set[v] = true
	}

	want := make([]string, 0, len(set))
	for v := range set {
		want = append(want, v)
	}
	sort.Strings(want)
	got := TableVersions()
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("table versions %v, go.mod plus dawgs_tested_versions %v", got, want)
	}
}

func TestTableVersionsSortedAndKnown(t *testing.T) {
	got := TableVersions()
	if !sort.StringsAreSorted(got) || len(got) != 6 {
		t.Fatalf("TableVersions = %v", got)
	}
	for _, v := range got {
		if FromDawgsVersion(v) == Unknown {
			t.Errorf("%s in table but Unknown", v)
		}
	}
}

func TestLinkedReportsThisBuildsDawgs(t *testing.T) {
	v, ok := LinkedDawgsVersion()
	if !ok || v == "" {
		t.Fatal("no dawgs version in build info")
	}
	if Linked() == Unknown {
		t.Fatalf("linked dawgs %s maps to Unknown", v)
	}
}
