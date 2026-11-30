// SPDX-License-Identifier: Apache-2.0
package dialect

import (
	"math"
	"os"
	"regexp"
	"runtime/debug"
	"sort"
	"strings"
	"testing"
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

// A Go 1.26 test binary lists no module dependencies in its build information, so the version
// is read from the source path recorded for a dawgs function. That path has the module cache's
// layout, or module@version under -trimpath; a dawgs replaced by a local directory or vendored
// has no version in its path, and stays unknown.
func TestDawgsVersionFromSourcePath(t *testing.T) {
	for _, tc := range []struct {
		name, path, want string
		ok               bool
	}{
		{"module cache", "/home/runner/go/pkg/mod/github.com/specterops/dawgs@v0.8.0/util/size/size.go", "v0.8.0", true},
		{"trimpath", "github.com/specterops/dawgs@v1.0.2/util/size/size.go", "v1.0.2", true},
		{"pseudo-version", "/root/go/pkg/mod/github.com/specterops/dawgs@v0.0.0-20251104123456-0123456789ab/util/size/size.go", "v0.0.0-20251104123456-0123456789ab", true},
		{"windows separators", `C:\Users\me\go\pkg\mod\github.com\specterops\dawgs@v0.9.3\util\size\size.go`, "v0.9.3", true},
		{"replace by a local directory", "/home/me/src/dawgs/util/size/size.go", "", false},
		{"replace by a local directory, trimpath", "github.com/specterops/dawgs/util/size/size.go", "", false},
		{"vendored", "/home/me/BloodTrail/vendor/github.com/specterops/dawgs/util/size/size.go", "", false},
		{"another module's directory", "/home/me/go/pkg/mod/example.com/mydawgs@v0.8.0/util/size/size.go", "", false},
		{"empty version", "/home/me/go/pkg/mod/github.com/specterops/dawgs@/util/size/size.go", "", false},
		{"no path", "", "", false},
	} {
		got, ok := dawgsVersionFromSourcePath(tc.path)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: dawgsVersionFromSourcePath(%q) = (%q, %v), want (%q, %v)", tc.name, tc.path, got, ok, tc.want, tc.ok)
		}
	}
}

// The source path must name the dawgs this binary links, and agree with the build information
// whenever that lists dawgs (a Go 1.27 test binary, or any program).
func TestSourcePathNamesTheLinkedDawgs(t *testing.T) {
	v, ok := SourcePathDawgsVersion()
	if !ok {
		t.Fatal("no dawgs version in the source path of a linked dawgs function")
	}
	if FromDawgsVersion(v) == Unknown {
		t.Fatalf("source path names dawgs %s, which maps to Unknown", v)
	}
	info, found := debug.ReadBuildInfo()
	if !found {
		return
	}
	for _, dep := range info.Deps {
		if dep.Path != dawgsModule {
			continue
		}
		want := dep.Version
		if dep.Replace != nil {
			want = dep.Replace.Version
		}
		if v != want {
			t.Fatalf("source path names dawgs %s, build information %s", v, want)
		}
		return
	}
	t.Logf("build information lists no dawgs (deps=%d); the source path names %s", len(info.Deps), v)
}
