// SPDX-License-Identifier: Apache-2.0

// Package dialect names the rule set the engine must answer with, chosen by the dawgs version the
// binary is linked against. BloodHound releases pin different dawgs versions, and dawgs v1.0
// changed what some Cypher returns, so the engine has to reproduce the linked version's answers
// rather than one fixed behaviour. A version missing from the table is Unknown, and the engine
// must not serve under Unknown.
//
// The linked version comes from the binary's build information. A test binary built by Go 1.26
// lists no module dependencies there (one built by Go 1.27 does), so when the build information
// names no dawgs at all, the version is read instead from the source file path the binary
// records for a dawgs function, which the module cache and -trimpath both spell
// ".../github.com/specterops/dawgs@<version>/...". That is why this package imports one small
// dawgs package. A dawgs replaced by a local directory, or vendored, carries no version either
// way, so it stays Unknown.
package dialect

import (
	"math"
	"reflect"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"

	"github.com/specterops/dawgs/util/size"
)

// Dialect is the set of dawgs behaviours the engine reproduces. The zero value is Unknown on
// purpose, so a forgotten field fails closed.
type Dialect uint8

const (
	// Unknown is a dawgs version the engine has not vetted.
	Unknown Dialect = 0
	// Legacy is the dawgs v0.x behaviour.
	Legacy Dialect = 1
	// V1 is the dawgs v1.0 behaviour.
	V1 Dialect = 2
)

// dawgsModule is the module path of the dawgs driver BloodTrail plugs into.
const dawgsModule = "github.com/specterops/dawgs"

// table maps every vetted dawgs version to its dialect. Keep it equal to go.mod's dawgs plus
// dawgs_tested_versions in build/build-image.sh.
var table = map[string]Dialect{
	"v0.8.0": Legacy,
	"v0.8.1": Legacy,
	"v0.9.0": Legacy,
	"v0.9.3": Legacy,
	"v1.0.0": V1,
	"v1.0.2": V1,
}

// String returns the dialect's name for logs.
func (d Dialect) String() string {
	switch d {
	case Legacy:
		return "legacy"
	case V1:
		return "v1"
	default:
		return "unknown"
	}
}

// FromDawgsVersion returns the dialect for a dawgs module version, or Unknown when the version is
// not in the table (including "(devel)" and the empty string).
func FromDawgsVersion(version string) Dialect {
	return table[version]
}

// LinkedDawgsVersion reports the dawgs version this binary was built with. A replace directive
// wins over the required version. A replace to a local directory carries no version, so it
// reports ("", false). When the build information lists no dawgs at all, as in a test binary
// built by Go 1.26, it reports SourcePathDawgsVersion instead.
func LinkedDawgsVersion() (version string, ok bool) {
	if info, found := debug.ReadBuildInfo(); found {
		for _, dep := range info.Deps {
			if dep.Path != dawgsModule {
				continue
			}
			if dep.Replace != nil {
				version = dep.Replace.Version
			} else {
				version = dep.Version
			}
			return version, version != ""
		}
	}
	return SourcePathDawgsVersion()
}

// SourcePathDawgsVersion reports the dawgs version named in the source file path this binary
// records for a dawgs function (size.OfAny): the module cache directory
// ".../github.com/specterops/dawgs@v0.8.0/util/size/size.go", or
// "github.com/specterops/dawgs@v0.8.0/util/size/size.go" under -trimpath. A dawgs replaced by a
// local directory, or vendored, records a path without a version, so it reports ("", false).
func SourcePathDawgsVersion() (version string, ok bool) {
	pc := reflect.ValueOf(size.OfAny).Pointer()
	fn := runtime.FuncForPC(pc)
	if fn == nil {
		return "", false
	}
	file, _ := fn.FileLine(pc)
	return dawgsVersionFromSourcePath(file)
}

// dawgsVersionFromSourcePath returns the version in the last path element of the form
// "dawgs@<version>". The module cache escapes upper-case letters in a version ('!' and the
// lower-case letter), and that escaped form is returned as it stands; no version in the table
// has an upper-case letter, so such a version is Unknown either way.
func dawgsVersionFromSourcePath(file string) (version string, ok bool) {
	elems := strings.FieldsFunc(file, func(r rune) bool { return r == '/' || r == '\\' })
	for i := len(elems) - 1; i >= 0; i-- {
		if v, found := strings.CutPrefix(elems[i], "dawgs@"); found {
			return v, v != ""
		}
	}
	return "", false
}

// Linked returns the dialect of the dawgs this binary is linked against, or Unknown when the
// version cannot be determined.
func Linked() Dialect {
	v, ok := LinkedDawgsVersion()
	if !ok {
		return Unknown
	}
	return FromDawgsVersion(v)
}

// ExpansionDepthCap is the longest variable-length expansion the dialect's dawgs allows: 15 for
// Legacy, unbounded for V1, and 0 for Unknown.
func (d Dialect) ExpansionDepthCap() int {
	switch d {
	case Legacy:
		return 15
	case V1:
		return math.MaxInt32
	default:
		return 0
	}
}

// TableVersions returns every version in the table, sorted.
func TableVersions() []string {
	out := make([]string, 0, len(table))
	for v := range table {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}
