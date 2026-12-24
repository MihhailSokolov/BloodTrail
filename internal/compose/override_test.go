// SPDX-License-Identifier: Apache-2.0

package compose

import (
	"strings"
	"testing"
)

func TestOverrideRender(t *testing.T) {
	o := Override{
		Service: "bloodhound",
		Image:   "ghcr.io/mihhailsokolov/bloodtrail:v9.6.0-bt0.1.0",
		Environment: map[string]string{
			"bhe_graph_driver":     "bloodtrail",
			"BLOODTRAIL_LOG_LEVEL": "info",
		},
	}
	got := o.Render()
	for _, want := range []string{
		"services:\n  bloodhound:\n    image: ghcr.io/mihhailsokolov/bloodtrail:v9.6.0-bt0.1.0\n",
		"    environment:\n",
		"      - BLOODTRAIL_LOG_LEVEL=info\n",
		"      - bhe_graph_driver=bloodtrail\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("rendered override missing %q:\n%s", want, got)
		}
	}
	if !strings.HasPrefix(got, "# Written by bloodtrail") {
		t.Errorf("override should start with a marker comment:\n%s", got)
	}
	// Deleting the file by hand leaves the database_switch row on a driver the
	// stock image does not have.
	if header, _, _ := strings.Cut(got, "\n"); !strings.Contains(header, "`bloodtrail rollback`") || strings.Contains(header, "Remove this file") {
		t.Errorf("the marker comment should name the command that undoes the install: %s", header)
	}
}

func TestOverrideRendersAStopGracePeriod(t *testing.T) {
	o := Override{Service: "bloodhound", Image: "x", StopGracePeriod: "120s"}
	if got := o.Render(); !strings.Contains(got, "  bloodhound:\n    image: x\n    stop_grace_period: 120s\n") {
		t.Errorf("rendered override has no stop_grace_period under the service:\n%s", got)
	}
	o.StopGracePeriod = ""
	if got := o.Render(); strings.Contains(got, "stop_grace_period") {
		t.Errorf("an override without a period renders one:\n%s", got)
	}
}
