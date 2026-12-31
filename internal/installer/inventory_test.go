// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

func TestUpstreamTagFromImage(t *testing.T) {
	cases := []struct {
		image string
		want  string
	}{
		{"docker.io/specterops/bloodhound:v9.6.0", "v9.6.0"},
		// Docker Hub publishes the application image without the "v" of the
		// GitHub source tag; BloodTrail images carry the "v", so the bare
		// number has to be normalised.
		{"docker.io/specterops/bloodhound:9.6.0", "v9.6.0"},
		{"docker.io/specterops/bloodhound:9.6.0-rc1", "v9.6.0-rc1"},
		// A BloodTrail image is tagged after the release it was built from.
		{"ghcr.io/x/bloodtrail:v9.6.0-bt0.1.0", "v9.6.0"},
		{"ghcr.io/x/bloodtrail:v9.6.0-rc1-bt0.2.0-rc2", "v9.6.0-rc1"},
		{"ghcr.io/x/bloodtrail:v9.6.0", "v9.6.0"},
		// A moving tag names no particular release: refuse to guess.
		{"docker.io/specterops/bloodhound:latest", ""},
		// So does a tag for a major or minor release, and the one for the
		// newest build: Docker Hub moves them all.
		{"docker.io/specterops/bloodhound:9", ""},
		{"docker.io/specterops/bloodhound:9.11", ""},
		{"docker.io/specterops/bloodhound:v9.11", ""},
		{"docker.io/specterops/bloodhound:edge", ""},
		{"registry.internal:5000/bloodhound", ""},
		{"repo@sha256:abc", ""},
		{"bloodhound", ""},
	}
	for _, c := range cases {
		if got := upstreamTagFromImage(c.image); got != c.want {
			t.Errorf("upstreamTagFromImage(%q) = %q, want %q", c.image, got, c.want)
		}
	}
}

// TestInstallAsksForAFullVersionTag pins what an operator whose image tag names
// no particular release is told: which tag to set, in the form Docker Hub
// has it, and that it has to be the release already running.
func TestInstallAsksForAFullVersionTag(t *testing.T) {
	for _, tag := range []string{"latest", "9", "9.11", "edge"} {
		t.Run(tag, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1, config: composeConfigJSON("docker.io/specterops/bloodhound:"+tag, "neo4j")}
			opts := simOptions(composeFile, api.URL)
			opts.Image = ""
			err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), opts)
			if err == nil {
				t.Fatal("install went ahead without knowing the release")
			}
			for _, want := range []string{"bloodhound:" + tag, "BLOODHOUND_TAG", "without the v", "9.11.2", "running now", "--image", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if d.called("pg_dump -Fc -U bloodhound -d bloodhound") || manifest.Exists(dir) {
				t.Error("install took a backup or saved a manifest before it refused")
			}
		})
	}
}
