// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

const (
	simTarget     = "ghcr.io/x/bt:v9.6.0-bt0.1.0" // the image simOptions installs
	simDumpSuffix = "pg_dump -Fc -U bloodhound -d bloodhound"
)

// requireUntouched fails when an install that refused has already changed
// something, or taken its backup.
func requireUntouched(t *testing.T, d *simDeployment, dir string) {
	t.Helper()
	if d.called(simDumpSuffix) || d.called(" up -d") || manifest.Exists(dir) {
		t.Error("install took a backup, saved a manifest or restarted the deployment before it refused")
	}
}

// TestInstallRequiresTheImageARollbackReturnsTo covers a deployment whose
// configuration names a BloodHound image that does not exist -- a
// BLOODHOUND_TAG with the v that Docker Hub's tags do not have, say, set on the
// installer's own advice while the container still runs another. Installed over,
// it could never be rolled back. The install stops before it asks anything and
// says how the tag is written. An image that is only on the host is enough, for
// hosts without a registry, and one compose builds itself is not looked for.
func TestInstallRequiresTheImageARollbackReturnsTo(t *testing.T) {
	const wrong = "docker.io/specterops/bloodhound:v9.6.0"
	for _, c := range []struct {
		name   string
		config []byte
		images map[string]string
		refuse bool
	}{
		{"in neither place", composeConfigJSON(wrong, "neo4j"), map[string]string{simTarget: "host", upstreamImage: "registry"}, true},
		{"on the host only", composeConfigJSON(upstreamImage, "neo4j"), map[string]string{simTarget: "host", upstreamImage: "host"}, false},
		{"in the registry only", composeConfigJSON(upstreamImage, "neo4j"), map[string]string{simTarget: "host", upstreamImage: "registry"}, false},
		{"built by compose", serviceConfigJSON(map[string]any{"image": "local/bloodhound:dev", "build": map[string]any{"context": "/src"}, "environment": map[string]string{"bhe_graph_driver": "neo4j"}}),
			map[string]string{simTarget: "host"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1, config: c.config, images: c.images,
				overrideConfig: composeConfigJSON(simTarget, "bloodtrail")}
			asked := false
			deps := simDeps(d, api, &bytes.Buffer{})
			deps.Confirm = func(string) bool { asked = true; return true }
			opts := simOptions(composeFile, api.URL)
			opts.Yes = false
			err := Install(context.Background(), deps, opts)
			if !c.refuse {
				if err != nil {
					t.Fatalf("install: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("installed over an image no rollback could start")
			}
			for _, want := range []string{wrong, "BLOODHOUND_TAG", "without the v", "9.11.2", "docker pull", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if asked {
				t.Error("install asked for a confirmation it could not act on")
			}
			requireUntouched(t, d, dir)
		})
	}
}

// TestInstallPullsTheTargetImageFirst pins that a target image that is only in
// the registry is on the host before the backup and the migration, not pulled
// by the `up -d` hours later, and that a pull that fails stops the install with
// nothing changed.
func TestInstallPullsTheTargetImageFirst(t *testing.T) {
	const pull = "docker pull " + simTarget
	for _, start := range []string{"neo4j", "pg"} {
		t.Run(start, func(t *testing.T) {
			_, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, row: start, rowPresent: true, migrateTo: [2]int{10, 20},
				images:         map[string]string{simTarget: "registry", upstreamImage: "host", "docker.io/curlimages/curl:8.10.1": "host"},
				overrideConfig: composeConfigJSON(simTarget, "bloodtrail")}
			if err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), simOptions(composeFile, api.URL)); err != nil {
				t.Fatalf("install: %v", err)
			}
			pulled, dumped := -1, -1
			for i, call := range d.calls {
				if call == pull && pulled < 0 {
					pulled = i
				}
				if strings.HasSuffix(call, simDumpSuffix) {
					dumped = i
				}
			}
			if pulled < 0 || pulled > dumped {
				t.Errorf("the target image was pulled by command %d and the backup taken by command %d; want the pull first", pulled, dumped)
			}
		})
	}
	t.Run("a pull that fails", func(t *testing.T) {
		dir, composeFile := setupProject(t)
		api := okAPI(t)
		d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1}
		deps := simDeps(d, api, &bytes.Buffer{})
		deps.Runner = failingPull{noImages{d}}
		err := Install(context.Background(), deps, simOptions(composeFile, api.URL))
		if err == nil || !strings.Contains(err.Error(), "nothing has been changed") || !strings.Contains(err.Error(), "no space left on device") {
			t.Errorf("error %v; want the failed pull, and that nothing has been changed", err)
		}
		requireUntouched(t, d, dir)
	})
	t.Run("the service's platform", func(t *testing.T) {
		_, composeFile := setupProject(t)
		api := okAPI(t)
		d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1, images: map[string]string{simTarget: "registry", upstreamImage: "host"},
			config:         serviceConfigJSON(map[string]any{"platform": "linux/amd64", "environment": map[string]string{"bhe_graph_driver": "pg"}}),
			overrideConfig: composeConfigJSON(simTarget, "bloodtrail")}
		if err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), simOptions(composeFile, api.URL)); err != nil {
			t.Fatalf("install: %v", err)
		}
		if !d.called("docker pull --platform linux/amd64 " + simTarget) {
			t.Errorf("the image was not pulled for the platform the service sets:\n%s", strings.Join(d.calls, "\n"))
		}
	})
}

// TestInstallNamesTheRunningImage covers a configuration that has moved on
// from the container: an operator told to pin BLOODHOUND_TAG has edited .env
// and not restarted, say. The install goes by the configuration, so it shows
// both; when they agree it says nothing.
func TestInstallNamesTheRunningImage(t *testing.T) {
	for _, c := range []struct {
		running string
		named   bool
	}{
		{"docker.io/specterops/bloodhound:latest", true},
		{upstreamImage, false},
		{"specterops/bloodhound:9.6.0", false}, // Docker leaves its default registry out
		{"", false},                            // no container
	} {
		t.Run(c.running, func(t *testing.T) {
			_, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1, image: c.running}
			var out bytes.Buffer
			if err := Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
				t.Fatalf("install: %v", err)
			}
			if named := strings.Contains(out.String(), "running image:"); named != c.named {
				t.Errorf("the running image is named: %v, want %v:\n%s", named, c.named, out.String())
			}
			if c.named && !strings.Contains(out.String(), c.running) {
				t.Errorf("the image the container runs is not shown:\n%s", out.String())
			}
		})
	}
}

// TestInstallRefusesAnOlderReleaseThanTheDatabase covers a configured (or
// given) release older than the one that last migrated BloodHound's database:
// it would come up on a schema it does not know. The database's own record
// decides, and only for releases whose newest migration is known.
func TestInstallRefusesAnOlderReleaseThanTheDatabase(t *testing.T) {
	const (
		at960  = 20260805120000
		at9112 = 20261123153001
	)
	for _, c := range []struct {
		name, configured, target string
		schema                   int64
		refuse                   bool
	}{
		{"the same release", "9.6.0", "v9.6.0", at960, false},
		{"a newer release than the database", "9.11.2", "v9.11.2", at960, false},
		{"an older release than the database", "9.6.0", "v9.6.0", at9112, true},
		{"an older image given", "9.11.2", "v9.6.0", at9112, true},
		{"a release this installer does not know", "9.99.0", "v9.99.0", at9112, false},
		{"no record in the database", "9.6.0", "v9.6.0", 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			target := "ghcr.io/x/bt:" + c.target + "-bt0.1.0"
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1, schema: c.schema,
				config: composeConfigJSON("docker.io/specterops/bloodhound:"+c.configured, "pg")}
			opts := simOptions(composeFile, api.URL)
			opts.Image = target
			err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), opts)
			if !c.refuse {
				if err != nil {
					t.Fatalf("install: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("installed an older BloodHound over a newer one's database")
			}
			for _, want := range []string{"v9.6.0", "newer", "BLOODHOUND_TAG", "without the v", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			requireUntouched(t, d, dir)
		})
	}
}

// TestLineageEndsBeforeTheOverrideIsWritten pins the order of the switch: once
// the override and its COMPOSE_FILE entry are there, the operator's own
// `docker compose up -d` starts BloodTrail, which must not find a snapshot file
// still naming the current lineage. So a lineage that cannot be ended stops the
// install before either is written.
func TestLineageEndsBeforeTheOverrideIsWritten(t *testing.T) {
	dir, composeFile := setupProject(t)
	api := okAPI(t)
	d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1}
	deps := simDeps(d, api, &bytes.Buffer{})
	deps.Runner = failingLineage{d}
	if err := Install(context.Background(), deps, simOptions(composeFile, api.URL)); err == nil || !strings.Contains(err.Error(), "lineage") {
		t.Fatalf("install: %v; want the lineage's failure", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "docker-compose.bloodtrail.yml")); err == nil {
		t.Error("the override was written before the lineage ended")
	}
	if env, err := os.ReadFile(filepath.Join(dir, ".env")); err == nil && strings.Contains(string(env), "bloodtrail") {
		t.Errorf("the override was listed in .env before the lineage ended: %q", env)
	}
	if d.row != "pg" {
		t.Errorf("the driver row reads %q", d.row)
	}
}

// TestInstallNamesBloodhoundCLI covers a deployment bloodhound-cli made, which
// its own compose file labels: that tool names the file with -f, which leaves
// the override out, so the install says which command to use from then on.
func TestInstallNamesBloodhoundCLI(t *testing.T) {
	for _, c := range []struct {
		name   string
		labels any
		want   bool
	}{
		{"the label of its file", map[string]string{"name": "bhce_bloodhound"}, true},
		{"another label", map[string]string{"name": "bloodhound"}, false},
		{"none", nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1,
				config: serviceConfigJSON(map[string]any{"environment": map[string]string{"bhe_graph_driver": "pg"}, "labels": c.labels})}
			var out bytes.Buffer
			if err := Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
				t.Fatalf("install: %v", err)
			}
			var said string
			for _, line := range strings.Split(out.String(), "\n") {
				if strings.Contains(line, "bloodhound-cli") {
					said += line
				}
			}
			if (said != "") != c.want {
				t.Fatalf("install mentions bloodhound-cli: %q, want it to: %v", said, c.want)
			}
			if c.want && (!strings.Contains(said, "docker compose up -d") || !strings.Contains(said, dir)) {
				t.Errorf("the line does not say what to run, and where: %s", said)
			}
		})
	}
}
