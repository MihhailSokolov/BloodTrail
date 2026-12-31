// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

// editConfig is config with edit applied to its services and networks.
func editConfig(t *testing.T, config []byte, edit func(services, networks map[string]any)) []byte {
	t.Helper()
	var cfg map[string]any
	if err := json.Unmarshal(config, &cfg); err != nil {
		t.Fatal(err)
	}
	edit(cfg["services"].(map[string]any), cfg["networks"].(map[string]any))
	printed, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return printed
}

// installedFromNeo4j is a deployment that ran on Neo4j and has BloodTrail
// installed over it.
func installedFromNeo4j(t *testing.T) (d *simDeployment, deps Deps, opts Options, dir string, out *bytes.Buffer) {
	t.Helper()
	dir, composeFile := setupProject(t)
	api := okAPI(t)
	d = &simDeployment{t: t, migrateTo: [2]int{10, 20}, overrideConfig: composeConfigJSON(simTarget, "bloodtrail")}
	out = &bytes.Buffer{}
	deps, opts = simDeps(d, api, out), simOptions(composeFile, api.URL)
	if err := Install(context.Background(), deps, opts); err != nil {
		t.Fatalf("install: %v", err)
	}
	out.Reset()
	d.calls = nil
	return d, deps, opts, dir, out
}

// requireInstalled fails when a rollback that refused has changed anything.
func requireInstalled(t *testing.T, d *simDeployment, dir string) {
	t.Helper()
	if d.row != "bloodtrail" || !d.rowPresent {
		t.Errorf("the driver row reads %q (present: %v) after a refused rollback", d.row, d.rowPresent)
	}
	if _, err := os.Stat(filepath.Join(dir, "docker-compose.bloodtrail.yml")); err != nil {
		t.Errorf("the override is gone after a refused rollback: %v", err)
	}
	if env, err := os.ReadFile(filepath.Join(dir, ".env")); err != nil || !strings.Contains(string(env), "docker-compose.bloodtrail.yml") {
		t.Errorf(".env reads %q (%v) after a refused rollback", env, err)
	}
	if !manifest.Exists(dir) || d.called(" up -d") {
		t.Error("the refused rollback deleted the manifest or restarted the deployment")
	}
}

// requireOnlyReads fails when one of the commands a rollback ran before it
// stopped is not one it looks at the project with.
func requireOnlyReads(t *testing.T, calls []string) {
	t.Helper()
	for _, call := range calls {
		if !strings.HasSuffix(call, " config --format json") && !strings.HasSuffix(call, readRowSQL) &&
			!strings.HasSuffix(call, " -tAc select max(version_id) from goose_db_version where is_applied") {
			t.Fatalf("a rollback that did not go ahead ran %q:\n%s", call, strings.Join(calls, "\n"))
		}
	}
}

// TestRollbackRequiresTheImageItStarts covers a project that names an image
// there is none of when it is rolled back -- a tag with the v that Docker Hub's
// do not have, which an earlier installer let through. The rollback stops with
// everything as it was, for either kind of rollback, and works once the tag is
// put right. One that is only in the registry is pulled before anything
// changes.
func TestRollbackRequiresTheImageItStarts(t *testing.T) {
	const wrong = "docker.io/specterops/bloodhound:v9.6.0"
	for _, keep := range []bool{false, true} {
		t.Run(fmt.Sprintf("keep-postgres %v", keep), func(t *testing.T) {
			d, deps, opts, dir, out := installedFromNeo4j(t)
			opts.KeepPostgres = keep
			d.config = composeConfigJSON(wrong, "neo4j")
			d.images = map[string]string{simTarget: "host", upstreamImage: "registry", "neo4j:4.4.42": "host"}
			err := Rollback(context.Background(), deps, opts)
			if err == nil {
				t.Fatal("rolled back onto an image that does not exist")
			}
			for _, want := range []string{wrong, "BLOODHOUND_TAG", "without the v", "9.11.2", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			requireInstalled(t, d, dir)

			d.config = composeConfigJSON(upstreamImage, "neo4j")
			d.calls = nil
			if err := Rollback(context.Background(), deps, opts); err != nil {
				t.Fatalf("rollback with the tag put right: %v\n%s", err, out)
			}
			pulled, written := -1, -1
			for i, call := range d.calls {
				switch {
				case call == "docker pull "+upstreamImage && pulled < 0:
					pulled = i
				case strings.Contains(call, "database_switch") && !strings.HasSuffix(call, readRowSQL) && written < 0:
					written = i
				}
			}
			if pulled < 0 || pulled > written {
				t.Errorf("the image was pulled by command %d and the driver row written by command %d; want the pull first", pulled, written)
			}
		})
	}
}

// TestRollbackAnnouncesTheImageItStarts covers a project whose image has
// changed since the install recorded one: the rollback starts what the files
// name now, and says that.
func TestRollbackAnnouncesTheImageItStarts(t *testing.T) {
	const now = "docker.io/specterops/bloodhound:9.11.2"
	d, deps, opts, _, out := installedFromNeo4j(t)
	d.config = composeConfigJSON(now, "neo4j")
	if err := Rollback(context.Background(), deps, opts); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	for _, want := range []string{"restore image:  " + now, "==> Restarting with " + now, upstreamImage} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("rollback does not say %q:\n%s", want, out)
		}
	}
}

// TestRollbackToANeo4jThatIsGone covers a project whose graph-db service was
// taken out once BloodTrail no longer used it. A plain rollback would start
// BloodHound on a Neo4j that is not there, so it stops before it asks, naming
// the rollback that works. A Neo4j outside the project, or one the installer
// cannot rule out, is let through, and so is a project whose configuration
// cannot be read: a rollback that has always been possible stays so.
func TestRollbackToANeo4jThatIsGone(t *testing.T) {
	neo := func(connection string) map[string]string {
		return map[string]string{"bhe_graph_driver": "neo4j", "bhe_neo4j_connection": connection}
	}
	for _, c := range []struct {
		name       string
		bloodhound map[string]any
		services   map[string]any // further services
		refuse     bool
	}{
		{name: "nothing else named", bloodhound: map[string]any{"environment": map[string]string{"bhe_graph_driver": "neo4j"}}, refuse: true},
		{name: "upstream's setting", bloodhound: map[string]any{"environment": neo("neo4j://neo4j:x@graph-db:7687/")}, refuse: true},
		{name: "a network of the project's", bloodhound: map[string]any{"environment": neo("neo4j://neo4j:x@graph-db:7687/"), "networks": map[string]any{"own": nil}}, refuse: true},
		{name: "a Neo4j elsewhere", bloodhound: map[string]any{"environment": neo("neo4j://neo4j:x@neo01.corp.example:7687/")}},
		{name: "a setting that cannot be read", bloodhound: map[string]any{"environment": neo("${NEO4J}")}},
		{name: "a name extra_hosts gives", bloodhound: map[string]any{"environment": neo("neo4j://neo4j:x@graph-db:7687/"), "extra_hosts": []string{"graph-db=10.0.0.7"}}},
		{name: "another service by that name", bloodhound: map[string]any{"environment": neo("neo4j://neo4j:x@graph-db:7687/")},
			services: map[string]any{"neo": map[string]any{"image": "neo4j:4.4.42", "networks": map[string]any{"default": map[string]any{"aliases": []string{"graph-db"}}}}}},
		{name: "a network that is not the project's", bloodhound: map[string]any{"environment": neo("neo4j://neo4j:x@graph-db:7687/"), "networks": map[string]any{"shared": nil}}},
		{name: "a command that may replace the configuration", bloodhound: map[string]any{"environment": map[string]string{"bhe_graph_driver": "neo4j"}, "command": []string{"-configfile", "/x.json"}}},
		{name: "on PostgreSQL by its setting", bloodhound: map[string]any{"environment": map[string]string{"bhe_graph_driver": "pg"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d, deps, opts, dir, out := installedFromNeo4j(t)
			d.config = editConfig(t, serviceConfigJSON(c.bloodhound), func(services, networks map[string]any) {
				delete(services, "graph-db")
				networks["shared"] = map[string]any{"name": "corp-net", "external": true}
				networks["own"] = map[string]any{"name": "bh_own"}
				for name, service := range c.services {
					services[name] = service
				}
			})
			asked := false
			deps.Confirm = func(string) bool { asked = true; return true }
			opts.Yes = false
			err := Rollback(context.Background(), deps, opts)
			if !c.refuse {
				if err != nil {
					t.Fatalf("rollback: %v\n%s", err, out)
				}
				return
			}
			if err == nil {
				t.Fatal("rolled back to a Neo4j the project no longer has")
			}
			for _, want := range []string{"graph-db", "rollback --keep-postgres", "COMPOSE_PROFILES", "bhe_neo4j_connection", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if asked {
				t.Error("rollback asked for a confirmation it could not act on")
			}
			if !strings.Contains(out.String(), "restore image:  "+upstreamImage) {
				t.Errorf("the refusal comes without what the rollback would have restored:\n%s", out)
			}
			requireInstalled(t, d, dir)

			opts.KeepPostgres = true
			if err := Rollback(context.Background(), deps, opts); err != nil {
				t.Errorf("rollback --keep-postgres: %v", err)
			}
		})
	}
	t.Run("a configuration that cannot be read", func(t *testing.T) {
		d, deps, opts, _, out := installedFromNeo4j(t)
		deps.Runner = unreadableConfig{d}
		if err := Rollback(context.Background(), deps, opts); err != nil {
			t.Fatalf("rollback: %v", err)
		}
		if !strings.Contains(out.String(), "restore image:  "+upstreamImage) || !strings.Contains(out.String(), "could not be read") {
			t.Errorf("rollback does not name the recorded image, or not that it could not check it:\n%s", out)
		}
	})
}

// TestRollbackBringsNeo4jsImageBack covers a graph-db service that was out of
// the project for a while and is back, its image cleaned up meanwhile: the
// restart would fail on it with the driver row already restored.
func TestRollbackBringsNeo4jsImageBack(t *testing.T) {
	const neo4jImage = "docker.io/library/neo4j:4.4.42"
	d, deps, opts, dir, _ := installedFromNeo4j(t)
	d.config = editConfig(t, composeConfigJSON(upstreamImage, "neo4j"), func(services, _ map[string]any) {
		services["graph-db"].(map[string]any)["image"] = neo4jImage
	})
	d.images = map[string]string{simTarget: "host", upstreamImage: "host"}
	err := Rollback(context.Background(), deps, opts)
	if err == nil || !strings.Contains(err.Error(), neo4jImage) || !strings.Contains(err.Error(), "nothing has been changed") {
		t.Fatalf("rollback onto a Neo4j whose image is gone: %v", err)
	}
	if strings.Contains(err.Error(), "BLOODHOUND_TAG") {
		t.Errorf("the refusal over Neo4j's image names BloodHound's tag: %v", err)
	}
	requireInstalled(t, d, dir)

	opts.KeepPostgres = true
	if err := Rollback(context.Background(), deps, opts); err != nil {
		t.Errorf("rollback --keep-postgres, which does not need Neo4j: %v", err)
	}
}

// TestRollbackSaysWhenTheImageIsOlderThanTheDatabase covers a tag set to an
// earlier release than the one that has been running: rollback goes on, since
// an install may have moved the release on itself, but says so before it asks.
func TestRollbackSaysWhenTheImageIsOlderThanTheDatabase(t *testing.T) {
	for _, schema := range []int64{newestMigration["v9.6.0"], newestMigration["v9.11.2"]} {
		t.Run(fmt.Sprint(schema), func(t *testing.T) {
			d, deps, opts, _, out := installedFromNeo4j(t)
			d.schema = schema
			opts.Yes = false
			said := false
			deps.Confirm = func(string) bool {
				said = strings.Contains(out.String(), "a newer release has already migrated")
				return true
			}
			if err := Rollback(context.Background(), deps, opts); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if want := schema != newestMigration["v9.6.0"]; said != want {
				t.Errorf("rollback said the image is older than the database: %v, want %v:\n%s", said, want, out)
			}
		})
	}
}

// TestRollbackRefusesAnotherProjectsName covers a shell whose
// COMPOSE_PROJECT_NAME is not the installed project's: docker compose then
// addresses the containers of that other project, which may be a second
// BloodHound made from the same files, whose driver row a rollback would write
// and whose containers it would replace.
func TestRollbackRefusesAnotherProjectsName(t *testing.T) {
	for _, c := range []struct {
		name   string
		refuse bool
	}{{"staging", true}, {"bh", false}, {"", false}} {
		t.Run(c.name, func(t *testing.T) {
			d, deps, opts, dir, _ := installedFromNeo4j(t)
			t.Setenv("COMPOSE_PROJECT_NAME", c.name)
			err := Rollback(context.Background(), deps, opts)
			if !c.refuse {
				if err != nil {
					t.Errorf("rollback: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("rolled back whatever project the shell names")
			}
			for _, want := range []string{"COMPOSE_PROJECT_NAME", `"staging"`, `"bh"`, "unset it", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if len(d.calls) != 0 {
				t.Errorf("rollback ran docker before it refused: %v", d.calls)
			}
			requireInstalled(t, d, dir)
		})
	}
}

// TestRollbackRefusesAHiddenProjectName covers a COMPOSE_PROJECT_NAME that the
// shell sets to nothing, which docker compose takes over the name in .env.
func TestRollbackRefusesAHiddenProjectName(t *testing.T) {
	d, deps, opts, dir, _ := installedFromNeo4j(t)
	env, err := os.OpenFile(filepath.Join(dir, ".env"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.WriteString("COMPOSE_PROJECT_NAME=bh\n")
	if closeErr := env.Close(); err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	d.config = bytes.Replace(composeConfigJSON(upstreamImage, "neo4j"), []byte(`"name":"bh"`), []byte(`"name":"directory"`), 1)
	t.Setenv("COMPOSE_PROJECT_NAME", "")
	err = Rollback(context.Background(), deps, opts)
	if err == nil || !strings.Contains(err.Error(), "COMPOSE_PROJECT_NAME") || !strings.Contains(err.Error(), "unset it") || !strings.Contains(err.Error(), "nothing has been changed") {
		t.Fatalf("rollback with the project's name hidden: %v", err)
	}
	requireInstalled(t, d, dir)
}

// TestRollbackOfARenamedProjectSaysSo covers a project that docker compose has
// another name for than when it was installed, with no COMPOSE_PROJECT_NAME in
// the shell to blame -- its directory was renamed, say. Its containers are not
// found then, which the failure used to put down to the database.
func TestRollbackOfARenamedProjectSaysSo(t *testing.T) {
	d, deps, opts, _, out := installedFromNeo4j(t)
	d.config = bytes.Replace(composeConfigJSON(upstreamImage, "neo4j"), []byte(`"name":"bh"`), []byte(`"name":"renamed"`), 1)
	deps.Runner = noContainers{d}
	err := Rollback(context.Background(), deps, opts)
	if err == nil {
		t.Fatal("rollback reports success without a database")
	}
	for _, want := range []string{`"renamed"`, `"bh"`, "COMPOSE_PROJECT_NAME=bh"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the failure does not say %q: %v", want, err)
		}
	}
	if !strings.Contains(out.String(), "renamed") {
		t.Errorf("rollback does not show the project's name now:\n%s", out)
	}
}
