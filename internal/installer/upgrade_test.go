// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
	"github.com/MihhailSokolov/BloodTrail/internal/toolapi"
)

// keepPostgresRowSQL is the statement `rollback --keep-postgres` writes the
// driver row with.
const keepPostgresRowSQL = "create table if not exists database_switch (driver text not null, primary key(driver)); delete from database_switch; insert into database_switch (driver) values ('pg')"

// readRowSQL and watermarkSQL are the reads the --keep-postgres check runs.
const (
	readRowSQL          = "select driver from database_switch limit 1"
	watermarkSQL        = "select to_regclass('bloodtrail_watermark') is not null"
	migrationPendingSQL = "select count(*) from bloodtrail_migration"
)

// installedProject saves the state a completed install from Neo4j leaves --
// the override, the COMPOSE_FILE entry it created and a manifest whose
// original driver row was absent (bhe_graph_driver=neo4j) -- with the
// manifest m, whose paths it fills in. It returns the project's compose
// prefix as it stands (with the override) and as rollback restores it.
func installedProject(t *testing.T, dir, composeFile string, m manifest.Manifest) (installed, restored string) {
	t.Helper()
	override := filepath.Join(dir, "docker-compose.bloodtrail.yml")
	if err := os.WriteFile(override, []byte("services:\n  bloodhound:\n    image: ghcr.io/mihhailsokolov/bloodtrail:v9.9.0-bt0.2.2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("BLOODHOUND_TAG=9.9.0\nCOMPOSE_FILE=docker-compose.yml:docker-compose.bloodtrail.yml\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	m.ProjectDir, m.ComposeFile, m.ProjectName, m.OriginalImage, m.OverrideFile = dir, composeFile, "bh", upstreamImage, override
	m.PGUser, m.PGDatabase, m.BackupDir = "bloodhound", "bloodhound", filepath.Join(dir, ".bloodtrail", "backups", "old")
	m.EnvComposeFileCreated, m.EnvComposeFileWritten = true, []string{"docker-compose.yml", "docker-compose.bloodtrail.yml"}
	if err := m.Save(dir); err != nil {
		t.Fatal(err)
	}
	restored = "docker compose --project-directory " + dir + " -f " + composeFile + " "
	return restored + "-f " + override + " ", restored
}

// keepPostgresFake scripts a --keep-postgres rollback of installedProject's
// project whose driver row reads row: the row write, the restart (a container
// `up -d` replaces) and the lineage end.
func keepPostgresFake(installed, restored, row string) *dockerx.FakeRunner {
	psql := "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{
		installed + psql + readRowSQL:         []byte(row + "\n"),
		installed + psql + keepPostgresRowSQL: []byte("INSERT 0 1\n"),
		restored + "up -d":                    nil,
	}}
	scriptLineageEnd(fake, restored+psql)
	scriptRecreatedBloodhound(fake, restored)
	return fake
}

func rollbackOptions(composeFile, apiURL string, keep bool) Options {
	return Options{ComposeFile: composeFile, Yes: true, APIURL: apiURL, VerifyTimeout: time.Second, KeepPostgres: keep}
}

// TestUpgradeKeepsThePostgresGraph is the documented way to move an
// installed deployment to a newer BloodTrail release (which every v0.2.x
// operator needs for BloodHound v9.10.x, since v0.2.x publishes no v9.10
// image): `rollback --keep-postgres`, then the normal BloodHound upgrade,
// then `install`. A plain rollback of an install that started on Neo4j sends
// the deployment back to the pre-install Neo4j graph, and the reinstall then
// refuses the PostgreSQL graph -- which holds everything ingested while
// BloodTrail ran -- as a stale migration, naming --replace-postgres-graph,
// which truncates it. --keep-postgres instead brings the original image back
// on that PostgreSQL graph, so the reinstall finds the deployment on pg and
// needs no migration.
func TestUpgradeKeepsThePostgresGraph(t *testing.T) {
	dir, composeFile := setupProject(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"data":{}}`)) }))
	defer api.Close()

	// A v0.2.2 install from Neo4j, which records neither whether it touched
	// the PostgreSQL graph nor that it switched; the row says it did.
	installed, base := installedProject(t, dir, composeFile, manifest.Manifest{InstallerVersion: "v0.2.2"})
	rb := keepPostgresFake(installed, base, "bloodtrail")
	var out bytes.Buffer
	if err := Rollback(context.Background(), Deps{Runner: rb, HTTP: api.Client(), Out: &out}, rollbackOptions(composeFile, api.URL, true)); err != nil {
		t.Fatalf("rollback --keep-postgres: %v\n%s", err, out.String())
	}
	psql := "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	if !rb.Called(installed + psql + keepPostgresRowSQL) {
		t.Fatalf("rollback --keep-postgres did not write the driver row as pg:\n%s", strings.Join(rb.Calls, "\n"))
	}
	if rb.Called(installed + psql + "delete from database_switch") {
		t.Fatalf("rollback --keep-postgres restored the pre-install driver row:\n%s", strings.Join(rb.Calls, "\n"))
	}
	if manifest.Exists(dir) {
		t.Fatal("rollback --keep-postgres left the manifest, so the reinstall would refuse")
	}
	if _, err := os.Stat(filepath.Join(dir, "docker-compose.bloodtrail.yml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the override is still there: %v", err)
	}
	if env, _ := os.ReadFile(filepath.Join(dir, ".env")); string(env) != "BLOODHOUND_TAG=9.9.0\n" {
		t.Fatalf(".env = %q", env)
	}
	for _, want := range []string{"restore driver: pg", "bloodtrail install"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("rollback --keep-postgres did not say %q:\n%s", want, out.String())
		}
	}

	// The operator upgrades BloodHound (BLOODHOUND_TAG, pull, up -d) and
	// installs the new release. The stock image is on the PostgreSQL graph
	// (the row reads pg, over the service's bhe_graph_driver=neo4j), which
	// holds 100 nodes; Neo4j still holds the pre-install graph.
	image := "ghcr.io/mihhailsokolov/bloodtrail:v9.10.1-bt0.3.0"
	overridePath := filepath.Join(dir, "docker-compose.bloodtrail.yml")
	in := scriptPGInstall(&dockerx.FakeRunner{}, base, overridePath, image)
	in.Outputs[base+"config --format json"] = composeConfigJSON(upstreamImage, "neo4j")
	in.Prefixes[base+psql+"select (select count(*) from node)"] = []byte("100|200\n")
	deps := Deps{Runner: in, HTTP: api.Client(), Out: &bytes.Buffer{},
		NewToolAPITransport: func(string) toolapi.Transport { t.Fatal("the reinstall must not migrate"); return nil }}
	opts := Options{ComposeFile: composeFile, Image: image, APIURL: api.URL, Yes: true, MigrationTimeout: time.Second, VerifyTimeout: time.Second,
		Now: func() time.Time { return time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC) }}
	if err := Install(context.Background(), deps, opts); err != nil {
		t.Fatalf("the reinstall onto the kept PostgreSQL graph failed: %v", err)
	}
	if in.Called(base + psql + "truncate") {
		t.Fatalf("the reinstall truncated the PostgreSQL graph:\n%s", strings.Join(in.Calls, "\n"))
	}
	if in.Called(base + "exec -T -e NEO4J_PASSWORD graph-db") {
		t.Fatalf("the reinstall onto PostgreSQL counted Neo4j:\n%s", strings.Join(in.Calls, "\n"))
	}
	if !in.Called(base + psql + setRowSQL) {
		t.Fatalf("the reinstall did not switch the driver row to bloodtrail:\n%s", strings.Join(in.Calls, "\n"))
	}
	if lineage, up := callIndex(in, base+psql+endLineageSQL), callIndex(in, base+"-f "+overridePath+" up -d"); lineage == -1 || lineage > up {
		t.Fatalf("the reinstall must end the watermark lineage before BloodTrail starts:\n%s", strings.Join(in.Calls, "\n"))
	}
	// The new install's own rollback goes back to PostgreSQL, the graph it
	// started from.
	m, err := manifest.Load(dir)
	if err != nil || m.OriginalDriverRow == nil || *m.OriginalDriverRow != "pg" {
		t.Fatalf("the reinstall's manifest = %+v, %v; want the original driver row pg", m, err)
	}
	if override, _ := os.ReadFile(overridePath); !strings.Contains(string(override), "image: "+image) {
		t.Fatalf("override = %q", override)
	}
}

// TestRollbackKeepPostgresRefusesAGraphThatMayBePartial pins that
// --keep-postgres keeps only a PostgreSQL graph BloodTrail has kept: an
// install that migrated, or may have, and never switched the deployment to
// BloodTrail may have left part of a migration there, and bringing the stock
// image back on it is the half-migrated graph rollback exists to undo. It
// refuses before changing anything, and names the plain rollback.
func TestRollbackKeepPostgresRefusesAGraphThatMayBePartial(t *testing.T) {
	yes := true
	for _, c := range []struct {
		name string
		m    manifest.Manifest
		row  string
	}{
		{"an earlier install's manifest, with the migrator's row", manifest.Manifest{InstallerVersion: "v0.2.2"}, "pg"},
		{"an earlier install's manifest, with no row", manifest.Manifest{InstallerVersion: "v0.2.2"}, ""},
		{"an install that migrated and stopped", manifest.Manifest{PostgresGraphChanged: &yes}, "pg"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			installed, base := installedProject(t, dir, composeFile, c.m)
			fake := keepPostgresFake(installed, base, c.row)
			err := Rollback(context.Background(), Deps{Runner: fake, Out: &bytes.Buffer{}}, rollbackOptions(composeFile, "http://127.0.0.1:1", true))
			if err == nil || !strings.Contains(err.Error(), "only part of a migration") || !strings.Contains(err.Error(), "without --keep-postgres") ||
				!strings.Contains(err.Error(), "nothing has been changed") {
				t.Fatalf("expected a refusal naming the plain rollback, got %v", err)
			}
			for _, call := range fake.Calls {
				if !strings.HasSuffix(call, readRowSQL) {
					t.Fatalf("a refused --keep-postgres rollback ran %q:\n%s", call, strings.Join(fake.Calls, "\n"))
				}
			}
			if !manifest.Exists(dir) {
				t.Fatal("a refused rollback removed the manifest")
			}
			if m, _ := manifest.Load(dir); m.KeepPostgres {
				t.Fatal("a refused --keep-postgres rollback recorded itself as started")
			}
		})
	}
}

// TestRollbackKeepPostgresAcceptsAnInstallThatSwitched pins the record a new
// install keeps of having switched the deployment: a row changed since --
// through the tool API's /graph-db/switch/pg, say -- does not make the
// PostgreSQL graph BloodTrail kept any less complete.
func TestRollbackKeepPostgresAcceptsAnInstallThatSwitched(t *testing.T) {
	dir, composeFile := setupProject(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer api.Close()
	yes := true
	installed, base := installedProject(t, dir, composeFile, manifest.Manifest{PostgresGraphChanged: &yes, Switched: true})
	fake := keepPostgresFake(installed, base, "pg")
	if err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}}, rollbackOptions(composeFile, api.URL, true)); err != nil {
		t.Fatalf("rollback --keep-postgres of an install that switched: %v", err)
	}
	if manifest.Exists(dir) {
		t.Fatal("the rollback did not finish")
	}
}

// TestRollbackKeepPostgresKeepsTheGraphAPlainRollbackLeft covers the
// operator who rolled back the plain way to upgrade: the deployment went back
// to its Neo4j graph, and the reinstall refused the PostgreSQL graph BloodTrail
// had kept. That refusal points to --keep-postgres, so --keep-postgres has to
// work on the manifest the refused install saved: it never touched the
// PostgreSQL graph, which BloodTrail's watermark table shows BloodTrail ran
// against. A graph BloodTrail never ran against, or an empty one, is not
// kept.
func TestRollbackKeepPostgresKeepsTheGraphAPlainRollbackLeft(t *testing.T) {
	psql := "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	for _, c := range []struct {
		name, watermark, counts, pending string
		ok                               bool
	}{
		{"the graph BloodTrail kept", "t", "100|200", "0", true},
		{"a graph BloodTrail never ran against", "f", "100|200", "0", false},
		{"an empty graph", "t", "0|0", "0", false},
		{"a graph a migration left unfinished", "t", "100|200", "1", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
			defer api.Close()
			no := false
			// The refused install wrote no override and no entry yet.
			m := manifest.Manifest{ProjectDir: dir, ComposeFile: composeFile, ProjectName: "bh", OriginalImage: upstreamImage,
				OverrideFile: filepath.Join(dir, "docker-compose.bloodtrail.yml"), PGUser: "bloodhound", PGDatabase: "bloodhound",
				EnvComposeFileCreated: true, EnvComposeFileWritten: []string{"docker-compose.yml", "docker-compose.bloodtrail.yml"},
				PostgresGraphChanged: &no}
			if err := m.Save(dir); err != nil {
				t.Fatal(err)
			}
			base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
			fake := keepPostgresFake(base, base, "")
			fake.Outputs[base+psql+watermarkSQL] = []byte(c.watermark + "\n")
			fake.Outputs[base+psql+migrationPendingSQL] = []byte(c.pending + "\n")
			fake.Prefixes = map[string][]byte{base + psql + "select (select count(*) from node)": []byte(c.counts + "\n")}
			// The stock image runs on Neo4j, and the restored configuration
			// is the one it runs: `up -d` leaves it, and only the restart
			// puts it on the PostgreSQL graph.
			delete(fake.Sequences, base+"ps --format json bloodhound")
			scriptContainerEpoch(fake, base)
			fake.Outputs[base+"restart bloodhound"] = nil
			err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}}, rollbackOptions(composeFile, api.URL, true))
			if !c.ok {
				if err == nil || !strings.Contains(err.Error(), "without --keep-postgres") || fake.Called(base+psql+keepPostgresRowSQL) {
					t.Fatalf("expected a refusal before the row write, got %v:\n%s", err, strings.Join(fake.Calls, "\n"))
				}
				return
			}
			if err != nil {
				t.Fatalf("rollback --keep-postgres after a refused reinstall: %v\n%s", err, strings.Join(fake.Calls, "\n"))
			}
			if !fake.Called(base+psql+keepPostgresRowSQL) || !fake.Called(base+"restart bloodhound") {
				t.Fatalf("the row must be written as pg and the stock image restarted onto it:\n%s", strings.Join(fake.Calls, "\n"))
			}
		})
	}
}

// TestRollbackKeepPostgresFinishesOnARerun pins that a --keep-postgres
// rollback whose restart failed can be rerun: the row it wrote reads pg, which
// is what a migrator's switch after a failed install looks like too, so the
// manifest records that the --keep-postgres rollback has started, before it
// changes anything.
func TestRollbackKeepPostgresFinishesOnARerun(t *testing.T) {
	dir, composeFile := setupProject(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer api.Close()
	installed, base := installedProject(t, dir, composeFile, manifest.Manifest{InstallerVersion: "v0.2.2"})
	fake := keepPostgresFake(installed, base, "bloodtrail")
	fake.Errors = map[string]error{base + "up -d": errors.New("port is already allocated")}
	opts := rollbackOptions(composeFile, api.URL, true)
	if err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}}, opts); err == nil {
		t.Fatal("the rollback whose restart failed reported success")
	}
	m, err := manifest.Load(dir)
	if err != nil || !m.KeepPostgres {
		t.Fatalf("the manifest does not record the --keep-postgres rollback under way: %+v, %v", m, err)
	}

	// The override is gone, so the rerun addresses the restored project, and
	// the row reads pg.
	rerun := keepPostgresFake(base, base, "pg")
	if err := Rollback(context.Background(), Deps{Runner: rerun, HTTP: api.Client(), Out: &bytes.Buffer{}}, opts); err != nil {
		t.Fatalf("the rerun refused or failed: %v", err)
	}
	if manifest.Exists(dir) {
		t.Fatal("the rerun did not finish")
	}
}

// TestRollbackNamesItsOwnRerun pins the command a failed rollback says to
// rerun, at every step that can fail after it has started changing things: the
// one that finishes this rollback. A --keep-postgres rollback finished without
// the flag would send the deployment back to the graph from before the install.
func TestRollbackNamesItsOwnRerun(t *testing.T) {
	psql := "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	for _, keep := range []bool{true, false} {
		rowSQL, want := "delete from database_switch", "rerun `bloodtrail rollback`"
		if keep {
			rowSQL, want = keepPostgresRowSQL, "rerun `bloodtrail rollback --keep-postgres`"
		}
		for _, c := range []struct {
			name string
			fail func(installed, restored string) string
		}{
			{"the driver row", func(installed, _ string) string { return installed + psql + rowSQL }},
			{"the restart", func(_, restored string) string { return restored + "up -d" }},
			{"the lineage", func(_, restored string) string { return restored + psql + endLineageSQL }},
			{"the API", nil},
			{"the override file", nil},
		} {
			t.Run(fmt.Sprintf("%s, keep %v", c.name, keep), func(t *testing.T) {
				dir, composeFile := setupProject(t)
				api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
				defer api.Close()
				installed, restored := installedProject(t, dir, composeFile, manifest.Manifest{InstallerVersion: "v0.3.0", Switched: true})
				fake := keepPostgresFake(installed, restored, "bloodtrail")
				fake.Outputs[installed+psql+"delete from database_switch"] = nil
				if c.fail != nil {
					fake.Errors = map[string]error{c.fail(installed, restored): errors.New("connection refused")}
				}
				if c.name == "the override file" {
					// A directory with something in it cannot be removed as a file.
					// It is no compose file either, so every command goes without it.
					override := filepath.Join(dir, "docker-compose.bloodtrail.yml")
					if err := errors.Join(os.Remove(override), os.MkdirAll(filepath.Join(override, "x"), 0o755)); err != nil {
						t.Fatal(err)
					}
					for key, output := range fake.Outputs {
						if rest, ok := strings.CutPrefix(key, installed); ok {
							fake.Outputs[restored+rest] = output
						}
					}
				}
				opts := rollbackOptions(composeFile, api.URL, keep)
				opts.VerifyTimeout = 10 * time.Millisecond
				err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}}, opts)
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("want %q in the error, got %v", want, err)
				}
			})
		}
	}
}

// TestRollbackNamesItsOwnRerunForAnEnvItCannotRestore is the same for the
// .env rollback cannot tell how to restore, which stops it at the start.
func TestRollbackNamesItsOwnRerunForAnEnvItCannotRestore(t *testing.T) {
	dir, composeFile := setupProject(t)
	installedProject(t, dir, composeFile, manifest.Manifest{InstallerVersion: "v0.1.1"})
	m, err := manifest.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	m.EnvComposeFileWritten = nil // as the installs of v0.1.0 to v0.1.2 left it
	if err := m.Save(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("COMPOSE_FILE=docker-compose.yml\nCOMPOSE_FILE=docker-compose.yml\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = Rollback(context.Background(), Deps{Runner: &dockerx.FakeRunner{}, Out: &bytes.Buffer{}}, rollbackOptions(composeFile, "", true))
	if err == nil || !strings.Contains(err.Error(), "rerun `bloodtrail rollback --keep-postgres`") {
		t.Errorf("want the rerun with its flag, got %v", err)
	}
}

// TestPlainRollbackAfterAKeepPostgresOneSaysWhatItDoes covers a plain rollback
// run where a --keep-postgres one stopped: it goes ahead, and says first that
// it leaves the graph the other was keeping.
func TestPlainRollbackAfterAKeepPostgresOneSaysWhatItDoes(t *testing.T) {
	for _, started := range []bool{true, false} {
		t.Run(fmt.Sprintf("started %v", started), func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			installedProject(t, dir, composeFile, manifest.Manifest{InstallerVersion: "v0.3.0", Switched: true, KeepPostgres: started})
			d := &simDeployment{t: t, row: "pg", rowPresent: true}
			var out bytes.Buffer
			if err := Rollback(context.Background(), simDeps(d, api, &out), rollbackOptions(composeFile, api.URL, false)); err != nil {
				t.Fatal(err)
			}
			if d.rowPresent {
				t.Errorf("the plain rollback left the row %q", d.row)
			}
			if first, _, _ := strings.Cut(out.String(), "\n"); strings.Contains(first, "--keep-postgres") != started {
				t.Errorf("the first line is %q; want it to name --keep-postgres: %v", first, started)
			}
		})
	}
}

// TestInstallPointsToKeepPostgresWhenBloodTrailKeptTheGraph pins the refusal
// a reinstall after a plain rollback meets. When BloodTrail's watermark table
// says BloodTrail ran against the PostgreSQL graph and no migration into it
// is recorded as unfinished, the refusal points to --keep-postgres as well as
// to --replace-postgres-graph, which would discard the graph, and says what
// that check cannot rule out. A recorded unfinished migration gets only the
// replacement; a check that could not be made says so and names both; a
// graph BloodTrail never ran against gets the refusal as before.
func TestInstallPointsToKeepPostgresWhenBloodTrailKeptTheGraph(t *testing.T) {
	for _, c := range []struct {
		name, watermark, pending string
		keep                     bool
		want                     string
	}{
		{"the graph BloodTrail kept", "t", "0", true, "cannot tell"},
		{"a graph a migration left unfinished", "t", "1", false, "did not complete"},
		{"a graph BloodTrail never ran against", "f", "", false, "from an earlier migration or install"},
		{"a check that fails", "error", "", true, "could not be checked"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
			base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
			psql := base + "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
			fake := migrationFake(dir, composeFile, image, "10", "20", "100|200", "", "")
			delete(fake.Sequences, psql+"select (select count(*) from node)")
			if c.watermark == "error" {
				fake.Errors = map[string]error{psql + watermarkSQL: errors.New("psql: error: connection to server failed")}
			} else {
				fake.Outputs[psql+watermarkSQL] = []byte(c.watermark + "\n")
			}
			if c.pending != "" {
				fake.Outputs[psql+migrationPendingSQL] = []byte(c.pending + "\n")
			}
			err := runMigrationInstall(t, dir, composeFile, image, fake)
			if err == nil || !strings.Contains(err.Error(), "refusing") || !strings.Contains(err.Error(), "--replace-postgres-graph") || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("expected the refusal saying %q, got %v", c.want, err)
			}
			if got := strings.Contains(err.Error(), "rollback --keep-postgres"); got != c.keep {
				t.Fatalf("the refusal names --keep-postgres: %v, want %v:\n%v", got, c.keep, err)
			}
			if strings.Contains(err.Error(), "very likely") {
				t.Fatalf("the refusal claims more than the check proves:\n%v", err)
			}
			if fake.Called(psql+"truncate") || fake.Called(psql+markMigrationSQL) {
				t.Fatal("the refused install touched the PostgreSQL graph")
			}
			// What the refused install recorded is what lets --keep-postgres
			// keep the graph afterwards.
			m, err := manifest.Load(dir)
			if err != nil || m.PostgresGraphChanged == nil || *m.PostgresGraphChanged {
				t.Fatalf("the refused install's manifest must record that it never touched the PostgreSQL graph: %+v, %v", m, err)
			}
		})
	}
}

// TestInstallRecordsWhatItDidToThePostgresGraph pins the two records
// --keep-postgres goes by: the manifest says the PostgreSQL graph was touched
// before the migration starts, and that the install switched the deployment
// once the driver row names BloodTrail.
func TestInstallRecordsWhatItDidToThePostgresGraph(t *testing.T) {
	dir, composeFile := setupProject(t)
	image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	psql := base + "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	overridePath := filepath.Join(dir, "docker-compose.bloodtrail.yml")
	fake := migrationFake(dir, composeFile, image, "10", "20", "10|20", "", "")
	fake.Outputs[psql+setRowSQL] = []byte("INSERT 0 1\n")
	fake.Outputs[base+"-f "+overridePath+" up -d"] = nil
	scriptLineageEnd(fake, psql)
	scriptRunningBloodhound(fake, base+"-f "+overridePath+" ", "BloodTrail driver active version=test\n", "bloodtrail")

	var changedAtMigration *bool
	markedAtMigration := false
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "PUT /pg-migration/neo-to-pg":
			if m, err := manifest.Load(dir); err == nil {
				changedAtMigration = m.PostgresGraphChanged
			}
			markedAtMigration = fake.Called(psql + markMigrationSQL)
		case "PUT /graph-db/switch/pg":
		case "GET /pg-migration/status":
			_, _ = w.Write([]byte(`{"state":"idle"}`))
		}
	}))
	defer tool.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"data":{}}`)) }))
	defer api.Close()
	deps := Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{},
		NewToolAPITransport: func(string) toolapi.Transport { return rewriteTransport{base: tool.URL, client: tool.Client()} }}
	opts := Options{ComposeFile: composeFile, Image: image, APIURL: api.URL, Yes: true, MigrationTimeout: time.Second, VerifyTimeout: time.Second,
		Now: func() time.Time { return time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC) }}
	if err := Install(context.Background(), deps, opts); err != nil {
		t.Fatalf("install: %v", err)
	}
	if changedAtMigration == nil || !*changedAtMigration {
		t.Fatalf("the manifest did not record that the PostgreSQL graph was being changed when the migration started: %v", changedAtMigration)
	}
	if m, err := manifest.Load(dir); err != nil || !m.Switched {
		t.Fatalf("the manifest does not record the switch: %+v, %v", m, err)
	}
	// The marker in PostgreSQL, which outlives the manifest: written before
	// the migration starts, and removed in the statement that switches the
	// row, not before.
	if !markedAtMigration {
		t.Fatalf("the migration started before PostgreSQL recorded it:\n%s", strings.Join(fake.Calls, "\n"))
	}
	if !fake.Called(psql + setRowEndingMigrationSQL) {
		t.Fatalf("the switch did not end the migration marker in the same statement:\n%s", strings.Join(fake.Calls, "\n"))
	}
}

// TestRollbackKeepPostgresThatLeavesTheRestartSaysSo pins the closing line of
// a --keep-postgres rollback that left the restart to the operator (the
// restored project loads from another directory): the deployment is not yet
// on the PostgreSQL graph, and saying it runs there would be false until the
// operator has restarted it.
func TestRollbackKeepPostgresThatLeavesTheRestartSaysSo(t *testing.T) {
	root := t.TempDir()
	composeFile := writeProjectFile(t, root, "docker/compose.yml")
	override := filepath.Join(root, "docker-compose.bloodtrail.yml")
	if err := os.WriteFile(override, []byte("services: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".env"), []byte("COMPOSE_FILE=docker/compose.yml:docker-compose.bloodtrail.yml\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (manifest.Manifest{ProjectDir: root, ComposeFile: composeFile, ProjectName: "bh", OriginalImage: upstreamImage,
		OverrideFile: override, PGUser: "bloodhound", PGDatabase: "bloodhound", Switched: true}).Save(root); err != nil {
		t.Fatal(err)
	}
	installed := "docker compose --project-directory " + root + " -f " + composeFile + " -f " + override + " "
	restored := "docker compose --project-directory " + root + " -f " + composeFile + " "
	fake := keepPostgresFake(installed, restored, "bloodtrail")
	var out bytes.Buffer
	if err := Rollback(context.Background(), Deps{Runner: fake, Out: &out},
		Options{ComposeFile: composeFile, ProjectDir: root, Yes: true, VerifyTimeout: time.Second, KeepPostgres: true}); err != nil {
		t.Fatalf("rollback --keep-postgres: %v\n%s", err, out.String())
	}
	if fake.Called(restored + "up -d") {
		t.Fatalf("rollback restarted a project that loads from another directory:\n%s", strings.Join(fake.Calls, "\n"))
	}
	if strings.Contains(out.String(), "    the original image runs on the PostgreSQL graph") {
		t.Errorf("rollback says the original image runs on the PostgreSQL graph before anyone restarted it:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "once you have restarted it") {
		t.Errorf("rollback does not say the PostgreSQL graph takes the operator's restart:\n%s", out.String())
	}
}
