// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

// restartOutcome is what one rollback of an install did.
type restartOutcome struct {
	err          error
	out          string
	env          string   // the .env afterwards
	calls        []string // every command it ran
	restarted    bool     // whether it ran `up -d`
	rowRestored  bool     // whether it restored the driver row
	lineageEnded bool     // whether it ended the watermark lineage
	overrideGone bool
	manifestGone bool
	apiHits      int // requests the API of the deployment got (the wait for it after a restart)
}

// rollbackProject rolls back an install of the project whose compose file is
// composeName (by its name under the project directory, where the .env is),
// for a manifest that records the entry as created when created is set (the
// shape v0.1.0 to v0.1.2 wrote) and as the operator's own otherwise, over the
// .env given, with every plausible project scripted so that only what
// rollback does tells the outcomes apart.
func rollbackProject(t *testing.T, composeName, env string, created bool) restartOutcome {
	t.Helper()
	return rollbackProjectEndingLineage(t, composeName, env, created, nil)
}

// rollbackProjectEndingLineage is rollbackProject where ending the watermark
// lineage through the restored project fails with lineageErr, when it is not nil.
func rollbackProjectEndingLineage(t *testing.T, composeName, env string, created bool, lineageErr error) restartOutcome {
	t.Helper()
	root := t.TempDir()
	composeFile := writeProjectFile(t, root, composeName)
	override := filepath.Join(root, "docker-compose.bloodtrail.yml")
	if err := os.WriteFile(override, []byte("services: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	envPath := filepath.Join(root, ".env")
	if err := os.WriteFile(envPath, []byte(env), 0o600); err != nil {
		t.Fatal(err)
	}
	row := "pg"
	if err := (manifest.Manifest{ProjectDir: root, ComposeFile: composeFile, ProjectName: "bh", OriginalImage: upstreamImage, OriginalDriverRow: &row,
		OverrideFile: override, PGUser: "bloodhound", PGDatabase: "bloodhound", EnvComposeFileCreated: created}).Save(root); err != nil {
		t.Fatal(err)
	}
	var apiHits atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()

	restoreRow := "create table if not exists database_switch (driver text not null, primary key(driver)); delete from database_switch; insert into database_switch (driver) values ('pg')"
	fake := &dockerx.FakeRunner{Outputs: map[string][]byte{}, Errors: map[string]error{}}
	for _, files := range [][]string{{composeFile}, {composeFile, override}} {
		project := "docker compose --project-directory " + root
		for _, f := range files {
			project += " -f " + f
		}
		project += " "
		psql := project + "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
		fake.Outputs[psql+restoreRow] = []byte("INSERT 0 1\n")
		fake.Outputs[project+"up -d"] = nil
		scriptRecreatedBloodhound(fake, project)
		scriptLineageEnd(fake, psql)
		if lineageErr != nil {
			fake.Errors[psql+endLineageSQL] = lineageErr
		}
	}
	var out bytes.Buffer
	err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &out},
		Options{ComposeFile: composeFile, ProjectDir: root, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second})
	after, _ := os.ReadFile(envPath)

	res := restartOutcome{err: err, out: out.String(), env: string(after), calls: fake.Calls, apiHits: int(apiHits.Load())}
	res.manifestGone = !manifest.Exists(root)
	_, statErr := os.Stat(override)
	res.overrideGone = os.IsNotExist(statErr)
	for _, c := range fake.Calls {
		switch {
		case strings.HasSuffix(c, " up -d"):
			res.restarted = true
		case strings.HasSuffix(c, restoreRow):
			res.rowRestored = true
		case strings.HasSuffix(c, endLineageSQL):
			res.lineageEnded = true
		}
	}
	return res
}

// TestRollbackDoesNotRestartAProjectComposeLoadsFromAnotherDirectory covers
// rollback of an install whose restored project is one docker compose takes
// another project directory for than the .env's: the first file its
// COMPOSE_FILE lists (or, with no entry left, the compose file the install
// was given) is in a subdirectory. Rollback restarts with `--project-directory
// <the .env's directory>`, where relative paths in the compose files -- a
// bind mount such as ./pgdata -- resolve differently from the operator's own
// `docker compose up -d`, which is what recreated their database on an empty
// directory when install did the same. Rollback does everything else, does not
// restart, and says to.
func TestRollbackDoesNotRestartAProjectComposeLoadsFromAnotherDirectory(t *testing.T) {
	const entry = "COMPOSE_PROJECT_NAME=bh\nCOMPOSE_FILE=docker/compose.yml:docker-compose.bloodtrail.yml\n"
	for _, c := range []struct {
		name, composeName, env string
		created                bool
		want                   string // the .env afterwards
	}{
		{"an entry of the operator's own, first file in a subdirectory", "docker/compose.yml", entry, false,
			"COMPOSE_PROJECT_NAME=bh\nCOMPOSE_FILE=docker/compose.yml\n"},
		{"an entry the install created, which leaves none", "docker/compose.yml", entry, true,
			"COMPOSE_PROJECT_NAME=bh\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := rollbackProject(t, c.composeName, c.env, c.created)
			if res.err != nil {
				t.Fatalf("rollback: %v\ncalls:\n%s", res.err, strings.Join(res.calls, "\n"))
			}
			if res.restarted {
				t.Errorf("rollback restarted the project with --project-directory set to the .env's directory, where docker compose takes the compose file's:\n%s", strings.Join(res.calls, "\n"))
			}
			for what, done := range map[string]bool{
				"restore the driver row": res.rowRestored, "delete the override file": res.overrideGone,
				"end the watermark lineage": res.lineageEnded, "remove the manifest": res.manifestGone,
			} {
				if !done {
					t.Errorf("rollback did not %s", what)
				}
			}
			if res.env != c.want {
				t.Errorf(".env afterwards = %q, want %q", res.env, c.want)
			}
			for _, want := range []string{"your own `docker compose up -d`", "`docker compose restart bloodhound`", "still running", "usual"} {
				if !strings.Contains(res.out, want) {
					t.Errorf("rollback did not tell the operator (%q missing):\n%s", want, res.out)
				}
			}
			// The lineage ends while BloodTrail still runs: a rebuild it adopts
			// before the restart reads the new lineage, and a file it saves
			// then stays adoptable after the stock image's uncounted writes.
			// The operator must end the lineage again once the original image
			// runs, or delete the file.
			for _, want := range []string{
				"ended BloodTrail's snapshot file watermark lineage",
				"Once the original image is running, end the lineage again",
				"`docker compose exec app-db psql -U bloodhound -d bloodhound -c 'update bloodtrail_watermark set lineage = gen_random_uuid() where id = 1'`",
				"delete BloodTrail's snapshot file",
				"any way other than `bloodtrail install`",
			} {
				if !strings.Contains(res.out, want) {
					t.Errorf("rollback did not tell the operator what the early lineage end leaves to them (%q missing):\n%s", want, res.out)
				}
			}
			// The API of a deployment that was not restarted is the old one's.
			if res.apiHits != 0 {
				t.Errorf("rollback waited for the API (%d requests) of a deployment it did not restart", res.apiHits)
			}
			if strings.Contains(res.out, "rolled back;") || !strings.Contains(res.out, "rolled back except for the restart") {
				t.Errorf("rollback reported itself finished without saying the restart is left:\n%s", res.out)
			}
		})
	}
}

// TestRollbackThatLeavesTheRestartKeepsItsManifestWhenTheLineageCannotBeEnded
// pins that the skipped restart changes nothing about what a rollback that
// could not finish leaves behind: the manifest stays, so the rerun the error
// asks for finds the installation.
func TestRollbackThatLeavesTheRestartKeepsItsManifestWhenTheLineageCannotBeEnded(t *testing.T) {
	res := rollbackProjectEndingLineage(t, "docker/compose.yml", "COMPOSE_FILE=docker/compose.yml:docker-compose.bloodtrail.yml\n", false, errors.New("psql: error: connection to server failed"))
	if res.err == nil || !strings.Contains(res.err.Error(), "watermark lineage") || !strings.Contains(res.err.Error(), "rerun `bloodtrail rollback`") {
		t.Fatalf("want the lineage failure with the rerun hint, got %v", res.err)
	}
	if strings.Contains(res.err.Error(), "running again") {
		t.Errorf("the error claims the original image runs although rollback did not restart it: %v", res.err)
	}
	if res.manifestGone {
		t.Error("the manifest is gone, so the rerun the error asks for would not find the installation")
	}
	if res.restarted {
		t.Error("rollback restarted the project")
	}
}

// TestRollbackRestartsAProjectComposeLoadsFromTheEnvDirectory is the case the
// one above must not touch: the restored project's directory is the .env's.
func TestRollbackRestartsAProjectComposeLoadsFromTheEnvDirectory(t *testing.T) {
	for _, c := range []struct {
		name, env string
		created   bool
		want      string
	}{
		{"an entry of the operator's own", "COMPOSE_FILE=docker-compose.yml:docker-compose.bloodtrail.yml\n", false, "COMPOSE_FILE=docker-compose.yml\n"},
		{"an entry the install created", "COMPOSE_FILE=docker-compose.yml:docker-compose.bloodtrail.yml\n", true, ""},
		{"no entry at all", "COMPOSE_PROJECT_NAME=bh\n", false, "COMPOSE_PROJECT_NAME=bh\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := rollbackProject(t, "docker-compose.yml", c.env, c.created)
			if res.err != nil {
				t.Fatalf("rollback: %v\ncalls:\n%s", res.err, strings.Join(res.calls, "\n"))
			}
			if !res.restarted || !res.lineageEnded || !res.manifestGone || res.apiHits == 0 {
				t.Errorf("rollback did not finish (restarted %v, lineage ended %v, manifest gone %v, API requests %d):\n%s", res.restarted, res.lineageEnded, res.manifestGone, res.apiHits, res.out)
			}
			if res.env != c.want {
				t.Errorf(".env afterwards = %q, want %q", res.env, c.want)
			}
			if strings.Contains(res.out, "your own `docker compose up -d`") {
				t.Errorf("rollback told the operator to restart although it did:\n%s", res.out)
			}
			if strings.Contains(res.out, "end the lineage again") {
				t.Errorf("rollback asked the operator to end the lineage although it ended it after the restart:\n%s", res.out)
			}
		})
	}
}

// scriptRecreatedBloodhound scripts the bloodhound container of project (the
// "docker compose ..." prefix of the restored project) as the one a rollback
// that undoes a whole install finds: `up -d` replaces it, since the restored
// configuration names another image, so the container rollback sees after
// `up -d` is a new one and it has no restart of its own to do.
func scriptRecreatedBloodhound(fake *dockerx.FakeRunner, project string) {
	if fake.Outputs == nil {
		fake.Outputs = map[string][]byte{}
	}
	if fake.Sequences == nil {
		fake.Sequences = map[string][][]byte{}
	}
	fake.Sequences[project+"ps --format json bloodhound"] = [][]byte{[]byte(`[{"ID":"b7a1"}]`), []byte(`[{"ID":"5c02"}]`)}
	fake.Outputs["docker inspect -f {{.Id}} {{.State.StartedAt}} b7a1"] = []byte("b7a1 2026-09-01T00:00:00Z\n")
	fake.Outputs["docker inspect -f {{.Id}} {{.State.StartedAt}} 5c02"] = []byte("5c02 2026-09-02T00:00:00Z\n")
}

// TestRollbackRestartsTheBloodhoundContainerUpLeftRunning covers rollback of
// an install that failed once BloodHound's migrator had run. The migrator
// ends with PUT /graph-db/switch/pg, which writes the database_switch row and
// also switches the running server onto PostgreSQL in memory (upstream's
// SwitchPostgreSQL calls graphDBSwitch.Switch); the row itself is read only
// at boot. The install then fails a check -- here Neo4j kept growing during
// the migration -- before it writes its override, so the restored
// configuration of the bloodhound service is exactly what is running, and
// `up -d` leaves the container alone: the server would go on serving, and
// ingesting into, the half-migrated PostgreSQL graph while rollback reported
// success, and boot on Neo4j at its next restart, losing what came in
// between. Rollback has to restart a container `up -d` left running -- after
// `up -d`, and before it ends the watermark lineage and waits for the API.
func TestRollbackRestartsTheBloodhoundContainerUpLeftRunning(t *testing.T) {
	dir, composeFile := setupProject(t)
	image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
	// Neo4j holds 10|20 after the migration, PostgreSQL only 10|0: the
	// install fails after the migrator has switched the live driver.
	fake := migrationFake(dir, composeFile, image, "10", "20", "10|0", "", "")
	if err := runMigrationInstall(t, dir, composeFile, image, fake); err == nil || !strings.Contains(err.Error(), "rollback") {
		t.Fatalf("expected the install to fail with the rollback hint, got %v", err)
	}
	if !manifest.Exists(dir) {
		t.Fatal("the failed install left no manifest")
	}

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer api.Close()
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	psql := base + "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	rb := &dockerx.FakeRunner{Outputs: map[string][]byte{
		psql + "delete from database_switch": nil,
		base + "up -d":                       nil,
		base + "restart bloodhound":          nil,
	}}
	// The same container before and after `up -d`: nothing about the
	// service's configuration changed.
	scriptContainerEpoch(rb, base)
	scriptLineageEnd(rb, psql)
	var out bytes.Buffer
	if err := Rollback(context.Background(), Deps{Runner: rb, HTTP: api.Client(), Out: &out},
		Options{ComposeFile: composeFile, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second}); err != nil {
		t.Fatalf("rollback failed: %v\n%s", err, out.String())
	}
	up, restart, lineage := callIndex(rb, base+"up -d"), callIndex(rb, base+"restart bloodhound"), callIndex(rb, psql+endLineageSQL)
	if restart == -1 {
		t.Fatalf("rollback reported success but never restarted the bloodhound service, whose running server the migrator switched onto PostgreSQL; "+
			"`up -d` alone leaves an unchanged container running.\noutput:\n%s\ncalls:\n%s", out.String(), strings.Join(rb.Calls, "\n"))
	}
	if restart < up || lineage < restart {
		t.Fatalf("the restart must follow `up -d` and come before the lineage ends (up %d, restart %d, lineage %d):\n%s", up, restart, lineage, strings.Join(rb.Calls, "\n"))
	}
	if !strings.Contains(out.String(), "restarting") {
		t.Errorf("rollback did not say why it restarted the service:\n%s", out.String())
	}
	if manifest.Exists(dir) {
		t.Error("the rollback did not finish")
	}
}

// TestRollbackDoesNotRestartAContainerUpReplaced is the ordinary rollback of a
// whole install: `up -d` recreates the bloodhound container onto the original
// image, which boots on the restored driver setting by itself.
func TestRollbackDoesNotRestartAContainerUpReplaced(t *testing.T) {
	dir, composeFile, fake, api := rollbackFixture(t)
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	if err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}},
		Options{ComposeFile: composeFile, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	if fake.Called(base + "restart") {
		t.Fatalf("rollback restarted a container `up -d` had just recreated:\n%s", strings.Join(fake.Calls, "\n"))
	}
}

// TestRollbackRestartsWhenItCannotTellTheContainerWasReplaced pins the fail
// closed half: a container whose identity cannot be read before `up -d` may
// be the one the migrator switched, and restarting the original image costs
// only a boot.
func TestRollbackRestartsWhenItCannotTellTheContainerWasReplaced(t *testing.T) {
	dir, composeFile, fake, api := rollbackFixture(t)
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	delete(fake.Sequences, base+"ps --format json bloodhound")
	fake.Errors = map[string]error{base + "ps --format json bloodhound": errors.New("Cannot connect to the Docker daemon")}
	fake.Outputs[base+"restart bloodhound"] = nil
	if err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}},
		Options{ComposeFile: composeFile, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	if !fake.Called(base + "restart bloodhound") {
		t.Fatalf("rollback did not restart a container it could not tell apart from the one before `up -d`:\n%s", strings.Join(fake.Calls, "\n"))
	}
}

// TestRollbackSaysWhatIsRestoredWhenTheRestartOfTheServiceFails pins that a
// failed restart is reported like a failed `up -d`: what is already
// restored, how to finish, the manifest kept, and the lineage ended anyway,
// since the original image may be running.
func TestRollbackSaysWhatIsRestoredWhenTheRestartOfTheServiceFails(t *testing.T) {
	dir, composeFile, fake, api := rollbackFixture(t)
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	delete(fake.Sequences, base+"ps --format json bloodhound")
	scriptContainerEpoch(fake, base)
	fake.Errors = map[string]error{base + "restart bloodhound": errors.New("container is marked for removal")}
	err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}},
		Options{ComposeFile: composeFile, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second})
	if err == nil || !strings.Contains(err.Error(), "container is marked for removal") || !strings.Contains(err.Error(), "already restored") ||
		!strings.Contains(err.Error(), "rerun `bloodtrail rollback`") {
		t.Fatalf("expected the restart failure with what is restored and the rerun hint, got %v", err)
	}
	if !manifest.Exists(dir) {
		t.Fatal("the manifest must survive a failed restart so the rerun finds the installation")
	}
	if callIndex(fake, base+"exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "+endLineageSQL) < callIndex(fake, base+"restart bloodhound") {
		t.Fatalf("the lineage was not ended after the failed restart:\n%s", strings.Join(fake.Calls, "\n"))
	}
}

// TestRollbackDoesNotRestartAServiceUpStarted covers a bloodhound service
// with no running container when rollback reaches `up -d` (stopped, or never
// started): `up -d` starts it, and a container that starts now reads the
// restored driver setting at its boot, so there is nothing to restart.
func TestRollbackDoesNotRestartAServiceUpStarted(t *testing.T) {
	dir, composeFile, fake, api := rollbackFixture(t)
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	fake.Sequences[base+"ps --format json bloodhound"] = [][]byte{[]byte("[]\n")}
	if err := Rollback(context.Background(), Deps{Runner: fake, HTTP: api.Client(), Out: &bytes.Buffer{}},
		Options{ComposeFile: composeFile, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second}); err != nil {
		t.Fatal(err)
	}
	if fake.Called(base + "restart") {
		t.Fatalf("rollback restarted a container `up -d` had just started:\n%s", strings.Join(fake.Calls, "\n"))
	}
	if callIndex(fake, base+"up -d") == -1 || manifest.Exists(dir) {
		t.Fatalf("the rollback did not finish:\n%s", strings.Join(fake.Calls, "\n"))
	}
}
