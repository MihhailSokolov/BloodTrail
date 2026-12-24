// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// relocatedProject is installedProject's project in a directory of its own
// under a fresh parent, with an install's backup directory.
func relocatedProject(t *testing.T) (parent, dir string) {
	t.Helper()
	parent = t.TempDir()
	dir = filepath.Join(parent, "old")
	backups := filepath.Join(dir, ".bloodtrail", "backups", "old")
	if err := os.MkdirAll(backups, 0o755); err != nil {
		t.Fatal(err)
	}
	composeFile := filepath.Join(dir, "docker-compose.yml")
	writeFile(t, composeFile, "services: {}\n")
	installedProject(t, dir, composeFile, manifest.Manifest{InstallerVersion: "v0.3.0", Switched: true})
	return parent, dir
}

// TestRollbackAfterTheProjectMoved covers a project directory moved since the
// install (mv, with the project name pinned in .env): the manifest names paths
// that no longer exist, and rollback works on the same files where they are
// now.
func TestRollbackAfterTheProjectMoved(t *testing.T) {
	parent, oldDir := relocatedProject(t)
	newDir := filepath.Join(parent, "new")
	if err := os.Rename(oldDir, newDir); err != nil {
		t.Fatal(err)
	}
	api := okAPI(t)
	d := &simDeployment{t: t, row: "bloodtrail", rowPresent: true}
	var out bytes.Buffer
	if err := Rollback(context.Background(), simDeps(d, api, &out), rollbackOptions(filepath.Join(newDir, "docker-compose.yml"), api.URL, true)); err != nil {
		t.Fatalf("rollback: %v\n%s", err, out.String())
	}
	for _, call := range d.calls {
		if strings.Contains(call, oldDir) {
			t.Errorf("rollback addresses the directory that is gone: %s", call)
		}
	}
	if _, err := os.Stat(oldDir); !os.IsNotExist(err) {
		t.Errorf("rollback brought %s back: %v", oldDir, err)
	}
	if _, err := os.Stat(filepath.Join(newDir, "docker-compose.bloodtrail.yml")); !os.IsNotExist(err) {
		t.Errorf("the override is still there: %v", err)
	}
	if manifest.Exists(newDir) {
		t.Error("the manifest is still there")
	}
	for _, want := range []string{oldDir + ", which is gone", filepath.Join(newDir, ".bloodtrail", "backups", "old")} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("rollback does not say %q:\n%s", want, out.String())
		}
	}
}

// TestRollbackOfAnInstallThatRecordedARelativeDirectory covers the manifest
// v0.1.0 and v0.1.1 wrote when --project-dir was relative: which directory that
// was depends on where the install ran, so the one the manifest is in is taken.
func TestRollbackOfAnInstallThatRecordedARelativeDirectory(t *testing.T) {
	_, dir := relocatedProject(t)
	m, err := manifest.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	m.ProjectDir, m.OverrideFile, m.BackupDir = "bh", "bh/docker-compose.bloodtrail.yml", "bh/.bloodtrail/backups/old"
	if err := m.Save(dir); err != nil {
		t.Fatal(err)
	}
	api := okAPI(t)
	d := &simDeployment{t: t, row: "bloodtrail", rowPresent: true}
	if err := Rollback(context.Background(), simDeps(d, api, &bytes.Buffer{}), rollbackOptions(filepath.Join(dir, "docker-compose.yml"), api.URL, true)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "docker-compose.bloodtrail.yml")); !os.IsNotExist(err) || manifest.Exists(dir) {
		t.Errorf("rollback did not finish in the manifest's directory (override: %v)", err)
	}
}

// TestRollbackOfACopiedProject covers a project directory that was copied: the
// copy's manifest is about the original, which is still there, so a rollback
// run in the copy stops before it changes either.
func TestRollbackOfACopiedProject(t *testing.T) {
	parent, original := relocatedProject(t)
	duplicate := filepath.Join(parent, "copy")
	if err := os.CopyFS(duplicate, os.DirFS(original)); err != nil {
		t.Fatal(err)
	}
	fake := &dockerx.FakeRunner{}
	err := Rollback(context.Background(), Deps{Runner: fake, Out: &bytes.Buffer{}}, rollbackOptions(filepath.Join(duplicate, "docker-compose.yml"), "", false))
	if err == nil {
		t.Fatal("rollback went ahead")
	}
	for _, want := range []string{"--project-dir " + original, "nothing has been changed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}
	if len(fake.Calls) != 0 || !manifest.Exists(original) || !manifest.Exists(duplicate) {
		t.Errorf("rollback changed something before it refused; commands: %q", fake.Calls)
	}
}

// TestRollbackThroughASymbolicLink is the one directory reached by two paths,
// which is neither moved nor copied.
func TestRollbackThroughASymbolicLink(t *testing.T) {
	parent, dir := relocatedProject(t)
	link := filepath.Join(parent, "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	api := okAPI(t)
	d := &simDeployment{t: t, row: "bloodtrail", rowPresent: true}
	if err := Rollback(context.Background(), simDeps(d, api, &bytes.Buffer{}), rollbackOptions(filepath.Join(link, "docker-compose.yml"), api.URL, true)); err != nil {
		t.Fatal(err)
	}
	if manifest.Exists(dir) {
		t.Error("rollback did not finish")
	}
}

// TestRollbackWhenTheRecordedComposeFileIsGone covers a compose file renamed
// or deleted since the install. The project is what COMPOSE_FILE lists when it
// names the file's replacement; otherwise there is no project to restore, and
// rollback stops before it changes anything.
func TestRollbackWhenTheRecordedComposeFileIsGone(t *testing.T) {
	for _, c := range []struct {
		name, env, wantEnv string // wantEnv is "" when rollback refuses
	}{
		{"the entry names its replacement", "COMPOSE_FILE=compose.yml:docker-compose.bloodtrail.yml\n", "COMPOSE_FILE=compose.yml\n"},
		{"the entry still names it", "COMPOSE_FILE=docker-compose.yml:docker-compose.bloodtrail.yml\n", ""},
		{"the entry still names it, beside a file that exists", "COMPOSE_FILE=docker-compose.yml:compose.yml:docker-compose.bloodtrail.yml\n", ""},
		{"the entry names the override alone", "COMPOSE_FILE=docker-compose.bloodtrail.yml\n", ""},
		{"no entry", "A=b\n", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, dir := relocatedProject(t)
			composeFile := filepath.Join(dir, "docker-compose.yml")
			if err := os.Rename(composeFile, filepath.Join(dir, "compose.yml")); err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(dir, ".env"), c.env)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "bloodtrail", rowPresent: true}
			err := Rollback(context.Background(), simDeps(d, api, &bytes.Buffer{}), rollbackOptions(composeFile, api.URL, true))
			env, _ := os.ReadFile(filepath.Join(dir, ".env"))
			if c.wantEnv != "" {
				if err != nil {
					t.Fatal(err)
				}
				for _, call := range d.calls {
					if strings.Contains(call, composeFile) {
						t.Errorf("rollback addresses the file that is gone: %s", call)
					}
				}
				if string(env) != c.wantEnv {
					t.Errorf(".env = %q, want %q", env, c.wantEnv)
				}
				return
			}
			if err == nil {
				t.Fatal("rollback went ahead")
			}
			for _, want := range []string{composeFile, "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if len(d.calls) != 0 || string(env) != c.env || !manifest.Exists(dir) {
				t.Errorf("rollback changed something before it refused; .env = %q, commands: %q", env, d.calls)
			}
		})
	}
}

// TestRollbackRefusesAShellThatHidesTheEnvFile covers the shell settings that
// make docker compose leave the project's .env unread: the `up -d` rollback
// ends with would then resolve image tags, ports and passwords without it.
func TestRollbackRefusesAShellThatHidesTheEnvFile(t *testing.T) {
	for _, c := range []struct {
		key, value string
		refused    bool
	}{
		{"COMPOSE_DISABLE_ENV_FILE", "1", true},
		{"COMPOSE_DISABLE_ENV_FILE", "maybe", true},
		{"COMPOSE_DISABLE_ENV_FILE", "false", false},
		{"COMPOSE_ENV_FILES", "/etc/other.env", true},
		{"COMPOSE_ENV_FILES", "", false},
		// Rollback names every file with -f, which wins over this one.
		{"COMPOSE_FILE", "other.yml", false},
	} {
		t.Run(c.key+"="+c.value, func(t *testing.T) {
			_, dir := relocatedProject(t)
			t.Setenv(c.key, c.value)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "bloodtrail", rowPresent: true}
			err := Rollback(context.Background(), simDeps(d, api, &bytes.Buffer{}), rollbackOptions(filepath.Join(dir, "docker-compose.yml"), api.URL, true))
			if !c.refused {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil {
				t.Fatal("rollback went ahead")
			}
			for _, want := range []string{c.key, "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if len(d.calls) != 0 || !manifest.Exists(dir) {
				t.Errorf("rollback changed something before it refused; commands: %q", d.calls)
			}
		})
	}
}
