// SPDX-License-Identifier: Apache-2.0

package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSaveLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	row := "neo4j"
	m := Manifest{
		InstallerVersion:  "0.1.0",
		InstalledAt:       "2026-09-02T12:00:00Z",
		ComposeFile:       filepath.Join(dir, "docker-compose.yml"),
		ProjectDir:        dir,
		ProjectName:       "bloodhound",
		OriginalImage:     "docker.io/specterops/bloodhound:v9.6.0",
		OriginalDriverRow: &row,
		BackupDir:         filepath.Join(dir, ".bloodtrail", "backups", "20260902T120000Z"),
		OverrideFile:      filepath.Join(dir, "docker-compose.bloodtrail.yml"),
		TargetImage:       "ghcr.io/mihhailsokolov/bloodtrail:v9.6.0-bt0.1.0",
		UpstreamTag:       "v9.6.0",
		PGUser:            "bloodhound",
		PGDatabase:        "bloodhound",

		EnvComposeFileCreated: true,
		EnvComposeFileWritten: []string{"docker-compose.yml", "docker-compose.bloodtrail.yml"},
		PostgresGraphChanged:  new(bool),
		Switched:              true,
		KeepPostgres:          true,
	}
	if Exists(dir) {
		t.Fatal("manifest should not exist yet")
	}
	if err := m.Save(dir); err != nil {
		t.Fatalf("save: %v", err)
	}
	if !Exists(dir) {
		t.Fatal("manifest should exist after save")
	}
	got, err := Load(dir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, m)
	}
}

func TestLoadMissing(t *testing.T) {
	if _, err := Load(t.TempDir()); err == nil {
		t.Fatal("expected error for missing manifest")
	}
}

// TestLoadAManifestFromBeforeTheGraphRecords pins how a manifest written
// before the PostgreSQL graph records existed decodes: "not recorded" (nil),
// which rollback --keep-postgres must not read as "untouched".
func TestLoadAManifestFromBeforeTheGraphRecords(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, DirName), 0o755); err != nil {
		t.Fatal(err)
	}
	old := `{"installer_version": "v0.2.2", "project_dir": "/srv/bh", "original_driver_row": null}`
	if err := os.WriteFile(Path(dir), []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if m.PostgresGraphChanged != nil || m.Switched || m.KeepPostgres {
		t.Fatalf("an old manifest decoded with graph records: %+v", m)
	}
}

// TestSaveReplacesTheFileWhole pins that Save writes a new file and renames
// it over the manifest instead of rewriting the manifest in place: rollback
// and install now save it again after the deployment has changed, and a
// crash or a full disk partway through an in-place rewrite would leave a
// truncated manifest that rollback cannot read. A second name for the old
// file (a hard link) shows which happened: a rename leaves it the old
// contents, an in-place write changes them too. No scratch file is left.
func TestSaveReplacesTheFileWhole(t *testing.T) {
	dir := t.TempDir()
	if err := (Manifest{InstallerVersion: "old", ProjectDir: dir}).Save(dir); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(Path(dir))
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "other-name.json")
	if err := os.Link(Path(dir), other); err != nil {
		t.Skipf("hard links not available here: %v", err)
	}
	if err := (Manifest{InstallerVersion: "new", ProjectDir: dir, KeepPostgres: true}).Save(dir); err != nil {
		t.Fatal(err)
	}
	if m, err := Load(dir); err != nil || m.InstallerVersion != "new" || !m.KeepPostgres {
		t.Fatalf("the saved manifest = %+v, %v", m, err)
	}
	if kept, _ := os.ReadFile(other); string(kept) != string(before) {
		t.Fatalf("Save rewrote the manifest in place:\n%s", kept)
	}
	if info, err := os.Stat(Path(dir)); err != nil || info.Mode().Perm() != 0o644 {
		t.Fatalf("manifest mode = %v, %v; want 0644", info.Mode().Perm(), err)
	}
	entries, err := os.ReadDir(filepath.Dir(Path(dir)))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != FileName {
		t.Fatalf("Save left files behind: %v", entries)
	}
}
