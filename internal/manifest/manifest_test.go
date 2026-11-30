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
