// SPDX-License-Identifier: Apache-2.0

// Package manifest records what an install changed so rollback can undo it.
package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const (
	DirName  = ".bloodtrail"
	FileName = "manifest.json"
)

// Manifest is written next to the compose file after a successful install.
type Manifest struct {
	InstallerVersion  string  `json:"installer_version"`
	InstalledAt       string  `json:"installed_at"`
	ComposeFile       string  `json:"compose_file"`
	ProjectDir        string  `json:"project_dir"`
	ProjectName       string  `json:"project_name"`
	OriginalImage     string  `json:"original_image"`
	OriginalDriverRow *string `json:"original_driver_row"` // nil: the database_switch row was absent
	BackupDir         string  `json:"backup_dir"`
	OverrideFile      string  `json:"override_file"`
	TargetImage       string  `json:"target_image"`
	UpstreamTag       string  `json:"upstream_tag"`
	PGUser            string  `json:"pg_user"`
	PGDatabase        string  `json:"pg_database"`
	// EnvComposeFileCreated records that this install wrote the .env
	// COMPOSE_FILE entry that had not been there before, so rollback knows
	// to remove the whole line rather than just the installer's own file:
	// any COMPOSE_FILE line at all keeps compose's file discovery switched
	// off, which would leave the operator's conventional override file
	// unloaded for good. Absent in manifests written before this was
	// recorded, which decodes to false -- the old behaviour.
	EnvComposeFileCreated bool `json:"env_compose_file_created,omitempty"`
	// EnvComposeFileWritten is the file list that created entry named when
	// the install wrote it. Rollback removes the whole line only while it
	// still names just those files: one the operator has added since would
	// otherwise drop out of their project, so rollback then takes only the
	// installer's own override out of the line. Absent in manifests written
	// before this was recorded (v0.1.0 to v0.1.2), which say only that the
	// entry was created and were as likely to have taken the operator's own
	// entry for none: rollback then goes by the .env the install copied into
	// BackupDir -- whether it had an entry -- and by what the line lists
	// (restoreLegacyComposeFileEntry in internal/installer).
	EnvComposeFileWritten []string `json:"env_compose_file_written,omitempty"`
	// PostgresGraphChanged records whether the install has changed the
	// PostgreSQL graph: false when the manifest is first saved, and set to
	// true, and saved again, right before the install clears that graph
	// (--replace-postgres-graph) or starts BloodHound's migration into it.
	// `rollback --keep-postgres` keeps a graph the install never touched
	// when BloodTrail ran against it before -- the graph an earlier install
	// kept, left behind by a plain rollback -- and refuses one a migration
	// that did not finish may have left half filled. Absent (nil) in
	// manifests written before this was recorded.
	PostgresGraphChanged *bool `json:"postgres_graph_changed,omitempty"`
	// Switched records that the install wrote the database_switch row as
	// the BloodTrail driver: any migration it ran had passed every check by
	// then, and BloodTrail writes the PostgreSQL graph from that boot on.
	// `rollback --keep-postgres` keeps the graph of an install that switched
	// even when the row has been changed since. Absent (false) in manifests
	// written before this was recorded, where the row itself is the record.
	Switched bool `json:"switched,omitempty"`
	// KeepPostgres records that a `rollback --keep-postgres` has started:
	// it is saved before that rollback changes anything, and the rollback
	// then writes the driver row as pg. A rerun after a failure finds pg
	// there -- which is also what BloodHound's migrator leaves after an
	// install that stopped -- and goes by this instead.
	KeepPostgres bool `json:"keep_postgres,omitempty"`
}

// Path returns the manifest location for a compose project directory.
func Path(projectDir string) string {
	return filepath.Join(projectDir, DirName, FileName)
}

// Exists reports whether an install manifest is present.
func Exists(projectDir string) bool {
	_, err := os.Stat(Path(projectDir))
	return err == nil
}

// Save writes the manifest, creating .bloodtrail/ if needed. The file is
// replaced whole: written to a scratch file beside it, flushed, renamed over
// it and the directory flushed, so that a crash or a full disk partway
// through leaves the manifest as it was or as it is meant to be, never
// truncated. Install and rollback save it again after they have changed the
// deployment, and a manifest rollback cannot read leaves nothing to undo the
// change with.
func (m Manifest) Save(projectDir string) error {
	dir := filepath.Dir(Path(projectDir))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating manifest directory: %w", err)
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding manifest: %w", err)
	}
	f, err := os.CreateTemp(dir, FileName+".*.tmp")
	if err != nil {
		return fmt.Errorf("writing manifest: %w", err)
	}
	scratch := f.Name()
	written := func() error {
		if _, err := f.Write(append(data, '\n')); err != nil {
			return err
		}
		if err := f.Chmod(0o644); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		return f.Close()
	}()
	if written != nil {
		_ = f.Close()
		_ = os.Remove(scratch)
		return fmt.Errorf("writing manifest: %w", written)
	}
	if err := os.Rename(scratch, Path(projectDir)); err != nil {
		_ = os.Remove(scratch)
		return fmt.Errorf("writing manifest: %w", err)
	}
	return syncDir(dir)
}

// syncDir flushes the directory dir, which is what makes a rename in it
// survive a crash. A file system that cannot flush a directory has nothing
// more to offer, and is not an error.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil && !errors.Is(syncErr, syscall.EINVAL) && !errors.Is(syncErr, errors.ErrUnsupported) {
		return fmt.Errorf("flushing %s: %w", dir, syncErr)
	}
	return closeErr
}

// Load reads the manifest.
func Load(projectDir string) (Manifest, error) {
	data, err := os.ReadFile(Path(projectDir))
	if err != nil {
		return Manifest{}, fmt.Errorf("reading manifest: %w", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("decoding manifest: %w", err)
	}
	return m, nil
}
