// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestMain lets a test re-run this very binary as the shgen command, so the
// flags are exercised exactly as a user passes them.
func TestMain(m *testing.M) {
	if os.Getenv("SHGEN_TEST_RUN_AS_COMMAND") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func runShgen(args ...string) (output string, err error) {
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), "SHGEN_TEST_RUN_AS_COMMAND=1")
	raw, err := cmd.CombinedOutput()
	return string(raw), err
}

// TestRefusesOldFiles pins that a directory holding an earlier run's files is
// refused and left as it is. bench.py uploads every JSON file it finds there, so
// the files a smaller run did not overwrite would be measured with its own.
func TestRefusesOldFiles(t *testing.T) {
	out := filepath.Join(t.TempDir(), "made-by-shgen")
	if output, err := runShgen("-users", "40", "-chunk", "10", "-out", out); err != nil {
		t.Fatalf("shgen into a directory that does not exist: %v\n%s", err, output)
	}
	before, err := filepath.Glob(filepath.Join(out, "*.json"))
	if err != nil || len(before) == 0 {
		t.Fatalf("shgen wrote %v (%v)", before, err)
	}

	output, err := runShgen("-users", "10", "-out", out)
	if err == nil || !strings.Contains(output, filepath.Base(before[0])) {
		t.Fatalf("shgen into its own output: %v, want a refusal naming %s\n%s", err, before[0], output)
	}
	after, err := filepath.Glob(filepath.Join(out, "*.json"))
	if err != nil || len(after) != len(before) {
		t.Fatalf("a refused run left %d files of %d (%v)", len(after), len(before), err)
	}

	// Only JSON files are uploaded, so nothing else is in the way.
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if output, err := runShgen("-users", "10", "-out", other); err != nil {
		t.Fatalf("shgen into a directory without JSON files: %v\n%s", err, output)
	}
}
