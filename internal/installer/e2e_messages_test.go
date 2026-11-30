// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// e2eLogGrep matches build/e2e.sh's checks of what an installer command it
// ran printed: `grep -q[F] [-e] "PATTERN" "$WORK/<name>.log"`.
var e2eLogGrep = regexp.MustCompile(`^grep -qF? (?:-e )?"([^"]+)" "\$WORK/([a-z0-9-]+)\.log"$`)

// e2eLogGreps returns the patterns build/e2e.sh greps the named log for.
func e2eLogGreps(t *testing.T, log string) []string {
	t.Helper()
	script, err := os.ReadFile(filepath.Join("..", "..", "build", "e2e.sh"))
	if err != nil {
		t.Fatal(err)
	}
	var patterns []string
	for _, line := range strings.Split(string(script), "\n") {
		if m := e2eLogGrep.FindStringSubmatch(strings.TrimSpace(line)); m != nil && m[2] == log {
			patterns = append(patterns, m[1])
		}
	}
	return patterns
}

// TestE2EChecksTheRefusalTheInstallerPrints pins build/e2e.sh's check of the
// second install, which the end-to-end test expects to be refused, against
// the refusal the installer prints in the state that test leaves: a first
// install from Neo4j that completed (so BloodTrail created its watermark
// table, and the switch cleared the migration marker), then a plain
// rollback. The e2e test runs only in CI, against a real stack, so a reworded
// refusal would otherwise first show there, as a red build. Its patterns are
// fixed strings (grep -F), each of which must be in the message.
func TestE2EChecksTheRefusalTheInstallerPrints(t *testing.T) {
	patterns := e2eLogGreps(t, "second-install")
	if len(patterns) < 2 {
		t.Fatalf("build/e2e.sh checks the second install's refusal for %q; expected the refusal and the way to keep the graph", patterns)
	}
	dir, composeFile := setupProject(t)
	image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	psql := base + "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	fake := migrationFake(dir, composeFile, image, "10", "20", "10|20", "", "")
	delete(fake.Sequences, psql+"select (select count(*) from node)")
	fake.Outputs[psql+watermarkSQL] = []byte("t\n")
	fake.Outputs[psql+migrationPendingSQL] = []byte("0\n")
	err := runMigrationInstall(t, dir, composeFile, image, fake)
	if err == nil {
		t.Fatal("the second install was not refused")
	}
	if strings.Contains(err.Error(), "\n") {
		t.Fatalf("the refusal spans lines, which grep matches one at a time: %q", err)
	}
	for _, p := range patterns {
		if !strings.Contains(err.Error(), p) {
			t.Errorf("build/e2e.sh expects %q in the second install's output, which the installer does not print:\n%v", p, err)
		}
	}
}
