// SPDX-License-Identifier: Apache-2.0

//go:build unix

package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// runMainEnv makes this test binary run the CLI in place of the tests, so that
// a test can send the real program a signal.
const runMainEnv = "BLOODTRAIL_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// migratingDocker stands in for docker on a Neo4j deployment whose migration
// never ends by itself. It keeps its state in $DOCKER_STATE: "migrating" is
// there while the migration runs, "dumping" from the start of the backup's
// dump, "cancelling" from a cancel request on. With DOCKER_SLOW_DUMP set the
// dump stops halfway, and with DOCKER_SLOW_CANCEL the cancel does not answer.
const migratingDocker = `#!/bin/sh
S="$DOCKER_STATE"
case "$*" in
  *" config --format json") printf '%s' '{"name":"bh","services":{"app-db":{"environment":{"POSTGRES_USER":"bloodhound","POSTGRES_DB":"bloodhound"}},"graph-db":{"environment":{"NEO4J_AUTH":"neo4j/test-only"}},"bloodhound":{"image":"docker.io/specterops/bloodhound:9.6.0","environment":{"bhe_graph_driver":"neo4j"}}},"networks":{"default":{"name":"bh_default"}}}' ;;
  "inspect -f "*) echo "cafe01 2026-09-02T00:00:00Z" ;;
  *"MATCH (n) RETURN count(n)") printf 'count\n10\n' ;;
  *"RETURN count(r)") printf 'count\n20\n' ;;
  *" pg_dump "*) printf 'PGDMP-part-1'; touch "$S/dumping"; if [ -n "$DOCKER_SLOW_DUMP" ]; then sleep 30 & wait; fi ;;
  *"select (select count(*) from node)"*) echo '0|0' ;;
  *" ps --format json bloodhound") echo '[{"ID":"cafe01","Image":"docker.io/specterops/bloodhound:9.6.0"}]' ;;
  *" logs "*) echo boot ;;
  *"-X GET "*"/pg-migration/status") if [ -f "$S/migrating" ]; then printf '{"state":"migrating"}\n200'; else printf '{"state":"idle"}\n200'; fi ;;
  *"-X PUT "*"/pg-migration/neo-to-pg") touch "$S/migrating"; printf '\n202' ;;
  *"-X PUT "*"/pg-migration/cancel") touch "$S/cancelling"; if [ -n "$DOCKER_SLOW_CANCEL" ]; then sleep 30 & wait; fi; rm -f "$S/migrating"; printf '\n202' ;;
esac
`

// installUnderWay is a bloodtrail install running in a process of its own
// against migratingDocker.
type installUnderWay struct {
	cmd   *exec.Cmd
	state string // migratingDocker's state directory
	dir   string // the project's
	out   *bytes.Buffer
	ended chan error
}

// startInstall starts an install with env added to its environment, through
// wrap (a command line the program is appended to) if there is one, and waits
// until migratingDocker has written the state file reached.
func startInstall(t *testing.T, reached string, env []string, wrap ...string) *installUnderWay {
	t.Helper()
	// A file, not a pipe: a process the fake docker leaves behind must not
	// keep the test waiting for the output's end.
	log, err := os.Create(filepath.Join(t.TempDir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	return startInstallPrintingTo(t, log, reached, env, wrap...)
}

func startInstallPrintingTo(t *testing.T, log *os.File, reached string, env []string, wrap ...string) *installUnderWay {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	r := &installUnderWay{state: filepath.Join(root, "state"), dir: filepath.Join(root, "project"), out: &bytes.Buffer{}, ended: make(chan error, 1)}
	bin := filepath.Join(root, "bin")
	for _, dir := range []string{r.state, r.dir, bin} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	composeFile := filepath.Join(r.dir, "docker-compose.yml")
	for path, contents := range map[string]string{filepath.Join(bin, "docker"): migratingDocker, composeFile: "services: {}\n"} {
		if err := os.WriteFile(path, []byte(contents), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	args := append(wrap, self, "install", "--yes", "--image", "example/bt:1", "--compose-file", composeFile)
	r.cmd = exec.Command(args[0], args[1:]...)
	r.cmd.Env = append(append(os.Environ(), runMainEnv+"=1", "DOCKER_STATE="+r.state, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH")), env...)
	r.cmd.Stdout, r.cmd.Stderr = log, log
	if err := r.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		err := r.cmd.Wait()
		if printed, readErr := os.ReadFile(log.Name()); readErr == nil {
			r.out.Write(printed)
		}
		r.ended <- err
	}()
	t.Cleanup(func() { _ = r.cmd.Process.Kill() })
	r.waitFor(t, reached)
	return r
}

func (r *installUnderWay) waitFor(t *testing.T, state string) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !r.has(state); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the install did not get to %q", state)
		}
	}
}

func (r *installUnderWay) has(state string) bool {
	_, err := os.Stat(filepath.Join(r.state, state))
	return err == nil
}

func (r *installUnderWay) signal(t *testing.T, sig syscall.Signal) {
	t.Helper()
	if err := r.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
}

// wait returns how the program ended, which it has to within limit.
func (r *installUnderWay) wait(t *testing.T, limit time.Duration) error {
	t.Helper()
	select {
	case err := <-r.ended:
		return err
	case <-time.After(limit):
		t.Fatalf("the install still runs %s after the signal", limit)
		return nil
	}
}

// TestSignalsCancelTheMigration pins that every ordinary way of stopping the
// installer lets it end properly -- Ctrl-C, the SIGTERM of a service manager or
// kill, and the SIGHUP of a dropped SSH session: the migration is cancelled on
// the server, and the operator is told how to go back.
func TestSignalsCancelTheMigration(t *testing.T) {
	for name, sig := range map[string]syscall.Signal{"INT": syscall.SIGINT, "TERM": syscall.SIGTERM, "HUP": syscall.SIGHUP} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := startInstall(t, "migrating", nil)
			r.signal(t, sig)
			err := r.wait(t, 30*time.Second)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 {
				t.Errorf("the install ended with %v, want exit status 1", err)
			}
			if !r.has("cancelling") || r.has("migrating") {
				t.Error("the migration was left running on the server")
			}
			if !strings.Contains(r.out.String(), "bloodtrail rollback") {
				t.Errorf("the install does not say how to go back:\n%s", r.out)
			}
		})
	}
}

// TestSignalDuringTheBackupLeavesNoPartialDump pins that a signal to the
// installer alone, which leaves the processes docker started running, ends it
// without waiting for them, and without a truncated dump that looks like a
// backup.
func TestSignalDuringTheBackupLeavesNoPartialDump(t *testing.T) {
	t.Parallel()
	r := startInstall(t, "dumping", []string{"DOCKER_SLOW_DUMP=1"})
	r.signal(t, syscall.SIGTERM)
	if err := r.wait(t, 20*time.Second); err == nil {
		t.Error("the interrupted install reports success")
	}
	dumps, err := filepath.Glob(filepath.Join(r.dir, ".bloodtrail", "backups", "*", "app-db.dump"))
	if err != nil {
		t.Fatal(err)
	}
	if len(dumps) != 0 {
		t.Errorf("a partial dump is left behind: %s", dumps)
	}
}

// TestSecondSignalEndsTheInstall pins the way out of a stop that itself hangs:
// here the server does not answer the cancel request.
func TestSecondSignalEndsTheInstall(t *testing.T) {
	for name, sig := range map[string]syscall.Signal{"INT": syscall.SIGINT, "TERM": syscall.SIGTERM} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := startInstall(t, "migrating", []string{"DOCKER_SLOW_CANCEL=1"})
			r.signal(t, sig)
			r.waitFor(t, "cancelling")
			r.signal(t, sig)
			err := r.wait(t, 10*time.Second)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != sig {
				t.Errorf("the install ended with %v, want it ended by the second signal", err)
			}
		})
	}
}

// TestRepeatedHangupsDoNotCutTheCancelShort pins that the further SIGHUPs a
// dropped SSH session can deliver, from the terminal and from the shell, do
// not end the installer before it has cancelled the migration.
func TestRepeatedHangupsDoNotCutTheCancelShort(t *testing.T) {
	t.Parallel()
	r := startInstall(t, "migrating", nil)
	for range 3 {
		if err := r.cmd.Process.Signal(syscall.SIGHUP); err != nil {
			break // it has ended already
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = r.wait(t, 30*time.Second)
	if !r.has("cancelling") || r.has("migrating") {
		t.Error("the migration was left running on the server")
	}
}

// TestNohupKeepsTheInstallRunning pins that an install started with SIGHUP
// ignored, which is what nohup does, survives the end of its session, and that
// SIGTERM still stops it.
func TestNohupKeepsTheInstallRunning(t *testing.T) {
	t.Parallel()
	r := startInstall(t, "migrating", nil, "sh", "-c", `trap '' HUP; exec "$@"`, "sh")
	r.signal(t, syscall.SIGHUP)
	time.Sleep(500 * time.Millisecond)
	if r.has("cancelling") {
		t.Error("the install stopped at a SIGHUP it was started to ignore")
	}
	r.signal(t, syscall.SIGTERM)
	_ = r.wait(t, 30*time.Second)
	if !r.has("cancelling") {
		t.Error("SIGTERM did not cancel the migration")
	}
}

// TestSignalWithTheOutputPipeGone is an install whose output goes to a program
// the same signal ends, as with "2>&1 | tee install.log": writing to the
// broken pipe must not end the installer before it has cancelled the migration.
func TestSignalWithTheOutputPipeGone(t *testing.T) {
	t.Parallel()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	r := startInstallPrintingTo(t, write, "migrating", nil)
	_ = write.Close()
	_ = read.Close()
	r.signal(t, syscall.SIGINT)
	_ = r.wait(t, 30*time.Second)
	if !r.has("cancelling") || r.has("migrating") {
		t.Error("the migration was left running on the server")
	}
}
