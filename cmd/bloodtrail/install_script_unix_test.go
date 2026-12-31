// SPDX-License-Identifier: Apache-2.0

//go:build unix

package main

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
)

// TestInstallScriptCleansUpWhenInterrupted pins that Ctrl-C, or a SIGTERM or
// SIGHUP (a dropped SSH session) to the script's process group, during a
// download leaves nothing behind in TMPDIR and ends the script with the status a shell gives that signal. Not
// every shell runs an EXIT trap when a signal ends it: dash, which is sh on
// Debian and Ubuntu, does not, so each shell this host has is tried.
func TestInstallScriptCleansUpWhenInterrupted(t *testing.T) {
	asset := installScriptAsset(t)
	archive := installScriptArchive(t)
	// A test run in the background of a script is started with SIGINT
	// ignored, which the script would inherit and could not trap; a signal
	// this process handles reaches its children with the default action.
	handled := make(chan os.Signal, 1)
	signal.Notify(handled, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(handled)

	for _, shell := range []string{"sh", "dash", "bash"} {
		if _, err := exec.LookPath(shell); err != nil {
			continue
		}
		for name, status := range map[string]int{"INT": 130, "TERM": 143, "HUP": 129} {
			t.Run(shell+" "+name, func(t *testing.T) {
				// The fake curl signals the whole group, as a terminal does,
				// from inside the first download. The script has a group of
				// its own, so the test is not in it.
				run := runInstallScriptUnder(t, shell, &syscall.SysProcAttr{Setpgid: true}, archive,
					installScriptSHA256(archive)+"  "+asset+"\n", "kill -"+name+" 0", "install", "--yes")
				if run.ran {
					t.Error("the script went on to run the binary")
				}
				var exit *exec.ExitError
				if !errors.As(run.err, &exit) || exit.ExitCode() != status {
					t.Errorf("the script ended with %v, want exit status %d", run.err, status)
				}
				left, err := os.ReadDir(run.tmpdir)
				if err != nil {
					t.Fatal(err)
				}
				for _, f := range left {
					t.Errorf("the script left %s in TMPDIR", f.Name())
				}
			})
		}
	}
}
