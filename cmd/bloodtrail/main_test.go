// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// TestParseFlagsRejectsLeftoverArguments pins that nothing after the flags
// is silently dropped: the flag package stops at the first non-flag, so
// `rollback ./bh --yes --compose-file /x.yml` parsed as a bare rollback of
// the default compose file with no --yes.
func TestParseFlagsRejectsLeftoverArguments(t *testing.T) {
	for _, args := range [][]string{
		{"./bh", "--yes", "--compose-file", "/x.yml"},
		{"--yes", "./bh"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var errOut bytes.Buffer
			_, err := parseFlags("rollback", args, &errOut)
			if !errors.Is(err, errUsage) {
				t.Fatalf("parseFlags(%q) error = %v, want errUsage", args, err)
			}
			if !strings.Contains(errOut.String(), `unexpected argument "./bh"`) {
				t.Fatalf("the leftover argument should be named:\n%s", errOut.String())
			}
		})
	}

	opts, err := parseFlags("rollback", []string{"--yes", "--compose-file", "/x.yml"}, io.Discard)
	if err != nil || !opts.Yes || opts.ComposeFile != "/x.yml" {
		t.Fatalf("flags alone: opts = %+v, err = %v", opts, err)
	}
}

// TestKeepPostgresIsARollbackFlag pins that --keep-postgres is taken by
// rollback, and refused by the commands it means nothing to rather than
// silently ignored: `install --keep-postgres` keeps nothing.
func TestKeepPostgresIsARollbackFlag(t *testing.T) {
	opts, err := parseFlags("rollback", []string{"--keep-postgres", "--yes"}, io.Discard)
	if err != nil || !opts.KeepPostgres {
		t.Fatalf("rollback --keep-postgres: opts = %+v, err = %v", opts, err)
	}
	if opts, err := parseFlags("rollback", []string{"--yes"}, io.Discard); err != nil || opts.KeepPostgres {
		t.Fatalf("plain rollback: opts = %+v, err = %v", opts, err)
	}
	for _, command := range []string{"install", "status", "verify"} {
		var errOut bytes.Buffer
		if _, err := parseFlags(command, []string{"--keep-postgres"}, &errOut); !errors.Is(err, errUsage) {
			t.Fatalf("%s --keep-postgres: error = %v, want errUsage", command, err)
		}
		if !strings.Contains(errOut.String(), "keep-postgres") {
			t.Fatalf("%s --keep-postgres: the refusal should name the flag:\n%s", command, errOut.String())
		}
	}
}

// TestAPIURLIsEmptyUnlessGiven pins that a command line without --api-url
// leaves the address to the installer, which takes it from the project's
// published ports: a default filled in here would look like the operator's
// choice.
func TestAPIURLIsEmptyUnlessGiven(t *testing.T) {
	for _, command := range []string{"install", "verify", "rollback"} {
		if opts, err := parseFlags(command, []string{"--yes"}, io.Discard); err != nil || opts.APIURL != "" {
			t.Errorf("%s: API URL %q, err = %v; want none", command, opts.APIURL, err)
		}
		if opts, err := parseFlags(command, []string{"--api-url", "https://bh.example"}, io.Discard); err != nil || opts.APIURL != "https://bh.example" {
			t.Errorf("%s --api-url: API URL %q, err = %v", command, opts.APIURL, err)
		}
	}
}

func TestConfirmFrom(t *testing.T) {
	cases := []struct {
		name   string
		answer string
		want   bool
	}{
		{"y", "y\n", true},
		{"yes", "Yes\n", true},
		{"n", "n\n", false},
		{"anything else", "maybe\n", false},
		// A pipe that is already at end of file (nobody there to answer) is a
		// no, not a hang and not a yes.
		{"closed input", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var out bytes.Buffer
			got := confirmFrom(strings.NewReader(c.answer), &out, "Proceed?")
			if got != c.want {
				t.Fatalf("confirmFrom(%q) = %v, want %v", c.answer, got, c.want)
			}
			if !strings.Contains(out.String(), "Proceed? [y/N]") {
				t.Fatalf("prompt = %q", out.String())
			}
		})
	}
}

// TestConfirmEndsWithTheContext pins that an interrupt at the prompt is
// answered: the read of the terminal cannot be, so it is no longer waited for.
func TestConfirmEndsWithTheContext(t *testing.T) {
	in, typed := io.Pipe() // nobody types anything
	defer func() { _ = typed.Close() }()
	ctx, interrupt := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, interrupt)
	answered := make(chan bool, 1)
	go func() { answered <- confirmUntilDone(ctx, in, io.Discard, "Proceed?") }()
	select {
	case yes := <-answered:
		if yes {
			t.Error("an interrupted prompt was taken for a yes")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the prompt still waits for an answer after the interrupt")
	}
}
