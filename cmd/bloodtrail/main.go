// SPDX-License-Identifier: Apache-2.0

// Command bloodtrail installs the BloodTrail driver into an existing
// BloodHound CE compose deployment, and can verify, report on, or roll it back.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/installer"
)

var version = "dev" // set with -ldflags "-X main.version=…"

const usage = `bloodtrail %s

Usage:
  bloodtrail install  [flags]   upgrade a BloodHound CE compose deployment to BloodTrail
  bloodtrail status   [flags]   show what is installed
  bloodtrail verify   [flags]   run the post-install checks
  bloodtrail rollback [flags]   restore the original image and driver
                                (--keep-postgres: stay on the PostgreSQL graph, to upgrade)

Run "bloodtrail <command> -h" for the flags of a command.
`

// errUsage signals a flag-parsing failure that the flag package has already
// reported on stderr; main exits 2 without printing it a second time.
var errUsage = errors.New("usage error")

func main() {
	ctx := untilSignalled(context.Background())

	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, usage, version)
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "install":
		err = run(ctx, os.Args[1], os.Args[2:], installer.Install)
	case "status":
		err = run(ctx, os.Args[1], os.Args[2:], installer.Status)
	case "verify":
		err = run(ctx, os.Args[1], os.Args[2:], installer.Verify)
	case "rollback":
		err = run(ctx, os.Args[1], os.Args[2:], installer.Rollback)
	case "-h", "--help", "help":
		fmt.Printf(usage, version)
		return
	case "version", "--version":
		fmt.Println(version)
		return
	default:
		fmt.Fprintf(os.Stderr, usage, version)
		os.Exit(2)
	}

	if err != nil {
		if errors.Is(err, errUsage) {
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// untilSignalled returns a context that ends with the first signal asking the
// program to stop: Ctrl-C, SIGTERM, or the SIGHUP of a terminal that went away
// (a dropped SSH session), unless the program was started with that ignored, as
// nohup does. A command then ends by itself, which can take it a while: an
// install cancels the migration it started on the server, and leaves no
// truncated dump behind.
//
// A second Ctrl-C or SIGTERM ends the program at once. Further SIGHUPs are
// ignored instead, since one dropped session delivers several, and so is
// SIGPIPE, since what the output was piped to usually ends with the same
// signal; the commands still to be run inherit both.
func untilSignalled(parent context.Context) context.Context {
	ctx, cancel := context.WithCancel(parent)
	stop := []os.Signal{os.Interrupt, syscall.SIGTERM}
	signals := stop
	if !signal.Ignored(syscall.SIGHUP) {
		signals = append(signals, syscall.SIGHUP)
	}
	received := make(chan os.Signal, 1)
	signal.Notify(received, signals...)
	go func() {
		sig := <-received
		signal.Ignore(syscall.SIGHUP, syscall.SIGPIPE)
		signal.Reset(stop...)
		cancel()
		_, _ = fmt.Fprintf(os.Stderr, "stopping (%s): cleaning up first; Ctrl-C or SIGTERM from here on ends the program at once and may leave things half done\n", sig)
	}()
	return ctx
}

func run(ctx context.Context, command string, args []string, cmd func(context.Context, installer.Deps, installer.Options) error) error {
	opts, err := parseFlags(command, args, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if opts.AdminPassword == "" {
		opts.AdminPassword = os.Getenv("BLOODTRAIL_ADMIN_PASSWORD")
	}
	opts.DriverVersion = strings.TrimPrefix(version, "v")
	if opts.DriverVersion == "dev" {
		opts.DriverVersion = ""
	}
	deps := installer.Deps{
		Out:              os.Stdout,
		InstallerVersion: version,
		Confirm:          func(prompt string) bool { return confirm(ctx, prompt) },
	}
	return cmd(ctx, deps, opts)
}

// parseFlags parses the flags of command, reporting problems on errOut. It
// returns flag.ErrHelp for -h, and errUsage for anything malformed --
// including any argument left over after the flags. No command takes a
// positional argument, and the flag package stops at the first one it meets,
// so `rollback ./bh --yes --compose-file /x.yml` used to run a rollback that
// had silently dropped both flags (no --yes, the default compose file).
//
// The flags are common to every command, except --keep-postgres, which only
// rollback defines: anywhere else it would be accepted and do nothing, and
// `install --keep-postgres` reads as if it kept something.
func parseFlags(command string, args []string, errOut io.Writer) (installer.Options, error) {
	fs := flag.NewFlagSet("bloodtrail", flag.ContinueOnError)
	fs.SetOutput(errOut)
	var opts installer.Options
	fs.StringVar(&opts.ComposeFile, "compose-file", "docker-compose.yml", "path to the BloodHound compose file")
	fs.StringVar(&opts.ProjectDir, "project-dir", "", "compose project directory (default: directory of the compose file)")
	fs.StringVar(&opts.Image, "image", "", "BloodTrail image to install (default: derived from the running upstream tag)")
	fs.StringVar(&opts.ImageRepo, "image-repo", installer.DefaultImageRepo, "image repository used to derive the default image")
	fs.StringVar(&opts.APIURL, "api-url", "", "BloodHound API base URL as reachable from this machine (default: where the compose project publishes BloodHound's port, else "+installer.DefaultAPIURL+")")
	fs.StringVar(&opts.AdminUser, "admin-user", installer.DefaultAdminUser, "admin user for the authenticated smoke test")
	fs.StringVar(&opts.AdminPassword, "admin-password", "", "admin password; enables the ingest-and-search smoke test (or set BLOODTRAIL_ADMIN_PASSWORD)")
	fs.BoolVar(&opts.Yes, "yes", false, "do not ask for confirmation")
	fs.BoolVar(&opts.ReplacePostgresGraph, "replace-postgres-graph", false,
		"clear a graph an earlier migration left in PostgreSQL instead of refusing to migrate on top of it")
	if command == "rollback" {
		fs.BoolVar(&opts.KeepPostgres, "keep-postgres", false,
			"bring the original image back on the PostgreSQL graph BloodTrail has kept, instead of the graph the deployment had before the install (the first step of an upgrade)")
	}
	fs.DurationVar(&opts.MigrationTimeout, "migration-timeout", 6*time.Hour, "how long to wait for the Neo4j to PostgreSQL migration")
	fs.DurationVar(&opts.VerifyTimeout, "verify-timeout", 20*time.Minute, "how long to wait for the API and the smoke test")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return opts, flag.ErrHelp
		}
		return opts, errUsage
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(errOut, "unexpected argument %q: commands take no positional arguments, and every flag must come before anything that is not one (use --project-dir or --compose-file to name the deployment)\n", fs.Arg(0))
		fs.Usage()
		return opts, errUsage
	}
	return opts, nil
}

// confirm asks the question on stderr and reads the answer from the terminal.
// The usual way to run this is `curl … | sh -s -- install`, where stdin is the
// pipe the shell is reading the script from: reading the answer from there
// consumes the script and never sees the operator. /dev/tty is the terminal
// whatever stdin happens to be, and stderr keeps the prompt out of anything
// that pipes the installer's output. Both fall back when they are not there,
// so a truly non-interactive run still gets a "no" rather than a hang; --yes
// is the way to say yes without a terminal. The end of ctx is a "no" too.
func confirm(ctx context.Context, prompt string) bool {
	in := io.Reader(os.Stdin)
	if tty, err := os.Open("/dev/tty"); err == nil {
		in = tty
	}
	return confirmUntilDone(ctx, in, os.Stderr, prompt)
}

// confirmUntilDone is confirmFrom, and a "no" as soon as ctx ends. A read of a
// terminal cannot be interrupted, so it is left behind then; the program is
// about to end.
func confirmUntilDone(ctx context.Context, in io.Reader, out io.Writer, prompt string) bool {
	answer := make(chan bool, 1)
	go func() { answer <- confirmFrom(in, out, prompt) }()
	select {
	case yes := <-answer:
		return yes && ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

func confirmFrom(in io.Reader, out io.Writer, prompt string) bool {
	_, _ = fmt.Fprintf(out, "%s [y/N] ", prompt)
	var answer string
	if _, err := fmt.Fscanln(in, &answer); err != nil {
		return false
	}
	return strings.EqualFold(answer, "y") || strings.EqualFold(answer, "yes")
}
