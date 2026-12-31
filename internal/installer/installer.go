// SPDX-License-Identifier: Apache-2.0

// Package installer upgrades a BloodHound CE compose deployment to BloodTrail
// and can report on, verify, or roll back that change.
package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/backup"
	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/dbswitch"
	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
	"github.com/MihhailSokolov/BloodTrail/internal/toolapi"
	"github.com/MihhailSokolov/BloodTrail/internal/verify"
)

const (
	DefaultImageRepo  = "ghcr.io/mihhailsokolov/bloodtrail"
	DefaultAPIURL     = "http://127.0.0.1:8080"
	DefaultAdminUser  = "admin"
	apiPort           = 8080   // the port BloodHound's API listens on in its container
	toolAPIPort       = "2112" // BloodHound's default metrics_port, where its tool API listens
	driverName        = "bloodtrail"
	pgDriverName      = "pg" // BloodHound's own PostgreSQL driver
	migrationPoll     = 5 * time.Second
	logMarkerAttempts = 24 // x logMarkerPoll = 2 minutes
)

// hubTagForm is how a message says what to write in BLOODHOUND_TAG: Docker Hub
// has no tag with the v that BloodHound's releases carry everywhere else.
const hubTagForm = "as Docker Hub tags it: the full version, without the v (for example 9.11.2)"

// logMarkerPoll is the wait between looks for the driver's log line; a variable
// so that a test does not have to sit through it.
var logMarkerPoll = 5 * time.Second

// Options are the user-facing knobs; zero values take the defaults above.
type Options struct {
	ComposeFile   string
	ProjectDir    string
	Image         string
	ImageRepo     string
	DriverVersion string
	// APIURL is where BloodHound's API answers; empty takes the address the
	// compose project publishes it on (apiURL).
	APIURL               string
	AdminUser            string
	AdminPassword        string
	Yes                  bool
	ReplacePostgresGraph bool
	// KeepPostgres makes rollback bring the original image back on the
	// PostgreSQL graph BloodTrail has kept (the database_switch row written
	// as pg) instead of the graph the deployment had before the install.
	KeepPostgres     bool
	MigrationTimeout time.Duration
	VerifyTimeout    time.Duration
	Now              func() time.Time
}

// Deps are the side-effecting collaborators, replaceable in tests.
type Deps struct {
	Runner              dockerx.Runner
	HTTP                *http.Client
	Out                 io.Writer
	Confirm             func(prompt string) bool
	NewToolAPITransport func(network string) toolapi.Transport
	InstallerVersion    string
}

func (o *Options) defaults() error {
	if o.ComposeFile == "" {
		o.ComposeFile = "docker-compose.yml"
	}
	abs, err := filepath.Abs(o.ComposeFile)
	if err != nil {
		return err
	}
	o.ComposeFile = abs
	if o.ProjectDir == "" {
		o.ProjectDir = filepath.Dir(abs)
	}
	// Absolute like the compose file: the manifest records it, and a later
	// rollback run from another directory has to find the same project.
	if o.ProjectDir, err = filepath.Abs(o.ProjectDir); err != nil {
		return err
	}
	if o.ImageRepo == "" {
		o.ImageRepo = DefaultImageRepo
	}
	if o.AdminUser == "" {
		o.AdminUser = DefaultAdminUser
	}
	if o.MigrationTimeout == 0 {
		o.MigrationTimeout = 6 * time.Hour
	}
	if o.VerifyTimeout == 0 {
		o.VerifyTimeout = 20 * time.Minute
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return nil
}

func (d *Deps) defaults() {
	if d.Runner == nil {
		d.Runner = dockerx.ExecRunner{}
	}
	if d.HTTP == nil {
		d.HTTP = &http.Client{Timeout: 30 * time.Second}
	}
	if d.Out == nil {
		d.Out = io.Discard
	}
	if d.Confirm == nil {
		d.Confirm = func(string) bool { return false }
	}
	if d.NewToolAPITransport == nil {
		runner := d.Runner
		d.NewToolAPITransport = func(network string) toolapi.Transport {
			return toolapi.CurlContainerTransport{Runner: runner, Network: network}
		}
	}
}

// apiURL is where the API of the project cfg describes is looked for: the
// address given with --api-url, else the one the bloodhound service's port is
// published on, else DefaultAPIURL.
func (o Options) apiURL(cfg compose.Config) string {
	if o.APIURL != "" {
		return o.APIURL
	}
	if address, ok := cfg.Services[bloodhoundService].PublishedAt(apiPort); ok {
		return "http://" + address
	}
	return DefaultAPIURL
}

// apiClient is client as the API at apiURL is asked with it. The environment's
// proxy (HTTP_PROXY) is for an address given with --api-url. One taken from
// the compose project is this host's own, which a proxy elsewhere cannot
// reach, and which the smoke test sends the admin password to.
func (o Options) apiClient(client *http.Client) *http.Client {
	if o.APIURL != "" {
		return client
	}
	direct := *client
	if direct.Transport == nil {
		direct.Transport = http.DefaultTransport
	}
	if transport, ok := direct.Transport.(*http.Transport); ok {
		transport = transport.Clone()
		transport.Proxy = nil
		direct.Transport = transport
	}
	return &direct
}

func (o Options) compose(runner dockerx.Runner) (dockerx.Compose, error) {
	return composeHandle(runner, o.ComposeFile, o.ProjectDir)
}

// composeHandle addresses the project as the operator configured it. Naming a
// file with -f makes docker compose ignore COMPOSE_FILE entirely AND switches
// off its own discovery of the conventional override file, so both have to be
// passed along or the project the installer reads and restarts is not the
// project the operator runs -- and `up -d` would then recreate services
// without the settings the operator keeps in those files.
//
// This is how status, verify and rollback read the project, and it is
// forgiving (projectFiles): those commands have to keep working on whatever
// an install -- this version or an earlier one -- left behind, so it fails
// only when the .env cannot be read with certainty at all. Install, which
// changes the deployment on the strength of its reading, goes by the strict
// one instead (installHandle).
func composeHandle(runner dockerx.Runner, composeFile, projectDir string) (dockerx.Compose, error) {
	return handle(runner, composeFile, projectDir, false)
}

// installHandle is composeHandle for install, which refuses whatever it
// cannot be sure matches the project compose loads for the operator.
func installHandle(runner dockerx.Runner, composeFile, projectDir string) (dockerx.Compose, error) {
	return handle(runner, composeFile, projectDir, true)
}

func handle(runner dockerx.Runner, composeFile, projectDir string, strict bool) (dockerx.Compose, error) {
	c := dockerx.Compose{Runner: runner, File: composeFile, ProjectDir: projectDir}
	files, err := projectFiles(composeFile, projectDir, strict)
	if err != nil {
		return c, err
	}
	// Set, not added one by one with WithExtraFile: a file listed twice is
	// merged twice by compose, and has to be here too.
	c.File, c.ExtraFiles = files[0], files[1:]
	return c, nil
}

// projectFiles resolves the files the project is made of, in the order
// compose merges them. COMPOSE_FILE wins when it is set, because compose then
// loads exactly what it lists, in that order, repeats included, and
// discovers nothing. With no such entry compose finds the project on its own
// (discoveredProject): the base file and, when there is one, the override
// beside it. A compose file discovery does not pick is one the operator runs
// with -f, which merges no override either.
//
// Strict, for install, it refuses anything it cannot be sure of: an entry
// compose itself cannot load (compose.ComposeFiles); one that does not list
// the compose file given; one listing a file that is not on disk -- compose
// fails to load the project over it, so the project without it is a guess,
// and `up -d` would recreate the operator's services without whatever that
// file held; one whose first file is not in the project directory, where
// compose then takes its project directory from instead of the one the
// installer addresses the project through (checkProjectDirectory); with no
// entry, a compose file outside the project directory, which the entry the
// install writes would list first, moving compose's project directory there
// (checkProjectDirectory again); and, with no entry, a compose file other
// than the one discovery picks, which is not what the operator's own
// commands run. Only the installer's own override may be missing: a
// leftover entry may still name it, and the install is about to write it.
//
// Otherwise it takes the project as best it can, for the commands that have
// to keep working on whatever an install -- this version or an earlier one --
// left behind: the listed files that are on disk, in their order, with the
// compose file put first where the entry leaves it out (an earlier install
// wrote its override alone into an empty entry, and compose's reading of
// that has none of the project's services) -- unless that file is gone and the
// entry lists others, which are then the project; discovery for an entry that
// names no file, which is how earlier installs read one; and the compose file
// given where discovery would pick another. Skipping what is not on disk also
// keeps `bloodtrail rollback` working for the operator who deleted the
// override file but left its COMPOSE_FILE entry behind -- exactly what the
// override file's own header invites.
//
// A .env that exists but cannot be read, or whose COMPOSE_FILE entry cannot
// be read with certainty, is an error either way rather than "no entry":
// guessing there would address -- and later rewrite -- a different project
// from the one the operator runs.
func projectFiles(composeFile, projectDir string, strict bool) ([]string, error) {
	envPath := filepath.Join(projectDir, ".env")
	envData, err := os.ReadFile(envPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("reading %s: %w", envPath, err)
	}
	return filesListedIn(string(envData), composeFile, projectDir, strict)
}

// filesListedIn is projectFiles for a project whose .env holds env.
func filesListedIn(env, composeFile, projectDir string, strict bool) ([]string, error) {
	envPath := filepath.Join(projectDir, ".env")
	read := compose.ListedComposeFiles
	if strict {
		read = compose.ComposeFiles
	}
	listed, err := read(env)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", envPath, err)
	}
	if strings.Join(listed, "") != "" {
		var files []string
		replaced := !isFile(composeFile) // whether the listed files stand in for the compose file given
		others := false                  // whether they include any but the installer's override
		for _, f := range listed {
			if f == "" {
				continue
			}
			if !filepath.IsAbs(f) {
				f = filepath.Join(projectDir, f)
			}
			replaced = replaced && f != composeFile
			others = others || isFile(f) && f != filepath.Join(projectDir, compose.OverrideFileName)
			switch {
			case isFile(f):
				files = append(files, f)
			case strict && f != filepath.Join(projectDir, compose.OverrideFileName):
				return nil, fmt.Errorf("%s: COMPOSE_FILE lists %s, which does not exist, so docker compose fails to load the project; restore the file or take it out of the list", envPath, f)
			}
		}
		switch {
		case slices.Contains(files, composeFile):
			if strict {
				if err := checkProjectDirectory(envPath, projectDir, listed[0], false); err != nil {
					return nil, err
				}
			}
			return files, nil
		case strict:
			return nil, fmt.Errorf("%s: COMPOSE_FILE does not list %s, the compose file given, so docker compose does not load it; pass --compose-file for the one the deployment runs", envPath, composeFile)
		case replaced && others:
			return files, nil
		}
		return append([]string{composeFile}, files...), nil
	}
	base, override := discoveredProject(projectDir)
	switch {
	case base == composeFile && override != "":
		return []string{composeFile, override}, nil
	case base != composeFile && base != "" && strict:
		return nil, fmt.Errorf("%s sets no COMPOSE_FILE, so docker compose loads %s there on its own, not %s; pass --compose-file for the file the deployment runs, or list its files in COMPOSE_FILE", envPath, base, composeFile)
	}
	if strict {
		// Install is about to create the entry, and it lists the compose file
		// first: the project directory compose takes from it is that file's.
		if err := checkProjectDirectory(envPath, projectDir, composeFile, true); err != nil {
			return nil, err
		}
	}
	return []string{composeFile}, nil
}

// checkProjectDirectory refuses a project that compose would load from another
// directory than the one the installer addresses it through. Every installer
// command runs `docker compose --project-directory <projectDir>`, where the
// .env is; when COMPOSE_FILE lists files, compose's own project directory is
// that of the first one (compose-go's GetWorkingDir), and it is that
// directory relative paths in the compose files resolve against -- a bind
// mount such as ./pgdata among them. With the project name pinned in .env
// (COMPOSE_PROJECT_NAME) the two still reach the same containers, so nothing
// would notice until the installer's `up -d` recreated a service with the
// mount somewhere else: a database on an empty directory, with the operator's
// data left where it was.
//
// first is the first name COMPOSE_FILE lists. Where there is no entry,
// created is true and first is the compose file the entry the install writes
// will list first: writing it moves compose's project directory to that
// file's directory, so the same holds for the project the install leaves.
func checkProjectDirectory(envPath, projectDir, first string, created bool) error {
	if !filepath.IsAbs(first) {
		first = filepath.Join(projectDir, first)
	}
	dir := filepath.Dir(first)
	if sameDirectory(dir, projectDir) {
		return nil
	}
	if created {
		return fmt.Errorf("%s sets no COMPOSE_FILE, and the compose file given, %s, is not in the project directory %s: the entry this install writes lists it first, so docker compose would take %s as the project directory -- "+
			"the one relative paths in the compose files, bind mounts such as ./pgdata among them, resolve against -- while the installer runs it with --project-directory %s, where this .env is, "+
			"so its `up -d` and the operator's own `docker compose up -d` could put services' data on different host paths (a database on an empty directory, say); it stops rather than guess. "+
			"Put the .env in %s next to the compose file, run docker compose from there, and rerun with --compose-file %s and no --project-dir (or --project-dir %s): the compose file's directory is then the project directory, "+
			"whereas keeping --project-dir %s refuses again", envPath, first, projectDir, dir, projectDir, dir, first, dir, projectDir)
	}
	return fmt.Errorf("%s: COMPOSE_FILE lists %s first, so docker compose takes %s as the project directory -- the one relative paths in the compose files, bind mounts such as ./pgdata among them, resolve against -- "+
		"but the installer runs it with --project-directory %s, where this .env is, so its `up -d` could recreate services with their data on different host paths (a database on an empty directory, say); "+
		"it stops rather than guess. Move the .env into %s (rewriting its relative COMPOSE_FILE names for the new location, since they are relative to where compose is run), run docker compose from there, "+
		"and rerun with --compose-file naming the compose file there -- its directory is then the project directory -- or with --project-dir %s", envPath, first, dir, projectDir, dir, dir)
}

// sameDirectory reports whether a and b are the same directory: spelled alike,
// or the one directory reached in two ways (a symbolic link).
func sameDirectory(a, b string) bool {
	if filepath.Clean(a) == filepath.Clean(b) {
		return true
	}
	infoA, errA := os.Stat(a)
	infoB, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(infoA, infoB)
}

// checkComposeEnvironment refuses what the installer's own environment would
// change about how docker compose reads the project. Compose takes
// COMPOSE_FILE and COMPOSE_PATH_SEPARATOR from the shell over .env, so with
// COMPOSE_FILE set there (even empty) the operator's own `docker compose up
// -d` from this shell ignores the entry the install writes to .env -- and
// boots the upstream image against the `bloodtrail` driver setting -- while a
// separator other than ':' splits that entry into names that do not exist.
// COMPOSE_ENV_FILES (when not empty) and a true COMPOSE_DISABLE_ENV_FILE make
// compose leave the project's .env unread altogether, which has the same
// effect on the entry. The installer's own commands name every file with -f,
// which compose honours over all of them, so they would never show it.
//
// Compose reads COMPOSE_DISABLE_ENV_FILE with strconv.ParseBool and stops on a
// value that is not a boolean, empty included; so does every command the
// installer would run, and it says why here instead.
func checkComposeEnvironment() error {
	if _, ok := os.LookupEnv("COMPOSE_FILE"); ok {
		return errors.New("COMPOSE_FILE is set in this shell's environment, where docker compose takes it over the COMPOSE_FILE entry in .env: a plain `docker compose up -d` from here would not load the override this install adds there; unset it (moving the setting into .env if the project needs it) and rerun")
	}
	if sep, ok := os.LookupEnv("COMPOSE_PATH_SEPARATOR"); ok && sep != "" && sep != ":" {
		return fmt.Errorf("COMPOSE_PATH_SEPARATOR is set in this shell's environment to %q, so docker compose would split COMPOSE_FILE on it rather than on the ':' this installer writes; unset it and rerun", sep)
	}
	if files := os.Getenv("COMPOSE_ENV_FILES"); files != "" {
		return fmt.Errorf("COMPOSE_ENV_FILES is set in this shell's environment to %q, so docker compose reads those env files instead of the project's .env: a plain `docker compose up -d` from here would not see the COMPOSE_FILE entry this install adds there, and would boot the upstream image against the `bloodtrail` driver setting; unset it and rerun", files)
	}
	if v, ok := os.LookupEnv("COMPOSE_DISABLE_ENV_FILE"); ok {
		disabled, err := strconv.ParseBool(v)
		switch {
		case err != nil:
			return fmt.Errorf("COMPOSE_DISABLE_ENV_FILE is set in this shell's environment to %q, which docker compose does not accept as a boolean -- it stops with an error on it, and would on every command this installer runs; unset it (or set it to false) and rerun", v)
		case disabled:
			return fmt.Errorf("COMPOSE_DISABLE_ENV_FILE is set in this shell's environment to %q, so docker compose skips the project's .env: a plain `docker compose up -d` from here would not see the COMPOSE_FILE entry this install adds there, and would boot the upstream image against the `bloodtrail` driver setting; unset it (or set it to false) and rerun", v)
		}
	}
	return nil
}

// checkRollbackEnvironment refuses the shell settings of
// checkComposeEnvironment that make docker compose leave the project's .env
// unread: the commands rollback runs, the `up -d` that restarts the deployment
// among them, would take image tags, ports and passwords the compose files
// name by variable from somewhere else, or from nowhere. The other settings
// there do not matter to it, since it names every file with -f.
func checkRollbackEnvironment() error {
	files, disabled := os.Getenv("COMPOSE_ENV_FILES"), os.Getenv("COMPOSE_DISABLE_ENV_FILE")
	_, set := os.LookupEnv("COMPOSE_DISABLE_ENV_FILE")
	off, err := strconv.ParseBool(disabled)
	switch {
	case files != "":
		return fmt.Errorf("COMPOSE_ENV_FILES is set in this shell's environment to %q, so docker compose reads those env files instead of the project's .env, and rollback would restart the deployment without the settings .env holds; unset it and rerun; nothing has been changed", files)
	case set && err != nil:
		return fmt.Errorf("COMPOSE_DISABLE_ENV_FILE is set in this shell's environment to %q, which docker compose does not accept as a boolean -- it stops with an error on it, and would on every command rollback runs; unset it (or set it to false) and rerun; nothing has been changed", disabled)
	case set && off:
		return fmt.Errorf("COMPOSE_DISABLE_ENV_FILE is set in this shell's environment to %q, so docker compose skips the project's .env, and rollback would restart the deployment without the settings .env holds; unset it (or set it to false) and rerun; nothing has been changed", disabled)
	}
	return nil
}

// discoveredProject returns the files docker compose loads on its own in dir
// when it is given neither -f nor COMPOSE_FILE: the first of
// compose.DefaultFileNames that exists there as the base file, then the first
// of compose.DefaultOverrideFileNames beside it -- "" for either that is not
// there. (With no base file in dir compose goes on to look in the parent
// directories, but whatever it finds there is not this project either.)
func discoveredProject(dir string) (base, override string) {
	if base = firstExisting(dir, compose.DefaultFileNames()); base != "" {
		override = firstExisting(dir, compose.DefaultOverrideFileNames())
	}
	return base, override
}

func firstExisting(dir string, names []string) string {
	for _, name := range names {
		if p := filepath.Join(dir, name); fileExists(p) {
			return p
		}
	}
	return ""
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// isFile reports whether path is something compose can load as a file:
// there, and not a directory.
func isFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// imageExists reports whether the image can be found locally or in a registry
// without changing anything, so the check can run before the backup. It
// discards both commands' stdout; only success/failure matters.
func imageExists(ctx context.Context, runner dockerx.Runner, image string) bool {
	if _, err := runner.Run(ctx, nil, "docker", "image", "inspect", image); err == nil {
		return true
	}
	_, err := runner.Run(ctx, nil, "docker", "manifest", "inspect", image)
	return err == nil
}

// resolveImage confirms the target image exists. It never substitutes the
// moving alias for the same upstream release (alias) when a version-stamped
// target is missing: the alias is republished by the weekly image builds from
// main, so it can hold a driver no release ever shipped, and a released CLI
// that silently installed it would put an untested build on the operator's
// deployment under a version it does not match. The error names the alias
// instead, so taking it is an explicit --image choice -- or, when the alias is
// not there either, says that the upstream release has no BloodTrail image.
func resolveImage(ctx context.Context, deps Deps, target, alias string) (string, error) {
	if imageExists(ctx, deps.Runner, target) {
		return target, nil
	}
	if alias != "" && alias != target {
		if !imageExists(ctx, deps.Runner, alias) {
			return "", fmt.Errorf("target image %s, built for this installer's version, is neither present locally nor in a registry this host can reach, and neither is %s: there is no BloodTrail image for this BloodHound release here "+
				"(see \"Upstream versions\" in the README for the releases that have one); nothing has been changed", target, alias)
		}
		return "", fmt.Errorf("target image %s, built for this installer's version, is neither present locally nor in a registry; "+
			"its release may not be published for this upstream version yet. %s holds the newest driver build for this upstream "+
			"release, which may be unreleased; pass --image %s to install it anyway", target, alias, alias)
	}
	return "", fmt.Errorf("target image %s is neither present locally nor in a registry; build or pull it first", target)
}

// checkStockImage refuses an install whose rollback could not start the image
// it returns to, that of the bloodhound service stock: one that is neither on
// this host nor in a registry. An image on the host is enough, and one compose
// builds itself is not looked for.
func checkStockImage(ctx context.Context, runner dockerx.Runner, stock compose.Service) error {
	if stock.Image == "" || stock.Builds() || imageExists(ctx, runner, stock.Image) {
		return nil
	}
	return fmt.Errorf("the BloodHound image %s, which the compose files name and a later rollback would return to, is neither on this host nor in a registry this host can reach, so a rollback could not start it; "+
		"set BLOODHOUND_TAG in .env (or the image in your compose file) to the release that is running now, %s; if the image does exist, `docker pull %s` first; then rerun; nothing has been changed", stock.Image, hubTagForm, stock.Image)
}

// ensureImage puts image on the host if it is not there, for the platform the
// service that runs it sets, if any.
func ensureImage(ctx context.Context, runner dockerx.Runner, image, platform string, say func(string, ...any)) error {
	if _, err := runner.Run(ctx, nil, "docker", "image", "inspect", image); err == nil {
		return nil
	}
	say("    pulling %s", image)
	args := []string{"pull"}
	if platform != "" {
		args = append(args, "--platform", platform)
	}
	_, err := runner.Run(ctx, nil, "docker", append(args, image)...)
	return err
}

// sameImage reports whether two image references are the same one, which
// Docker prints without its default registry.
func sameImage(a, b string) bool {
	return strings.TrimPrefix(a, "docker.io/") == strings.TrimPrefix(b, "docker.io/")
}

// untouchedGraph names the copy of the graph a rollback returns to. Only a
// deployment that was on Neo4j has one to return to: an install that started
// on PostgreSQL never migrated anything, so the graph it goes back to is the
// PostgreSQL one it has been using all along.
func untouchedGraph(originalDriver string) string {
	if originalDriver == "neo4j" {
		return "the Neo4j graph this install migrates from stays as it is"
	}
	return "the PostgreSQL graph is not touched"
}

// ensureCurlImage puts the throwaway container the tool API is reached through
// on the host before anything is changed. It is otherwise pulled in the middle
// of the install, so a host without registry access finds out only once the
// migration is due, with the backup already taken.
func ensureCurlImage(ctx context.Context, runner dockerx.Runner, say func(string, ...any)) error {
	if err := ensureImage(ctx, runner, toolapi.CurlImage, "", say); err != nil {
		return fmt.Errorf("the migration reaches BloodHound's tool API through %s, which is not on this host and could not be pulled: %w", toolapi.CurlImage, err)
	}
	return nil
}

// bloodhoundCLILabel is the label "name" of the bloodhound service in the
// compose file bloodhound-cli writes.
const bloodhoundCLILabel = "bhce_bloodhound"

// Install performs inventory, backup, migration if needed, image swap, driver switch and verification.
func Install(ctx context.Context, deps Deps, opts Options) error {
	if err := opts.defaults(); err != nil {
		return err
	}
	deps.defaults()
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(deps.Out, format+"\n", a...) }

	if manifest.Exists(opts.ProjectDir) {
		return fmt.Errorf("a previous install did not complete or is still installed in %s; run `bloodtrail rollback` first", opts.ProjectDir)
	}
	if err := checkComposeEnvironment(); err != nil {
		return err
	}

	c, err := installHandle(deps.Runner, opts.ComposeFile, opts.ProjectDir)
	if err != nil {
		return err
	}
	// An entry the install writes, where there was none, replaces compose's
	// own file discovery, so it has to name what discovery found and the
	// installer has been addressing since: the base file and, when there is
	// one, the override beside it. Listing only the base file would drop that
	// override out of the operator's own `docker compose` commands from here
	// on.
	var baseFiles []string
	for _, f := range append([]string{c.File}, c.ExtraFiles...) {
		rel, _ := filepath.Rel(opts.ProjectDir, f)
		baseFiles = append(baseFiles, rel)
	}
	// The install rewrites .env near its end, after the backup, the manifest
	// and the migration. A .env it cannot rewrite would stop it there, with the
	// manifest saved -- which makes the next install refuse until a rollback --
	// over something known from the start, so whether it can is settled first.
	envPath := filepath.Join(opts.ProjectDir, ".env")
	entry := installOverrideEntry(opts.ProjectDir)
	if current, updated, err := installEnv(envPath, baseFiles, entry); err != nil {
		return fmt.Errorf("%w; nothing has been changed", err)
	} else if updated != current {
		if err := checkEnvWritable(envPath); err != nil {
			return fmt.Errorf("the install has to add its override to COMPOSE_FILE in .env, which it cannot rewrite: %w; fix that (let this user write .env, or run bloodtrail as its owner) and rerun; nothing has been changed", err)
		}
	}
	say("==> Inventory")
	inv, store, err := takeInventory(ctx, c)
	if err != nil {
		return err
	}
	if err := checkConnections(inv.Config, store, inv.ActiveDriver); err != nil {
		return err
	}
	if inv.NeverStarted {
		return fmt.Errorf("BloodHound has never started on the database %q of the %s service: it creates a database_switch table there whenever it starts, and there is none. "+
			"If the deployment is new, start it once (`docker compose up -d`), wait until it answers, and rerun; if BloodHound uses a database outside this project, an install onto it is not supported; nothing has been changed", store.Database, appDBService)
	}
	if inv.DriverErr != nil {
		return fmt.Errorf("%w; nothing has been changed", inv.DriverErr)
	}
	// The install checks the migrated graph against a count of the Neo4j one
	// (below), and stops if it cannot take that count. Finding out only then
	// meant a backup, a manifest and hours of migration had gone into a graph
	// that could not be verified, with the driver row already switched: so
	// what the migration is checked against has to be countable before
	// anything is asked or changed.
	if inv.ActiveDriver == "neo4j" && inv.CountErr != nil {
		return fmt.Errorf("counting the Neo4j graph: %w; the install checks the migrated graph against this count, so it needs cypher-shell and NEO4J_AUTH (as <user>/<password>) in the %s service; it stopped before changing anything", inv.CountErr, graphDBService)
	}
	if inv.ActiveDriver == "neo4j" && inv.Nodes == 0 {
		if err := checkNothingToLose(ctx, store); err != nil {
			return err
		}
	}
	// What a rollback returns to is the project without the installer's
	// override, which an earlier install may have left in it, and the driver
	// it ran on. With no manifest left, that install's record of the driver is
	// gone, and BloodTrail's own cannot stand in for it: the stock image does
	// not start on it. PostgreSQL holds the graph BloodTrail has kept, so
	// that is what the stock image comes back on.
	stock, err := withoutInstalledOverride(ctx, c, inv.Config, filepath.Join(opts.ProjectDir, compose.OverrideFileName))
	if err != nil {
		return err
	}
	originalRow, reinstall := inv.DriverRow, inv.ActiveDriver == driverName
	if reinstall {
		row := pgDriverName
		originalRow = &row
	}
	// The migration reaches BloodHound's tool API from a throwaway container
	// on one of the bloodhound service's networks; a service that has none
	// such, or a tool API that only listens on loopback, is known from the
	// configuration alone.
	var tool toolapi.Client
	var toolNetwork string
	if inv.ActiveDriver == "neo4j" {
		network, baseURL, err := toolAPIEndpoint(inv.Config)
		if err != nil {
			return fmt.Errorf("%w; nothing has been changed", err)
		}
		toolNetwork = network
		tool = toolapi.Client{BaseURL: baseURL, Transport: deps.NewToolAPITransport(network)}
	}
	// alias is the moving tag for this upstream release, named only in the
	// error for a derived target that is missing (resolveImage's doc): an
	// explicit --image is taken literally.
	target, alias := opts.Image, ""
	if target == "" {
		if inv.UpstreamTag == "" {
			return fmt.Errorf("the image %q does not name one BloodHound release, so which BloodTrail image goes with it cannot be told; set BLOODHOUND_TAG in .env (or the image in your compose file) "+
				"to the release that is running now, which BloodHound shows in its navigation menu, %s; or pass --image; nothing has been changed", inv.Image, hubTagForm)
		}
		alias = opts.ImageRepo + ":" + inv.UpstreamTag
		target = alias
		if opts.DriverVersion != "" {
			target = alias + "-bt" + opts.DriverVersion
		}
	}
	if err := checkSchema(ctx, store, stock.Image, target); err != nil {
		return err
	}
	if err := checkStockImage(ctx, deps.Runner, stock); err != nil {
		return err
	}
	say("    project:        %s", inv.Config.Name)
	say("    current image:  %s", inv.Image)
	if running := runningImage(ctx, c, bloodhoundService); running != noContainer && !sameImage(running, inv.Image) {
		say("    running image:  %s (the compose files name the current image above, which the container does not run yet)", running)
	}
	say("    target image:   %s", target)
	say("    active driver:  %s (row present: %v)", inv.ActiveDriver, inv.DriverRow != nil)
	say("    graph size:     %d nodes, %d edges (from %s)", inv.Nodes, inv.Edges, inv.CountSource)
	say("    host memory:    %.1f GiB", inv.HostMemoryGiB)
	if inv.ActiveDriver == "neo4j" {
		say("    the graph will be migrated from Neo4j to PostgreSQL (this can take a long time on large graphs)")
	}
	if reinstall {
		say("    this deployment already runs BloodTrail, but has no install manifest: a later `bloodtrail rollback` will bring %s back on PostgreSQL, whatever it ran on before BloodTrail", stock.Image)
	}
	if !opts.Yes && !deps.Confirm("Proceed with the installation?") {
		return errors.New("aborted by user")
	}

	say("==> Checking target image availability")
	if target, err = resolveImage(ctx, deps, target, alias); err != nil {
		return err
	}
	if inv.ActiveDriver == "neo4j" {
		if err := ensureCurlImage(ctx, deps.Runner, say); err != nil {
			return err
		}
		// Asked before the backup: a tool API the curl container cannot
		// reach, or a migrator already busy, used to show only once the
		// migration was due, with the backup and the manifest in place.
		if err := checkToolAPI(ctx, tool, toolNetwork); err != nil {
			return err
		}
	}

	// Pulled now rather than by the `up -d` at the end, which on a large graph
	// is hours of migration away.
	if err := ensureImage(ctx, deps.Runner, target, stock.Platform, say); err != nil {
		return fmt.Errorf("the target image %s is not on this host and could not be pulled: %w; nothing has been changed", target, err)
	}

	say("==> Backup")
	backupDir, err := backup.NewDir(opts.ProjectDir, opts.Now())
	if err != nil {
		return err
	}
	if err := backup.DumpDatabase(ctx, c, appDBService, inv.PGUser, inv.PGDB, filepath.Join(backupDir, "app-db.dump")); err != nil {
		return err
	}
	if err := backup.CopyFiles(backupDir, opts.ComposeFile, filepath.Join(opts.ProjectDir, ".env")); err != nil {
		return err
	}
	say("    written to %s", backupDir)

	// The manifest is saved now, with everything already known, so that a
	// failure anywhere from here on (including inside the migration, which
	// may already have flipped the live driver to pg) leaves `bloodtrail
	// rollback` able to find an installation to undo.
	overridePath := filepath.Join(opts.ProjectDir, compose.OverrideFileName)
	// Read now whether the project already pins its file list: the install
	// is about to write a COMPOSE_FILE entry if it does not, and only
	// rollback's own record can tell it afterwards whether the line was
	// there before (compose.RemoveComposeFileLine). Nothing else writes
	// .env between here and that write, and an unreadable or absent file
	// means no entry, which the write below handles on its own.
	// ComposeFiles refuses an entry that lists no files, so an empty result
	// here means there is no line at all.
	envProbe, _ := os.ReadFile(filepath.Join(opts.ProjectDir, ".env"))
	probed, err := compose.ComposeFiles(string(envProbe))
	if err != nil {
		return fmt.Errorf(".env: %w", err)
	}
	envComposeFileCreated := len(probed) == 0
	// The manifest records the list the entry it creates is written with, so
	// rollback can tell whether the line still names just that.
	var envComposeFileWritten []string
	if envComposeFileCreated {
		envComposeFileWritten = append(append([]string(nil), baseFiles...), compose.OverrideFileName)
	}
	m := manifest.Manifest{
		InstallerVersion: deps.InstallerVersion, InstalledAt: opts.Now().UTC().Format(time.RFC3339),
		ComposeFile: opts.ComposeFile, ProjectDir: opts.ProjectDir, ProjectName: inv.Config.Name,
		OriginalImage: stock.Image, OriginalDriverRow: originalRow, BackupDir: backupDir,
		OverrideFile: overridePath, TargetImage: target, UpstreamTag: inv.UpstreamTag,
		PGUser: inv.PGUser, PGDatabase: inv.PGDB,
		EnvComposeFileCreated: envComposeFileCreated, EnvComposeFileWritten: envComposeFileWritten,
		PostgresGraphChanged: new(bool),
	}
	if err := m.Save(opts.ProjectDir); err != nil {
		return fmt.Errorf("saving manifest: %w", err)
	}
	rollbackHint := fmt.Sprintf("run `bloodtrail rollback` to restore the original driver and image (%s); backup in %s",
		untouchedGraph(inv.ActiveDriver), backupDir)

	if inv.ActiveDriver == "neo4j" {
		// BloodHound's migrator only inserts: run against a PostgreSQL graph
		// an earlier migration already filled, it collides with the unique
		// object id index at the first node, logs the failure and returns to
		// idle. The node count would still be non-zero from that earlier run,
		// so without this check the installer would happily switch the
		// deployment onto a stale graph and lose everything ingested into
		// Neo4j since.
		replace, err := checkPostgresGraphEmpty(ctx, opts, store, backupDir, rollbackHint)
		if err != nil {
			return err
		}
		// Recorded before the graph is touched, for `rollback
		// --keep-postgres`: from here on PostgreSQL may hold part of a
		// migration (manifest.Manifest.PostgresGraphChanged).
		changed := true
		m.PostgresGraphChanged = &changed
		if err := m.Save(opts.ProjectDir); err != nil {
			return fmt.Errorf("saving manifest: %w; %s", err, rollbackHint)
		}
		// And in PostgreSQL itself, where it outlives this manifest: a
		// rollback deletes the manifest, and a later `rollback
		// --keep-postgres` must still find that a migration into this graph
		// never completed (dbswitch.Store.MarkMigrationStarted). Cleared with
		// the switch to BloodTrail below, once every check has passed.
		if err := store.MarkMigrationStarted(ctx); err != nil {
			return fmt.Errorf("recording the migration in PostgreSQL: %w; %s", err, rollbackHint)
		}
		if replace.nodes > 0 {
			say("    clearing %d nodes and %d edges left in PostgreSQL by an earlier migration", replace.nodes, replace.edges)
			if err := store.ClearGraph(ctx); err != nil {
				return fmt.Errorf("clearing the PostgreSQL graph: %w; %s", err, rollbackHint)
			}
		}
		say("==> Migrating graph from Neo4j to PostgreSQL")
		// The bloodhound service is not recreated by a failed install followed
		// by a rollback, so its log can already carry a failure line from an
		// earlier attempt; remember how much log there was before this
		// migration so only what it appends gets scanned for one.
		preLogs, err := c.Logs(ctx, bloodhoundService)
		if err != nil {
			return fmt.Errorf("reading %s logs before the migration: %w; %s", bloodhoundService, err, rollbackHint)
		}
		// The migrator runs inside the bloodhound server, and its state
		// machine resets to "idle" if that container restarts -- which
		// WaitUntilIdle cannot tell apart from completion. Capture the
		// container's identity (id + start time) before starting, so a
		// restart anywhere inside the migration window is detected instead
		// of read as success.
		epochBefore, err := bloodhoundContainerEpoch(ctx, c)
		if err != nil {
			return fmt.Errorf("reading the %s container's identity before the migration: %w; %s", bloodhoundService, err, rollbackHint)
		}
		if err := tool.MigrateNeoToPG(ctx, migrationPoll, opts.MigrationTimeout); err != nil {
			return fmt.Errorf("the migration reported an error: %w; BloodHound's migrator may already have switched the active driver to pg; %s", err, rollbackHint)
		}
		epochAfter, err := bloodhoundContainerEpoch(ctx, c)
		if err != nil {
			return fmt.Errorf("reading the %s container's identity after the migration: %w; %s", bloodhoundService, err, rollbackHint)
		}
		if epochAfter != epochBefore {
			return fmt.Errorf("the %s container restarted during the migration; its migrator resets to idle on boot, so the reported completion cannot be trusted; %s", bloodhoundService, rollbackHint)
		}
		// Count Neo4j AFTER the migration finished, not before: BloodHound
		// keeps ingesting into Neo4j right up to the driver switch, so only
		// a post-migration count also covers whatever landed mid-migration
		// (which the migrator may not have carried over). And the count is
		// required, not best-effort: without it a partial migration has no
		// backstop at all -- a failed recount used to fall through with any
		// nonzero node count and silently bless whatever arrived.
		freshNodes, freshEdges, freshErr := neo4jCounts(ctx, c, inv.Config)
		if freshErr != nil {
			return fmt.Errorf("counting the Neo4j graph after the migration: %w; the migrated graph cannot be verified against its source (cypher-shell and NEO4J_AUTH must be available in the graph-db service); %s", freshErr, rollbackHint)
		}
		nodes, edges, err := store.CountGraph(ctx)
		if err != nil {
			return fmt.Errorf("counting migrated graph: %w; %s", err, rollbackHint)
		}
		// The migrator reports per-object failures to the server log only and
		// still returns to idle, so a run that imported the nodes but dropped
		// every edge looks identical to a clean one from the API. Check what
		// arrived against what Neo4j holds now, then read the log.
		if nodes < freshNodes || edges < freshEdges {
			return fmt.Errorf("the migration moved %d nodes and %d edges into PostgreSQL but Neo4j now holds %d nodes and %d edges "+
				"(data ingested during the migration is not carried over -- pause ingestion for the install window); "+
				"BloodHound's migrator reports failures to its log only; %s", nodes, edges, freshNodes, freshEdges, rollbackHint)
		}
		if line, err := migratorFailureInLogs(ctx, c, len(preLogs)); err != nil {
			return fmt.Errorf("reading %s logs after the migration: %w; %s", bloodhoundService, err, rollbackHint)
		} else if line != "" {
			return fmt.Errorf("the migration logged a failure: %q; %s", line, rollbackHint)
		}
		say("    PostgreSQL now holds %d nodes and %d edges", nodes, edges)
	}

	say("==> Switching to the BloodTrail image and driver")
	// BloodTrail's first boot may adopt a snapshot file an earlier install
	// saved, and every writer the graph has had since -- the stock image
	// after a rollback, this install's own migration -- wrote it without the
	// watermark counter that file's proof rests on. Ending the lineage now,
	// with no BloodTrail process running, leaves every such file naming a
	// lineage PostgreSQL has left. It comes before the override and the driver
	// row, with which the operator's own `docker compose up -d` would start
	// BloodTrail too, should the install stop halfway. The stock image may keep
	// writing until `up` replaces it; that is harmless, since it stops before
	// BloodTrail loads.
	if err := store.EndWatermarkLineage(ctx); err != nil {
		return fmt.Errorf("ending the snapshot file watermark lineage: %w; %s", err, rollbackHint)
	}
	override := compose.Override{Service: bloodhoundService, Image: target, Environment: map[string]string{"bhe_graph_driver": driverName},
		StopGracePeriod: overrideStopGracePeriod(stock)}
	if err := writeOverrideFile(overridePath, []byte(override.Render())); err != nil {
		return fmt.Errorf("writing override: %w; %s", err, rollbackHint)
	}
	// Read again, not taken from the check at the start: the migration in
	// between can take hours, and whatever the operator changed in .env
	// meanwhile is not to be written over.
	current, updated, err := installEnv(envPath, baseFiles, entry)
	if err != nil {
		return fmt.Errorf("%w; %s", err, rollbackHint)
	}
	if updated != current {
		note, err := writeEnvFile(envPath, opts.ComposeFile, []byte(updated))
		if err != nil {
			return fmt.Errorf("writing .env: %w; %s", err, rollbackHint)
		}
		if note != "" {
			say("    %s", note)
		}
	}
	// An install that migrated ends the migration marker in the same
	// transaction as it switches the row: every check of the migrated graph
	// has passed by now.
	setDriver := store.Set
	if inv.ActiveDriver == "neo4j" {
		setDriver = store.SetEndingMigration
	}
	if err := setDriver(ctx, driverName); err != nil {
		return fmt.Errorf("setting database_switch: %w; %s", err, rollbackHint)
	}
	// For `rollback --keep-postgres`, which keeps the graph of an install
	// that switched even if the row is changed later
	// (manifest.Manifest.Switched). The row already names BloodTrail, which
	// is the record for a failure here.
	m.Switched = true
	if err := m.Save(opts.ProjectDir); err != nil {
		return fmt.Errorf("saving manifest: %w; %s", err, rollbackHint)
	}
	c = c.WithExtraFile(overridePath)
	if err := c.Up(ctx); err != nil {
		return fmt.Errorf("docker compose up: %w; %s", err, rollbackHint)
	}

	say("==> Verifying")
	if err := runVerification(ctx, deps, opts, c); err != nil {
		return fmt.Errorf("the image and driver switch completed, but verification failed: %w; run `bloodtrail rollback` to revert if needed", err)
	}
	if stock.Label("name") == bloodhoundCLILabel {
		say("    note: this deployment looks like one bloodhound-cli made. Its commands that start BloodHound (up, resetpwd) load its own compose file alone, without BloodTrail's override, and the stock image then stops with %q. Start it with `docker compose up -d` in %s instead, which also puts that right; no data is lost", "unknown graphdb driver name", opts.ProjectDir)
	}
	return nil
}

// checkNothingToLose refuses to migrate a Neo4j graph of no nodes while
// PostgreSQL holds a graph (store): the migration could only be refused later,
// or, with --replace-postgres-graph, replace that graph with nothing.
// BloodHound writes a node of its own when it first starts on a graph, so an
// empty Neo4j graph is one it has never run on, and the deployment is most
// likely on PostgreSQL under a setting the installer does not see, beside a
// Neo4j service that is merely started with it.
func checkNothingToLose(ctx context.Context, store dbswitch.Store) error {
	nodes, edges, err := store.CountGraph(ctx)
	if err != nil {
		return fmt.Errorf("counting the PostgreSQL graph, the Neo4j one being empty: %w; nothing has been changed", err)
	}
	if nodes == 0 {
		return nil
	}
	return fmt.Errorf("the Neo4j graph this install would migrate from is empty, while PostgreSQL holds %d nodes and %d edges, which a migration could only replace with nothing. BloodHound writes a node of its own when it first starts on a graph, "+
		"so it has never run on that Neo4j: most likely it runs on PostgreSQL, under a setting this installer does not see. If so, set bhe_graph_driver=pg in the %s service's environment and rerun, which installs onto the PostgreSQL graph with no migration "+
		"(a database_switch row naming neo4j wins over that setting and has to go first); nothing has been changed", nodes, edges, bloodhoundService)
}

// withoutInstalledOverride is the bloodhound service of the project c names
// (resolved as cfg) without the installer's override file among its files.
func withoutInstalledOverride(ctx context.Context, c dockerx.Compose, cfg compose.Config, override string) (compose.Service, error) {
	files := append([]string{c.File}, c.ExtraFiles...)
	own := slices.DeleteFunc(slices.Clone(files), func(f string) bool { return f == override })
	if len(own) == len(files) || len(own) == 0 {
		return cfg.Services[bloodhoundService], nil
	}
	c.File, c.ExtraFiles = own[0], own[1:]
	cfg, err := readConfig(ctx, c)
	if err != nil {
		return compose.Service{}, fmt.Errorf("%w (without %s)", err, compose.OverrideFileName)
	}
	return cfg.Services[bloodhoundService], nil
}

// readConfig is the resolved configuration of the project c names.
func readConfig(ctx context.Context, c dockerx.Compose) (compose.Config, error) {
	raw, err := c.ConfigJSON(ctx)
	if err != nil {
		return compose.Config{}, fmt.Errorf("reading compose config: %w", err)
	}
	return compose.ParseConfig(raw)
}

// toolAPIEndpoint works out how the migration reaches BloodHound's tool API,
// which is not published on the host: the Docker network a throwaway curl
// container joins, and the URL it asks. The bloodhound service's name is a
// DNS alias on every network it is attached to, so any of them does; the
// project's default network is preferred when the service is on it (which a
// service that lists no networks is), else the first of its networks by key.
// A service with a network_mode is on no such network -- host shares the
// host's network, none has none, and service: and container: share another
// container's, where the service's name resolves to nothing -- and is
// refused. The port is toolAPIPortOf's.
func toolAPIEndpoint(cfg compose.Config) (network, baseURL string, err error) {
	svc := cfg.Services[bloodhoundService]
	if svc.NetworkMode != "" {
		return "", "", fmt.Errorf("the %s service sets network_mode %q, so it is on no Compose network: the migration reaches BloodHound's tool API from a throwaway container that joins one of the service's networks and asks for it by name, "+
			"which host (the host's own network), none (no network) and service:/container: (another container's) all rule out; run the install with the service on its Compose networks, "+
			"or move the deployment to PostgreSQL with BloodHound's own migration first, after which the install migrates nothing", bloodhoundService, svc.NetworkMode)
	}
	port, err := toolAPIPortOf(svc)
	if err != nil {
		return "", "", err
	}
	key := compose.DefaultNetworkKey
	if len(svc.Networks) > 0 && !slices.Contains(svc.Networks, compose.DefaultNetworkKey) {
		key = slices.Min(svc.Networks)
	}
	return cfg.NetworkName(key), "http://" + bloodhoundService + ":" + port, nil
}

// toolAPIPortOf is the port BloodHound's tool API listens on: that of the
// service's bhe_metrics_port setting, host:port like upstream's default
// ":2112" (BloodHound reads its bhe_ settings without regard to case), or
// toolAPIPort without one. One that listens on loopback only cannot be
// reached from another container, and is refused, as is one that is not
// host:port (BloodHound would then fail to listen at all). A metrics_port set
// in BloodHound's configuration file instead is not seen here; the check of
// the tool API before the backup (checkToolAPI) is what finds it.
func toolAPIPortOf(svc compose.Service) (string, error) {
	var values []string
	for key, value := range svc.Environment {
		if strings.EqualFold(strings.TrimSpace(key), "bhe_metrics_port") {
			values = append(values, strings.TrimSpace(value))
		}
	}
	slices.Sort(values)
	switch values = slices.Compact(values); len(values) {
	case 0:
		return toolAPIPort, nil
	case 1:
	default:
		return "", fmt.Errorf("the %s service sets bhe_metrics_port more than once, to %q, under spellings that differ only in case, and which one BloodHound takes depends on the order of its environment; keep one", bloodhoundService, values)
	}
	host, port, err := net.SplitHostPort(values[0])
	if n, convErr := strconv.Atoi(port); err != nil || convErr != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("the %s service's bhe_metrics_port is %q, which is not host:port with a port number (BloodHound's default is \":2112\"); BloodHound's tool API, which the migration uses, cannot listen on it", bloodhoundService, values[0])
	}
	if ip := net.ParseIP(host); host == "localhost" || (ip != nil && ip.IsLoopback()) {
		return "", fmt.Errorf("the %s service's bhe_metrics_port is %q, so BloodHound's tool API listens on loopback only, where the container the migration reaches it from cannot; set it to \":%s\" for the install", bloodhoundService, values[0], port)
	}
	return port, nil
}

// checkToolAPI asks BloodHound's tool API for the migrator's state, before
// the install changes anything: an install that cannot reach it, or finds
// a migration under way, could not run its own.
func checkToolAPI(ctx context.Context, tool toolapi.Client, network string) error {
	state, err := tool.Status(ctx)
	if err != nil {
		return fmt.Errorf("BloodHound's tool API, which runs the migration, does not answer at %s from a container on the %s network: %w; "+
			"check that the %s service is running and attached to that network, and that the tool API listens on that port (BloodHound's metrics_port, bhe_metrics_port in the service's environment); nothing has been changed",
			tool.BaseURL, network, err, bloodhoundService)
	}
	if state != toolapi.StateIdle {
		return fmt.Errorf("BloodHound's migrator is %q, not %q: a migration is under way or being cancelled, and the install cannot start its own; wait for it to end and rerun; nothing has been changed", state, toolapi.StateIdle)
	}
	return nil
}

// stopGracePeriod is how long the override lets Docker wait for the
// bloodhound container to stop before it kills it. Docker's default is 10 s,
// and BloodTrail saves its snapshot file as it shuts down (with
// BLOODTRAIL_SNAPSHOT_DIR set): about 30 s at 4.9 million nodes and 49 million
// edges (27-30 s measured), and only once BloodHound has given its daemons
// up to a minute (DefaultServerShutdownTimeout upstream) to stop. 120 s
// covers that minute plus twice the measured save. A save cut short by the
// kill writes no file -- it goes through a temporary file and a rename -- so
// it costs only the next boot a load from PostgreSQL; and a container that
// stops sooner is not held for the rest.
const stopGracePeriod = 120 * time.Second

// overrideStopGracePeriod is the stop_grace_period the override sets on the
// bloodhound service: stopGracePeriod, unless the operator's own
// configuration already gives the service at least that, or a value the
// installer cannot read -- the override is merged last, so writing one would
// replace theirs.
func overrideStopGracePeriod(svc compose.Service) string {
	if own, set, ok := svc.GracePeriod(); set && (!ok || own >= stopGracePeriod) {
		return ""
	}
	return fmt.Sprintf("%ds", int(stopGracePeriod/time.Second))
}

// installEnv reads the project's .env (none is the same as an empty one) and
// works out what it becomes once the override is in COMPOSE_FILE: baseFiles
// is what a new entry names first (compose.AddOverrideEntry). It changes
// nothing; the two texts are equal when there is nothing to write.
//
// The result is read back the way compose reads it, and has to list what it
// was made to: a file name can hold characters that mean something else in
// .env, and an entry that loses them there names other files.
func installEnv(envPath string, baseFiles []string, entry compose.OverrideEntry) (current, updated string, err error) {
	data, err := os.ReadFile(envPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", "", fmt.Errorf("reading .env: %w", err)
	}
	updated, err = compose.AddOverrideEntry(string(data), baseFiles, entry)
	if err != nil {
		return "", "", fmt.Errorf(".env: %w", err)
	}
	if updated == string(data) {
		return updated, updated, nil
	}
	files, err := compose.ComposeFiles(string(data))
	if err != nil {
		return "", "", fmt.Errorf(".env: %w", err)
	}
	if len(files) == 0 {
		files = baseFiles
	}
	if listed, err := compose.ComposeFiles(updated); err != nil || !slices.Equal(withoutOverride(listed, entry), files) || len(listed) != len(files)+1 {
		return "", "", fmt.Errorf("docker compose could not read back the COMPOSE_FILE entry this install would write to .env, which has to name %q and %s: "+
			"a \" #\", a $, a quote or a : in a file's name, or in that of its directory, means something else there; rename the file (or the directory) and rerun", files, compose.OverrideFileName)
	}
	return string(data), updated, nil
}

// installOverrideEntry is the installer's override file as the install names
// it in COMPOSE_FILE. A new entry, and a list with a relative name in it, get
// the relative name: compose resolves relative names against the directory it
// is run from, which for a project whose .env is read there is the project
// directory, and that name moves with the project. A list in which every name
// is absolute was written to work from any directory, and gets the absolute
// path, so that it still does.
func installOverrideEntry(projectDir string) compose.OverrideEntry {
	return compose.OverrideEntry{Name: compose.OverrideFileName, Path: filepath.Join(projectDir, compose.OverrideFileName), Dir: projectDir}
}

// installedOverrideEntry is the override of the install m records, as an
// entry may name it: by the relative name the install writes into a list that
// has one, or by the absolute path it writes into a list of absolute paths --
// or by any other path to the same file, which an operator's edit may have
// left.
func installedOverrideEntry(m manifest.Manifest) compose.OverrideEntry {
	return compose.OverrideEntry{Name: compose.OverrideFileName, Path: m.OverrideFile, Dir: m.ProjectDir}
}

// migratorFailureMarkers are the phrases BloodHound's migrator logs when it
// cannot import an object, migrate a batch or assert a kind. It carries on and
// still returns to idle afterwards, so the log is the only evidence.
var migratorFailureMarkers = []string{"Failed importing", "Unable to migrate", "Unable to assert"}

// migratorFailureInLogs returns the first log line reporting a migration
// failure among the bytes the bloodhound service's log gained since preLen,
// or "" when there is none. The bloodhound container is not recreated by a
// failed install followed by a rollback, so its log can carry a failure line
// from an earlier migration attempt; scanning only what was appended keeps
// that stale line from blocking every later install. A log shorter than
// preLen means the container was recreated after all (nothing here
// guarantees it will not be), so the whole thing is scanned in that case.
func migratorFailureInLogs(ctx context.Context, c dockerx.Compose, preLen int) (string, error) {
	logs, err := c.Logs(ctx, bloodhoundService)
	if err != nil {
		return "", err
	}
	if preLen > len(logs) {
		preLen = 0
	}
	for _, line := range strings.Split(string(logs[preLen:]), "\n") {
		for _, marker := range migratorFailureMarkers {
			if strings.Contains(line, marker) {
				return strings.TrimSpace(line), nil
			}
		}
	}
	return "", nil
}

// graphCount is the size of a PostgreSQL graph.
type graphCount struct{ nodes, edges int64 }

// checkPostgresGraphEmpty refuses to start a migration when PostgreSQL already
// holds a graph, unless the caller asked for that graph to be replaced, in
// which case it returns the size of the graph to clear (zero for none). It
// changes nothing itself. Install refuses to run at all while a manifest from
// this install already sits in opts.ProjectDir, so an operator who hits the
// refusal below cannot simply rerun with --replace-postgres-graph: they have
// to roll back the install that saved it first.
//
// The usual way to get here is the operator who rolled back the plain way to
// upgrade BloodTrail: the deployment went back to its Neo4j graph from before
// that install, and PostgreSQL holds the graph BloodTrail kept, with
// everything ingested while it ran. When BloodTrail's watermark table is
// there and no migration into the graph is recorded as unfinished, the
// refusal points to `rollback --keep-postgres`, which keeps it, as well as to
// --replace-postgres-graph, which discards it -- saying what that check
// cannot rule out. A recorded unfinished migration points only to the
// replacement; a check that could not be made names both.
func checkPostgresGraphEmpty(ctx context.Context, opts Options, store dbswitch.Store, backupDir, rollbackHint string) (graphCount, error) {
	nodes, edges, err := store.CountGraph(ctx)
	if err != nil {
		return graphCount{}, fmt.Errorf("counting the PostgreSQL graph before migrating: %w; %s", err, rollbackHint)
	}
	if nodes == 0 {
		return graphCount{}, nil
	}
	if opts.ReplacePostgresGraph {
		return graphCount{nodes, edges}, nil
	}
	kept, err := store.HasWatermark(ctx)
	pending := false
	if err == nil && kept {
		pending, err = store.MigrationPending(ctx)
	}
	replaceIt := fmt.Sprintf("to replace it with the Neo4j graph, which discards what it holds, run `bloodtrail rollback`, then rerun with --replace-postgres-graph (the backup in %s holds the current state)", backupDir)
	switch {
	case err != nil:
		return graphCount{}, fmt.Errorf("PostgreSQL already holds %d nodes and %d edges; refusing to migrate on top of them. Whether BloodTrail kept that graph could not be checked (%v). "+
			"If it is the graph an earlier BloodTrail install kept and you rolled back to upgrade, run `bloodtrail rollback --keep-postgres` to keep it, which checks again (see \"Upgrading BloodTrail\" in the README); %s", nodes, edges, err, replaceIt)
	case kept && pending:
		return graphCount{}, fmt.Errorf("PostgreSQL already holds %d nodes and %d edges, and a migration into it was started and did not complete (an install that stopped during or after its migration, then rolled back), so it may hold only part of a graph; "+
			"refusing to migrate on top of it; %s", nodes, edges, replaceIt)
	case kept:
		return graphCount{}, fmt.Errorf("PostgreSQL already holds %d nodes and %d edges, and BloodTrail's watermark table: a BloodTrail server has run against this database, and no migration into it is recorded as unfinished. "+
			"If you rolled back the plain way to upgrade BloodTrail, this is the graph that install kept, with everything ingested while it ran, and --replace-postgres-graph would discard it; refusing to migrate on top of it. "+
			"The check cannot tell that graph from one changed since without BloodTrail, or from one a failed migration by a release before this one left. "+
			"To keep it, run `bloodtrail rollback --keep-postgres`, which undoes this install (it has changed nothing yet but take the backup in %s) and brings BloodHound back on this PostgreSQL graph, then run `bloodtrail install` again (see \"Upgrading BloodTrail\" in the README); %s", nodes, edges, backupDir, replaceIt)
	}
	return graphCount{}, fmt.Errorf("PostgreSQL already holds %d nodes and %d edges from an earlier migration or install; "+
		"refusing to migrate on top of them; run `bloodtrail rollback` first, then rerun with --replace-postgres-graph "+
		"to clear them (the backup in %s holds the current state)", nodes, edges, backupDir)
}

// runVerification checks the cheap and decisive things first: the driver
// setting names BloodTrail, the driver log line says the right image booted
// with the right driver, and it appears within seconds. The smoke test goes
// last because it ingests a fixture and triggers a full analysis, which on a
// real graph can run for a long time -- there is no sense paying for it to
// learn what the log already said.
func runVerification(ctx context.Context, deps Deps, opts Options, c dockerx.Compose) error {
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(deps.Out, format+"\n", a...) }
	cfg, err := checkDriverSetting(ctx, c)
	if err != nil {
		return err
	}
	say("    driver setting: %s", driverName)
	if infoLinesHidden(cfg) {
		image := cfg.Services[bloodhoundService].Image
		if err := waitForRunningImage(ctx, c, image); err != nil {
			return err
		}
		say("    the log level hides the driver's log line, so the driver setting and the running image, %s, are taken for it", image)
	} else {
		if err := waitForDriverLogLine(ctx, c); err != nil {
			return err
		}
		say("    driver log line present: %q", verify.DriverActiveMarker)
	}
	apiURL, client := opts.apiURL(cfg), opts.apiClient(deps.HTTP)
	if err := verify.WaitForAPI(ctx, client, apiURL, opts.VerifyTimeout); err != nil {
		return err
	}
	say("    API answers at %s", apiURL)
	if line := engineOffLine(ctx, c); line != "" {
		say("    WARNING: BloodTrail runs with its engine off, so every query goes to PostgreSQL and none is answered from memory: %s", line)
		say("    BLOODTRAIL_ENGINE=off, a dawgs version the engine has no rules for, or a failed startup self-check does that; the bloodhound logs say which (README: Log markers).")
	}
	if opts.AdminPassword != "" {
		smoke := verify.Smoke{Client: client, BaseURL: apiURL, User: opts.AdminUser, Password: opts.AdminPassword}
		switch err := smoke.Run(ctx, opts.VerifyTimeout); {
		case errors.Is(err, verify.ErrSmokeInconclusive):
			// Not a failure of the deployment, and not a pass either: it
			// is reported as what it is, and never with the line above.
			say("    WARNING: the smoke test is INCONCLUSIVE, not passed: %s", strings.TrimPrefix(err.Error(), verify.ErrSmokeInconclusive.Error()+": "))
			say("    The checks above stand on their own; the smoke test can only give a result on a deployment whose graph does not hold the fixture yet.")
		case err != nil:
			return fmt.Errorf("smoke test: %w", err)
		default:
			say("    fixture ingested, analysed and found through the search API")
		}
	}
	return nil
}

// checkDriverSetting requires that BloodHound boots the BloodTrail driver: the
// driver log line only says which one the current run booted, while the
// setting decides the next -- a row switched away since, through the tool API
// or by hand, sends the next restart back to the stock driver. The setting is
// what BloodHound reads (resolveDriver). It returns the project's
// configuration, which the rest of the verification goes by.
func checkDriverSetting(ctx context.Context, c dockerx.Compose) (compose.Config, error) {
	cfg, err := readConfig(ctx, c)
	if err != nil {
		return cfg, err
	}
	if _, ok := cfg.Services[bloodhoundService]; !ok {
		return cfg, fmt.Errorf("compose project %q has no %q service", cfg.Name, bloodhoundService)
	}
	row, present, err := appDBStore(c, cfg).Read(ctx)
	if err != nil {
		return cfg, fmt.Errorf("reading database_switch: %w", err)
	}
	active, err := resolveDriver(row, present, cfg)
	if err != nil {
		return cfg, err
	}
	if active != driverName {
		source := "the database_switch row"
		if !present {
			source = "the graph_driver setting of the " + bloodhoundService + " service, there being no database_switch row"
		}
		return cfg, fmt.Errorf("BloodHound boots the %q graph driver, not %q (%s says so), so a restart puts the stock driver back whatever image runs; "+
			"switch the driver back to %s and restart the %s service, or run `bloodtrail rollback`", active, driverName, source, driverName, bloodhoundService)
	}
	return cfg, nil
}

// engineOffLine returns the line in what the bloodhound container has logged
// since its current run started that says BloodTrail's engine is off -- the
// driver's own marker reporting engine false, or one of the engine's
// "engine disabled" errors -- or "" when there is none, or the log cannot be
// read (this is a warning, after checks that passed). Asked once the API
// answers, by which time the startup self-check has usually run. BloodHound
// logs JSON by default and logfmt text with bhe_enable_text_logger, so both
// spellings of the attribute are looked for.
func engineOffLine(ctx context.Context, c dockerx.Compose) string {
	container, err := c.RunningContainer(ctx, bloodhoundService)
	if err != nil {
		return ""
	}
	logs, err := c.LogsSince(ctx, bloodhoundService, container.StartedAt)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(logs), "\n") {
		off := strings.Contains(line, verify.DriverActiveMarker) && (strings.Contains(line, `"engine":false`) || strings.Contains(line, "engine=false"))
		if off || strings.Contains(line, "engine disabled") {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

// waitForDriverLogLine waits for the driver's marker in what the bloodhound
// container has logged since its current run started (verify.LogsContain). A
// service that has no running container yet, right after `up`, is waited for
// like a marker that has not been logged yet.
func waitForDriverLogLine(ctx context.Context, c dockerx.Compose) error {
	var notRunning error
	for attempt := 0; attempt < logMarkerAttempts; attempt++ {
		ok, err := verify.LogsContain(ctx, c, bloodhoundService, verify.DriverActiveMarker)
		switch {
		case errors.Is(err, dockerx.ErrNoRunningContainer):
			notRunning = err
		case err != nil:
			return err
		case ok:
			return nil
		default:
			notRunning = nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(logMarkerPoll):
		}
	}
	if notRunning != nil {
		return fmt.Errorf("the %s service never came up to log %q: %w", bloodhoundService, verify.DriverActiveMarker, notRunning)
	}
	return fmt.Errorf("the %s service never logged %q since its current start; the image may not contain the driver", bloodhoundService, verify.DriverActiveMarker)
}

// waitForRunningImage waits for the bloodhound container to run image, the one
// the compose files name. It stands in for the driver's log line on a
// deployment whose log level hides that: with the driver setting on
// BloodTrail, an image without the driver stops at startup, so that BloodTrail
// runs is then settled by the API answering.
func waitForRunningImage(ctx context.Context, c dockerx.Compose, image string) error {
	var running string
	for attempt := 0; attempt < logMarkerAttempts; attempt++ {
		if running = runningImage(ctx, c, bloodhoundService); running == image {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(logMarkerPoll):
		}
	}
	if running == noContainer {
		return fmt.Errorf("the %s service never came up", bloodhoundService)
	}
	return fmt.Errorf("the %s service runs the image %s, not %s, which the compose files name; run `docker compose up -d`", bloodhoundService, running, image)
}

// Rollback restores the original image and driver recorded in the manifest.
// It trusts the manifest (not opts) for the compose file, project directory
// and PostgreSQL credentials, so a rollback invoked from elsewhere still
// targets the recorded installation -- wherever that is now
// (locateInstallation).
//
// With opts.KeepPostgres it restores everything but the driver: the row is
// written as pg, so the original image comes back on the PostgreSQL graph
// BloodTrail has kept rather than on the graph the deployment had before the
// install -- the first step of moving to another BloodTrail release, which an
// install onto that pg deployment then finishes with no migration. It keeps
// only a graph BloodTrail kept (checkKeepPostgres).
func Rollback(ctx context.Context, deps Deps, opts Options) error {
	if err := opts.defaults(); err != nil {
		return err
	}
	deps.defaults()
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(deps.Out, format+"\n", a...) }

	m, err := manifest.Load(opts.ProjectDir)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("no BloodTrail installation found in %s: %w", opts.ProjectDir, err)
	} else if err != nil {
		return fmt.Errorf("the install manifest %s cannot be used: %w", manifest.Path(opts.ProjectDir), err)
	}
	recordedDir := m.ProjectDir
	if m, err = locateInstallation(m, opts.ProjectDir); err != nil {
		return err
	}
	if err := checkRollbackEnvironment(); err != nil {
		return err
	}
	if err := checkProjectName(m); err != nil {
		return err
	}
	// The command that finishes this rollback once whatever stopped it is
	// fixed. A --keep-postgres one finished without the flag would restore the
	// driver setting from before the install after all.
	rerun := "rerun `bloodtrail rollback`"
	if opts.KeepPostgres {
		rerun = "rerun `bloodtrail rollback --keep-postgres`"
	}
	if m.KeepPostgres && !opts.KeepPostgres {
		say("    a `bloodtrail rollback --keep-postgres` of this install was started: this one restores the driver setting from before the install instead, and with it the database the graph was in then; to keep the current PostgreSQL graph, run that command again instead")
	}

	// Rollback changes the deployment exactly as much as install does -- the
	// driver row, the compose files, a restart onto another image -- so it
	// asks the same way, and --yes skips the question the same way.
	say("    project:        %s (%s)", m.ProjectName, m.ProjectDir)
	if m.ProjectDir != recordedDir && filepath.IsAbs(recordedDir) {
		say("                    (installed in %s, which is gone; its files are looked for here)", recordedDir)
	}
	c, err := composeHandle(deps.Runner, m.ComposeFile, m.ProjectDir)
	if err != nil {
		return err
	}
	if !isFile(c.File) {
		return fmt.Errorf("the compose file this install recorded, %s, does not exist, and COMPOSE_FILE in %s does not list others in its place, so there is no project to restore; "+
			"put the file back, or, if it was renamed, list the file it is now in COMPOSE_FILE, then %s; nothing has been changed", m.ComposeFile, filepath.Join(m.ProjectDir, ".env"), rerun)
	}
	store := dbswitch.Store{Compose: c, Service: appDBService, User: m.PGUser, Database: m.PGDatabase}

	// What rollback makes of .env, and whether it can write it (further down),
	// is settled before anything is changed: found out later, it would leave
	// the driver row restored and the override file deleted while COMPOSE_FILE
	// still names it -- a deployment docker compose cannot load -- and, for an
	// .env that needs no change at all, fail every rerun the same way.
	envPath := filepath.Join(m.ProjectDir, ".env")
	before, planned, _, hasEnv, err := envRestore(envPath, m)
	if err != nil {
		return fmt.Errorf("%w; fix that and %s; nothing has been changed", err, rerun)
	}
	// So is whether the project it restores can start. One whose configuration
	// cannot be read is not held back: the installation is older than this
	// check, and what the restart makes of it is said there.
	image, nameHint := m.OriginalImage, ""
	var restoredCfg compose.Config
	restoredProject, err := restoredHandle(deps.Runner, m, planned)
	if err == nil {
		restoredCfg, err = readConfig(ctx, restoredProject)
	}
	if err != nil {
		say("    note: the project as this rollback restores it could not be read, so whether it can start is not checked: %v", err)
	} else {
		if err := checkHiddenProjectName(m, restoredCfg, planned); err != nil {
			return err
		}
		if renamed(m, restoredCfg) {
			nameHint = fmt.Sprintf(" (docker compose calls this project %q now, and BloodTrail was installed into it as %q, so containers started under that name are not found; if those are the ones running, run this with %s=%s)",
				restoredCfg.Name, m.ProjectName, projectNameVariable, m.ProjectName)
			say("    note: docker compose calls this project %q now; it was %q at the install", restoredCfg.Name, m.ProjectName)
		}
		if configured := restoredCfg.Services[bloodhoundService].Image; configured != "" {
			image = configured
		}
	}
	say("    restore image:  %s", image)
	if !sameImage(image, m.OriginalImage) {
		say("                    (what the compose files name now; it was %s at the install)", m.OriginalImage)
	}
	// Said, not refused: the release may be the one the install itself moved
	// on from, and going back to it is what this command is for.
	if older := olderThanDatabase(ctx, store, image); older != "" {
		say("    note: %s; unless you mean to go back to that release, set BLOODHOUND_TAG in .env (or the image in your compose file) to the one that has been running, or a newer one, %s, first", older, hubTagForm)
	}
	switch {
	case opts.KeepPostgres:
		say("    restore driver: %s (--keep-postgres: the original image comes back on the PostgreSQL graph BloodTrail has kept)", pgDriverName)
	case m.OriginalDriverRow != nil:
		say("    restore driver: %s", *m.OriginalDriverRow)
	default:
		say("    restore driver: none (the row is deleted)")
	}
	if !opts.KeepPostgres {
		if err := checkNeo4jIsThere(restoredCfg, m.OriginalDriverRow, rerun); err != nil {
			return err
		}
	}
	if !opts.Yes && !deps.Confirm("Proceed with the rollback?") {
		return errors.New("aborted by user")
	}

	if hasEnv && planned != before {
		if err := checkEnvWritable(envPath); err != nil {
			return fmt.Errorf("rollback has to take its override out of COMPOSE_FILE in .env, which it cannot rewrite: %w; fix that (let this user write .env, or run bloodtrail as its owner) and %s; nothing has been changed", err, rerun)
		}
	}
	// Whether rollback can restart the project it restores is settled here as
	// well. It runs compose with --project-directory <the .env's directory>,
	// but docker compose takes the project directory of the operator's own
	// commands from the restored project's first file, and relative paths in
	// the compose files -- a bind mount such as ./pgdata -- resolve against
	// it: where the two differ a restart from here could recreate a service
	// with its data on another path, which is what install refuses to set up
	// (checkProjectDirectory). Rollback then does everything else and leaves
	// the restart to the operator.
	first, restoreDir, elsewhere := restoredProjectDirectory(planned, m)

	keeping := opts.KeepPostgres && !m.KeepPostgres
	if keeping {
		if err := checkKeepPostgres(ctx, store, m); err != nil {
			return fmt.Errorf("%w%s", err, nameHint)
		}
	}
	if elsewhere {
		if image != "" && !imageExists(ctx, deps.Runner, image) {
			say("    note: the image %s is neither on this host nor in a registry this host can reach, so the restart this rollback leaves to you will fail until it is", image)
		}
	} else if err := ensureRestoredImages(ctx, deps.Runner, restoredCfg, !opts.KeepPostgres && restoresNeo4j(restoredCfg, m.OriginalDriverRow), rerun, say); err != nil {
		return err
	}
	if keeping {
		// Saved before the row is written: a rerun finds pg there, which
		// is what the migrator leaves after a failed install too.
		m.KeepPostgres = true
		if err := m.Save(opts.ProjectDir); err != nil {
			return fmt.Errorf("recording the --keep-postgres rollback in the install manifest: %w; nothing has been changed", err)
		}
	}

	say("==> Restoring the graph driver setting")
	var restoreErr error
	switch {
	case opts.KeepPostgres:
		restoreErr = store.Set(ctx, pgDriverName)
	case m.OriginalDriverRow != nil:
		restoreErr = store.Set(ctx, *m.OriginalDriverRow)
	default:
		restoreErr = store.Delete(ctx)
	}
	if restoreErr != nil {
		return fmt.Errorf("restoring database_switch: %w (the override file is still in place; fix the database and %s)%s", restoreErr, rerun, nameHint)
	}

	say("==> Restoring compose configuration")
	if err := os.Remove(m.OverrideFile); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("deleting the override file: %w; fix that and %s", err, rerun)
	}
	// Read again rather than taken from the check above, so that what is
	// written is worked out from the file as it is now.
	current, restoredEnv, note, exists, err := envRestore(envPath, m)
	if err != nil {
		return fmt.Errorf("%w; fix that and %s", err, rerun)
	}
	if exists {
		if note != "" {
			say("    %s", note)
		}
		if restoredEnv != current {
			note, err := writeEnvFile(envPath, m.ComposeFile, []byte(restoredEnv))
			if err != nil {
				return fmt.Errorf("writing .env: %w; fix that and %s", err, rerun)
			}
			if note != "" {
				say("    %s", note)
			}
		}
		// The restart below skips a listed file that is not there, so that a
		// rollback works for the operator who deleted the override and left
		// its entry; docker compose itself stops on such a file, which the
		// operator finds out with their next command unless told here.
		if gone := missingListedFiles(restoredEnv, m.ProjectDir); len(gone) > 0 {
			say("    note: COMPOSE_FILE in .env still lists %s, which does not exist: docker compose cannot load the project from .env until it is put back or taken out of the list", strings.Join(gone, ", "))
		}
	}

	if elsewhere {
		say("==> Not restarting: the restored project loads from another directory")
	} else if sameImage(image, m.OriginalImage) {
		say("==> Restarting with the original image %s", image)
	} else {
		say("==> Restarting with %s", image)
	}
	// Everything that makes the deployment BloodTrail is undone by this point,
	// so a failure from here on is about the deployment coming back up, not
	// about the rollback being incomplete. Say so: the manifest is still
	// there, and rerunning rollback picks up where this left off.
	restored := "the driver row and the compose files are already restored; " + rerun + " once the deployment can start"
	restarted, err := composeHandle(deps.Runner, m.ComposeFile, m.ProjectDir)
	if err != nil {
		return fmt.Errorf("%w (%s)", err, restored)
	}
	// The stock image owns the graph from here on and writes it without the
	// watermark counter. On the restart path BloodTrail has stopped -- its
	// last snapshot file save is behind it -- so ending the lineage now
	// leaves any file it saved unadoptable by whatever brings BloodTrail
	// back: a reinstall ends the lineage again anyway, but a BloodTrail
	// started any other way would otherwise find the counter exactly where
	// the file left it. When the restart is left to the operator
	// (elsewhere), BloodTrail is still running as the lineage ends. The
	// statement also advances the counter, which BloodTrail never resolves,
	// so it saves no file from then on -- unless a rebuild it adopts before
	// the operator restarts reads the new lineage, after which a file it
	// saves names that lineage and stays adoptable by a BloodTrail started
	// by hand after the stock image has written the graph (a reinstall still
	// ends the lineage first). So the operator is told to end it again once
	// the original image runs, or to delete the file
	// (lineageLeftToTheOperator). Addressed through the restored project,
	// since the override file is gone.
	restoredStore := dbswitch.Store{Compose: restarted, Service: appDBService, User: m.PGUser, Database: m.PGDatabase}
	if elsewhere {
		for _, line := range restartLeftToTheOperator(first, restoreDir, m.ProjectDir) {
			say("    %s", line)
		}
	} else if err := upRestored(ctx, restarted, say); err != nil {
		// A failed up can still have started the stock image -- compose
		// reports the first service that failed, not the ones it already
		// started -- and nothing says the operator reruns rollback before
		// it writes. Ending the lineage costs only a rebuild if it did not.
		if lineageErr := restoredStore.EndWatermarkLineage(ctx); lineageErr != nil {
			return fmt.Errorf("restarting with the original image: %w (%s; ending the snapshot file watermark lineage failed too: %v)", err, restored, lineageErr)
		}
		return fmt.Errorf("restarting with the original image: %w (%s)", err, restored)
	}
	if err := restoredStore.EndWatermarkLineage(ctx); err != nil {
		if elsewhere {
			return fmt.Errorf("ending the snapshot file watermark lineage: %w (the driver row and the compose files are already restored; %s to finish)", err, rerun)
		}
		return fmt.Errorf("ending the snapshot file watermark lineage: %w (the original image is running again; %s to finish)", err, rerun)
	}
	if elsewhere {
		for _, line := range lineageLeftToTheOperator(m.PGUser, m.PGDatabase) {
			say("    %s", line)
		}
	}
	if !elsewhere {
		// The API of a deployment that was not restarted is the one BloodTrail
		// still serves, which says nothing about the restored image.
		// With no --api-url it is where the restored project publishes it; a
		// configuration that cannot be read leaves the default.
		var cfg compose.Config
		if opts.APIURL == "" {
			cfg, _ = readConfig(ctx, restarted)
		}
		if err := verify.WaitForAPI(ctx, opts.apiClient(deps.HTTP), opts.apiURL(cfg), opts.VerifyTimeout); err != nil {
			return fmt.Errorf("waiting for the API after the restart: %w (%s; check the %s logs)", err, restored, bloodhoundService)
		}
	}
	if err := os.Remove(manifest.Path(m.ProjectDir)); err != nil {
		return fmt.Errorf("deleting the install manifest: %w; fix that and %s to finish", err, rerun)
	}
	if elsewhere {
		say("    rolled back except for the restart above; backups kept in %s", m.BackupDir)
	} else {
		say("    rolled back; backups kept in %s", m.BackupDir)
	}
	switch {
	case opts.KeepPostgres && elsewhere:
		say("    once you have restarted it as above, the original image runs on the PostgreSQL graph; upgrade BloodHound if that is the plan, then run `bloodtrail install`, which installs onto it with no migration")
	case opts.KeepPostgres:
		say("    the original image runs on the PostgreSQL graph; upgrade BloodHound if that is the plan, then run `bloodtrail install`, which installs onto it with no migration")
	}
	return nil
}

// locateInstallation is m, read from the manifest in dir, with the paths it
// records made to name the installation where it is now. The install recorded
// them absolute. When the project directory it names no longer exists, the
// project was moved, and what was in that directory is looked for in dir. When
// it does exist and is not dir, this manifest is a copy, and the installation
// it describes is the other directory's: a rollback run here would change that
// one, or, taken for dir's own, a deployment nothing here describes, so it is
// refused. An earlier install could record a relative directory, which says
// nothing from here; dir is taken for it.
func locateInstallation(m manifest.Manifest, dir string) (manifest.Manifest, error) {
	recorded := m.ProjectDir
	if filepath.IsAbs(recorded) {
		if sameDirectory(recorded, dir) {
			return m, nil
		}
		if _, err := os.Stat(recorded); !errors.Is(err, os.ErrNotExist) {
			return m, fmt.Errorf("the install manifest in %s is that of the installation in %s, which is another directory and still there, so this looks like a copy of that project; "+
				"to roll back the installation, run this with --project-dir %s; nothing has been changed", dir, recorded, recorded)
		}
	}
	for _, path := range []*string{&m.ComposeFile, &m.OverrideFile, &m.BackupDir} {
		if rel, err := filepath.Rel(recorded, *path); err == nil && filepath.IsLocal(rel) {
			*path = filepath.Join(dir, rel)
		}
	}
	m.ProjectDir = dir
	return m, nil
}

// checkKeepPostgres refuses `rollback --keep-postgres` of the installation m
// records unless the PostgreSQL graph is one BloodTrail has kept, and so
// complete: the stock image brought back on part of a migration is the
// half-migrated deployment rollback exists to undo. That is so when
//
//   - the install switched the deployment to BloodTrail -- the driver row
//     names it, or the manifest records the switch (manifest.Switched): any
//     migration it ran had passed every check by then, and BloodTrail has
//     written the graph since; or
//   - the install never touched the graph (manifest.PostgresGraphChanged
//     false), no migration into it is recorded as unfinished
//     (dbswitch.Store.MigrationPending, a marker in PostgreSQL that outlives
//     the manifest of the install that left it), BloodTrail's watermark
//     table shows a BloodTrail server ran against it, and it holds a graph:
//     that is the operator who rolled back the plain way to upgrade, whose
//     reinstall then refused the graph BloodTrail had kept
//     (checkPostgresGraphEmpty).
//
// The second is the weaker: the watermark table only proves a BloodTrail
// server ran there once (a truncate keeps it), and the marker covers only
// migrations by installers that write it, so a graph a failed migration by
// an earlier release left, or one written since without BloodTrail, passes.
// A manifest from before PostgresGraphChanged was recorded cannot say the
// install did not migrate, so for it the row is the only record. store
// addresses the project as installed; nothing is changed.
func checkKeepPostgres(ctx context.Context, store dbswitch.Store, m manifest.Manifest) error {
	row, present, err := store.Read(ctx)
	if err != nil {
		return fmt.Errorf("reading database_switch: %w; nothing has been changed", err)
	}
	if (present && row == driverName) || m.Switched {
		return nil
	}
	setting := "there is no database_switch row"
	if present {
		setting = fmt.Sprintf("the database_switch row reads %q", row)
	}
	plain := "run `bloodtrail rollback` without --keep-postgres, which returns the deployment to the graph it had before the install; nothing has been changed"
	if m.PostgresGraphChanged == nil || *m.PostgresGraphChanged {
		why := "it migrated into PostgreSQL, or cleared it"
		if m.PostgresGraphChanged == nil {
			why = "its manifest, from before installs recorded whether they changed the PostgreSQL graph, cannot say it did not migrate into it"
		}
		return fmt.Errorf("--keep-postgres keeps the PostgreSQL graph BloodTrail has been running on, but %s, not %q, so this install never switched the deployment to BloodTrail, and %s: PostgreSQL may hold only part of a migration; %s", setting, driverName, why, plain)
	}
	pending, err := store.MigrationPending(ctx)
	if err != nil {
		return fmt.Errorf("checking for an unfinished migration into the PostgreSQL graph: %w; nothing has been changed", err)
	}
	if pending {
		return fmt.Errorf("--keep-postgres keeps the PostgreSQL graph BloodTrail has kept, but this install never switched the deployment to BloodTrail (%s), and a migration into the PostgreSQL graph was started and did not complete -- an earlier install that stopped during or after its migration and was rolled back -- so it may hold only part of a graph; %s", setting, plain)
	}
	kept, err := store.HasWatermark(ctx)
	if err != nil {
		return fmt.Errorf("checking for BloodTrail's watermark table: %w; nothing has been changed", err)
	}
	nodes, _, err := store.CountGraph(ctx)
	if err != nil {
		return fmt.Errorf("counting the PostgreSQL graph: %w; nothing has been changed", err)
	}
	if kept && nodes > 0 {
		return nil
	}
	what := "no BloodTrail server has run against it (it has no watermark table)"
	if kept {
		what = "it holds no graph"
	}
	return fmt.Errorf("--keep-postgres keeps the PostgreSQL graph BloodTrail has kept, but this install never switched the deployment to BloodTrail (%s) and %s, so there is no such graph to keep; %s", setting, what, plain)
}

// upRestored brings the project rollback restored up (c), and makes sure the
// bloodhound service's process starts afresh, since BloodHound reads the
// driver setting rollback restored only when it boots. `up -d` recreates the
// container when its configuration changed, which is the ordinary case: the
// override named the BloodTrail image. It leaves an unchanged one running,
// though, and that is what an install that failed after BloodHound's
// migrator had run leaves -- the migrator's last step, PUT
// /graph-db/switch/pg, also switches the running server onto PostgreSQL in
// memory, and the install stops before it writes its override, or before
// its own `up -d`. That server would go on serving, and ingesting into, the
// half-migrated PostgreSQL graph, and boot on the restored setting only at
// its next restart, taking what came in between with it.
//
// So the container is compared (bloodhoundContainerEpoch) before and after
// `up -d`, and restarted unless it was replaced, or there was none to begin
// with, which `up -d` then started. A container whose identity cannot be
// read on either side is restarted too: it may be the switched one, and a
// restart of the original image costs only a boot.
func upRestored(ctx context.Context, c dockerx.Compose, say func(string, ...any)) error {
	before, beforeErr := bloodhoundContainerEpoch(ctx, c)
	if err := c.Up(ctx); err != nil {
		return err
	}
	if errors.Is(beforeErr, dockerx.ErrNoRunningContainer) {
		return nil
	}
	if after, afterErr := bloodhoundContainerEpoch(ctx, c); beforeErr == nil && afterErr == nil && after != before {
		return nil
	}
	say("    restarting the %s service: `up -d` may have left its container running (as it does after an install that stopped once BloodHound's migrator had switched the running server to PostgreSQL), and only a fresh start reads the restored driver setting", bloodhoundService)
	if err := c.Restart(ctx, bloodhoundService); err != nil {
		return fmt.Errorf("restarting the %s service: %w", bloodhoundService, err)
	}
	return nil
}

// restoredProjectDirectory says where docker compose takes the project
// directory from for the project the .env env restores -- the .env of the
// install m records, in m.ProjectDir: the directory of the first file its
// COMPOSE_FILE lists or, with no entry (the entry an install created goes
// with the rollback), of the compose file the install was given. first is
// that file and dir its directory; differs reports whether dir is not
// m.ProjectDir, the directory rollback addresses the project through.
func restoredProjectDirectory(env string, m manifest.Manifest) (first, dir string, differs bool) {
	first = m.ComposeFile
	if listed, err := compose.ListedComposeFiles(env); err == nil {
		for _, f := range listed {
			if f != "" {
				first = f
				break
			}
		}
	}
	if !filepath.IsAbs(first) {
		first = filepath.Join(m.ProjectDir, first)
	}
	dir = filepath.Dir(first)
	return first, dir, !sameDirectory(dir, m.ProjectDir)
}

// restartLeftToTheOperator is what rollback tells the operator when it does
// not restart the project it restored (restoredProjectDirectory): why, and
// what to do. The restart is upRestored's two steps: `up -d` alone leaves a
// container whose configuration has not changed running, on whatever driver
// it booted with or was switched to.
func restartLeftToTheOperator(first, dir, projectDir string) []string {
	return []string{
		fmt.Sprintf("docker compose takes %s as the project directory for the restored project (its first file is %s) and resolves relative paths in the compose files -- bind mounts such as ./pgdata among them -- against it,", dir, first),
		fmt.Sprintf("but rollback runs compose with --project-directory %s, where the .env is: a restart from here could recreate services with their data on different host paths (a database on an empty directory, say).", projectDir),
		"Rollback has done everything else and leaves the restart to you.",
		"The deployment is still running as it was -- BloodTrail, or, after an install that stopped once BloodHound's migrator had run, the original image switched to PostgreSQL in memory -- and BloodHound reads the restored driver setting only when it starts.",
		fmt.Sprintf("Restart it now, from the directory you usually run it in: your own `docker compose up -d`, then `docker compose restart %s` (`up -d` leaves a container whose configuration has not changed running).", bloodhoundService),
	}
}

// lineageLeftToTheOperator is what rollback tells the operator, when it
// leaves the restart to them, about the watermark lineage it has just ended
// while BloodTrail still runs: a rebuild BloodTrail adopts before the
// restart reads the new lineage, and a snapshot file it saves after that --
// its shutdown save among them -- names it, so the file would stay
// adoptable after the stock image's writes, which do not move the counter.
// The statement is the lineage half of the installer's own
// (dbswitch.Store.EndWatermarkLineage), run as the user and database the
// install recorded.
func lineageLeftToTheOperator(user, database string) []string {
	return []string{
		"Rollback has ended BloodTrail's snapshot file watermark lineage while BloodTrail is still running: with BLOODTRAIL_SNAPSHOT_DIR set, if it reloads the replica before your restart, a snapshot file it saves afterwards -- its shutdown save included -- names the new lineage and stays adoptable after the original image has written the graph.",
		fmt.Sprintf("Once the original image is running, end the lineage again, from the directory you usually run the deployment in: `docker compose exec %s psql -U %s -d %s -c 'update bloodtrail_watermark set lineage = gen_random_uuid() where id = 1'`.", appDBService, user, database),
		"Otherwise delete BloodTrail's snapshot file from BLOODTRAIL_SNAPSHOT_DIR before you next start BloodTrail any way other than `bloodtrail install`, which ends the lineage itself.",
	}
}

// envRestore reads the project's .env and works out what rollback of the
// install m records makes of it (restoreComposeFileEntry), with what to tell
// the operator about it. exists is false when there is no .env, which has
// nothing to restore. It changes nothing; current and restored are equal when
// there is nothing to write.
func envRestore(envPath string, m manifest.Manifest) (current, restored, note string, exists bool, err error) {
	data, err := os.ReadFile(envPath)
	if errors.Is(err, os.ErrNotExist) {
		return "", "", "", false, nil
	}
	if err != nil {
		return "", "", "", false, fmt.Errorf("reading .env: %w", err)
	}
	restored, note, err = restoreComposeFileEntry(string(data), m, priorComposeEntry(m))
	if err != nil {
		return "", "", "", false, fmt.Errorf(".env: %w", err)
	}
	return string(data), restored, note, true, nil
}

// missingListedFiles returns the files the COMPOSE_FILE entry of env lists that
// are not on disk (relative names resolved against projectDir), empty names
// aside. An entry that cannot be read lists none: the commands that got this
// far have refused it already.
func missingListedFiles(env, projectDir string) []string {
	listed, err := compose.ListedComposeFiles(env)
	if err != nil {
		return nil
	}
	var missing []string
	for _, f := range listed {
		if f == "" {
			continue
		}
		if !filepath.IsAbs(f) {
			f = filepath.Join(projectDir, f)
		}
		if !isFile(f) {
			missing = append(missing, f)
		}
	}
	return missing
}

// restoreComposeFileEntry undoes what the install m records did to the .env
// contents' COMPOSE_FILE entry, and says what the operator should know about
// the result, if anything. prior is what the .env the install backed up said
// about the entry (priorComposeEntry), which only the manifests of installs
// from before the written list was recorded need.
//
// An entry the install created goes away entirely: leaving a line behind
// would keep compose's file discovery off, so the operator's conventional
// override file would stay unloaded by their own commands even after the
// rollback. That holds while the line names just what the install wrote,
// though: a file the operator has added to it since would drop out of their
// project with it, so then only the installer's own override comes out.
// Whether it still names just that is what the manifest's written list says;
// installs from before it was recorded are restoreLegacyComposeFileEntry's.
func restoreComposeFileEntry(env string, m manifest.Manifest, prior priorEntry) (restored, note string, err error) {
	if m.EnvComposeFileCreated && m.EnvComposeFileWritten == nil {
		return restoreLegacyComposeFileEntry(env, m, prior)
	}
	listed, err := compose.ListedComposeFiles(env)
	if err != nil || listed == nil {
		return env, "", err
	}
	entry := installedOverrideEntry(m)
	switch {
	case !m.EnvComposeFileCreated:
		restored, err = compose.RemoveOverrideEntry(env, entry)
	case !slices.Equal(withoutOverride(listed, entry), withoutOverride(m.EnvComposeFileWritten, entry)):
		if restored, err = compose.RemoveOverrideEntry(env, entry); err == nil && restored != env {
			note = fmt.Sprintf("COMPOSE_FILE in .env has changed since the install, so only %s came out of it", compose.OverrideFileName)
		}
	default:
		restored, err = compose.RemoveComposeFileLine(env)
	}
	return restored, note, err
}

// withoutOverride returns files without the installer's own override, however
// they name it (compose.OverrideEntry.Is).
func withoutOverride(files []string, entry compose.OverrideEntry) []string {
	var out []string
	for _, f := range files {
		if !entry.Is(f) {
			out = append(out, f)
		}
	}
	return out
}

// bloodhoundContainerEpoch identifies the current incarnation of the
// bloodhound service's container: its full container id plus its
// docker-reported start time. A plain restart keeps the id and changes
// StartedAt; a recreate changes the id; either one invalidates anything
// observed across the migration window (the migrator's own state lives in
// that process and resets to idle on boot).
func bloodhoundContainerEpoch(ctx context.Context, c dockerx.Compose) (string, error) {
	container, err := c.RunningContainer(ctx, bloodhoundService)
	if err != nil {
		return "", err
	}
	return container.ID + " " + container.StartedAt, nil
}

// noContainer is what runningImage reports for a service without a container.
const noContainer = "not running"

// runningImage reports the image of the service's container. The two answers
// differ whenever the compose files on disk have moved on from what is running
// — which is exactly the state a half-finished install or rollback leaves — so
// status has to read the container, not just the files.
func runningImage(ctx context.Context, c dockerx.Compose, service string) string {
	out, err := c.PS(ctx, service)
	if err != nil {
		return noContainer
	}
	// Compose v2 prints a JSON array in recent versions and one object per
	// line in older ones. A decoder reading the stream handles both: it takes
	// the first value, array or object, and an array's first element after
	// stepping past the bracket.
	dec := json.NewDecoder(bytes.NewReader(out))
	if tok, err := dec.Token(); err != nil {
		return noContainer
	} else if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		dec = json.NewDecoder(bytes.NewReader(out))
	}
	var container struct {
		Image string `json:"Image"`
	}
	if err := dec.Decode(&container); err != nil || container.Image == "" {
		return noContainer
	}
	return container.Image
}

// Status prints the manifest, the driver row and the running image.
func Status(ctx context.Context, deps Deps, opts Options) error {
	if err := opts.defaults(); err != nil {
		return err
	}
	deps.defaults()
	c, err := opts.compose(deps.Runner)
	if err != nil {
		return err
	}
	inv, _, err := takeInventory(ctx, c)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(deps.Out, "project:       %s\nconfigured:    %s\nrunning:       %s\nactive driver: %s\n",
		inv.Config.Name, inv.Image, runningImage(ctx, c, bloodhoundService), inv.ActiveDriver)
	if inv.DriverErr != nil {
		_, _ = fmt.Fprintf(deps.Out, "               %v\n", inv.DriverErr)
	}
	// Only a missing manifest means "not installed". One that is there but
	// unreadable or corrupt belongs to an installation rollback cannot undo
	// until it is repaired, and reporting it as "not installed" would invite
	// a second install over the first.
	m, err := manifest.Load(opts.ProjectDir)
	switch {
	case err == nil:
		_, _ = fmt.Fprintf(deps.Out, "bloodtrail:    installed %s, image %s, backups %s\n", m.InstalledAt, m.TargetImage, m.BackupDir)
	case errors.Is(err, os.ErrNotExist):
		_, _ = fmt.Fprintln(deps.Out, "bloodtrail:    not installed")
	default:
		_, _ = fmt.Fprintln(deps.Out, "bloodtrail:    install manifest present but unreadable")
		return fmt.Errorf("the install manifest %s cannot be used: %w", manifest.Path(opts.ProjectDir), err)
	}
	return nil
}

// Verify runs the post-install checks on their own.
func Verify(ctx context.Context, deps Deps, opts Options) error {
	if err := opts.defaults(); err != nil {
		return err
	}
	deps.defaults()
	c, err := opts.compose(deps.Runner)
	if err != nil {
		return err
	}
	return runVerification(ctx, deps, opts, c)
}
