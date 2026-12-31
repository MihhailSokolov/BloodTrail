// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/dbswitch"
	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
)

const (
	bloodhoundService = "bloodhound"
	appDBService      = "app-db"
	graphDBService    = "graph-db"

	// configFileTarget is where BloodHound reads its configuration file in
	// the container (the image's entrypoint names it). The image has one of
	// its own there; upstream's example compose file shows how to mount
	// another over it.
	configFileTarget = "/bloodhound.config.json"
)

// upstreamTagPattern matches a plausible Docker image tag.
var upstreamTagPattern = regexp.MustCompile(`^v?[0-9A-Za-z._-]+$`)

// versionTagPattern matches a tag that starts with a bare release number.
// SpecterOps publishes the application image on Docker Hub without the "v"
// of the GitHub source tag ("9.6.0"), while BloodTrail images are tagged
// after the source tag ("v9.6.0", "v9.6.0-bt0.1.0"), so a derived tag has to
// be normalised back to the "v" form before it names a BloodTrail image.
var versionTagPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+`)

// movingTagPattern matches the tags Docker Hub moves from release to release:
// latest, edge (the newest build), and those of a major or minor release
// ("9", "9.11").
var movingTagPattern = regexp.MustCompile(`^(latest|edge|v?[0-9]+(\.[0-9]+)?)$`)

// upstreamTagFromImage derives the version tag BloodTrail images are built
// against from the final path segment of image (so a registry host:port
// prefix is never mistaken for a tag). A BloodTrail image's own tag
// ("v9.6.0-bt0.1.0") gives the upstream one it was built from. It refuses
// digest references ("@"), untagged images and moving tags, returning "" so
// the caller requires a full version or --image instead of guessing.
func upstreamTagFromImage(image string) string {
	seg := image
	if i := strings.LastIndex(image, "/"); i >= 0 {
		seg = image[i+1:]
	}
	if strings.Contains(seg, "@") {
		return ""
	}
	i := strings.LastIndex(seg, ":")
	if i < 0 {
		return ""
	}
	tag, _, _ := strings.Cut(seg[i+1:], "-bt")
	if tag == "" || movingTagPattern.MatchString(tag) {
		return ""
	}
	if !upstreamTagPattern.MatchString(tag) {
		return ""
	}
	if versionTagPattern.MatchString(tag) {
		return "v" + tag
	}
	return tag
}

// inventory is everything Install learns before changing anything.
type inventory struct {
	Config        compose.Config
	Image         string // current bloodhound image
	UpstreamTag   string // derived from the last path segment of Image
	NeverStarted  bool   // whether BloodHound has never started on app-db's database (dbswitch.Store.Lookup)
	DriverRow     *string
	ActiveDriver  string // the driver BloodHound boots with (resolveDriver); "unknown" when DriverErr is set
	DriverErr     error  // why the driver could not be told, when it could not
	PGUser, PGDB  string
	Nodes, Edges  int64 // from PostgreSQL when the graph is there, else Neo4j best effort, else -1
	CountSource   string
	CountErr      error   // why the graph could not be counted, when it could not (then Nodes and Edges are -1)
	HostMemoryGiB float64 // 0 when unknown
}

func takeInventory(ctx context.Context, c dockerx.Compose) (inventory, dbswitch.Store, error) {
	raw, err := c.ConfigJSON(ctx)
	if err != nil {
		return inventory{}, dbswitch.Store{}, fmt.Errorf("reading compose config: %w", err)
	}
	cfg, err := compose.ParseConfig(raw)
	if err != nil {
		return inventory{}, dbswitch.Store{}, err
	}
	svc, ok := cfg.Services[bloodhoundService]
	if !ok {
		return inventory{}, dbswitch.Store{}, fmt.Errorf("compose project %q has no %q service", cfg.Name, bloodhoundService)
	}
	if _, ok := cfg.Services[appDBService]; !ok {
		return inventory{}, dbswitch.Store{}, fmt.Errorf("compose project %q has no %q service", cfg.Name, appDBService)
	}

	store := appDBStore(c, cfg)
	inv := inventory{
		Config: cfg, Image: svc.Image, UpstreamTag: upstreamTagFromImage(svc.Image),
		PGUser: store.User, PGDB: store.Database, Nodes: -1, Edges: -1, CountSource: "unknown",
	}
	row, present, table, err := store.Lookup(ctx)
	if err != nil {
		return inventory{}, store, fmt.Errorf("reading database_switch: %w", err)
	}
	inv.NeverStarted = !table
	if present {
		inv.DriverRow = &row
	}
	if inv.ActiveDriver, inv.DriverErr = resolveDriver(row, present, cfg); inv.DriverErr != nil {
		inv.ActiveDriver = "unknown"
	}

	// Best effort for status, which only reports the size. Install, which
	// checks a migration against the Neo4j count, does not settle for it:
	// see CountErr there.
	switch inv.ActiveDriver {
	case "pg", "bloodtrail":
		if n, e, err := store.CountGraph(ctx); err == nil {
			inv.Nodes, inv.Edges, inv.CountSource = n, e, "postgresql"
		} else {
			inv.CountErr = err
		}
	case "neo4j":
		if n, e, err := neo4jCounts(ctx, c, cfg); err == nil {
			inv.Nodes, inv.Edges, inv.CountSource = n, e, "neo4j"
		} else {
			inv.CountErr = err
		}
	}
	inv.HostMemoryGiB = hostMemoryGiB()
	return inv, store, nil
}

// appDBStore reaches BloodHound's application database the way the project
// configures it, by the postgres image's own rules: the user is POSTGRES_USER,
// or postgres, and the database is POSTGRES_DB, or named after the user.
func appDBStore(c dockerx.Compose, cfg compose.Config) dbswitch.Store {
	env := cfg.Services[appDBService].Environment
	user := postgresSetting(env, "POSTGRES_USER", "postgres")
	return dbswitch.Store{Compose: c, Service: appDBService, User: user, Database: postgresSetting(env, "POSTGRES_DB", user)}
}

// postgresSetting is the postgres image's setting name, or byDefault without
// one. The image also takes the value from a file named by <name>_FILE, which
// the configuration does not show; upstream's own value is assumed then.
func postgresSetting(env map[string]string, name, byDefault string) string {
	switch {
	case env[name] != "":
		return env[name]
	case env[name+"_FILE"] != "":
		return "bloodhound"
	}
	return byDefault
}

// resolveDriver names the graph driver BloodHound boots with in the project
// cfg: the database_switch row when there is one (row, present), else
// BloodHound's graph_driver setting (bloodhoundSetting), else neo4j. It fails
// when the setting cannot be told, rather than take the deployment for a Neo4j
// one. A command or entrypoint of the service's own is such a case, unless the
// environment settles it: it can name another configuration file than the one
// the image reads.
func resolveDriver(row string, present bool, cfg compose.Config) (string, error) {
	if present {
		return row, nil
	}
	svc := cfg.Services[bloodhoundService]
	driver, err := environmentSetting(svc, "graph_driver")
	if key := svc.Overrides(); err == nil && driver == "" && key != "" {
		err = fmt.Errorf("the %s service sets no bhe_graph_driver, and has %s %s of its own, with which BloodHound can read another configuration file than %s; set bhe_graph_driver in the service's environment, which wins over any file, to what the deployment uses (pg or neo4j)",
			bloodhoundService, map[string]string{"command": "a", "entrypoint": "an"}[key], key, configFileTarget)
	}
	if err == nil && driver == "" {
		driver, err = bloodhoundSetting(cfg, "graph_driver")
	}
	switch {
	case err != nil:
		return "", fmt.Errorf("cannot tell which graph driver BloodHound runs, there being no database_switch row: %w", err)
	case driver == "":
		return "neo4j", nil
	}
	return driver, nil
}

// bloodhoundSetting is the setting name (graph_driver or log_level) of
// BloodHound's configuration as the bloodhound service of the project cfg gives
// it: the environment variable bhe_<name>, else the top-level key name of the
// configuration file put in place of the image's own (bloodhoundConfigFile);
// "" when neither sets it. That is BloodHound's order, which reads the file
// first and lets the environment override it.
func bloodhoundSetting(cfg compose.Config, name string) (string, error) {
	value, err := environmentSetting(cfg.Services[bloodhoundService], name)
	if value != "" || err != nil {
		return value, err
	}
	settings, from, err := bloodhoundConfigFile(cfg)
	if err != nil {
		return "", fmt.Errorf("the %s service sets no bhe_%s, and BloodHound's configuration file, mounted from %s, cannot be read for it: %w; set bhe_%s in the service's environment, which wins over the file, to what the deployment uses",
			bloodhoundService, name, from, err, name)
	}
	return map[string]string{"graph_driver": settings.GraphDriver, "log_level": settings.LogLevel}[name], nil
}

// bloodhoundFile is what the installer reads of BloodHound's configuration
// file.
type bloodhoundFile struct {
	GraphDriver string           `json:"graph_driver"`
	LogLevel    string           `json:"log_level"`
	Database    databaseSettings `json:"database"`
	Neo4j       databaseSettings `json:"neo4j"`
}

// databaseSettings are the settings of one of BloodHound's two databases that
// say where it is (bloodhoundConnection).
type databaseSettings struct {
	Connection       string `json:"connection"`
	Address          string `json:"addr"`
	Database         string `json:"database"`
	EnableRDSIAMAuth bool   `json:"enable_rds_iam_auth"`
}

// bloodhoundConfigFile reads the configuration file the bloodhound service has
// in place of its image's own, mounted from the host or given as one of the
// project's configs or secrets. from says where it comes from, for a message,
// and is "" when there is none; the settings are then those of the image's
// file, which sets nothing the installer looks for.
func bloodhoundConfigFile(cfg compose.Config) (settings bloodhoundFile, from string, err error) {
	file, mounted := cfg.FileAt(cfg.Services[bloodhoundService], configFileTarget)
	if !mounted {
		return settings, "", nil
	}
	// Decoded as BloodHound decodes it, which matches keys in any case.
	data, err := file.Read()
	if err == nil {
		err = json.Unmarshal(data, &settings)
	}
	return settings, file.From, err
}

// environmentSetting is the setting name as the bloodhound service's
// environment gives it, "" when it does not. BloodHound reads its bhe_
// variables without regard to case and trims them, so two spellings of one can
// be there at once; when they disagree the answer is an error.
func environmentSetting(svc compose.Service, name string) (string, error) {
	values := slices.DeleteFunc(environmentValues(svc, "bhe_"+name), func(value string) bool { return value == "" })
	switch len(values) {
	case 0:
		return "", nil
	case 1:
		return values[0], nil
	}
	return "", fmt.Errorf("the %s service sets bhe_%s more than once, to %q, under spellings that differ only in case, and which one BloodHound takes depends on the order of its environment; keep one", bloodhoundService, name, values)
}

// environmentValues are the different values, trimmed and sorted, that the
// service's environment gives the variable name under any spelling of its case.
func environmentValues(svc compose.Service, name string) []string {
	var values []string
	for key, value := range svc.Environment {
		if strings.EqualFold(strings.TrimSpace(key), name) {
			values = append(values, strings.TrimSpace(value))
		}
	}
	slices.Sort(values)
	return slices.Compact(values)
}

// infoLinesHidden reports whether the bloodhound service's log levels keep
// BloodTrail's Info lines, the one it logs when it starts among them, out of
// the log. BloodHound shows them unless its log_level is WARN or ERROR (it
// ignores a level it does not know), and BLOODTRAIL_LOG_LEVEL set to info or
// debug shows them whatever that is. When the levels cannot be told, or
// BLOODTRAIL_LOG_LEVEL is a value the driver refuses to start with, the answer
// is no.
func infoLinesHidden(cfg compose.Config) bool {
	switch strings.ToLower(strings.TrimSpace(cfg.Services[bloodhoundService].Environment["BLOODTRAIL_LOG_LEVEL"])) {
	case "", "warn", "warning", "error":
	default:
		return false
	}
	level, err := bloodhoundSetting(cfg, "log_level")
	return err == nil && (strings.EqualFold(level, "WARN") || strings.EqualFold(level, "ERROR"))
}

// neo4jAuthPattern is how the neo4j image's entrypoint reads NEO4J_AUTH: a user
// and a password, and maybe "true", which has the password changed at the first
// login.
var neo4jAuthPattern = regexp.MustCompile(`^([^/]+)/([^/]+)/?([tT][rR][uU][eE])?$`)

// neo4jCounts needs cypher-shell inside graph-db and NEO4J_AUTH. The inventory
// takes it as best effort; the install requires it (Install).
func neo4jCounts(ctx context.Context, c dockerx.Compose, cfg compose.Config) (int64, int64, error) {
	auth := cfg.Services[graphDBService].Environment["NEO4J_AUTH"]
	user, pass, ok := strings.Cut(auth, "/")
	if m := neo4jAuthPattern.FindStringSubmatch(auth); m != nil {
		user, pass = m[1], m[2]
	}
	if !ok {
		return 0, 0, fmt.Errorf("NEO4J_AUTH not set on %s", graphDBService)
	}
	count := func(query string) (int64, error) {
		// cypher-shell reads NEO4J_PASSWORD, so the password never reaches
		// the argument list of the process inside the container.
		out, err := c.ExecEnv(ctx, graphDBService, []string{"NEO4J_PASSWORD=" + pass}, nil,
			"cypher-shell", "-u", user, "--format", "plain", query)
		if err != nil {
			return 0, err
		}
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		return strconv.ParseInt(strings.TrimSpace(lines[len(lines)-1]), 10, 64)
	}
	n, err := count("MATCH (n) RETURN count(n)")
	if err != nil {
		return 0, 0, err
	}
	e, err := count("MATCH ()-[r]->() RETURN count(r)")
	if err != nil {
		return 0, 0, err
	}
	return n, e, nil
}

// hostMemoryGiB returns total physical memory, 0 if it cannot be determined.
func hostMemoryGiB() float64 {
	switch runtime.GOOS {
	case "darwin":
		out, err := exec.Command("sysctl", "-n", "hw.memsize").Output()
		if err != nil {
			return 0
		}
		b, _ := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
		return b / (1 << 30)
	case "linux":
		out, err := exec.Command("sh", "-c", "grep MemTotal /proc/meminfo | awk '{print $2}'").Output()
		if err != nil {
			return 0
		}
		kb, _ := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
		return kb / (1 << 20)
	}
	return 0
}
