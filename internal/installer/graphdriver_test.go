// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
	"github.com/MihhailSokolov/BloodTrail/internal/toolapi"
)

// serviceConfigJSON is composeConfigJSON with the bloodhound service given
// whole, for the settings composeConfigJSON has no argument for.
func serviceConfigJSON(bloodhound map[string]any) []byte {
	var cfg map[string]any
	_ = json.Unmarshal(composeConfigJSON(upstreamImage, "neo4j"), &cfg)
	if _, ok := bloodhound["image"]; !ok {
		bloodhound["image"] = upstreamImage
	}
	cfg["services"].(map[string]any)["bloodhound"] = bloodhound
	data, _ := json.Marshal(cfg)
	return data
}

// configFileMount is the volumes entry `docker compose config` prints for a
// BloodHound configuration file mounted from the host.
func configFileMount(source string) []map[string]any {
	return []map[string]any{
		{"type": "volume", "source": "data", "target": "/data"},
		{"type": "bind", "source": source, "target": "/bloodhound.config.json", "read_only": true, "bind": map[string]any{}},
	}
}

func okAPI(t *testing.T) *httptest.Server {
	t.Helper()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"data":{}}`)) }))
	t.Cleanup(api.Close)
	return api
}

// simDeps are the installer's collaborators over the simulated deployment d.
func simDeps(d *simDeployment, api *httptest.Server, out *bytes.Buffer) Deps {
	return Deps{Runner: d, HTTP: api.Client(), Out: out,
		NewToolAPITransport: func(string) toolapi.Transport { return simToolAPI{d} }}
}

func simOptions(composeFile, apiURL string) Options {
	return Options{ComposeFile: composeFile, Image: "ghcr.io/x/bt:v9.6.0-bt0.1.0", APIURL: apiURL, Yes: true,
		MigrationTimeout: time.Second, VerifyTimeout: time.Second,
		Now: func() time.Time { return time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC) }}
}

// TestActiveDriverFollowsBloodHoundsConfiguration pins the driver the
// inventory takes a deployment without a database_switch row to run, against
// how BloodHound itself settles it: the bhe_graph_driver environment variable
// in any case, over the graph_driver key of its configuration file, over
// neo4j. What it cannot tell it says it cannot, rather than fall back to neo4j.
func TestActiveDriverFollowsBloodHoundsConfiguration(t *testing.T) {
	dir := t.TempDir()
	file := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	pgFile := file("pg.json", `{"version": 1, "graph_driver": "pg", "log_level": "INFO"}`)
	for _, c := range []struct {
		name    string
		env     map[string]string
		mount   string
		row     string
		want    string
		wantErr []string
	}{
		{name: "nothing set", want: "neo4j"},
		{name: "lower case", env: map[string]string{"bhe_graph_driver": "pg"}, want: "pg"},
		{name: "upper case", env: map[string]string{"BHE_GRAPH_DRIVER": "pg"}, want: "pg"},
		{name: "two spellings that agree", env: map[string]string{"BHE_GRAPH_DRIVER": "pg", "bhe_graph_driver": "pg"}, want: "pg"},
		{name: "two spellings that disagree", env: map[string]string{"BHE_GRAPH_DRIVER": "pg", "bhe_graph_driver": "neo4j"}, wantErr: []string{"bhe_graph_driver", "more than once"}},
		{name: "a row over two spellings that disagree", row: "pg", env: map[string]string{"BHE_GRAPH_DRIVER": "pg", "bhe_graph_driver": "neo4j"}, want: "pg"},
		{name: "configuration file", mount: pgFile, want: "pg"},
		{name: "environment over the file", mount: pgFile, env: map[string]string{"bhe_graph_driver": "neo4j"}, want: "neo4j"},
		{name: "a row over the file", mount: pgFile, row: "neo4j", want: "neo4j"},
		{name: "a file without the key", mount: file("other.json", `{"version": 1}`), want: "neo4j"},
		{name: "a file that is not JSON", mount: file("bad.json", `graph_driver: pg`), wantErr: []string{"bad.json", "set bhe_graph_driver"}},
		{name: "a file that is gone", mount: filepath.Join(dir, "gone.json"), wantErr: []string{"gone.json", "set bhe_graph_driver"}},
		{name: "a row over a file that is gone", mount: filepath.Join(dir, "gone.json"), row: "pg", want: "pg"},
	} {
		t.Run(c.name, func(t *testing.T) {
			svc := map[string]any{"environment": c.env}
			if c.mount != "" {
				svc["volumes"] = configFileMount(c.mount)
			}
			_, composeFile := setupProject(t)
			d := &simDeployment{t: t, config: serviceConfigJSON(svc), row: c.row, rowPresent: c.row != "", nodes: 5, edges: 5}
			api := okAPI(t)
			var out bytes.Buffer
			if err := Status(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
				t.Fatalf("status: %v", err)
			}
			want := "active driver: " + c.want + "\n"
			if c.wantErr != nil {
				want = "active driver: unknown"
			}
			if !strings.Contains(out.String(), want) {
				t.Errorf("status does not say %q:\n%s", want, out.String())
			}
			if c.wantErr == nil {
				return
			}
			err := Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL))
			if err == nil {
				t.Fatal("install went ahead without knowing the driver")
			}
			for _, w := range append(c.wantErr, "nothing has been changed") {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("the refusal does not say %q: %v", w, err)
				}
			}
			if d.called("pg_dump -Fc -U bloodhound -d bloodhound") {
				t.Error("install took a backup before it refused")
			}
		})
	}
}

// TestActiveDriverWhereverTheConfigurationComesFrom covers the other ways to
// give BloodHound its configuration file -- one of the project's configs or
// secrets, inline contents, a volume -- and to make it read another one, with a
// command or entrypoint of the service's own. A deployment on PostgreSQL that
// says so there must not pass for a Neo4j one: what the installer can read it
// goes by, and for the rest it asks for bhe_graph_driver.
func TestActiveDriverWhereverTheConfigurationComesFrom(t *testing.T) {
	const target = "/bloodhound.config.json"
	dir := t.TempDir()
	path := filepath.Join(dir, "bh.json")
	writeFile(t, path, `{"version": 1, "graph_driver": "pg"}`)
	objects := map[string]any{
		"file":     map[string]any{"name": "p_file", "file": path},
		"inline":   map[string]any{"name": "p_inline", "content": `{"version": 1, "graph_driver": "pg"}`},
		"variable": map[string]any{"name": "p_variable", "environment": "BH_CONFIG"},
		"external": map[string]any{"name": "bh", "external": true},
	}
	at := func(source string) []map[string]any { return []map[string]any{{"source": source, "target": target}} }
	for _, c := range []struct {
		name    string
		svc     map[string]any
		row     string
		want    string   // the driver; "unknown" when it cannot be told
		wantErr []string // what the refusal of an unknown one says
	}{
		{name: "a config from a file", svc: map[string]any{"configs": at("file")}, want: "pg"},
		{name: "a config given inline", svc: map[string]any{"configs": at("inline")}, want: "pg"},
		{name: "a secret from a file", svc: map[string]any{"secrets": at("file")}, want: "pg"},
		{name: "a config for another path", svc: map[string]any{"configs": []map[string]any{{"source": "file", "target": "/file"}}}, want: "neo4j"},
		{name: "a config from a variable", svc: map[string]any{"configs": at("variable")}, want: "unknown", wantErr: []string{"config variable"}},
		{name: "a config Docker holds", svc: map[string]any{"configs": at("external")}, want: "unknown", wantErr: []string{"config external"}},
		{name: "a volume over the file", svc: map[string]any{"volumes": []map[string]any{{"type": "volume", "source": "bh", "target": target}}}, want: "unknown", wantErr: []string{"volume bh"}},
		{name: "a command", svc: map[string]any{"command": []string{"-configfile", "/etc/bh.json"}}, want: "unknown", wantErr: []string{"command"}},
		{name: "an entrypoint", svc: map[string]any{"entrypoint": []string{"/start.sh"}}, want: "unknown", wantErr: []string{"entrypoint"}},
		{name: "a command and the file", svc: map[string]any{"command": []string{"-configfile", "/etc/bh.json"}, "configs": at("file")}, want: "unknown", wantErr: []string{"command"}},
		{name: "a command and the variable", svc: map[string]any{"command": []string{"-x"}, "environment": map[string]string{"bhe_graph_driver": "pg"}}, want: "pg"},
		{name: "an external config and a row", svc: map[string]any{"configs": at("external")}, row: "neo4j", want: "neo4j"},
		{name: "a command and a row", svc: map[string]any{"command": []string{"-x"}}, row: "pg", want: "pg"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var cfg map[string]any
			if err := json.Unmarshal(serviceConfigJSON(c.svc), &cfg); err != nil {
				t.Fatal(err)
			}
			cfg["configs"], cfg["secrets"] = objects, objects
			printed, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			_, composeFile := setupProject(t)
			d := &simDeployment{t: t, config: printed, row: c.row, rowPresent: c.row != "", nodes: 5, edges: 5}
			api := okAPI(t)
			var out bytes.Buffer
			if err := Status(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
				t.Fatalf("status: %v", err)
			}
			if want := "active driver: " + c.want; !strings.Contains(out.String(), want) {
				t.Errorf("status does not say %q:\n%s", want, out.String())
			}
			if c.want != "unknown" {
				return
			}
			err = Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL))
			if err == nil {
				t.Fatal("install went ahead without knowing the driver")
			}
			for _, want := range append(c.wantErr, "bhe_graph_driver", "nothing has been changed") {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if d.called("pg_dump -Fc -U bloodhound -d bloodhound") {
				t.Error("install took a backup before it refused")
			}
		})
	}
}

// TestInstallLeavesAPostgresGraphAloneWhenNeo4jIsEmpty covers a deployment
// that runs on PostgreSQL under a setting the installer does not see, beside
// the Neo4j service upstream's compose file still starts. BloodHound writes a
// node of its own when it first starts on a graph, so a Neo4j graph of no
// nodes is one it has never run on; migrating it over a PostgreSQL graph would
// replace the deployment's data with nothing. Install stops before it backs
// anything up, with --replace-postgres-graph and without, and says how to keep
// the graph.
func TestInstallLeavesAPostgresGraphAloneWhenNeo4jIsEmpty(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace %v", replace), func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, nodes: 5000, edges: 9000, neo4j: &[2]int{0, 0}}
			opts := simOptions(composeFile, api.URL)
			opts.ReplacePostgresGraph = replace
			err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), opts)
			if d.nodes != 5000 || d.edges != 9000 {
				t.Errorf("the PostgreSQL graph went from 5000|9000 to %d|%d", d.nodes, d.edges)
			}
			if err == nil {
				t.Fatal("install went ahead")
			}
			for _, want := range []string{"5000 nodes", "Neo4j", "bhe_graph_driver=pg", "nothing has been changed"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if d.called("pg_dump -Fc -U bloodhound -d bloodhound") || manifest.Exists(dir) {
				t.Error("install took a backup or saved a manifest before it refused")
			}
		})
	}
}

// TestInstallMigratesAnEmptyNeo4jIntoAnEmptyPostgres is the other side: with
// nothing in PostgreSQL there is nothing to lose.
func TestInstallMigratesAnEmptyNeo4jIntoAnEmptyPostgres(t *testing.T) {
	_, composeFile := setupProject(t)
	api := okAPI(t)
	d := &simDeployment{t: t, neo4j: &[2]int{0, 0}}
	if err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), simOptions(composeFile, api.URL)); err != nil {
		t.Fatal(err)
	}
}

// TestInstallOverBloodTrailWithoutAManifest covers a deployment that runs
// BloodTrail but whose .bloodtrail directory is gone (deleted for the space
// its dumps take, say). Its driver row reads bloodtrail and its image is a
// BloodTrail one, and neither is what a rollback should return to: the stock
// image cannot start on the bloodtrail driver. The new manifest records stock
// BloodHound on PostgreSQL instead, the target image is derived from the
// release and not from the installed image's own tag, and the operator is
// told.
func TestInstallOverBloodTrailWithoutAManifest(t *testing.T) {
	for _, rowPresent := range []bool{true, false} {
		t.Run(fmt.Sprintf("row present %v", rowPresent), func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 10, edges: 20, watermark: true, config: composeConfigJSON(upstreamImage, "neo4j"),
				// Compose reads back the grace period the first install wrote.
				overrideConfig: bytes.Replace(composeConfigJSON("ghcr.io/x/bt:v9.6.0-bt0.1.0", "bloodtrail"),
					[]byte(`"image":"ghcr.io/x/bt:v9.6.0-bt0.1.0"`), []byte(`"image":"ghcr.io/x/bt:v9.6.0-bt0.1.0","stop_grace_period":"2m0s"`), 1)}
			if !bytes.Contains(d.overrideConfig, []byte("stop_grace_period")) {
				t.Fatal("the simulated override has no stop_grace_period to lose")
			}
			if err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), simOptions(composeFile, api.URL)); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(filepath.Join(dir, ".bloodtrail")); err != nil {
				t.Fatal(err)
			}
			d.rowPresent = rowPresent

			opts := simOptions(composeFile, api.URL)
			opts.Image, opts.ImageRepo, opts.DriverVersion = "", "ghcr.io/x/bt", "0.2.0"
			var out bytes.Buffer
			if err := Install(context.Background(), simDeps(d, api, &out), opts); err != nil {
				t.Fatalf("install over BloodTrail: %v\n%s", err, out.String())
			}
			m, err := manifest.Load(dir)
			if err != nil {
				t.Fatal(err)
			}
			if m.TargetImage != "ghcr.io/x/bt:v9.6.0-bt0.2.0" || m.UpstreamTag != "v9.6.0" {
				t.Errorf("target image %q for upstream %q; want v9.6.0-bt0.2.0 for v9.6.0", m.TargetImage, m.UpstreamTag)
			}
			if m.OriginalImage != upstreamImage || m.OriginalDriverRow == nil || *m.OriginalDriverRow != "pg" {
				t.Errorf("the manifest records %q on %v; want the stock image on pg", m.OriginalImage, m.OriginalDriverRow)
			}
			if !strings.Contains(out.String(), "already runs BloodTrail") {
				t.Errorf("install does not say what a rollback will return to:\n%s", out.String())
			}
			override, err := os.ReadFile(filepath.Join(dir, "docker-compose.bloodtrail.yml"))
			if err != nil || !strings.Contains(string(override), "stop_grace_period: 120s") {
				t.Errorf("the rewritten override lost its stop_grace_period (%v):\n%s", err, override)
			}

			if err := Rollback(context.Background(), simDeps(d, api, &out), opts); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if !d.rowPresent || d.row != "pg" {
				t.Errorf("rollback left the driver row %q (present %v); the stock image starts on pg", d.row, d.rowPresent)
			}
		})
	}
}

// TestNeo4jCountsUseThePasswordAsItIs follows a password with a dollar sign
// from the operator's configuration, which `docker compose config` prints with
// every $ doubled, to the environment cypher-shell reads it from.
func TestNeo4jCountsUseThePasswordAsItIs(t *testing.T) {
	const password = testNeo4jPassword + "$1$$x"
	printed := strings.ReplaceAll(string(composeConfigJSON(upstreamImage, "neo4j")), testNeo4jPassword, strings.ReplaceAll(password, "$", "$$"))
	_, composeFile := setupProject(t)
	d := &envRecorder{simDeployment: &simDeployment{t: t, config: []byte(printed)}}
	c, err := composeHandle(d, composeFile, filepath.Dir(composeFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := takeInventory(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if len(d.envs) == 0 {
		t.Fatal("the Neo4j graph was not counted")
	}
	for _, env := range d.envs {
		if env != "NEO4J_PASSWORD="+password {
			t.Errorf("cypher-shell is given %q; the password is %q", env, password)
		}
	}
}

// TestNeo4jAuthIsReadAsNeo4jReadsIt pins the forms of NEO4J_AUTH: Neo4j's own
// entrypoint takes a third part, which asks for the password to be changed at
// the first login and is no part of it.
func TestNeo4jAuthIsReadAsNeo4jReadsIt(t *testing.T) {
	for auth, want := range map[string]string{
		"neo4j/" + testNeo4jPassword:            testNeo4jPassword,
		"neo4j/" + testNeo4jPassword + "/true":  testNeo4jPassword,
		"neo4j/" + testNeo4jPassword + "/TRUE":  testNeo4jPassword,
		"neo4j/" + testNeo4jPassword + "/":      testNeo4jPassword,
		"neo4j/" + testNeo4jPassword + "true":   testNeo4jPassword + "true",
		"neo4j/" + testNeo4jPassword + "/other": testNeo4jPassword + "/other", // Neo4j refuses it; taken as before
	} {
		cfg := compose.Config{Services: map[string]compose.Service{graphDBService: {Environment: map[string]string{"NEO4J_AUTH": auth}}}}
		d := &envRecorder{simDeployment: &simDeployment{t: t}}
		if _, _, err := neo4jCounts(context.Background(), dockerx.Compose{Runner: d}, cfg); err != nil {
			t.Errorf("%s: %v", auth, err)
			continue
		}
		for _, env := range d.envs {
			if env != "NEO4J_PASSWORD="+want {
				t.Errorf("NEO4J_AUTH=%s gives cypher-shell %q, want the password %q", auth, env, want)
			}
		}
	}
}

// TestPostgresCredentialsDefaultAsThePostgresImageDoes pins the user and
// database the installer reaches app-db with against the postgres image's own
// defaults: POSTGRES_USER is postgres, and POSTGRES_DB is the user.
func TestPostgresCredentialsDefaultAsThePostgresImageDoes(t *testing.T) {
	for _, c := range []struct {
		name           string
		env            map[string]string
		user, database string
	}{
		{"both set", map[string]string{"POSTGRES_USER": "bhuser", "POSTGRES_DB": "bh"}, "bhuser", "bh"},
		{"the user only", map[string]string{"POSTGRES_USER": "bhuser"}, "bhuser", "bhuser"},
		{"the database only", map[string]string{"POSTGRES_DB": "bh"}, "postgres", "bh"},
		{"neither", nil, "postgres", "postgres"},
		{"an empty value", map[string]string{"POSTGRES_USER": "", "POSTGRES_DB": ""}, "postgres", "postgres"},
		{"from files, which the configuration does not show", map[string]string{"POSTGRES_USER_FILE": "/run/secrets/u", "POSTGRES_DB_FILE": "/run/secrets/d"}, "bloodhound", "bloodhound"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := compose.Config{Services: map[string]compose.Service{appDBService: {Environment: c.env}}}
			store := appDBStore(dockerx.Compose{}, cfg)
			if store.User != c.user || store.Database != c.database {
				t.Errorf("user %q, database %q; want %q, %q", store.User, store.Database, c.user, c.database)
			}
		})
	}
}

// TestInstallSaysWhenAReleaseHasNoImageAtAll is the missing target image of
// TestInstallRefusesToSubstituteTheImageAlias on a BloodHound release for
// which no BloodTrail image exists: the alias is not there either, so the
// error must not recommend it.
func TestInstallSaysWhenAReleaseHasNoImageAtAll(t *testing.T) {
	_, composeFile := setupProject(t)
	api := okAPI(t)
	d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1}
	opts := simOptions(composeFile, api.URL)
	opts.Image, opts.ImageRepo, opts.DriverVersion = "", "ghcr.io/x/bt", "0.2.0"
	deps := simDeps(d, api, &bytes.Buffer{})
	deps.Runner = noImages{d}
	err := Install(context.Background(), deps, opts)
	if err == nil {
		t.Fatal("install went ahead without an image")
	}
	if strings.Contains(err.Error(), "--image ghcr.io/x/bt:v9.6.0") {
		t.Errorf("the error recommends an image that does not exist: %v", err)
	}
	for _, want := range []string{"ghcr.io/x/bt:v9.6.0-bt0.2.0", "no BloodTrail image", "v9.6.0"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not say %q: %v", want, err)
		}
	}
}

// noImages is the simulated deployment on a host, and with a registry, that
// has no image but the one the deployment runs.
type noImages struct{ *simDeployment }

func (r noImages) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	if len(args) > 1 && args[1] == "inspect" && args[len(args)-1] != upstreamImage {
		return nil, errors.New("no such image")
	}
	return r.simDeployment.Run(ctx, stdin, name, args...)
}

// envRecorder is the simulated deployment keeping the environment entries
// docker is handed for the commands it runs in a container.
type envRecorder struct {
	*simDeployment
	envs []string
}

func (r *envRecorder) RunEnv(ctx context.Context, env []string, stdin io.Reader, name string, args ...string) ([]byte, error) {
	r.envs = append(r.envs, env...)
	return r.simDeployment.RunEnv(ctx, env, stdin, name, args...)
}

// failingPull is a deployment whose registry has every image asked for, on a
// host that can pull none.
type failingPull struct{ noImages }

func (r failingPull) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	switch {
	case args[0] == "manifest", strings.Contains(strings.Join(args, " "), upstreamImage):
		return nil, nil
	case args[0] == "pull":
		return nil, errors.New("no space left on device")
	}
	return r.noImages.Run(ctx, stdin, name, args...)
}

// failingLineage is the simulated deployment with a database that refuses to
// end the watermark lineage.
type failingLineage struct{ *simDeployment }

func (r failingLineage) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	if strings.HasPrefix(args[len(args)-1], "do $$ begin") {
		return nil, errors.New("canceling statement due to lock timeout")
	}
	return r.simDeployment.Run(ctx, stdin, name, args...)
}

// unreadableConfig is the simulated deployment with a project docker compose
// cannot resolve once the override is out of it.
type unreadableConfig struct{ *simDeployment }

func (r unreadableConfig) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	if line := strings.Join(args, " "); strings.HasSuffix(line, " config --format json") && !strings.Contains(line, "docker-compose.bloodtrail.yml") {
		return nil, errors.New("invalid compose project")
	}
	return r.simDeployment.Run(ctx, stdin, name, args...)
}

// noContainers is the simulated deployment addressed under a name none of its
// containers has.
type noContainers struct{ *simDeployment }

func (r noContainers) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	if strings.Contains(strings.Join(args, " "), " exec -T app-db ") {
		return nil, errors.New(`service "app-db" is not running`)
	}
	return r.simDeployment.Run(ctx, stdin, name, args...)
}
