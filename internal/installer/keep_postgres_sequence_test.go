// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
	"github.com/MihhailSokolov/BloodTrail/internal/toolapi"
)

// simDeployment stands in for a BloodHound deployment across several
// installer runs: it keeps the state the installer's own statements change --
// the driver row, the migration marker, the PostgreSQL graph's size and
// BloodTrail's watermark table -- and answers every other docker command the
// way a running, healthy deployment would. The fakes elsewhere script one
// run each; a sequence of runs that hands state from one to the next needs
// this.
type simDeployment struct {
	t            *testing.T
	row          string
	rowPresent   bool
	markerTable  bool
	marker       bool
	watermark    bool
	nodes, edges int
	migrateTo    [2]int // what the next migration leaves in PostgreSQL

	// The rest describes a deployment that differs from the usual one, a
	// Neo4j graph of 10|20 behind composeConfigJSON's services.
	config         []byte            // what `docker compose config` prints; nil for the usual services
	overrideConfig []byte            // the same once the installer's override is one of the files; nil for config
	neo4j          *[2]int           // the Neo4j graph; nil for 10|20
	image          string            // the image the bloodhound container runs, as `docker compose ps` names it
	images         map[string]string // where an image is found: "host", "registry", or not listed for nowhere; nil for all on the host
	schema         int64             // the newest migration in BloodHound's goose_db_version; 0 for no such table
	neverStarted   bool              // whether app-db has no database_switch table
	quiet          bool              // whether the container's log shows no Info line, the driver's own included
	calls          []string
}

// configFor is what `docker compose config` prints for the files line names.
func (s *simDeployment) configFor(line string) []byte {
	switch {
	case s.overrideConfig != nil && strings.Contains(line, "docker-compose.bloodtrail.yml"):
		return s.overrideConfig
	case s.config != nil:
		return s.config
	}
	return composeConfigJSON(upstreamImage, "neo4j")
}

// neo4jCount answers cypher-shell with the Neo4j graph's nodes (0) or edges (1).
func (s *simDeployment) neo4jCount(which int) []byte {
	graph := [2]int{10, 20}
	if s.neo4j != nil {
		graph = *s.neo4j
	}
	return []byte(fmt.Sprintf("count\n%d\n", graph[which]))
}

// called reports whether a command that ended in suffix ran.
func (s *simDeployment) called(suffix string) bool {
	for _, c := range s.calls {
		if strings.HasSuffix(c, suffix) {
			return true
		}
	}
	return false
}

var setRowValue = regexp.MustCompile(`insert into database_switch \(driver\) values \('([a-z0-9+_-]+)'\)`)

func (s *simDeployment) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	return s.RunEnv(ctx, nil, stdin, name, args...)
}

func (s *simDeployment) RunEnv(_ context.Context, _ []string, _ io.Reader, name string, args ...string) ([]byte, error) {
	line := strings.Join(append([]string{name}, args...), " ")
	s.calls = append(s.calls, line)
	const psql = "exec -T app-db psql -v ON_ERROR_STOP=1 -U bloodhound -d bloodhound -tAc "
	if i := strings.Index(line, psql); i >= 0 {
		return s.sql(line[i+len(psql):])
	}
	switch {
	case strings.HasSuffix(line, " config --format json"):
		return s.configFor(line), nil
	case strings.HasSuffix(line, " ps --format json bloodhound"):
		return []byte(fmt.Sprintf(`[{"ID":"cafe01","Image":%q}]`, s.image)), nil
	case strings.HasPrefix(line, "docker inspect -f "):
		return []byte("cafe01 2026-09-02T00:00:00Z\n"), nil
	case strings.HasSuffix(line, " logs --no-color bloodhound"):
		return []byte("boot\n"), nil
	case strings.Contains(line, " logs --no-color --since ") && s.quiet:
		return nil, nil
	case strings.Contains(line, " logs --no-color --since "):
		return []byte("BloodTrail driver active version=test mode=engine backend=pg engine=true\n"), nil
	case strings.HasSuffix(line, "MATCH (n) RETURN count(n)"):
		return s.neo4jCount(0), nil
	case strings.HasSuffix(line, "MATCH ()-[r]->() RETURN count(r)"):
		return s.neo4jCount(1), nil
	case strings.HasSuffix(line, " exec -T app-db pg_dump -Fc -U bloodhound -d bloodhound"):
		return []byte("PGDMP"), nil
	case strings.HasPrefix(line, "docker image inspect "), strings.HasPrefix(line, "docker manifest inspect "), strings.HasPrefix(line, "docker pull "):
		return nil, s.findImage(args)
	case strings.HasSuffix(line, " up -d"):
		return nil, s.up(line)
	case strings.HasSuffix(line, " restart bloodhound"):
		return nil, nil
	}
	s.t.Errorf("unscripted command %q", line)
	return nil, fmt.Errorf("unscripted command %q", line)
}

// findImage answers docker's image commands from s.images; a pull puts an image
// the registry has on the host.
func (s *simDeployment) findImage(args []string) error {
	image := args[len(args)-1]
	where, listed := s.images[image]
	switch {
	case s.images == nil, where == "host", listed && args[0] == "manifest":
		return nil
	case args[0] == "pull" && listed:
		s.images[image] = "host"
		return nil
	}
	return fmt.Errorf("Error response from daemon: manifest for %s not found: manifest unknown", image)
}

// up is `docker compose up -d` of the files line names, which pulls an image
// that is not on the host and fails when it cannot.
func (s *simDeployment) up(line string) error {
	cfg, err := compose.ParseConfig(s.configFor(line))
	if err != nil {
		return err
	}
	return s.findImage([]string{"pull", cfg.Services["bloodhound"].Image})
}

func (s *simDeployment) sql(stmt string) ([]byte, error) {
	switch {
	case stmt == readRowSQL && s.neverStarted:
		return nil, fmt.Errorf(`ERROR:  relation "database_switch" does not exist`)
	case stmt == readRowSQL:
		if !s.rowPresent {
			return nil, nil
		}
		return []byte(s.row + "\n"), nil
	case strings.HasPrefix(stmt, "create table if not exists database_switch"):
		m := setRowValue.FindStringSubmatch(stmt)
		if m == nil {
			s.t.Errorf("unreadable row write %q", stmt)
			return nil, fmt.Errorf("unreadable row write")
		}
		s.row, s.rowPresent = m[1], true
		if strings.Contains(stmt, "delete from bloodtrail_migration") {
			s.markerTable, s.marker = true, false
		}
		return []byte("INSERT 0 1\n"), nil
	case stmt == "delete from database_switch":
		s.rowPresent = false
		return nil, nil
	case strings.HasPrefix(stmt, "create table if not exists bloodtrail_migration") && strings.Contains(stmt, "insert into bloodtrail_migration"):
		s.markerTable, s.marker = true, true
		return []byte("INSERT 0 1\n"), nil
	case stmt == "select count(*) from bloodtrail_migration":
		if !s.markerTable {
			return nil, fmt.Errorf(`ERROR:  relation "bloodtrail_migration" does not exist`)
		}
		if s.marker {
			return []byte("1\n"), nil
		}
		return []byte("0\n"), nil
	case strings.Contains(stmt, "goose_db_version"):
		if s.schema == 0 {
			return nil, fmt.Errorf(`ERROR:  relation "goose_db_version" does not exist`)
		}
		return []byte(fmt.Sprintf("%d\n", s.schema)), nil
	case stmt == watermarkSQL:
		if s.watermark {
			return []byte("t\n"), nil
		}
		return []byte("f\n"), nil
	case strings.HasPrefix(stmt, "select (select count(*) from node)"):
		return []byte(fmt.Sprintf("%d|%d\n", s.nodes, s.edges)), nil
	case strings.HasPrefix(stmt, "truncate table edge, node"):
		s.nodes, s.edges = 0, 0
		return []byte("TRUNCATE TABLE\nDO\n"), nil
	case strings.HasPrefix(stmt, "do $$ begin"):
		return []byte("DO\n"), nil
	}
	s.t.Errorf("unscripted statement %q", stmt)
	return nil, fmt.Errorf("unscripted statement %q", stmt)
}

// simToolAPI is the deployment's tool API: the migrator fills PostgreSQL with
// migrateTo and, as BloodHound's does, switches the driver row to pg.
type simToolAPI struct{ d *simDeployment }

func (a simToolAPI) Do(_ context.Context, method, url string) (int, []byte, error) {
	switch {
	case method == http.MethodGet && strings.HasSuffix(url, "/pg-migration/status"):
		return http.StatusOK, []byte(`{"state":"idle"}`), nil
	case method == http.MethodPut && strings.HasSuffix(url, "/pg-migration/neo-to-pg"):
		a.d.nodes, a.d.edges = a.d.migrateTo[0], a.d.migrateTo[1]
		return http.StatusAccepted, nil, nil
	case method == http.MethodPut && strings.HasSuffix(url, "/graph-db/switch/pg"):
		a.d.row, a.d.rowPresent = "pg", true
		return http.StatusOK, nil, nil
	}
	return http.StatusNotFound, nil, nil
}

// TestKeepPostgresRefusesAGraphAFailedReplacementLeft is the sequence in
// which BloodTrail's watermark table alone would have let `rollback
// --keep-postgres` keep a half-migrated graph: the table only proves a
// BloodTrail server once ran against the database, and a truncate keeps it.
//
//  1. install from Neo4j succeeds (and BloodTrail creates its table);
//  2. plain rollback;
//  3. install --replace-postgres-graph truncates and the migration fails
//     midway (PostgreSQL ends up short);
//  4. plain rollback, which deletes that install's manifest;
//  5. install is refused over the populated PostgreSQL graph;
//  6. rollback --keep-postgres of the refused install.
//
// The migration marker in PostgreSQL survives step 4, so step 5 must not
// suggest --keep-postgres and step 6 must refuse. Without steps 3 and 4 the
// same sequence is the recovery --keep-postgres exists for, and goes through.
func TestKeepPostgresRefusesAGraphAFailedReplacementLeft(t *testing.T) {
	for _, failedReplacement := range []bool{true, false} {
		t.Run(fmt.Sprintf("failed replacement %v", failedReplacement), func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"data":{}}`)) }))
			defer api.Close()
			d := &simDeployment{t: t}
			deps := func(out *bytes.Buffer) Deps {
				return Deps{Runner: d, HTTP: api.Client(), Out: out,
					NewToolAPITransport: func(string) toolapi.Transport { return simToolAPI{d} }}
			}
			day := 0
			install := func(replace bool) error {
				day++
				return Install(context.Background(), deps(&bytes.Buffer{}), Options{ComposeFile: composeFile, Image: "ghcr.io/x/bt:v9.6.0-bt0.1.0", APIURL: api.URL, Yes: true,
					ReplacePostgresGraph: replace, MigrationTimeout: time.Second, VerifyTimeout: time.Second,
					Now: func() time.Time { return time.Date(2026, 9, day, 0, 0, 0, 0, time.UTC) }})
			}
			rollback := func(keep bool) error {
				var out bytes.Buffer
				err := Rollback(context.Background(), deps(&out), Options{ComposeFile: composeFile, Yes: true, APIURL: api.URL, VerifyTimeout: time.Second, KeepPostgres: keep})
				if err != nil {
					return fmt.Errorf("%w\n%s", err, out.String())
				}
				return nil
			}

			// 1 and 2.
			d.migrateTo = [2]int{10, 20}
			if err := install(false); err != nil {
				t.Fatalf("step 1, install: %v", err)
			}
			if d.marker || d.row != "bloodtrail" {
				t.Fatalf("step 1 left the marker %v and the row %q; want it cleared with the switch to bloodtrail", d.marker, d.row)
			}
			d.watermark = true // BloodTrail's first boot creates its table.
			if err := rollback(false); err != nil {
				t.Fatalf("step 2, rollback: %v", err)
			}

			// 3 and 4.
			if failedReplacement {
				d.migrateTo = [2]int{10, 0}
				if err := install(true); err == nil || !strings.Contains(err.Error(), "rollback") {
					t.Fatalf("step 3, the failing replacement: %v", err)
				}
				if !d.marker {
					t.Fatal("step 3 left no marker for its unfinished migration")
				}
				if err := rollback(false); err != nil {
					t.Fatalf("step 4, rollback: %v", err)
				}
				if !d.marker {
					t.Fatal("a plain rollback cleared the migration marker")
				}
				if manifest.Exists(dir) {
					t.Fatal("step 4 left the manifest")
				}
			}

			// 5.
			err := install(false)
			if err == nil || !strings.Contains(err.Error(), "refusing") {
				t.Fatalf("step 5: expected the refusal, got %v", err)
			}
			if got := strings.Contains(err.Error(), "rollback --keep-postgres"); got == failedReplacement {
				t.Fatalf("step 5: the refusal names --keep-postgres: %v, want %v:\n%v", got, !failedReplacement, err)
			}
			if failedReplacement && !strings.Contains(err.Error(), "did not complete") {
				t.Fatalf("step 5: the refusal does not say a migration did not complete:\n%v", err)
			}

			// 6.
			err = rollback(true)
			if failedReplacement {
				if err == nil || !strings.Contains(err.Error(), "did not complete") {
					t.Fatalf("step 6: rollback --keep-postgres of a half-migrated graph: %v", err)
				}
				if d.rowPresent {
					t.Fatalf("step 6 wrote the driver row as %q although it refused", d.row)
				}
				return
			}
			if err != nil {
				t.Fatalf("step 6: rollback --keep-postgres after a plain rollback of a successful install: %v", err)
			}
			if !d.rowPresent || d.row != "pg" {
				t.Fatalf("step 6 left the driver row %q (present %v); want pg", d.row, d.rowPresent)
			}
		})
	}
}
