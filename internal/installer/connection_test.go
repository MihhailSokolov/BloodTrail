// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

// TestCheckConnections pins which connection settings the installer takes for
// its own services, which it refuses, and which it leaves alone because they do
// not say for certain where they lead. The installer works on app-db (and
// checks a migration against graph-db), so a BloodHound that uses another
// database would be backed up, migrated and switched in the wrong one.
func TestCheckConnections(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bh.json")
	writeFile(t, path, `{"version": 1, "database": {"addr": "pg01.corp.example:5432", "database": "bloodhound"}, "neo4j": {"connection": "neo4j://neo4j:x@neo01.corp.example:7687/"}}`)
	broken := filepath.Join(dir, "broken.json")
	writeFile(t, broken, "{")

	pg := func(value string) map[string]string { return map[string]string{"bhe_database_connection": value} }
	neo := func(value string) map[string]string { return map[string]string{"bhe_neo4j_connection": value} }
	for _, c := range []struct {
		name       string
		env        map[string]string
		bloodhound map[string]any // further keys of the bloodhound service
		appDB      map[string]any // further keys of app-db
		driver     string         // "pg" when empty
		want       string         // "" when it is let through, else part of the refusal
	}{
		{name: "nothing set"},
		{name: "upstream's example", env: pg("user=bloodhound password=x dbname=bloodhound host=app-db")},
		{name: "keywords, quoted and spaced", env: pg(`user = bloodhound password='a b\'c host=x' dbname = 'bloodhound' host = app-db`)},
		{name: "a URL", env: pg("postgresql://bloodhound:x@app-db:5432/bloodhound?sslmode=disable")},
		{name: "another case, a final dot", env: pg("postgres://bloodhound:x@APP-DB./bloodhound")},
		{name: "the parts", env: map[string]string{"bhe_database_addr": "app-db:5432", "bhe_database_database": "bloodhound", "bhe_database_username": "bloodhound", "bhe_database_secret": "x"}},
		{name: "the container's name", env: pg("host=bh-db dbname=bloodhound"), appDB: map[string]any{"container_name": "bh-db"}},
		{name: "the host name", env: pg("host=dbhost dbname=bloodhound"), appDB: map[string]any{"hostname": "dbhost"}},
		{name: "a network alias", env: pg("host=database dbname=bloodhound"), appDB: map[string]any{"networks": map[string]any{"default": map[string]any{"aliases": []string{"database"}}}}},
		{name: "a link's alias", env: pg("host=linked dbname=bloodhound"), bloodhound: map[string]any{"links": []string{"app-db:linked"}}},
		{name: "the container's default name", env: pg("host=bh-app-db-1 dbname=bloodhound")},
		{name: "the name on its network", env: pg("host=app-db.bh_default dbname=bloodhound")},

		{name: "another host, keywords", env: pg("user=bh password=x dbname=bloodhound host=pg01.corp.example"), want: `"pg01.corp.example"`},
		{name: "another host, URL", env: pg("postgresql://bh:x@pg01.corp.example/bloodhound"), want: `"pg01.corp.example"`},
		{name: "another host, upper-case name", env: map[string]string{"BHE_DATABASE_CONNECTION": "host=pg01.corp.example"}, want: `"pg01.corp.example"`},
		{name: "another host, the parts", env: map[string]string{"bhe_database_addr": "pg01.corp.example:5432"}, want: `"pg01.corp.example"`},
		{name: "another host, the configuration file", bloodhound: map[string]any{"volumes": configFileMount(path)}, want: `"pg01.corp.example"`},
		{name: "the environment over the file", env: pg("host=app-db dbname=bloodhound"), bloodhound: map[string]any{"volumes": configFileMount(path)}},
		{name: "a pooler among the services", env: pg("host=pgbouncer dbname=bloodhound"), want: `"pgbouncer"`},
		{name: "another database", env: pg("host=app-db dbname=other"), want: "POSTGRES_DB=other"},
		{name: "another database, URL", env: pg("postgresql://bh:x@app-db/other"), want: "POSTGRES_DB=other"},

		// What does not settle it is let through.
		{name: "no database named", env: pg("user=bh host=app-db")},
		{name: "no host named", env: pg("user=bh dbname=other")},
		{name: "an address", env: pg("host=10.0.0.5 dbname=other")},
		{name: "an IPv6 address", env: pg("postgresql://bh:x@[fd00::5]:5432/other")},
		{name: "this host", env: pg("host=host.docker.internal dbname=other")},
		{name: "loopback", env: pg("host=localhost dbname=other")},
		{name: "a socket", env: pg("host=/var/run/postgresql dbname=other")},
		{name: "several hosts", env: pg("postgresql://bh:x@pg01:5432,pg02:5432/other")},
		{name: "several hosts, keywords", env: pg("host=pg01,pg02 dbname=other")},
		{name: "a host in the query", env: pg("postgresql://bh:x@pg01/other?host=app-db")},
		{name: "a service file", env: pg("service=bh host=pg01")},
		{name: "not a connection string", env: pg("app-db")},
		{name: "an open quote", env: pg("host=pg01 password='x")},
		{name: "a password with a space", env: pg("password=a b host=pg01")},
		{name: "an empty value", env: pg("")},
		{name: "two spellings", env: map[string]string{"bhe_database_connection": "host=pg01", "BHE_DATABASE_CONNECTION": "host=app-db"}},
		{name: "RDS IAM authentication", env: map[string]string{"bhe_database_connection": "host=pg01", "bhe_database_enable_rds_iam_auth": "true"}},
		{name: "a file that cannot be read", bloodhound: map[string]any{"volumes": configFileMount(broken)}},
		{name: "a file a command may replace", bloodhound: map[string]any{"volumes": configFileMount(path), "command": []string{"-configfile", "/x.json"}}},
		{name: "a name extra_hosts gives an address", env: pg("host=pg01 dbname=bloodhound"), bloodhound: map[string]any{"extra_hosts": []string{"pg01=10.0.0.5"}}},
		{name: "the host's network", env: pg("host=pg01 dbname=bloodhound"), bloodhound: map[string]any{"network_mode": "host"}},
		{name: "a name that may be this host's", env: pg("host=bh.corp.example port=15432 dbname=bloodhound"),
			appDB: map[string]any{"ports": []map[string]any{{"target": 5432, "published": "15432", "protocol": "tcp"}}}},
		{name: "a port app-db does not publish", env: pg("host=bh.corp.example dbname=bloodhound"),
			appDB: map[string]any{"ports": []map[string]any{{"target": 5432, "published": "15432", "protocol": "tcp"}}}, want: `"bh.corp.example"`},
		{name: "a port published on loopback only", env: pg("host=bh.corp.example dbname=bloodhound"),
			appDB: map[string]any{"ports": []map[string]any{{"host_ip": "127.0.0.1", "target": 5432, "published": "5432", "protocol": "tcp"}}}, want: `"bh.corp.example"`},
		{name: "a database name in a file", env: pg("host=app-db dbname=other"), appDB: map[string]any{"environment": map[string]string{"POSTGRES_DB_FILE": "/run/secrets/db"}}},

		{name: "graph-db", env: neo("neo4j://neo4j:x@graph-db:7687/"), driver: "neo4j"},
		{name: "another Neo4j", env: neo("neo4j://neo4j:x@neo01.corp.example:7687/"), driver: "neo4j", want: `"neo01.corp.example"`},
		{name: "another Neo4j, the parts", env: map[string]string{"bhe_neo4j_addr": "neo01.corp.example:7687"}, driver: "neo4j", want: `"neo01.corp.example"`},
		{name: "another Neo4j that is not in use", env: neo("neo4j://neo4j:x@neo01.corp.example:7687/")},
		{name: "a Neo4j address", env: neo("neo4j://neo4j:x@10.0.0.7:7687/"), driver: "neo4j"},
		{name: "a Neo4j setting BloodHound cannot use", env: neo("bolt://neo01"), driver: "neo4j"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var raw map[string]any
			svc := map[string]any{"environment": c.env}
			for key, value := range c.bloodhound {
				svc[key] = value
			}
			if err := json.Unmarshal(serviceConfigJSON(svc), &raw); err != nil {
				t.Fatal(err)
			}
			for key, value := range c.appDB {
				raw["services"].(map[string]any)["app-db"].(map[string]any)[key] = value
			}
			printed, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := compose.ParseConfig(printed)
			if err != nil {
				t.Fatal(err)
			}
			driver := c.driver
			if driver == "" {
				driver = "pg"
			}
			err = checkConnections(cfg, appDBStore(dockerx.Compose{}, cfg), driver)
			switch {
			case c.want == "" && err != nil:
				t.Errorf("refused: %v", err)
			case c.want != "" && err == nil:
				t.Error("let through")
			case c.want != "" && !strings.Contains(err.Error(), c.want):
				t.Errorf("the refusal does not say %q: %v", c.want, err)
			}
		})
	}
}

// TestInstallRefusesADatabaseThatIsNotTheProjects pins the refusals at the
// place that matters, before the backup, for both databases, and that the
// message holds none of the connection string's credentials.
func TestInstallRefusesADatabaseThatIsNotTheProjects(t *testing.T) {
	const secret = "test-only-db-password"
	for name, c := range map[string]struct {
		env  map[string]string
		want []string
	}{
		"PostgreSQL": {map[string]string{"bhe_graph_driver": "pg", "bhe_database_connection": "user=bh password=" + secret + " dbname=bloodhound host=pg01.corp.example"},
			[]string{"pg01.corp.example", "app-db", "bhe_database_connection"}},
		"Neo4j": {map[string]string{"bhe_graph_driver": "neo4j", "bhe_neo4j_connection": "neo4j://neo4j:" + secret + "@neo01.corp.example:7687/"},
			[]string{"neo01.corp.example", "graph-db", "bhe_neo4j_connection"}},
	} {
		t.Run(name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			d := &simDeployment{t: t, nodes: 0, migrateTo: [2]int{10, 20}, config: serviceConfigJSON(map[string]any{"environment": c.env})}
			var out bytes.Buffer
			err := Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL))
			if err == nil {
				t.Fatal("installed onto a database BloodHound does not use")
			}
			for _, want := range append(c.want, "nothing has been changed") {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			if strings.Contains(err.Error()+out.String(), secret) {
				t.Error("the password in the setting is printed")
			}
			if d.called("pg_dump -Fc -U bloodhound -d bloodhound") || d.rowPresent || manifest.Exists(dir) {
				t.Error("install changed something before it refused")
			}
			// The commands an installed deployment needs must not depend on it.
			if err := Status(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
				t.Errorf("status: %v", err)
			}
		})
	}
}

// TestInstallRefusesADatabaseBloodHoundNeverStartedOn covers an app-db without
// a database_switch table, which BloodHound creates whenever it starts: either
// the deployment is new, or BloodHound uses another database. A table with no
// row in it is an ordinary deployment, and status and rollback go by neither.
func TestInstallRefusesADatabaseBloodHoundNeverStartedOn(t *testing.T) {
	dir, composeFile := setupProject(t)
	api := okAPI(t)
	d := &simDeployment{t: t, config: composeConfigJSON(upstreamImage, "pg"), neverStarted: true}
	var out bytes.Buffer
	err := Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL))
	if err == nil {
		t.Fatal("installed onto a database BloodHound has never started on")
	}
	for _, want := range []string{"never started", "app-db", "docker compose up -d", "nothing has been changed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}
	if d.called("pg_dump -Fc -U bloodhound -d bloodhound") || manifest.Exists(dir) {
		t.Error("install took a backup or saved a manifest before it refused")
	}
	if err := Status(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
		t.Errorf("status: %v", err)
	}

	// Installed, and then the table is gone: rollback still works.
	d.neverStarted = false
	if err := Install(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
		t.Fatalf("install with a table and no row: %v", err)
	}
	d.neverStarted = true
	if err := Rollback(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL)); err != nil {
		t.Errorf("rollback: %v", err)
	}
}
