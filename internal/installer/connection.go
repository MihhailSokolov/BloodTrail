// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/dbswitch"
)

const (
	postgresPort = "5432"
	neo4jPort    = "7687"
)

// checkConnections refuses an install onto a project whose BloodHound uses
// another database than the project's own: the backup, the migration, its
// check, the driver row and the end of the watermark lineage all go to app-db
// (store) and graph-db, whatever BloodHound is connected to. It goes by
// BloodHound's connection settings, and only by what they say for certain
// (bloodhoundConnection, elsewhere); a setting that leaves room for the
// project's own services is let through. The Neo4j one matters only to a
// deployment that runs on Neo4j (driver).
func checkConnections(cfg compose.Config, store dbswitch.Store, driver string) error {
	target, ok := bloodhoundConnection(cfg, "database")
	switch {
	case !ok:
	case elsewhere(cfg, appDBService, target):
		return fmt.Errorf("BloodHound's application database is on %q (%s), not in the %s service, which is the one this install would back up, migrate into and switch. "+
			"An install onto a database outside the project is not supported. Only if %q is a proxy or pooler in front of this very %s, name %s in the setting instead and rerun; "+
			"in any other case leave the setting as it is, since BloodHound would come up on a different database; nothing has been changed",
			target.host, target.setting, appDBService, target.host, appDBService, appDBService)
	case target.database != "" && target.database != store.Database && names(cfg, appDBService, target.host) &&
		cfg.Services[appDBService].Environment["POSTGRES_DB_FILE"] == "":
		return fmt.Errorf("BloodHound uses the database %q in the %s service (%s), while that service's own settings name %q, which is the one this install would back up, migrate into and switch; "+
			"set POSTGRES_DB=%s in the %s service's environment and rerun (postgres reads it only when it creates its data directory, so with a database in place it changes nothing else); nothing has been changed",
			target.database, appDBService, target.setting, store.Database, target.database, appDBService)
	}
	if driver != "neo4j" {
		return nil
	}
	if target, ok := bloodhoundConnection(cfg, "neo4j"); ok && elsewhere(cfg, graphDBService, target) {
		return fmt.Errorf("BloodHound's graph is in the Neo4j on %q (%s), not in the %s service, which is the one this install would check the migrated graph against, so it could not tell a partial migration from a complete one. "+
			"If %q is this very %s under another name, name %s in the setting and rerun; otherwise move the deployment to PostgreSQL with BloodHound's own migration first, after which the install migrates nothing; nothing has been changed",
			target.host, target.setting, graphDBService, target.host, graphDBService, graphDBService)
	}
	return nil
}

// connection is where one of BloodHound's databases is, as its settings say.
type connection struct {
	host, port string
	database   string // "" when the settings name none
	setting    string // the setting that says so, for a message
}

// bloodhoundConnection is the connection BloodHound makes to its application
// database (database "database") or its Neo4j ("neo4j"): that section's
// connection string, else its addr and database, each from the environment
// (bhe_<database>_<key>) over the configuration file. ok is false whenever the
// settings do not give one host with certainty: none is set, one is spelled
// twice, empty (which compose also prints for one that is not set), cannot be
// parsed, lists several hosts, or may be replaced by something not to be seen
// here.
func bloodhoundConnection(cfg compose.Config, database string) (c connection, ok bool) {
	svc := cfg.Services[bloodhoundService]
	file, from, fileErr := bloodhoundConfigFile(cfg)
	section := file.Database
	if database == "neo4j" {
		section = file.Neo4j
	}
	setting := func(key, inFile string) (value, source string, certain bool) {
		name := "bhe_" + database + "_" + key
		switch values := environmentValues(svc, name); {
		case len(values) > 1 || len(values) == 1 && values[0] == "":
			return "", "", false
		case len(values) == 1:
			return values[0], name, true
		}
		return strings.TrimSpace(inFile), database + "." + key + " in " + from, fileErr == nil && svc.Overrides() == ""
	}

	if len(environmentValues(svc, "bhe_"+database+"_enable_rds_iam_auth")) > 0 || section.EnableRDSIAMAuth {
		return c, false
	}
	value, source, certain := setting("connection", section.Connection)
	if !certain {
		return c, false
	}
	if value != "" {
		if database == "neo4j" {
			c, ok = parseNeo4jConnection(value)
		} else {
			c, ok = parsePostgresConnection(value)
		}
		c.setting = source
		return c, ok
	}
	value, source, certain = setting("addr", section.Address)
	if !certain || value == "" {
		return c, false
	}
	c = connection{host: value, port: postgresPort, setting: source}
	if database == "neo4j" {
		c.port = neo4jPort
	}
	if host, port, err := net.SplitHostPort(value); err == nil {
		c.host, c.port = host, port
	}
	if name, _, certain := setting("database", section.Database); certain {
		c.database = name
	}
	return c, true
}

// parsePostgresConnection reads a PostgreSQL connection string the way
// BloodHound's client does: a URL with one of PostgreSQL's schemes, anything
// else as keyword=value pairs. ok is false when it names no single host, or
// takes settings from somewhere else.
func parsePostgresConnection(value string) (c connection, ok bool) {
	settings := map[string]string{}
	if strings.HasPrefix(value, "postgres://") || strings.HasPrefix(value, "postgresql://") {
		u, err := url.Parse(value)
		if err != nil {
			return c, false
		}
		for key := range u.Query() {
			if slices.Contains([]string{"host", "hostaddr", "port", "dbname", "database", "service"}, key) {
				return c, false
			}
		}
		settings["host"], settings["port"], settings["dbname"] = u.Hostname(), u.Port(), strings.TrimLeft(u.Path, "/")
	} else if settings, ok = parseKeywords(value); !ok || settings["service"] != "" || settings["hostaddr"] != "" {
		return c, false
	}
	c = connection{host: settings["host"], port: settings["port"], database: settings["dbname"]}
	if c.database == "" {
		c.database = settings["database"]
	}
	if c.port == "" {
		c.port = postgresPort
	}
	return c, c.host != ""
}

// parseKeywords splits libpq's keyword=value form, in which a value may be
// quoted and a backslash takes the character after it as it is.
func parseKeywords(value string) (settings map[string]string, ok bool) {
	const space = " \t\n\r\v\f"
	settings = map[string]string{}
	for value = strings.Trim(value, space); value != ""; value = strings.TrimLeft(value, space) {
		key, rest, found := strings.Cut(value, "=")
		key = strings.TrimRight(key, space)
		if !found || key == "" || strings.ContainsAny(key, space) {
			return nil, false
		}
		rest = strings.TrimLeft(rest, space)
		quoted := strings.HasPrefix(rest, "'")
		if quoted {
			rest = rest[1:]
		}
		var text strings.Builder
		i, closed := 0, !quoted
	read:
		for ; i < len(rest); i++ {
			switch b := rest[i]; {
			case b == '\\':
				if i++; i == len(rest) {
					return nil, false
				}
				text.WriteByte(rest[i])
			case quoted && b == '\'':
				closed = true
				i++
				break read
			case !quoted && strings.IndexByte(space, b) >= 0:
				break read
			default:
				text.WriteByte(b)
			}
		}
		if !closed {
			return nil, false
		}
		settings[key], value = text.String(), rest[i:]
	}
	return settings, true
}

// parseNeo4jConnection reads the URL BloodHound connects to Neo4j with, which
// has to have one of these schemes.
func parseNeo4jConnection(value string) (c connection, ok bool) {
	u, err := url.Parse(value)
	if err != nil || !slices.Contains([]string{"neo4j", "neo4j+s", "neo4j+ssc"}, u.Scheme) {
		return c, false
	}
	c = connection{host: u.Hostname(), port: u.Port(), database: strings.Trim(u.Path, "/")}
	if c.port == "" {
		c.port = neo4jPort
	}
	return c, c.host != ""
}

// hostNamePattern matches a DNS name, which leaves out a socket's path and a
// list of hosts.
var hostNamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]*[a-z0-9])?$`)

// elsewhere reports whether the connection c, which BloodHound makes, certainly
// leads to something else than the project's service: to a host name that is
// none of the service's (names). An address, a name for this host or one that
// extra_hosts gives an address, and any name at all while the service's port is
// published for other hosts to reach, may still lead to it, and so may every
// name when either service is not on the project's own networks.
func elsewhere(cfg compose.Config, service string, c connection) bool {
	bloodhound, svc := cfg.Services[bloodhoundService], cfg.Services[service]
	host := normalHost(c.host)
	switch {
	case !hostNamePattern.MatchString(host), net.ParseIP(host) != nil,
		host == "localhost", strings.HasSuffix(host, ".localhost"), strings.HasSuffix(host, ".docker.internal"),
		bloodhound.NetworkMode != "", svc.NetworkMode != "", bloodhound.ExtraHost(host),
		names(cfg, service, host):
		return false
	}
	return !slices.ContainsFunc(svc.Ports, func(p compose.Port) bool {
		return !loopback(p.HostIP) && strings.Trim(string(p.Published), `"`) == c.port
	})
}

// names reports whether host is a name the bloodhound container reaches the
// project's service by: the service's name, the container's, given or the one
// compose makes up, its host name, an alias it has on a network or in one of
// bloodhound's links, or any of them followed by a network's name.
func names(cfg compose.Config, service, host string) bool {
	svc := cfg.Services[service]
	known := append([]string{service, svc.ContainerName, svc.Hostname, cfg.Name + "-" + service + "-1", cfg.Name + "_" + service + "_1"}, svc.NetworkAliases...)
	for _, link := range cfg.Services[bloodhoundService].Links {
		if linked, alias, ok := strings.Cut(link, ":"); ok && linked == service {
			known = append(known, alias)
		}
	}
	networks := svc.Networks
	if len(networks) == 0 {
		networks = []string{compose.DefaultNetworkKey}
	}
	host = normalHost(host)
	return slices.ContainsFunc(known, func(name string) bool {
		name = strings.ToLower(name)
		return name != "" && (host == name || slices.ContainsFunc(networks, func(key string) bool {
			return host == name+"."+strings.ToLower(cfg.NetworkName(key))
		}))
	})
}

func normalHost(host string) string { return strings.TrimSuffix(strings.ToLower(host), ".") }

func loopback(hostIP string) bool {
	ip := net.ParseIP(hostIP)
	return ip != nil && ip.IsLoopback()
}
