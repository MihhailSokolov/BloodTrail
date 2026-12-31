// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/dockerx"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

// Rollback restores a project that may have changed since the install, which
// was the last to look at it as a whole. What follows asks, before anything is
// changed, whether that project can start. It refuses only what would certainly
// leave the deployment down, always with something the operator can do about it:
// an installation must stay possible to roll back.

const projectNameVariable = "COMPOSE_PROJECT_NAME"

// checkProjectName refuses to roll back the installation m records from a shell
// that gives docker compose another project name: every command of rollback
// would go to the containers of that other project, which may well be a second
// deployment made from the same files.
func checkProjectName(m manifest.Manifest) error {
	name := os.Getenv(projectNameVariable)
	if name == "" || m.ProjectName == "" || name == m.ProjectName {
		return nil
	}
	return fmt.Errorf("%s is set in this shell's environment to %q, but BloodTrail was installed into the project %q, so docker compose would address other containers than those of this installation; "+
		"unset it, or set it to %s, and rerun (if the project has been given the new name since, put %s=%s in .env and unset it in the shell); nothing has been changed",
		projectNameVariable, name, m.ProjectName, m.ProjectName, projectNameVariable, name)
}

// projectNameLine matches a line that names the project in .env.
var projectNameLine = regexp.MustCompile(`(?m)^[ \t]*(export[ \t]+)?` + projectNameVariable + `[ \t]*[=:]`)

// checkHiddenProjectName is checkProjectName for a variable the shell sets to
// nothing, which hides the name in .env, env, from docker compose all the same:
// cfg is the project as docker compose reads it here.
func checkHiddenProjectName(m manifest.Manifest, cfg compose.Config, env string) error {
	if value, set := os.LookupEnv(projectNameVariable); !set || value != "" || !renamed(m, cfg) || !projectNameLine.MatchString(env) {
		return nil
	}
	return fmt.Errorf("%s is set to nothing in this shell's environment, which hides the name .env gives the project: docker compose calls it %q here, and BloodTrail was installed into the project %q; "+
		"unset it and rerun; nothing has been changed", projectNameVariable, cfg.Name, m.ProjectName)
}

// renamed reports whether docker compose has another name for the project cfg
// than when the install m records was made.
func renamed(m manifest.Manifest, cfg compose.Config) bool {
	return cfg.Name != "" && m.ProjectName != "" && cfg.Name != m.ProjectName
}

// restoredHandle addresses the project as it is once rollback has made env of
// its .env and deleted the installer's override.
func restoredHandle(runner dockerx.Runner, m manifest.Manifest, env string) (dockerx.Compose, error) {
	c := dockerx.Compose{Runner: runner, ProjectDir: m.ProjectDir}
	files, err := filesListedIn(env, m.ComposeFile, m.ProjectDir, false)
	if err != nil {
		return c, err
	}
	files = slices.DeleteFunc(files, func(f string) bool { return f == m.OverrideFile })
	if len(files) == 0 {
		return c, errors.New("no compose file is left without the installer's override")
	}
	c.File, c.ExtraFiles = files[0], files[1:]
	return c, nil
}

// checkNeo4jIsThere refuses to put BloodHound back on Neo4j in the project cfg
// when that has no Neo4j left: no graph-db service, and BloodHound's own
// settings name no other place (neo4jIsGone). row is the driver row the
// rollback restores, nil for none.
func checkNeo4jIsThere(cfg compose.Config, row *string, rerun string) error {
	if !restoresNeo4j(cfg, row) || !neo4jIsGone(cfg) {
		return nil
	}
	return fmt.Errorf("this rollback puts BloodHound back on the Neo4j it ran on before the install, but the project has no %s service any more, and BloodHound could not start without it. "+
		"To keep the graph BloodTrail has now, in PostgreSQL, run `bloodtrail rollback --keep-postgres`. To go back to the Neo4j graph as it was at the install, "+
		"put the %s service back with its data volume (if it only sits behind a profile, set COMPOSE_PROFILES in .env to that profile), or, if that Neo4j now runs elsewhere, set bhe_neo4j_connection in the %s service's environment to it, and %s; nothing has been changed",
		graphDBService, graphDBService, bloodhoundService, rerun)
}

// restoresNeo4j reports whether BloodHound certainly boots on Neo4j in the
// project cfg with the driver row given, nil for none.
func restoresNeo4j(cfg compose.Config, row *string) bool {
	if row != nil {
		return *row == "neo4j"
	}
	driver, err := resolveDriver("", false, cfg)
	return err == nil && driver == "neo4j"
}

// neo4jIsGone reports whether the BloodHound of the project cfg would certainly
// look for its Neo4j in a graph-db service the project does not have. A name
// something else may answer to -- another service, a host extra_hosts names, a
// container on a network that is not the project's own -- and settings that
// cannot be read for certain leave that open.
func neo4jIsGone(cfg compose.Config) bool {
	if _, ok := cfg.Services[graphDBService]; ok {
		return false
	}
	svc, ok := cfg.Services[bloodhoundService]
	if !ok || svc.NetworkMode != "" || slices.ContainsFunc(svc.Networks, func(key string) bool { return cfg.Networks[key].IsExternal() }) {
		return false
	}
	host := graphDBService
	if c, ok := bloodhoundConnection(cfg, "neo4j"); ok {
		host = c.host
	} else if !neo4jUnset(cfg) {
		return false
	}
	if !names(cfg, graphDBService, host) || svc.ExtraHost(normalHost(host)) {
		return false
	}
	for service := range cfg.Services {
		if names(cfg, service, host) {
			return false
		}
	}
	return true
}

// neo4jUnset reports whether nothing the bloodhound service of the project cfg
// sets says where Neo4j is, which leaves the configuration in BloodHound's own
// image: that one names the graph-db service.
func neo4jUnset(cfg compose.Config) bool {
	svc := cfg.Services[bloodhoundService]
	for _, key := range []string{"connection", "addr", "enable_rds_iam_auth"} {
		if len(environmentValues(svc, "bhe_neo4j_"+key)) > 0 {
			return false
		}
	}
	file, _, err := bloodhoundConfigFile(cfg)
	return err == nil && svc.Overrides() == "" && file.Neo4j == databaseSettings{}
}

// ensureRestoredImages puts the images the restored project cfg starts on the
// host, before the driver row and the compose files are changed: found missing
// at the restart, an image nobody has leaves the deployment down with its
// driver switched. withNeo4j says whether graph-db is needed as well.
func ensureRestoredImages(ctx context.Context, runner dockerx.Runner, cfg compose.Config, withNeo4j bool, rerun string, say func(string, ...any)) error {
	services := []string{bloodhoundService}
	if withNeo4j {
		services = append(services, graphDBService)
	}
	for _, name := range services {
		svc := cfg.Services[name]
		if svc.Image == "" || svc.Builds() {
			continue
		}
		if err := ensureImage(ctx, runner, svc.Image, svc.Platform, say); err != nil {
			advice := fmt.Sprintf("set the %s service's image in your compose file to one that exists", name)
			if name == bloodhoundService {
				advice = "set BLOODHOUND_TAG in .env (or the image in your compose file) to the release that has been running, or a newer one, " + hubTagForm
			}
			return fmt.Errorf("the image %s, which the restored project starts for its %s service, is not on this host and could not be pulled: %s; "+
				"%s; if the image does exist, make the registry reachable or `docker pull` it first; then %s; nothing has been changed", svc.Image, name, strings.TrimSpace(err.Error()), advice, rerun)
		}
	}
	return nil
}
