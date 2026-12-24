// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
)

// TestInstallAndRollbackFindThePublishedAPI covers a project that publishes
// BloodHound somewhere else than 127.0.0.1:8080 (BLOODHOUND_PORT and
// BLOODHOUND_HOST in upstream's .env.example): without --api-url the API is
// looked for where the compose configuration publishes it, by install and by
// rollback, and --api-url wins over that.
func TestInstallAndRollbackFindThePublishedAPI(t *testing.T) {
	api := okAPI(t)
	u, err := url.Parse(api.URL)
	if err != nil {
		t.Fatal(err)
	}
	published := func(port string) []byte {
		return serviceConfigJSON(map[string]any{
			"environment": map[string]string{"bhe_graph_driver": "pg"},
			"ports": []map[string]any{
				{"mode": "ingress", "target": 2112, "published": "1", "protocol": "tcp"},
				{"mode": "ingress", "host_ip": "0.0.0.0", "target": 8080, "published": port, "protocol": "tcp"},
			},
		})
	}
	for _, c := range []struct {
		name, port, flag string
	}{
		{"from the configuration", u.Port(), ""},
		{"from the flag", "1", api.URL},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 10, edges: 20, config: published(c.port)}
			var out bytes.Buffer
			opts := simOptions(composeFile, c.flag)
			if err := Install(context.Background(), simDeps(d, api, &out), opts); err != nil {
				t.Fatalf("install: %v\n%s", err, out.String())
			}
			if err := Rollback(context.Background(), simDeps(d, api, &out), opts); err != nil {
				t.Fatalf("rollback: %v\n%s", err, out.String())
			}
			if manifest.Exists(dir) {
				t.Error("rollback did not finish")
			}
		})
	}
}

// TestVerificationWhenTheLogLevelHidesTheDriverLine covers a deployment whose
// log level drops Info lines, and with them the driver's: the line is not
// waited for, and the image the container runs is checked in its place. A
// level that shows Info -- the default, one BloodHound does not know, one
// BLOODTRAIL_LOG_LEVEL widens -- and one that cannot be told keep the wait, so
// there a container that never logs the line still fails the verification.
func TestVerificationWhenTheLogLevelHidesTheDriverLine(t *testing.T) {
	const image = "ghcr.io/x/bt:v9.6.0-bt0.1.0"
	for _, c := range []struct {
		name    string
		env     map[string]string
		file    string // the mounted configuration file's content; "" for none
		running string
		want    string // "" when the verification passes, else part of its error
	}{
		{name: "WARN", env: map[string]string{"bhe_log_level": "WARN"}, running: image},
		{name: "error, upper-case name", env: map[string]string{"BHE_LOG_LEVEL": " error "}, running: image},
		{name: "WARN in the configuration file", file: `{"log_level": "WARN"}`, running: image},
		{name: "WARN on both", env: map[string]string{"bhe_log_level": "WARN", "BLOODTRAIL_LOG_LEVEL": "warn"}, running: image},
		{name: "WARN, and another image running", env: map[string]string{"bhe_log_level": "WARN"}, running: upstreamImage, want: "runs the image " + upstreamImage},
		{name: "the default", running: image, want: "never logged"},
		{name: "a level BloodHound ignores", env: map[string]string{"bhe_log_level": "WARNING"}, running: image, want: "never logged"},
		{name: "WARN widened by BloodTrail's own", env: map[string]string{"bhe_log_level": "WARN", "BLOODTRAIL_LOG_LEVEL": "Info"}, running: image, want: "never logged"},
		{name: "WARN with a BloodTrail level that stops the driver", env: map[string]string{"bhe_log_level": "WARN", "BLOODTRAIL_LOG_LEVEL": "loud"}, running: image, want: "never logged"},
		{name: "the environment over the file", env: map[string]string{"bhe_log_level": "INFO"}, file: `{"log_level": "WARN"}`, running: image, want: "never logged"},
		{name: "two spellings that disagree", env: map[string]string{"bhe_log_level": "WARN", "BHE_LOG_LEVEL": "INFO"}, running: image, want: "never logged"},
		{name: "a configuration file that cannot be read", file: "not JSON", running: image, want: "never logged"},
	} {
		t.Run(c.name, func(t *testing.T) {
			shortenLogMarkerPoll(t)
			dir, composeFile := setupProject(t)
			api := okAPI(t)
			svc := map[string]any{"image": image, "environment": c.env}
			if c.file != "" {
				path := filepath.Join(dir, "bloodhound.config.json")
				writeFile(t, path, c.file)
				svc["volumes"] = configFileMount(path)
			}
			d := &simDeployment{t: t, row: "bloodtrail", rowPresent: true, config: serviceConfigJSON(svc), image: c.running, quiet: true}
			var out bytes.Buffer
			err := Verify(context.Background(), simDeps(d, api, &out), simOptions(composeFile, api.URL))
			if c.want != "" {
				if err == nil || !strings.Contains(err.Error(), c.want) {
					t.Fatalf("expected the verification to fail with %q, got %v", c.want, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("verify: %v", err)
			}
			for _, want := range []string{"log level", image} {
				if !strings.Contains(out.String(), want) {
					t.Errorf("verify does not say %q:\n%s", want, out.String())
				}
			}
		})
	}
}
