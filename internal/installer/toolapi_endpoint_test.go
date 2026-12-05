// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/MihhailSokolov/BloodTrail/internal/compose"
	"github.com/MihhailSokolov/BloodTrail/internal/manifest"
	"github.com/MihhailSokolov/BloodTrail/internal/toolapi"
)

// unreachableToolAPI is a Transport that fails like the curl container does
// when it is attached to a network the bloodhound service is not on.
type unreachableToolAPI struct{ network string }

func (u unreachableToolAPI) Do(context.Context, string, string) (int, []byte, error) {
	return 0, nil, errors.New("curl container: exit status 6: curl: (6) Could not resolve host: bloodhound (network " + u.network + ")")
}

// scriptedToolAPI answers every request with status and body, and records
// the URLs it was asked for.
type scriptedToolAPI struct {
	status int
	body   string
	urls   *[]string
}

func (s scriptedToolAPI) Do(_ context.Context, method, url string) (int, []byte, error) {
	*s.urls = append(*s.urls, method+" "+url)
	return s.status, []byte(s.body), nil
}

// TestInstallReachesTheToolAPIOnTheBloodhoundServicesNetwork covers a
// deployment whose bloodhound service is attached only to a named network.
// The migration reaches BloodHound's tool API through a throwaway curl
// container, which the installer used to attach to the project's default
// network whatever networks the service was on -- one compose does not even
// create when no service uses it -- so such a deployment could not be
// migrated at all, and found out only after the backup and the manifest.
func TestInstallReachesTheToolAPIOnTheBloodhoundServicesNetwork(t *testing.T) {
	dir, composeFile := setupProject(t)
	image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
	base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
	fake := migrationFake(dir, composeFile, image, "10", "20", "10|20", "", "")
	cfg := map[string]any{
		"name": "bh",
		"services": map[string]any{
			"app-db":     map[string]any{"image": "postgres:18", "environment": map[string]string{"POSTGRES_USER": "bloodhound", "POSTGRES_DB": "bloodhound"}, "networks": map[string]any{"backend": nil}},
			"graph-db":   map[string]any{"image": "neo4j:4.4.42", "environment": map[string]string{"NEO4J_AUTH": "neo4j/" + testNeo4jPassword}, "networks": map[string]any{"backend": nil}},
			"bloodhound": map[string]any{"image": upstreamImage, "environment": map[string]string{"bhe_graph_driver": "neo4j"}, "networks": map[string]any{"backend": nil}},
		},
		// No service is on "default", so compose creates no bh_default network.
		"networks": map[string]any{"backend": map[string]string{"name": "bh_backend"}},
	}
	data, _ := json.Marshal(cfg)
	fake.Outputs[base+"config --format json"] = data

	var gotNetwork string
	deps := Deps{
		Runner: fake, Out: &bytes.Buffer{},
		NewToolAPITransport: func(network string) toolapi.Transport {
			gotNetwork = network
			return unreachableToolAPI{network: network}
		},
	}
	opts := Options{ComposeFile: composeFile, Image: image, Yes: true, MigrationTimeout: time.Second, VerifyTimeout: time.Second,
		Now: func() time.Time { return time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC) }}
	err := Install(context.Background(), deps, opts)
	if gotNetwork != "bh_backend" {
		t.Errorf("the tool API was reached through network %q, which the bloodhound service is not on (it is on bh_backend); install error: %v", gotNetwork, err)
	}
	// Whatever the reason the tool API cannot be reached, it is known before
	// anything is changed.
	if err == nil || !strings.Contains(err.Error(), "nothing has been changed") {
		t.Fatalf("expected a refusal before changing anything, got %v", err)
	}
	if fake.Called(base+"exec -T app-db pg_dump") || manifest.Exists(dir) {
		t.Errorf("an unreachable tool API was found only after the backup and the manifest (pg_dump ran: %v, manifest saved: %v): %v",
			fake.Called(base+"exec -T app-db pg_dump"), manifest.Exists(dir), err)
	}
}

// TestToolAPIEndpoint pins where the curl container is attached and what URL
// it asks: the default network when the bloodhound service is on it, else one
// of the networks it is on, by the name Docker knows it by; and the port of
// the service's bhe_metrics_port setting. A service on no network a
// container can join, or a tool API that listens on loopback only, is
// refused with a reason.
func TestToolAPIEndpoint(t *testing.T) {
	for _, c := range []struct {
		name        string
		svc         compose.Service
		networks    map[string]compose.Network
		wantNetwork string
		wantURL     string
		wantErr     string
	}{
		{name: "no networks listed: the default one", networks: map[string]compose.Network{"default": {Name: "bh_default"}},
			wantNetwork: "bh_default", wantURL: "http://bloodhound:2112"},
		{name: "the default network unnamed in the config", wantNetwork: "bh_default", wantURL: "http://bloodhound:2112"},
		{name: "default among others", svc: compose.Service{Networks: compose.ServiceNetworks{"backend", "default"}},
			networks:    map[string]compose.Network{"default": {Name: "bh_default"}, "backend": {Name: "bh_backend"}},
			wantNetwork: "bh_default", wantURL: "http://bloodhound:2112"},
		{name: "a named network only", svc: compose.Service{Networks: compose.ServiceNetworks{"backend"}},
			networks:    map[string]compose.Network{"backend": {Name: "bh_backend"}},
			wantNetwork: "bh_backend", wantURL: "http://bloodhound:2112"},
		{name: "an external network keeps its own name", svc: compose.Service{Networks: compose.ServiceNetworks{"shared"}},
			networks:    map[string]compose.Network{"shared": {Name: "corp-net"}},
			wantNetwork: "corp-net", wantURL: "http://bloodhound:2112"},
		{name: "two named networks: the first by name", svc: compose.Service{Networks: compose.ServiceNetworks{"zeta", "alpha"}},
			networks:    map[string]compose.Network{"zeta": {Name: "bh_zeta"}, "alpha": {Name: "bh_alpha"}},
			wantNetwork: "bh_alpha", wantURL: "http://bloodhound:2112"},
		{name: "network_mode host", svc: compose.Service{NetworkMode: "host"}, wantErr: `network_mode "host"`},
		{name: "network_mode none", svc: compose.Service{NetworkMode: "none"}, wantErr: `network_mode "none"`},
		{name: "network_mode service", svc: compose.Service{NetworkMode: "service:vpn"}, wantErr: `network_mode "service:vpn"`},
		{name: "a metrics port", svc: compose.Service{Environment: map[string]string{"bhe_metrics_port": ":9100"}},
			wantNetwork: "bh_default", wantURL: "http://bloodhound:9100"},
		{name: "a metrics port on every interface, upper case", svc: compose.Service{Environment: map[string]string{"BHE_METRICS_PORT": "0.0.0.0:9100"}},
			wantNetwork: "bh_default", wantURL: "http://bloodhound:9100"},
		{name: "a metrics port on loopback", svc: compose.Service{Environment: map[string]string{"bhe_metrics_port": "127.0.0.1:2112"}},
			wantErr: "loopback"},
		{name: "a metrics port on localhost", svc: compose.Service{Environment: map[string]string{"bhe_metrics_port": "localhost:2112"}},
			wantErr: "loopback"},
		{name: "a metrics port that is not host:port", svc: compose.Service{Environment: map[string]string{"bhe_metrics_port": "2112"}},
			wantErr: "host:port"},
		{name: "two spellings that disagree", svc: compose.Service{Environment: map[string]string{"bhe_metrics_port": ":2112", "BHE_METRICS_PORT": ":9100"}},
			wantErr: "more than once"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := compose.Config{Name: "bh", Services: map[string]compose.Service{bloodhoundService: c.svc}, Networks: c.networks}
			network, url, err := toolAPIEndpoint(cfg)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("toolAPIEndpoint = %q, %q, %v; want an error naming %q", network, url, err, c.wantErr)
				}
				return
			}
			if err != nil || network != c.wantNetwork || url != c.wantURL {
				t.Fatalf("toolAPIEndpoint = %q, %q, %v; want %q, %q", network, url, err, c.wantNetwork, c.wantURL)
			}
		})
	}
}

// TestInstallChecksTheToolAPIBeforeChangingAnything pins the preflight: the
// migration's tool API is asked for the migrator's state before the backup,
// at the URL the service's settings give, and an answer other than idle --
// a migration someone else started, say -- stops the install there too.
func TestInstallChecksTheToolAPIBeforeChangingAnything(t *testing.T) {
	for _, c := range []struct {
		name, body string
		status     int
		want       string
	}{
		{"a migration under way", `{"state":"migrating"}`, http.StatusOK, `"migrating"`},
		{"an error from the tool API", `not found`, http.StatusNotFound, "HTTP 404"},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, composeFile := setupProject(t)
			image := "ghcr.io/x/bt:v9.6.0-bt0.1.0"
			base := "docker compose --project-directory " + dir + " -f " + composeFile + " "
			fake := migrationFake(dir, composeFile, image, "10", "20", "10|20", "", "")
			cfg := composeConfigJSON(upstreamImage, "neo4j")
			cfg = bytes.Replace(cfg, []byte(`"bhe_graph_driver":"neo4j"`), []byte(`"bhe_graph_driver":"neo4j","bhe_metrics_port":":9100"`), 1)
			fake.Outputs[base+"config --format json"] = cfg
			var urls []string
			deps := Deps{Runner: fake, Out: &bytes.Buffer{},
				NewToolAPITransport: func(string) toolapi.Transport { return scriptedToolAPI{status: c.status, body: c.body, urls: &urls} }}
			opts := Options{ComposeFile: composeFile, Image: image, Yes: true, MigrationTimeout: time.Second,
				Now: func() time.Time { return time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC) }}
			err := Install(context.Background(), deps, opts)
			if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "nothing has been changed") {
				t.Fatalf("expected a refusal naming %s, got %v", c.want, err)
			}
			if len(urls) != 1 || urls[0] != "GET http://bloodhound:9100/pg-migration/status" {
				t.Fatalf("the tool API was asked %q; want one status request on the bhe_metrics_port port", urls)
			}
			if fake.Called(base+"exec -T app-db pg_dump") || manifest.Exists(dir) {
				t.Fatalf("the install changed the deployment before it knew the tool API could run the migration:\n%s", strings.Join(fake.Calls, "\n"))
			}
		})
	}
}
