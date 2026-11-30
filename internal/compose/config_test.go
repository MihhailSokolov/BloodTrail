// SPDX-License-Identifier: Apache-2.0

package compose

import (
	"encoding/json"
	"testing"
	"time"
)

const sampleConfig = `{
  "name": "bloodhound",
  "services": {
    "app-db": {"image": "docker.io/library/postgres:18", "environment": {"POSTGRES_USER": "bloodhound", "POSTGRES_DB": "bloodhound"}},
    "bloodhound": {"image": "docker.io/specterops/bloodhound:v9.6.0", "environment": {"bhe_graph_driver": "neo4j"}}
  },
  "networks": {"default": {"name": "bloodhound_default"}}
}`

func TestParseConfig(t *testing.T) {
	cfg, err := ParseConfig([]byte(sampleConfig))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Name != "bloodhound" {
		t.Errorf("Name = %q", cfg.Name)
	}
	if cfg.Services["bloodhound"].Image != "docker.io/specterops/bloodhound:v9.6.0" {
		t.Errorf("image = %q", cfg.Services["bloodhound"].Image)
	}
	if cfg.Services["app-db"].Environment["POSTGRES_USER"] != "bloodhound" {
		t.Errorf("POSTGRES_USER missing: %+v", cfg.Services["app-db"].Environment)
	}
	if cfg.DefaultNetworkName() != "bloodhound_default" {
		t.Errorf("network = %q", cfg.DefaultNetworkName())
	}
}

func TestDefaultNetworkNameFallsBackToProject(t *testing.T) {
	cfg := Config{Name: "proj"}
	if got := cfg.DefaultNetworkName(); got != "proj_default" {
		t.Fatalf("got %q", got)
	}
}

func TestParseConfigRejectsGarbage(t *testing.T) {
	if _, err := ParseConfig([]byte("not json")); err == nil {
		t.Fatal("expected error")
	}
}

// TestParseConfigReadsServiceNetworks pins how a service's networks decode:
// `docker compose config` prints them as a map keyed by the project's network
// keys (values null or settings), and the list form is read too; a service
// with network_mode has it read as it is.
func TestParseConfigReadsServiceNetworks(t *testing.T) {
	cfg, err := ParseConfig([]byte(`{
  "name": "bh",
  "services": {
    "bloodhound": {"image": "x", "networks": {"zeta": null, "backend": {"aliases": ["bh"]}}},
    "app-db": {"image": "y", "networks": ["default"]},
    "graph-db": {"image": "z", "network_mode": "host"}
  },
  "networks": {"backend": {"name": "bh_backend"}, "zeta": {"name": "corp", "external": true}}
}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := cfg.Services["bloodhound"].Networks; len(got) != 2 || got[0] != "backend" || got[1] != "zeta" {
		t.Errorf("bloodhound networks = %q, want [backend zeta]", got)
	}
	if got := cfg.Services["app-db"].Networks; len(got) != 1 || got[0] != "default" {
		t.Errorf("app-db networks = %q", got)
	}
	if got := cfg.Services["graph-db"].NetworkMode; got != "host" {
		t.Errorf("graph-db network_mode = %q", got)
	}
	if got := cfg.NetworkName("zeta"); got != "corp" {
		t.Errorf("NetworkName(zeta) = %q, want the name the config gives it", got)
	}
	if got := cfg.NetworkName("other"); got != "bh_other" {
		t.Errorf("NetworkName(other) = %q, want compose's <project>_<key>", got)
	}
	if _, err := ParseConfig([]byte(`{"name": "bh", "services": {"bloodhound": {"networks": 7}}}`)); err == nil {
		t.Error("networks that are neither a map nor a list must not decode")
	}
}

// TestServiceStopGracePeriod pins how a service's stop_grace_period reads
// from `docker compose config --format json`: a duration string as compose
// prints it ("2m", "1m30s"), or a number of nanoseconds; absent is unset, and
// anything else is set but unreadable.
func TestServiceStopGracePeriod(t *testing.T) {
	for _, c := range []struct {
		raw     string
		want    time.Duration
		set, ok bool
	}{
		{``, 0, false, true},
		{`null`, 0, false, true},
		{`"2m"`, 2 * time.Minute, true, true},
		{`"1m30s"`, 90 * time.Second, true, true},
		{`"10s"`, 10 * time.Second, true, true},
		{`120000000000`, 2 * time.Minute, true, true},
		{`"soon"`, 0, true, false},
		{`true`, 0, true, false},
	} {
		svc := Service{StopGracePeriod: json.RawMessage(c.raw)}
		got, set, ok := svc.GracePeriod()
		if got != c.want || set != c.set || ok != c.ok {
			t.Errorf("GracePeriod of %s = %v, set %v, ok %v; want %v, %v, %v", c.raw, got, set, ok, c.want, c.set, c.ok)
		}
	}
	cfg, err := ParseConfig([]byte(`{"name": "bh", "services": {"bloodhound": {"stop_grace_period": "5m"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, set, ok := cfg.Services["bloodhound"].GracePeriod(); got != 5*time.Minute || !set || !ok {
		t.Errorf("parsed stop_grace_period = %v, %v, %v", got, set, ok)
	}
}
