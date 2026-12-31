// SPDX-License-Identifier: Apache-2.0

package compose

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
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
	if !cfg.Networks["zeta"].IsExternal() || cfg.Networks["backend"].IsExternal() {
		t.Errorf("networks = %+v, want zeta alone external", cfg.Networks)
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

// TestServicePublishedAt pins where a service's port is found on the host.
func TestServicePublishedAt(t *testing.T) {
	for _, c := range []struct {
		name, ports, want string
	}{
		{"as upstream's compose file has it", `[{"mode":"ingress","host_ip":"127.0.0.1","target":8080,"published":"8888","protocol":"tcp"}]`, "127.0.0.1:8888"},
		{"on every address", `[{"mode":"ingress","target":8080,"published":"80","protocol":"tcp"}]`, "127.0.0.1:80"},
		{"on every IPv4 address", `[{"host_ip":"0.0.0.0","target":8080,"published":"80"}]`, "127.0.0.1:80"},
		{"on every IPv6 address", `[{"host_ip":"::","target":8080,"published":"80"}]`, "[::1]:80"},
		{"on one address", `[{"host_ip":"192.0.2.7","target":8080,"published":"80"}]`, "192.0.2.7:80"},
		{"a number, from earlier compose releases", `[{"target":8080,"published":8888,"protocol":"tcp"}]`, "127.0.0.1:8888"},
		{"beside other ports", `[{"target":2112,"published":"1"},{"target":8080,"published":"2","protocol":"udp"},{"target":8080,"published":"3"}]`, "127.0.0.1:3"},
		{"a range", `[{"target":8080,"published":"8000-8010"}]`, ""},
		{"no host port", `[{"target":8080,"protocol":"tcp"}]`, ""},
		{"none", `null`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := ParseConfig([]byte(`{"name":"bh","services":{"bloodhound":{"ports":` + c.ports + `}}}`))
			if err != nil {
				t.Fatal(err)
			}
			if got, ok := cfg.Services["bloodhound"].PublishedAt(8080); got != c.want || ok != (c.want != "") {
				t.Errorf("PublishedAt = %q, %v; want %q", got, ok, c.want)
			}
		})
	}
}

// TestServiceBindSource pins which mounts name a file on the host.
func TestServiceBindSource(t *testing.T) {
	cfg, err := ParseConfig([]byte(`{"name":"bh","services":{"bloodhound":{"volumes":[
  {"type":"volume","source":"data","target":"/data"},
  {"type":"bind","source":"/srv/bh/config.json","target":"/bloodhound.config.json","read_only":true,"bind":{}}]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	svc := cfg.Services["bloodhound"]
	if got, ok := svc.BindSource("/bloodhound.config.json"); !ok || got != "/srv/bh/config.json" {
		t.Errorf("BindSource of the file = %q, %v", got, ok)
	}
	for _, target := range []string{"/data", "/elsewhere"} {
		if got, ok := svc.BindSource(target); ok {
			t.Errorf("BindSource(%s) = %q; it is no bind mount", target, got)
		}
	}
}

// TestConfigFileAt pins where a file of a service's container comes from: a
// mount, or one of the project's configs or secrets, in the shapes `docker
// compose config` prints them. Contents the project's files do not show cannot
// be read, which is not the same as there being no such file.
func TestConfigFileAt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bh.json")
	if err := os.WriteFile(path, []byte("from the host"), 0o644); err != nil {
		t.Fatal(err)
	}
	objects := `"configs":{"bh":{"name":"p_bh","file":"` + path + `"},"inline":{"name":"p_inline","content":"given inline"},"empty":{"name":"p_empty","content":""},
		"variable":{"name":"p_variable","environment":"BH_JSON"},"outside":{"name":"outside","external":true}},
		"secrets":{"bh":{"name":"p_bh","file":"` + path + `"}}`
	for _, c := range []struct {
		name, service string
		mounted       bool
		want          string // the contents; "" with unreadable set
		unreadable    bool
	}{
		{"nothing", `{}`, false, "", false},
		{"a bind mount", `{"volumes":[{"type":"bind","source":"` + path + `","target":"/f.json"}]}`, true, "from the host", false},
		{"a bind mount elsewhere", `{"volumes":[{"type":"bind","source":"` + path + `","target":"/g.json"}]}`, false, "", false},
		{"a volume", `{"volumes":[{"type":"volume","source":"v","target":"/f.json"}]}`, true, "", true},
		{"a config", `{"configs":[{"source":"bh","target":"/f.json"}]}`, true, "from the host", false},
		{"a config elsewhere", `{"configs":[{"source":"bh","target":"/bh"}]}`, false, "", false},
		{"an inline config", `{"configs":[{"source":"inline","target":"/f.json"}]}`, true, "given inline", false},
		{"an empty inline config", `{"configs":[{"source":"empty","target":"/f.json"}]}`, true, "", false},
		{"a config from a variable", `{"configs":[{"source":"variable","target":"/f.json"}]}`, true, "", true},
		{"an external config", `{"configs":[{"source":"outside","target":"/f.json"}]}`, true, "", true},
		{"a secret", `{"secrets":[{"source":"bh","target":"/f.json"}]}`, true, "from the host", false},
		{"a config over a mount", `{"volumes":[{"type":"volume","source":"v","target":"/f.json"}],"configs":[{"source":"inline","target":"/f.json"}]}`, true, "given inline", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg, err := ParseConfig([]byte(`{"name":"p","services":{"s":` + c.service + `},` + objects + `}`))
			if err != nil {
				t.Fatal(err)
			}
			file, mounted := cfg.FileAt(cfg.Services["s"], "/f.json")
			if mounted != c.mounted {
				t.Fatalf("mounted = %v, want %v", mounted, c.mounted)
			}
			if !mounted {
				return
			}
			got, err := file.Read()
			if (err != nil) != c.unreadable || string(got) != c.want {
				t.Errorf("read %q, %v; want %q (unreadable: %v)", got, err, c.want, c.unreadable)
			}
			if file.From == "" {
				t.Error("nothing says where the file comes from")
			}
		})
	}
}

// TestServiceSettingsReadInPassing pins the keys the installer looks at only in
// passing, set and not set, and that a value of a shape it does not know leaves
// the rest of the configuration readable.
func TestServiceSettingsReadInPassing(t *testing.T) {
	cfg, err := ParseConfig([]byte(`{"name":"p","services":{
		"plain":{"command":null,"entrypoint":null,"image":"i"},
		"set":{"command":["a"],"entrypoint":["b"],"build":{"context":"."},"labels":{"name":"x"},"platform":"linux/amd64","container_name":"c","hostname":"h",
			"links":["db:linked"],"extra_hosts":["ext=10.0.0.1","older:10.0.0.2"],"networks":{"default":null,"back":{"aliases":["two","one"]},"front":{"aliases":["one"]}}},
		"command":{"command":["a"],"extra_hosts":{"ext":"10.0.0.1"}},
		"odd":{"image":"i","command":7,"labels":["name=x"],"extra_hosts":7,"networks":["default"]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	plain, set, command, odd := cfg.Services["plain"], cfg.Services["set"], cfg.Services["command"], cfg.Services["odd"]
	if plain.Overrides() != "" || plain.Builds() || plain.Label("name") != "" || plain.ExtraHost("ext") || plain.NetworkAliases != nil {
		t.Errorf("a service that sets nothing: %+v", plain)
	}
	if set.Overrides() != "entrypoint" || !set.Builds() || set.Label("name") != "x" || set.Label("other") != "" ||
		!set.ExtraHost("EXT") || !set.ExtraHost("older") || set.ExtraHost("other") ||
		set.Platform != "linux/amd64" || set.ContainerName != "c" || set.Hostname != "h" ||
		!slices.Equal(set.Links, []string{"db:linked"}) || !slices.Equal(set.NetworkAliases, []string{"one", "two"}) {
		t.Errorf("a service that sets everything: %+v", set)
	}
	if command.Overrides() != "command" || !command.ExtraHost("ext") {
		t.Errorf("a service with a command: %+v", command)
	}
	if odd.Image != "i" || odd.Overrides() != "command" || odd.Label("name") != "" || odd.ExtraHost("ext") || odd.NetworkAliases != nil {
		t.Errorf("a service with values of other shapes: %+v", odd)
	}
}
