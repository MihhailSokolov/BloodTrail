// SPDX-License-Identifier: Apache-2.0

// Package compose reads a resolved docker compose project and produces the
// override file and .env edits BloodTrail needs. It never rewrites the
// operator's own compose file.
package compose

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Config is the subset of `docker compose config --format json` we use.
type Config struct {
	Name     string             `json:"name"`
	Services map[string]Service `json:"services"`
	Networks map[string]Network `json:"networks"`
	// Configs and Secrets are the project's own, which a service mounts by
	// their keys here (Config.FileAt).
	Configs map[string]FileObject `json:"configs"`
	Secrets map[string]FileObject `json:"secrets"`
}

type Service struct {
	Image       string            `json:"image"`
	Environment map[string]string `json:"environment"`
	// Networks are the project networks the service is attached to, by
	// their keys in the project (Config.Networks), sorted; empty when the
	// configuration lists none.
	Networks ServiceNetworks `json:"networks"`
	// NetworkMode is the service's network_mode (host, none, bridge,
	// service:<name>, container:<id>), or "" when it has none and is on its
	// networks.
	NetworkMode string `json:"network_mode"`
	// StopGracePeriod is the service's stop_grace_period as the resolved
	// configuration prints it, undecoded (GracePeriod reads it).
	StopGracePeriod json.RawMessage `json:"stop_grace_period"`
	Ports           []Port          `json:"ports"`
	Volumes         []Volume        `json:"volumes"`
	Configs         []FileMount     `json:"configs"`
	Secrets         []FileMount     `json:"secrets"`
	// ContainerName and Hostname are the service's container_name and
	// hostname, "" when it sets none; Links are its links, <service>:<alias>
	// or a service alone.
	ContainerName string   `json:"container_name"`
	Hostname      string   `json:"hostname"`
	Links         []string `json:"links"`
	// Platform is the service's platform (linux/amd64), "" when it sets none.
	Platform string `json:"platform"`

	// These are kept undecoded, since they are looked at in passing and come in
	// more than one shape: a value of another one must not make the whole
	// configuration unreadable (Overrides, Builds, Label, ExtraHost).
	Command    json.RawMessage `json:"command"`
	Entrypoint json.RawMessage `json:"entrypoint"`
	Build      json.RawMessage `json:"build"`
	Labels     json.RawMessage `json:"labels"`
	ExtraHosts json.RawMessage `json:"extra_hosts"`

	// NetworkAliases are the further names the service has on its networks,
	// all networks together, sorted.
	NetworkAliases []string `json:"-"`
}

func (s *Service) UnmarshalJSON(data []byte) error {
	type plain Service
	if err := json.Unmarshal(data, (*plain)(s)); err != nil {
		return err
	}
	// The aliases sit inside the networks map, which ServiceNetworks reads the
	// keys of; in the list form there are none.
	var attached struct {
		Networks map[string]struct {
			Aliases []string `json:"aliases"`
		} `json:"networks"`
	}
	s.NetworkAliases = nil
	if json.Unmarshal(data, &attached) == nil {
		for _, network := range attached.Networks {
			s.NetworkAliases = append(s.NetworkAliases, network.Aliases...)
		}
	}
	slices.Sort(s.NetworkAliases)
	s.NetworkAliases = slices.Compact(s.NetworkAliases)
	return nil
}

// isSet reports whether raw holds anything: compose prints null for a key that
// is not set, and an empty list for a command that is there but empty.
func isSet(raw json.RawMessage) bool {
	switch strings.TrimSpace(string(raw)) {
	case "", "null", "[]", `""`:
		return false
	}
	return true
}

// Overrides names the key with which the service replaces what its image runs,
// "entrypoint" or "command", or "" when it leaves that to the image.
func (s Service) Overrides() string {
	switch {
	case isSet(s.Entrypoint):
		return "entrypoint"
	case isSet(s.Command):
		return "command"
	}
	return ""
}

// Builds reports whether compose builds the service's image itself, so that an
// image that is not there yet is not missing.
func (s Service) Builds() bool { return isSet(s.Build) }

// Label is the value of the service's label name, "" when it has none.
func (s Service) Label(name string) string {
	var labels map[string]string
	if json.Unmarshal(s.Labels, &labels) != nil {
		return ""
	}
	return labels[name]
}

// ExtraHost reports whether the service's extra_hosts give host an address of
// their own. Compose prints them as a list of host=address entries (host:address
// in earlier releases), or as a map.
func (s Service) ExtraHost(host string) bool {
	var listed []string
	if json.Unmarshal(s.ExtraHosts, &listed) != nil {
		var mapped map[string]json.RawMessage
		_ = json.Unmarshal(s.ExtraHosts, &mapped)
		for name := range mapped {
			listed = append(listed, name)
		}
	}
	return slices.ContainsFunc(listed, func(entry string) bool {
		if at := strings.IndexAny(entry, "=:"); at >= 0 {
			entry = entry[:at]
		}
		return strings.EqualFold(strings.TrimSpace(entry), host)
	})
}

// FileObject is one of the project's configs or secrets: a file of the host,
// or, for a config, the contents themselves. It has neither when compose takes
// the value from an environment variable, or Docker holds it (external).
type FileObject struct {
	File    string  `json:"file"`
	Content *string `json:"content"`
}

// FileMount is where a service gets one of the project's configs or secrets
// (Source, its key there). Compose prints Target as the path in the container.
type FileMount struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

// MountedFile is a file a service finds in its container in place of the one
// its image has there.
type MountedFile struct {
	// From says where it comes from, for a message: a path on the host, or
	// the config, secret or volume it is taken from.
	From    string
	path    string
	content *string
}

// Read returns the file's contents. It fails when they are somewhere the
// configuration does not show.
func (f MountedFile) Read() ([]byte, error) {
	switch {
	case f.content != nil:
		return []byte(*f.content), nil
	case f.path != "":
		return os.ReadFile(f.path)
	}
	return nil, errors.New("its contents are not in the project's files")
}

// FileAt is the file svc, a service of the project, has at target, a path in
// its container: from a mount there, or from one of the project's configs or
// secrets; ok is false when it has none, and the image's own is used.
func (c Config) FileAt(svc Service, target string) (file MountedFile, ok bool) {
	for _, v := range svc.Volumes {
		if path.Clean(v.Target) == target {
			file, ok = MountedFile{From: "the " + v.Type + " " + v.Source}, true
		}
	}
	if source, bound := svc.BindSource(target); bound {
		file, ok = MountedFile{From: source, path: source}, true
	}
	for _, kind := range []struct {
		name    string
		mounts  []FileMount
		objects map[string]FileObject
	}{{"config", svc.Configs, c.Configs}, {"secret", svc.Secrets, c.Secrets}} {
		for _, m := range kind.mounts {
			if path.Clean(m.Target) != target {
				continue
			}
			object := kind.objects[m.Source]
			file, ok = MountedFile{From: "the " + kind.name + " " + m.Source, path: object.File, content: object.Content}, true
			if object.File != "" {
				file.From = object.File
			}
		}
	}
	return file, ok
}

// Port is one of a service's published ports. Published, the port on the host,
// is kept undecoded: compose prints a string, which can be a range, and earlier
// releases printed a number (Service.PublishedAt reads it).
type Port struct {
	HostIP    string          `json:"host_ip"`
	Target    int             `json:"target"`
	Published json.RawMessage `json:"published"`
	Protocol  string          `json:"protocol"`
}

// Volume is one of a service's mounts. For a bind mount, Source is the path on
// the host, which compose prints absolute.
type Volume struct {
	Type   string `json:"type"`
	Source string `json:"source"`
	Target string `json:"target"`
}

// PublishedAt is the host address the service's TCP port target is published
// on, as host:port. One published on every address of the host is given on
// loopback. ok is false when the port is not published, or on a host port the
// configuration does not settle (none given, or a range).
func (s Service) PublishedAt(target int) (address string, ok bool) {
	for _, p := range s.Ports {
		if p.Target != target || (p.Protocol != "" && p.Protocol != "tcp") {
			continue
		}
		published := strings.Trim(string(p.Published), `"`)
		if n, err := strconv.Atoi(published); err != nil || n < 1 || n > 65535 {
			continue
		}
		host := p.HostIP
		switch host {
		case "", "0.0.0.0":
			host = "127.0.0.1"
		case "::":
			host = "::1"
		}
		return net.JoinHostPort(host, published), true
	}
	return "", false
}

// BindSource is the host path of the service's bind mount at target, the path
// inside the container; ok is false when there is none.
func (s Service) BindSource(target string) (source string, ok bool) {
	for _, v := range s.Volumes {
		if v.Type == "bind" && path.Clean(v.Target) == target {
			source, ok = v.Source, true
		}
	}
	return source, ok
}

// GracePeriod reads the service's stop_grace_period: how long Docker waits
// after asking the container to stop before it kills it. set is false when
// the configuration gives none (Docker's default, 10 s, applies); ok is false
// when it gives one that cannot be read. Compose prints a duration string
// ("2m", "1m30s"); a number is read as nanoseconds, the unit of the duration
// type behind it.
func (s Service) GracePeriod() (period time.Duration, set, ok bool) {
	raw := s.StopGracePeriod
	if len(raw) == 0 || string(raw) == "null" {
		return 0, false, true
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		d, err := time.ParseDuration(text)
		return d, true, err == nil
	}
	var nanos int64
	if err := json.Unmarshal(raw, &nanos); err == nil {
		return time.Duration(nanos), true, true
	}
	return 0, true, false
}

// ServiceNetworks are the keys of the networks a service is attached to.
// `docker compose config` prints them as a map from key to the attachment's
// settings (or null); the short list form is accepted too.
type ServiceNetworks []string

func (n *ServiceNetworks) UnmarshalJSON(data []byte) error {
	var attached map[string]json.RawMessage
	if err := json.Unmarshal(data, &attached); err == nil {
		keys := make([]string, 0, len(attached))
		for key := range attached {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		*n = keys
		return nil
	}
	var listed []string
	if err := json.Unmarshal(data, &listed); err != nil {
		return fmt.Errorf("a service's networks are neither a map nor a list: %s", data)
	}
	slices.Sort(listed)
	*n = listed
	return nil
}

type Network struct {
	Name string `json:"name"`
	// External is the network's external setting: true for one the project
	// uses but did not make (IsExternal).
	External json.RawMessage `json:"external"`
}

// IsExternal reports whether the network is one the project did not make, on
// which other containers than the project's may be.
func (n Network) IsExternal() bool { return isSet(n.External) && string(n.External) != "false" }

// ParseConfig decodes the JSON printed by `docker compose config --format json`.
func ParseConfig(data []byte) (Config, error) {
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parsing compose config: %w", err)
	}
	if cfg.Name == "" {
		return Config{}, fmt.Errorf("compose config has no project name")
	}
	return cfg, nil
}

// DefaultNetworkKey is the key of the network compose attaches a service to
// when its configuration lists none.
const DefaultNetworkKey = "default"

// NetworkName is the name Docker knows the project's network key by: the
// name the configuration gives it (compose's resolved configuration names
// every network, an external one by its own name), else compose's own
// <project>_<key>.
func (c Config) NetworkName(key string) string {
	if n, ok := c.Networks[key]; ok && n.Name != "" {
		return n.Name
	}
	return c.Name + "_" + key
}

// DefaultNetworkName is the Docker name of the project's default network.
func (c Config) DefaultNetworkName() string {
	return c.NetworkName(DefaultNetworkKey)
}
