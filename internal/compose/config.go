// SPDX-License-Identifier: Apache-2.0

// Package compose reads a resolved docker compose project and produces the
// override file and .env edits BloodTrail needs. It never rewrites the
// operator's own compose file.
package compose

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// Config is the subset of `docker compose config --format json` we use.
type Config struct {
	Name     string             `json:"name"`
	Services map[string]Service `json:"services"`
	Networks map[string]Network `json:"networks"`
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
}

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
