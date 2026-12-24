// SPDX-License-Identifier: Apache-2.0

package dockerx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Compose addresses one compose project by file and project directory.
// ExtraFiles are the further files the project is made of, in the order they
// must be merged after File: an explicit -f drops whatever COMPOSE_FILE says,
// so every file the operator configured has to be named again.
type Compose struct {
	Runner     Runner
	File       string
	ProjectDir string
	ExtraFiles []string
}

// Args builds the docker compose argument list for a subcommand.
func (s Compose) Args(sub ...string) []string {
	args := []string{"compose", "--project-directory", s.ProjectDir, "-f", s.File}
	for _, f := range s.ExtraFiles {
		args = append(args, "-f", f)
	}
	return append(args, sub...)
}

// WithExtraFile returns a copy of s that also merges file, unless it is
// already part of the project.
func (s Compose) WithExtraFile(file string) Compose {
	if file == s.File {
		return s
	}
	for _, f := range s.ExtraFiles {
		if f == file {
			return s
		}
	}
	s.ExtraFiles = append(append([]string(nil), s.ExtraFiles...), file)
	return s
}

func (s Compose) run(ctx context.Context, stdin io.Reader, sub ...string) ([]byte, error) {
	return s.Runner.Run(ctx, stdin, "docker", s.Args(sub...)...)
}

// ConfigJSON returns the fully resolved project as JSON, with the values the
// containers get. What docker compose prints is a compose file again, in
// which it writes every $ as $$ so that reading it back does not interpolate;
// that is undone here, since a password with a $ in it would otherwise be
// used with two. A value taken from here has to have its $ doubled again
// before it is written into a compose file.
func (s Compose) ConfigJSON(ctx context.Context) ([]byte, error) {
	out, err := s.run(ctx, nil, "config", "--format", "json")
	if err != nil {
		return nil, err
	}
	return bytes.ReplaceAll(out, []byte("$$"), []byte("$")), nil
}

// Up starts or updates the project in the background. It deliberately does not
// pass --remove-orphans: the file list may not name every service the operator
// runs in this project, and removing what it does not know about is not the
// installer's business.
func (s Compose) Up(ctx context.Context) error {
	_, err := s.run(ctx, nil, "up", "-d")
	return err
}

// Restart restarts the service's containers in place: the same containers,
// with the configuration they were created with, stopped and started again.
// Up leaves a container whose configuration has not changed running, and
// this is how to give its process a fresh start anyway.
func (s Compose) Restart(ctx context.Context, service string) error {
	_, err := s.run(ctx, nil, "restart", service)
	return err
}

// Exec runs a command inside a running service container without a TTY.
func (s Compose) Exec(ctx context.Context, service string, stdin io.Reader, args ...string) ([]byte, error) {
	return s.ExecEnv(ctx, service, nil, stdin, args...)
}

// ExecEnv is Exec with extra "NAME=value" environment entries set for the
// command inside the container, which keeps secrets off the command line of
// the process that reads them.
//
// The values stay off the host's command lines too: docker is passed only
// `-e NAME`, which it resolves from its own environment, and the value goes
// into that environment (EnvRunner) -- `-e NAME=value` would put it in the
// docker client's argv, readable by any local user through ps, and into
// every error message that echoes the command. A Runner that cannot set the
// environment is refused rather than falling back to argv.
func (s Compose) ExecEnv(ctx context.Context, service string, env []string, stdin io.Reader, args ...string) ([]byte, error) {
	sub := []string{"exec", "-T"}
	for _, e := range env {
		name, _, ok := strings.Cut(e, "=")
		if !ok || name == "" {
			return nil, fmt.Errorf("environment entry for %s is not NAME=value", service)
		}
		sub = append(sub, "-e", name)
	}
	sub = append(sub, service)
	sub = append(sub, args...)
	if len(env) == 0 {
		return s.run(ctx, stdin, sub...)
	}
	envRunner, ok := s.Runner.(EnvRunner)
	if !ok {
		return nil, fmt.Errorf("runner %T cannot pass environment variables without putting them on the command line", s.Runner)
	}
	return envRunner.RunEnv(ctx, env, stdin, "docker", s.Args(sub...)...)
}

// ExecTo is Exec for a command whose output is too large to hold in memory:
// it writes the container command's standard output straight to stdout when
// the Runner can stream (StreamRunner), and otherwise falls back to the
// buffered path so a plain Runner still works.
func (s Compose) ExecTo(ctx context.Context, stdout io.Writer, service string, stdin io.Reader, args ...string) error {
	sub := append([]string{"exec", "-T", service}, args...)
	if streamer, ok := s.Runner.(StreamRunner); ok {
		return streamer.RunTo(ctx, stdout, stdin, "docker", s.Args(sub...)...)
	}
	out, err := s.Runner.Run(ctx, stdin, "docker", s.Args(sub...)...)
	if err != nil {
		return err
	}
	_, err = stdout.Write(out)
	return err
}

// Logs returns the service's logs.
func (s Compose) Logs(ctx context.Context, service string) ([]byte, error) {
	return s.run(ctx, nil, "logs", "--no-color", service)
}

// LogsSince returns what the service's containers logged from since on, a
// timestamp as docker prints it (`docker inspect`'s StartedAt is one). Docker
// keeps a container's log across its restarts, so Logs also holds everything
// earlier runs wrote; this is how to ask about the current one.
func (s Compose) LogsSince(ctx context.Context, service, since string) ([]byte, error) {
	return s.run(ctx, nil, "logs", "--no-color", "--since", since, service)
}

// PS returns `docker compose ps` output for one service as JSON: one object
// per running container, either as a JSON array or as newline-delimited
// objects depending on the compose version.
func (s Compose) PS(ctx context.Context, service string) ([]byte, error) {
	return s.run(ctx, nil, "ps", "--format", "json", service)
}

// ErrNoRunningContainer is what RunningContainer returns for a service that
// has none: not started yet, or stopped, or restarting.
var ErrNoRunningContainer = errors.New("no running container")

// Container identifies one run of a service's container. A plain restart keeps
// the ID and changes StartedAt; a recreate changes both.
type Container struct {
	ID        string // docker's full container id
	StartedAt string // when its current run began, as `docker inspect` prints it: RFC 3339, with nanoseconds
}

// RunningContainer returns the identity of the service's running container (the
// first, when the service has several). It fails with ErrNoRunningContainer
// when there is none.
func (s Compose) RunningContainer(ctx context.Context, service string) (Container, error) {
	out, err := s.PS(ctx, service)
	if err != nil {
		return Container{}, fmt.Errorf("docker compose ps %s: %w", service, err)
	}
	// Compose v2 prints a JSON array in recent versions and one object per
	// line in older ones (and nothing at all for no container there). A
	// decoder reading the stream takes the first value, array or object, and
	// an array's first element after stepping past the bracket.
	dec := json.NewDecoder(bytes.NewReader(out))
	tok, err := dec.Token()
	switch {
	case errors.Is(err, io.EOF):
		return Container{}, fmt.Errorf("%w: the %s service has none", ErrNoRunningContainer, service)
	case err != nil:
		return Container{}, fmt.Errorf("parsing docker compose ps %s output: %w", service, err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		dec = json.NewDecoder(bytes.NewReader(out))
	}
	var listed struct {
		ID string `json:"ID"`
	}
	if err := dec.Decode(&listed); err != nil || listed.ID == "" {
		return Container{}, fmt.Errorf("%w: the %s service has none", ErrNoRunningContainer, service)
	}
	inspected, err := s.Runner.Run(ctx, nil, "docker", "inspect", "-f", "{{.Id}} {{.State.StartedAt}}", listed.ID)
	if err != nil {
		return Container{}, fmt.Errorf("docker inspect %s: %w", listed.ID, err)
	}
	fields := strings.Fields(string(inspected))
	if len(fields) != 2 {
		return Container{}, fmt.Errorf("docker inspect %s: expected an id and a start time, got %q", listed.ID, inspected)
	}
	return Container{ID: fields[0], StartedAt: fields[1]}, nil
}
