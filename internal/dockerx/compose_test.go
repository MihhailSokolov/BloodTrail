// SPDX-License-Identifier: Apache-2.0

package dockerx

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestComposeArgsIncludeFileAndProjectDir(t *testing.T) {
	c := Compose{File: "/srv/bh/docker-compose.yml", ProjectDir: "/srv/bh"}
	got := strings.Join(c.Args("up", "-d"), " ")
	want := "compose --project-directory /srv/bh -f /srv/bh/docker-compose.yml up -d"
	if got != want {
		t.Fatalf("Args = %q, want %q", got, want)
	}
}

func TestComposeExecUsesFakeRunner(t *testing.T) {
	fake := &FakeRunner{Outputs: map[string][]byte{
		"docker compose --project-directory /srv/bh -f /srv/bh/docker-compose.yml exec -T app-db psql -tAc select 1": []byte("1\n"),
	}}
	c := Compose{Runner: fake, File: "/srv/bh/docker-compose.yml", ProjectDir: "/srv/bh"}
	out, err := c.Exec(context.Background(), "app-db", nil, "psql", "-tAc", "select 1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.TrimSpace(string(out)) != "1" {
		t.Fatalf("out = %q", out)
	}
	if len(fake.Calls) != 1 {
		t.Fatalf("expected one recorded call, got %v", fake.Calls)
	}
}

// testNeo4jPassword is built from a plain identifier rather than written as
// a NEO4J_PASSWORD=literal assignment anywhere below, so secret scanners do
// not mistake this fixture for a real credential.
const testNeo4jPassword = "test-only"

// TestComposeExecEnvKeepsValuesOffTheCommandLine pins that ExecEnv names the
// variable before the service but hands its value to docker's environment:
// `-e NAME=value` on docker's own argv is readable by every local user
// through ps and was echoed into error messages.
func TestComposeExecEnvKeepsValuesOffTheCommandLine(t *testing.T) {
	fake := &FakeRunner{Outputs: map[string][]byte{
		"docker compose --project-directory /srv/bh -f /srv/bh/docker-compose.yml exec -T -e NEO4J_PASSWORD graph-db cypher-shell -u neo4j": []byte("ok\n"),
	}}
	c := Compose{Runner: fake, File: "/srv/bh/docker-compose.yml", ProjectDir: "/srv/bh"}
	if _, err := c.ExecEnv(context.Background(), "graph-db", []string{"NEO4J_PASSWORD=" + testNeo4jPassword}, nil, "cypher-shell", "-u", "neo4j"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(fake.Calls[0], testNeo4jPassword) {
		t.Fatalf("the value is on the command line: %q", fake.Calls[0])
	}
	if got := fake.Envs[0]; len(got) != 1 || got[0] != "NEO4J_PASSWORD="+testNeo4jPassword {
		t.Fatalf("environment handed to docker = %q, want the NEO4J_PASSWORD entry", got)
	}
}

// plainRunner is a Runner that cannot set a command's environment.
type plainRunner struct{ calls int }

func (p *plainRunner) Run(context.Context, io.Reader, string, ...string) ([]byte, error) {
	p.calls++
	return nil, nil
}

// TestComposeExecEnvRefusesARunnerWithoutEnvironmentSupport pins the fail
// closed half: a secret is never moved back onto the command line just
// because the Runner cannot carry it in the environment.
func TestComposeExecEnvRefusesARunnerWithoutEnvironmentSupport(t *testing.T) {
	runner := &plainRunner{}
	c := Compose{Runner: runner, File: "/srv/bh/docker-compose.yml", ProjectDir: "/srv/bh"}
	if _, err := c.ExecEnv(context.Background(), "graph-db", []string{"NEO4J_PASSWORD=" + testNeo4jPassword}, nil, "cypher-shell"); err == nil {
		t.Fatal("expected an error for a Runner that cannot set the environment")
	}
	if runner.calls != 0 {
		t.Fatalf("the command ran anyway")
	}
}

// TestExecRunnerSetsTheEnvironmentAndRedactsErrors pins ExecRunner's half:
// RunEnv's entries reach the child's environment, and an error that echoes a
// command line never carries an -e value.
func TestExecRunnerSetsTheEnvironmentAndRedactsErrors(t *testing.T) {
	r := ExecRunner{Stderr: io.Discard}
	out, err := r.RunEnv(context.Background(), []string{"BT_PROBE=" + testNeo4jPassword}, nil, "sh", "-c", `printf %s "$BT_PROBE"`)
	if err != nil {
		t.Fatalf("RunEnv: %v", err)
	}
	if string(out) != testNeo4jPassword {
		t.Fatalf("child saw BT_PROBE=%q, want %q", out, testNeo4jPassword)
	}

	_, err = r.Run(context.Background(), nil, "sh", "-c", "exit 3", "-e", "NEO4J_PASSWORD="+testNeo4jPassword)
	if err == nil {
		t.Fatal("expected the failing command to return an error")
	}
	if strings.Contains(err.Error(), testNeo4jPassword) {
		t.Fatalf("error text carries the secret: %v", err)
	}
	if !strings.Contains(err.Error(), "NEO4J_PASSWORD=<redacted>") {
		t.Fatalf("error text should still name the variable: %v", err)
	}
}

// TestExecRunnerDoesNotWaitForACancelledCommandsChildren pins that a command
// ends soon after its context does, although a process it started still holds
// its output: docker's compose plugin is such a process, and outlives the
// docker that is killed. A command that ends by itself is still waited for,
// to the last byte.
func TestExecRunnerDoesNotWaitForACancelledCommandsChildren(t *testing.T) {
	old := cancelledWaitDelay
	cancelledWaitDelay = 100 * time.Millisecond
	t.Cleanup(func() { cancelledWaitDelay = old })
	r := ExecRunner{Stderr: io.Discard}
	runs := map[string]func(ctx context.Context, script string) (string, error){
		"Run": func(ctx context.Context, script string) (string, error) {
			out, err := r.Run(ctx, nil, "sh", "-c", script)
			return string(out), err
		},
		"RunTo": func(ctx context.Context, script string) (string, error) {
			var out strings.Builder
			err := r.RunTo(ctx, &out, nil, "sh", "-c", script)
			return out.String(), err
		},
	}
	for name, run := range runs {
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer stop()
			from := time.Now()
			_, err := run(ctx, "sleep 20 & wait")
			if took := time.Since(from); err == nil || took > 10*time.Second {
				t.Errorf("a cancelled command returned after %s with error %v; want an error at once", took, err)
			}

			out, err := run(context.Background(), "(sleep 1; echo late) &")
			if err != nil || out != "late\n" {
				t.Errorf("a command whose child writes after it ended gave %q, %v; want its child's output", out, err)
			}
		})
	}
}

func TestFakeRunnerFailsOnUnexpectedCommand(t *testing.T) {
	fake := &FakeRunner{}
	if _, err := fake.Run(context.Background(), nil, "docker", "nope"); err == nil {
		t.Fatal("expected an error for an unscripted command")
	}
}

func TestFakeRunnerSequencesThenFallsBack(t *testing.T) {
	fake := &FakeRunner{
		Sequences: map[string][][]byte{"docker count": {[]byte("0"), []byte("7")}},
		Prefixes:  map[string][]byte{"docker count": []byte("last")},
	}
	var got []string
	for range 3 {
		out, err := fake.Run(context.Background(), nil, "docker", "count", "nodes")
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, string(out))
	}
	if strings.Join(got, ",") != "0,7,last" {
		t.Fatalf("got %v", got)
	}
}

// TestRunningContainerReadsEitherShapeOfPS pins the identity RunningContainer
// returns for both shapes compose prints `ps --format json` in -- a JSON
// array in recent versions, one object per line in older ones -- and that a
// service with no container, however compose says so, is ErrNoRunningContainer
// rather than some other failure.
func TestRunningContainerReadsEitherShapeOfPS(t *testing.T) {
	const project = "docker compose --project-directory /p -f /p/docker-compose.yml "
	const inspect = "docker inspect -f {{.Id}} {{.State.StartedAt}} cafe01"
	for _, c := range []struct {
		name, ps string
		want     Container
		none     bool
	}{
		{"array", `[{"ID":"cafe01","Service":"bloodhound"}]`, Container{ID: "cafe0123456789", StartedAt: "2026-09-02T00:00:00.123456789Z"}, false},
		{"one object per line", `{"ID":"cafe01"}` + "\n" + `{"ID":"beef02"}` + "\n", Container{ID: "cafe0123456789", StartedAt: "2026-09-02T00:00:00.123456789Z"}, false},
		{"empty array", "[]\n", Container{}, true},
		{"nothing printed", "", Container{}, true},
		{"an object without an id", `{"Service":"bloodhound"}`, Container{}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &FakeRunner{Outputs: map[string][]byte{
				project + "ps --format json bloodhound": []byte(c.ps),
				inspect:                                 []byte("cafe0123456789 2026-09-02T00:00:00.123456789Z\n"),
			}}
			compose := Compose{Runner: fake, File: "/p/docker-compose.yml", ProjectDir: "/p"}
			got, err := compose.RunningContainer(context.Background(), "bloodhound")
			if c.none {
				if !errors.Is(err, ErrNoRunningContainer) {
					t.Fatalf("err = %v, want ErrNoRunningContainer", err)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("RunningContainer = %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
}

func TestRunningContainerFailsOnAnInspectAnswerItCannotRead(t *testing.T) {
	fake := &FakeRunner{Outputs: map[string][]byte{
		"docker compose --project-directory /p -f /p/docker-compose.yml ps --format json bloodhound": []byte(`[{"ID":"cafe01"}]`),
		"docker inspect -f {{.Id}} {{.State.StartedAt}} cafe01":                                      []byte("cafe01\n"),
	}}
	compose := Compose{Runner: fake, File: "/p/docker-compose.yml", ProjectDir: "/p"}
	if _, err := compose.RunningContainer(context.Background(), "bloodhound"); err == nil || errors.Is(err, ErrNoRunningContainer) {
		t.Fatalf("err = %v, want a failure that is not ErrNoRunningContainer", err)
	}
}

func TestLogsSinceAsksForTheServiceFromThatTimeOn(t *testing.T) {
	fake := &FakeRunner{Outputs: map[string][]byte{
		"docker compose --project-directory /p -f /p/docker-compose.yml logs --no-color --since 2026-09-02T00:00:00Z bloodhound": []byte("hello\n"),
	}}
	compose := Compose{Runner: fake, File: "/p/docker-compose.yml", ProjectDir: "/p"}
	out, err := compose.LogsSince(context.Background(), "bloodhound", "2026-09-02T00:00:00Z")
	if err != nil || string(out) != "hello\n" {
		t.Fatalf("LogsSince = %q, %v", out, err)
	}
}

func TestComposeRestartNamesTheService(t *testing.T) {
	fake := &FakeRunner{Outputs: map[string][]byte{
		"docker compose --project-directory /srv/bh -f /srv/bh/docker-compose.yml restart bloodhound": nil,
	}}
	c := Compose{Runner: fake, File: "/srv/bh/docker-compose.yml", ProjectDir: "/srv/bh"}
	if err := c.Restart(context.Background(), "bloodhound"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(fake.Calls) != 1 {
		t.Fatalf("expected one call, got %v", fake.Calls)
	}
}

// TestConfigJSONUndoesTheDoubledDollarSigns pins that the configuration comes
// back with the values the project holds: `docker compose config` prints a
// compose file, where a literal $ is written $$.
func TestConfigJSONUndoesTheDoubledDollarSigns(t *testing.T) {
	fake := &FakeRunner{Outputs: map[string][]byte{
		"docker compose --project-directory /srv/bh -f /srv/bh/docker-compose.yml config --format json": []byte(`{"a":"no dollar","b":"one$$two","c":"$$$$$$"}`),
	}}
	c := Compose{Runner: fake, File: "/srv/bh/docker-compose.yml", ProjectDir: "/srv/bh"}
	out, err := c.ConfigJSON(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"a":"no dollar","b":"one$two","c":"$$$"}`; string(out) != want {
		t.Errorf("ConfigJSON = %s, want %s", out, want)
	}
}
