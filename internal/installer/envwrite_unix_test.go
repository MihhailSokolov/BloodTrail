// SPDX-License-Identifier: Apache-2.0

//go:build unix

package installer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// otherOwner reports info as a file owned by another user and group.
type otherOwner struct{ os.FileInfo }

func (o otherOwner) Sys() any {
	st := *o.FileInfo.Sys().(*syscall.Stat_t)
	st.Uid++
	st.Gid++
	return &st
}

// ownedBy reports info as a file of user uid and group gid with the mode given.
type ownedBy struct {
	os.FileInfo
	uid, gid uint32
	mode     os.FileMode
}

func (o ownedBy) Mode() os.FileMode { return o.mode }

func (o ownedBy) Sys() any {
	st := *o.FileInfo.Sys().(*syscall.Stat_t)
	st.Uid, st.Gid = o.uid, o.gid
	return &st
}

// TestStageRefusesToChangeWhoOwnsTheFile covers an .env that belongs to
// someone else, writable to this user through its group or mode bits: only
// root can give a new file another owner, so anyone else replacing it would
// end up owning it -- which the write refuses, before anything is replaced,
// and leaves nothing behind.
func TestStageRefusesToChangeWhoOwnsTheFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can hand the file on, which is the point of running as root")
	}
	path := writeEnvFixture(t, "OLD=1\n", 0o666)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	plan := envReplacement{target: path, info: otherOwner{info}}
	if scratch, err := plan.stage([]byte("NEW=2\n")); err == nil || !strings.Contains(err.Error(), "cannot be given the owner of the .env it replaces") {
		t.Fatalf("stage = %q, %v; want a refusal to change the owner", scratch, err)
	}
	if got, _ := os.ReadFile(path); string(got) != "OLD=1\n" {
		t.Fatalf(".env holds %q", got)
	}
	if names := dirNames(t, filepath.Dir(path)); len(names) != 1 {
		t.Fatalf("the refusal left files behind: %v", names)
	}
}

// TestWriteEnvFileGivesTheReplacementTheOwnerOfTheOriginal runs as root only,
// the one case in which the owner can differ from the user replacing the file.
func TestWriteEnvFileGivesTheReplacementTheOwnerOfTheOriginal(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("only root can give a file to another user")
	}
	path := writeEnvFixture(t, "OLD=1\n", 0o640)
	if err := os.Chown(path, 12345, 23456); err != nil {
		t.Fatal(err)
	}
	if _, err := writeEnvFile(path, "", []byte("NEW=2\n")); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if uid, gid, _ := ownerOf(info); uid != 12345 || gid != 23456 {
		t.Fatalf("the replacement is owned by %d:%d, want 12345:23456", uid, gid)
	}
}

// TestNewFilesAreReadableUnderATightUmask covers an install run under umask
// 077, as root's is on a hardened host. docker compose reads the override and
// .env as whoever runs it, so both files have to be readable by those who can
// read the compose file -- and .env, where the deployment's passwords are
// usually kept, by nobody else. A file that was there keeps its mode.
func TestNewFilesAreReadableUnderATightUmask(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)
	for _, c := range []struct {
		compose, before, env os.FileMode // before is the mode of a .env and an override already there; 0 for none
	}{
		{0o644, 0, 0o644},
		{0o640, 0, 0o640},
		{0o600, 0, 0o600},
		{0o755, 0, 0o644},
		{0o444, 0, 0o644},
		{0o644, 0o600, 0o600},
	} {
		t.Run(c.compose.String()+" "+c.before.String(), func(t *testing.T) {
			dir := t.TempDir()
			composeFile, env, override := filepath.Join(dir, "docker-compose.yml"), filepath.Join(dir, ".env"), filepath.Join(dir, "docker-compose.bloodtrail.yml")
			writeFile(t, composeFile, "services: {}\n")
			if err := os.Chmod(composeFile, c.compose); err != nil {
				t.Fatal(err)
			}
			wantOverride := os.FileMode(0o644)
			if c.before != 0 {
				wantOverride = c.before
				for _, path := range []string{env, override} {
					writeFile(t, path, "")
					if err := os.Chmod(path, c.before); err != nil {
						t.Fatal(err)
					}
				}
			}
			api := okAPI(t)
			d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1}
			if err := Install(context.Background(), simDeps(d, api, &bytes.Buffer{}), simOptions(composeFile, api.URL)); err != nil {
				t.Fatalf("install: %v", err)
			}
			for path, want := range map[string]os.FileMode{env: c.env, override: wantOverride} {
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if info.Mode().Perm() != want {
					t.Errorf("%s has mode %v, want %v", filepath.Base(path), info.Mode().Perm(), want)
				}
			}
		})
	}
}

// TestNewEnvFileOfAnotherOwnersProject covers an install by a user who does not
// own the compose file and cannot give a file to the one who does. The new
// .env, where the operator later keeps passwords, must not be open to anyone
// the compose file is closed to: a group the user is in themselves can be given
// it, and it then keeps the group's access, while one they are not in cannot,
// and it is private then unless everyone can read the compose file.
func TestNewEnvFileOfAnotherOwnersProject(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can hand the file on, which is the point of running as root")
	}
	groups, err := os.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	foreign := uint32(54321)
	for slices.Contains(groups, int(foreign)) || os.Getegid() == int(foreign) {
		foreign++
	}
	for _, c := range []struct {
		group         uint32
		compose, want os.FileMode
	}{
		{foreign, 0o600, 0o600},
		{foreign, 0o640, 0o600},
		{foreign, 0o604, 0o600},
		{foreign, 0o644, 0o644},
		{uint32(os.Getegid()), 0o600, 0o600},
		{uint32(os.Getegid()), 0o640, 0o640},
		{uint32(os.Getegid()), 0o644, 0o644},
	} {
		t.Run(fmt.Sprintf("%v group %v", c.compose, c.group != foreign), func(t *testing.T) {
			dir := t.TempDir()
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatal(err)
			}
			model := ownedBy{info, uint32(os.Geteuid()) + 1, c.group, c.compose}
			scratch, err := envReplacement{target: filepath.Join(dir, ".env"), model: model}.stage([]byte("COMPOSE_FILE=a.yml\n"))
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.Stat(scratch)
			if err != nil {
				t.Fatal(err)
			}
			if got.Mode().Perm() != c.want {
				t.Errorf("beside a compose file of mode %v, the new .env has mode %v, want %v", c.compose, got.Mode().Perm(), c.want)
			}
			if _, gid, _ := ownerOf(got); c.group != foreign && gid != c.group {
				t.Errorf("the new .env has group %d, want the compose file's, %d", gid, c.group)
			}
		})
	}
}

// TestHandOverTriesTheGroupAlone covers who a new file is given to, for every
// outcome of the two attempts.
func TestHandOverTriesTheGroupAlone(t *testing.T) {
	info, err := os.Stat(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("operation not permitted")
	for _, c := range []struct {
		name             string
		uid, gid         uint32 // the new file's; the compose file has 10 and 20
		both, groupAlone error
		wantCalls        []string
		owner, group     bool
	}{
		{name: "it is there already", uid: 10, gid: 20, both: refused, groupAlone: refused, owner: true, group: true},
		{name: "both", uid: 1, gid: 2, wantCalls: []string{"10:20"}, owner: true, group: true},
		{name: "the group alone", uid: 1, gid: 2, both: refused, wantCalls: []string{"10:20", "-1:20"}, group: true},
		{name: "neither", uid: 1, gid: 2, both: refused, groupAlone: refused, wantCalls: []string{"10:20", "-1:20"}},
		{name: "the group is right already", uid: 1, gid: 20, both: refused, groupAlone: refused, wantCalls: []string{"10:20"}, group: true},
		{name: "the owner is right already", uid: 10, gid: 2, both: refused, groupAlone: refused, wantCalls: []string{"10:20", "-1:20"}, owner: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var calls []string
			owner, group := handOver(func(uid, gid int) error {
				calls = append(calls, fmt.Sprintf("%d:%d", uid, gid))
				if uid == -1 {
					return c.groupAlone
				}
				return c.both
			}, ownedBy{info, c.uid, c.gid, 0o600}, ownedBy{info, 10, 20, 0o640})
			if owner != c.owner || group != c.group {
				t.Errorf("the file has the owner: %v, the group: %v; want %v, %v", owner, group, c.owner, c.group)
			}
			if !slices.Equal(calls, c.wantCalls) {
				t.Errorf("chown was called with %v, want %v", calls, c.wantCalls)
			}
		})
	}
}

// TestLeftOutSaysWhoCannotReadTheNewEnvFile covers the note on a new .env: one
// line with the file, the owner it should have and what to run, when the
// compose file has readers the .env may not have, and nothing otherwise.
func TestLeftOutSaysWhoCannotReadTheNewEnvFile(t *testing.T) {
	info, err := os.Stat(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const path = "/srv/bob's/.env"
	const quoted = `'/srv/bob'\''s/.env'`
	for _, c := range []struct {
		name string
		have ownedBy // the new .env
		// The compose file belongs to user 10 and group 20.
		compose os.FileMode
		want    []string // nil for no note
	}{
		{"the same owner, group and mode", ownedBy{info, 10, 20, 0o640}, 0o640, nil},
		{"private both", ownedBy{info, 10, 2, 0o600}, 0o600, nil},
		{"everyone", ownedBy{info, 1, 2, 0o644}, 0o644, nil},
		{"another owner, the group", ownedBy{info, 1, 20, 0o640}, 0o640, []string{"user 10", "chown 10:20 " + quoted, "chmod 0640 " + quoted}},
		{"another owner and group", ownedBy{info, 1, 2, 0o600}, 0o640, []string{"user 10", "chown 10:20 " + quoted, "chmod 0640 " + quoted}},
		{"another owner's private file", ownedBy{info, 1, 2, 0o600}, 0o600, []string{"user 10", "chown 10:20 " + quoted, "chmod 0600 " + quoted}},
		{"the group left out", ownedBy{info, 10, 2, 0o600}, 0o640, []string{"group 20", "chown 10:20 " + quoted, "chmod 0640 " + quoted}},
	} {
		t.Run(c.name, func(t *testing.T) {
			note := leftOut(path, c.have, "/srv/bob's/docker-compose.yml", ownedBy{info, 10, 20, c.compose})
			if c.want == nil {
				if note != "" {
					t.Errorf("a needless note: %s", note)
				}
				return
			}
			for _, want := range append(c.want, path) {
				if !strings.Contains(note, want) {
					t.Errorf("the note does not say %q: %s", want, note)
				}
			}
			if strings.Contains(note, "\n") {
				t.Errorf("the note is more than one line: %q", note)
			}
		})
	}
}

// losesComposeFile is the simulated deployment whose compose file is taken
// away right before the install writes its own files.
type losesComposeFile struct {
	*simDeployment
	composeFile string
}

func (r losesComposeFile) Run(ctx context.Context, stdin io.Reader, name string, args ...string) ([]byte, error) {
	if strings.HasSuffix(strings.Join(args, " "), endLineageSQL) {
		if err := os.Remove(r.composeFile); err != nil {
			return nil, err
		}
	}
	return r.simDeployment.Run(ctx, stdin, name, args...)
}

// TestInstallSaysWhoCannotReadTheNewEnvFile covers the note's way to the
// operator: once, and without failing the install over it.
func TestInstallSaysWhoCannotReadTheNewEnvFile(t *testing.T) {
	dir, composeFile := setupProject(t)
	api := okAPI(t)
	d := &simDeployment{t: t, row: "pg", rowPresent: true, nodes: 1, edges: 1}
	var out bytes.Buffer
	deps := simDeps(d, api, &out)
	deps.Runner = losesComposeFile{d, composeFile}
	if err := Install(context.Background(), deps, simOptions(composeFile, api.URL)); err != nil {
		t.Fatalf("install: %v", err)
	}
	env := filepath.Join(dir, ".env")
	info, err := os.Stat(env)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("a .env made without a compose file to go by has mode %v, want 0600", info.Mode().Perm())
	}
	if n := strings.Count(out.String(), "note: "+env+" is new"); n != 1 {
		t.Errorf("install says %d times who may not be able to read the new .env, want once:\n%s", n, out.String())
	}
}
