// SPDX-License-Identifier: Apache-2.0

package installer

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// The project's .env holds the deployment's secrets, and install and rollback
// both rewrite it. Truncating it and writing it again in place -- what
// os.WriteFile does -- leaves it empty or cut short for anyone, or anything,
// that looks (or that stops the installer) in between: a crash, a full disk,
// a kill. It is replaced instead: the new contents are written, given the old
// file's mode and owner and flushed to disk in a scratch file beside it, and
// renamed over it, so what is there is always either the old file or the new
// one, whole.
//
// What a replacement does not carry over is the file's identity: extended
// attributes and ACLs, and any hard link to it, whose other name goes on
// pointing at the old contents. A symbolic link is followed and kept, and a
// file that is itself a mount point cannot be renamed over at all.

// envReplacement is the replacement of one .env file.
type envReplacement struct {
	target string      // the file to replace: the path, with a symbolic link followed to the file it names
	info   os.FileInfo // what is there now; nil when there is no file yet
	model  os.FileInfo // for a file that is not there yet: the project's compose file, whose readers it is for; nil when that is not there
}

// planEnvReplacement checks that the file at path can be replaced -- and that
// the operator would let it be: a file this user could not have written in
// place is not one to swap out from under its owner either -- and returns the
// plan for it. It changes nothing.
func planEnvReplacement(path string) (envReplacement, error) {
	target := path
	if link, err := os.Lstat(path); err == nil && link.Mode()&os.ModeSymlink != 0 {
		// The operator keeps the file elsewhere and links it here: the link is
		// theirs, and stays; it is the file it leads to that changes.
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return envReplacement{}, fmt.Errorf("%s is a symbolic link that does not lead to a file: %w", path, err)
		}
		target = resolved
	}
	info, err := os.Stat(target)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return envReplacement{target: target}, nil
	case err != nil:
		return envReplacement{}, err
	case !info.Mode().IsRegular():
		return envReplacement{}, fmt.Errorf("%s is not a regular file", target)
	}
	f, err := os.OpenFile(target, os.O_WRONLY, 0)
	if err != nil {
		return envReplacement{}, fmt.Errorf("%s cannot be written by this user: %w", target, withoutPath(err))
	}
	_ = f.Close()
	return envReplacement{target: target, info: info}, nil
}

// withoutPath returns the reason inside a path error, for a message that
// names the path itself.
func withoutPath(err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Err
	}
	return err
}

// stage writes data into a new scratch file beside the target and returns its
// path: complete, flushed, with the target's mode and owner. It is left where
// it is for the caller to rename or remove; on failure it is gone already.
//
// The scratch file starts out private (0600), so an existing file's secrets are
// never readable by more than they were, and takes its mode only once written.
// For a file that does not exist yet that is newFileMode's, or 0600 when there
// is no compose file to go by.
func (r envReplacement) stage(data []byte) (string, error) {
	f, err := createScratchFile(filepath.Dir(r.target), 0o600)
	if err != nil {
		return "", fmt.Errorf("cannot create a file in %s to replace .env with: %w", filepath.Dir(r.target), withoutPath(err))
	}
	path := f.Name()
	if err := r.fillScratchFile(f, data); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

// A new .env is for those who can read the project's compose file: docker
// compose reads both as whoever runs it, and .env is where the project's
// passwords are usually kept. handOver and newFileMode see to that; the umask,
// which is a matter of whoever runs the installer, plays no part.

// handOver gives the new file have, through its chown, the owner and group of
// model, or at least the group: giving a file to another user takes root, but
// its owner can hand it to any group they are in themselves. It reports what
// the file then has of model's.
func handOver(chown func(uid, gid int) error, have, model os.FileInfo) (owner, group bool) {
	haveUID, haveGID, known := ownerOf(have)
	uid, gid, modelKnown := ownerOf(model)
	if !known || !modelKnown {
		return false, false
	}
	owner, group = haveUID == uid, haveGID == gid
	switch {
	case owner && group:
	case chown(int(uid), int(gid)) == nil:
		return true, true
	case !group && chown(-1, int(gid)) == nil:
		group = true
	}
	return owner, group
}

// newFileMode is the mode of a new file that goes by model, the mode of the
// compose file: never readable by anyone the compose file is not readable by.
// group says whether the file has the compose file's group. Without it the
// file's group bit is about another group, and its last one also about the
// compose file's group, so the two are only set together, for a compose file
// that everyone can read.
func newFileMode(model os.FileMode, group bool) os.FileMode {
	const readers = 0o044
	mode := os.FileMode(0o600)
	if group || model&readers == readers {
		mode |= model & readers
	}
	return mode
}

// leftOut is what to tell the operator about the new file at path when it may
// be closed to someone who can read composeFile, the compose file it goes by:
// model describes that one (nil when it is not there) and have the new file.
// It is "" when there is nothing to tell.
func leftOut(path string, have os.FileInfo, composeFile string, model os.FileInfo) string {
	uid, _, known := ownerOf(have)
	if !known {
		return ""
	}
	quoted := "'" + strings.ReplaceAll(path, "'", `'\''`) + "'"
	if model == nil {
		return fmt.Sprintf("note: %s is new and only its owner, user %d, can read it, since the compose file %s is not there to take its readers from; if somebody else runs docker compose here, hand it to them, as root: chown <user>:<group> %s",
			path, uid, composeFile, quoted)
	}
	modelUID, modelGID, known := ownerOf(model)
	mode, wanted := have.Mode().Perm(), newFileMode(model.Mode().Perm(), true)
	if !known || mode&0o004 != 0 || uid == modelUID && mode == wanted {
		return ""
	}
	return fmt.Sprintf("note: %s is new, belongs to user %d and has mode %04o, while the compose file belongs to user %d and group %d with mode %04o, so somebody who runs docker compose here may not be able to read it; to give it the same readers, run as root: chown %d:%d %s && chmod %04o %s",
		path, uid, mode, modelUID, modelGID, model.Mode().Perm(), modelUID, modelGID, quoted, wanted, quoted)
}

// fillScratchFile writes data into f, gives f the mode and owner of the file it
// replaces, or a new file's, flushes it to disk and closes it.
func (r envReplacement) fillScratchFile(f *os.File, data []byte) error {
	if _, err := f.Write(data); err != nil {
		return err
	}
	if r.info != nil {
		if err := f.Chmod(r.info.Mode().Perm()); err != nil {
			return err
		}
		if err := copyOwner(f, r.info); err != nil {
			return err
		}
		return finishScratchFile(f)
	}
	mode := os.FileMode(0o600)
	if r.model != nil {
		have, err := f.Stat()
		if err != nil {
			return err
		}
		_, group := handOver(f.Chown, have, r.model)
		mode = newFileMode(r.model.Mode().Perm(), group)
	}
	if err := f.Chmod(mode); err != nil {
		return err
	}
	return finishScratchFile(f)
}

// finishScratchFile flushes f to disk and closes it.
func finishScratchFile(f *os.File) error {
	if err := f.Sync(); err != nil {
		return err
	}
	return f.Close()
}

// createScratchFile creates a new file with a name that is not taken beside
// the one it is going to replace, like os.CreateTemp but with a mode of the
// caller's choosing (which the umask still narrows).
func createScratchFile(dir string, perm os.FileMode) (*os.File, error) {
	for attempt := 0; ; attempt++ {
		name := filepath.Join(dir, ".env-"+strconv.FormatUint(rand.Uint64(), 36)+".tmp")
		f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, os.ErrExist) && attempt < 100 {
			continue
		}
		return f, err
	}
}

// copyOwner gives f the owner (user and group) of the file described by want,
// when that is not the owner it has already. Only root, or the owner itself,
// can hand a file on: anyone else could not replace the file without changing
// whose it is, which is refused rather than done.
func copyOwner(f *os.File, want os.FileInfo) error {
	uid, gid, ok := ownerOf(want)
	if !ok {
		return nil
	}
	if have, err := f.Stat(); err == nil {
		if haveUID, haveGID, ok := ownerOf(have); ok && haveUID == uid && haveGID == gid {
			return nil
		}
	}
	if err := f.Chown(int(uid), int(gid)); err != nil {
		return fmt.Errorf("the replacement cannot be given the owner of the .env it replaces (user %d, group %d): %w", uid, gid, err)
	}
	return nil
}

// writeEnvFile replaces the contents of the file at path with data, keeping
// its mode and owner, so that the file is at every moment the old one or the
// new one, whole. A symbolic link is followed: the file it leads to is
// replaced and the link stays. A file that does not exist is created for those
// who can read composeFile, the project's compose file, and note says so when
// that may not have worked out (leftOut). The compose file has been read by
// then, so it is missing only if someone has taken it away meanwhile, which a
// migration of hours leaves time for; the new file is private then.
func writeEnvFile(path, composeFile string, data []byte) (note string, err error) {
	plan, err := planEnvReplacement(path)
	if err != nil {
		return "", err
	}
	if info, err := os.Stat(composeFile); err == nil {
		plan.model = info
	}
	scratch, err := plan.stage(data)
	if err != nil {
		return "", err
	}
	if err := os.Rename(scratch, plan.target); err != nil {
		_ = os.Remove(scratch)
		return "", err
	}
	if have, err := os.Stat(plan.target); err == nil && plan.info == nil {
		note = leftOut(plan.target, have, composeFile, plan.model)
	}
	// The rename is what makes the new file the .env; flushing the directory
	// makes that survive a crash as well.
	return note, syncDir(filepath.Dir(plan.target))
}

// writeOverrideFile writes the installer's override. docker compose reads it as
// whoever runs it, so a new one is readable by everyone whatever the umask,
// and whatever the compose file's mode: it holds the image's name, the driver's
// and a stop_grace_period, no secret among them. One that is there keeps its
// mode.
func writeOverrideFile(path string, data []byte) error {
	_, err := os.Stat(path)
	created := errors.Is(err, os.ErrNotExist)
	if err := os.WriteFile(path, data, 0o644); err != nil || !created {
		return err
	}
	return os.Chmod(path, 0o644)
}

// checkEnvWritable reports whether writeEnvFile would be able to replace the
// file at path, going through the same steps -- including creating, and
// giving its owner to, the replacement -- and removing what it created. It
// changes nothing that is left behind, which lets a command find out that it
// cannot rewrite .env before it has changed anything else.
func checkEnvWritable(path string) error {
	plan, err := planEnvReplacement(path)
	if err != nil {
		return err
	}
	scratch, err := plan.stage(nil)
	if err != nil {
		return err
	}
	return os.Remove(scratch)
}
