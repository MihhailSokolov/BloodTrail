#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Tests for build/build-image.sh's dawgs check and the scripts around it:
# upstream-status.sh, dawgs-suites.sh, list-dawgs.sh, report-dawgs.sh,
# e2e-dialect.sh and e2e-known-kinds.sh. Each runs in a stand-in repository whose git, go, docker and gh
# (and, for some, build-image.sh) are shims that only log what they were asked to
# do, so nothing is cloned, compiled, tested, built or reported.
#
#   build/test-build-image.sh
#
# BUILD_IMAGE and DAWGS_SUITES=path test other copies of those two scripts.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
BUILD_IMAGE="${BUILD_IMAGE:-$HERE/build-image.sh}"
DAWGS_SUITES="${DAWGS_SUITES:-$HERE/dawgs-suites.sh}"
failures=0
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

ok() { echo "  ok   $1"; }
bad() { echo "  FAIL $1"; failures=$((failures + 1)); }
# expect DESCRIPTION CONDITION...: a passing command is a passing check.
expect() { local what="$1"; shift; if "$@"; then ok "$what"; else bad "$what"; fi; }
logged() { grep -q -- "$1" "$ROOT/log"; }       # the shims logged a command matching $1
not_logged() { ! logged "$1"; }
printed() { grep -q -- "$2" "$1"; }             # file $1 contains $2
not_printed() { ! printed "$1" "$2"; }

# write_versions ROOT gives ROOT a versions.txt. Not the real one, which grows:
# the cases below rely on which versions it does not list.
write_versions() {
  mkdir -p "$1/internal/engine/dialect"
  cat > "$1/internal/engine/dialect/versions.txt" <<'VERSIONS'
# A comment naming v0.99.0 lists nothing.
v0.8.0 legacy

# Another.
v0.8.1 legacy
v0.9.0 legacy
v0.9.3 legacy
v1.0.0 v1
v1.0.2 v1
VERSIONS
}

# fake_repo [DAWGS_VERSION] prints a fresh stand-in repository root holding a copy
# of the script under test, the files build-image.sh vendors, and the shims. Its
# go.mod names DAWGS_VERSION (default v0.8.0) for dawgs, as the real one does.
fake_repo() {
  local root own="${1:-v0.8.0}"; root="$(mktemp -d "$tmp/repo.XXXXXX")"
  mkdir -p "$root/build" "$root/internal/engine" "$root/patches" "$root/shims" "$root/state"
  cp "$BUILD_IMAGE" "$root/build/build-image.sh"
  cp "$HERE/upstream-status.sh" "$root/build/upstream-status.sh"
  write_versions "$root"
  printf 'module github.com/MihhailSokolov/BloodTrail\n\ngo 1.26\n\nrequire (\n\tgithub.com/jackc/pgx/v5 v5.10.0\n\tgithub.com/specterops/dawgs %s\n\tgolang.org/x/sync v0.22.0\n)\n' "$own" > "$root/go.mod"
  : > "$root/go.sum"
  printf 'package bloodtrail\n\nvar Version = "dev"\n' > "$root/driver.go"
  printf 'package engine\n' > "$root/internal/engine/engine.go"
  : > "$root/patches/bloodhound-driver.patch"
  cat > "$root/shims/git" <<'SHIM'
#!/bin/sh
echo "git $*" >> "$FAKE_LOG"
if [ "$1" = clone ]; then
  for last; do :; done
  mkdir -p "$last/.git" "$last/dockerfiles"
  : > "$last/dockerfiles/bloodhound.Dockerfile"
  : > "$last/go.mod"
fi
exit 0
SHIM
  cat > "$root/shims/go" <<'SHIM'
#!/bin/sh
echo "go $*" >> "$FAKE_LOG"
here="$(basename "$PWD")"
case "$1 $2" in
  "mod edit") exit 0 ;;
  "mod tidy") : > "$FAKE_STATE/tidied-$here"; exit 0 ;;
  "list -m")
    if [ -n "${FAKE_LIST_FAILS:-}" ]; then echo "go: module is not a known dependency" >&2; exit 1; fi
    case "$PWD" in
      */.build/upstream-*)   # an upstream checkout: what it pins, then what it resolves once tidied
        if [ -e "$FAKE_STATE/tidied-$here" ]; then printf '%s\n' "$FAKE_RESOLVED"; else printf '%s\n' "$FAKE_PIN"; fi ;;
      *) printf '%s\n' "${FAKE_OWN:-v0.8.0}" ;;   # this repository
    esac
    exit 0 ;;
esac
if [ "$1" = test ] && [ -n "${FAKE_TEST_FAILS:-}" ]; then exit 1; fi
if [ "$1" = build ]; then : > bhapi; fi
exit 0
SHIM
  cat > "$root/shims/docker" <<'SHIM'
#!/bin/sh
echo "docker $*" >> "$FAKE_LOG"
if [ "$1" = version ]; then echo linux/amd64; fi
exit 0
SHIM
  chmod +x "$root/shims/git" "$root/shims/go" "$root/shims/docker"
  echo "$root"
}

# run_build TAG PINNED RESOLVED [build-image.sh flags...] runs the script and
# leaves ROOT, CODE, and the files $ROOT/out (stdout), $ROOT/err and $ROOT/log.
# OWN_DAWGS=vX.Y.Z run_build ... makes the repository's own go.mod name that dawgs.
run_build() {
  local tag="$1" pinned="$2" resolved="$3"; shift 3
  ROOT="$(fake_repo "${OWN_DAWGS:-v0.8.0}")"
  ( cd "$ROOT" && PATH="$ROOT/shims:$PATH" FAKE_LOG="$ROOT/log" FAKE_STATE="$ROOT/state" FAKE_PIN="$pinned" FAKE_RESOLVED="$resolved" \
      bash build/build-image.sh "$tag" 0.0.0-test "$@" > "$ROOT/out" 2> "$ROOT/err" )
  CODE=$?
  touch "$ROOT/log"
}

echo "build-image.sh, upstream pins what the image resolves (v9.7.1: v0.8.1)"
run_build v9.7.1 v0.8.1 v0.8.1
expect "the build goes ahead" test "$CODE" -eq 0
expect "it says what upstream pins and what the image resolves" printed "$ROOT/out" "upstream v9.7.1 pins v0.8.1; the image resolves v0.8.1"
expect "the Go build and the image build ran" logged "docker buildx build"

echo "build-image.sh, a listed shift (v9.6.0: v0.7.0 -> v0.8.0)"
run_build v9.6.0 v0.7.0 v0.8.0
expect "the build goes ahead" test "$CODE" -eq 0
expect "it says what upstream pins and what the image resolves" printed "$ROOT/out" "upstream v9.6.0 pins v0.7.0; the image resolves v0.8.0"
expect "it says the pair is listed and why" printed "$ROOT/out" "accepted, listed in build/build-image.sh: .*TranslateWithOptions"
expect "the image build ran" logged "docker buildx build"

echo "build-image.sh, an unlisted shift (v9.7.0: v0.8.0 -> v0.8.1)"
run_build v9.7.0 v0.8.0 v0.8.1
expect "the build fails" test "$CODE" -ne 0
expect "the error names the tag and both versions" printed "$ROOT/err" "would ship dawgs v0.8.1, but upstream v9.7.0 pins v0.8.0"
expect "the error says where to list it" printed "$ROOT/err" "dawgs_shift_reason in build/build-image.sh"
expect "no Go build ran" not_logged "go build"
expect "no image was built" not_logged "docker buildx build"

echo "build-image.sh, a listed tag with another pair (v9.6.0: v0.7.0 -> v0.8.1)"
run_build v9.6.0 v0.7.0 v0.8.1
expect "the build fails (the allow-list is per pair, not per tag)" test "$CODE" -ne 0

echo "build-image.sh, upstream pins a listed dawgs that go.mod does not name (v9.8.0: v0.9.0)"
run_build v9.8.0 v0.9.0 v0.9.0
expect "the build goes ahead" test "$CODE" -eq 0
expect "it says what upstream pins and what the image resolves" printed "$ROOT/out" "upstream v9.8.0 pins v0.9.0; the image resolves v0.9.0"
expect "the image build ran" logged "docker buildx build"

echo "build-image.sh, upstream pins a listed dawgs that go.mod does not name (v9.9.0: v0.9.3)"
run_build v9.9.0 v0.9.3 v0.9.3
expect "the build goes ahead" test "$CODE" -eq 0
expect "it says what upstream pins and what the image resolves" printed "$ROOT/out" "upstream v9.9.0 pins v0.9.3; the image resolves v0.9.3"
expect "the image build ran" logged "docker buildx build"

# The versions below, v9.99.0 and v0.99.x, stand for a release nobody has
# tried yet. They used to be v9.8.0 and v0.9.0, until v9.8.0 shipped pinning
# v0.9.0 and the list caught up with them.
echo "build-image.sh, a new release pins a dawgs no suite has run against (v9.99.0: pins and resolves v0.99.0)"
run_build v9.99.0 v0.99.0 v0.99.0
expect "the build fails" test "$CODE" -ne 0
expect "the error names the version and the release" printed "$ROOT/err" "would ship dawgs v0.99.0 (upstream v9.99.0 pins v0.99.0)"
expect "the error says where the listed ones are" printed "$ROOT/err" "internal/engine/dialect/versions.txt (v0.8.0 v0.8.1 v0.9.0 v0.9.3 v1.0.0 v1.0.2)"
expect "no Go build ran" not_logged "go build"
expect "no image was built" not_logged "docker buildx build"

echo "build-image.sh, the repository's own dawgs needs no listing (its go.mod names v0.99.0)"
OWN_DAWGS=v0.99.0 run_build v9.99.0 v0.99.0 v0.99.0
expect "the build goes ahead" test "$CODE" -eq 0
expect "the image build ran" logged "docker buildx build"

# This was labelled "a listed shift onto a version no suite has run against",
# which it never was: dawgs_shift_reason is keyed on the whole triple, and only
# "v9.6.0 v0.7.0 v0.8.0" is in it, so v0.7.0 -> v0.99.0 is an UNLISTED shift and
# never reaches the tested-versions check at all. What it can honestly pin is
# the order of the two checks, which is worth pinning: the shift is the earlier
# gate, and an operator told to vet and list v0.99.0 when the
# real problem is a pin nobody vouched for would be sent the wrong way.
echo "build-image.sh, an unlisted shift onto an untested version fails on the shift (v9.6.0: v0.7.0 -> v0.99.0)"
OWN_DAWGS=v0.8.0 run_build v9.6.0 v0.7.0 v0.99.0
expect "the build fails" test "$CODE" -ne 0
expect "it is the shift check that fires" printed "$ROOT/err" "dawgs_shift_reason in build/build-image.sh"
expect "and not the tested-versions check" not_printed "$ROOT/err" "versions.txt"

# The tested-versions check, reached with no shift in the way (upstream's pin
# and the resolved version agree, as they do from v9.7.0 on) and with the
# repository's own dawgs deliberately set to a THIRD version. The case above it
# shows OWN_DAWGS=v0.99.0 accepting v0.99.0; without this one, nothing says that
# acceptance came from the resolved version equalling go.mod's rather than from
# OWN_DAWGS merely being set to something off the tested list.
echo "build-image.sh, an untested version is refused however go.mod's own dawgs differs (v9.99.0: v0.99.0, go.mod v0.99.1)"
OWN_DAWGS=v0.99.1 run_build v9.99.0 v0.99.0 v0.99.0
expect "the build fails" test "$CODE" -ne 0
expect "it is the tested-versions check that fires" printed "$ROOT/err" "internal/engine/dialect/versions.txt"
expect "the error names the repository's own version as one of the tested ones" printed "$ROOT/err" "suites run against v0.99.1"
expect "no Go build ran" not_logged "go build"
expect "no image was built" not_logged "docker buildx build"

echo "build-image.sh, the version cannot be read"
ROOT="$(fake_repo)"
( cd "$ROOT" && PATH="$ROOT/shims:$PATH" FAKE_LOG="$ROOT/log" FAKE_STATE="$ROOT/state" FAKE_LIST_FAILS=1 \
    bash build/build-image.sh v9.7.1 0.0.0-test > "$ROOT/out" 2> "$ROOT/err" )
CODE=$?
expect "the build fails instead of guessing" test "$CODE" -ne 0
expect "the error says so" printed "$ROOT/err" "refusing to guess"
expect "and go's own explanation is not thrown away" printed "$ROOT/err" "go: module is not a known dependency"

echo "build-image.sh --dawgs-only"
run_build v9.6.0 v0.7.0 v0.8.0 --dawgs-only
expect "a listed shift succeeds" test "$CODE" -eq 0
expect "stdout is the resolved version and nothing else" test "$(cat "$ROOT/out")" = "v0.8.0"
expect "the progress lines went to stderr" printed "$ROOT/err" "upstream v9.6.0 pins v0.7.0; the image resolves v0.8.0"
expect "no Go build ran" not_logged "go build"
expect "Docker was not asked" not_logged "docker"
run_build v9.7.0 v0.8.0 v0.8.1 --dawgs-only
expect "an unlisted shift fails" test "$CODE" -ne 0
expect "and prints no version" test ! -s "$ROOT/out"
run_build v9.99.0 v0.99.0 v0.99.0 --dawgs-only
expect "a dawgs no suite has run against fails" test "$CODE" -ne 0
expect "and prints no version" test ! -s "$ROOT/out"

echo "build-image.sh --dawgs-status"
run_build v9.8.0 v0.9.0 v0.9.0 --dawgs-status
expect "a listed version is vetted, and stdout says nothing else" test "$CODE:$(cat "$ROOT/out")" = "0:vetted v0.9.0"
OWN_DAWGS=v0.99.0 run_build v9.99.0 v0.99.0 v0.99.0 --dawgs-status
expect "so is the one go.mod names" test "$CODE:$(cat "$ROOT/out")" = "0:vetted v0.99.0"
run_build v9.99.0 v0.99.0 v0.99.0 --dawgs-status
expect "one no suite has run against is an answer, not a failure" test "$CODE:$(cat "$ROOT/out")" = "0:unvetted v0.99.0"
expect "nothing was built" not_logged "go build\|docker"
run_build v9.7.0 v0.8.0 v0.8.1 --dawgs-status
expect "an unlisted shift still fails" test "$CODE" -ne 0
expect "and prints no answer" test ! -s "$ROOT/out"

echo "build-image.sh, without the list of versions"
ROOT="$(fake_repo)"; rm "$ROOT/internal/engine/dialect/versions.txt"
( cd "$ROOT" && PATH="$ROOT/shims:$PATH" FAKE_LOG="$ROOT/log" FAKE_STATE="$ROOT/state" FAKE_PIN=v0.9.0 FAKE_RESOLVED=v0.9.0 \
    bash build/build-image.sh v9.8.0 0.0.0-test > "$ROOT/out" 2> "$ROOT/err" )
CODE=$?
expect "the build fails" test "$CODE" -ne 0
expect "no image was built" not_logged "docker buildx build"

# run_suites TAGS_JSON [NAME=value...] runs dawgs-suites.sh in a stand-in repository
# where build-image.sh says $FAKE_RESOLVED_<tag, dots as underscores> is vetted, or
# $FAKE_UNVETTED_<tag> is not (and fails when neither is set, as it does for a
# shift nobody listed), and `go list -m` says FAKE_OWN. It leaves ROOT and CODE, and $ROOT/out, $ROOT/err and $ROOT/log.
run_suites() {
  local tags="$1"; shift
  run_suites_argv "$tags" -- "$@"
}
# run_suites_argv ARG... -- [NAME=value...]: the same, with the script's own arguments given.
run_suites_argv() {
  local args=()
  while [ "$1" != -- ]; do args+=("$1"); shift; done
  shift
  ROOT="$(mktemp -d "$tmp/repo.XXXXXX")"
  mkdir -p "$ROOT/build" "$ROOT/shims"
  cp "$DAWGS_SUITES" "$ROOT/build/dawgs-suites.sh"
  cp "$HERE/upstream-status.sh" "$ROOT/build/upstream-status.sh"
  cat > "$ROOT/build/build-image.sh" <<'SHIM'
#!/bin/sh
echo "build-image.sh $*" >> "$FAKE_LOG"
tag="$(echo "$1" | tr . _)"
eval "resolved=\${FAKE_RESOLVED_$tag:-} unvetted=\${FAKE_UNVETTED_$tag:-}"
if [ -n "$unvetted" ]; then echo "unvetted $unvetted"; exit 0; fi
if [ -z "$resolved" ]; then echo "error: the image would ship a dawgs nobody listed" >&2; exit 1; fi
echo "==> dawgs: upstream $1 pins something; the image resolves $resolved" >&2
echo "vetted $resolved"
SHIM
  cat > "$ROOT/shims/go" <<'SHIM'
#!/bin/sh
echo "go $*" >> "$FAKE_LOG"
if [ "$1 $2" = "list -m" ]; then echo "$FAKE_OWN"; fi
if [ "$1" = test ] && [ -n "${FAKE_TEST_FAILS:-}" ]; then exit 1; fi
exit 0
SHIM
  cat > "$ROOT/shims/git" <<'SHIM'
#!/bin/sh
echo "git $*" >> "$FAKE_LOG"
exit 0
SHIM
  chmod +x "$ROOT/build/build-image.sh" "$ROOT/shims/go" "$ROOT/shims/git"
  ( cd "$ROOT" && env BLOODTRAIL_TEST_PG=postgresql://stand-in "$@" PATH="$ROOT/shims:$PATH" FAKE_LOG="$ROOT/log" FAKE_OWN=v0.8.0 \
      bash build/dawgs-suites.sh "${args[@]}" > "$ROOT/out" 2> "$ROOT/err" )
  CODE=$?
  touch "$ROOT/log"
}
count() { grep -c -- "$1" "$ROOT/log" || true; }   # how many logged commands match $1

ALL_TAGS='["v9.6.0","v9.7.0","v9.7.1"]'

echo "dawgs-suites.sh, v9.6.0 and v9.7.0 resolve v0.8.0 (the repository's own), v9.7.1 resolves v0.8.1"
run_suites "$ALL_TAGS" FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.1
expect "it succeeds" test "$CODE" -eq 0
expect "it asks build-image.sh for every release, with --dawgs-status" test "$(count '^build-image.sh v9\.[67]\.[01] --dawgs-status$')" -eq 3
expect "it says what each release resolves" printed "$ROOT/err" "v9.7.1 resolves dawgs v0.8.1 (vetted)"
expect "it moves dawgs to v0.8.1, once" test "$(count '^go get github.com/specterops/dawgs@v0.8.1$')" -eq 1
expect "it runs the unit suite once" test "$(count '^go test -race ./...$')" -eq 1
expect "it runs the integration suite once" test "$(count '^go test -race -tags integration -count=1 -p 1 -timeout 20m ./...$')" -eq 1
expect "it restores go.mod and go.sum" logged "^git checkout -- go.mod go.sum$"
expect "it never runs the suites against the repository's own version" test "$(count '^go get github.com/specterops/dawgs@v0.8.0')" -eq 0

echo "dawgs-suites.sh, every release resolves the repository's own dawgs"
run_suites "$ALL_TAGS" FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.0
expect "it succeeds" test "$CODE" -eq 0
expect "it runs nothing" test "$(count '^go get')" -eq 0
expect "it says why" printed "$ROOT/out" "already cover it"

echo "dawgs-suites.sh, two other versions, one of them resolved by two releases"
run_suites "$ALL_TAGS" FAKE_RESOLVED_v9_6_0=v0.8.1 FAKE_RESOLVED_v9_7_0=v0.9.0 FAKE_RESOLVED_v9_7_1=v0.8.1
expect "it succeeds" test "$CODE" -eq 0
expect "each version is tried once" test "$(count '^go get github.com/specterops/dawgs@')" -eq 2
expect "v0.8.1 is one of them" logged "^go get github.com/specterops/dawgs@v0.8.1$"
expect "v0.9.0 is the other" logged "^go get github.com/specterops/dawgs@v0.9.0$"
expect "each is followed by both suites" test "$(count '^go test ')" -eq 4

echo "dawgs-suites.sh, a release resolves a dawgs build-image.sh refuses"
run_suites "$ALL_TAGS" FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.1
expect "it fails" test "$CODE" -ne 0
expect "build-image.sh's message reaches the log" printed "$ROOT/err" "nobody listed"
expect "no suite ran" test "$(count '^go test ')" -eq 0

# run_suites_for_real TAGS_JSON PINNED RESOLVED runs dawgs-suites.sh together with the
# real build-image.sh (both under test), every release pinning PINNED and resolving RESOLVED.
run_suites_for_real() {
  local tags="$1" pinned="$2" resolved="$3"
  ROOT="$(fake_repo v0.8.0)"
  cp "$DAWGS_SUITES" "$ROOT/build/dawgs-suites.sh"
  ( cd "$ROOT" && PATH="$ROOT/shims:$PATH" BLOODTRAIL_TEST_PG=postgresql://stand-in FAKE_LOG="$ROOT/log" FAKE_STATE="$ROOT/state" FAKE_OWN=v0.8.0 FAKE_PIN="$pinned" FAKE_RESOLVED="$resolved" \
      bash build/dawgs-suites.sh "$tags" > "$ROOT/out" 2> "$ROOT/err" )
  CODE=$?
  touch "$ROOT/log"
}

echo "dawgs-suites.sh with the real build-image.sh, a new release pins a dawgs no suite has run against (v9.99.0: v0.99.0)"
run_suites_for_real '["v9.99.0"]' v0.99.0 v0.99.0
expect "the job passes: the release is news, not a fault in the change under test" test "$CODE" -eq 0
expect "it names the release it left out" printed "$ROOT/out" "not covered, .*: v9.99.0 (dawgs v0.99.0)"
expect "no suite ran" test "$(count '^go test ')" -eq 0

echo "dawgs-suites.sh with the real build-image.sh, a release that pins a listed dawgs (v9.7.1: v0.8.1)"
run_suites_for_real '["v9.7.1"]' v0.8.1 v0.8.1
expect "the job succeeds" test "$CODE" -eq 0
expect "it runs the suites against v0.8.1" logged "^go get github.com/specterops/dawgs@v0.8.1$"
expect "and restores go.mod" logged "^git checkout -- go.mod go.sum$"

echo "dawgs-suites.sh with the real build-image.sh, a release that pins a listed dawgs (v9.8.0: v0.9.0)"
run_suites_for_real '["v9.8.0"]' v0.9.0 v0.9.0
expect "the job succeeds" test "$CODE" -eq 0
expect "it runs the suites against v0.9.0" logged "^go get github.com/specterops/dawgs@v0.9.0$"
expect "and restores go.mod" logged "^git checkout -- go.mod go.sum$"

echo "dawgs-suites.sh with the real build-image.sh, a release that pins a listed dawgs (v9.9.0: v0.9.3)"
run_suites_for_real '["v9.9.0"]' v0.9.3 v0.9.3
expect "the job succeeds" test "$CODE" -eq 0
expect "it runs the suites against v0.9.3" logged "^go get github.com/specterops/dawgs@v0.9.3$"
expect "and restores go.mod" logged "^git checkout -- go.mod go.sum$"

echo "dawgs-suites.sh, the tag list is not a non-empty JSON array of strings"
for bad in 'garbage' '[]' '"v9.6.0"' '{"v9.6.0":1}' '["v9.6.0",1]' '[""]' ''; do
  run_suites "$bad" FAKE_RESOLVED_v9_6_0=v0.8.0
  expect "it fails on [$bad]" test "$CODE" -ne 0
  expect "it checked no release and ran no suite on [$bad]" test "$(count '^build-image.sh\|^go get\|^go test ')" -eq 0
done
run_suites "$ALL_TAGS" FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.0
expect "a proper array still works" test "$CODE" -eq 0

echo "dawgs-suites.sh --list, v9.9.0 resolves v0.9.3 and v9.7.1 resolves v0.8.1 (the repository's own is v0.8.0)"
run_suites_argv --list '["v9.9.0","v9.7.1"]' -- FAKE_RESOLVED_v9_9_0=v0.9.3 FAKE_RESOLVED_v9_7_1=v0.8.1
expect "it succeeds" test "$CODE" -eq 0
expect "stdout is the compact JSON array, in resolved order" test "$(cat "$ROOT/out")" = '["v0.9.3","v0.8.1"]'
expect "it ran no suite and moved no dawgs" test "$(count '^go get\|^go test ')" -eq 0

echo "dawgs-suites.sh --list, every release resolves the repository's own dawgs"
run_suites_argv --list "$ALL_TAGS" -- FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.0
expect "it succeeds" test "$CODE" -eq 0
expect "stdout is []" test "$(cat "$ROOT/out")" = '[]'

echo "dawgs-suites.sh --list, a release resolves a dawgs build-image.sh refuses"
run_suites_argv --list "$ALL_TAGS" -- FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.1
expect "it fails" test "$CODE" -ne 0
expect "build-image.sh's message reaches the log" printed "$ROOT/err" "nobody listed"
expect "stdout stays empty" test ! -s "$ROOT/out"

# What turned the weekly image build, and every open pull request, red after
# v9.8.0, v9.9.0, v9.10.0 and v9.11.0.
echo "dawgs-suites.sh --list, one release is on a dawgs nobody has vetted"
run_suites_argv --list "$ALL_TAGS" -- FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.1 FAKE_UNVETTED_v9_7_1=v0.99.0 GITHUB_ACTIONS=true
expect "it succeeds" test "$CODE" -eq 0
expect "it lists the vetted versions" test "$(cat "$ROOT/out")" = '["v0.8.1"]'
expect "it warns, naming the release and its dawgs" printed "$ROOT/err" '^::warning::.*: v9.7.1 (dawgs v0.99.0)$'

echo "dawgs-suites.sh --list, the tag list is not a non-empty JSON array"
run_suites_argv --list '[]' -- 
expect "it fails" test "$CODE" -ne 0

echo "dawgs-suites.sh --dawgs v0.9.3"
run_suites_argv --dawgs v0.9.3 --
expect "it succeeds" test "$CODE" -eq 0
expect "it asks build-image.sh nothing" test "$(count '^build-image.sh')" -eq 0
expect "it moves dawgs to v0.9.3, once" test "$(count '^go get github.com/specterops/dawgs@v0.9.3$')" -eq 1
expect "it runs both suites" test "$(count '^go test ')" -eq 2
expect "unit suite first" test "$(grep -n '^go get\|^go test ' "$ROOT/log" | sed -n 2p | cut -d: -f2-)" = 'go test -race ./...'
expect "then the integration suite" test "$(grep -n '^go get\|^go test ' "$ROOT/log" | sed -n 3p | cut -d: -f2-)" = 'go test -race -tags integration -count=1 -p 1 -timeout 20m ./...'
expect "it restores go.mod and go.sum" logged "^git checkout -- go.mod go.sum$"
expect "the restore comes last" test "$(tail -n 1 "$ROOT/log")" = 'git checkout -- go.mod go.sum'

echo "dawgs-suites.sh --dawgs, a suite fails"
run_suites_argv --dawgs v0.9.3 -- FAKE_TEST_FAILS=1
expect "it fails" test "$CODE" -ne 0
expect "go.mod and go.sum are restored all the same" logged "^git checkout -- go.mod go.sum$"

# Without a database every integration test skips itself, and the suite passes.
echo "dawgs-suites.sh, BLOODTRAIL_TEST_PG is not set"
run_suites_argv --dawgs v0.9.3 -- BLOODTRAIL_TEST_PG=
expect "--dawgs fails" test "$CODE" -ne 0
expect "it says what is missing" printed "$ROOT/err" "BLOODTRAIL_TEST_PG: "
expect "it ran nothing" test "$(count '^go get\|^go test ')" -eq 0
run_suites_argv --list "$ALL_TAGS" -- FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.1 BLOODTRAIL_TEST_PG=
expect "--list needs no database" test "$CODE:$(cat "$ROOT/out")" = '0:["v0.8.1"]'

echo "dawgs-suites.sh --dawgs, no version"
run_suites_argv --dawgs --
expect "it fails" test "$CODE" -ne 0
expect "it ran nothing" test "$(count '^go get\|^go test ')" -eq 0

echo "dawgs-suites.sh, a suite fails"
run_suites "$ALL_TAGS" FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.1 FAKE_TEST_FAILS=1
expect "it fails" test "$CODE" -ne 0
expect "go.mod and go.sum are restored all the same" logged "^git checkout -- go.mod go.sum$"

echo "e2e-dialect.sh, the dawgs dialect the end-to-end expectations follow"
# shellcheck source=build/e2e-dialect.sh
. "$HERE/e2e-dialect.sh"
# The dawgs version each supported release resolves (build-image.sh --dawgs-only).
for pair in v9.6.0:v0.8.0 v9.7.1:v0.8.1 v9.8.0:v0.9.0 v9.9.0:v0.9.3; do
  expect "${pair%%:*} (dawgs ${pair##*:}) expects the v0.x answers" test "$(dawgs_dialect "${pair##*:}")" = "legacy"
done
for pair in v9.10.0:v1.0.0 v9.10.1:v1.0.2 v9.11.2:v1.0.3; do
  expect "${pair%%:*} (dawgs ${pair##*:}) expects the v1.0 answers" test "$(dawgs_dialect "${pair##*:}")" = "v1"
done
for v in v0.99.0 v1.0.1 "(devel)" "#" ""; do
  expect "dawgs '$v' is refused and names nothing" test -z "$(dawgs_dialect "$v" 2> /dev/null)"
  expect "dawgs '$v' fails" bash -c '. "$1"; ! dawgs_dialect "$2" 2> /dev/null' _ "$HERE/e2e-dialect.sh" "$v"
done

echo "e2e-known-kinds.sh, the kinds of a query that the release under test has"
known_kinds() { printf '%s\n' "${@:2}" | bash "$HERE/e2e-known-kinds.sh" "$1" 2> "$tmp/kinds.err"; }
expect "every kind registered: the list as it is" test "$(known_kinds 'Owns|MemberOf|Contains' Contains MemberOf Owns Extra)" = "Owns|MemberOf|Contains"
expect "and nothing to say" test ! -s "$tmp/kinds.err"
expect "a retired kind is left out, the order kept" test "$(known_kinds 'Owns|SQLAdmin|MemberOf|Contains' Owns MemberOf Contains)" = "Owns|MemberOf|Contains"
expect "and named" printed "$tmp/kinds.err" "does not register 1 of the query's 4 relationship kinds, left out: SQLAdmin$"
expect "a kind is matched whole" test "$(known_kinds 'ADCSESC1|MemberOf|Owns|Contains' ADCSESC13 MemberOf Owns Contains)" = "MemberOf|Owns|Contains"
expect "without MemberOf it fails" bash -c '! printf "Owns\nContains\nGenericAll\n" | bash "$1" "Owns|Contains|GenericAll|MemberOf" 2> /dev/null' _ "$HERE/e2e-known-kinds.sh"
expect "with over a quarter missing it fails" bash -c '! echo MemberOf | bash "$1" "MemberOf|Owns" 2> /dev/null' _ "$HERE/e2e-known-kinds.sh"
expect "an empty kind table fails" bash -c '! bash "$1" "MemberOf|Owns" < /dev/null 2> /dev/null' _ "$HERE/e2e-known-kinds.sh"

# run_status TAGS_JSON [NAME=value...] runs upstream-status.sh with the shims of run_suites.
run_status() {
  local tags="$1"; shift
  run_suites '[]' "$@"
  : > "$ROOT/log"
  ( cd "$ROOT" && env "$@" PATH="$ROOT/shims:$PATH" FAKE_LOG="$ROOT/log" bash build/upstream-status.sh "$tags" > "$ROOT/out" 2> "$ROOT/err" )
  CODE=$?
}

echo "upstream-status.sh"
run_status '["v9.6.0","v9.7.1","v9.99.0"]' FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_RESOLVED_v9_7_1=v0.8.1 FAKE_UNVETTED_v9_99_0=v0.99.0
expect "it succeeds" test "$CODE" -eq 0
expect "it says what each release ships, in the order given, and whether it is vetted" test "$(cat "$ROOT/out")" = \
  '[{"upstream":"v9.6.0","dawgs":"v0.8.0","status":"vetted"},{"upstream":"v9.7.1","dawgs":"v0.8.1","status":"vetted"},{"upstream":"v9.99.0","dawgs":"v0.99.0","status":"unvetted"}]'
run_status '["v9.6.0","v9.7.0","v9.99.0"]' FAKE_RESOLVED_v9_6_0=v0.8.0 FAKE_UNVETTED_v9_99_0=v0.99.0
expect "a release that cannot be resolved has an exit status of its own" test "$CODE" -eq 3
expect "and a row that says so, among the others" test "$(cat "$ROOT/out")" = \
  '[{"upstream":"v9.6.0","dawgs":"v0.8.0","status":"vetted"},{"upstream":"v9.7.0","dawgs":null,"status":"unresolved"},{"upstream":"v9.99.0","dawgs":"v0.99.0","status":"unvetted"}]'
expect "stderr names it" printed "$ROOT/err" "could not resolve the dawgs of v9.7.0"
expect "with build-image.sh's message" printed "$ROOT/err" "nobody listed"
run_status '["v9.7.0","v9.7.1"]'
expect "with no release resolved there is nothing to go on with" test "$CODE" -eq 1
for bad in 'garbage' '[]' '"v9.6.0"' '["v9.6.0",1]' '["$(id)"]' '["v9.6.0 --push"]' ''; do
  run_status "$bad" FAKE_RESOLVED_v9_6_0=v0.8.0
  expect "it refuses [$bad]" test "$CODE:$(count '^build-image.sh')" = "2:0"
done

# run_list ARG... runs list-dawgs.sh in a stand-in repository.
run_list() {
  ROOT="$(mktemp -d "$tmp/repo.XXXXXX")"
  mkdir -p "$ROOT/build"
  cp "$HERE/list-dawgs.sh" "$ROOT/build/"
  write_versions "$ROOT"
  VERSIONS="$ROOT/internal/engine/dialect/versions.txt"
  cp "$VERSIONS" "$ROOT/before"
  "$ROOT/build/list-dawgs.sh" "$@" > "$ROOT/out" 2> "$ROOT/err"
  CODE=$?
}

echo "list-dawgs.sh"
for want in "v1.0.3 v1" "v1.0.10 v1" "v2.0.0 v1" "v0.9.4 legacy" "v0.10.0 legacy" "v1.0.3-0.20261201000000-0123456789ab v1"; do
  run_list "${want% *}" "BloodHound v9.99.0."
  expect "$want: a new version gets the dialect of the listed one below it" test "$CODE:$(tail -n 2 "$VERSIONS" | tr '\n' ' ')" = "0:# BloodHound v9.99.0. $want "
  expect "$want: the rest of the file is untouched" cmp -s <(head -n "$(wc -l < "$ROOT/before")" "$VERSIONS") "$ROOT/before"
done
run_list v0.8.1 "Again."
expect "a listed version is left alone" test "$CODE:$(cmp "$VERSIONS" "$ROOT/before")" = "0:"
for bad in "" "1.0.3" "v1.0" "v1.0.3 v1" "v1.0.3;id" "(devel)"; do
  run_list "$bad"
  expect "it refuses [$bad]" test "$CODE:$(cmp "$VERSIONS" "$ROOT/before")" = "2:"
done
run_list v1.0.3 $'two\nv9.9.9 v1'
expect "it refuses a note that would add a line" test "$CODE:$(cmp "$VERSIONS" "$ROOT/before")" = "2:"
run_list v0.7.0
expect "it refuses a version below every listed one" test "$CODE:$(cmp "$VERSIONS" "$ROOT/before")" = "1:"

# run_report SUITES E2E DIFF [NAME=value...] runs report-dawgs.sh on dawgs v1.0.3
# in a real repository with a bare one as its origin, and a gh that keeps the body
# it is given. FAKE_ISSUES is what gh lists.
run_report() {
  local suites="$1" e2e="$2" diff="$3"; shift 3
  ROOT="$(mktemp -d "$tmp/repo.XXXXXX")"
  mkdir -p "$ROOT/work/build" "$ROOT/shims"
  cp "$HERE/list-dawgs.sh" "$HERE/report-dawgs.sh" "$ROOT/work/build/"
  write_versions "$ROOT/work"
  git init -q --bare "$ROOT/origin.git"
  git -C "$ROOT/work" init -q
  git -C "$ROOT/work" add -A
  git -C "$ROOT/work" -c user.email=t@example.invalid -c user.name=t commit -q -m start
  git -C "$ROOT/work" remote add origin "$ROOT/origin.git"
  if [ -n "${BRANCH_EXISTS:-}" ]; then git -C "$ROOT/work" push -q origin HEAD:refs/heads/vet/dawgs-v1.0.3; fi
  cat > "$ROOT/shims/gh" <<'SHIM'
#!/bin/sh
echo "gh $*" >> "$FAKE_LOG"
if [ "$2" = list ]; then printf '%s\n' "${FAKE_ISSUES:-[]}"; exit 0; fi
for last; do :; done
cp "$last" "$FAKE_BODY"
if [ "$2" = create ]; then echo https://github.com/o/r/issues/7; fi
SHIM
  chmod +x "$ROOT/shims/gh"
  env "$@" PATH="$ROOT/shims:$PATH" FAKE_LOG="$ROOT/log" FAKE_BODY="$ROOT/body" GITHUB_REPOSITORY=o/r DAWGS=v1.0.3 UPSTREAM=v9.11.2 \
    SUITES="$suites" E2E="$e2e" DIFF="$diff" RUN_URL=https://example.invalid/run/1 "$ROOT/work/build/report-dawgs.sh" > "$ROOT/out" 2> "$ROOT/err"
  CODE=$?
  touch "$ROOT/log" "$ROOT/body"
}
pushed() { git -C "$ROOT/origin.git" show "refs/heads/vet/dawgs-v1.0.3:internal/engine/dialect/versions.txt" 2> /dev/null; }

echo "report-dawgs.sh, everything passed"
run_report success success success REPORT="### the report"
expect "it succeeds" test "$CODE" -eq 0
expect "it pushes a branch that lists the version" bash -c 'grep -qx "v1.0.3 v1" <<< "$1"' _ "$(pushed)"
expect "and changes nothing else" test "$(git -C "$ROOT/origin.git" show --format= --name-only refs/heads/vet/dawgs-v1.0.3)" = "internal/engine/dialect/versions.txt"
expect "it files an issue the find job will recognise" logged '^gh issue create .*--title dawgs v1.0.3 (BloodHound v9.11.2) '
expect "the issue links to the pull request to open, which closes it" printed "$ROOT/body" 'https://github.com/o/r/compare/vet/dawgs-v1.0.3?expand=1&body=Closes%20%237)'
expect "it quotes the report" printed "$ROOT/body" '^### the report$'

echo "report-dawgs.sh, something failed"
for results in "failure success success" "success failure success" "success success failure" "success skipped success"; do
  # shellcheck disable=SC2086
  run_report $results
  expect "[$results] it reports it" test "$CODE" -eq 0
  expect "[$results] it pushes nothing" test -z "$(git -C "$ROOT/origin.git" for-each-ref)"
  expect "[$results] the issue offers nothing to merge" not_printed "$ROOT/body" "open the pull request"
  expect "[$results] and says vetting failed" printed "$ROOT/body" "vetting it failed"
done

echo "report-dawgs.sh, a version vetted before"
BRANCH_EXISTS=1 run_report success success success FAKE_ISSUES='[{"number":4,"title":"dawgs v1.0.3 (BloodHound v9.11.2)"}]'
expect "it succeeds" test "$CODE" -eq 0
expect "it leaves the branch as it was" bash -c '! grep -q "v1.0.3" <<< "$1"' _ "$(pushed)"
expect "it comments on the issue instead of filing another" logged '^gh issue comment 4 '
expect "and files none" not_logged '^gh issue create'

echo "report-dawgs.sh, a version reported when an older BloodHound release was the newest to ship it"
run_report failure success success FAKE_ISSUES='[{"number":9,"title":"dawgs v1.0.30 (BloodHound v9.12.0)"},{"number":4,"title":"dawgs v1.0.3 (BloodHound v9.11.0)"}]'
expect "it comments on that issue" logged '^gh issue comment 4 '
expect "and files none" not_logged '^gh issue create'

echo "report-dawgs.sh, a long report"
long="$(head -c 49000 /dev/zero | tr '\0' x)"
run_report success success success REPORT="$long"
expect "it is quoted whole" printed "$ROOT/body" "^$long\$"
expect "and nothing is said about a cut, which the workflow makes and marks" not_printed "$ROOT/body" "[Cc]ut short"

if [ "$failures" -ne 0 ]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "all checks passed"
