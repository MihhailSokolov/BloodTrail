#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Tests for the GitHub Actions workflows in .github/workflows: the shell steps
# that matter most are pulled out of the YAML and run here, under the shell
# GitHub would run them with, against stand-ins for the scripts they call; and
# every third-party action is checked to be pinned to a full commit SHA.
#
#   build/test-workflows.sh
#
# WORKFLOWS=dir tests another copy of the workflow directory.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
WORKFLOWS="${WORKFLOWS:-$HERE/../.github/workflows}"
failures=0
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

ok() { echo "  ok   $1"; }
bad() { echo "  FAIL $1"; failures=$((failures + 1)); }
# expect DESCRIPTION CONDITION...: a passing command is a passing check.
expect() { local what="$1"; shift; if "$@"; then ok "$what"; else bad "$what"; fi; }
printed() { grep -q -- "$2" "$1"; }             # file $1 contains $2

# step_field FILE MATCH FIELD prints the value of FIELD (run or shell) of the
# first step in FILE whose "- " line contains MATCH: a block scalar's lines
# with their common indentation taken off, or an inline value as it is.
step_field() {
  awk -v match_="$2" -v field="$3" '
    function indent(s) { match(s, /^ */); return RLENGTH }
    !found { if (index($0, match_) && $0 ~ /^ *- /) { found = 1; step = indent($0) } ; next }
    done { next }
    {
      if (inblock) {
        if ($0 ~ /^ *$/) { print ""; next }
        if (indent($0) > key) { if (!block) block = indent($0); print substr($0, block + 1); next }
        inblock = 0; done = 1; next
      }
      if ($0 !~ /^ *$/ && indent($0) <= step) { done = 1; next }
      line = $0; sub(/^ */, "", line)
      if (index(line, field ":") == 1) {
        value = substr(line, length(field) + 2); sub(/^ */, "", value)
        if (value ~ /^\|/) { inblock = 1; key = indent($0); next }
        print value; done = 1
      }
    }' "$1"
}

# run_step FILE MATCH [NAME=value...] runs the step's script the way GitHub
# does on Linux -- `bash -e {0}` with no shell given, `bash --noprofile
# --norc -eo pipefail {0}` for `shell: bash` -- from $WORK with the
# environment given, GITHUB_OUTPUT set to $WORK/output. It leaves CODE and
# $WORK/out, $WORK/err.
run_step() {
  local file="$1" match="$2"; shift 2
  local script shell
  script="$(step_field "$file" "$match" run)"
  shell="$(step_field "$file" "$match" shell)"
  if [ -z "$script" ]; then
    CODE=127; echo "no run: found for the step matching '$match' in $file" > "$WORK/err"; return
  fi
  printf '%s\n' "$script" > "$WORK/step.sh"
  : > "$WORK/output"
  local -a sh=(bash -e)
  case "$shell" in
    "") ;;
    bash) sh=(bash --noprofile --norc -eo pipefail) ;;
    *) CODE=127; echo "unexpected shell: $shell" > "$WORK/err"; return ;;
  esac
  ( cd "$WORK" && env PATH="$WORK/bin:$PATH" GITHUB_OUTPUT="$WORK/output" "$@" "${sh[@]}" "$WORK/step.sh" > "$WORK/out" 2> "$WORK/err" )
  CODE=$?
}

# new_work [upstream-tags.sh body] makes a fresh $WORK holding a stand-in
# build/upstream-tags.sh, which fails like an unauthenticated gh by default,
# and a docker on the step's PATH that finds no image and reaches nothing.
new_work() {
  WORK="$(mktemp -d "$tmp/work.XXXXXX")"
  mkdir -p "$WORK/build" "$WORK/bin"
  printf '#!/bin/sh
echo "docker $*" >> "$(dirname "$0")/../docker.log"
exit 1
' > "$WORK/bin/docker"
  chmod +x "$WORK/bin/docker"
  printf '#!/bin/sh\n%s\n' "${1:-echo 'no stable upstream release at or above v9.6.0 (is gh authenticated?)' >&2; exit 1}" > "$WORK/build/upstream-tags.sh"
  chmod +x "$WORK/build/upstream-tags.sh"
}

# The steps that hand build/upstream-tags.sh's list to a job matrix. Each must
# fail when the script fails: an empty list there used to surface only as a
# later job's fromJson('') error, or not at all.
for step in "ci.yml:- id: list" "release.yml:- id: list" "e2e.yml:- id: pick" "image.yml:- id: pick"; do
  file="${step%%:*}"; match="${step#*:}"
  echo "$file, the step listing the supported upstream releases"
  new_work
  run_step "$WORKFLOWS/$file" "$match" UPSTREAM_TAG=
  expect "it fails when build/upstream-tags.sh fails" test "$CODE" -ne 0
  expect "it hands no list on" bash -c '! grep -q "^tags=" "$1"' _ "$WORK/output"
  new_work "echo '[\"v9.6.0\",\"v9.7.0\",\"v9.10.1\"]'"
  run_step "$WORKFLOWS/$file" "$match" UPSTREAM_TAG=
  expect "it succeeds when the script does" test "$CODE" -eq 0
  expect "it hands the list on" printed "$WORK/output" '^tags=\["v9\.'
done
echo "e2e.yml, the releases the end-to-end test runs"
new_work "echo '[\"v9.6.0\",\"v9.7.0\",\"v9.10.1\"]'"
run_step "$WORKFLOWS/e2e.yml" "- id: pick"
# (jq's unique sorts them, as text.)
expect "the oldest and the newest" printed "$WORK/output" '^tags=\["v9.10.1","v9.6.0"\]$'

# image.yml stamps the images it builds with a driver version. A release must
# stamp the tag it was triggered by: `git describe` names the nearest
# annotated tag, so with an annotated release candidate and a lightweight
# final tag on one commit it named the candidate, the images came out as
# <upstream>-bt0.3.0-rc.1, and release.yml's pull check for <upstream>-bt0.3.0
# blocked the release.
echo "image.yml, the version a build stamps"
new_work
git -C "$WORK" init -q
git -C "$WORK" -c user.email=t@example.invalid -c user.name=t commit -q --allow-empty -m release
git -C "$WORK" -c user.email=t@example.invalid -c user.name=t tag -a v0.3.0-rc.1 -m rc
git -C "$WORK" tag v0.3.0
printf '#!/bin/sh\nprintf "%%s\\n" "$@" > "$(dirname "$0")/../args"\n' > "$WORK/build/build-image.sh"
chmod +x "$WORK/build/build-image.sh"
run_step "$WORKFLOWS/image.yml" "- name: Build and push" UPSTREAM_TAG=v9.10.1 DRIVER_VERSION=v0.3.0
expect "it runs" test "$CODE" -eq 0
expect "a release build stamps the version it is given" test "$(sed -n 2p "$WORK/args" 2> /dev/null)" = v0.3.0
run_step "$WORKFLOWS/image.yml" "- name: Build and push" UPSTREAM_TAG=v9.10.1 DRIVER_VERSION=
expect "a build given none (the weekly one) stamps what git describe says" test "$(sed -n 2p "$WORK/args" 2> /dev/null)" = v0.3.0-rc.1
expect "image.yml takes driver_version from a calling workflow" \
  bash -c 'awk "/^  workflow_call:/,/^  schedule:/" "$1" | grep -q "driver_version:"' _ "$WORKFLOWS/image.yml"
# A hand rebuild of a release's images has to be able to stamp the release's
# tag too; left empty, it takes what git describe says, as before.
expect "image.yml takes an optional driver_version when run by hand" \
  bash -c 'awk "/^  workflow_dispatch:/,/^  workflow_call:/" "$1" | grep "driver_version:" | grep -q "required: false"' _ "$WORKFLOWS/image.yml"
expect "the build step reads it" printed "$WORKFLOWS/image.yml" 'DRIVER_VERSION: \${{ inputs.driver_version }}'
expect "release.yml passes the tag it runs for" printed "$WORKFLOWS/release.yml" 'driver_version: \${{ github.ref_name }}'

# A third-party action named by a tag runs whatever the tag points to when
# the job runs, with the job's token -- in release.yml, one that can publish
# a release and push images. Each is pinned to a full commit SHA, with the
# release it is noted in a comment, and goreleaser to an exact version.
echo "every third-party action is pinned to a commit"
uses="$(grep -h -E '^[[:space:]]*(- )?uses:' "$WORKFLOWS"/*.yml | sed -E 's/^[[:space:]]*(- )?uses:[[:space:]]*//')"
expect "the workflows were read" test -n "$uses"
while IFS= read -r use; do
  case "$use" in
    ./*) continue ;;   # a workflow of this repository
  esac
  expect "$use" bash -c '[[ "$1" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}\ \#\ v[0-9]+\.[0-9]+\.[0-9]+$ ]]' _ "$use"
done <<< "$uses"
goreleaser="$(awk '/goreleaser\/goreleaser-action@/ { on = 1; next } on && /^[[:space:]]*- / { on = 0 } on' "$WORKFLOWS/release.yml" |
  sed -nE 's/^[[:space:]]*version:[[:space:]]*"?([^"]*)"?[[:space:]]*$/\1/p')"
expect "goreleaser is an exact version ($goreleaser)" bash -c '[[ "$1" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]' _ "$goreleaser"

if [ "$failures" -ne 0 ]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "all checks passed"
