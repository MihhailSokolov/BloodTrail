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
# environment given, GITHUB_OUTPUT set to $WORK/output and GITHUB_STEP_SUMMARY
# to $WORK/summary. It leaves CODE and $WORK/out, $WORK/err.
run_step() {
  local file="$1" match="$2"; shift 2
  local script shell
  script="$(step_field "$file" "$match" run)"
  shell="$(step_field "$file" "$match" shell)"
  if [ -z "$script" ]; then
    CODE=127; echo "no run: found for the step matching '$match' in $file" > "$WORK/err"; return
  fi
  printf '%s\n' "$script" > "$WORK/step.sh"
  : > "$WORK/output"; : > "$WORK/summary"
  local -a sh=(bash -e)
  case "$shell" in
    "") ;;
    bash) sh=(bash --noprofile --norc -eo pipefail) ;;
    *) CODE=127; echo "unexpected shell: $shell" > "$WORK/err"; return ;;
  esac
  ( cd "$WORK" && env PATH="$WORK/bin:$PATH" GITHUB_OUTPUT="$WORK/output" GITHUB_STEP_SUMMARY="$WORK/summary" "$@" "${sh[@]}" "$WORK/step.sh" > "$WORK/out" 2> "$WORK/err" )
  CODE=$?
}

# new_work [upstream-tags.sh body] makes a fresh $WORK holding a stand-in
# build/upstream-tags.sh, which fails like an unauthenticated gh by default,
# the real build/upstream-status.sh over a stand-in build/build-image.sh, and a
# docker on the step's PATH that finds no image and reaches nothing.
new_work() {
  WORK="$(mktemp -d "$tmp/work.XXXXXX")"
  mkdir -p "$WORK/build" "$WORK/bin"
  printf '#!/bin/sh
echo "docker $*" >> "$(dirname "$0")/../docker.log"
exit 1
' > "$WORK/bin/docker"
  chmod +x "$WORK/bin/docker"
  printf '#!/bin/sh\n%s\n' "${1:-echo 'no stable upstream release at or above v9.6.0 (is gh authenticated?)' >&2; exit 1}" > "$WORK/build/upstream-tags.sh"
  cp "$HERE/upstream-status.sh" "$WORK/build/upstream-status.sh"
  # Every release is on a vetted dawgs but v9.99.x and v9.100.x, and the patch no
  # longer applies to v9.98.x.
  printf '%s\n' '#!/bin/sh' 'case "$1" in' \
    '  v9.98.*) echo "error: patch failed: util.go:22" >&2; exit 1 ;;' \
    '  v9.99.*) echo "unvetted v0.99.0" ;;' \
    '  v9.100.*) echo "unvetted v0.100.0" ;;' \
    '  *) echo "vetted v1.0.2" ;;' \
    'esac' > "$WORK/build/build-image.sh"
  chmod +x "$WORK/build/upstream-tags.sh" "$WORK/build/upstream-status.sh" "$WORK/build/build-image.sh"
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

new_work "echo '[\"v9.6.0\",\"v9.10.1\",\"v9.99.0\"]'"
run_step "$WORKFLOWS/e2e.yml" "- id: pick"
expect "the newest one whose dawgs is vetted, when a newer one's is not" printed "$WORK/output" '^tags=\["v9.10.1","v9.6.0"\]$'
new_work "echo '[\"v9.99.0\"]'"
run_step "$WORKFLOWS/e2e.yml" "- id: pick"
expect "no release to test is a failure" test "$CODE" -ne 0
# One that cannot be resolved gets a leg, which fails on it, and takes no other
# release's away.
new_work "echo '[\"v9.6.0\",\"v9.98.0\",\"v9.10.1\",\"v9.99.0\"]'"
run_step "$WORKFLOWS/e2e.yml" "- id: pick"
expect "and one that cannot be resolved" test "$CODE:$(cat "$WORK/output")" = '0:tags=["v9.10.1","v9.6.0","v9.98.0"]'
new_work "echo '[\"v9.98.0\",\"v9.98.1\"]'"
run_step "$WORKFLOWS/e2e.yml" "- id: pick"
expect "none that can be resolved is a failure" test "$CODE" -ne 0
expect "with the reason" printed "$WORK/err" "patch failed: util.go:22"
new_work "echo '[\"v9.98.0\",\"v9.99.0\"]'"
run_step "$WORKFLOWS/e2e.yml" "- id: pick"
expect "none that is vetted is a failure, whatever cannot be resolved" test "$CODE" -ne 0

# A BloodHound release on a dawgs nobody has vetted used to fail the weekly run
# every week until someone listed the version by hand.
echo "image.yml, the releases the weekly run builds"
new_work "echo '[\"v9.10.1\",\"v9.99.0\",\"v9.99.1\"]'"
run_step "$WORKFLOWS/image.yml" "- id: pick" UPSTREAM_TAG=
expect "one on an unvetted dawgs does not fail it" test "$CODE" -eq 0
expect "and is not built" printed "$WORK/output" '^tags=\["v9.10.1"\]$'
expect "but is named in a warning" printed "$WORK/out" '^::warning::.*: v9.99.0 (dawgs v0.99.0), v9.99.1 (dawgs v0.99.0)$'
run_step "$WORKFLOWS/image.yml" "- id: pick" UPSTREAM_TAG=v9.99.0
expect "one asked for by name is not filtered (build-image.sh refuses it, and a release with it)" printed "$WORK/output" '^tags=\["v9.99.0"\]$'
# One that cannot be resolved is built, which fails, rather than keep the others
# from being built.
new_work "echo '[\"v9.10.1\",\"v9.98.0\",\"v9.99.0\"]'"
run_step "$WORKFLOWS/image.yml" "- id: pick" UPSTREAM_TAG=
expect "one that cannot be resolved keeps its leg, and the others theirs" test "$CODE:$(cat "$WORK/output")" = '0:tags=["v9.10.1","v9.98.0"]'
expect "the reason is in the log" printed "$WORK/err" "patch failed: util.go:22"
expect "it is not called unvetted" bash -c '! grep "^::warning::" "$1" | grep -q "v9\.98"' _ "$WORK/out"
new_work "echo '[\"v9.98.0\"]'"
run_step "$WORKFLOWS/image.yml" "- id: pick" UPSTREAM_TAG=
expect "none that can be resolved is a failure" test "$CODE" -ne 0
expect "which hands no list on" test ! -s "$WORK/output"
expect "image.yml runs when a dawgs version is listed on main" \
  bash -c 'awk "/^  push:/,/^permissions:/" "$1" | grep -qF "paths: [internal/engine/dialect/versions.txt]"' _ "$WORKFLOWS/image.yml"

# vet-dawgs.yml, the version it picks, in a repository with an origin. Its gh
# lists $FAKE_ISSUES.
echo "vet-dawgs.yml, the dawgs version to vet"
new_vet_work() {
  new_work "echo '${1:-}'"
  printf '#!/bin/sh\necho "gh $*" >> "$(dirname "$0")/../gh.log"\nprintf "%%s\\n" "$FAKE_ISSUES"\n' > "$WORK/bin/gh"
  chmod +x "$WORK/bin/gh"
  mkdir -p "$WORK/internal/engine/dialect"
  printf '# v0.99.0 is only named here.\nv1.0.2 v1\n' > "$WORK/internal/engine/dialect/versions.txt"
  git init -q --bare "$WORK/origin.git"
  git -C "$WORK" init -q
  git -C "$WORK" -c user.email=t@example.invalid -c user.name=t commit -q --allow-empty -m start
  git -C "$WORK" remote add origin "$WORK/origin.git"
}
# propose VERSION pushes the branch report-dawgs.sh pushes for a version that passed.
propose() { git -C "$WORK" push -q origin "HEAD:refs/heads/vet/dawgs-$1"; }
vet() { run_step "$WORKFLOWS/vet-dawgs.yml" "- id: pick" GITHUB_REPOSITORY=o/r "$@"; }
new_vet_work '["v9.10.1","v9.99.0","v9.99.1"]'
vet DAWGS= FAKE_ISSUES='[]'
expect "it finds the unvetted one" printed "$WORK/output" '^dawgs=v0.99.0$'
expect "with the newest release that ships it" printed "$WORK/output" '^upstream=v9.99.1$'
expect "it counts only its own issues as reports" printed "$WORK/gh.log" '--app github-actions --state all'
vet DAWGS= FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"}]'
expect "one already reported is not vetted again" test "$CODE:$(cat "$WORK/output")" = "0:dawgs=
upstream="
vet DAWGS= FAKE_ISSUES='[{"title":"dawgs v0.99.01 (BloodHound v9.99.0)"}]'
expect "a longer version is another version" printed "$WORK/output" '^dawgs=v0.99.0$'
vet DAWGS=v0.99.0 FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"}]'
expect "unless it is asked for by name" printed "$WORK/output" '^dawgs=v0.99.0$'
vet DAWGS=v0.98.0 FAKE_ISSUES='[]'
expect "a name no release ships is a failure" test "$CODE" -ne 0
new_vet_work '["v9.10.1"]'
vet DAWGS= FAKE_ISSUES='[]'
expect "with nothing unvetted it picks nothing" test "$CODE:$(cat "$WORK/output")" = "0:dawgs=
upstream="
new_vet_work '["v9.98.0","v9.99.0"]'
vet DAWGS= FAKE_ISSUES='[]'
expect "a release that cannot be resolved does not keep it from the others" printed "$WORK/output" '^dawgs=v0.99.0$'
expect "and is named in a warning" printed "$WORK/out" '^::warning::.*: v9.98.0$'
new_vet_work '["v9.98.0"]'
vet DAWGS= FAKE_ISSUES='[]'
expect "with no release resolved it fails" test "$CODE" -ne 0

echo "vet-dawgs.yml, one version at a time"
new_vet_work '["v9.10.1","v9.99.0","v9.100.0"]'
propose v0.99.0
vet DAWGS= FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"}]'
expect "while a version's branch waits, the next one does too" test "$CODE:$(cat "$WORK/output")" = "0:dawgs=
upstream="
expect "the summary names the version that waits" printed "$WORK/summary" 'dawgs v0.100.0 (BloodHound v9.100.0)'
expect "and the branch it waits for" printed "$WORK/summary" 'vet/dawgs-v0.99.0'
vet DAWGS=v0.100.0 FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"}]'
expect "one asked for by name does not wait" printed "$WORK/output" '^dawgs=v0.100.0$'
vet DAWGS= FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"},{"title":"dawgs v0.100.0 (BloodHound v9.100.0)"}]'
expect "with nothing else to vet there is nothing to say" test "$CODE:$(cat "$WORK/summary")" = "0:"
vet DAWGS= FAKE_ISSUES='[]'
expect "a branch without its issue does not hold up its own version" printed "$WORK/output" '^dawgs=v0.99.0$'
cp "$WORK/internal/engine/dialect/versions.txt" "$WORK/before"
printf 'v0.99.0 legacy\n' >> "$WORK/internal/engine/dialect/versions.txt"
vet DAWGS= FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"}]'
expect "once it is merged the next one goes, though the branch is still there" printed "$WORK/output" '^dawgs=v0.100.0$'
cp "$WORK/before" "$WORK/internal/engine/dialect/versions.txt"
git -C "$WORK" push -q origin --delete vet/dawgs-v0.99.0
vet DAWGS= FAKE_ISSUES='[{"title":"dawgs v0.99.0 (BloodHound v9.99.0)"}]'
expect "once it is deleted too, and the version turned down is not vetted again" printed "$WORK/output" '^dawgs=v0.100.0$'
git -C "$WORK" remote set-url origin "$WORK/nowhere.git"
vet DAWGS= FAKE_ISSUES='[]'
expect "it fails when it cannot list the branches" test "$CODE" -ne 0

# The report can be megabytes long. What cannot be shown has to be said to be missing.
echo "vet-dawgs.yml, the translation report"
new_work
cat > "$WORK/build/dawgs-diff.sh" <<'STAND_IN'
#!/bin/sh
echo "### dawgs v0.9.3 to $1"
awk -v n="$QUERIES" 'BEGIN { for (i = 1; i <= n; i++) printf "```diff\n- old é %d\n+ new é %d\n```\n", i, i }'
STAND_IN
chmod +x "$WORK/build/dawgs-diff.sh"
diff_step() { run_step "$WORKFLOWS/vet-dawgs.yml" "- id: diff" DAWGS=v0.99.0 RUN_URL=https://example.invalid/run/1 "$@"; }
handed_on() { sed -e 1d -e '$d' "$WORK/output"; }   # the report output, without its delimiters
fences() { grep -c '^```' "$1"; }
diff_step QUERIES=3
expect "a short one is shown whole" cmp -s "$WORK/report.md" "$WORK/summary"
expect "and handed on whole" test "$(handed_on)" = "$(cat "$WORK/report.md")"
diff_step QUERIES=40000
expect "a long one is written whole" test "$(fences "$WORK/report.md")" -eq 80000
handed_on > "$WORK/handed"
for part in "summary:the summary:1048576" "handed:what the issue gets:60000"; do
  file="$WORK/${part%%:*}"; what="${part#*:}"; what="${what%:*}"
  expect "$what fits" test "$(wc -c < "$file")" -le "${part##*:}"
  expect "$what holds most of what fits" test "$(wc -c < "$file")" -ge $((${part##*:} * 3 / 4))
  expect "$what closes its last code block" test "$(($(fences "$file") % 2))" -eq 0
  lines=$(($(wc -l < "$file") - 3))   # less a closing fence, an empty line and the last one
  expect "$what holds the report's first $lines lines, whole" cmp -s <(head -n "$lines" "$file") <(head -n "$lines" "$WORK/report.md")
  expect "$what ends in where the rest is" bash -c 'tail -n 1 "$1" | grep -q "dawgs-diff-v0.99.0.*(https://example.invalid/run/1)"' _ "$file"
done
printf '#!/bin/sh\necho partial\nexit 1\n' > "$WORK/build/dawgs-diff.sh"
diff_step
expect "it fails when build/dawgs-diff.sh does" test "$CODE:$(cat "$WORK/output")" = "1:"

# The suites run on a go.mod that is put back afterwards, from git: edits that
# are not committed would go with it.
echo "build/dawgs-suites.sh, with go.mod edited"
new_work
mkdir -p "$WORK/internal/engine/dialect"
cp "$HERE/dawgs-suites.sh" "$WORK/build/dawgs-suites.sh"
printf 'module example.invalid/x\n' > "$WORK/go.mod"; : > "$WORK/go.sum"
printf 'v0.99.0 legacy\n' > "$WORK/internal/engine/dialect/versions.txt"
printf '#!/bin/sh\necho "go $*" >> "$(dirname "$0")/../go.log"\n' > "$WORK/bin/go"; chmod +x "$WORK/bin/go"
git -C "$WORK" init -q
git -C "$WORK" -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false add go.mod go.sum build internal
git -C "$WORK" -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false commit -qm x
suites() { CODE=0; (cd "$WORK" && PATH="$WORK/bin:$PATH" BLOODTRAIL_TEST_PG=unused ./build/dawgs-suites.sh --dawgs v0.99.0) > "$WORK/out" 2> "$WORK/err" || CODE=$?; }
suites
expect "it runs with a clean go.mod" bash -c 'test "$1" -eq 0 && grep -q "go test" "$2"' _ "$CODE" "$WORK/go.log"
rm -f "$WORK/go.log"; echo '// mine' >> "$WORK/go.mod"
suites
expect "it stops when go.mod has uncommitted edits" test "$CODE" -ne 0
expect "and runs nothing" test ! -e "$WORK/go.log"
expect "and leaves the edits alone" grep -q mine "$WORK/go.mod"

# The report's list of changed files, from the script's own diff command. One
# version's directory can be a prefix of the other's: @v1.0.1 and @v1.0.10.
echo "build/dawgs-diff.sh, the files that changed"
old_dir="$WORK/dawgs@v1.0.1" new_dir="$WORK/dawgs@v1.0.10"
mkdir -p "$old_dir/sub" "$new_dir/sub"
echo 1 > "$old_dir/same.go"; echo 1 > "$new_dir/same.go"
echo 1 > "$old_dir/edited.go"; echo 2 > "$new_dir/edited.go"
touch "$old_dir/gone.go" "$old_dir/sub/gone.go" "$new_dir/new.go" "$new_dir/sub/new.go"
changed=""
eval "$(awk '/^changed=/ { on = 1 } on { print } on && /\)"$/ { exit }' "$HERE/dawgs-diff.sh")"
expect "names what was added, removed and changed" \
  test "$(sort <<< "$changed" | tr '\n' ',')" = "added /new.go,added sub/new.go,changed edited.go,removed /gone.go,removed sub/gone.go,"
expect "the whole report is kept with the run" bash -c 'grep -A3 "uses: actions/upload-artifact" "$1" | grep -F "dawgs-diff-\${{ needs.find.outputs.dawgs }}" | grep -qF "path: report.md"' _ "$WORKFLOWS/vet-dawgs.yml"

# The branch ruleset requires the gates, so a job that is missing from its gate's
# needs can fail without holding up a merge.
echo "ci.yml and e2e.yml, the merge gates"
for gate in "ci.yml:ci-ok" "e2e.yml:e2e-ok"; do
  file="${gate%%:*}"; name="${gate#*:}"
  jobs="$(awk '/^jobs:/ { on = 1; next } on && /^  [a-z0-9-]+:$/ { sub(/:$/, "", $1); print $1 }' "$WORKFLOWS/$file" | grep -vx "$name" | sort)"
  needs="$(awk -v job="  $name:" '$0 == job { on = 1; next } on && $1 == "needs:" { gsub(/^.*\[|\].*$|,/, " "); print; exit }' "$WORKFLOWS/$file" | xargs -n1 | sort)"
  expect "$name needs every other job of $file" test -n "$jobs" -a "$jobs" = "$needs"
done

# A job that runs into its own bound is cancelled; a step that runs into its bound
# fails, and the report is filed.
echo "vet-dawgs.yml, a hang fails a step before it cancels the job"
for step in "suites:./build/dawgs-suites.sh" "e2e:./build/e2e.sh" "diff:id: diff"; do
  job="${step%%:*}"
  whole="$(awk -v job="  $job:" '$0 == job { on = 1; next } on && $1 == "timeout-minutes:" { print $2; exit }' "$WORKFLOWS/vet-dawgs.yml")"
  part="$(step_field "$WORKFLOWS/vet-dawgs.yml" "${step#*:}" timeout-minutes)"
  expect "$job: the step's ${part:-(none)} minutes are under the job's $whole" test "${part:-999}" -lt "$whole"
done

echo "vet-dawgs.yml, what can fail and who can write"
new_vet_work; printf '#!/bin/sh\nexit 1\n' > "$WORK/build/upstream-tags.sh"
vet DAWGS= FAKE_ISSUES='[]'
expect "it fails when build/upstream-tags.sh fails" test "$CODE" -ne 0
# The write token goes to one job. release.yml calls image.yml with less, and a
# called workflow that asks for more than its caller has does not start at all.
expect "only the report job can write" test "$(grep -c ': write$' "$WORKFLOWS/vet-dawgs.yml")" -eq 2
expect "and image.yml asks for no more than release.yml grants it" test "$(grep ': write$' "$WORKFLOWS/image.yml" | tr -d ' ')" = "packages:write"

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
# Left to itself, goreleaser takes the first of the commit's tags by version,
# which puts a release candidate before the release made from the same commit.
expect "and goreleaser releases that same tag" \
  bash -c 'awk "/goreleaser\/goreleaser-action@/ { on = 1; next } on && /^[[:space:]]*- / { on = 0 } on" "$1" | grep -qxF "          GORELEASER_CURRENT_TAG: \${{ github.ref_name }}"' _ "$WORKFLOWS/release.yml"
# What the checklist has someone run by hand must stamp the same version.
expect "the release checklist's hand build names the release's version" \
  bash -c 'tr "\n" " " < "$1" | grep -qE "gh workflow run image.yml --ref vX.Y.Z -f upstream_tag=v[0-9.]+ +-f driver_version=vX.Y.Z"' _ "$HERE/README.md"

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
