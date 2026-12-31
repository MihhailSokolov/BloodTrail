#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Runs the unit and integration suites against every dawgs version the supported
# upstream releases resolve to, other than the one this repository is built
# against (which ci.yml's test and integration jobs already cover).
#
#   build/dawgs-suites.sh --list '["v9.6.0","v9.7.0","v9.7.1"]'   (build/upstream-tags.sh's output)
#       prints the distinct resolved versions other than go.mod's as a compact JSON
#       array, like ["v0.9.3","v0.8.1"], or [] when there are none; progress goes
#       to stderr. CI's dawgs-versions job runs this.
#   build/dawgs-suites.sh --dawgs v0.9.3
#       runs both suites against exactly that version. CI runs one matrix leg per
#       version from the list.
#   build/dawgs-suites.sh '["v9.6.0","v9.7.0","v9.7.1"]'
#       for local use: --list, then --dawgs for each version it prints.
#
# An image ships whatever dawgs build/build-image.sh resolves for its upstream
# release: upstream's own pin, or the driver's when that is higher. v9.7.1 pins
# v0.8.1 while go.mod says v0.8.0, so its image shipped a dawgs no suite had ever
# run against. --list covers every vetted version (build/upstream-status.sh,
# internal/engine/dialect/versions.txt) and names, as a warning, any release it
# leaves out because its dawgs is not vetted yet; no image is built for that one
# either, and .github/workflows/vet-dawgs.yml runs --dawgs against it. A release
# that cannot be resolved, or whose dawgs differs from its own pin without being
# listed in build-image.sh's dawgs_shift_reason, fails this script.
#
# Needs jq and Go, network access to GitHub and the Go module proxy, and
# BLOODTRAIL_TEST_PG for the integration suite. It edits go.mod and go.sum while
# it runs and restores them on the way out.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
DAWGS="github.com/specterops/dawgs"
USAGE="usage: build/dawgs-suites.sh [--list] '<JSON array of upstream tags>' | --dawgs <version>"

# resolve_list TAGS PROGRESS_FD prints the distinct resolved versions other than
# go.mod's as a compact JSON array on stdout; the progress lines go to PROGRESS_FD.
resolve_list() {
  local tags="$1" fd="$2" status own left versions
  # Explicit `|| exit`: errexit does not reach inside a command substitution, and
  # this function runs inside one (and bash 3.2 has no inherit_errexit).
  own="$(go list -m -f '{{.Version}}' "$DAWGS")" || exit 1
  echo "==> this repository is built against dawgs $own" >&"$fd"
  # Any failure, a single unresolved release included: the job this feeds has to
  # cover every release or be red.
  status="$(./build/upstream-status.sh "$tags")" || exit 1

  # A release on a dawgs nobody has vetted gets no image (build-image.sh refuses
  # it), and vet-dawgs.yml runs these suites against it. Failing here as well
  # turned every open pull request red whenever BloodHound released.
  left="$(jq -r '.[] | select(.status == "unvetted") | "\(.upstream) (dawgs \(.dawgs))"' <<< "$status")" || exit 1
  if [[ -n "$left" ]]; then
    echo "${GITHUB_ACTIONS:+::warning::}not covered, on a dawgs the suites have not been vetted against: ${left//$'\n'/, }" >&"$fd"
  fi

  versions="$(jq -c --arg own "$own" '[.[] | select(.status == "vetted" and .dawgs != $own).dawgs] | reduce .[] as $v ([]; if index([$v]) then . else . + [$v] end)' <<< "$status")" || exit 1
  if [[ "$versions" == "[]" ]]; then
    echo "==> every supported release on a vetted dawgs resolves $own; the test job's suites already cover it" >&"$fd"
  fi
  echo "$versions"
}

# run_suites VERSION runs both suites against dawgs VERSION and restores go.mod
# and go.sum on the way out. Without a database the integration tests skip
# themselves, and the suite passes without having run.
run_suites() {
  local version="$1"
  : "${BLOODTRAIL_TEST_PG:?set it to the DSN of a scratch PostgreSQL; the integration suite skips every test without one}"
  if ! git diff --quiet -- go.mod go.sum; then
    echo "error: go.mod or go.sum has uncommitted changes, which restoring them afterwards would lose; commit or stash them first" >&2
    exit 1
  fi
  trap 'git checkout -- go.mod go.sum' EXIT
  echo "==> the unit and integration suites against dawgs $version"
  go get "$DAWGS@$version"
  go test -race ./...
  # go test's default -timeout, 10 minutes per package, is too short: on a CI
  # leg internal/engine's integration suite takes up to 11 minutes against
  # dawgs v1.0.x. A hung test there still trips 20 minutes before the leg's own
  # 45-minute bound, so its goroutines are printed rather than lost to the
  # job being cancelled.
  go test -race -tags integration -count=1 -p 1 -timeout 20m ./...
  git checkout -- go.mod go.sum
}

case "${1:-}" in
  --list)
    resolve_list "${2:?$USAGE}" 2
    ;;
  --dawgs)
    run_suites "${2:?$USAGE}"
    ;;
  -*)
    echo "$USAGE" >&2
    exit 2
    ;;
  *)
    exec 3>&1   # progress to the real stdout while the array is captured
    list="$(resolve_list "${1:?$USAGE}" 3)"
    versions="$(printf '%s' "$list" | jq -r '.[]')"
    if [[ -z "$versions" ]]; then exit 0; fi
    for version in $versions; do
      run_suites "$version"
    done
    echo "==> the suites pass against dawgs $versions"
    ;;
esac
