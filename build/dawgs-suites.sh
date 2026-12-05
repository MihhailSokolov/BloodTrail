#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Runs the unit and integration suites against every dawgs version the supported
# upstream releases resolve to, other than the one this repository is built
# against (which ci.yml's test job already covers).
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
# run against. build-image.sh --dawgs-only fails here, and so does this script,
# for a release that resolves a dawgs that is neither go.mod's nor listed in that
# script's dawgs_tested_versions (a new upstream release pinning a dawgs nobody
# has tried), or whose resolved dawgs differs from its own pin without being
# listed in dawgs_shift_reason. What it accepts, it runs the suites against.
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
  local tags="$1" fd="$2" tag_list
  # Anything but a non-empty JSON array of tag strings would loop zero times below
  # and pass without having checked a single release.
  if ! tag_list="$(printf '%s' "$tags" | jq -er 'if type == "array" and length > 0 and all(.[]; type == "string" and length > 0) then .[] else error("not a non-empty array of tag strings") end' 2>&1)"; then
    echo "error: the argument must be a non-empty JSON array of upstream tags, like build/upstream-tags.sh prints, got: $tags" >&2
    echo "$tag_list" >&2
    exit 2
  fi

  local own
  # Explicit `|| exit`: errexit does not reach inside a command substitution, and
  # this function runs inside one (and bash 3.2 has no inherit_errexit).
  own="$(go list -m -f '{{.Version}}' "$DAWGS")" || exit 1
  echo "==> this repository is built against dawgs $own" >&"$fd"

  # What each supported release resolves to, and the distinct versions other than own.
  local extra=() tag resolved v seen
  for tag in $tag_list; do
    resolved="$(./build/build-image.sh "$tag" --dawgs-only)" || exit 1
    echo "==> $tag resolves dawgs $resolved" >&"$fd"
    if [[ "$resolved" != "$own" ]]; then
      seen=""
      for v in ${extra[@]+"${extra[@]}"}; do [[ "$v" == "$resolved" ]] && seen=1; done
      [[ -n "$seen" ]] || extra+=("$resolved")
    fi
  done
  if [[ ${#extra[@]} -eq 0 ]]; then
    echo "==> every supported release resolves dawgs $own; the test job's suites already cover it" >&"$fd"
    echo '[]'
  else
    printf '%s\n' "${extra[@]}" | jq -R . | jq -sc . || exit 1
  fi
}

# run_suites VERSION runs both suites against dawgs VERSION and restores go.mod
# and go.sum on the way out.
run_suites() {
  local version="$1"
  trap 'git checkout -- go.mod go.sum' EXIT
  echo "==> the unit and integration suites against dawgs $version"
  go get "$DAWGS@$version"
  go test -race ./...
  # go test's default -timeout, 10 minutes per package, is too close: on a CI
  # leg internal/engine's integration suite takes up to 9.5 minutes against
  # dawgs v1.0.x. A hung test still trips 20 minutes before the leg's own
  # 30-minute bound, so its goroutines are printed rather than lost to the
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
    trap 'git checkout -- go.mod go.sum' EXIT
    for version in $versions; do
      run_suites "$version"
    done
    echo "==> the suites pass against dawgs $versions"
    ;;
esac
