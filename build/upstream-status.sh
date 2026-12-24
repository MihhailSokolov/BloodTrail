#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Which dawgs the image of each BloodHound release would ship, and whether the
# suites have been run against it.
#
#   build/upstream-status.sh '["v9.6.0","v9.7.0"]'   (build/upstream-tags.sh's output)
#
# prints a compact JSON array in the order given, like
#
#   [{"upstream":"v9.6.0","dawgs":"v0.8.0","status":"vetted"},{"upstream":"v9.99.0","dawgs":"v0.99.0","status":"unvetted"}]
#
# A release whose dawgs is not vetted is upstream's news, not a fault in the
# change being tested, so it is reported here and the workflows decide: ci.yml,
# e2e.yml and image.yml go on with the vetted releases and say which they left
# out, and vet-dawgs.yml vets the others. Anything else that would stop an image
# build (the patch no longer applies, a dawgs shift nobody listed, a failed
# clone) makes the release "unresolved", its dawgs null, and the build script's
# own message goes to stderr. The exit status says how much of the list is good:
#
#   0  every release was resolved
#   3  some were not; the caller has to turn something red for each of them
#   1  none was, or the script itself failed: there is nothing to go on with
#   2  the argument is not a list of releases
#
# Releases are resolved JOBS at a time (default 4). Needs jq, Go and git, and
# network access to GitHub and the Go module proxy.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TAGS="${1:-}"
# Anything but a non-empty JSON array of tag strings would resolve nothing and
# pass without having checked a single release.
if ! tag_list="$(printf '%s' "$TAGS" | jq -er 'if type == "array" and length > 0 and all(.[]; type == "string" and test("^v[0-9]+[.][0-9]+[.][0-9]+$")) then .[] else error("not a non-empty array of release tags") end' 2>&1)"; then
  echo "error: the argument must be a non-empty JSON array of upstream tags, like build/upstream-tags.sh prints, got: $TAGS" >&2
  echo "$tag_list" >&2
  exit 2
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
export ROOT tmp
printf '%s\n' "$tag_list" | xargs -n 1 -P "${JOBS:-4}" bash -c \
  '"$ROOT/build/build-image.sh" "$1" --dawgs-status > "$tmp/$1.status" 2> "$tmp/$1.log" || touch "$tmp/$1.failed"' _

resolved=""; unresolved=""
for tag in $tag_list; do
  verdict=""; dawgs=""
  read -r verdict dawgs < "$tmp/$tag.status" || true
  if [[ -e "$tmp/$tag.failed" || ( "$verdict" != vetted && "$verdict" != unvetted ) || -z "$dawgs" ]]; then
    echo "error: could not resolve the dawgs of $tag:" >&2
    cat "$tmp/$tag.log" >&2
    verdict=unresolved; dawgs=""
    unresolved=1
  else
    echo "==> $tag resolves dawgs $dawgs ($verdict)" >&2
    resolved=1
  fi
  # || exit 1: jq has an exit status 3 of its own.
  jq -cn --arg upstream "$tag" --arg dawgs "$dawgs" --arg status "$verdict" \
    '{upstream: $upstream, dawgs: (if $dawgs == "" then null else $dawgs end), status: $status}' >> "$tmp/rows" || exit 1
done
jq -cs . "$tmp/rows" || exit 1
[[ -n "$resolved" ]] || exit 1
[[ -z "$unresolved" ]] || exit 3
