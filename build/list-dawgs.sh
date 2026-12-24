#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Adds a dawgs version to internal/engine/dialect/versions.txt, the one list of
# versions the engine answers under and an image may ship.
#
#   build/list-dawgs.sh <version> [note]
#
# The version gets the dialect of the nearest listed version below it, which is
# a guess until the suites pass under it: run them (build/dawgs-suites.sh
# --dawgs <version>) before merging the row. The note becomes the row's comment.
set -euo pipefail

FILE="$(cd "$(dirname "$0")/.." && pwd)/internal/engine/dialect/versions.txt"
VERSION="${1:-}"
NOTE="${2:-}"
if [[ ! "$VERSION" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "usage: build/list-dawgs.sh <version, like v1.0.2> [note]" >&2
  exit 2
fi
if [[ "$NOTE" == *$'\n'* ]]; then
  echo "error: the note must be one line" >&2
  exit 2
fi

rows="$(awk '!/^[[:space:]]*(#|$)/ { print $1, $2 }' "$FILE")"
if [[ $'\n'"$rows" == *$'\n'"$VERSION "* ]]; then
  echo "$VERSION is already listed in $FILE"
  exit 0
fi
# The last listed version that sorts before VERSION, and its dialect.
below="$(printf '%s\n%s\n' "$rows" "$VERSION" | sort -V -k1,1 | awk -v v="$VERSION" '$1 == v { print last; exit } { last = $0 }')"
if [[ -z "$below" ]]; then
  echo "error: no listed version is below $VERSION, so there is no dialect to start from" >&2
  exit 1
fi
printf '\n# %s\n%s %s\n' "${NOTE:-Not described yet.}" "$VERSION" "${below##* }" >> "$FILE"
echo "listed $VERSION as ${below##* }, the dialect of ${below%% *}"
