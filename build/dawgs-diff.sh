#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Reports, as Markdown on stdout, what a dawgs version does differently with
# Cypher from the listed version below it.
#
#   build/dawgs-diff.sh <version> [older version]
#
# Every query in this repository and in both versions' own test corpora is
# translated by each version, and run past the engine under each to see whether
# it answers the query itself. The report ends with the queries it answers whose
# SQL changed. Those are what a reviewer has to read, because the suites cannot
# do it for them: they compare the engine with PostgreSQL only where it answers,
# and not on every query it might be sent. They come last because they can fill
# megabytes, and what shows the report cuts it at the end. It covers Cypher text;
# queries built through dawgs' query builder, its schema and its driver are not in
# it, so the report also lists the files that changed.
#
# The version has to be listed first (build/list-dawgs.sh): the engine answers
# nothing under one it does not know. go.mod is left alone. Needs jq and Go.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
DAWGS="github.com/specterops/dawgs"
NEW="${1:-}"
[[ -n "$NEW" ]] || { echo "usage: build/dawgs-diff.sh <version> [older version]" >&2; exit 2; }
rows="$(awk '!/^[[:space:]]*(#|$)/ { print $1 }' internal/engine/dialect/versions.txt | sort -V)"
if ! grep -qxF -- "$NEW" <<< "$rows"; then
  echo "error: $NEW is not in internal/engine/dialect/versions.txt; run build/list-dawgs.sh $NEW first" >&2
  exit 1
fi
OLD="${2:-$(awk -v v="$NEW" '$0 == v { print last; exit } { last = $0 }' <<< "$rows")}"
[[ -n "$OLD" ]] || { echo "error: no listed version is below $NEW to compare it with" >&2; exit 1; }

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# A go.mod per version, outside the repository.
module_dir() { go mod download -json "$DAWGS@$1" | jq -er .Dir; }
for v in "$OLD" "$NEW"; do
  cp go.mod "$tmp/$v.mod"
  cp go.sum "$tmp/$v.sum"
  go get -modfile="$tmp/$v.mod" "$DAWGS@$v" >&2
done
old_dir="$(module_dir "$OLD")"
new_dir="$(module_dir "$NEW")"

go run ./build/dawgsdiff extract . \
  "$old_dir/integration/testdata" "$old_dir/cypher/models/pgsql/test/translation_cases" \
  "$new_dir/integration/testdata" "$new_dir/cypher/models/pgsql/test/translation_cases" > "$tmp/queries"
echo "==> $(wc -l < "$tmp/queries" | tr -d ' ') queries, $OLD against $NEW" >&2

# GOTOOLCHAIN: the go command picks its toolchain by go.mod, not by -modfile, and
# a dawgs can need a newer Go than go.mod names.
dump() {
  BLOODTRAIL_DUMP_QUERIES="$tmp/queries" BLOODTRAIL_DUMP_OUT="$tmp/$1.out" \
    GOTOOLCHAIN="go$(awk '$1 == "go" { print $2; exit }' "$tmp/$1.mod")+auto" \
    go test -modfile="$tmp/$1.mod" -count=1 -run '^TestDumpTranslations$' ./internal/engine >&2
}
dump "$OLD" & old_pid=$!
dump "$NEW" & new_pid=$!
failed=""
wait "$old_pid" || failed="$OLD"
wait "$new_pid" || failed="$failed $NEW"
[[ -z "$failed" ]] || { echo "error: could not translate the queries under $failed" >&2; exit 1; }

changed="$({ diff -rq "$old_dir" "$new_dir" || true; } |
  sed -E -e "s|^Files $old_dir/(.*) and .* differ\$|changed \1|" -e "s|^Only in $old_dir(/(.*))?: |removed \2/|" -e "s|^Only in $new_dir(/(.*))?: |added \2/|" |
  grep -Ev '_test\.go$|testdata|/test/|\.md$|\.feature$' || true)"
{
  echo "#### Files that changed ([on GitHub](https://github.com/SpecterOps/DAWGS/compare/$OLD...$NEW)), tests aside"
  echo
  if [[ -n "$changed" ]]; then sed -E 's/^([a-z]+) \/?(.*)$/- \1 `\2`/' <<< "$changed"; else echo "- none"; fi
} > "$tmp/changed.md"

echo "### dawgs $OLD to $NEW"
echo
go run ./build/dawgsdiff compare "$tmp/$OLD.out" "$tmp/$NEW.out" "$tmp/changed.md"
