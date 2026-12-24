#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
#   build/e2e-known-kinds.sh 'KIND|KIND|...' < registered-kinds
#
# Prints the kinds of the given alternation that the BloodHound under test
# registers, in their order and still separated by |. Standard input is the
# names in its kind table, one a line. The kinds left out are named on
# standard error.
#
# Releases add relationship kinds and retire them (v9.11.0 retired five), and
# a query that names one the kind table does not hold is not answered by the
# engine: it goes to PostgreSQL, as it should. build/e2e.sh needs one query
# that names many kinds and that the engine answers on every release it runs
# against, so it keeps the kinds the release has.
#
# Fails when MemberOf is not among them, since the fixture's one certain path
# is a MemberOf edge, and when more than a quarter of the kinds are missing:
# that is a list that wants refreshing, or a kind table that was not read.
set -euo pipefail

wanted="${1:?usage: build/e2e-known-kinds.sh 'KIND|KIND|...' < registered-kinds}"
registered="$(cat)"

kept=""
kept_count=0
dropped=""
total=0
while IFS= read -r kind; do
  total=$((total + 1))
  if grep -qxF -- "$kind" <<<"$registered"; then
    kept="${kept:+$kept|}$kind"
    kept_count=$((kept_count + 1))
  else
    dropped="${dropped:+$dropped, }$kind"
  fi
done < <(tr '|' '\n' <<<"$wanted")

if [ -n "$dropped" ]; then
  echo "    this BloodHound does not register $((total - kept_count)) of the query's $total relationship kinds, left out: $dropped" >&2
fi
case "|$kept|" in
  *"|MemberOf|"*) ;;
  *) echo "this BloodHound does not register MemberOf, which the fixture's path needs" >&2; exit 1 ;;
esac
if [ $((kept_count * 4)) -lt $((total * 3)) ]; then
  echo "this BloodHound registers only $kept_count of the query's $total relationship kinds; refresh the list in build/e2e.sh" >&2
  exit 1
fi
printf '%s\n' "$kept"
