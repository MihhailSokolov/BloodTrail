#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# The last step of .github/workflows/vet-dawgs.yml: says how vetting a dawgs
# version went, in an issue of this repository. When everything passed it first
# pushes a branch, vet/dawgs-<version>, that lists the version, and the issue
# links to the pull request it makes. It does not open that pull request itself:
# ci.yml and e2e.yml do not run on one opened with a workflow's own token.
#
# Takes everything from the environment: DAWGS, UPSTREAM (the BloodHound release
# that ships it), SUITES, E2E and DIFF (each job's result), REPORT (the Markdown
# of build/dawgs-diff.sh, cut to what an issue holds), RUN_URL,
# GITHUB_REPOSITORY, and gh's GH_TOKEN.
set -euo pipefail

cd "$(cd "$(dirname "$0")/.." && pwd)"
: "${DAWGS:?}" "${UPSTREAM:?}" "${SUITES:?}" "${E2E:?}" "${DIFF:?}" "${RUN_URL:?}" "${GITHUB_REPOSITORY:?}"
# The workflow's find job, and the search below, look for issues whose title
# starts with "dawgs <version> ": the release named after it is the newest one
# when the issue was filed, and a later one can ship the same dawgs.
title="dawgs $DAWGS (BloodHound $UPSTREAM)"
branch="vet/dawgs-$DAWGS"
body="$(mktemp)"
trap 'rm -f "$body"' EXIT

passed=""
if [[ "$SUITES $E2E $DIFF" == "success success success" ]]; then passed=1; fi

if [[ -n "$passed" ]]; then
  if git ls-remote --exit-code --heads origin "refs/heads/$branch" > /dev/null; then
    echo "branch $branch exists already; left as it is"
  else
    ./build/list-dawgs.sh "$DAWGS" "BloodHound $UPSTREAM. Vetted by $RUN_URL."
    git switch --quiet -c "$branch"
    git -c user.name="github-actions[bot]" -c user.email="41898282+github-actions[bot]@users.noreply.github.com" \
      commit --quiet -m "build: list dawgs $DAWGS, which BloodHound $UPSTREAM ships" -- internal/engine/dialect/versions.txt
    git push --quiet origin "HEAD:refs/heads/$branch"
  fi
fi

# write_body [ISSUE_NUMBER]: with one, the pull request it links to closes the issue.
write_body() {
  local link="https://github.com/$GITHUB_REPOSITORY/compare/$branch?expand=1"
  if [[ -n "${1:-}" ]]; then link="$link&body=$(jq -rn --arg b "Closes #$1" '$b | @uri')"; fi
  {
    if [[ -n "$passed" ]]; then
      echo "BloodHound $UPSTREAM ships dawgs $DAWGS, and BloodTrail passes everything under it: the unit and integration suites, and the end-to-end test on $UPSTREAM ([run]($RUN_URL))."
      echo
      echo "Until the version is listed, no image is built for a release that ships it. To list it, read the report below and then **[open the pull request]($link)**. Merging it builds the images."
    else
      echo "BloodHound $UPSTREAM ships dawgs $DAWGS, and vetting it failed ([run]($RUN_URL)):"
      echo
      echo "- unit and integration suites: $SUITES"
      echo "- end-to-end test on $UPSTREAM: $E2E"
      echo "- translation report: $DIFF"
      echo
      echo "No image is built for a release that ships it until this is settled; every other release is unaffected. If the failure is a passing one, re-run the failed jobs. If dawgs changed what a query returns, the engine needs work first: see \"A new dawgs version\" in [build/README.md](https://github.com/$GITHUB_REPOSITORY/blob/HEAD/build/README.md#a-new-dawgs-version)."
    fi
    if [[ -n "${REPORT:-}" ]]; then
      echo
      printf '%s\n' "$REPORT"
    fi
  } > "$body"
}

number="$(gh issue list --repo "$GITHUB_REPOSITORY" --app github-actions --state all --limit 1000 --json number,title |
  jq -r --arg dawgs "$DAWGS" 'map(select(.title | startswith("dawgs \($dawgs) "))) | first // empty | .number')"
if [[ -n "$number" ]]; then
  write_body "$number"
  gh issue comment "$number" --repo "$GITHUB_REPOSITORY" --body-file "$body"
else
  write_body
  url="$(gh issue create --repo "$GITHUB_REPOSITORY" --title "$title" --body-file "$body")"
  echo "$url"
  if [[ -n "$passed" ]]; then
    write_body "${url##*/}"
    gh issue edit "${url##*/}" --repo "$GITHUB_REPOSITORY" --body-file "$body"
  fi
fi
