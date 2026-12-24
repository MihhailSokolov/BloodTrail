# SPDX-License-Identifier: Apache-2.0
#
# Sourced by build/e2e.sh and build/e2e-opengraph.sh: which dawgs dialect a
# BloodHound release answers Cypher in, so the end-to-end expectations follow the
# release under test instead of pinning one version's answers.
#
# dawgs_dialect VERSION prints "legacy" (dawgs v0.x) or "v1" (dawgs v1.0), as
# internal/engine/dialect/versions.txt lists it, and fails, printing nothing, for
# a version that file does not list: an expectation is never chosen for a dawgs
# nobody vetted.
DAWGS_DIALECTS="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/internal/engine/dialect/versions.txt"
dawgs_dialect() {
  if ! awk -v v="${1:-}" '!/^[[:space:]]*#/ && NF == 2 && $1 == v { print $2; found = 1; exit } END { exit !found }' "$DAWGS_DIALECTS"; then
    echo "e2e: dawgs version '${1:-}' has no listed dialect (internal/engine/dialect/versions.txt); refusing to guess its expected answers" >&2
    return 1
  fi
}
