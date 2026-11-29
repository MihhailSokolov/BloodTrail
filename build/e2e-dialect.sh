# SPDX-License-Identifier: Apache-2.0
#
# Sourced by build/e2e.sh and build/e2e-opengraph.sh: which dawgs dialect a
# BloodHound release answers Cypher in, so the end-to-end expectations follow the
# release under test instead of pinning one version's answers.
#
# dawgs_dialect VERSION prints "legacy" (dawgs v0.x) or "v1" (dawgs v1.0) and
# fails, printing nothing, for a version it does not list: an expectation is never
# chosen for a dawgs nobody vetted. Keep the table equal to the one in
# internal/engine/dialect/dialect.go (build/test-build-image.sh checks that it is).
dawgs_dialect() {
  case "${1:-}" in
    v0.8.0 | v0.8.1 | v0.9.0 | v0.9.3) echo legacy ;;
    v1.0.0 | v1.0.2) echo v1 ;;
    *)
      echo "e2e: dawgs version '${1:-}' has no listed dialect (build/e2e-dialect.sh); refusing to guess its expected answers" >&2
      return 1
      ;;
  esac
}
