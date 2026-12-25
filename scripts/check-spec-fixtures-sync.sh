#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPEC_REPO_URL="${SPEC_REPO_URL:-https://github.com/toon-format/spec.git}"
TMP_DIR="$(mktemp -d)"

cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

git clone --quiet --config core.autocrlf=false "$SPEC_REPO_URL" "$TMP_DIR/spec"

# The fixtures in core/src/test/resources/<suite> must be the spec's at <ref>, byte for byte.
check_suite() {
  local suite="$1"
  local ref="$2"

  echo "Comparing $suite fixtures with ${SPEC_REPO_URL}@${ref}"
  git -C "$TMP_DIR/spec" checkout --quiet "$ref"
  diff -ru "$TMP_DIR/spec/tests/fixtures" "$ROOT_DIR/core/src/test/resources/$suite"
}

# The one place that pins each suite's spec commit
# A pin marked frozen is held at an old specification on purpose and is not expected to follow
# upstream; spec-watch skips it. The tracking pin is the one that must keep up.
check_suite "conformance" "07161ccc84242a5571f14d33504fc0b4b84da0b2"     # frozen, TOON 3.3
check_suite "conformance-4.4" "2a4e00291ff7e99d0343d7ba54a977f8c83bf227" # tracking, TOON 4.4

echo "Conformance fixtures are in sync."
