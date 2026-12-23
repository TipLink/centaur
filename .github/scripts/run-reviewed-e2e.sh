#!/usr/bin/env bash
# Runs e2e/stack.sh against images published under a reviewed GHCR namespace.
#
#   run-reviewed-e2e.sh up|test [files]|logs|down
#
# stack.sh hardcodes the upstream namespace and must stay identical to the
# reviewed runtime tree, so this runs a rewritten temporary copy of it. If the
# rewritten lines drift, this fails instead of silently testing other images.
set -euo pipefail

namespace="${CENTAUR_E2E_IMAGE_NAMESPACE:-tiplink/centaur}"
tag="${CENTAUR_E2E_IMAGE_TAG:-}"
if [[ ! "$namespace" =~ ^(tiplink|paradigmxyz)/centaur$ ]]; then
  echo "CENTAUR_E2E_IMAGE_NAMESPACE must be tiplink/centaur or paradigmxyz/centaur" >&2
  exit 2
fi
# Without a tag, `stack.sh up` would build images from the working tree.
if [[ ("${1:-}" == up || -n "$tag") && ! "$tag" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]]; then
  echo "CENTAUR_E2E_IMAGE_TAG is missing or invalid" >&2
  exit 2
fi

CENTAUR_E2E_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export CENTAUR_E2E_REPO_ROOT
stack="$(mktemp "${TMPDIR:-/tmp}/reviewed-e2e.XXXXXX")"
trap 'rm -f "$stack"' EXIT

python3 - "$CENTAUR_E2E_REPO_ROOT/e2e/stack.sh" "$stack" "$namespace" <<'PY'
from pathlib import Path
import sys

source, target, namespace = sys.argv[1:]
script = Path(source).read_text()
root = 'cd "$(dirname "$0")/.."'
image = "ghcr.io/paradigmxyz/centaur/centaur-"
if script.count(root) != 1 or script.count(image) != 2:
    sys.exit(f"{source}: expected 1 {root!r} and 2 {image!r}")
script = script.replace(root, 'cd "$CENTAUR_E2E_REPO_ROOT"')
Path(target).write_text(script.replace(image, f"ghcr.io/{namespace}/centaur-"))
PY

bash "$stack" "$@"
