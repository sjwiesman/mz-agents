#!/usr/bin/env bash
# Run a worker without an SDK against the runtime, both from built wheels in a fresh environment.
#
# This needs Materialize at $MZ_URL (default: localhost:16875) and a DDIR server. It fails without them,
# whether or not MZ_REQUIRED is set. To run it from a checkout:
#
#   eval "$(bash scripts/build_ddir.sh --release)"
#   MZ_REQUIRED=1 bash scripts/check_standalone.sh
set -euo pipefail
cd "$(dirname "$0")/.."
: "${MZ_WORKFLOWS_DDIR_SERVER:?Run eval \"\$(bash scripts/build_ddir.sh --release)\" first}"
dist=$(mktemp -d)
trap 'rm -rf "$dist"' EXIT
for package in contracts runtime; do
  uv build --package "mz-workflows-$package" --wheel --out-dir "$dist"
done
uv run --isolated --no-project --python 3.13 \
  --with "$dist"/mz_workflows_contracts-*.whl --with "$dist"/mz_workflows_runtime-*.whl \
  python -I tests/conformance/standalone/check.py
