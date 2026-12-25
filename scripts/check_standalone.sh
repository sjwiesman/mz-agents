#!/usr/bin/env bash
# Run a worker without an SDK against the runtime, both from built wheels in a fresh environment.
#
# This needs Materialize at $MZ_URL (default: localhost:16875) and a DDIR server. It fails without them,
# whether or not MZ_REQUIRED is set. To run it from a checkout:
#
#   eval "$(bash scripts/build_ddir.sh --release)"
#   MZ_REQUIRED=1 bash scripts/check_standalone.sh
#
# With arguments it checks another runtime, which they start. Only the contracts are then installed, and
# no DDIR server is needed. tests/conformance/standalone/check.py says what the command has to support:
#
#   bash scripts/check_standalone.sh COMMAND [ARGUMENT...]
set -euo pipefail
cd "$(dirname "$0")/.."
packages=(contracts)
if (($# == 0)); then
  : "${MZ_WORKFLOWS_DDIR_SERVER:?Run eval \"\$(bash scripts/build_ddir.sh --release)\" first}"
  packages+=(runtime)
fi
dist=$(mktemp -d)
trap 'rm -rf "$dist"' EXIT
# The scenarios use the last two themselves, whichever runtime they check.
with=(--with "psycopg[binary]>=3.2" --with "websockets>=15.0")
for package in "${packages[@]}"; do
  uv build --package "mz-workflows-$package" --wheel --out-dir "$dist"
  with+=(--with "$(echo "$dist/mz_workflows_$package"-*.whl)")
done
uv run --isolated --no-project --python 3.13 "${with[@]}" \
  python -I tests/conformance/standalone/check.py "$@"
