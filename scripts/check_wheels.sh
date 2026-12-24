#!/usr/bin/env bash
# Install each package from its wheel into an environment of its own and check what is there.
set -euo pipefail
cd "$(dirname "$0")/.."
dist=$(mktemp -d)
trap 'rm -rf "$dist"' EXIT
uv build --all-packages --wheel --out-dir "$dist"

check() {
  local name=$1 wheels=() wheel
  shift
  for wheel in "$@"; do
    wheels+=(--with "$dist/$wheel"-*.whl)
  done
  uv run --isolated --no-project --python 3.13 "${wheels[@]}" python -I tests/check_wheel.py "$name"
}

check contracts mz_workflows_contracts
check core mz_workflows_contracts mz_workflows_core
check runtime mz_workflows_contracts mz_workflows_runtime
check sdk mz_workflows_contracts mz_workflows_core mz_workflows
