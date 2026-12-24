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
  uv run --isolated --no-project --python "$version" "${wheels[@]}" python -I tests/check_wheel.py "$name"
}

version=3.13
check contracts mz_workflows_contracts
check core mz_workflows_contracts mz_workflows_core
check runtime mz_workflows_contracts mz_workflows_runtime
check native mz_workflows_contracts mz_sdk_python
# The same abi3 wheel must run on each interpreter.
for version in ${SDK_PYTHONS:-3.13}; do
  check sdk mz_workflows_contracts mz_sdk_python mz_workflows
done

# If requested, keep an installed SDK for comparison with the Java consumers.
if [[ -n ${PYTHON_CONSUMER:-} ]]; then
  mkdir "$PYTHON_CONSUMER"
  uv venv --python 3.13 "$PYTHON_CONSUMER"
  uv pip install --python "$PYTHON_CONSUMER/bin/python" "$dist"/{mz_workflows_contracts,mz_sdk_python,mz_workflows}-*.whl
  cp -R sdk-core/python/example "$PYTHON_CONSUMER/"
fi
