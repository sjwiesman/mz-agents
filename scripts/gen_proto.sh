#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out=packages/contracts/src
uv run python -m grpc_tools.protoc -I proto --python_out="$out" --pyi_out="$out" \
  proto/mz_workflows_contracts/*.proto proto/mz_workflows_contracts/protocol/*.proto
