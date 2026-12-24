#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
uv run python -m grpc_tools.protoc -I proto --python_out=src --pyi_out=src \
  proto/mz_workflows/protocol/runtime.proto proto/mz_workflows_contracts/*.proto
