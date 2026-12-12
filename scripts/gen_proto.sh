#!/usr/bin/env bash
# Regenerates the checked-in protobuf code of protocol v2 from proto/.
set -euo pipefail
cd "$(dirname "$0")/.."
uv run python -m grpc_tools.protoc -I proto/mz_workflows/runtime/v2 \
    --python_out=src/mz_workflows/protocol/v2 --pyi_out=src/mz_workflows/protocol/v2 \
    proto/mz_workflows/runtime/v2/runtime.proto
