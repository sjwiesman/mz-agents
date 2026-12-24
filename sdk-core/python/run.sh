#!/usr/bin/env bash
# Serve the example: run.sh <artifact-path> <websocket-address>
# Build the extension first: (cd sdk-core && cargo build -p mz-sdk-python --release)
set -euo pipefail

exec "$(dirname "$0")/launch.sh" pricing "$@"
