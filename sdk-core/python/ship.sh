#!/usr/bin/env bash
# Serve the shipping example: ship.sh <artifact-path> <websocket-address> <log-path>
# Each booking adds its operation ID to the log. export.sh writes the artifact.
# Build the extension first: (cd sdk-core && cargo build -p mz-sdk-python --release)
set -euo pipefail

if [ $# -ne 3 ]; then
    echo "usage: ship.sh <artifact-path> <websocket-address> <log-path>" >&2
    exit 2
fi

exec "$(dirname "$0")/launch.sh" shipping_worker "$@"
