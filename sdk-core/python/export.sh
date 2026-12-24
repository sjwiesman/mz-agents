#!/usr/bin/env bash
# Write the artifact of the shipping example, and print its fingerprint: export.sh <path>
# Build the extension first: (cd sdk-core && cargo build -p mz-sdk-python --release)
set -euo pipefail

if [ $# -ne 1 ]; then
    echo "usage: export.sh <path>" >&2
    exit 2
fi

exec "$(dirname "$0")/launch.sh" shipping "$@"
