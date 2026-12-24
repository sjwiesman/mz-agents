#!/usr/bin/env bash
# Write the artifact of the shipping example, and print its fingerprint: export.sh <path>
# Build the extension first: (cd sdk-core && cargo build -p mz-sdk-python --release)
set -euo pipefail

if [ $# -ne 1 ]; then
    echo "usage: export.sh <path>" >&2
    exit 2
fi

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
python=(uv run --locked --project "$here/../.." python)
staged=$("${python[@]}" "$here/stage.py")
export PYTHONPATH="$staged${PYTHONPATH:+:$PYTHONPATH}"
exec "${python[@]}" "$here/example/shipping.py" "$1"
