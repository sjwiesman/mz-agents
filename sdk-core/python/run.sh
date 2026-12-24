#!/usr/bin/env bash
# Serve the example: run.sh <artifact-path> <websocket-address>
# Build the extension first: (cd sdk-core && cargo build -p mz-sdk-python --release)
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
python=(uv run --locked --project "$here/../.." python)
staged=$("${python[@]}" "$here/stage.py")
export PYTHONPATH="$staged${PYTHONPATH:+:$PYTHONPATH}"
exec "${python[@]}" "$here/example/pricing.py" "$@"
