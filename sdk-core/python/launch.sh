#!/usr/bin/env bash
# Run an example with the locally built SDK and the native library.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
python=(uv run --locked --project "$here/../.." python)
staged=$("${python[@]}" "$here/stage.py")
export PYTHONPATH="$staged:$here${PYTHONPATH:+:$PYTHONPATH}"
exec "${python[@]}" -m "example.$1" "${@:2}"
