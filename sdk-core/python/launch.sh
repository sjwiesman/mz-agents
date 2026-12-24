#!/usr/bin/env bash
# Run an example with the locally built SDK and the native library.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# The release check supplies a clean environment with only the installed SDK and the examples.
if [[ -n ${PYTHON_CONSUMER:-} ]]; then
    cd "$PYTHON_CONSUMER"
    exec bin/python -E -s -m "example.$1" "${@:2}"
fi
python=(uv run --locked --project "$here/../.." python)
staged=$("${python[@]}" "$here/stage.py")
export PYTHONPATH="$staged:$here${PYTHONPATH:+:$PYTHONPATH}"
exec "${python[@]}" -m "example.$1" "${@:2}"
