#!/usr/bin/env bash
# Check the language-independent vectors. This writes no fixture. docs/conformance.md has the format.
set -euo pipefail
cd "$(dirname "$0")/.."

# Fail if a module that the vectors must not depend on can be imported.
absent='
import importlib.util
import sys

found = [name for name in sys.argv[1:] if importlib.util.find_spec(name)]
sys.exit(f"this environment must not have {found}" if found else 0)
'

# The core and the contracts alone.
core=(uv run --locked --isolated --package mz-workflows-core --with pytest)
"${core[@]}" python -c "$absent" mz_workflows mz_sdk_python mz_workflows_host mz_workflows_runtime pydantic
"${core[@]}" pytest -q tests/contracts tests/conformance/test_core.py tests/core/test_provider.py

# The runtime with its own dependencies. Installation and the policy compiler use no SDK and neither core.
runtime=(uv run --locked --isolated --package mz-workflows-runtime --with pytest)
"${runtime[@]}" python -c "$absent" mz_workflows mz_sdk_python mz_workflows_host mz_workflows_core pydantic greenlet
"${runtime[@]}" pytest -q tests/conformance/test_runtime.py tests/runtime/test_artifact.py

# The declarations that the Python SDK generates.
uv run --locked pytest -q tests/conformance/test_registration.py
