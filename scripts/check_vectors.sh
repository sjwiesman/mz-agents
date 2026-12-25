#!/usr/bin/env bash
# Check the language-independent vectors. This writes no fixture. docs/conformance.md has the format.
set -euo pipefail
cd "$(dirname "$0")/.."

# An environment with the core and the contracts alone, which has no SDK, runtime or user types.
core=(uv run --locked --isolated --package mz-workflows-core --with pytest)
"${core[@]}" python - <<'EOF'
import importlib.util
import sys

absent = ("mz_workflows", "mz_workflows_host", "mz_workflows_runtime", "pydantic")
found = [name for name in absent if importlib.util.find_spec(name)]
sys.exit(f"the environment of the core has {found}" if found else 0)
EOF
"${core[@]}" pytest -q tests/contracts tests/conformance/test_core.py tests/core/test_provider.py

# Installation and the policy compiler belong to the runtime. The generated declarations need the SDK.
uv run --locked pytest -q tests/conformance/test_runtime.py tests/conformance/test_registration.py
