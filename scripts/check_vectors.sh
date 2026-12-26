#!/usr/bin/env bash
# Check fixed contracts, runtime policies and SDK declarations. Rust runs the worker vectors in check_sdk_core.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

# Neither the contracts nor the runtime need the SDK or its native binding.
isolated=(uv run --locked --isolated --no-dev --with pytest)
"${isolated[@]}" --package mz-workflows-contracts pytest -q tests/contracts
"${isolated[@]}" --package mz-workflows-runtime pytest -q tests/conformance/test_runtime.py
uv run --locked pytest -q tests/conformance/test_registration.py
