#!/usr/bin/env bash
# The native ABI and the import-free Wasm module run the same worker operations.
set -euo pipefail
cd "$(dirname "$0")/.."
(
    cd sdk-core
    cargo fmt --all --check
    cargo test --locked -p mz-sdk-core -p mz-sdk-ffi
    cargo build --release --locked -p mz-sdk-ffi --target wasm32-unknown-unknown
    cargo build --release --locked -p mz-sdk-ffi
)
uv run --locked pytest -q sdk-core/tests/test_parity.py
