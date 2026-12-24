#!/usr/bin/env bash
# Get what build.py needs: the engine, Pyodide and the Python packages. Usage: docs/course/fetch.sh DIR
set -euo pipefail
out=$(mkdir -p "$1/wheels" && cd "$1" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
version=314.0.8
rustup target add wasm32-wasip1
CARGO_TARGET_DIR="$out/target" cargo build --locked --release --target wasm32-wasip1 --manifest-path "$here/engine/Cargo.toml"
cp "$out/target/wasm32-wasip1/release/course_engine.wasm" "$out/engine.wasm"
curl -sSfL "https://registry.npmjs.org/pyodide/-/pyodide-$version.tgz" | tar xz -C "$out"
for wheel in pydantic-2.12.5-py3-none-any pydantic_core-2.41.5-cp314-cp314-pyemscripten_2026_0_wasm32 \
    typing_extensions-4.15.0-py3-none-any annotated_types-0.7.0-py3-none-any typing_inspection-0.4.2-py3-none-any; do
    curl -sSfL -o "$out/wheels/$wheel.whl" "https://cdn.jsdelivr.net/pyodide/v$version/full/$wheel.whl"
done
# The generated protocol code needs this protobuf. Pyodide has an older one.
python3 -m pip download --quiet --no-deps --only-binary=:all: --platform any --python-version 3.14 --abi none \
    --implementation py --dest "$out/wheels" protobuf==7.35.1
