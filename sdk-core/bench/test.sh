#!/usr/bin/env bash
# Build the release libraries and the clients, then measure every binding on the same jobs.
#   sdk-core/bench/test.sh [--sizes 1024 65536] [--warmup N] [--jobs N] [--rounds N] [--json FILE]
#   JAVA_HOME   a JDK 27. Otherwise the one on the PATH
# It also needs Maven for sdk-java/build.sh.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
if [[ -n "${JAVA_HOME:-}" ]]; then export PATH="$JAVA_HOME/bin:$PATH"; fi

version="$(javac -version 2>&1)"
if [[ ! "$version" =~ ^javac\ 27([.-]|$) ]]; then
    echo "the benchmark needs JDK 27, not $version" >&2
    exit 1
fi

manifest="$root/sdk-core/Cargo.toml"
if [[ ${MZ_SDK_PREBUILT:-0} == 1 ]]; then
    cargo build --quiet --locked --release --manifest-path "$manifest" -p mz-workflows-host
else
    cargo build --quiet --locked --release --manifest-path "$manifest" --workspace
fi
cargo build --quiet --locked --release --manifest-path "$manifest" -p mz-sdk-core --example replay

built="$(bash "$root/sdk-java/build.sh")"
{ read -r classes; read -r libs; } <<< "$built"
out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
javac -Xlint:all -Werror -cp "$classes/api:$libs/*" -d "$out" "$here/Replay.java"

rustc --version
echo "$version"
uv run --locked --project "$root" python "$here/bench.py" \
    --java-classpath "$out:$classes/api:$libs/*" "$@"
