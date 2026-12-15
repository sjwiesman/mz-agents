#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../vendor/differential-dataflow"
cargo build --locked --target-dir target -p ddir-server --bin ddir_server
printf 'export MZ_WORKFLOWS_DDIR_SERVER=%q\n' "$PWD/target/debug/ddir_server"
