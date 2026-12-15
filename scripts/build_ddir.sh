#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../vendor/differential-dataflow"
case "${1:-}" in
    "") profile=debug ;;
    --release) profile=release; export CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS=true ;;
    *) echo "usage: scripts/build_ddir.sh [--release]" >&2; exit 2 ;;
esac
cargo build --locked --target-dir target -p ddir-server --bin ddir_server "$@"
printf 'export MZ_WORKFLOWS_DDIR_SERVER=%q\n' "$PWD/target/$profile/ddir_server"
