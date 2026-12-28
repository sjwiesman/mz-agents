#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../vendor/differential-dataflow"
profile=debug
args=(--locked --target-dir target -p ddir-server --bin ddir_server)
for option in "$@"; do
    case "$option" in
        --release) profile=release; export CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS=true; args+=(--release) ;;
        --with-planner) args+=(-p interactive --bin ddir-plan) ;;
        *) echo "usage: scripts/build_ddir.sh [--release] [--with-planner]" >&2; exit 2 ;;
    esac
done
cargo build "${args[@]}"
printf 'export MZ_WORKFLOWS_DDIR_SERVER=%q\n' "$PWD/target/$profile/ddir_server"
