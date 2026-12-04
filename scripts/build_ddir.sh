#!/usr/bin/env bash
# Builds the ddir_server the ddir engine runs on, from differential dataflow's master-next branch at the
# revision the engine program is written against, and prints the export line for its binary.
#
#   scripts/build_ddir.sh [directory]    # default: ~/.cache/mz-workflows/differential-dataflow
set -euo pipefail

REV=12472000a74c46be439cc4258297d201c3cdc589
DIR=${1:-$HOME/.cache/mz-workflows/differential-dataflow}

if [ ! -d "$DIR/.git" ]; then
    git clone --branch master-next --single-branch https://github.com/TimelyDataflow/differential-dataflow "$DIR"
fi
git -C "$DIR" fetch --quiet origin master-next
git -C "$DIR" checkout --quiet "$REV"
cargo build --release --manifest-path "$DIR/Cargo.toml" -p ddir-server
echo "export MZ_WORKFLOWS_DDIR_SERVER=$DIR/target/release/ddir_server"
