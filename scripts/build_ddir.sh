#!/usr/bin/env bash
# Builds the ddir_server the ddir engine runs on, from differential dataflow at the revision the engine
# program is written against, and prints the export line for its binary. The revision is the head of
# TimelyDataflow/differential-dataflow#1115 (fragment heads, set tests and evaluated relations), which is
# not on master-next, so it is fetched through the pull request's ref.
#
#   scripts/build_ddir.sh [directory]    # default: ~/.cache/mz-agents/differential-dataflow
set -euo pipefail

REV=af9cd6cd01f971042feec27638cb20f124b5ff3f
REF=refs/pull/1115/head
DIR=${1:-$HOME/.cache/mz-agents/differential-dataflow}

if [ ! -d "$DIR/.git" ]; then
    git clone --branch master-next --single-branch https://github.com/TimelyDataflow/differential-dataflow "$DIR"
fi
git -C "$DIR" fetch --quiet origin master-next "$REF"
git -C "$DIR" checkout --quiet "$REV"
cargo build --release --manifest-path "$DIR/Cargo.toml" -p ddir-server
echo "export MZ_AGENTS_DDIR_SERVER=$DIR/target/release/ddir_server"
