#!/bin/sh
# Checks the Lean files. The five record files are checked alone and compiled
# to .build/, and Model.lean is checked against them. Silent on success.
cd "$(dirname "$0")" || exit 1
mkdir -p .build
for f in Kernel Ownership Undo Conflict Recursion; do
    lean -o ".build/$f.olean" "$f.lean" || exit 1
done
LEAN_PATH=.build lean Model.lean
