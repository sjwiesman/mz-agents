#!/bin/sh
# Checks the Lean files. The five record files of formal/lean are compiled to
# .build/ here, and Model.lean is checked against them. Silent on success.
cd "$(dirname "$0")" || exit 1
here=$(pwd)
mkdir -p .build
for f in Kernel Ownership Undo Conflict Recursion; do
    [ ".build/$f.olean" -nt "../../lean/$f.lean" ] && continue
    (cd ../../lean && lean -o "$here/.build/$f.olean" "$f.lean") || exit 1
done
LEAN_PATH=.build lean Model.lean
