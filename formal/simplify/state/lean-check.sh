#!/bin/sh
# Checks Model.lean. The five record files of formal/lean are compiled to
# .build/ here, and Model.lean is checked against them. Silent on success.
cd "$(dirname "$0")" || exit 1
mkdir -p .build
for f in Kernel Ownership Undo Conflict Recursion; do
    [ .build/$f.olean -nt ../../lean/$f.lean ] || (cd ../../lean && lean -o "$OLDPWD/.build/$f.olean" "$f.lean") || exit 1
done
LEAN_PATH=.build lean Model.lean
