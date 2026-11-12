#!/bin/sh
# Checks Model.lean. The five record files of formal/lean are compiled to
# .build/ here, and Model.lean is checked against them. Then prints the number
# of theorems and every axiom any of them depends on.
cd "$(dirname "$0")" || exit 1
src=../../lean
mkdir -p .build
for f in Kernel Ownership Undo Conflict Recursion; do
    (cd "$src" && LEAN_PATH="$OLDPWD/.build" lean -o "$OLDPWD/.build/$f.olean" "$f.lean") || exit 1
done
grep -q sorry Model.lean && { echo "sorry in Model.lean"; exit 1; }
LEAN_PATH=.build lean -o .build/Model.olean Model.lean || exit 1
names=$(sed -n 's/^theorem \([A-Za-z0-9_]*\).*/\1/p' Model.lean)
{
    echo "import Model"
    echo "open MzAgents.Model"
    for n in $names; do echo "#print axioms $n"; done
} > .build/Axioms.lean
echo "theorems: $(echo "$names" | wc -l | tr -d ' ')"
echo "axioms: $(LEAN_PATH=.build lean .build/Axioms.lean | tr -d '[],' | tr ' ' '\n' | grep -E '^(propext|sorryAx|Quot\.sound|Classical\.choice|[A-Z][A-Za-z.]*\.[a-z][A-Za-z_]*)$' | sort -u | tr '\n' ' ')"
