#!/bin/sh
# Checks the Lean files. The six record files are checked alone and compiled
# to .build/, and Model.lean is checked against them. Silent on success.
#
#   ./check.sh           check
#   ./check.sh axioms    check, then print the axioms each theorem of Model.lean
#                        depends on, and the distinct axioms on the last line
cd "$(dirname "$0")" || exit 1
mkdir -p .build
for f in Kernel Ownership Undo Conflict Recursion Replay; do
    lean -o ".build/$f.olean" "$f.lean" || exit 1
done
if [ "$1" != axioms ]; then
    LEAN_PATH=.build lean Model.lean
    exit
fi
LEAN_PATH=.build lean -o .build/Model.olean Model.lean || exit 1
{
    echo "import Model"
    sed -n 's/^theorem \([A-Za-z0-9_.]*\).*/#print axioms MzAgents.Model.\1/p' Model.lean
} > .build/Axioms.lean
LEAN_PATH=.build lean .build/Axioms.lean | tee .build/axioms.txt
echo "theorems: $(grep -c '^theorem ' Model.lean)"
echo "axioms: $(tr -d '\n' < .build/axioms.txt | sed 's/depends on axioms: /\n/g' | sed -n 's/^\[\([^]]*\)\].*/\1/p' | tr ',' '\n' | sed 's/^ *//' | sort -u | tr '\n' ' ')"
