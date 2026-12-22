#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
case "$*" in
    "") targets=Model ;;
    --research) targets="Freeze Ledger Line" ;;
    *) echo "usage: $0 [--research]" >&2; exit 2 ;;
esac

mkdir -p .build
export LEAN_PATH="$PWD/.build"
lean -DwarningAsError=true -o .build/Audit.olean Audit.lean
modules="$targets"
if [ "$targets" = Model ]; then
    modules="$(awk '/^import / {print $2}' Model.lean) Model"
fi
for name in $modules; do
    lean -DwarningAsError=true -o ".build/$name.olean" "$name.lean"
done
{
    for name in $targets; do echo "import $name"; done
    echo "import Audit"
    printf 'run_elab audit ['
    for name in $modules; do printf '`%s,' "$name"; done
    echo ']'
} > .build/Verify.lean
lean -DwarningAsError=true .build/Verify.lean
