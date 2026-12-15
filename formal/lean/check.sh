#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
case "$*" in
    "") target=Model ;;
    --research) target=Freeze ;;
    *) echo "usage: $0 [--research]" >&2; exit 2 ;;
esac

mkdir -p .build
export LEAN_PATH="$PWD/.build"
lean -DwarningAsError=true -o .build/Audit.olean Audit.lean
if [ "$target" = Model ]; then
    modules=$(awk '/^import / {print $2}' Model.lean)
    for name in $modules; do
        lean -DwarningAsError=true -o ".build/$name.olean" "$name.lean"
    done
    modules="$modules $target"
else
    modules=$target
fi
lean -DwarningAsError=true -o ".build/$target.olean" "$target.lean"
{
    echo "import $target"
    echo "import Audit"
    printf 'run_elab audit ['
    for name in $modules; do printf '`%s,' "$name"; done
    echo ']'
} > .build/Verify.lean
lean -DwarningAsError=true .build/Verify.lean
