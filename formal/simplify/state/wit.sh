#!/bin/bash
# Checks the witnesses of a config: ./wit.sh Tree W_Compensated W_ChildSealed ...
# Each named witness must be violated. Prints the length of the trace found.
cd "$(dirname "$0")" || exit 1
JAVA=${JAVA:-/opt/homebrew/opt/openjdk/bin/java}
cfg=$1; shift
mkdir -p out
for w in "$@"; do
    tmp=out/$cfg.$w.cfg
    awk '/^(INVARIANTS|PROPERTIES)/{exit} {print}' "$cfg.cfg" > "$tmp"
    case $w in
        W_UndoWithdrawn|W_UndoRetryWithdrawn|W_UndoRetried|W_Released|W_Retried) echo "PROPERTIES $w" >> "$tmp";;
        *) echo "INVARIANTS $w" >> "$tmp";;
    esac
    log=out/$cfg.$w.log
    rm -rf "states/$cfg.$w"; mkdir -p "states/$cfg.$w/tmp"
    "$JAVA" -XX:+UseParallelGC -Xmx${HEAP:-5g} "-Djava.io.tmpdir=states/$cfg.$w/tmp" -cp ../../.tools/tla2tools.jar tlc2.TLC -deadlock -workers "${WORKERS:-2}" \
        -config "$tmp" -metadir "states/$cfg.$w" Model.tla > "$log" 2>&1
    if grep -q "is violated" "$log"; then printf '%-20s reached, trace of %s states\n' "$w" "$(grep -c '^State [0-9]*: <' "$log")"
    elif grep -q "No error" "$log"; then printf '%-20s NOT REACHED\n' "$w"
    else printf '%-20s ERROR see %s\n' "$w" "$log"; fi
    rm -rf "states/$cfg.$w" "$tmp"
done
rmdir states 2>/dev/null
exit 0
