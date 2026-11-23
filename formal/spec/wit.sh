#!/bin/bash
# Checks witnesses: behaviors a config must reach. Each witness is the
# negation of a behavior, so each must be violated.
#
#   ./wit.sh Tree W_Compensated W_ChildSealed    the named witnesses of Tree
#   ./wit.sh all                                 every line of witnesses.txt
#
# Prints one line per witness with the length of the trace found, in the order
# witnesses finish. JOBS witnesses run at once (default 8), each with WORKERS
# TLC workers (default 2) and a Java heap of HEAP (default 6g). Keep
# JOBS * WORKERS at or under the cores you are allowed.
cd "$(dirname "$0")" || exit 1
JAVA=${JAVA:-/opt/homebrew/opt/openjdk/bin/java}
JAR=$(cd .. && pwd)/.tools/tla2tools.jar
mkdir -p out

one() {
    cfg=$1; w=$2
    tmp=out/$cfg.$w.cfg
    awk '/^(INVARIANTS|PROPERTIES)/{exit} {print}' "$cfg.cfg" | sed 's/^SPECIFICATION .*/SPECIFICATION Spec/' > "$tmp"
    # A witness written as [][...]_vars is an action property.
    if awk -v w="$w" '/^W_/ && $1 != w {f = 0} $1 == w && $2 == "==" {f = 1} f && /\[\]\[/ {y = 1} END {exit !y}' Model.tla
    then echo "PROPERTIES $w" >> "$tmp"
    else echo "INVARIANTS $w" >> "$tmp"
    fi
    log=out/$cfg.$w.log
    meta=states/$cfg.$w
    rm -rf "$meta"; mkdir -p "$meta/tmp"
    "$JAVA" -XX:+UseParallelGC "-Xmx${HEAP:-6g}" "-Djava.io.tmpdir=$meta/tmp" -cp "$JAR" tlc2.TLC -deadlock \
        -workers "${WORKERS:-2}" -config "$tmp" -metadir "$meta" Model.tla > "$log" 2>&1
    if grep -q "is violated" "$log"; then printf '%-13s %-24s reached, trace of %s states\n' "$cfg" "$w" "$(grep -c '^State [0-9]*: <' "$log")"
    elif grep -q "No error" "$log"; then printf '%-13s %-24s NOT REACHED\n' "$cfg" "$w"
    else printf '%-13s %-24s ERROR see %s\n' "$cfg" "$w" "$log"; fi
    rm -rf "$meta" "$tmp"
}

export -f one
export JAVA JAR WORKERS HEAP

if [ "$1" = all ]; then
    grep -v '^#' witnesses.txt | awk 'NF >= 2 {print $1, $2}'
else
    cfg=$1; shift
    for w in "$@"; do echo "$cfg $w"; done
fi | xargs -P "${JOBS:-8}" -L 1 bash -c 'one "$1" "$2"' _
rmdir states 2>/dev/null
exit 0
