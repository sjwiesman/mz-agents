#!/bin/sh
# Checks every property of a config on its own, so each gets its own verdict
# and its own shortest counterexample. TLC stops at the first violation it
# meets, so a config that lists several properties reports only one of them.
#
#   ./check.sh Case_asis            one config
#   ./check.sh                      every config in this directory
#
# Prints one line per property: the verdict, the distinct states and the depth,
# and for a violation the actions of a shortest counterexample, found by a
# second search with one worker. Full TLC output goes to
# out/<config>.<property>.log. WORKERS and HEAP set TLC's workers and Java's heap,
# and PROPS="A B" checks only those properties.
cd "$(dirname "$0")" || exit 1
JAVA=${JAVA:-/opt/homebrew/opt/openjdk/bin/java}
JAR=../../.tools/tla2tools.jar
mkdir -p out
run() {
    rm -rf "states/$cfg.$prop"
    "$JAVA" -XX:+UseParallelGC "-Xmx${HEAP:-6g}" -cp "$JAR" tlc2.TLC -workers "$1" -config "$tmp" \
        -metadir "states/$cfg.$prop" Sealer.tla > "$log" 2>&1
}
[ $# -eq 0 ] && set -- $(ls *.cfg | sed 's/\.cfg$//')
for cfg in "$@"; do
    echo "== $cfg"
    props=${PROPS:-$(awk '/^(INVARIANTS|PROPERTIES)/{p=1; next} /^[A-Z_]+/{p=0} p{print $1}' "$cfg.cfg")}
    for prop in $props; do
        tmp=out/$cfg.$prop.cfg
        awk '/^(INVARIANTS|PROPERTIES)/{exit} {print}' "$cfg.cfg" > "$tmp"
        if [ "$prop" = SealOutputFinal ]; then echo "PROPERTIES $prop" >> "$tmp"; else echo "INVARIANTS $prop" >> "$tmp"; fi
        log=out/$cfg.$prop.log
        run "${WORKERS:-auto}"
        # A search with several workers can report a longer trace than the shortest.
        if grep -q 'is violated' "$log" && [ "${WORKERS:-auto}" != 1 ]; then run 1; fi
        states=$(sed -n 's/.* \([0-9]*\) distinct states found.*/\1/p' "$log" | tail -1)
        depth=$(sed -n 's/^The depth of the complete state graph search is \([0-9]*\).*/\1/p' "$log")
        if grep -q 'No error has been found' "$log"; then
            printf '%-20s holds     %9s states  depth %s\n' "$prop" "$states" "$depth"
        elif grep -q 'is violated' "$log"; then
            steps=$(grep -c '^State [0-9]*: <' "$log")
            printf '%-20s VIOLATED  %9s states  trace of %s states\n' "$prop" "$states" "$steps"
            sed -n 's/^State [0-9]*: <\([A-Za-z]*\) .*/\1/p' "$log" | tr '\n' ' ' | fold -s -w 100 | sed 's/^/    /'
            echo
        else
            printf '%-20s ERROR, see %s\n' "$prop" "$log"
        fi
        rm -rf "states/$cfg.$prop"
    done
done
rmdir states 2>/dev/null
exit 0
