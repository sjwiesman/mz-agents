#!/bin/bash
# Runs TLC on Model.tla with each named config, or with every *.cfg here, and
# prints one line per config: the verdict, the distinct states and the depth.
# Full TLC output goes to out/<name>.log.
#
#   ./check.sh               every config
#   ./check.sh Tree Full     Tree.cfg and Full.cfg
#
# A config whose name starts with Mut_ switches one rule off and is expected
# to be violated. HEAP sets the Java heap (default 12g) and WORKERS the number
# of TLC workers (default auto).
cd "$(dirname "$0")" || exit 1
JAVA=${JAVA:-/opt/homebrew/opt/openjdk/bin/java}
JAR=../.tools/tla2tools.jar
names=("$@")
if [ ${#names[@]} -eq 0 ]; then
    for f in *.cfg; do names+=("${f%.cfg}"); done
fi
mkdir -p out
for n in "${names[@]}"; do
    log=out/$n.log
    rm -rf "states/$n"
    start=$(date +%s)
    "$JAVA" -XX:+UseParallelGC "-Xmx${HEAP:-12g}" -cp "$JAR" tlc2.TLC -deadlock -workers "${WORKERS:-auto}" \
        -config "$n.cfg" -metadir "states/$n" Model.tla > "$log" 2>&1
    secs=$(( $(date +%s) - start ))
    if grep -q "No error has been found" "$log"; then verdict="holds"
    elif grep -q "Invariant .* is violated" "$log"; then verdict="VIOLATED $(sed -n 's/.*Invariant \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Action property .* is violated" "$log"; then verdict="VIOLATED $(sed -n 's/.*Action property \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Temporal properties were violated" "$log"; then verdict="VIOLATED (temporal)"
    else verdict="ERROR, see $log"
    fi
    states=$(sed -n 's/.* \([0-9]*\) distinct states found.*/\1/p' "$log" | tail -1)
    depth=$(sed -n 's/.*depth of the complete state graph search is \([0-9]*\).*/\1/p' "$log" | tail -1)
    printf '%-18s %-34s %11s states  depth %-4s %5ss\n' "$n" "$verdict" "$states" "$depth" "$secs"
    rm -rf "states/$n"
done
rmdir states 2>/dev/null
exit 0
