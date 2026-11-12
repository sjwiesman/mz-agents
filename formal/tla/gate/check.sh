#!/bin/bash
# Runs TLC on Gate.tla with each named config, or with every Gate_*.cfg, and
# prints one line per config: the verdict, the distinct states and the depth.
# Full TLC output goes to states/<name>.log.
#
#   ./check.sh                 every config
#   ./check.sh solo retry      Gate_solo.cfg and Gate_retry.cfg
cd "$(dirname "$0")" || exit 1
JAVA=${JAVA:-/opt/homebrew/opt/openjdk/bin/java}
names=("$@")
if [ ${#names[@]} -eq 0 ]; then
    for f in Gate_*.cfg; do f=${f#Gate_}; names+=("${f%.cfg}"); done
fi
mkdir -p states
for n in "${names[@]}"; do
    log=states/$n.log
    "$JAVA" -XX:+UseParallelGC -cp ../../.tools/tla2tools.jar tlc2.TLC -deadlock -workers auto \
        -config "Gate_$n.cfg" -metadir "states/$n" Gate.tla > "$log" 2>&1
    if grep -q "No error has been found" "$log"; then verdict="holds"
    elif grep -q "Invariant .* is violated" "$log"; then verdict="VIOLATED $(sed -n 's/.*Invariant \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Temporal properties were violated" "$log"; then verdict="VIOLATED (temporal)"
    else verdict="ERROR, see $log"
    fi
    states=$(sed -n 's/.* \([0-9]*\) distinct states found.*/\1/p' "$log" | tail -1)
    depth=$(sed -n 's/.*depth of the complete state graph search is \([0-9]*\).*/\1/p' "$log" | tail -1)
    printf '%-20s %-34s %10s states  depth %s\n' "$n" "$verdict" "$states" "$depth"
done
