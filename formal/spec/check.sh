#!/bin/bash
# Runs TLC on Model.tla with each named config, or with every *.cfg here, and
# prints one line per config: the verdict, the distinct states and the depth.
# Full TLC output goes to out/<name>.log.
#
#   ./check.sh               every config
#   ./check.sh Tree Full     Tree.cfg and Full.cfg
#
# A config runs on Model.tla unless a line `\* MODULE <name>` names another module.
# A config whose name starts with Mut_ switches one rule off, and one whose
# name contains _Witness, or Peek_Lag, checks a property that is false of
# the model. Both are expected to be violated. The last column says whether the verdict is
# the expected one: ok, or UNEXPECTED.
#
# JOBS configs run at once (default 4), each with WORKERS TLC workers
# (default 4) and a Java heap of HEAP (default 8g). Keep JOBS * WORKERS at or
# under the cores you are allowed. Configs start largest first, by the states
# of their last log in out/, and a config with no log starts before all of
# them, so the longest runs do not start last. Lines print in the order
# configs finish.
cd "$(dirname "$0")" || exit 1
JAVA=${JAVA:-/opt/homebrew/opt/openjdk/bin/java}
JAR=$(cd .. && pwd)/.tools/tla2tools.jar
names=("$@")
if [ ${#names[@]} -eq 0 ]; then
    for f in *.cfg; do names+=("${f%.cfg}"); done
fi
mkdir -p out states

# Largest first: the distinct states of each config's last run, unknown first.
sized() {
    for n in "$@"; do
        st=$(sed -n 's/.* \([0-9]*\) distinct states found.*/\1/p' "out/$n.log" 2>/dev/null | tail -1)
        printf '%s %s\n' "${st:-999999999999}" "$n"
    done | sort -rn | cut -d' ' -f2
}

run() {
    n=$1
    log=out/$n.log
    meta=states/$n
    module=$(sed -n 's/^\\\* MODULE \(.*\)/\1/p' "$n.cfg" | head -1)
    rm -rf "$meta"
    mkdir -p "$meta/tmp"
    start=$(date +%s)
    # Each run gets its own java.io.tmpdir: TLC copies the standard modules
    # there, and runs that share one directory fail to parse.
    "$JAVA" -XX:+UseParallelGC "-Xmx${HEAP:-8g}" "-Djava.io.tmpdir=$meta/tmp" -cp "$JAR" tlc2.TLC -deadlock \
        -workers "${WORKERS:-4}" -config "$n.cfg" -metadir "$meta" "${module:-Model}.tla" > "$log" 2>&1
    secs=$(( $(date +%s) - start ))
    if grep -q "No error has been found" "$log"; then verdict="holds"
    elif grep -q "Invariant .* is violated" "$log"; then verdict="VIOLATED $(sed -n 's/.*Invariant \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Action property .* is violated" "$log"; then verdict="VIOLATED $(sed -n 's/.*Action property \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Temporal properties were violated" "$log"; then verdict="VIOLATED (temporal)"
    else verdict="ERROR, see $log"
    fi
    states=$(sed -n 's/.* \([0-9]*\) distinct states found.*/\1/p' "$log" | tail -1)
    depth=$(sed -n 's/.*depth of the complete state graph search is \([0-9]*\).*/\1/p' "$log" | tail -1)
    case "$n" in Mut_*|*_Witness*|Peek_Lag) want=VIOLATED;; *) want=holds;; esac
    case "$verdict" in "$want"*) ok=ok;; *) ok=UNEXPECTED;; esac
    printf '%-24s %-34s %11s states  depth %-4s %5ss  %s\n' "$n" "$verdict" "$states" "$depth" "$secs" "$ok"
    rm -rf "$meta"
}
export -f run
export JAVA JAR WORKERS HEAP

sized "${names[@]}" | xargs -P "${JOBS:-4}" -I{} bash -c 'run "$1"' _ {}
rmdir states 2>/dev/null
exit 0
