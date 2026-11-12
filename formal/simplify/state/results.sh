#!/bin/bash
# Prints one line per TLC log in out/: the verdict, the distinct states, the
# depth and the time TLC reports. Reads logs only.
cd "$(dirname "$0")" || exit 1
for log in out/*.log; do
    n=$(basename "$log" .log)
    case $n in *.W_*|spd) continue;; esac
    if grep -q "No error has been found" "$log"; then v="holds"
    elif grep -q "Invariant .* is violated" "$log"; then v="VIOLATED $(sed -n 's/.*Invariant \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Action property .* is violated" "$log"; then v="VIOLATED $(sed -n 's/.*Action property \(.*\) is violated.*/\1/p' "$log" | head -1)"
    elif grep -q "Temporal properties were violated" "$log"; then v="VIOLATED (temporal)"
    else v="not finished"
    fi
    s=$(sed -n 's/.* \([0-9]*\) distinct states found.*/\1/p' "$log" | tail -1)
    d=$(sed -n 's/.*depth of the complete state graph search is \([0-9]*\).*/\1/p' "$log" | tail -1)
    t=$(sed -n 's/^Finished in \(.*\) at .*/\1/p' "$log" | tail -1)
    printf '%-10s %-32s %10s states  depth %-3s  %s\n' "$n" "$v" "$s" "$d" "$t"
done
