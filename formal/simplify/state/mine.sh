#!/bin/bash
# Lists, or with `kill` stops, the TLC runs whose working directory is this one.
here=$(cd "$(dirname "$0")" && pwd)
for p in $(pgrep -f tlc2.TLC); do
    d=$(lsof -a -p "$p" -d cwd -Fn 2>/dev/null | grep '^n' | cut -c2-)
    [ "$d" = "$here" ] || continue
    echo "$p $(ps -o args= -p "$p" | sed 's/.*-config //' | cut -d' ' -f1)"
    if [ "$1" = kill ]; then
        pp=$(ps -o ppid= -p "$p" | tr -d ' '); gp=$(ps -o ppid= -p "$pp" | tr -d ' ')
        case "$(ps -o args= -p "$gp")" in xargs*) kill "$gp" 2>/dev/null;; esac
        kill "$pp" "$p" 2>/dev/null
    fi
done
