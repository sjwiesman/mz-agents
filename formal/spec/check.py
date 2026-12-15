"""Run each TLC case in isolation and require the specified verdict."""

import argparse
import os
import re
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

BREW = "/opt/homebrew/opt/openjdk/bin/java"
JAVA = os.environ.get("JAVA", BREW if Path(BREW).exists() else "java")
JAR = Path(os.environ.get("TLA2TOOLS", "../.tools/tla2tools.jar")).resolve()


def cases(research):
    for path in sorted(Path.cwd().glob("*.cfg")):
        if (path.stem in {"Freeze", "Capacity", "Hold"}) != research:
            continue
        config = path.read_text()
        source = path.with_suffix(".tla")
        yield path.stem, (source, config, None)
        for line in config.splitlines():
            if line.startswith(r"\* TEST"):
                _, _, name, rule, expected = line.split()
                if rule == "-":
                    variant = config + f"\nINVARIANT {expected}\n"
                else:
                    variant = config.replace("Off = {}", f'Off = {{"{rule}"}}')
                yield name, (source, variant, expected)


def check(item):
    name, (source, config, expected) = item
    log = Path("out") / f"{name}.log"
    # TLC extracts standard modules and writes counterexample files in its workspace.
    with TemporaryDirectory() as tmp:
        shutil.copy(source, tmp)
        (Path(tmp) / "case.cfg").write_text(config)
        command = [
            JAVA,
            "-XX:+UseParallelGC",
            "-Xmx1g",
            f"-Djava.io.tmpdir={tmp}",
            "-cp",
            str(JAR),
            "tlc2.TLC",
            "-deadlock",
            "-workers",
            "1",
            "-config",
            "case.cfg",
            source.name,
        ]
        with log.open("w") as output:
            result = subprocess.run(command, cwd=tmp, stdout=output, stderr=subprocess.STDOUT)
    report = log.read_text()
    violation = re.search(r"^Error: (Invariant|Action property) (\w+) is violated", report, re.M)
    if expected is None:
        ok = result.returncode == 0 and "No error has been found" in report
    elif expected == "Drains":
        # TLC reports the sole liveness property without its name.
        ok = result.returncode == 13 and "Error: Temporal properties were violated" in report
    else:
        ok = violation and violation[2] == expected and result.returncode == (12 if violation[1] == "Invariant" else 13)
    if ok:
        print(f"{name}: {expected + ' violated' if expected else 'holds'}", flush=True)
    else:
        print(f"{name}: unexpected result (exit {result.returncode}), see {log}", flush=True)
    return bool(ok)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--research", action="store_true", help="select the research experiments")
    parser.add_argument("names", nargs="*")
    args = parser.parse_args()
    if {p.stem for p in Path.cwd().glob("*.tla")} != {p.stem for p in Path.cwd().glob("*.cfg")}:
        parser.error("each TLC module needs a matching configuration")
    available = {}
    for name, case in cases(args.research):
        if name in available:
            parser.error(f"duplicate case {name}")
        available[name] = case
    for name in args.names:
        if name not in available:
            parser.error(f"unknown case {name}")
    if not JAR.is_file():
        parser.error(f"missing {JAR}, see formal/MODEL.md")
    selected = {n: available[n] for n in args.names} if args.names else available
    if not selected:
        parser.error("no configurations selected")
    Path("out").mkdir(exist_ok=True)
    with ThreadPoolExecutor(int(os.environ.get("JOBS", "4"))) as pool:
        results = list(pool.map(check, selected.items()))
    return int(not all(results))


if __name__ == "__main__":
    raise SystemExit(main())
