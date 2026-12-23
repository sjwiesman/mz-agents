"""Run DDP mutants against a manifest of independent test commands (Python 3.10+, POSIX)."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
import time

HIT = re.compile(rb"\[(ddirmut_[0-9a-f]{16})_(?:in|out)\] keys=")


def execute(argv, program, timeout, probe=False):
    """Keep test output out of the report, including data printed by inspect."""
    env = dict(os.environ, DDIR_PROGRAM=str(program))
    env.pop("DDIR_PROGRAM_DIR", None)
    if program.with_suffix("").is_dir():
        env["DDIR_PROGRAM_DIR"] = str(program.with_suffix(""))
    # A file, unlike a pipe, does not wait on children that outlive the test.
    with TemporaryFile() as log:
        with subprocess.Popen(
            argv, env=env,
            start_new_session=True, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=log if probe else subprocess.DEVNULL,
        ) as proc:
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                return "timeout", set()
            finally:
                # The test may leave a server behind, or a nonconverging dataflow.
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass  # Nothing left. macOS reports EPERM for unreaped children.
        log.seek(0)
        hits = {hit.decode() for hit in HIT.findall(log.read())}
    return {0: "pass", 1: "killed"}.get(proc.returncode, "error"), hits


def campaign(args, directory):
    tests = json.loads(args.tests.read_text())
    if not isinstance(tests, dict) or not tests or not all(
        name and isinstance(cmd, list) and cmd and all(isinstance(s, str) for s in cmd)
        for name, cmd in tests.items()
    ):
        raise ValueError("expected a nonempty JSON object of test names to argument lists")
    previous = {}
    if args.history and args.history.exists():
        previous = json.loads(args.history.read_text())
        if not isinstance(previous, dict):
            raise ValueError("invalid history file")
    original = [path.read_bytes() for path in args.program]

    def assemble(command):
        """The whole program in one file and, if it has several, a directory of them."""
        path = directory / f"{command}.ddp"
        split = ["--out", path.with_suffix("")] if len(args.program) > 1 else []
        with path.open("wb") as out:
            subprocess.run([args.tool, command, *split, *args.program], stdout=out, check=True)
        return path

    baseline = assemble("join")
    elapsed = {}
    for name, command in tests.items():
        start = time.monotonic()
        status, _ = execute(command, baseline, args.timeout)
        if status != "pass":
            raise ValueError(f"baseline failed in {name} ({status}), aborting")
        elapsed[name] = time.monotonic() - start

    hits = {name: set() for name in tests}
    if args.coverage:
        instrumented = assemble("instrument")
        for name, command in tests.items():
            status, hits[name] = execute(command, instrumented, args.timeout, probe=True)
            if status != "pass":
                raise ValueError(f"instrumented baseline failed in {name} ({status})")
        if not any(hits.values()):
            print("No coverage hits. Check that tests forward server stderr.", file=sys.stderr)

    mutants = directory / "mutants"
    prepare = [args.tool, "prepare", "--out", mutants, "--jobs", str(args.jobs), *args.program]
    for field in ("binding", "function", "changed_since", "scope", "operators"):
        if value := getattr(args, field):
            prepare.extend(["--" + field.replace("_", "-"), value])
    records = [json.loads(line) for line in subprocess.check_output(prepare).splitlines()]
    if [path.read_bytes() for path in args.program] != original:
        raise ValueError("program changed during preparation")

    def run_one(record):
        if record["status"] != "ready":
            return record
        mid = record["id"]
        covered = [name for name in tests if record["probe"] in hits[name]]
        ordered = sorted(tests, key=lambda name: (
            previous.get(mid) != name, name not in covered, elapsed[name], name,
        ))
        tried = []
        for name in ordered:
            tried.append(name)
            status, _ = execute(tests[name], mutants / f"{mid}.ddp", args.timeout)
            if status != "pass":
                return dict(record, status=status, test=name, tried=tried, covered=covered)
        return dict(record, status="survived", tried=tried, covered=covered)

    counts = Counter()
    history = previous.copy()
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        for result in pool.map(run_one, records):
            counts[result["status"]] += 1
            if result["status"] == "killed":
                history[result["id"]] = result["test"]
            print(json.dumps(result), flush=True)
    if args.history:
        args.history.write_text(json.dumps(history, sort_keys=True) + "\n")
    print(f"{len(records)} candidates {dict(counts)}", file=sys.stderr)
    if counts["error"] or counts["timeout"]:
        return 2
    return int(counts["survived"] > 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("program", type=Path, nargs="+",
                        help="a DDP file, or several to join in this order")
    parser.add_argument("tests", type=Path, help="JSON object of test names to commands")
    parser.add_argument("--tool", default="target/debug/ddir-mutate")
    parser.add_argument("--timeout", type=float, default=30, help="seconds per test")
    parser.add_argument("--jobs", type=int, default=1, help="mutants to plan or run at once")
    parser.add_argument("--coverage", action="store_true", help="try tests that reach the edit first (they must forward server stderr)")
    parser.add_argument("--history", type=Path, help="JSON cache of prior killing tests")
    select = parser.add_mutually_exclusive_group()
    select.add_argument("--binding")
    select.add_argument("--function")
    select.add_argument("--changed-since")
    parser.add_argument("--scope", choices=["binding", "scc", "neighbors"],
                        help="also mutate the feedback cycle (scc) or direct inputs and consumers")
    parser.add_argument("--operators", help="comma-separated families, listed by ddir-mutate --help")
    args = parser.parse_args()
    if args.timeout <= 0 or args.jobs <= 0:
        parser.error("timeout and jobs must be positive")
    if args.history and args.history.resolve() in {
        path.resolve() for path in [*args.program, args.tests]
    }:
        parser.error("history must be separate from the program and manifest")
    try:
        with TemporaryDirectory() as temp:
            return campaign(args, Path(temp).resolve())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    sys.exit(main())
