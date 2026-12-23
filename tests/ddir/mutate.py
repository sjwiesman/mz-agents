"""Check that tests notice small edits to a DDP collection function.

    uv run python -m tests.ddir.mutate check_saga tests/ddir/functions/test_sagas.py

ddir-mutate edits one operator at a time, for example gt to ge. Each edit that leaves the tests
passing is printed with its source line. The exit code is 0 when the tests catch every edit, 1 when
some survive and 2 when a run is inconclusive.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from mz_workflows.runtime import programs

ROOT = Path(__file__).parents[2]
VENDOR = ROOT / "vendor/differential-dataflow"
# ddir-mutate reads one file. A comment before each part lets a mutant go back to the files that
# engine.program and the function fixtures read.
MARK = "-- file: "
# The planner needs a number where engine.program substitutes the worker count.
WORKERS, LIMIT = "limit WORKERS,", "limit 1000003,"


def join() -> str:
    parts = (*programs.DEFINITIONS, *(f"program/{part}" for part in programs.PARTS))
    return "".join(f"{MARK}{part}\n{programs.source(part)}\n" for part in parts).replace(WORKERS, LIMIT)


def split(text: str, root: Path):
    shutil.copytree(programs.DDP_ROOT, root, dirs_exist_ok=True)
    _, *pieces = re.split(rf"^{MARK}(.+)\n", text.replace(LIMIT, WORKERS), flags=re.MULTILINE)
    for part, body in zip(pieces[::2], pieces[1::2], strict=True):
        (root / f"{part}.ddp").write_text(body.removesuffix("\n"), encoding="utf-8")


def locate(text: str, line: int) -> str:
    before = text.splitlines()[:line]
    start = max(i for i, row in enumerate(before) if row.startswith(MARK))
    path = programs.DDP_ROOT / f"{before[start].removeprefix(MARK)}.ddp"
    return f"{path.relative_to(ROOT)}:{line - start - 1}"


def build() -> Path:
    # These settings match scripts/build_ddir.sh --release.
    packages = ("-p", "ddir-server", "-p", "ddir-mutate")
    subprocess.run(
        ["cargo", "build", "--release", "--locked", "--quiet", "--target-dir", "target", *packages],
        cwd=VENDOR,
        env=os.environ | {"CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS": "true"},
        check=True,
    )
    return VENDOR / "target/release"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("function", help="collection function to edit")
    parser.add_argument("tests", nargs="+", help="pytest files or test IDs that need no Materialize")
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    release = build()
    text = join()
    with TemporaryDirectory(prefix="mutate-") as temp:
        program, manifest = Path(temp, "program.ddp"), Path(temp, "tests.json")
        program.write_text(text, encoding="utf-8")
        pytest = [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider"]
        manifest.write_text(json.dumps({test: [*pytest, test] for test in args.tests}))
        options = ("--tool", release / "ddir-mutate", "--function", args.function, "--jobs", str(args.jobs))
        run = subprocess.run(
            [sys.executable, VENDOR / "interactive/mutate/run.py", program, manifest, *options],
            cwd=ROOT,
            # A killed test cannot remove its own files, so keep them all in temp.
            env=os.environ | {"MZ_WORKFLOWS_DDIR_SERVER": str(release / "ddir_server"), "TMPDIR": temp},
            stdout=subprocess.PIPE,
            text=True,
        )
    results = [json.loads(line) for line in run.stdout.splitlines()]
    for r in results:
        if r["status"] != "killed":
            edit = f"{' '.join(r['before'].split())!r} -> {r['after']!r}"
            print(f"{r['status']:9} {locate(text, r['line'])} {r['binding']} {edit}")
    print(dict(Counter(r["status"] for r in results)))
    return run.returncode


if __name__ == "__main__":
    sys.exit(main())
