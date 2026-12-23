"""Check that tests notice small edits to a DDP collection function.

    uv run python -m tests.ddir.mutate check_saga tests/ddir/functions/test_sagas.py

ddir-mutate edits one operator at a time, for example gt to ge. Each edit that leaves the tests
passing is printed with its source line. The exit code is 0 when the tests catch every edit, 1 when
some survive and 2 when a run is inconclusive.
"""

import argparse
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from mz_workflows.runtime import programs

ROOT = Path(__file__).parents[2]
VENDOR = ROOT / "vendor/differential-dataflow"
# The planner needs a number where engine.program substitutes the worker count.
WORKERS, LIMIT = "limit WORKERS,", "limit 1000003,"


def copy(source: Path, target: Path, old: str, new: str):
    """Copy DDP files, replacing one worker limit with the other."""
    for path in source.rglob("*.ddp"):
        out = target / path.relative_to(source)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(path.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")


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
    files = [f"{part}.ddp" for part in (*programs.DEFINITIONS, *(f"program/{part}" for part in programs.PARTS))]
    with TemporaryDirectory(prefix="mutate-") as temp:
        program, manifest = Path(temp, "program"), Path(temp, "tests.json")
        copy(programs.DDP_ROOT, program, WORKERS, LIMIT)
        # The tool resolves its files from the working directory. The tests run from the repository.
        pytest = ["sh", "-c", 'cd "$0" && exec "$@"', str(ROOT), sys.executable, "-m", "pytest"]
        pytest += ["-x", "-q", "-p", "no:cacheprovider"]
        manifest.write_text(json.dumps({test: [*pytest, test] for test in args.tests}))
        options = ("--tool", release / "ddir-mutate", "--function", args.function, "--jobs", str(args.jobs))
        run = subprocess.run(
            [sys.executable, VENDOR / "interactive/mutate/run.py", *files, manifest, *options],
            cwd=program,
            # A killed test cannot remove its own files, so keep them all in temp.
            env=os.environ | {"MZ_WORKFLOWS_DDIR_SERVER": str(release / "ddir_server"), "TMPDIR": temp},
            stdout=subprocess.PIPE,
            text=True,
        )
    results = [json.loads(line) for line in run.stdout.splitlines()]
    for r in results:
        # The planner rejects invalid edits and reports edits that share a plan with another.
        if r["status"] not in ("killed", "invalid", "unchanged", "duplicate"):
            path = (programs.DDP_ROOT / r["file"]).relative_to(ROOT)
            edit = f"{' '.join(r['before'].split())!r} -> {r['after']!r}"
            print(f"{r['status']:9} {path}:{r['line']} {r['binding']} {edit}")
    print(dict(Counter(r["status"] for r in results)))
    return run.returncode


if __name__ == "__main__":
    sys.exit(main())
