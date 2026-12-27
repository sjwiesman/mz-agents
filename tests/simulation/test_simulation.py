"""The simulator finds what it should, and depends on nothing but its schedule."""

import asyncio
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from mz_workflows_runtime.replay import Fingerprint, replay

from .generate import PATHS, healthy, scenario
from .run import run
from .schedule import Fault, Schedule
from .search import shrink

REGRESSIONS = sorted(Path(__file__).parent.glob("regressions/*.json"))
ROOT = Path(__file__).parents[2]

# The runtime does not handle these yet. docs/plans/2026-12-27-worker-failure-and-simulation.md says when it will.
KNOWN = {
    "exception-in-one-row",
    "idle-worker-dies",
    "observable-raises-once",
    "replacement-is-refused",
    "same-build-other-code",
    "worker-dies-after-the-call",
}


@pytest.mark.parametrize("path", REGRESSIONS, ids=[path.stem for path in REGRESSIONS])
def test_regression(path):
    """Each file is the smallest schedule that once broke the property in its note."""
    schedule = Schedule.load(path.read_text())
    broken = run(schedule).broken
    if path.stem in KNOWN:
        assert schedule.note in {name for name, _ in broken}
    else:
        assert not broken


@pytest.mark.parametrize("path", PATHS)
def test_nothing_breaks_without_faults(path):
    result = run(Schedule(PATHS[path]))
    assert not result.broken
    assert result.answers


@pytest.mark.parametrize("seed", [2, 3, 5])
def test_random_healthy_schedules(seed):
    assert not run(healthy(seed)).broken


def test_a_schedule_survives_its_file():
    for seed in range(50):
        schedule = scenario(seed)
        assert Schedule.load(schedule.dump()) == schedule


SCRIPT = """
import sys
from tests.simulation.generate import healthy
from tests.simulation.run import run
print(run(healthy(int(sys.argv[1]))).fingerprint)
"""


def test_a_run_depends_only_on_its_schedule(tmp_path):
    """The live engine, other processes with other hash seeds and a replay of the journal do the same."""
    seed, journal = 4, tmp_path / "journal"
    here = run(healthy(seed), journal).fingerprint
    for hashes in ("1", "2"):
        again = subprocess.run(
            [sys.executable, "-c", SCRIPT, str(seed)],
            env={**os.environ, "PYTHONHASHSEED": hashes},
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        assert again.stdout.strip() == here
    for threads in (1, 2, 4):
        fingerprint = Fingerprint()
        asyncio.run(replay(journal, fingerprint.see, threads))
        assert str(fingerprint) == here


def test_shrinking_keeps_only_what_matters():
    """Several rows, workers and faults. Only one fault does what we look for."""
    faults = (Fault(0, "send", 3, "stall", 20), Fault(0, "send", 4, "repeat"), Fault(0, "recv", 9, "stall", 20))
    small = shrink(replace(healthy(4), faults=faults), lambda result: result.reached["repeat at send"] > 0)
    assert small.faults == (Fault(0, "send", 1, "repeat"),)
    assert len(small.workers) == 1 and not small.edits
