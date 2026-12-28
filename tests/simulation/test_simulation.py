"""The simulator finds what it should, and depends on nothing but its schedule."""

import asyncio
import os
import subprocess
import sys
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pytest

from mz_workflows_runtime.replay import Fingerprint, replay

from .generate import FAMILIES, PATHS, explore, healthy, healthy_control, scenario
from .run import Result, run
from .schedule import Fault, Schedule, Switch, Worker
from .search import alike, shrink

REGRESSIONS = sorted(Path(__file__).parent.glob("regressions/*.json"))
ROOT = Path(__file__).parents[2]


@pytest.mark.parametrize("path", REGRESSIONS, ids=[path.stem for path in REGRESSIONS])
def test_regression(path):
    """Each file is the smallest schedule that once broke the property in its note."""
    schedule = Schedule.load(path.read_text())
    assert not run(schedule).broken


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
        for schedule in (scenario(seed), explore(seed)):
            assert Schedule.load(schedule.dump()) == schedule


def test_generated_population():
    """Check combinations across a range, independent of which seed supplied them."""
    plans = [scenario(i) for i in range(512)]
    assert any(p.rate and any(w.until and w.process for w in p.workers) and p.switches for p in plans)
    assert any(not p.clerk and p.faults for p in plans)
    for plan in plans:
        control = healthy_control(plan)
        assert not control.moods and not control.faults
        assert all(not w.killed and w.code == w.build for w in control.workers)
        assert all(e.row["cents"] >= 0 for e in control.edits if e.table == "app.prices" and e.row)


@pytest.mark.parametrize("family", FAMILIES)
def test_workload_and_replay(family, tmp_path):
    """Exercise each application with interference, then replay exactly the same engine inputs."""
    schedule = explore(FAMILIES.index(family), family)
    journal = tmp_path / "journal"
    result = run(schedule, journal)
    assert not result.broken, (schedule.note, result.broken)
    assert ("fulfil", "quote") in result.answers
    witness = {
        "booking": "a booking settled",
        "lookup": "a booking settled",
        "market": "a sale bound",
        "tour": "a saga was ",
        "decisions": "a page bound",
        "agents": "an agent called a tool",
        "warehouse": "a warehouse count",
        "accounting": "a metered job",
        "timers": "a deadline passed",
        "graph": "a grouped observation reached a reader",
        "recovery": "an evaluation retried after its pause",
        "isolation": "a suspended job answered alone under contention",
        "links": "a worker left on a slow connection",
        "packets": "a worker sent a multi-piece frame",
        "proposals": "accepted an altered reply",
        "builds": "refused a worker with another digest",
        "supplies": "a request waited for a missing number",
        "settlements": "a person settled a call",
        "replacements": "a refused replacement left what was there",
        "keys": "similar keys had accounts of their own",
    }[family]
    assert any(event.startswith(witness) for event in result.reached), schedule.note
    check_replay(journal, result.fingerprint)


SCRIPT = """
import sys
from tests.simulation.schedule import Schedule
from tests.simulation.run import run
print(run(Schedule.load(sys.stdin.read())).fingerprint)
"""


@pytest.mark.parametrize("schedule", [healthy(4), explore(1)], ids=["healthy", "faults"])
def test_a_run_depends_only_on_its_schedule(schedule, tmp_path):
    """The live engine, other processes with other hash seeds and a replay of the journal do the same."""
    journal = tmp_path / "journal"
    here = run(schedule, journal).fingerprint
    for hashes in ("1", "2"):
        again = subprocess.run(
            [sys.executable, "-c", SCRIPT],
            input=schedule.dump(),
            env={**os.environ, "PYTHONHASHSEED": hashes},
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        assert again.stdout.strip() == here
    check_replay(journal, here)


def check_replay(journal, here):
    for threads in (1, 2, 4):
        fingerprint = Fingerprint()
        asyncio.run(replay(journal, fingerprint.see, threads))
        assert str(fingerprint) == here


def test_shrinking_keeps_a_worker_for_the_active_build():
    """An order that waits for a worker of the active build has no answer, and that would pass for lost work."""
    schedule = Schedule(PATHS["price"], (Worker(), Worker(build=2, code=2)), switches=(Switch(at=100, build=2),))
    assert all(less.served() for less in schedule.smaller())
    assert not replace(schedule, workers=schedule.workers[:1]).served()


def test_shrinking_keeps_only_what_matters():
    """Several rows, workers and faults. Only one fault does what we look for."""
    faults = (Fault(0, "send", 3, "stall", 20), Fault(0, "send", 4, "repeat"), Fault(0, "recv", 9, "stall", 20))
    small = shrink(replace(healthy(4), faults=faults), lambda result: result.reached["repeat at send"] > 0)
    assert small.faults == (Fault(0, "send", 1, "repeat"),)
    assert len(small.workers) == 1 and not small.edits


def result(*broken: str, reached: tuple[str, ...] = ()) -> Result:
    return Result(broken=[(name, "") for name in broken], reached=Counter(reached))


def test_shrinking_keeps_the_cause():
    """The same property can break for another reason, or together with others."""
    lie, wait = "accepted an altered reply", "a request waited for a missing number"
    still = alike(result("progress", "balanced", reached=(lie, "a page bound")), "progress")
    assert still(result("progress", reached=(lie,)))
    assert still(result("progress", "balanced", reached=(lie,)))
    assert not still(result("balanced", reached=(lie,)))
    assert not still(result("progress"))
    assert not still(result("progress", reached=(lie, wait)))
    assert not still(result("progress", "same end", reached=(lie,)))
