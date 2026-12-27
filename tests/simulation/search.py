"""Search for schedules that break a property, and make them small.

    python -m tests.simulation.search faults            strike once at every event of every path
    python -m tests.simulation.search switches         activate and roll back at every moment of every path
    python -m tests.simulation.search random -s 600     random schedules for ten minutes
    python -m tests.simulation.search replay FILE       run one saved schedule again
    python -m tests.simulation.search shrink FILE       find a smaller one that breaks the same property

A search saves the smallest schedule that it finds for each broken property. Move one that shows a bug to
tests/simulation/regressions.
"""

import argparse
import logging
import math
import os
import sys
import time
import traceback
from collections import Counter
from collections.abc import Callable, Iterable
from concurrent.futures import FIRST_COMPLETED, Executor, ProcessPoolExecutor, wait
from hashlib import sha256
from itertools import chain, count
from pathlib import Path

from .generate import enumerate_faults, enumerate_moods, enumerate_switches, healthy, scenario
from .run import SOMETIMES, Result, run
from .schedule import Schedule

# How many seconds a search spends on making its schedules smaller. The command shrink goes on from there.
SHRINKING = 300


def attempt(schedule: Schedule) -> tuple[Schedule, Result]:
    logging.disable(logging.CRITICAL)
    try:
        return schedule, run(schedule)
    except Exception as error:  # noqa: BLE001 - the search goes on
        # A bug of the simulator must not look like a clean run.
        result = Result()
        result.broke("simulator", "".join(traceback.format_exception(error)[-3:]))
        return schedule, result


def shrink(schedule: Schedule, still: Callable[[Result], bool], budget: int = 400, end: float = math.inf) -> Schedule:
    """Drop one thing after another while the result still shows what we look for, at most until the time end."""
    left = budget
    while left > 0 and time.time() < end:
        for less in schedule.smaller():
            left -= 1
            if still(attempt(less)[1]):
                schedule = less
                break
            if left <= 0 or time.time() > end:
                break
        else:
            break
    return schedule


def breaks(name: str) -> Callable[[Result], bool]:
    return lambda result: name in result.properties


def _shrink(job: tuple[Schedule, str, float]) -> tuple[Schedule, str]:
    schedule, name, end = job
    return shrink(schedule, breaks(name), end=end), name


def attempts(pool: Executor, schedules: Iterable[Schedule], jobs: int, seconds: float | None):
    """Run schedules as they are generated. A generator can be endless."""
    end = time.monotonic() + seconds if seconds else None
    source, running = iter(schedules), set()
    while True:
        while len(running) < 2 * jobs and not (end and time.monotonic() > end):
            schedule = next(source, None)
            if schedule is None:
                break
            running.add(pool.submit(attempt, schedule))
        if not running:
            return
        done, running = wait(running, return_when=FIRST_COMPLETED)
        for future in done:
            yield future.result()


def search(
    schedules: Iterable[Schedule],
    jobs: int,
    out: Path,
    seconds: float | None = None,
    most: int = 1,
    sometimes: bool = False,
) -> int:
    """Run them all. Return how many break something, or if sometimes is set how many situations never came up."""
    begun, runs, bad = time.monotonic(), 0, 0
    told = begun
    reached: Counter[str] = Counter()
    found: dict[str, list[Schedule]] = {}
    with ProcessPoolExecutor(jobs) as pool:
        for schedule, result in attempts(pool, schedules, jobs, seconds):
            runs += 1
            reached.update(result.reached.keys())
            bad += bool(result.broken)
            if result.broken:
                # A long search says at once that there is something to look at.
                name, detail = result.broken[0]
                print(f"run {runs} ({schedule.note}) broke {name}: {detail[:200]}", flush=True)
            if time.monotonic() - told > 60:
                told = time.monotonic()
                print(f"{runs} runs in {told - begun:.0f} s", flush=True)
            for name in result.properties:
                found.setdefault(name, []).append(schedule)
        print(f"{runs} runs in {time.monotonic() - begun:.0f} s, {bad} broke a property")
        for what, n in sorted(reached.items()):
            print(f"  reached in {n:5} runs: {what}")
        for what in (missed := sorted(SOMETIMES - reached.keys())):
            print(f"  never reached: {what}")
        # A run that makes no progress takes a minute, and hundreds of them would outlast the CI job.
        end = time.time() + SHRINKING
        work = [
            (schedule, name, end)
            for name, broken in found.items()
            for schedule in sorted(broken, key=lambda s: len(s.dump()))[:most]
        ]
        out.mkdir(parents=True, exist_ok=True)
        for schedule, name in pool.map(_shrink, work):
            text = schedule.dump()
            path = out / f"{name.replace(' ', '-')}-{sha256(text.encode()).hexdigest()[:8]}.json"
            path.write_text(text + "\n")
            print(f"\n{name} broke in {len(found[name])} runs. The smallest is {path}")
            describe(schedule, attempt(schedule)[1])
    return bad + (len(missed) if sometimes else 0)


def describe(schedule: Schedule, result: Result):
    for edit in schedule.edits:
        print(f"  {edit.at:5} ms  {edit.table} {edit.key} = {edit.row}")
    for item in (*schedule.workers, *schedule.switches, *schedule.faults, *schedule.moods):
        print(f"            {item}")
    for name, detail in result.broken:
        print(f"  BROKEN    {name}: {detail}")


def main() -> int:
    parser = argparse.ArgumentParser(prog="search", description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("faults", "switches", "random"):
        command = commands.add_parser(name)
        command.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 1)
        command.add_argument("-s", "--seconds", type=float)
        command.add_argument("-o", "--out", type=Path, default=Path("tests/simulation/found"))
        command.add_argument("--most", type=int, default=1, help="Schedules to shrink for each property")
        command.add_argument("--start", type=int, default=1, help="The first seed")
        command.add_argument("-n", "--count", type=int, help="How many seeds")
        command.add_argument("--healthy", action="store_true", help="Leave out every fault")
        command.add_argument("--sometimes", action="store_true", help="Fail if a situation never came up")
    for name in ("replay", "shrink"):
        command = commands.add_parser(name)
        command.add_argument("file", type=Path)
        command.add_argument("--property")
        command.add_argument("--journal", type=Path)
    opts = parser.parse_args()
    if opts.command in ("faults", "switches", "random"):
        if opts.command == "faults":
            schedules = chain(enumerate_moods(), enumerate_faults())
        elif opts.command == "switches":
            schedules = enumerate_switches()
        else:
            seeds = range(opts.start, opts.start + opts.count) if opts.count else count(opts.start)
            schedules = map(healthy if opts.healthy else scenario, seeds)
        return int(search(schedules, opts.jobs, opts.out, opts.seconds, opts.most, opts.sometimes) > 0)
    schedule = Schedule.load(opts.file.read_text())
    if opts.command == "shrink":
        name = opts.property or sorted(run(schedule).properties)[0]
        schedule = shrink(schedule, breaks(name))
        print(schedule.dump())
    result = run(schedule, opts.journal)
    describe(schedule, result)
    return int(bool(result.broken))


if __name__ == "__main__":
    sys.exit(main())
