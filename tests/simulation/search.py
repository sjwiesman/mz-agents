"""Search for schedules that break a property, and make them small.

    python -m tests.simulation.search faults            strike once at every event of every path
    python -m tests.simulation.search switches         activate and roll back at every moment of every path
    python -m tests.simulation.search random -s 600     random schedules for ten minutes
    python -m tests.simulation.search explore -n 100   exercise interacting workflows and faults
    python -m tests.simulation.search explore --family programs --sweep 3 -n 1
    python -m tests.simulation.search pairs            strike again on the recovery path
    python -m tests.simulation.search replay FILE       run one saved schedule again
    python -m tests.simulation.search shrink FILE       find a smaller one that breaks the same property

Save every failure before reduction. Use the schedules to diagnose gaps in general properties and generators.
"""

import argparse
import json
import logging
import math
import os
import signal
import sys
import time
import traceback
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, Executor, ProcessPoolExecutor, wait
from hashlib import sha256
from itertools import chain, count, islice
from pathlib import Path

from . import programs
from .generate import (
    FAMILIES,
    enumerate_faults,
    enumerate_moods,
    enumerate_pairs,
    enumerate_switches,
    explore,
    healthy_control,
    scenario,
)
from .run import SOMETIMES, Result, run
from .schedule import Schedule

# How many seconds a search spends on making its schedules smaller. The command shrink goes on from there.
SHRINKING = 300


class Watchdog(BaseException):
    """Interrupt a child blocked in synchronous DDIR I/O, outside virtual time."""


def alarm(signum, frame):
    raise Watchdog("no completion in 180 seconds of wall time")


def attempt(schedule: Schedule) -> tuple[Schedule, Result]:
    logging.disable(logging.CRITICAL)
    old = signal.signal(signal.SIGALRM, alarm)
    signal.alarm(180)
    try:
        return schedule, run(schedule)
    except (Exception, Watchdog) as error:  # noqa: BLE001 - the search goes on
        # A bug of the simulator must not look like a clean run.
        result = Result()
        result.broke(
            "watchdog" if isinstance(error, Watchdog) else "simulator", "".join(traceback.format_exception(error)[-3:])
        )
        return schedule, result
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old)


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


# What can explain a failure, so that a smaller schedule has to show it too. Without that, dropping the row that a
# request needs gives a shorter schedule with the same property and another cause.
TRIGGERS = (
    "accepted an altered reply",
    "a changed proposal took something else",
    "refused a worker with another digest",
    "the active build had no worker that fits",
    "a request waited for a missing number",
    "a key with NUL was refused",
    "a person took an answer back",
    "a call took effect after the runtime had given up on it",
)


def triggers(result: Result) -> list[str]:
    return [what for what in TRIGGERS if result.reached.get(what)]


def alike(original: Result, name: str) -> Callable[[Result], bool]:
    """Whether a run still breaks this property with the triggers of the original, and breaks no other one."""
    cause = set(triggers(original))
    # The unusual waits must not appear either. They would be another reason for the same property.
    waits = {"the active build had no worker that fits", "a request waited for a missing number"} - cause

    def still(result: Result) -> bool:
        here = set(triggers(result))
        return name in result.properties <= original.properties and cause <= here and not waits & here

    return still


def _shrink(job: tuple[Schedule, Result, str, float]) -> tuple[Schedule, Result, str]:
    schedule, original, name, end = job
    return shrink(schedule, alike(original, name), end=end), original, name


def observed(result: Result) -> dict:
    # The reporter refuses a large finding. The report of the original has everything.
    return dict(broken=result.broken[:50], triggers=triggers(result), blocked=result.blocked, ended=result.ended)


def save_minimized(out: Path, schedule: Schedule, name: str, result: Result, original: Result | None = None) -> Path:
    """Pair a replayable schedule with the property it was reduced for and the evidence from replay."""
    text = schedule.dump()
    path = out / f"{name.replace(' ', '-')}-{sha256(text.encode()).hexdigest()[:8]}.json"
    path.write_text(text + "\n")
    report: dict = {"property": name, "details": [detail for prop, detail in result.broken if prop == name]}
    if original:
        introduced = sorted(result.properties - original.properties)
        report |= dict(original=observed(original), reduced=observed(result), introduced=introduced)
    path.with_suffix(".finding").write_text(json.dumps(report) + "\n")
    return path


def attempts(pool: Executor, schedules: Iterable[Schedule], jobs: int, seconds: float | None, sweep: int | None = None):
    """Run schedules as they are generated. A generator can be endless."""
    end = time.monotonic() + seconds if seconds else None
    source, running = iter(schedules), set()
    # Only original schedules discover boundaries. Their variants still run through
    # the normal watchdog, reporting and shrinker, but never spawn further variants.
    controls = set()
    variants: Iterator[Schedule] = iter(())
    while True:
        while len(running) < 2 * jobs and not (end and time.monotonic() > end):
            variant = next(variants, None)
            schedule = variant or next(source, None)
            if schedule is None:
                break
            future = pool.submit(attempt, schedule)
            running.add(future)
            if sweep is not None and variant is None:
                controls.add(future)
        if not running:
            return
        done, running = wait(running, return_when=FIRST_COMPLETED)
        for future in done:
            schedule, result = future.result()
            if sweep is not None:
                label = "timing control" if future in controls else "timing variant"
                result.reached[label] += 1
            yield schedule, result
            if sweep is not None and future in controls:
                controls.remove(future)
                if not result.broken:
                    variants = chain(variants, programs.sweep(schedule, result.boundaries, sweep))


def search(
    schedules: Iterable[Schedule],
    jobs: int,
    out: Path,
    seconds: float | None = None,
    most: int = 1,
    sometimes: bool = False,
    shrink_seconds: int = SHRINKING,
    sweep: int | None = None,
) -> int:
    """Run them all. Return how many break something, or if sometimes is set how many situations never came up."""
    begun, runs, bad = time.monotonic(), 0, 0
    told = begun
    reached: Counter[str] = Counter()
    found: dict[str, list[tuple[Schedule, Result]]] = {}
    by_workload: dict[str, Counter[str]] = {}
    out.mkdir(parents=True, exist_ok=True)
    with ProcessPoolExecutor(jobs) as pool:
        for schedule, result in attempts(pool, schedules, jobs, seconds, sweep):
            runs += 1
            reached.update(result.reached.keys())
            totals = by_workload.setdefault(schedule.workload, Counter())
            totals["runs"] += 1
            totals.update(result.reached.keys())
            bad += bool(result.broken)
            if result.broken:
                raw = schedule.dump()
                path = out / f"original-{sha256(raw.encode()).hexdigest()[:12]}.json"
                path.write_text(raw + "\n")
                path.with_suffix(".report").write_text(
                    json.dumps(
                        dict(
                            broken=result.broken,
                            reached=result.reached,
                            fingerprint=result.fingerprint,
                            triggers=triggers(result),
                            ended=result.ended,
                            **result.evidence,
                        ),
                        indent=1,
                    )
                    + "\n"
                )
                name, detail = result.broken[0]
                print(f"run {runs} ({schedule.note}) broke {name}: {detail[:200]} ({path})", flush=True)
            if time.monotonic() - told > 60:
                told = time.monotonic()
                print(f"{runs} runs in {told - begun:.0f} s", flush=True)
            for name in result.properties:
                found.setdefault(name, []).append((schedule, result))
        print(f"{runs} runs in {time.monotonic() - begun:.0f} s, {bad} broke a property")
        for what, n in sorted(reached.items()):
            print(f"  reached in {n:5} runs: {what}")
        for what in (missed := sorted(SOMETIMES - reached.keys())):
            print(f"  never reached: {what}")
        # A run that makes no progress takes a minute, and hundreds of them would outlast the CI job.
        (out / "coverage.json").write_text(
            json.dumps(dict(runs=runs, broken=bad, missed=missed, workloads=by_workload), indent=1, sort_keys=True)
            + "\n"
        )
        end = time.time() + shrink_seconds
        work = [
            (schedule, original, name, end)
            for name, broken in found.items()
            if shrink_seconds
            for schedule, original in sorted(broken, key=lambda run: len(run[0].dump()))[:most]
        ]
        for schedule, original, name in pool.map(_shrink, work):
            result = attempt(schedule)[1]
            path = save_minimized(out, schedule, name, result, original)
            print(f"\n{name} broke in {len(found[name])} runs. The smallest is {path}")
            describe(schedule, result)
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
    for name in ("faults", "switches", "pairs", "explore", "random"):
        command = commands.add_parser(name)
        command.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 1)
        command.add_argument("-s", "--seconds", type=float)
        command.add_argument("-o", "--out", type=Path, default=Path("tests/simulation/found"))
        command.add_argument("--most", type=int, default=1, help="Schedules to shrink for each property")
        command.add_argument("--shrink-seconds", type=int, default=SHRINKING, help="Set to zero to keep originals only")
        if name == "explore":
            command.add_argument("--family", choices=FAMILIES)
            command.add_argument(
                "--sweep",
                type=int,
                metavar="MS",
                help="For programs, withdraw inputs within MS of each observed seal and wakeup",
            )
        command.add_argument("--start", type=int, default=1, help="The first seed")
        command.add_argument("-n", "--count", type=int, help="Maximum schedules to run before sweep expansion")
        command.add_argument("--healthy", action="store_true", help="Leave out every fault")
        command.add_argument("--sometimes", action="store_true", help="Fail if a situation never came up")
    for name in ("replay", "shrink"):
        command = commands.add_parser(name)
        command.add_argument("file", type=Path)
        command.add_argument("--property")
        command.add_argument("--journal", type=Path)
    opts = parser.parse_args()
    sweep = getattr(opts, "sweep", None)
    if sweep is not None and (opts.family != "programs" or sweep < 0):
        parser.error("--sweep requires --family programs and a nonnegative radius")
    if opts.command in ("faults", "switches", "pairs", "explore", "random"):
        if opts.command == "faults":
            schedules = chain(enumerate_moods(), enumerate_faults())
        elif opts.command == "pairs":
            schedules = enumerate_pairs()
        elif opts.command == "switches":
            schedules = enumerate_switches()
        else:
            seeds = count(opts.start)
            if opts.command == "explore":
                schedules = (explore(seed, opts.family) for seed in seeds)
            else:
                schedules = (
                    explore(seed, FAMILIES[(seed // 5) % len(FAMILIES)]) if seed % 5 == 0 else scenario(seed)
                    for seed in seeds
                )
        if opts.count is not None:
            schedules = islice(schedules, opts.count)
        if opts.healthy:
            schedules = map(healthy_control, schedules)
        return int(
            search(schedules, opts.jobs, opts.out, opts.seconds, opts.most, opts.sometimes, opts.shrink_seconds, sweep)
            > 0
        )
    schedule = Schedule.load(opts.file.read_text())
    if opts.command == "shrink":
        original = run(schedule)
        name = opts.property or sorted(original.properties)[0]
        schedule = shrink(schedule, alike(original, name))
        print(schedule.dump())
    result = run(schedule, opts.journal)
    describe(schedule, result)
    return int(bool(result.broken))


if __name__ == "__main__":
    sys.exit(main())
