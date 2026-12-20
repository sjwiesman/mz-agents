"""Four incident owners, three shared responders and a seven-slot recovery window."""

import argparse
import asyncio
from contextlib import nullcontext
from dataclasses import asdict, dataclass
from functools import cache
from pathlib import Path
from random import Random

from pydantic import BaseModel, ConfigDict

from .model import HERE, Incomplete, Tape

END = 7
type Plan = dict[str, int]
type Running = tuple[tuple[str, int], ...]


@dataclass(frozen=True)
class Job:
    team: str
    uses: str
    duration: int
    ready: int
    deadline: int
    after: str
    excludes: str
    points: int


type World = dict[str, Job]


def incidents(seed: int) -> World:
    """A/B restore checkout, C is a partial fallback. D/E enable dispatch F.
    G unlocks invoices H. I and J restore separate notification channels.
    """
    rng = Random(seed)

    def points():
        return rng.randint(18, 34)

    def ready():
        return rng.randint(0, 2)

    def by():
        return rng.randint(5, 7)

    return {
        "A": Job("checkout", "D", 2, ready(), 5, "", "C", 0),
        "B": Job("checkout", "S", 1, 0, by(), "A", "C", points()),
        "C": Job("checkout", "SN", 2, 0, 4, "", "AB", rng.randint(10, 17)),
        "D": Job("dispatch", "N", 2, ready(), 5, "", "", 0),
        "E": Job("dispatch", "D", 1, ready(), 5, "", "", 0),
        "F": Job("dispatch", "SD", 1, 0, by(), "DE", "", points()),
        "G": Job("billing", "S", 2, ready(), 5, "", "", 0),
        "H": Job("billing", "DN", 2, 0, by(), "G", "", points()),
        "I": Job("messages", "N", 2, ready(), rng.randint(3, 6), "", "", rng.randint(4, 16)),
        "J": Job("messages", "S", 2, ready(), by(), "", "", rng.randint(4, 16)),
    }


def check(world: World, plan: Plan) -> list[str]:
    """Validate complete timestamp assignments by interval intersection, independent of search."""
    faults = []
    for k, t in plan.items():
        j = world[k]
        if t < j.ready or t + j.duration > min(END, j.deadline):
            faults.append(f"{k} outside permitted window")
        for dep in j.after:
            if dep not in plan or plan[dep] + world[dep].duration > t:
                faults.append(f"{k} needs {dep} complete")
        for p, s in plan.items():
            if p >= k:
                continue
            if p in j.excludes or k in world[p].excludes:
                faults.append(f"{k} excludes {p}")
            if set(j.uses) & set(world[p].uses) and max(t, s) < min(t + j.duration, s + world[p].duration):
                faults.append(f"{k} overlaps {p}")
    return faults


def value(world: World, plan: Plan) -> int:
    if errors := check(world, plan):
        raise ValueError(errors)
    return sum(world[k].points for k in plan)


def available(world: World, t: int, done: frozenset[str], busy: Running):
    started = done.union(k for k, _ in busy)
    taken = {u for k, _ in busy for u in world[k].uses}
    return [
        k
        for k, j in world.items()
        if k not in started
        and j.ready <= t
        and t + j.duration <= min(j.deadline, END)
        and done.issuperset(j.after)
        and started.isdisjoint(j.excludes)
        and taken.isdisjoint(j.uses)
    ]


def fits(world: World, selected: str, k: str):
    return all(k not in world[p].excludes and set(world[p].uses).isdisjoint(world[k].uses) for p in selected)


def advance(world: World, t: int, done: frozenset[str], busy: Running, chosen: str):
    pending = busy + tuple((k, t + world[k].duration) for k in chosen)
    return done.union(k for k, end in pending if end <= t + 1), tuple(
        sorted((k, end) for k, end in pending if end > t + 1)
    )


def optimal(world: World, prefix: Plan | None = None, now: int = 0, *, eager=False) -> Plan:
    """Enumerate every feasible subset of starts, including intentional idling.

    The past affects future reward only through completed jobs and running jobs
    with end times. Preserve pre-existing starts when replanning at a later cut.
    """
    prior = prefix or {}
    if check(world, prior) or any(t > now for t in prior.values()):
        raise ValueError("prefix must be valid and already started")

    @cache
    def solve(t: int, done: frozenset[str], busy: Running):
        if t >= END:
            return 0, ()
        groups = [""]
        for k in available(world, t, done, busy):
            groups += [s + k for s in groups if fits(world, s, k)]
        best = (-1, ())

        def rank(score, plan):
            # The default keeps the first equal plan (idle first).
            return score, -len(plan), -sum(start for _, start in plan) if eager else 0

        for s in groups:
            score, later = solve(t + 1, *advance(world, t, done, busy, s))
            plan = tuple((k, t) for k in s) + later
            candidate = (score + sum(world[k].points for k in s), plan)
            if rank(*candidate) > rank(*best):
                best = candidate
        return best

    busy = tuple(sorted((k, t + world[k].duration) for k, t in prior.items() if t + world[k].duration > now))
    done = frozenset(prior).difference(k for k, _ in busy)
    _, extra = solve(now, done, busy)
    solve.cache_clear()
    return prior | dict(extra)


def dispatch(world: World, priority: Plan | None = None) -> Plan:
    """All available jobs compete each tick. An advisory schedule only ranks choices.

    A deferred job may still run earlier. Missing jobs are fallback choices.
    Greedy ranks by immediate points, then earliest deadline, then job name.
    """
    result = {}
    done = frozenset()
    busy = ()

    def rank(k):
        return ((priority or {}).get(k, END), -world[k].points, world[k].deadline, k)

    for t in range(END):
        chosen = ""
        for k in sorted(available(world, t, done, busy), key=rank):
            if fits(world, chosen, k):
                chosen += k
                result[k] = t
        done, busy = advance(world, t, done, busy, chosen)
    return result


def local(world: World) -> Plan:
    bids = {}
    for team in sorted({j.team for j in world.values()}):
        bids.update(optimal({k: j for k, j in world.items() if j.team == team}))
    return bids


class Starts(BaseModel):
    model_config = ConfigDict(extra="forbid")
    A: int
    B: int
    C: int
    D: int
    E: int
    F: int
    G: int
    H: int
    I: int  # noqa: E741 - identifier from the recorded schedule schema
    J: int

    def plan(self):
        return {k: t for k, t in self.model_dump().items() if t != -1}


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Starts


TASK = (
    "Plan recovery for four simultaneous incidents. Maximize total points by completing jobs. "
    "Output each job's integer start 0..6 or -1 to skip. Each responder D, S and N can do only one job "
    "at a time. A job occupies ALL letters in uses for duration consecutive slots. "
    "Start >= ready (permission), finish <= deadline and <=7. A job can start at another's finish. "
    "Every letter in after must finish first. Never schedule a pair in excludes, even sequentially. "
    "Each job at most once. Zero point prerequisites can unlock high value jobs. Prefer a valid partial "
    "plan to any infeasible schedule. If given a failed plan, replace it with a feasible plan."
)
SEEDS = tuple(range(10))


async def propose(world: World, tape: Tape):
    data = {k: asdict(j) for k, j in world.items()}
    raw = (await tape("schedule", TASK, data, Decision)).plan()
    revised = raw
    if not tape.deliberate and (errors := check(world, raw)):
        revised = (await tape("repair", TASK, dict(jobs=data, attempt=raw, errors=errors), Decision)).plan()
    return raw, revised


def measure(world: World, raw: Plan | None, revised: Plan | None):
    bids = local(world)
    return {
        "optimum": value(world, optimal(world)),
        "greedy": value(world, dispatch(world)),
        "teams": value(world, dispatch(world, bids)),
        "conflicts": len(check(world, bids)),
        "raw": None if raw is None or check(world, raw) else value(world, raw),
        "repair": None if revised is None or check(world, revised) else value(world, revised),
        "guided": value(world, dispatch(world, raw)),
    }


async def compare(tape: Tape):
    rows = []
    for seed in SEEDS:
        world = incidents(seed)
        try:
            row = measure(world, *await propose(world, tape))
        except Incomplete:
            print(seed, "incomplete, using greedy fallback")
            row = measure(world, None, None)
        if tape.deliberate:
            del row["repair"]
        print(seed, row, flush=True)
        rows.append(row)
    for key in rows[0]:
        print(key, sum(r[key] is not None for r in rows), sum(r[key] or 0 for r in rows))
    return rows


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Pay for up to 20 synthetic scheduling calls.")
    parser.add_argument(
        "--deliberate", action="store_true", help="One low-effort reasoning call per incident set, without repair."
    )
    parser.add_argument("--tape", type=Path)
    args = parser.parse_args()
    path = args.tape or HERE / ("deliberate.json" if args.deliberate else "schedules.json")
    tape = Tape(args.live, path, cap=(1 if args.deliberate else 2) * len(SEEDS), deliberate=args.deliberate)
    async with tape.client if args.live else nullcontext():
        await compare(tape)


if __name__ == "__main__":
    asyncio.run(main())
