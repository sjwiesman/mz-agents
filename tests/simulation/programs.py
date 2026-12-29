"""Compose small workflows from reads, guarded calls, freezes, sleeps and holds.

The driver contains the program. Block 0 is the root. "if a 1" calls block 1 when
a is odd, "call 2" always calls block 2. Only forward calls, through at most two
levels, are generated. "remember a c" freezes c if a is odd without changing
the return value. A seal belongs to the owner, input key and revision, so
several occurrences can share a frozen answer across changes of control flow.
"""

import json
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from itertools import pairwise
from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows_runtime.server import Server

from .clock import START
from .needs import listed
from .schedule import Edit, Schedule

if TYPE_CHECKING:
    from .run import World


class Program(BaseModel):
    id: str
    revision: int
    blocks: list[list[str]]
    until: int


class Input(BaseModel):
    id: str
    value: int


class Seat(BaseModel):
    id: str
    units: int


def generate(rng: Random) -> list[list[str]]:
    """Distribute instructions over a root and one or two nested calls."""
    blocks: list[list[str]] = [[] for _ in range(rng.randint(2, 3))]
    for index, block in enumerate(blocks[:-1], 1):
        block.append(rng.choice(["call", "if a", "if b"]) + f" {index}")
    # The last block always has a body. A repeated freeze asks the same
    # question from a different position, sometimes outside the guard.
    blocks[-1].append(rng.choice(["read b", "freeze c", "sleep"]))
    steps = ["read a", "optional b", "freeze c", "hold"]
    if "sleep" not in blocks[-1]:
        steps.append("sleep")
    extra = ["read b", "optional c", "freeze a", "freeze c", "remember a c", "remember b a"]
    for step in steps + rng.choices(extra, k=rng.randrange(4)):
        rng.choice(blocks).append(step)
    for block in blocks:
        rng.shuffle(block)
    return blocks


def sharing(rng: Random) -> Iterator[Edit]:
    """Two positions ask the same question. The helper changes its evidence but returns the same value."""
    guard, key = rng.sample("de", 2)
    root = ["call 1", f"freeze {key}"]
    if rng.choice([False, True]):
        root.reverse()
    helper = [f"remember {guard} {key}"]
    if rng.choice([True, False]):
        root.insert(0, f"optional {guard}" if rng.choice([True, False]) else "optional a")
    at = rng.randrange(400, 900)
    yield Edit(0, "app.programs", "shared", dict(blocks=[root, helper], revision=1, until=0))
    yield Edit(0, "app.inputs", guard, {"value": 2})
    yield Edit(at, "app.inputs", guard, {"value": 3})
    yield Edit(at + rng.choice([0, 0, -1, 1]), "app.inputs", key, {"value": rng.randrange(10)})


def edits(rng: Random):
    for key in "abc":
        yield Edit(0, "app.inputs", key, {"value": rng.randint(1, 5)})
    for owner in ("left", "right"):
        row = dict(blocks=generate(rng), revision=1, until=rng.randrange(500, 1200))
        yield Edit(0, "app.programs", owner, row)
        if rng.choice([True, False]):
            yield Edit(rng.randrange(900, 1400), "app.programs", owner, dict(row, blocks=generate(rng), revision=2))
    # Toggle the guard, remove a required or optional input and change a
    # potential seal. The same history means different things to both owners.
    yield Edit(rng.randrange(200, 400), "app.inputs", "a", {"value": 6})
    yield Edit(rng.randrange(400, 600), "app.inputs", "b")
    yield Edit(rng.randrange(600, 800), "app.inputs", "c", {"value": 7})
    yield Edit(rng.randrange(800, 1000), "app.inputs", "a", {"value": 9})
    if rng.randrange(4):
        yield Edit(1500, "app.inputs", "b", {"value": 11})
    if rng.choice([True, False]):
        yield from sharing(rng)


def sweep(plan: Schedule, boundaries: set[tuple[int, str]], radius: int) -> Iterator[Schedule]:
    """Withdraw an input around each observed seal or wakeup, one edit per replay."""
    occupied = {(e.at, e.key) for e in plan.edits if e.table == "app.inputs"}
    for center, key in sorted(boundaries):
        for at in range(max(1, center - radius), center + radius + 1):
            if (at, key) in occupied:
                continue
            # An edit to an already absent row cannot perturb the execution.
            current = next(
                (e for e in reversed(plan.edits) if e.table == "app.inputs" and e.key == key and e.at < at), None
            )
            if not current or current.row is None:
                continue
            occupied.add((at, key))
            edits = sorted((*plan.edits, Edit(at, "app.inputs", key)), key=lambda e: e.at)
            yield replace(
                plan,
                edits=tuple(edits),
                calm=max(plan.calm, at + 1000),
                note=f"{plan.note} remove {key} at {at} near {center}",
            )


def register(app: App):
    inputs = app.view("app.inputs", "id", Input)
    seats = app.pool("seats_for_programs", limit=100)

    @app.allocation(key="id")
    def seat(want: Seat):
        yield seats.take("all", want.units)

    @app.compute(uses=[inputs])
    async def snapshot(ctx: Ctx, key: str, revision: int) -> int:
        return ctx.rows(inputs)[key].value

    async def execute(ctx: Ctx, row: Program, index: int, depth: int) -> str:
        output = ""
        for instruction in row.blocks[index]:
            parts = instruction.split()
            match parts:
                case ["read", key]:
                    output += f"r{ctx.rows(inputs)[key].value}/"
                case ["optional", key]:
                    found = ctx.rows(inputs).get(key)
                    output += f"o{found.value if found else '-'}/"
                case ["remember", gate, key]:
                    if ctx.rows(inputs)[gate].value % 2:
                        await ctx.freeze(snapshot, key, row.revision)
                case ["freeze", key]:
                    output += f"f{await ctx.freeze(snapshot, key, row.revision)}/"
                case ["hold"]:
                    ctx.maintain(seat, Seat(id=row.id, units=row.revision))
                    output += "h/"
                case ["sleep"]:
                    await ctx.sleep_until(datetime.fromtimestamp((START + row.until) / 1000, UTC))
                    output += "s/"
                case ["call", target] | ["if", _, target]:
                    if parts[0] == "if":
                        guard = ctx.rows(inputs)[parts[1]].value
                        output += f"g{guard}/"
                        if guard % 2 == 0:
                            continue
                    child = outer if depth == 0 else inner
                    output += await ctx.call(child, row, int(target))
                case _:
                    raise ValueError(instruction)
        return output

    @app.compute(uses=[inputs, snapshot], maintain=[seat])
    async def inner(ctx: Ctx, row: Program, index: int) -> str:
        return await execute(ctx, row, index, 2)

    @app.compute(uses=[inputs, snapshot, inner], maintain=[seat])
    async def outer(ctx: Ctx, row: Program, index: int) -> str:
        return await execute(ctx, row, index, 1)

    @app.workflow(over=app.view("app.programs", "id", Program), uses=[inputs, snapshot, outer], maintain=[seat])
    async def compose(ctx: Ctx, row: Program) -> str:
        return f"{row.revision}/" + await execute(ctx, row, 0, 0)


@dataclass
class Prefix:
    """What a sequential execution can reach at this cut."""

    output: str
    hold: int = 0
    missing: str = ""
    freeze: str = ""
    asleep: bool = False
    reads: set[str] = field(default_factory=set)
    sealed: set[str] = field(default_factory=set)
    steps: list[str] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return not (self.missing or self.freeze or self.asleep)


def prefix(row: dict, inputs: dict, frozen: dict[str, int], at: int) -> Prefix:
    """Expand only live calls, stopping before the first unanswered instruction.

    A readable but unsealed freeze still requires a separate engine step.
    The reference uses a work list, independent of the SDK's stack and cache.
    """
    result = Prefix(f"{row['revision']}/")
    pending = list(reversed(row["blocks"][0]))
    while pending:
        op, *args = pending.pop().split()
        result.steps.append(op)
        if op in ("read", "optional", "if", "remember"):
            result.reads.add(args[0])
        if op == "remember":
            guard, key = args
            if guard not in inputs:
                result.missing = guard
                break
            if inputs[guard]["value"] % 2 == 0:
                continue
            args = [key]
        if op == "hold":
            result.hold = row["revision"]
            result.output += "h/"
        elif op == "sleep":
            if at < row["until"]:
                result.asleep = True
                break
            result.output += "s/"
        elif op == "call":
            pending.extend(reversed(row["blocks"][int(args[0])]))
        elif op in ("freeze", "remember") and args[0] in frozen:
            result.sealed.add(args[0])
            if op == "freeze":
                result.output += f"f{frozen[args[0]]}/"
        elif args[0] not in inputs:
            if op == "optional":
                result.output += "o-/"
            else:
                result.missing = args[0]
                break
        elif op in ("freeze", "remember"):
            result.freeze = args[0]
            break
        else:
            value = inputs[args[0]]["value"]
            result.output += {"read": "r", "optional": "o", "if": "g"}[op] + f"{value}/"
            if op == "if" and value % 2:
                pending.extend(reversed(row["blocks"][int(args[1])]))
    return result


PROBE = """
output "program_sleep" = safe_sleep | map(((o : Owner, _), _) -> (o.key, ())) | distinct;
"""


class Watch:
    def __init__(self, world: "World"):
        self.world = world
        self.seals: dict[tuple[str, int, str], tuple[int, int]] = {}
        self.sleeping: set[tuple[str, int]] = set()

    async def follow(self, db: Server):
        self.accepted = await db.tail("needs_seals")
        self.sleeps = await db.tail("program_sleep")

    def check(self, epoch: int):
        for change in self.accepted.drain(epoch):
            self.seal(change.time, change)
        for change in self.sleeps.drain(epoch):
            if change.diff < 0:
                continue
            owner, at = change.key, change.time
            assert isinstance(owner, str)
            tables = self.world.at(at)[1]
            want = self.expected(owner, at, tables)
            if not want or not want.asleep:
                self.world.result.broke("program", f"{owner} slept at {at - START}, expected {want}")
                continue
            row = tables["app.programs"][owner]
            self.sleeping.add((owner, row["revision"]))
            # A program with no live reads before sleep still has a generated read of a.
            for key in want.reads or {"a"}:
                self.world.result.boundaries.add((row["until"], key))
            self.world.reach("a generated program slept")

    def expected(self, owner: str, epoch: int, tables: dict) -> Prefix | None:
        row = tables.get("app.programs", {}).get(owner)
        if row is None:
            return None
        frozen = {
            key: value
            for (who, revision, key), (at, value) in self.seals.items()
            if who == owner and revision == row["revision"] and at <= epoch
        }
        return prefix(row, tables.get("app.inputs", {}), frozen, epoch - START)

    def seal(self, at: int, change):
        owner, _, args = change.key
        key, revision = json.loads(args)
        identity = owner, revision, key
        tables = self.world.at(at)[1]
        want = self.expected(owner, at, tables)
        value = json.loads(change.value)
        if (
            change.diff != 1
            or identity in self.seals
            or not want
            or want.freeze != key
            or tables["app.programs"][owner]["revision"] != revision
            or tables["app.inputs"][key]["value"] != value
        ):
            self.world.result.broke("program", f"{identity} sealed {value} at {at - START}, expected {want}")
            return
        self.seals[identity] = at, value
        self.world.result.boundaries.add((at - START, key))
        if (owner, revision) in self.sleeping and "sleep" in want.steps:
            self.world.reach("a generated program froze after sleep")
        self.world.reach("a generated program froze a value")

    def judge(self, owner: str, at: int, value: object, tables: dict):
        want = self.expected(owner, at, tables)
        if not want or not want.complete or want.output != value:
            self.world.result.broke("program", f"{owner} answered {value!r} at {at - START}, expected {want}")
            return
        self.world.reach("a generated program answered")
        if want.sealed - tables.get("app.inputs", {}).keys():
            self.world.reach("a generated program used a seal after withdrawal")
        for first, second in pairwise(want.steps):
            self.world.reach(f"program answered through {first} then {second}")

    def complete(self):
        db, broke = self.world.db, self.world.result.broke
        held = {}
        for event in db.log:
            if event["action"] != "seat" or event["status"] != "result":
                continue
            owner, at = event["subkey"], event["settled_at"]
            want = self.expected(owner, at, self.world.at(at)[1])
            units = json.loads(event["target"])["units"] if event["target"] else 0
            if (want and (want.missing or want.freeze)) or units != (want.hold if want else 0):
                broke("program", f"{owner} took {units} at {at - START}, expected {want}")
            elif units and want and want.asleep:
                self.world.reach("a generated program acquired a hold during sleep")
            held[owner] = units

        answers = {key: value for (name, key), value in db.outputs().items() if name == "compose"}
        missing = {}
        for owner in db.tables.get("app.programs", {}):
            want = self.expected(owner, db.oracle, db.tables)
            assert want
            if want.missing:
                missing["compose", owner] = {("app.inputs", want.missing)}
            else:
                actual = answers.pop(owner, None)
                if not want.complete or actual != want.output or held.get(owner, 0) != want.hold:
                    broke("progress", f"{owner} expected {want}, got {actual!r}, holds {held}")
        if answers or listed(self.world) != missing:
            broke("program", f"unexpected answers {answers}, missing_rows {listed(self.world)}, expected {missing}")
        for owner, units in held.items():
            if units and owner not in db.tables.get("app.programs", {}):
                broke("program", f"{owner} still held {units} after withdrawal")
        if sum(held.values()) != db.balance("used", "seats_for_programs/all"):
            broke("balanced", f"program holds {held} disagree with the ledger")
