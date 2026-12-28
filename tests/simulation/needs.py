"""Rows that somebody cannot do without. They come late, change, go away, appear twice or stop being ready.

Whoever needs a missing row waits for it. That is no answer, so nothing is published, frozen or let go of in the
meantime, and missing_rows names exactly that row. The tables say who has to wait at each moment.
"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import App, Continue, Ctx, Iteration, ReadCtx, Stop, View
from mz_workflows_runtime.server import Server

from .clock import START
from .copies import COPIES, twice
from .schedule import Edit
from .shop import Provider
from .supplies import history

if TYPE_CHECKING:
    from .run import World

KEYS = "abc"
# How a row of app.needs uses its terms. The last three hold a berth. The first two of them take it after the read,
# and nap does so in a call and then sleeps in the next one. keep takes it before the read.
WAYS = ("plain", "call", "freeze", "loop", "hold", "nap", "keep")
# Every answer that the engine has frozen, from the cut that accepts it. The answer of the caller comes later.
PROBE = """
output "needs_seals" = seals | map(((o : Owner, q : Question), v) -> ((o.key, q.fn, q.args), v));
"""
MISSING, UNREADABLE = "missing", "unreadable"


class Term(BaseModel):
    id: str
    value: int


class Need(BaseModel):
    id: str
    how: str
    keys: list[str]
    units: int
    revision: int
    # When nap wakes up.
    until: int = 0


class Ask(BaseModel):
    id: str
    key: str


class Berth(BaseModel):
    id: str
    units: int


@dataclass(frozen=True)
class Add:
    """A step of a loop. It cannot capture the view, and each worker has its own."""

    terms: View[Term]
    __name__ = "add"

    async def __call__(self, ctx: Ctx, index: int, state: int, items: list[str]) -> Iteration[int]:
        amount = state + ctx.rows(self.terms)[items[index]].value
        return Stop(amount) if index + 1 == len(items) else Continue(amount)


def edits(rng: Random):
    yield Edit(0, "app.coverage", "gate", {"ready": rng.randrange(4) > 0})
    yield Edit(rng.randrange(100, 900), "app.coverage", "gate", {"ready": True})
    if rng.randrange(3) == 0:
        at = rng.randrange(900, 1500)
        yield Edit(at, "app.coverage", "gate", rng.choice([None, {"ready": False}]))
        yield Edit(at + rng.choice([1, 50, 600]), "app.coverage", "gate", {"ready": True})
    for key in KEYS:
        yield from history(rng, "app.terms", key, {"value": rng.randint(1, 9)}, {"value": rng.randint(10, 19)})
        if rng.randrange(3) == 0:
            at = rng.randrange(100, 1800)
            yield Edit(at, COPIES, f"app.terms/{key}", {})
            if rng.randrange(4):
                yield Edit(at + rng.choice([1, 50, 600]), COPIES, f"app.terms/{key}")
    # A revision never comes back, not even in another row, so that each one is a new question.
    revision = 0
    for i, how in enumerate(rng.sample(WAYS, rng.randint(3, len(WAYS)))):
        at = rng.choice([0, rng.randrange(1000)])
        for _ in range(rng.randint(1, 3)):
            revision += 1
            keys = rng.choices(KEYS, k=rng.randint(1, 3) if how == "loop" else 1)
            row = {"how": how, "keys": keys, "units": rng.randint(1, 9), "revision": revision}
            if how == "nap":
                row["until"] = at + rng.randint(200, 2500)
            yield Edit(at, "app.needs", f"n{i}", row)
            at += rng.randint(100, 900)
        if rng.randrange(4) == 0:
            yield Edit(at, "app.needs", f"n{i}")
    # In every schedule at least one row comes while somebody waits for it.
    row = {
        "how": rng.choice(WAYS),
        "keys": ["late"],
        "units": rng.randint(1, 9),
        "revision": revision + 1,
        "until": 1500,
    }
    yield Edit(rng.randrange(900), "app.needs", "late", row)
    yield Edit(rng.randrange(1600, 2500), "app.terms", "late", {"value": rng.randint(1, 9)})
    for i in range(rng.randint(1, 3)):
        yield Edit(rng.choice([0, rng.randrange(1000)]), "app.asks", f"q{i}", {"key": rng.choice(KEYS)})


def register(app: App, provider: Provider):
    terms = app.view("app.terms", "id", Term, readiness="app.coverage")
    asks = app.view("app.asks", "id", Ask)
    berths = app.pool("berths", limit=1000)

    @app.allocation(key="id")
    def berth(want: Berth):
        yield berths.take("all", want.units)

    @app.compute(uses=[terms])
    async def term(ctx: Ctx, key: str) -> int:
        return ctx.rows(terms)[key].value

    @app.compute(uses=[terms])
    async def sample(ctx: Ctx, key: str, revision: int) -> int:
        return ctx.rows(terms)[key].value

    add = app.loop(uses=[terms])(Add(terms))

    @app.compute(uses=[terms], maintain=[berth])
    async def lodge(ctx: Ctx, id: str, key: str) -> int:
        value = ctx.rows(terms)[key].value
        await ctx.maintain(berth, Berth(id=id, units=value))
        return value

    @app.compute()
    async def rest(ctx: Ctx, until: int) -> bool:
        await ctx.sleep_until(datetime.fromtimestamp((START + until) / 1000, UTC))
        return True

    calls = [terms, term, sample, add, lodge, rest]

    @app.workflow(over=app.view("app.needs", "id", Need), uses=calls, maintain=[berth])
    async def need(ctx: Ctx, row: Need) -> str:
        key = row.keys[0]
        match row.how:
            case "plain":
                # The second read has its answer already, also when that is that there is none.
                found = ctx.rows(terms).get(key)
                value = ctx.rows(terms)[key].value
                assert found and found.value == value
            case "call":
                value = await ctx.call(term, key)
            case "freeze":
                value = await ctx.freeze(sample, key, row.revision)
            case "loop":
                value = await ctx.loop(add, init=0, inputs=row.keys)
            case "hold":
                value = ctx.rows(terms)[key].value
                await ctx.maintain(berth, Berth(id=row.id, units=value))
            case "nap":
                value = await ctx.call(lodge, row.id, key)
                await ctx.call(rest, row.until)
            case _:
                await ctx.maintain(berth, Berth(id=row.id, units=row.units))
                value = ctx.rows(terms)[key].value
        return f"{row.revision}/{value}"

    @app.decision(over=asks, uses=[terms])
    def settle(ctx: ReadCtx, ask: Ask) -> str:
        return f"worth {ctx.rows(terms)[ask.key].value}"

    @app.decision(over=asks, uses=[settle])
    def follow(ctx: ReadCtx, ask: Ask) -> str:
        return "so " + ctx.rows(settle)[ask.id]


def gate_open(tables: dict) -> bool:
    """Whether the source of the terms is ready."""
    gate = list(tables.get("app.coverage", {}).values())
    return len(gate) == 1 and gate[0]["ready"]


def state(tables: dict, key: str) -> int | str:
    """The value at this key, or why there is none."""
    row = tables.get("app.terms", {}).get(key)
    if not gate_open(tables) or twice(tables, "app.terms", key):
        return UNREADABLE
    return row["value"] if row else MISSING


def total(tables: dict, row: dict) -> tuple[int | None, str | None]:
    """What the row adds up to, or None and the key that is missing. It stops at the first one that it cannot read."""
    amount = 0
    for key in row["keys"]:
        match state(tables, key):
            case int() as value:
                amount += value
            case why:
                return None, key if why == MISSING else None
    return amount, None


def doubled(world: "World") -> dict[tuple[str, str], tuple[str, str]]:
    """Who cannot go on because a term is there twice. That is a failure and not a missing row."""
    tables, found = world.db.tables, {}
    needs = {
        ("need", key): row["keys"]
        for key, row in tables.get("app.needs", {}).items()
        if row["how"] != "freeze" or (key, row["revision"]) not in world.frozen.kept
    }
    settled = world.db.outputs("bindings")
    asks = {("settle", key): [ask["key"]] for key, ask in tables.get("app.asks", {}).items()}
    for owner, keys in (needs | {owner: keys for owner, keys in asks.items() if owner not in settled}).items():
        # Everybody stops at the first term that cannot be read.
        first = next((key for key in keys if not isinstance(state(tables, key), int)), None)
        if first and gate_open(tables) and twice(tables, "app.terms", first):
            found[owner] = "app.terms", first
    return found


def samples(world: "World", key: str, row: dict, epoch: int) -> set[int]:
    """Every value that this revision can have frozen."""
    found = set()
    for at, tables, _ in world.past:
        if at <= epoch and tables.get("app.needs", {}).get(key) == row:
            value, _ = total(tables, row)
            if value is not None:
                found.add(value)
    return found


class Seals:
    """The answers that ctx.freeze has settled. From then on nobody can wait for their rows."""

    def __init__(self, world: "World"):
        self.world = world
        self.kept: dict[tuple[str, int], int] = {}

    async def follow(self, db: Server):
        self.tail = await db.tail("needs_seals")

    def check(self, epoch: int):
        for row in self.tail.drain(epoch):
            assert isinstance(row.key, tuple) and isinstance(row.value, str)
            key, fn, args = row.key
            assert isinstance(key, str) and isinstance(args, str)
            if fn != "sample":
                continue
            _, revision = json.loads(args)
            value = json.loads(row.value)
            if row.diff < 0 or self.kept.setdefault((key, revision), value) != value:
                self.world.result.broke("needs", f"the seal of {key} changed at {epoch - START}")


def judge(world: "World", key: str, epoch: int, value: str, tables: dict):
    """An answer needs all of its rows at its own moment. A frozen one needed them once, and never changes."""
    row = tables.get("app.needs", {}).get(key)
    if not row:
        world.result.broke("needs", f"{key} had an answer at {epoch - START} and no row")
        return
    if row["how"] == "freeze":
        right = {f"{row['revision']}/{found}" for found in samples(world, key, row, epoch)}
        if value != f"{row['revision']}/{world.frozen.kept.get((key, row['revision']))}":
            world.result.broke("needs", f"{key} thawed at {epoch - START}: {value}")
    else:
        right = {f"{row['revision']}/{total(tables, row)[0]}"}
    if value not in right:
        world.result.broke("needs", f"{key} was {value!r} at {epoch - START}, expected {right}")
    if (key, row["revision"]) in world.lacked:
        world.reach("a missing row arrived for " + row["how"])


def decision(world: "World", workflow: str, key: str, epoch: int, value: str, tables: dict):
    right = f"worth {state(tables, tables['app.asks'][key]['key'])}"
    if workflow == "follow":
        # Both can become visible in one commit.
        settled = world.db.outputs("bindings").get(("settle", key))
        right = f"so {settled}"
    if value != right:
        world.result.broke("needs", f"{workflow}:{key} is {value!r} at {epoch - START}, expected {right!r}")


def listed(world: "World") -> dict[tuple[str, str], set[tuple[str, str]]]:
    """Who waits for which rows, as missing_rows shows it."""
    found: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for row in world.db.outputs("missing_rows").values():
        workflow, key = row["owner"]
        found.setdefault((workflow, key), set()).add((row["source"], row["key"]))
    return found


def follow(world: "World", epoch: int):
    """Everything that a commit lists is missing at that moment, and every answer that it leaves is right."""
    _, tables, _ = world.at(epoch)
    for (workflow, key), value in world.db.outputs().items():
        if workflow == "need":
            judge(world, key, epoch, value, tables)
    settled = world.db.outputs("bindings")
    for (workflow, key), rows in listed(world).items():
        if workflow == "need":
            row = tables.get("app.needs", {}).get(key)
            lacks = total(tables, row)[1] if row else None
            if row and row["how"] == "freeze" and (key, row["revision"]) in world.frozen.kept:
                lacks = None
            if row and lacks:
                world.lacked.add((key, row["revision"]))
                if any(r["subkey"] == key and r["target"] for r in world.db.log if r["action"] == "berth"):
                    world.reach("a holder waited for a missing row")
        elif workflow == "settle":
            ask = tables.get("app.asks", {}).get(key)
            lacks = ask["key"] if ask and state(tables, ask["key"]) == MISSING else None
        else:
            if workflow == "follow" and ("settle", key) in settled:
                world.result.broke("needs", f"follow:{key} waits at {epoch - START} for a decision that exists")
            continue
        if rows != {("app.terms", lacks)}:
            world.result.broke("needs", f"{workflow}:{key} lists {rows} at {epoch - START}, and lacks {lacks}")


def wanted(tables: dict, key: str) -> int | None:
    """What the row holds at this moment, or None if it does not say."""
    row = tables.get("app.needs", {}).get(key)
    if row and row["how"] == "keep":
        return row["units"]
    return total(tables, row)[0] if row else None


def during(world: "World", since: int, until: int) -> list[dict]:
    """The rows at each moment of this time. Commits can share an epoch, and a cut shows only the last of them."""
    last = {stamp: tables for stamp, tables, _ in world.past if stamp <= until}
    begun = max((stamp for stamp in last if stamp <= since), default=0)
    return [tables for stamp, tables in last.items() if stamp >= begun]


def berths(world: "World") -> dict[str, int]:
    """What each row holds. Only a row that is gone lets go, and only one that says so asks for another amount."""
    held: dict[str, int] = {}
    since: dict[str, int] = {}
    for row in world.db.log:
        if row["action"] != "berth" or row["status"] != "result":
            continue
        key, at = row["subkey"], row["settled_at"]
        if row["target"]:
            units = json.loads(row["target"])["units"]
            if all(wanted(tables, key) != units for tables in during(world, since.get(key, 0), at)):
                world.result.broke("needs", f"{key} took {units} at {at - START}, and no row asked for that")
            held[key], since[key] = units, at
            continue
        held.pop(key, None)
        if all(key in tables.get("app.needs", {}) for tables in during(world, since[key], at)):
            world.result.broke("needs", f"{key} let go of its berth at {at - START}")
    return held


def check(world: "World"):
    """Everybody with readable rows has the answer, and everybody else says which row is missing."""
    db, broke = world.db, world.result.broke
    answers, found, held = {**db.outputs(), **db.outputs("bindings")}, listed(world), berths(world)
    needs = db.tables.get("app.needs", {})
    want: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for key, row in needs.items():
        amount, lacks = total(db.tables, row)
        answer = answers.get(("need", key))
        if row["how"] == "freeze" and (key, row["revision"]) in world.frozen.kept:
            amount, lacks = world.frozen.kept[key, row["revision"]], None
        if answer != (None if amount is None else f"{row['revision']}/{amount}"):
            broke("progress", f"need:{key} is {answer!r}, expected {amount} for {row}")
        if lacks:
            want["need", key] = {("app.terms", lacks)}
        if row["how"] == "keep" and held.get(key) != row["units"]:
            broke("needs", f"{key} holds {held.get(key)} and asked for {row['units']} before it waited")
        if row["how"] in ("hold", "nap") and amount is not None and held.get(key) != amount:
            broke("needs", f"{key} holds {held.get(key)}, expected {amount}")
    if gone := held.keys() - {key for key, row in needs.items() if row["how"] in ("hold", "nap", "keep")}:
        broke("needs", f"{sorted(gone)} still hold a berth")
    for key, ask in db.tables.get("app.asks", {}).items():
        now = state(db.tables, ask["key"])
        if ("settle", key) in answers:
            if ("follow", key) not in answers:
                broke("progress", f"follow:{key} still waits for a decision that exists")
            continue
        if isinstance(now, int):
            broke("progress", f"settle:{key} has not decided, and its row is there")
        elif now == MISSING:
            want["settle", key] = {("app.terms", ask["key"])}
        want["follow", key] = {("@settle", key)}
    if (used := db.balance("used", "berths/all")) != sum(held.values()):
        broke("balanced", f"the berths of {held} use {used}")
    if found != want:
        broke("needs", f"missing_rows has {found}, expected {want}")
