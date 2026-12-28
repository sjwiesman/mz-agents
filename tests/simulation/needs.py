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

from mz_workflows import App, Continue, Ctx, Iteration, Page, ReadCtx, Stop, View
from mz_workflows_runtime.server import Server

from .clock import START
from .copies import COPIES, Item, twice
from .schedule import Edit
from .shop import Provider
from .supplies import history

if TYPE_CHECKING:
    from .run import World

KEYS = "abc"
# How a row of app.needs uses its terms.
#
#   plain, call, loop   reads them, reads one in a call, or adds them up
#   freeze              freezes a call that reads one
#   nest                reads one, makes a call that can freeze the last one, and then freezes that itself
#   hold, nap, keep     holds a berth. hold takes it after the read, keep before it, and nap in a call that reads.
#                       nap then sleeps in the next call
#   gate                makes a call that says whether it may go on. If not, the call sleeps before it says so. Then
#                       it asks for a berth without waiting for it, and reads another term
WAYS = ("plain", "call", "freeze", "nest", "loop", "hold", "nap", "keep", "gate")
HOLDERS = ("hold", "nap", "keep", "gate")
# How many terms each way reads. A loop can read more.
READS = {"gate": 2, "nest": 3}
# From here on a term makes nest freeze inside its call.
HIGH = 10
SHUT = "shut"
#   needs_seals     every answer that the engine has frozen, from the cut that accepts it
#   needs_waits     who waits for a missing row
#   needs_started   the owner of each run that a worker gets
#   needs_bound     every key with a final decision
PROBE = """
output "needs_seals" = seals | map(((o : Owner, q : Question), v) -> ((o.key, q.fn, q.args), v));
output "needs_waits" = still_missing | map((_, (o : Owner, _)) -> (o, ())) | distinct;
output "needs_started" = eval_starts | map((id : AssignmentId, (o, _)) -> (id, o));
output "needs_bound" = bindings_now | filter((_, d : Decision) -> (d.status, () inject Pending) ne)
    | map((key, _) -> (key, ()));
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
    # When nap and gate wake up.
    until: int = 0


class Ask(BaseModel):
    id: str
    key: str


class Crew(BaseModel):
    id: str
    key: str
    items: list[Item]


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
            keys = rng.choices(KEYS, k=rng.randint(1, 3) if how == "loop" else READS.get(how, 1))
            row = {"how": how, "keys": keys, "units": rng.randint(1, 9), "revision": revision}
            if how in ("nap", "gate"):
                row["until"] = at + rng.randint(200, 2500)
            yield Edit(at, "app.needs", f"n{i}", row)
            at += rng.randint(100, 900)
        if rng.randrange(4) == 0:
            yield Edit(at, "app.needs", f"n{i}")
    # In every schedule at least one row comes while somebody waits for it.
    how = rng.choice(WAYS)
    row = {
        "how": how,
        "keys": ["late"] * READS.get(how, 1),
        "units": rng.randint(1, 9),
        "revision": revision + 1,
        "until": 1500,
    }
    yield Edit(rng.randrange(900), "app.needs", "late", row)
    yield Edit(rng.randrange(1600, 2500), "app.terms", "late", {"value": rng.randint(1, 9)})
    for i in range(rng.randint(1, 3)):
        yield Edit(rng.choice([0, rng.randrange(1000)]), "app.asks", f"q{i}", {"key": rng.choice(KEYS)})
    # These pages share a record, so only one of them can decide.
    for i in range(rng.randint(2, 3)):
        row = {"key": rng.choice(KEYS), "items": [{"id": "all"}, {"id": f"only{i}"}]}
        yield Edit(rng.choice([0, rng.randrange(1000)]), "app.crews", f"c{i}", row)
    yield from race(rng, revision + 2)


def race(rng: Random, revision: int):
    """Terms of one row that change again while the engine still works on the last change."""
    at, soon = rng.randrange(300, 1200), lambda: rng.randint(1, 60)
    how = rng.choice(["gate", "caller", "authority"])
    row = {
        "how": "gate" if how == "gate" else "nest",
        "keys": ["x", "z"] if how == "gate" else ["x", "y", "z"],
        "units": rng.randint(1, 9),
        "revision": revision,
        "until": at + rng.randint(300, 1500),
    }
    yield Edit(0, "app.needs", "race", row)
    yield Edit(0, "app.terms", "x", {"value": 2})
    match how:
        case "gate":
            # It has asked for a berth and waits for z. Now it has to ask again whether it may.
            yield Edit(at, "app.terms", "x", {"value": rng.choice([3, 4])})
            if rng.randrange(2):
                yield Edit(at + rng.randint(1, 900), "app.terms", "z", {"value": 5})
        case "caller":
            # First the workflow asks for the seal, and then its call does.
            yield Edit(0, "app.terms", "y", {"value": 1})
            yield Edit(at, "app.terms", "y", {"value": HIGH})
            yield Edit(at, "app.terms", "z", {"value": 4})
            yield Edit(at + soon(), "app.terms", "z")
        case _:
            # The call can freeze again, but the workflow cannot come that far any more.
            yield Edit(0, "app.terms", "y", {"value": HIGH})
            yield Edit(at, "app.terms", "z", {"value": 4})
            at += soon()
            yield Edit(at, COPIES, "app.terms/x", {})
            yield Edit(at, "app.terms", "z")
            at += soon()
            yield Edit(at, "app.terms", "z", {"value": 4})
            at += rng.randint(50, 400)
            yield Edit(at, "app.terms", "z", {"value": 9})
            yield Edit(at, COPIES, "app.terms/x")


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

    @app.compute(uses=[terms])
    async def door(ctx: Ctx, key: str, until: int) -> bool:
        if ctx.rows(terms)[key].value % 2 == 0:
            return True
        await ctx.sleep_until(datetime.fromtimestamp((START + until) / 1000, UTC))
        return False

    @app.compute(uses=[terms, sample])
    async def peek(ctx: Ctx, key: str, last: str, revision: int) -> int:
        if ctx.rows(terms)[key].value >= HIGH:
            await ctx.freeze(sample, last, revision)
        return 1

    calls = [terms, term, sample, add, lodge, rest, door, peek]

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
            case "nest":
                first, second, last = row.keys
                value = ctx.rows(terms)[first].value
                await ctx.call(peek, second, last, row.revision)
                value += await ctx.freeze(sample, last, row.revision)
            case "loop":
                value = await ctx.loop(add, init=0, inputs=row.keys)
            case "hold":
                value = ctx.rows(terms)[key].value
                await ctx.maintain(berth, Berth(id=row.id, units=value))
            case "nap":
                value = await ctx.call(lodge, row.id, key)
                await ctx.call(rest, row.until)
            case "gate":
                if not await ctx.call(door, key, row.until):
                    return f"{row.revision}/{SHUT}"
                ctx.maintain(berth, Berth(id=row.id, units=row.units))
                value = ctx.rows(terms)[row.keys[1]].value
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

    batch = Page(items="items", key="id", limit=4)

    @app.decision(over=app.view("app.crews", "id", Crew), uses=[terms], page=batch)
    def crew(ctx: ReadCtx, page: Crew) -> list[str]:
        value = ctx.rows(terms)[page.key].value
        return [f"{page.id} at {value}" for _ in page.items]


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


def outcome(tables: dict, row: dict, sealed: int | None = None) -> tuple[str | None, str | None]:
    """What the row answers, or None and the key of the first term that it cannot read."""
    how, keys = row["how"], row["keys"]
    amount = 0
    for i, key in enumerate(keys):
        if how in ("freeze", "nest") and i == len(keys) - 1 and sealed is not None:
            value = sealed
        elif not isinstance(value := state(tables, key), int):
            return None, key
        if how == "gate" and i == 0:
            if value % 2:
                return f"{row['revision']}/{SHUT}", None
        elif how != "nest" or i != 1:
            amount += value
    return f"{row['revision']}/{amount}", None


def crewed(world: "World", page: dict) -> bool:
    """Whether another page has decided about one of these records, or this one has."""
    bound = world.db.outputs("bindings")
    return any(("crew", item["id"]) in bound for item in page["items"])


def stopped(world: "World", tables: dict) -> dict[tuple[str, str], str]:
    """Who cannot go on, and the term that they cannot read. Everybody stops at the first one."""
    found = {}
    for key, row in tables.get("app.needs", {}).items():
        _, stop = outcome(tables, row, world.frozen.kept.get((key, row["revision"])))
        if stop:
            found["need", key] = stop
    bound = world.db.outputs("bindings")
    for key, ask in tables.get("app.asks", {}).items():
        if ("settle", key) not in bound and not isinstance(state(tables, ask["key"]), int):
            found["settle", key] = ask["key"]
    for key, page in tables.get("app.crews", {}).items():
        if not crewed(world, page) and not isinstance(state(tables, page["key"]), int):
            found["crew", key] = page["key"]
    return found


def doubled(world: "World") -> dict[tuple[str, str], tuple[str, str]]:
    """Who cannot go on because a term is there twice. That is a failure and not a missing row."""
    tables = world.db.tables
    return {
        owner: ("app.terms", key)
        for owner, key in stopped(world, tables).items()
        if gate_open(tables) and twice(tables, "app.terms", key)
    }


class Watch:
    """What the engine freezes, who waits, and who runs, at each cut."""

    def __init__(self, world: "World"):
        self.world = world
        # From then on nobody can wait for the rows of these answers.
        self.kept: dict[tuple[str, int], int] = {}
        self.waiting: dict[tuple[str, str], int] = {}
        # When the latest run of an owner began.
        self.began: dict[tuple[str, str], int] = {}
        # When something became final, by its owner or its key.
        self.final: dict[tuple[str, str], int] = {}

    async def follow(self, db: Server):
        names = "seals", "waits", "started", "bound"
        self.tails = {name: await db.tail("needs_" + name) for name in names}

    def check(self, epoch: int):
        if self.world.schedule.workload != "needs":
            return
        moments: dict[int, dict[str, list]] = {}
        for name, tail in self.tails.items():
            for row in tail.drain(epoch):
                moments.setdefault(row.time, {}).setdefault(name, []).append(row)
        for at in sorted(moments):
            changes = moments[at]
            for row in changes.get("seals", ()):
                self.seal(at, row)
            for row in changes.get("bound", ()):
                self.final[row.key] = at
            started = {row.value for row in changes.get("started", ()) if row.diff > 0}
            listed = {row.key: row.diff for row in changes.get("waits", ())}
            for owner in (started | {owner for owner, diff in listed.items() if diff < 0}) & self.waiting.keys():
                if not self.moved(owner, self.waiting[owner], at):
                    what = "ran again" if owner in started else "stopped waiting"
                    self.world.result.broke("needs", f"{owner} {what} at {at - START}, and nothing had changed")
            for owner, diff in listed.items():
                if diff > 0:
                    self.waiting[owner] = at
                else:
                    self.waiting.pop(owner, None)
            self.began |= dict.fromkeys(started, at)

    def seal(self, at: int, row):
        """An answer is frozen only at a moment at which the workflow can come that far, and with what it says then."""
        key, fn, args = row.key
        if fn != "sample":
            return
        _, revision = json.loads(args)
        value, broke = json.loads(row.value), self.world.result.broke
        if row.diff < 0 or (key, revision) in self.kept:
            broke("needs", f"the seal of {key} changed at {at - START}")
            return
        self.kept[key, revision] = value
        self.final["seal", key] = at
        need = self.world.at(at)[1].get("app.needs", {}).get(key)
        if not need or need["revision"] != revision:
            broke("needs", f"{key} froze {value} for {revision} at {at - START}, and its row is {need}")
            return
        terms = {name: state(self.world.at(at)[1], name) for name in need["keys"]}
        if not all(isinstance(term, int) for term in terms.values()) or terms[need["keys"][-1]] != value:
            broke("needs", f"{key} froze {value} at {at - START} with {terms}")

    def moved(self, owner: tuple[str, str], since: int, at: int) -> bool:
        """Whether anything that this wait depends on has changed after one cut and up to another."""
        workflow, key = owner
        source = {"need": "app.needs", "settle": "app.asks", "follow": "app.asks", "crew": "app.crews"}[workflow]

        def evidence(tables: dict, build: str) -> object:
            row = tables.get(source, {}).get(key)
            names = [] if row is None or workflow == "follow" else row.get("keys") or [row["key"]]
            return row, build, [state(tables, name) for name in names]

        finals = [("seal", key)] if workflow == "need" else [("settle", key)]
        if workflow == "crew":
            finals = [final for final in self.final if final[0] == "crew"]
        if any(since < self.final.get(final, 0) <= at for final in finals):
            return True
        _, tables, build = self.world.at(since)
        first = evidence(tables, build)
        # A wait comes back when a build or a row does. A run that began in between can still end, and what it
        # saw is out of date by then. That takes the place of what the wait was based on.
        if owner in self.began:
            _, tables, build = self.world.at(self.began[owner])
            if evidence(tables, build) != evidence(*self.world.at(at)[1:]):
                return True
        return any(evidence(tables, build) != first for stamp, tables, build in self.world.past if since < stamp <= at)


def judge(world: "World", key: str, epoch: int, value: object, tables: dict):
    """An answer needs all of its rows at its own moment. A frozen one needed its last row once, and never changes."""
    row = tables.get("app.needs", {}).get(key)
    if not row:
        world.result.broke("needs", f"{key} had an answer at {epoch - START} and no row")
        return
    sealed = world.frozen.kept.get((key, row["revision"]))
    right, _ = outcome(tables, row, sealed)
    if row["how"] in ("freeze", "nest") and sealed is None:
        world.result.broke("needs", f"{key} answered {value!r} at {epoch - START} before anything was frozen")
    # An answer of null is not the same as none.
    if right is None or value != right:
        world.result.broke("needs", f"{key} was {value!r} at {epoch - START}, expected {right!r}")
    if (row["how"] == "nap" or str(value).endswith(SHUT)) and epoch - START < row["until"]:
        world.result.broke("needs", f"{key} was {value!r} at {epoch - START} and sleeps until {row['until']}")
    if (key, row["revision"]) in world.lacked:
        world.reach("a missing row arrived for " + row["how"])


def decision(world: "World", workflow: str, key: str, epoch: int, value: object, tables: dict):
    if workflow == "follow":
        # Readers see a decision in the cut after the one that makes it.
        row = world.db.heads.get(("bindings", "settle", key))
        early = row is None or row[4] is None or row[3] >= epoch
        right = None if early else f"so {json.loads(row[4])}"
    elif workflow == "crew":
        page = tables.get("app.crews", {}).get(name := str(value).split()[0])
        items = {item["id"] for item in page["items"]} if page else set()
        bound = world.db.outputs("bindings")
        if key not in items or any(bound.get(("crew", item)) != value for item in items):
            world.result.broke("needs", f"{name} decided about {key} at {epoch - START}, and its page is {page}")
        right = f"{name} at {state(tables, page['key'])}" if page else None
        world.reach("a page with a needed row decided")
    else:
        right = f"worth {state(tables, tables['app.asks'][key]['key'])}"
    if right is None or value != right:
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
    settled, stops = world.db.outputs("bindings"), stopped(world, tables)
    for (workflow, key), rows in listed(world).items():
        if workflow == "follow":
            if ("settle", key) in settled:
                world.result.broke("needs", f"follow:{key} waits at {epoch - START} for a decision that exists")
            continue
        stop = stops.get((workflow, key))
        lacks = stop if stop and state(tables, stop) == MISSING else None
        if workflow == "need" and lacks:
            world.lacked.add((key, tables["app.needs"][key]["revision"]))
            if any(r["subkey"] == key and r["target"] for r in world.db.log if r["action"] == "berth"):
                world.reach("a holder waited for a missing row")
        if rows != {("app.terms", lacks)}:
            world.result.broke("needs", f"{workflow}:{key} lists {rows} at {epoch - START}, and lacks {lacks}")


def wanted(tables: dict, key: str) -> int | None:
    """What the row holds at this moment, or None if it does not say."""
    row = tables.get("app.needs", {}).get(key)
    if not row or row["how"] not in HOLDERS:
        return None
    if row["how"] == "keep":
        return row["units"]
    answer, _ = outcome(tables, row)
    if answer is None or answer.endswith(SHUT):
        return None
    return row["units"] if row["how"] == "gate" else int(answer.split("/")[1])


def lets_go(tables: dict, key: str) -> bool:
    """Whether a row holds nothing. That takes a decision, and a missing or unreadable term is none."""
    row = tables.get("app.needs", {}).get(key)
    return not row or bool((answer := outcome(tables, row)[0]) and answer.endswith(SHUT))


def berths(world: "World") -> dict[str, int]:
    """What each row holds. A berth is granted, changed or ended only at a moment at which the row asks for that."""
    held: dict[str, int] = {}
    for row in world.db.log:
        if row["action"] != "berth" or row["status"] != "result":
            continue
        key, at = row["subkey"], row["settled_at"]
        _, tables, _ = world.at(at)
        if row["target"]:
            held[key] = json.loads(row["target"])["units"]
            if held[key] != (units := wanted(tables, key)):
                world.result.broke("needs", f"{key} took {held[key]} at {at - START}, and asked for {units}")
            continue
        held.pop(key, None)
        if not lets_go(tables, key):
            world.result.broke("needs", f"{key} let go of its berth at {at - START}")
    return held


def check(world: "World"):
    """Everybody with readable rows has the answer, and everybody else says which row is missing."""
    db, broke = world.db, world.result.broke
    answers, held = {**db.outputs(), **db.outputs("bindings")}, berths(world)
    needs, asks = db.tables.get("app.needs", {}), db.tables.get("app.asks", {})
    for key, row in needs.items():
        right, _ = outcome(db.tables, row, world.frozen.kept.get((key, row["revision"])))
        if answers.get(("need", key)) != right or (right is None and ("need", key) in answers):
            broke("progress", f"need:{key} is {answers.get(('need', key))!r}, expected {right!r} for {row}")
        if row["how"] in HOLDERS and (units := wanted(db.tables, key)) not in (None, held.get(key)):
            broke("needs", f"{key} holds {held.get(key)}, expected {units}")
    if gone := {key for key in held if lets_go(db.tables, key) or needs[key]["how"] not in HOLDERS}:
        broke("needs", f"{sorted(gone)} still hold a berth")
    stops = stopped(world, db.tables)
    want = {owner: {("app.terms", key)} for owner, key in stops.items() if state(db.tables, key) == MISSING}
    for key in asks:
        if ("settle", key) in answers:
            if ("follow", key) not in answers:
                broke("progress", f"follow:{key} still waits for a decision that exists")
            continue
        if ("settle", key) not in stops:
            broke("progress", f"settle:{key} has not decided, and its row is there")
        want["follow", key] = {("@settle", key)}
    for key, page in db.tables.get("app.crews", {}).items():
        if ("crew", key) not in stops and not crewed(world, page):
            broke("progress", f"crew:{key} has not decided, and its row is there")
    if (used := db.balance("used", "berths/all")) != sum(held.values()):
        broke("balanced", f"the berths of {held} use {used}")
    if (found := listed(world)) != want:
        broke("needs", f"missing_rows has {found}, expected {want}")
