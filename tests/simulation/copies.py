"""Views whose key is not unique: a second row for an order, a price, a limit, a page or a vote.

A key with several rows has no value. Whoever needs it fails, and the failure names the view and the key. Nobody else
does. The table app.copies says which rows are there twice. Its key is the table and the key of the row, and its row
has the columns in which the second one differs. The tables say who needs what, so the simulator works out each
failure without the dataflow.
"""

import json
from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import App, Ctx, Page, Proposal, ReadCtx, Review

from .clock import START
from .schedule import Edit

if TYPE_CHECKING:
    from .run import World

type Owner = tuple[str, str]
type Row = tuple[str, str]
type Tables = dict[str, dict[str, dict]]

COPIES = "app.copies"
# A first price above this settles a pair, and nobody asks for the second.
ENOUGH = 5
# The decisions about each ballot, by the workflow that asked for it.
VOTES = {"app.votes": "review", "app.ballots": "verdict"}


class Pair(BaseModel):
    id: str
    first: str
    second: str


class Item(BaseModel):
    id: str


class Lot(BaseModel):
    id: str
    items: list[Item]


class Ballot(BaseModel):
    id: str
    outcome: str


def variants(tables: Tables, table: str, key: str) -> list[dict]:
    """Every row with this key."""
    row = tables.get(table, {}).get(key)
    if row is None:
        return []
    second = tables.get(COPIES, {}).get(f"{table}/{key}")
    return [row] if second is None else [row, {**row, **second, "id": key}]


def twice(tables: Tables, table: str, key: str) -> bool:
    """Whether nobody can say which row this is. A source that is still loading says nothing either way."""
    loading = table == "app.orders" and tables.get("app.coverage", {}).get("orders", {}).get("ready") is False
    return len(variants(tables, table, key)) > 1 and not loading


def history(rng: Random, table: str, key: str, other: dict, after: int = 0):
    """A second row, equal or not. It can be there from the start or come later, and it can stay or go."""
    name, second = f"{table}/{key}", rng.choice([{}, other])
    at = max(after, rng.choice([0, rng.randrange(20, 900)]))
    yield Edit(at, COPIES, name, second)
    if rng.randrange(3) == 0:
        back = at + rng.choice([1, 50, 700])
        yield Edit(back, COPIES, name)
        if rng.randrange(3) == 0:
            yield Edit(back + rng.choice([1, 300]), COPIES, name, second)


def edits(rng: Random):
    for sku in "bcd":
        yield Edit(0, "app.prices", sku, {"cents": rng.randint(1, 9)})
        yield Edit(rng.randrange(200, 1500), "app.prices", sku, {"cents": rng.randint(1, 9)})
    for sku in "ab":
        yield Edit(0, "app.stock", sku, {"units": 50})
    if rng.randrange(3):
        yield from history(rng, "app.prices", rng.choice("bcd"), {"cents": 7})
    if rng.randrange(2):
        sku = rng.choice("ab")
        yield from history(rng, "app.stock", sku, {"units": 60})
        if rng.randrange(3) == 0:
            # The number goes away, and the second row stays.
            yield Edit(rng.randrange(300, 1200), "app.stock", sku, {"units": None})
    rows: list[tuple[str, str, dict, dict]] = []
    for i in range(rng.randint(2, 4)):
        kind = rng.choice(["price", "hold", "hold", "ship"])
        row = {"kind": kind, "sku": rng.choice("bcd" if kind == "price" else "ab"), "units": rng.randint(1, 3)}
        rows.append(("app.orders", f"o{i}", row, {"units": 5}))
    for i in range(rng.randint(2, 4)):
        first, second = rng.sample("bcd", 2)
        rows.append(("app.pairs", f"p{i}", {"first": first, "second": second}, {"second": first}))
        yield Edit(0, "app.relays", f"p{i}", {})
    rows += [("app.requests", f"r{i}", {}, {}) for i in range(2)]
    for i in range(rng.randint(1, 3)):
        # The second page can have other items, which still wait when the first page is decided.
        row = {"items": [{"id": f"{i}{x}"} for x in "xy"]}
        rows.append(("app.lots", f"l{i}", row, {"items": [{"id": f"{i}z"}]}))
    rows += [("app.cases", f"c{i}", {}, {}) for i in range(rng.randint(1, 3))]
    for table, key, row, other in rows:
        yield Edit(rng.choice([0, rng.randrange(800)]), table, key, row)
        if rng.randrange(3) == 0:
            yield from history(rng, table, key, other)
        if table == "app.cases" and rng.randrange(4):
            # Its key is symbolic until the proposal has an admission ID, as in the family decisions.
            when = rng.randrange(1000, 1400)
            if rng.randrange(2):
                yield from history(rng, "app.ballots", key, {"outcome": "no"}, when)
            yield Edit(when, "app.ballots", key, {"outcome": rng.choice(["yes", "no"])})
    if rng.randrange(3) == 0:
        # A second row counts only once the source is ready.
        at = rng.randrange(100, 1000)
        yield Edit(at, "app.coverage", "orders", {"ready": False})
        yield Edit(at + rng.choice([1, 100, 600]), "app.coverage", "orders")


def register(app: App):
    prices = app.views["app.prices"]
    pairs = app.view("app.pairs", "id", Pair)
    ballots = app.view("app.ballots", "id", Ballot)

    @app.compute(uses=[prices])
    async def cents(ctx: Ctx, sku: str) -> int:
        row = ctx.rows(prices).get(sku)
        return row.cents if row else 0

    # The first price decides whether anybody needs the second. If it is even, a helper reads that one.
    @app.workflow(over=pairs, uses=[prices, cents])
    async def pair(ctx: Ctx, row: Pair) -> str:
        first = ctx.rows(prices).get(row.first)
        if first is None or first.cents > ENOUGH:
            return str(first and first.cents)
        if first.cents % 2 == 0:
            return f"{first.cents}+{await ctx.call(cents, row.second)}"
        second = ctx.rows(prices).get(row.second)
        return f"{first.cents}+{second.cents if second else 0}"

    @app.workflow(over=app.view("app.relays", "id", Item), uses=[pair])
    async def relay(ctx: Ctx, row: Item) -> str:
        return f"heard {ctx.rows(pair).get(row.id)}"

    @app.decision(over=app.view("app.lots", "id", Lot), page=Page(items="items", key="id", limit=4))
    def lot(ctx: ReadCtx, page: Lot) -> list[str]:
        return [f"{page.id}/{item.id}" for item in page.items]

    @app.decision(over=app.view("app.cases", "id", Item), uses=[ballots])
    def verdict(ctx: ReadCtx, row: Item) -> Proposal[str]:
        return Proposal("approved", review=Review(ballots, accept="yes", release={"no": "declined"}))


def paired(tables: Tables, key: str) -> tuple[str | None, Row | None]:
    """The answer of a pair, or the row that it cannot do without."""
    if twice(tables, "app.pairs", key):
        return None, ("app.pairs", key)
    row = tables["app.pairs"][key]
    prices = tables.get("app.prices", {})
    if twice(tables, "app.prices", row["first"]):
        return None, ("app.prices", row["first"])
    if row["first"] not in prices:
        return "None", None
    first = prices[row["first"]]["cents"]
    if first > ENOUGH:
        return str(first), None
    if twice(tables, "app.prices", row["second"]):
        return None, ("app.prices", row["second"])
    return f"{first}+{prices.get(row['second'], {}).get('cents', 0)}", None


def owed(world: "World") -> dict[Owner, Row]:
    """Every owner that a second row stops, and which row that is."""
    db, tables, answers = world.db, world.db.tables, world.db.outputs()
    if not tables.get(COPIES):
        return {}
    if world.schedule.workload == "needs":
        from . import needs

        return needs.doubled(world)
    found: dict[Owner, Row] = {}
    bound = {key[1:]: row for key, row in db.heads.items() if key[0] == "bindings" and row[4] is not None}
    for key, order in tables.get("app.orders", {}).items():
        if twice(tables, "app.orders", key):
            found["fulfil", key] = "app.orders", key
        elif order["kind"] in ("price", "fee") and twice(tables, "app.prices", order["sku"]):
            found["fulfil", key] = "app.prices", order["sku"]
        elif order["kind"] == "hold" and twice(tables, "app.stock", order["sku"]) and ("fulfil", key) not in answers:
            # What it was given or refused before the second row came still stands.
            found["fulfil", key] = "app.stock", order["sku"]
    for key in tables.get("app.pairs", {}):
        if row := paired(tables, key)[1]:
            found["pair", key] = row
    for workflow, table in (("claim", "app.requests"), ("lot", "app.lots"), ("verdict", "app.cases")):
        for key in tables.get(table, {}):
            rows = variants(tables, table, key)
            keys = [item["id"] for row in rows for item in row["items"]] if workflow == "lot" else [key]
            if twice(tables, table, key) and any((workflow, k) not in bound for k in keys):
                found[workflow, key] = table, key
    for (workflow, key), row in bound.items():
        admission, status = row[5], row[11]
        if workflow == "verdict" and status == "pending" and twice(tables, "app.ballots", admission):
            found[workflow, key] = "app.ballots", admission
    return found


def judge(world: "World", row: tuple, tables: Tables):
    """At every commit: only a row that is there twice is reported, from the moment it is, and nobody uses one."""
    kind, workflow, key, epoch, encoded, *_ = row
    if encoded is None:
        if kind == "failures":
            world.since.pop((workflow, key), None)
        return
    if kind == "failures" and (failure := json.loads(encoded))["kind"] == "ambiguous":
        name, k = failure["name"], json.loads(failure["args"])
        if not twice(tables, name, k):
            world.result.broke("ambiguous", f"{failure['owner']} blames {name}/{k} at {epoch - START}")
        # The first commit gives the time, which stays until the failure is gone, whatever the rows hold meanwhile.
        since = world.since.setdefault((workflow, key), epoch)
        if failure["since"] != since:
            world.result.broke("ambiguous", f"{failure} was published at {epoch} and began at {since}")
        world.reach(f"{name} had two rows for a key")
    elif kind == "live":
        table = {"fulfil": "app.orders", "pair": "app.pairs"}.get(workflow)
        if table and twice(tables, table, key):
            world.result.broke("ambiguous", f"{workflow}:{key} answered at {epoch - START} for one of two rows")
    elif kind == "bindings" and workflow == "verdict" and row[11] == "resolved" and not world.proposals.bound(row):
        voted(world, row)


def first_vote(world: "World", admission: str, start: int) -> tuple[int, str] | None:
    """When a vote on this proposal was first the only one, and what follows from it."""
    for stamp, past, _ in world.past:
        votes = variants(past, "app.ballots", admission)
        if stamp > start and len(votes) == 1 and votes[0]["outcome"] in ("yes", "no"):
            return stamp, "approved" if votes[0]["outcome"] == "yes" else "declined"
    return None


def voted(world: "World", row: tuple):
    """A proposal ends with the first vote that was the only one, whatever the dataflow says about the others."""
    key, encoded, admission, start, end = row[2], row[4], row[5], row[6], row[13]
    if (first := first_vote(world, admission, start)) is None:
        world.result.broke("first vote", f"{key} is {encoded} at {end - START}, and no vote was ever the only one")
        return
    world.reach("a vote was the only one")
    if (end, json.loads(encoded)) != first:
        stamp, want = first
        world.result.broke("first vote", f"{key} is {encoded} at {end - START}, expected {want} at {stamp - START}")


def check(world: "World", blocked: set[str]):
    """At the end the failures are exactly those that the tables call for."""
    db, broke, right = world.db, world.result.broke, owed(world)
    found: dict[Owner, set[Row]] = {}
    for failure in db.failures():
        if failure["kind"] == "ambiguous":
            row = failure["name"], json.loads(failure["args"])
            found.setdefault((failure["owner"][0], failure["owner"][1]), set()).add(row)
    for owner in sorted(found.keys() | right.keys()):
        if ":".join(owner) in blocked or world.proposals.changed(owner):
            continue
        want = {right[owner]} if owner in right else set()
        if found.get(owner, set()) != want:
            broke("ambiguous", f"{owner} has failures for {found.get(owner)}, expected {want}")
    if world.schedule.workload != "copies":
        return
    tables, answers = db.tables, db.outputs()
    if right:
        world.reach("a second row stayed")
    for key in tables.get("app.pairs", {}):
        value, _ = paired(tables, key)
        if answers.get(("pair", key)) != value:
            broke("progress", f"pair:{key} is {answers.get(('pair', key))!r}, expected {value!r}")
    for key in tables.get("app.relays", {}):
        # A reader has no failure of its own. It waits. A pair that does not exist reads as None.
        value = paired(tables, key)[0] if key in tables.get("app.pairs", {}) else "None"
        heard = None if value is None else f"heard {value}"
        if answers.get(("relay", key)) != heard:
            broke("progress", f"relay:{key} is {answers.get(('relay', key))!r}, expected {heard!r}")
    bindings = {key[1:]: row for key, row in db.heads.items() if key[0] == "bindings" and row[4] is not None}
    for key, page in tables.get("app.lots", {}).items():
        items = [item["id"] for item in page["items"]]
        if ("lot", key) not in right and not all(("lot", item) in bindings for item in items):
            broke("progress", f"lot:{key} never bound")
    for key in tables.get("app.cases", {}):
        if ("verdict", key) not in bindings and ("verdict", key) not in right:
            broke("progress", f"verdict:{key} never bound")
    for (workflow, key), row in bindings.items():
        # A second vote that comes later does not excuse a proposal that missed the first.
        if workflow != "verdict" or row[11] != "pending" or world.proposals.bound(row):
            continue
        if first := first_vote(world, row[5], row[6]):
            broke("first vote", f"{key} is pending, expected {first[1]} at {first[0] - START}")
