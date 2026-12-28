"""Numbers that come late, go away and come back: the limit of a pool and the price in a condition.

A request that needs a number waits while nobody supplies it, and says which one. It neither passes nor fails before
that. The rows say what each request needs, so the simulator can tell a request that has to wait from one that is stuck.
"""

from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed, Live, Proposal, ReadCtx, wait_for

from .clock import START
from .proposals import absent
from .schedule import Edit
from .shop import Provider

if TYPE_CHECKING:
    from .run import World

# The most that anybody pays. A price above it is another reason to wait.
MOST = 10
# Enough for everybody.
PLENTY = 50


class Limit(BaseModel):
    id: str
    units: Live


class Quote(BaseModel):
    id: str
    cents: Live


class Deal(BaseModel):
    id: str
    market: str
    units: int


def history(rng: Random, table: str, key: str, some: dict, last: dict):
    """One number over time. It ends absent or as last."""
    at, back = rng.randrange(50, 700), rng.randrange(800, 2200)
    match rng.randrange(6):
        case 0:
            yield Edit(0, table, key, last)
        case 1:
            return
        case 2:
            yield Edit(back, table, key, last)
        case 3:
            yield Edit(0, table, key, some)
            yield Edit(at, table, key)
        case 4:
            yield Edit(0, table, key, some)
            yield Edit(at, table, key)
            yield Edit(rng.choice([at + 1, at + 20, back]), table, key, last)
        case 5:
            yield Edit(at, table, key, some)
            yield Edit(back, table, key)
            yield Edit(back + rng.choice([1, 20, 700]), table, key, last)


def edits(rng: Random):
    for market in ("m0", "m1"):
        yield from history(rng, "app.limits", market, {"units": rng.randint(1, 4)}, {"units": PLENTY})
        yield from history(rng, "app.quotes", market, {"cents": rng.choice([5, 20])}, {"cents": rng.randint(1, MOST)})
    yield from history(rng, "app.stock", "a", {"units": rng.randint(1, 4)}, {"units": PLENTY})
    yield from history(rng, "app.prices", "b", {"cents": 4}, {"cents": 7})
    yield Edit(0, "app.stock", "b", {"units": 3})
    for i in range(rng.randint(3, 6)):
        row = {"market": rng.choice(["m0", "m1"]), "units": rng.randint(1, 3)}
        yield Edit(rng.choice([0, rng.randrange(1500)]), rng.choice(["app.deals", "app.bids"]), f"d{i}", row)
    for i in range(rng.randint(2, 5)):
        row = {"kind": rng.choice(["hold", "hold", "price"]), "sku": rng.choice("aab"), "units": rng.randint(1, 3)}
        at = rng.choice([0, rng.randrange(1200)])
        yield Edit(at, "app.orders", f"h{i}", row)
        if rng.randrange(2):
            yield Edit(at + rng.randint(100, 900), "app.orders", f"h{i}", {**row, "units": rng.randint(1, 3)})


def register(app: App, provider: Provider):
    bulk = app.pool("bulk", over=app.view("app.limits", "id", Limit), limit="units")
    quotes = app.view("app.quotes", "id", Quote)

    def terms(deal: Deal):
        yield bulk.take(deal.market, deal.units)
        yield wait_for(quotes.live(deal.market).cents <= MOST)

    @app.action(key="id", rules=terms)
    async def buy(ctx: ActionCtx, deal: Deal) -> str:
        await provider.do(ctx, "buy", "do")
        return f"lot for {deal.id}"

    @app.workflow(over=app.view("app.deals", "id", Deal), commit=[buy])
    async def deal(ctx: Ctx, row: Deal) -> str:
        try:
            return await ctx.commit(buy, row)
        except EffectFailed:
            return "refused"

    @app.decision(over=app.view("app.bids", "id", Deal), rules=terms, wait=True)
    def bid(ctx: ReadCtx, row: Deal) -> Proposal[str]:
        return Proposal(row.id, otherwise="refused")


def reasons(world: "World", owner: tuple[str, str]) -> set[tuple[str, str]]:
    return {(r["reason"], r["name"]) for r in world.db.outputs("waiting").values() if tuple(r["owner"]) == owner}


def missing(world: "World", owner: tuple[str, str], needed: list[str]) -> bool:
    """Whether this request still lacks a number. Then it has to name exactly those that are missing."""
    lacks = {("missing", name) for name in needed if absent(world.db.tables, name)}
    if not lacks:
        return False
    if (found := reasons(world, owner)) != lacks:
        world.result.broke("waits", f"{owner} waits for {found}, and what it lacks is {lacks}")
    world.reach("a request waited for a missing number")
    return True


def check(world: "World"):
    """Requests with everything that they need are done, and each of the others says what it lacks."""
    db, answers = world.db, {**world.db.outputs(), **world.db.outputs("bindings")}
    # When each request got what it asked for.
    granted = {("deal", r["subkey"]): r["started_ms"] for r in db.log if r["action"] == "buy"}
    status = {r["subkey"]: r["status"] for r in db.log if r["action"] == "buy"}
    granted |= {("bid", r[2]): r[3] for r in db.versions if r[:2] == ("bindings", "bid") and r[4] is not None}
    for workflow, table in (("deal", "app.deals"), ("bid", "app.bids")):
        for key, row in db.tables.get(table, {}).items():
            owner, answer = (workflow, key), answers.get((workflow, key))
            needed = [f"app.limits.units/{row['market']}", f"app.quotes.cents/{row['market']}"]
            if owner in granted:
                epoch = granted[owner]
                tables = world.at(epoch)[1]
                if any(absent(tables, name) for name in needed):
                    world.result.broke("waits", f"{owner} passed at {epoch - START} without {needed}")
                elif tables["app.quotes"][row["market"]]["cents"] > MOST:
                    world.result.broke("waits", f"{owner} passed at {epoch - START} for too much")
                elif any(absent(past, name) for at, past, _ in world.past if at < epoch for name in needed):
                    world.reach("a request passed once its number was there")
                right = key
                if workflow == "deal":
                    # A call can still get lost after its request has passed.
                    right = {"result": f"lot for {key}", "refusal": "refused", "unknown": None}[status[key]]
                if answer != right:
                    world.result.broke("waits", f"{owner} passed and has {answer!r}, expected {right!r}")
            elif answer is not None or not missing(world, owner, needed):
                world.result.broke("progress", f"{owner} has {answer!r}, and its inputs are there")
