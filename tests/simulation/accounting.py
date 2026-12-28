"""Compare metered jobs against a ledger reconstructed from their delivery history."""

from datetime import timedelta
from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed, Live, Measured

from .schedule import Edit
from .shop import Provider

if TYPE_CHECKING:
    from .run import World

WINDOW = 950
CAPACITY = 7


class Rate(BaseModel):
    id: str
    cap: Live
    price: Live


class Job(BaseModel):
    id: str
    upper: int
    usage: int


def edits(rng: Random):
    for at in (0, rng.randrange(120, 450), rng.randrange(500, 900), 1300):
        yield Edit(at, "app.tariffs", "all", dict(cap=rng.randint(3, 6), price=rng.randint(1, 3)))
    for i in range(rng.randint(5, 9)):
        upper = rng.randint(2, 5)
        yield Edit(
            rng.choice([0, 0, rng.randrange(100, 1300)]),
            "app.jobs",
            str(i),
            dict(upper=upper, usage=rng.randint(0, upper)),
        )


def register(app: App, provider: Provider):
    rates = app.view("app.tariffs", "id", Rate)
    tokens = app.pool("tokens", limit=CAPACITY, window=timedelta(milliseconds=WINDOW))
    credit = app.pool("credit", over=rates, limit="cap", price="price", window=timedelta(milliseconds=WINDOW))
    slots = app.pool("slots", limit=2, reusable=True)

    def rules(job: Job):
        yield tokens.take("all", job.upper, estimate=True)
        yield credit.take("all", 1)
        yield slots.take("all", 1)

    @app.action(key="id", rules=rules)
    async def meter(ctx: ActionCtx, job: Job) -> Measured[str]:
        provider.reached("a metered job started")
        await provider.do(ctx, "meter", "do")
        return Measured(f"report for {job.id}", job.usage)

    @app.workflow(over=app.view("app.jobs", "id", Job), commit=[meter])
    async def process(ctx: Ctx, row: Job) -> str:
        try:
            return await ctx.commit(meter, row)
        except EffectFailed:
            return "refused"


def check(world: "World"):
    db = world.db
    jobs = db.tables.get("app.jobs", {})
    # Corrections retain the first call end for expiry.
    history = {r["operation"]: r for r in reversed(db.log) if r["action"] == "meter"}
    for key in jobs:
        calls = [c for c in world.provider.calls if c.action == "meter" and c.key == key and c.acted is not None]
        want = f"report for {key}" if calls else "refused"
        if db.outputs().get(("process", key)) != want or len(calls) > 1:
            world.result.broke("meter", f"incorrect outcome for {key}, expected {want}")
    for name in ("slots", "credit", "tokens"):
        if db.balance("used", name + "/all"):
            world.result.broke("meter", f"{name} did not drain")
    # Starts with the same timestamp compete for the same supply. Settlement
    # replaces an estimate with usage and starts its expiry clock.
    starts = {r["started_ms"] for r in history.values()}
    changes = {r[3] for r in db.versions if r[0] == "balances" and r[2] in {"tokens/all", "credit/all", "slots/all"}}

    def tariff(epoch):
        return next(t["app.tariffs"]["all"] for ts, t, _ in reversed(world.past) if ts <= epoch and "app.tariffs" in t)

    for epoch in sorted(starts | changes | {r["settled_at"] for r in history.values()}):
        rate = tariff(epoch)
        active = [r for r in history.values() if r["started_ms"] <= epoch < r["settled_at"]]
        recent = [r for r in history.values() if r["settled_at"] <= epoch < r["settled_at"] + WINDOW]
        # Holds keep the grant price. Settled usage follows the current price.
        minimum = {
            "credit": sum(tariff(r["started_ms"])["price"] for r in active),
            "slots": len(active),
            "tokens": sum(jobs[r["subkey"]]["upper"] for r in active),
        }
        posted = {
            "credit": len(recent) * rate["price"],
            "slots": 0,
            "tokens": sum(jobs[r["subkey"]]["usage" if r["status"] == "result" else "upper"] for r in recent),
        }
        limits = {"credit": rate["cap"], "slots": 2, "tokens": CAPACITY}
        for name, limit in limits.items():

            def balance(measure, name=name, epoch=epoch):
                return next(
                    (
                        r[14] or 0
                        for r in reversed(db.versions)
                        if r[:3] == ("balances", measure, name + "/all") and r[3] <= epoch
                    ),
                    0,
                )

            held, used = balance("held"), balance("used")
            # An assignment cancelled before delivery holds capacity briefly
            # without leaving a delivery record. It must never post a charge.
            if held < minimum[name] or used - held != posted[name] or (epoch in starts and used > limit):
                world.result.broke(
                    "meter",
                    f"{name} held {held}, used {used} at {epoch}, "
                    f"expected holds >= {minimum[name]}, posted {posted[name]}, limit {limit}",
                )
