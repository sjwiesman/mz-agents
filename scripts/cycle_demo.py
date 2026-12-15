"""A hold and a permanent notification over the SQL resolver and real SDK worker."""

import asyncio
import os

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import Budget, Ctx, EffectFailed, Measured
from mz_workflows.cli import DEFAULT_URL
from tests.reference import cycle
from tests.reference.actions import App, Operation
from tests.reference.db import scratch


class Order(BaseModel):
    item: str
    notice: str


class Policy(BaseModel):
    enabled: bool


def application(calls, *, capacity=2, meter_capacity=10, window=60000):
    app = App("cycle")
    orders = app.view("demo.orders", "id", Order)
    policies = app.view("demo.policy", "id", Policy)
    meter = Budget("calls", meter_capacity, window, units=lambda target: 3)

    @app.action("maintain", key=lambda item: "hold", calls=meter)
    async def hold(op: Operation[str, str]) -> Measured[str]:
        calls.append(op)
        return Measured(f"held-{op.target}" if op.target else "released", 1)

    @app.action("commit", key=str, budget=Budget("messages", capacity, window), calls=meter)
    async def notify(op: Operation[str, str]) -> Measured[str]:
        calls.append(op)
        if op.target == "refuse":
            raise EffectFailed("declined")
        return Measured(f"sent-{op.target}", 2)

    @app.workflow(over=orders, reads=[policies], actions=[hold, notify])
    async def fulfill(ctx: Ctx, order: Order) -> str:
        policy = ctx.rows(policies).get(order.item)
        if not policy or not policy.enabled:
            return "disabled"
        held = await ctx.maintain(hold, order.item)
        try:
            notice = await ctx.commit(notify, order.notice)
        except EffectFailed:
            return "declined"
        return f"{held}/{notice}"

    return app


def event(db, key, revision, value, *, expires=None, source="demo.orders"):
    payload = None if value is None else value.model_dump_json()
    db.execute("INSERT INTO events VALUES (%s,%s,%s,%s,%s)", (source, key, revision, payload, expires))


async def until(check):
    async with asyncio.timeout(30):
        while not check():
            await asyncio.sleep(0.02)


async def demonstrate(db, url):
    calls = []
    app = application(calls)
    cycle.install(db, app)

    def output():
        return db.execute("SELECT value FROM workflow_outputs WHERE owner='fulfill:1'").fetchone()

    async with cycle.running(url, app, workers=2):
        for item in ("tea", "coffee"):
            event(db, item, 1, Policy(enabled=True), source="demo.policy")
        event(db, "1", 1, Order(item="tea", notice="receipt"))
        await until(lambda: output() == ("held-tea/sent-receipt",))
        assert [op.target for op in calls] == ["tea", "receipt"]
        print("Both receipts reached the workflow. The output is held-tea/sent-receipt.")
        event(db, "1", 2, Order(item="coffee", notice="receipt"))
        await until(lambda: output() == ("held-coffee/sent-receipt",))
        assert len(calls) == 3 and calls[-1].previous == "tea" and calls[-1].receipt == "held-tea"
        print("The hold changed from tea to coffee. The workflow reused the original commit receipt.")
        event(db, "coffee", 2, Policy(enabled=False), source="demo.policy")
        await until(
            lambda: (
                output() == ("disabled",)
                and db.execute("SELECT count(*) FROM operations WHERE target IS NULL AND status='result'").fetchone()
                == (1,)
            )
        )
        assert len(calls) == 4 and calls[-1].target is None and calls[-1].receipt == "held-coffee"
        used = dict(db.execute("SELECT lane,used FROM budget_usage").fetchall())
        assert used == {"business": 1, "provider": 4, "cleanup": 1}, used
        print("The policy changed. The hold was released and the message stayed committed.")
        print("Settled usage was 1 business unit, 4 provider units and 1 cleanup unit.")


def main():
    url = os.getenv("MZ_URL", DEFAULT_URL)
    with scratch(url, *cycle.SCHEMA) as db:
        asyncio.run(demonstrate(db, make_conninfo(url, dbname=db.info.dbname)))


if __name__ == "__main__":
    main()
