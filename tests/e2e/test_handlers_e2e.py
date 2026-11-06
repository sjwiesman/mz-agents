"""@wf.revisit and @wf.on_effect_failed with supersedes=, end to end."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import psycopg
import pytest
from pydantic import BaseModel

from examples.harness import MZ_URL, running_demo
from mz_agents.sdk import (
    Ctx,
    EffectFailed,
    Endpoint,
    FailedEffect,
    Idempotent,
    PermanentError,
    Revisit,
    Workflow,
    action,
)

SETUP = """
CREATE SCHEMA ship;
CREATE TABLE ship.orders (order_id text, sku text);
CREATE TABLE ship.decisions (order_id text, ship bool);
"""


class Order(BaseModel):
    sku: str


class Shipment(BaseModel):
    order_id: str
    sku: str


class Recall(BaseModel):
    order_id: str


wf = Workflow("shipping")
wf.cases("ship.orders", key="order_id", columns=("sku",))
decisions = wf.view("ship.decisions", key="order_id", columns=("ship",))
SENT: list[tuple[str, dict, str]] = []
FAIL_ONCE: set[str] = set()


@action("wh.ship", key=("order_id",), settle=timedelta(milliseconds=200), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def ship(args: Shipment, idempotency_key: str) -> None:
    if args.order_id in FAIL_ONCE:
        FAIL_ONCE.discard(args.order_id)
        raise PermanentError("loading dock closed")
    SENT.append(("ship", args.model_dump(), idempotency_key))


@action("wh.recall", key=("order_id",), settle=timedelta(milliseconds=200), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def recall(args: Recall, idempotency_key: str) -> None:
    SENT.append(("recall", args.model_dump(), idempotency_key))


@wf.step
async def decide(ctx: Ctx[str], order: Order) -> dict:
    d = ctx.read(decisions, ctx.key, fields=("ship",))
    if d is None or not d.ship:
        return {"shipped": False}
    try:
        await ctx.confirmed(ctx.act(ship, Shipment(order_id=ctx.key, sku=order.sku)))
    except EffectFailed:
        return {"shipped": False, "failed": True}
    return {"shipped": True}


@wf.revisit(decide)
async def undo(ctx: Ctx[str], change: Revisit) -> None:
    """The decision changed after the shipment went out: recall it."""
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall, Recall(order_id=e.args["order_id"]))


@wf.on_effect_failed(ship)
async def retry_once(ctx: Ctx[str], effect: FailedEffect) -> None:
    if effect.issue == 0:
        ctx.act(ship, effect.args, supersedes=effect)


ENDPOINT = Endpoint([wf], actions=[ship, recall], code_version="handlers-1")


@pytest.fixture(autouse=True)
def materialize() -> None:
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")


def sent(kind: str, order: str) -> list[tuple[dict, str]]:
    return [(a, k) for t, a, k in SENT if t == kind and a["order_id"] == order]


def test_manifest_declares_handler_workflows() -> None:
    names = {w.name for w in ENDPOINT.manifest().workflows}
    assert {"revisit:shipping:decide", "failed:shipping:wh.ship"} <= names


def test_revisit_and_supersede() -> None:
    SENT.clear()
    FAIL_ONCE.clear()
    FAIL_ONCE.add("o-2")

    async def scenario() -> None:
        async with running_demo("handlers", ENDPOINT, SETUP, [], quiet=True) as demo:
            def output(order: str):
                rows = demo.query("SELECT output FROM latest WHERE workflow = 'shipping' AND case_id = %s "
                                  "AND status = 'done'", [order])
                return rows[0][0] if rows else None

            # revisit: ship, then the decision flips after the shipment is confirmed.
            demo.sql("INSERT INTO ship.decisions VALUES ('o-1', true)")
            demo.sql("INSERT INTO ship.orders VALUES ('o-1', 'blender')")
            await demo.until(lambda: output("o-1") == {"shipped": True}, "o-1 shipped")
            demo.sql("UPDATE ship.decisions SET ship = false WHERE order_id = 'o-1'")
            await demo.until(lambda: sent("recall", "o-1"), "the recall")
            assert len(sent("ship", "o-1")) == 1 and output("o-1") == {"shipped": False}

            # on_effect_failed: the first shipment fails; the handler re-issues it.
            demo.sql("INSERT INTO ship.decisions VALUES ('o-2', true)")
            demo.sql("INSERT INTO ship.orders VALUES ('o-2', 'toaster')")
            await demo.until(lambda: sent("ship", "o-2"), "the re-issued shipment")
            def states() -> dict:
                return dict(demo.query("SELECT state, count(*) FROM effect_state WHERE key = '[\"o-2\"]' "
                                       "AND action = 'wh.ship' GROUP BY state"))
            await demo.until(lambda: states() == {"failed": 1, "confirmed": 1}, "the re-issue to be confirmed")
            (args, key), = sent("ship", "o-2")
            failed_id = demo.query("SELECT effect_id FROM effect_state WHERE state = 'failed'")[0][0]
            assert key != failed_id  # A fresh idempotency key, so the target does not dedupe it away.
            await demo.until(lambda: output("o-2") == {"shipped": False, "failed": True}, "o-2 to see the failure")
            await asyncio.sleep(1)
            assert sent("recall", "o-2") == []  # The failed attempt is not an orphan to recall.

    asyncio.run(scenario())
