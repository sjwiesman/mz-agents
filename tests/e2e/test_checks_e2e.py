"""@action.hold_while and @action.confirm_when, end to end."""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from pydantic import BaseModel

from examples.harness import MZ_URL, running_demo
from mz_agents.protocol import InvokeRequest, Snapshot
from mz_agents.protocol.keys import input_key
from mz_agents.sdk import Attempt, Ctx, Endpoint, Idempotent, Workflow, action
from mz_agents.sdk.invoke import handle_invoke

SETUP = """
CREATE SCHEMA pay;
CREATE TABLE pay.requests (request_id text, account text, amount int);
CREATE TABLE pay.receipts (idempotency_key text, status text);
CREATE TABLE pay.health (provider text, healthy bool);
"""


class Request(BaseModel):
    account: str
    amount: int


class Payout(BaseModel):
    request_id: str
    account: str
    amount: int


wf = Workflow("payout")
wf.cases("pay.requests", key="request_id", columns=("account", "amount"))
receipts = wf.view("pay.receipts", key="idempotency_key", columns=("status",))
health = wf.view("pay.health", key="provider", columns=("healthy",))
SENT: list[tuple[dict, str]] = []


@action("bank.pay", key=("request_id",), settle=timedelta(milliseconds=200), idempotency=Idempotent(ttl=timedelta(hours=1)))
async def pay(args: Payout, idempotency_key: str) -> None:
    SENT.append((args.model_dump(), idempotency_key))


@pay.hold_while
def bank_down(ctx: Ctx, args: Payout) -> bool:
    row = ctx.read(health, "bank", fields=("healthy",))
    return row is None or not row.healthy  # Fails closed: no health row, no payouts.


@pay.confirm_when
def receipt_settled(ctx: Ctx, args: Payout, attempt: Attempt) -> bool:
    row = ctx.read(receipts, attempt.idempotency_key, fields=("status",))
    return row is not None and row.status == "settled"


@wf.step
async def run(ctx: Ctx, req: Request) -> dict:
    await ctx.confirmed(ctx.act(pay, Payout(request_id=ctx.key, account=req.account, amount=req.amount)))
    ctx.finish()
    return {"paid": req.amount}


ENDPOINT = Endpoint([wf], actions=[pay], code_version="checks-1")


@pytest.fixture(autouse=True)
def materialize() -> None:
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")


def test_manifest_declares_check_workflows() -> None:
    names = {w.name: w.check for w in ENDPOINT.manifest().workflows}
    assert names["confirm:bank.pay"].kind == "confirm" and names["hold:bank.pay"].kind == "hold"


def test_a_check_may_only_read() -> None:
    @action("x.do", key=("id",))
    def do(args: dict, key: str) -> None: ...

    @do.hold_while
    async def sneaky(ctx: Ctx, args: dict) -> bool:
        await ctx.model("is it safe?")
        return False

    w = Workflow("w")
    w.step(lambda ctx, inp: None)
    ep = Endpoint([w], actions=[do], code_version="v")
    req = InvokeRequest(protocol=0, invocation_id=str(uuid.uuid4()), round=1, code_version="v", workflow="hold:x.do",
                        case_id="e1", step="check", reason="t", read_at=0, models={"default": "m"},
                        snapshot=Snapshot(values={input_key("hold:x.do", "e1"): {"effect_id": "e1", "args": {"id": 1}}}))
    res = handle_invoke(ep, req)
    assert res.status == "failed" and "may only read" in res.error.message


def test_hold_while_then_confirmed_by_evidence() -> None:
    SENT.clear()

    async def scenario() -> None:
        async with running_demo("checks", ENDPOINT, SETUP, [], quiet=True) as demo:
            def state() -> Any:
                rows = demo.query("SELECT state FROM effect_state WHERE action = 'bank.pay'")
                return rows[0][0] if rows else None

            demo.sql("INSERT INTO pay.requests VALUES ('r-1', 'acct-9', 500)")
            # No health row yet: the check fails closed and the payout waits.
            await demo.until(lambda: demo.query("SELECT why FROM held WHERE action = 'bank.pay'")
                             == [("held by hold_while",)], "the hold")
            await asyncio.sleep(1.5)
            assert SENT == []

            demo.sql("INSERT INTO pay.health VALUES ('bank', true)")
            await demo.until(lambda: SENT, "the payout")
            (args, key), = SENT
            assert args == {"request_id": "r-1", "account": "acct-9", "amount": 500}

            # The bank said OK, but that is not proof: executed, not confirmed.
            await demo.until(lambda: state() == "executed", "executed")
            demo.sql("INSERT INTO pay.receipts VALUES (%s, 'pending')", [key])
            await asyncio.sleep(1.5)
            assert state() == "executed" and demo.client.result("payout", "r-1") is None

            demo.sql("UPDATE pay.receipts SET status = 'settled' WHERE idempotency_key = %s", [key])
            res = await demo.until(lambda: demo.client.result("payout", "r-1"), "the case to finish")
            assert res.output == {"paid": 500} and state() == "confirmed"
            assert len(SENT) == 1

    asyncio.run(scenario())
