"""End to end: the runtime drives the blender workflow through a deployed engine.

The SDK endpoint runs in-process (httpx ASGI transport). Models are faked.
Settle windows are shortened so the scenarios run in seconds.
"""

from __future__ import annotations

import asyncio
import copy
import re
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import httpx
import psycopg
import pytest

from mz_agents.client import Client
from mz_agents.protocol import ModelCallRequest
from mz_agents.runtime.endpoints import EndpointClient
from mz_agents.runtime.models import FakeModel, Model, prompt_text
from mz_agents.runtime.runtime import Runtime, RuntimeConfig
from mz_agents.sdk import Endpoint
from tests.engine.harness import MZ_URL, _url_for, fresh_deployed
from tests.sdk import blender_app as app

SETUP = """
CREATE SCHEMA support;
CREATE SCHEMA payments;
CREATE TABLE support.open_tickets (case_id text, order_id text, customer_id text, channel text, body text);
CREATE TABLE support.orders (order_id text, total_cents int, tracking_no text);
CREATE TABLE payments.payment_state (order_id text, refunded_cents int, open_chargeback bool);
CREATE TABLE support.refund_policy (auto_limit_cents int);
"""

# The blender app with short settle windows.
_refund = copy.copy(app.refund)
_refund.settle = timedelta(milliseconds=300)
_email = copy.copy(app.send_email)
_email.settle = timedelta(milliseconds=300)
ENDPOINT = Endpoint([app.wf], actions=[_refund, _email], tools=[app.track], code_version="e2e")


def answer(req: ModelCallRequest) -> Any:
    """classify: the claim is the ticket body. decide: refund the amount the claim names."""
    text = prompt_text(req)
    if text.startswith("Classify"):
        body = text.split("<<<", 1)[1].rstrip(">")
        return {"kind": "damaged", "claims": [body]}
    if text.startswith("Pick a remedy"):
        amount = int(re.search(r"refund (\d+)", text).group(1))
        return {"kind": "refund", "amount_cents": amount, "rationale": "damaged on arrival"}
    return f"Reply for: {text.split('outcome=', 1)[1]}"


@pytest.fixture(scope="module")
def engine():
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")
    with fresh_deployed([ENDPOINT.manifest()], SETUP) as e:
        e.execute("INSERT INTO support.refund_policy VALUES (20000)")
        yield e


@pytest.fixture
def client(engine) -> Client:
    with Client(_url_for(engine.db), engine.schema) as c:
        yield c


@pytest.fixture
def fake() -> FakeModel:
    app.SENT.clear()
    return FakeModel(answer)


@asynccontextmanager
async def running(engine, fake: FakeModel) -> AsyncIterator[Runtime]:
    transport = httpx.ASGITransport(app=ENDPOINT.app())
    rt = Runtime(RuntimeConfig(
        url=_url_for(engine.db), schema=engine.schema,
        endpoints=[EndpointClient("http://blender", transport=transport)],
        models=[Model("default", "fake-1", fake)], maintenance_every=None,
    ))
    task = asyncio.create_task(rt.run())
    try:
        await asyncio.wait_for(asyncio.shield(rt.started.wait()), 30)
        yield rt
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        if task.done() and not task.cancelled() and task.exception():
            raise task.exception()


async def until(check: Callable[[], Any], timeout: float = 60.0) -> Any:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        value = await asyncio.to_thread(check)
        if value:
            return value
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"timed out waiting for {check}")
        await asyncio.sleep(0.2)


def new_case(engine, case: str, order: str, body: str, total: int) -> None:
    engine.execute("INSERT INTO support.open_tickets VALUES (%s, %s, 'cust-9', 'email', %s)", [case, order, body])
    engine.execute("INSERT INTO support.orders VALUES (%s, %s, 'TRK')", [order, total])
    engine.execute("INSERT INTO payments.payment_state VALUES (%s, 0, false)", [order])


def sent(action: str, **match: Any) -> list[dict]:
    return [args for a, args, _ in app.SENT if a == action and all(args.get(k) == v for k, v in match.items())]


def decide_calls(fake: FakeModel, claim: str) -> int:
    return sum(1 for r in fake.calls if prompt_text(r).startswith("Pick a remedy") and claim in prompt_text(r))


# --------------------------------------------------------------------------------


def test_small_refund_runs_to_completion(engine, client, fake) -> None:
    async def scenario() -> None:
        async with running(engine, fake):
            new_case(engine, "e2e-a", "oa", "lid cracked, refund 4000", 9000)
            res = await until(lambda: client.result("order_exception", "e2e-a"))
        assert res["status"] == "done"
        assert sent("payments.refund", order_id="oa") == [{"order_id": "oa", "amount_cents": 4000}]
        assert len(sent("email.send", case_id="e2e-a")) == 1
        assert len(fake.calls) == 3  # classify, decide, reply: each paid for once
        # The refund's predicted balance stands in for the world until CDC catches up.
        assert engine.current("row:payments.payment_state/oa/refunded_cents") == 4000
        # No wasted runs: each step waits once per thing it awaits, then finishes.
        runs = dict(engine.query("SELECT step, count(*) FROM runs WHERE case_id = 'e2e-a' GROUP BY step"))
        assert runs == {"triage": 2, "resolve": 3, "reply": 3}

    asyncio.run(scenario())


def test_chargeback_withdraws_a_pending_approval(engine, client, fake) -> None:
    async def scenario() -> None:
        async with running(engine, fake):
            new_case(engine, "e2e-b", "ob", "blender broken, refund 30000", 40000)
            await until(lambda: [a for a in client.approvals("refunds") if a["case_id"] == "e2e-b"])
            engine.execute("UPDATE payments.payment_state SET open_chargeback = true WHERE order_id = 'ob'")
            res = await until(lambda: client.result("order_exception", "e2e-b"))
        assert res["status"] == "done"
        assert sent("payments.refund", order_id="ob") == []
        assert [e["body"] for e in sent("email.send", case_id="e2e-b")] == ["Reply for: a chargeback is in progress"]
        assert [a for a in client.approvals() if a["case_id"] == "e2e-b"] == []
        assert decide_calls(fake, "refund 30000") == 1  # The re-decision was a ledger hit.

    asyncio.run(scenario())


def test_approved_refund(engine, client, fake) -> None:
    async def scenario() -> None:
        async with running(engine, fake):
            new_case(engine, "e2e-c", "oc", "toaster on fire, refund 25000", 40000)
            (req,) = await until(lambda: [a for a in client.approvals("refunds") if a["case_id"] == "e2e-c"])
            assert req["material"] == {"kind": "refund", "amount_cents": 25000}
            client.respond(req["fingerprint"], "approved", approver="ann", shown=req["show"])
            res = await until(lambda: client.result("order_exception", "e2e-c"))
        assert res["status"] == "done"
        assert sent("payments.refund", order_id="oc") == [{"order_id": "oc", "amount_cents": 25000}]

    asyncio.run(scenario())


def test_state_survives_a_runtime_restart(engine, client, fake) -> None:
    async def scenario() -> None:
        async with running(engine, fake):
            new_case(engine, "e2e-d", "od", "kettle leaks, refund 26000", 40000)
            (req,) = await until(lambda: [a for a in client.approvals("refunds") if a["case_id"] == "e2e-d"])
        # No runtime is running. The approval is answered anyway: it is just a row.
        client.respond(req["fingerprint"], "approved", approver="ann")
        async with running(engine, fake):
            res = await until(lambda: client.result("order_exception", "e2e-d"))
        assert res["status"] == "done"
        assert sent("payments.refund", order_id="od") == [{"order_id": "od", "amount_cents": 26000}]
        assert decide_calls(fake, "refund 26000") == 1  # Nothing was asked twice across the restart.

    asyncio.run(scenario())


def test_paused_action_waits_at_the_gate(engine, client, fake) -> None:
    async def scenario() -> None:
        client.pause(action="payments.refund")
        try:
            async with running(engine, fake):
                new_case(engine, "e2e-e", "oe", "mug chipped, refund 1500", 3000)
                await until(lambda: engine.query(
                    "SELECT why FROM held WHERE key = '[\"oe\"]'") == [("settling or paused",)])
                await asyncio.sleep(2)
                assert sent("payments.refund", order_id="oe") == []
                client.resume(action="payments.refund")
                res = await until(lambda: client.result("order_exception", "e2e-e"))
        finally:
            client.resume(action="payments.refund")
        assert res["status"] == "done"
        assert sent("payments.refund", order_id="oe") == [{"order_id": "oe", "amount_cents": 1500}]

    asyncio.run(scenario())


def test_recovery_of_effects_a_dead_runtime_left_mid_flight(engine, client, fake) -> None:
    def plant(effect_id: str, action: str, key: str, args: dict, *states: str) -> None:
        for state in states:
            engine.execute("INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) "
                           "VALUES ('order_exception', %s, %s, %s, %s::jsonb, %s, now())",
                           [effect_id, action, key, __import__("json").dumps(args), state])

    def state_of(effect_id: str) -> str:
        return engine.query("SELECT state FROM effect_state WHERE effect_id = %s", [effect_id])[0][0]

    REFUND_ID, EMAIL_ID, GONE_ID = "a" * 32, "b" * 32, "c" * 32
    refund_args = {"order_id": "of", "amount_cents": 700}
    email_args = {"case_id": "e2e-f", "purpose": "resolution", "customer_id": "c", "body": "hi"}
    plant(REFUND_ID, "payments.refund", '["of"]', refund_args, "admitted", "attempting")
    plant(EMAIL_ID, "email.send", '["e2e-f","resolution"]', email_args, "admitted", "attempting")
    plant(GONE_ID, "payments.refund", '["og"]', {"order_id": "og", "amount_cents": 1}, "admitted")

    async def scenario() -> None:
        async with running(engine, fake):
            await until(lambda: state_of(REFUND_ID) == "confirmed")
    asyncio.run(scenario())

    # Idempotent: retried with the same idempotency key. Not idempotent: an operator decides.
    assert [(a, args, k) for a, args, k in app.SENT if args.get("order_id") == "of"] == [
        ("payments.refund", refund_args, REFUND_ID)]
    assert state_of(EMAIL_ID) == "unknown"
    assert sent("email.send", case_id="e2e-f") == []
    # A reservation whose effect no longer holds is released, freeing its key.
    assert state_of(GONE_ID) == "released"
