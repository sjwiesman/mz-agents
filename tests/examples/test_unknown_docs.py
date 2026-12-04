"""The operator API of `operations/unknown-effects.md` and `programming/effect-outcomes.md`, run as the pages
show it: list unknown effects, decide each choice from Python and from the CLI, and the two ways a body
handles an unknown effect. The pages' calls and SQL are checked to be the ones run here."""

from __future__ import annotations

import re
import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import BaseModel

from mz_workflows import (
    Ctx,
    EffectFailedError,
    EffectUnknownError,
    Idempotent,
    OutcomeUnknownError,
    Workflow,
    action,
)
from mz_workflows.cli import main
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

GUIDE = Path(__file__).resolve().parents[2] / "docs" / "guide"
RUNBOOK = (GUIDE / "operations" / "unknown-effects.md").read_text()
OUTCOMES = (GUIDE / "programming" / "effect-outcomes.md").read_text()


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Receipt(BaseModel):
    refund_id: str


@action("docs.unrefund", key=("order_id",))
async def unrefund(args: Refund, idempotency_key: str) -> None: ...


@action(
    "docs.refund",
    key=("order_id",),
    idempotency=Idempotent(ttl=timedelta(minutes=1)),
    undo=unrefund,
)
async def refund(args: Refund, idempotency_key: str) -> Receipt:
    raise NotImplementedError


ATTEMPTS: dict[str, list[str]] = {}  # order -> what each call does: "unknown", or a refund ID.


def provider(args: Refund, idempotency_key: str) -> Receipt:
    plan = ATTEMPTS[args.order_id]
    outcome = plan.pop(0) if len(plan) > 1 else plan[0]
    if outcome == "unknown":
        raise OutcomeUnknownError("the provider timed out")
    return Receipt(refund_id=outcome)


refunds = Workflow("refunds")


@refunds.run
async def body(ctx: Ctx, inp: dict) -> str:
    """The body of effect-outcomes.md: an abandoned refund takes the failure path."""
    try:
        receipt = await ctx.maintain(refund, Refund(order_id=ctx.key, amount_cents=4000))
    except EffectFailedError as e:  # failed, or abandoned by an operator
        return ctx.end(f"escalate: {type(e).__name__}")
    ctx.commit(refund, Refund(order_id=ctx.key, amount_cents=4000))  # It stays once the case ends.
    return ctx.end(receipt.refund_id)


notices = Workflow("notices")


@notices.run
async def notice_body(ctx: Ctx, inp: dict) -> str:
    """`on_unknown="raise"` from effect-outcomes.md."""
    try:
        await ctx.maintain(refund, Refund(order_id=ctx.key, amount_cents=1), on_unknown="raise")
    except EffectUnknownError:
        ctx.log("the notice may not have been sent, continuing")
        return ctx.end("continued")
    ctx.commit(refund, Refund(order_id=ctx.key, amount_cents=1))
    return ctx.end("sent")


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(refunds, notices, actions=[refund, unrefund]) as sim:
        sim.action(refund).runs(provider)
        yield sim


def unknown_effect(sim: Simulation, order: str) -> str:
    deadline = time.monotonic() + 60
    while True:
        for e in sim.client.unknown_effects():
            if e.args["order_id"] == order and e.decision is None:
                return e.effect_id
        assert time.monotonic() < deadline, f"no unknown effect for {order}"
        time.sleep(0.05)


def test_the_pages_document_the_calls_run_here() -> None:
    for text in (RUNBOOK, OUTCOMES):
        assert "client.unknown_effects()" in text and "client.decide(" in text
    for line in (
        "mz-workflows decide 4b1e0c2a9f3d... reissue --by ana",
        "mz-workflows decide 4b1e0c2a9f3d... abandon --by ana",
    ):
        assert line in RUNBOOK
    assert 'on_unknown="raise"' in OUTCOMES and "except EffectFailedError as e:" in OUTCOMES


def test_the_runbooks_sql_lists_the_unknown_effects(sim: Simulation) -> None:
    ATTEMPTS["sql-1"] = ["unknown"]
    sim.start(refunds, "sql-1", {})
    eid = unknown_effect(sim, "sql-1")
    (query,) = [q for q in re.findall(r"```sql\n(.*?)```", RUNBOOK, re.S) if "stuck_effects" in q]
    rows = sim._query(query.strip().rstrip(";"))
    assert eid in [r[0] for r in rows]


def test_done_from_python(sim: Simulation) -> None:
    ATTEMPTS["py-done"] = ["unknown"]
    case = sim.start(refunds, "py-done", {})
    eid = unknown_effect(sim, "py-done")
    (e,) = [u for u in sim.client.unknown_effects() if u.effect_id == eid]
    assert (e.workflow, e.case_id, e.action, e.issue, e.decision) == ("refunds", "py-done", "docs.refund", 0, None)
    sim.client.decide(
        eid,
        "done",
        by="ana",
        result={"refund_id": "re_3PQ8x"},
        note="refund re_3PQ8x found at the provider under the idempotency key",
    )
    assert case.result(timedelta(seconds=60)).output == "re_3PQ8x"
    assert len(sim.action(refund).calls()) >= 1


@pytest.mark.parametrize("choice, output", [("reissue", "re_2"), ("abandon", "escalate: EffectAbandonedError")])
def test_reissue_and_abandon_from_the_cli(sim: Simulation, choice: str, output: str) -> None:
    order = f"cli-{choice}"
    ATTEMPTS[order] = ["unknown", "re_2"] if choice == "reissue" else ["unknown"]
    case = sim.start(refunds, order, {})
    eid = unknown_effect(sim, order)
    main(["decide", "--url", sim.url, eid, choice, "--by", "ana", "--note", "nothing at the provider"])
    assert case.result(timedelta(seconds=60)).output == output


def test_raise_instead_of_waiting(sim: Simulation) -> None:
    ATTEMPTS["raise-1"] = ["unknown"]
    assert sim.start(notices, "raise-1", {}).result(timedelta(seconds=60)).output == "continued"
    assert unknown_effect(sim, "raise-1")  # It still awaits an operator.
