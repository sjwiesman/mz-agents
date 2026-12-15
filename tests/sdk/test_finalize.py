"""The final marker has no authority to choose keys or conceal inputs."""

import asyncio
import json

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, FinalPage
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.cycle import finalize
from mz_workflows.runtime.evidence import Ledger, Proof
from mz_workflows.runtime.graph import Work
from mz_workflows.sdk.worker import evaluate


class Item(BaseModel):
    id: str


class Page(BaseModel):
    orders: list[Item]


def application(final):
    app = App("final")
    view = app.view("app.pages", "symbol", Page)

    @app.workflow(over=view, reads=[view], final=final)
    async def review(ctx: Ctx, page: Page) -> list[str]:
        return ctx.finalize([order.id for order in page.orders])

    return app, review


contract = FinalPage(items="orders", key="id", limit=2)


def test_registration():
    assert len({application(final)[0].manifest for final in (True, False, contract)}) == 3
    for page in (
        FinalPage(items="missing", key="id", limit=1),
        FinalPage(items="orders", key="missing", limit=1),
        FinalPage(items="orders", key="id", limit=0),
    ):
        with pytest.raises(ValueError):
            application(page)
    app, review = application(True)
    view = app.views["app.pages"]

    async def other(ctx, page: Page) -> bool:
        return True

    with pytest.raises(ValueError, match="list result"):
        app.workflow(over=view, final=contract)(other)
    app.workflow(over=view, reads=[review], final=True)(other)
    live, producer = application(False)
    with pytest.raises(ValueError, match="direct view"):
        live.workflow(over=live.views["app.pages"], reads=[producer], final=True)(other)
    with pytest.raises(ValueError, match="direct view"):
        app.workflow(over=view, calls=[review], final=True)(other)


def test_marker_and_evidence():
    app, _ = application(True)
    job = pb.Invoke(owner="review:X", fn="review", args='{"orders":[]}')
    ledger = Ledger(app, job)

    async def exchange(_):
        raise AssertionError("unexpected fetch")

    result = asyncio.run(evaluate(app, job, exchange))
    assert result.nodes[0].finalized
    assert ledger.verify(result)[0].result == "[]"
    ordinary, _ = application(False)
    with pytest.raises(ProtocolError, match="final workflow"):
        asyncio.run(evaluate(ordinary, job, exchange))
    with pytest.raises(ProtocolError, match="marker"):
        Ledger(ordinary, job).verify(result)
    trace = result.nodes[0]
    trace.finalized = False
    with pytest.raises(ProtocolError, match="marker"):
        ledger.verify(result)
    trace.finalized = True
    trace.deadline_ms = 7
    with pytest.raises(ProtocolError, match="pure final"):
        ledger.verify(result)
    trace.ClearField("deadline_ms")
    read = ledger.supply(pb.Fetch(fn="review", source="app.pages", key="x"), None, False)
    with pytest.raises(ProtocolError, match="every fetch"):
        ledger.verify(result)
    trace.slots.add(read=read.handle)
    assert ledger.verify(result)[0].reads[0][2] == "x"

    @app.workflow(over=app.views["app.pages"], final=True)
    async def bare(ctx: Ctx, page: Page) -> bool:
        return True

    with pytest.raises(ProtocolError, match=r"ctx\.finalize"):
        asyncio.run(evaluate(app, pb.Invoke(fn="bare", args=job.args), exchange))


@pytest.mark.parametrize(
    ("keys", "values"),
    [
        ([], []),
        (["x", "y", "z"], ["a", "b", "c"]),
        (["x", "x"], ["a", "b"]),
        ([""], ["a"]),
        (["x"], []),
        (["x"], ["a", "b"]),
    ],
)
def test_exact_group(keys, values):
    _, fn = application(contract)
    args = json.dumps({"orders": [{"id": k} for k in keys]})
    job = Work("review:X", "review", "X", 0, "invoke", "review", args, None, "1")
    with pytest.raises(ProtocolError):
        finalize(fn, job, Proof(fn.name, args, json.dumps(values)), 0)


def test_null_is_a_completed_value():
    app = App("void")
    view = app.view("app.requests", "id", Item)

    @app.workflow(over=view, final=True)
    async def close(ctx: Ctx, item: Item) -> None:
        return ctx.finalize(None)

    async def exchange(_):
        raise AssertionError("unexpected fetch")

    job = pb.Invoke(owner="close:X", fn="close", args='{"id":"X"}')
    result = asyncio.run(evaluate(app, job, exchange))
    [proof] = Ledger(app, job).verify(result)
    assert result.nodes[0].finalized and proof.result == "null"
    work = Work(job.owner, job.fn, "X", 0, "invoke", job.fn, job.args, None, "1")
    proposal = finalize(close, work, proof, 0)
    assert json.loads(proposal.writes["final", "close:X"])["encoded"] == "null"
