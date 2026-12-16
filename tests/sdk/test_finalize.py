"""The final marker has no authority to choose keys or conceal inputs."""

import asyncio
import json

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, DecisionCtx, FinalPage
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

    if not final:

        @app.workflow(over=view, reads=[view])
        async def review(ctx: Ctx, page: Page) -> list[str]:
            return [order.id for order in page.orders]

        return app, review

    @app.decision(over=view, reads=[view], page=final if isinstance(final, FinalPage) else None)
    def review(ctx: DecisionCtx, page: Page) -> list[str]:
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

    def other(ctx, page: Page) -> bool:
        return True

    with pytest.raises(ValueError, match="list result"):
        app.decision(over=view, page=contract)(other)
    app.decision(over=view, reads=[review])(other)
    live, producer = application(False)
    with pytest.raises(ValueError, match="direct view"):
        live.decision(over=live.views["app.pages"], reads=[producer])(other)
    with pytest.raises(ValueError, match="synchronous"):
        app.decision(over=view)(producer.body)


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
    assert not hasattr(Ctx, "finalize")
    assert not asyncio.run(evaluate(ordinary, job, exchange)).nodes[0].finalized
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

    @app.decision(over=app.views["app.pages"])
    def bare(ctx: DecisionCtx, page: Page) -> bool:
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

    @app.decision(over=view)
    def close(ctx: DecisionCtx, item: Item) -> None:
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
