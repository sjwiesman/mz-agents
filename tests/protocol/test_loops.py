"""Range questions, local answers and inherited capabilities at a single pin."""

import asyncio
from dataclasses import replace

import pytest

from mz_workflows import App, Continue, Ctx, Stop
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.spans import SPAN, Boundary, Span
from mz_workflows.sdk.worker import evaluate
from tests.protocol.test_contract import Row

app = App("ranges")
driver = app.view("a.driver", "id", Row)
calls = []


async def page(ctx: Ctx, i: int, state: int, length: int) -> Continue[int] | Stop[int]:
    calls.append(i)
    ctx.rows(driver).get(str(i))
    ctx.rows(driver).get(str(i + 1))
    return Stop(state + 1) if i + 1 == length else Continue(state + 1)


@app.workflow(over=driver, reads=[driver], loops=[page])
async def root(ctx: Ctx, row: Row) -> int:
    return await ctx.loop("pages", init=0, inputs=row.qty, transition=page)


def collect(batch_size=128):
    calls.clear()
    job = pb.Invoke(fn="root", owner="root:k", args='{"qty":5}')
    ledger = Ledger(app, job)

    async def exchange(request):
        if isinstance(request, pb.Fetch):
            return pb.Frame(values=ledger.supply(ledger.check_fetch(request), None, False))
        return pb.Frame(found=ledger.found(ledger.check_lookup(request), None, cold=True))

    result = asyncio.run(evaluate(app, job, exchange, batch_size=batch_size))
    ledger.verify(result)
    return ledger, result


def test_compose():
    ledger, result = collect()
    assert calls == list(range(5))
    last = result.nodes[-2]
    assert Span.decode(last.args).width == 4
    assert Boundary.decode(last.result) == Boundary(True, 5, "5")
    assert len(last.slots) == 1
    with pytest.raises(ProtocolError, match="unknown read"):
        Ledger(app, ledger.invoke).verify(result)
    last.slots.add(local=0)
    with pytest.raises(ProtocolError, match="past stop"):
        ledger.verify(result)


@pytest.mark.parametrize("corruption", ["state", "stop", "end", "scope", "child", "gap"])
def test_reject_disconnected_ranges(corruption):
    ledger, result = collect()
    parent = next(
        t for t in result.nodes if t.fn == SPAN and Span.decode(t.args).lo == 2 and Span.decode(t.args).width == 2
    )
    right = result.nodes[parent.slots[1].local]
    match corruption:
        case "state":
            right.args = replace(Span.decode(right.args), state="80").encode()
        case "stop":
            parent.result = Boundary(True, 4, "4").encode()
        case "end":
            parent.result = Boundary(False, 3, "4").encode()
        case "scope":
            parent.args = replace(Span.decode(parent.args), name="other").encode()
        case "child":
            parent.slots[1].local = 0
        case "gap":
            right.gap = True
    with pytest.raises(ProtocolError):
        ledger.verify(result)


def test_partial_batch():
    ledger, result = collect(3)
    assert calls == [0, 1, 2]
    gap = next(t for t in result.nodes if t.gap)
    assert Span.decode(gap.args).lo == 3
    assert not result.nodes[-1].HasField("result")
    gap.result = Boundary(True, 4, "4").encode()
    with pytest.raises(ProtocolError):
        ledger.verify(result)


restricted = App("readonly")
view = restricted.view("a.driver", "id", Row)


@restricted.action(key=str)
async def hold(target: str) -> str:
    return "held"


@hold.undo
async def clear(receipt: str) -> None:
    pass


@restricted.action(key=str)
async def send(target: str) -> str:
    return "sent"


async def write(ctx: Ctx, i: int, state: int, mode: int) -> Stop[int]:
    if mode % 2:
        await ctx.commit(send, "k")
    else:
        await ctx.maintain(hold, "k")
    return Stop(state)


async def nest(ctx: Ctx, i: int, state: int, mode: int) -> Stop[int]:
    return Stop(await ctx.loop("inner", init=0, inputs=mode, transition=write))


@restricted.compute(loops=[write, nest])
async def helper(ctx: Ctx, mode: int) -> int:
    return await ctx.loop("outer", init=0, inputs=mode, transition=nest)


@restricted.workflow(over=view, calls=[helper], maintain=[hold], commit=[send])
async def caller(ctx: Ctx, row: Row) -> int:
    mode = row.qty or 0
    return await (ctx.step if mode < 2 else ctx.compute)(helper, mode)


@pytest.mark.parametrize("mode", range(4))
def test_read_only(mode):
    async def exchange(request):
        return pb.Frame(found=pb.Found())

    job = pb.Invoke(fn="caller", owner="caller:k", args=f'{{"qty":{mode}}}')
    with pytest.raises(ProtocolError, match=r"unauthorized (commit|maintain)"):
        asyncio.run(evaluate(restricted, job, exchange))


def test_no_capture():
    hidden = 7

    async def unsafe(ctx: Ctx, i: int, state: int, inputs: int) -> Stop[int]:
        return Stop(hidden)

    with pytest.raises(ValueError, match="captured"):
        App("capture").compute(loops=[unsafe])(helper.body)


def test_pin_loss_unwinds_a_parked_call():
    finished = []

    async def exchange(request):
        assert isinstance(request, pb.Fetch)
        raise ProtocolError("snapshot lost")

    local = App("unwind")
    rows = local.view("a.v", "id", Row)

    @local.workflow(over=rows, reads=[rows])
    async def read(ctx: Ctx, row: Row) -> bool:
        try:
            return ctx.rows(rows).get("i") is None
        finally:
            finished.append(True)

    with pytest.raises(ProtocolError, match="snapshot lost"):
        asyncio.run(evaluate(local, pb.Invoke(fn=read.name, args='{"qty":1}'), exchange))
    assert finished == [True]


def test_external_suspension_requires_a_provider():
    local = App("suspend")
    rows = local.view("a.v", "id", Row)

    @local.workflow(over=rows)
    async def invalid(ctx: Ctx, row: Row) -> int:
        await asyncio.sleep(0)
        return 0

    async def exchange(request):
        raise AssertionError(request)

    with pytest.raises(ProtocolError, match="SDK"):
        asyncio.run(evaluate(local, pb.Invoke(fn=invalid.name, args='{"qty":1}'), exchange))
