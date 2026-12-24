"""Range questions, local answers and inherited capabilities at a single pin."""

import asyncio

import pytest

from mz_workflows import App, Continue, Ctx, HelperCtx, Iteration, Stop
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.spans import Span
from mz_workflows.sdk.worker import evaluate
from tests.protocol.relay import Relay
from tests.protocol.test_contract import Row

app = App("ranges")
driver = app.view("a.driver", "id", Row)
calls = []


@app.loop(uses=[driver])
async def page(ctx: Ctx, i: int, state: int, length: int) -> Iteration[int]:
    calls.append(i)
    ctx.read(driver, str(i))
    ctx.read(driver, str(i + 1))
    return Stop(state + 1) if i + 1 == length else Continue(state + 1)


@app.workflow(over=driver, uses=[page])
async def root(ctx: Ctx, row: Row) -> int:
    return await ctx.loop(page, init=0, inputs=row.qty or 0)


def collect(batch_size=128):
    calls.clear()
    job = pb.Invoke(fn="root", owner="root:k", args='{"qty":5}')
    relay = Relay(app, job)
    asyncio.run(relay.run(batch_size))
    return relay


def test_compose():
    relay = collect()
    assert calls == list(range(5))
    assert relay.facts[-1].end.result == "5"
    assert relay.facts[-2].end.composed
    assert len([f for f in relay.facts if f.end.HasField("transition")]) == 5
    assert not relay.stream.stack


def test_partial_batch():
    relay = collect(3)
    assert calls == [0, 1, 2]
    gap = next(i for i, f in enumerate(relay.facts) if f.end.gap)
    assert Span.decode(relay.facts[gap - 1].lookup.args).lo == 3
    assert relay.facts[-1].end.suspended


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


@restricted.loop()
async def write(ctx, i: int, state: int, mode: int) -> Stop[int]:
    if mode % 2:
        await ctx.commit(send, "k")
    else:
        await ctx.maintain(hold, "k")
    return Stop(state)


@restricted.loop(uses=[write])
async def nest(ctx, i: int, state: int, mode: int) -> Stop[int]:
    return Stop(await ctx.loop(write, init=0, inputs=mode))


@restricted.compute(uses=[nest])
async def helper(ctx: HelperCtx, mode: int) -> int:
    return await ctx.loop(nest, init=0, inputs=mode)


@restricted.workflow(over=view, uses=[helper], maintain=[hold], commit=[send])
async def caller(ctx: Ctx, row: Row) -> int:
    mode = row.qty or 0
    return await (ctx.freeze if mode < 2 else ctx.call)(helper, mode)


@pytest.mark.parametrize("mode", range(4))
def test_read_only(mode):
    async def exchange(request):
        return pb.Frame(found=pb.Found())

    job = pb.Invoke(fn="caller", owner="caller:k", args=f'{{"qty":{mode}}}')
    with pytest.raises(ProtocolError, match=r"unauthorized (commit|maintain)"):
        asyncio.run(evaluate(restricted, job, exchange))


acting = App("acts")
acting_rows = acting.view("a.v", "id", Row)


@acting.action(key=str)
async def mark(target: str) -> str:
    return target


@acting.loop()
async def acts(ctx: Ctx, i: int, state: int, inputs: int) -> Stop[int]:
    await ctx.commit(mark, "k")
    return Stop(state)


def test_a_loop_that_acts_needs_a_workflow():
    with pytest.raises(ValueError, match="must ask for Ctx"):

        @acting.loop(uses=[acts])
        async def hides(ctx: HelperCtx, i: int, state: int, inputs: int) -> Stop[int]:
            return Stop(state)

    with pytest.raises(ValueError, match="only a workflow"):
        acting.compute(uses=[acts])
    with pytest.raises(ValueError, match="more access"):

        @acting.compute()  # ty: ignore[invalid-argument-type]
        async def greedy(ctx: Ctx) -> int:
            return 0

    @acting.workflow(over=acting_rows, uses=[acts], commit=[mark])
    async def root(ctx: Ctx, row: Row) -> int:
        return await ctx.loop(acts, init=0, inputs=0)

    assert root.loops == {"acts": acts}


def test_a_loop_brings_what_it_uses():
    assert root.reads == (driver,) and root.inputs() == {"a.driver": driver}


def test_no_capture():
    hidden = 7

    app = App("capture")

    async def unsafe(ctx: Ctx, i: int, state: int, inputs: int) -> Stop[int]:
        return Stop(hidden)

    with pytest.raises(ValueError, match="captured"):
        app.loop()(unsafe)


def test_pin_loss_unwinds_a_parked_call():
    finished = []

    async def exchange(request):
        assert request.facts[-1].HasField("fetch")
        raise ProtocolError("snapshot lost")

    local = App("unwind")
    rows = local.view("a.v", "id", Row)

    @local.workflow(over=rows, uses=[rows])
    async def read(ctx: Ctx, row: Row) -> bool:
        try:
            return ctx.read(rows, "i") is None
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
