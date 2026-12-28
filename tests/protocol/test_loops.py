"""Loops as calls, local answers and capabilities at a single pin."""

import asyncio
import json
from functools import partial

import pytest

from mz_workflows import App, Continue, Ctx, Iteration, Stop
from mz_workflows.sdk.app import Compute
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from tests.protocol.relay import Relay
from tests.protocol.test_contract import Row

app = App("ranges")
driver = app.view("a.driver", "id", Row)
calls = []


@app.loop(uses=[driver])
async def page(ctx: Ctx, i: int, state: int, length: int) -> Iteration[int]:
    calls.append(i)
    ctx.rows(driver).get(str(i))
    ctx.rows(driver).get(str(i + 1))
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
    # Steps 0, 1, 2 and 3 under [2,4), and 4 under [4,8) and [4,6). It stops there.
    asked = [(f.lookup.fn, json.loads(f.lookup.args)[:-2]) for f in relay.facts if f.HasField("lookup")]
    page, split = "page", "page$range"
    assert asked == [
        (page, [0]),
        (page, [1]),
        (split, [2, 2]),
        (page, [2]),
        (page, [3]),
        (split, [4, 4]),
        (split, [4, 2]),
        (page, [4]),
    ]
    assert not relay.stream.stack


def test_partial_batch():
    relay = collect(4)
    assert calls == [0, 1, 2]
    gap = next(i for i, f in enumerate(relay.facts) if f.end.gap)
    assert json.loads(relay.facts[gap - 1].lookup.args)[0] == 3
    assert relay.facts[-1].end.suspended


def test_a_replay_runs_only_what_is_missing():
    known = {("page", 0): (1, "1"), ("page", 1): (2, "2"), ("page$range", 2): (4, "4")}
    calls.clear()
    facts = []

    async def exchange(batch):
        facts.extend(batch.facts)
        last, count = batch.facts[-1], len(facts)
        if last.HasField("fetch"):
            return pb.Frame(values=pb.Values(read_id=count))
        if not last.HasField("lookup"):
            return None
        found = pb.Found(reference=pb.Reference(position=count, occurrence=str(count)))
        if answer := known.get((last.lookup.fn, json.loads(last.lookup.args)[0])):
            position, state = answer
            found.result = json.dumps([False, position, state], separators=(",", ":"))
        return pb.Frame(found=found)

    asyncio.run(evaluate(app, pb.Invoke(fn="root", owner="root:k", args='{"qty":5}'), exchange))
    assert calls == [4]
    assert facts[-1].end.result == "5"


doubt = App("doubt")
doubt_rows = doubt.view("a.v", "id", Row)


@doubt.action(key="self")
async def pay(target: str) -> str:
    return target


@doubt.loop(commit=[pay])
async def each(ctx: Ctx, i: int, state: int, inputs: int) -> Iteration[int]:
    await ctx.commit(pay, str(i))
    return Continue(state + 1)


@doubt.workflow(over=doubt_rows, uses=[each], commit=[pay])
async def pays(ctx: Ctx, row: Row) -> int:
    return await ctx.loop(each, init=0, inputs=0)


def test_an_unknown_outcome_in_a_step_stops_every_range_around_it():
    facts, paid = [], []

    async def exchange(batch):
        facts.extend(batch.facts)
        last = batch.facts[-1]
        if last.HasField("lookup"):
            reference = pb.Reference(position=len(facts), occurrence=str(len(facts)))
            return pb.Frame(found=pb.Found(reference=reference))
        if last.HasField("fetch"):
            paid.append(json.loads(batch.facts[-2].declare.payload))
            answer = pb.Answer(unknown="timed out") if paid[-1] == "3" else pb.Answer(result='"r"')
            return pb.Frame(values=pb.Values(answers=[answer]))
        return None

    asyncio.run(evaluate(doubt, pb.Invoke(fn="pays", owner="pays:k", args='{"qty":1}'), exchange))
    assert paid == ["0", "1", "2", "3"]
    ends = [fact.end.WhichOneof("outcome") for fact in facts if fact.HasField("end")]
    assert ends == ["result", "result", "result", "paused", "suspended", "suspended"]


restricted = App("readonly")
view = restricted.view("a.driver", "id", Row)


@restricted.action(key="self")
async def hold(target: str) -> str:
    return "held"


@hold.undo
async def clear(receipt: str) -> None:
    pass


@restricted.action(key="self")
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
async def helper(ctx: Ctx, mode: int) -> int:
    return await ctx.loop(nest, init=0, inputs=mode)


@restricted.workflow(over=view, uses=[helper], maintain=[hold], commit=[send])
async def caller(ctx: Ctx, row: Row) -> int:
    mode = row.qty or 0
    return await (ctx.freeze if mode < 2 else ctx.call)(helper, mode)


@pytest.mark.parametrize("mode", range(4))
def test_read_only(mode):
    async def exchange(request):
        return pb.Frame(found=pb.Found(reference=pb.Reference(occurrence="1")))

    job = pb.Invoke(fn="caller", owner="caller:k", args=f'{{"qty":{mode}}}')
    with pytest.raises(ProtocolError, match=r"unauthorized (commit|maintain)"):
        asyncio.run(evaluate(restricted, job, exchange))


acting = App("acts")
acting_rows = acting.view("a.v", "id", Row)


@acting.action(key="self")
async def mark(target: str) -> str:
    return target


@acting.loop(commit=[mark])
async def acts(ctx: Ctx, i: int, state: int, inputs: int) -> Stop[int]:
    await ctx.commit(mark, "k")
    return Stop(state)


def test_callers_list_the_actions_of_what_they_use():
    @acting.compute(uses=[acts], commit=[mark])
    async def signs(ctx: Ctx) -> int:
        return await ctx.loop(acts, init=0, inputs=0)

    async def forgets(ctx: Ctx, *args) -> int:
        return 0

    async def forgets_too(ctx: Ctx, i: int, state: int, inputs: int) -> Stop[int]:
        return Stop(0)

    for used in (acts, signs):
        for register in (acting.compute, partial(acting.workflow, over=acting_rows)):
            with pytest.raises(ValueError, match="must list mark in commit="):
                register(uses=[used])(forgets)
        with pytest.raises(ValueError, match="must list mark in commit="):
            acting.loop(uses=[used])(forgets_too)


def test_a_call_that_acts_cannot_be_frozen():
    app = App("frozen")
    rows = app.view("a.v", "id", Row)

    @app.action(key="self")
    async def pay(target: str) -> str:
        return target

    @app.compute(commit=[pay])
    async def settle(ctx: Ctx) -> str:
        return await ctx.commit(pay, "k")

    @app.workflow(over=rows, uses=[settle], commit=[pay])
    async def root(ctx: Ctx, row: Row) -> str:
        return await ctx.freeze(settle)

    async def exchange(request):
        return pb.Frame(found=pb.Found(reference=pb.Reference(occurrence="1")))

    with pytest.raises(ProtocolError, match="cannot freeze settle"):
        asyncio.run(evaluate(app, pb.Invoke(fn="root", args='{"qty":1}'), exchange))


def test_only_the_step_reads_what_a_loop_uses():
    assert root.reads == () and page.step.reads == (driver,)
    assert not root.inputs() and page.step.inputs() == {"a.driver": driver}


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


def test_a_call_to_itself_needs_other_arguments():
    app = App("circle")
    rows = app.view("a.v", "id", Row)

    async def spin(ctx: Ctx, n: int) -> int:
        return await ctx.call(spinning, n)

    spinning = app._register(Compute, None, [], recursive=True)(spin)

    @app.workflow(over=rows, uses=[spinning])
    async def root(ctx: Ctx, row: Row) -> int:
        return await ctx.call(spinning, 1)

    async def exchange(request):
        return pb.Frame(found=pb.Found(reference=pb.Reference(occurrence="1")))

    with pytest.raises(ProtocolError, match="itself with the same arguments"):
        asyncio.run(evaluate(app, pb.Invoke(fn="root", args='{"qty":1}'), exchange))
