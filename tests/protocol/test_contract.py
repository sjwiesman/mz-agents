import asyncio
import json
from datetime import timedelta
from decimal import Decimal
from typing import Literal

import pytest
from pydantic import BaseModel, TypeAdapter

from mz_workflows import App, Ctx
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts import digest, encode_application
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError, decode
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.evidence import Policy
from mz_workflows_runtime.inputs import ReadResult, UseResult
from tests.contracts.vectors import application
from tests.protocol import fixtures, vectors
from tests.protocol.relay import Relay, terminal


class Row(BaseModel):
    qty: int | None


def test_fixtures() -> None:
    with pytest.raises(ValueError):
        encode(TypeAdapter(float | None), float("nan"))
    assert fixtures.frames() == fixtures.OUT.read_text()
    pin = pb.Frame(id="1", assignment=pb.AssignmentId(slot=1, epoch=4))
    for msg in (
        pb.Frame(id="2", assignment=pin.assignment, values=pb.Values()),
        pb.Frame(id="1", assignment=pb.AssignmentId(slot=1, epoch=5), values=pb.Values()),
        pb.Frame(id="1", assignment=pb.AssignmentId(slot=2, epoch=4), values=pb.Values()),
        pb.Frame(id="1", values=pb.Values()),
    ):
        with pytest.raises(ProtocolError, match="snapshot"):
            decode(msg.SerializeToString(), "values", pin=pin)


def test_identity_vectors() -> None:
    assert vectors.vectors() == vectors.OUT.read_text()
    ids = {(case["namespace"], case["value"]): case["id"] for case in json.loads(vectors.OUT.read_text())}
    assert len(set(ids.values())) == len(ids) == len(vectors.CASES)
    assert digest("test", {"a": None, "b": 1}) == ids["test", '{"a":null,"b":1}']
    for text in ("1.0", "1.00"):
        assert encode(TypeAdapter(Decimal), Decimal(text)) == f'"{text}"'


def test_runtime_keys_match_the_vectors() -> None:
    ids = {(case["namespace"], case["value"]): case["id"] for case in json.loads(vectors.OUT.read_text())}
    deployed = load(encode_application(application()))
    policy = Policy(deployed, "fulfill:o")
    declared = pb.Declaration(action="purchase", kind="commit", payload='{"order":"o","sku":"a/b","units":1}')
    bound = policy.bind(deployed.functions["fulfill"], declared)
    assert bound.intent.resource == ids["resource", '["purchase","o/a~1b"]']
    for args in ('["1.0"]', '["1.00"]'):
        query = pb.Query(name="model", args=args, rules=Rules())
        found = policy.question(deployed.functions["quote"], query)
        value = json.dumps(["shop-1", "fulfill:o", "model", "scripted-1", args], separators=(",", ":"))
        assert found.fingerprint == ids["observe", value]


def test_presence_separates_absent_from_null() -> None:
    absent = pb.Values.FromString(pb.Values(read_id=1).SerializeToString())
    null = pb.Values.FromString(pb.Values(read_id=1, payload="null").SerializeToString())
    assert not absent.HasField("payload")
    assert null.HasField("payload") and null.payload == "null"


def test_reject_forged_evidence() -> None:
    app = App("test")
    view = app.view("a.v", "id", Row)

    @app.compute(uses=[view])
    async def helper(ctx: Ctx, n: int) -> bool:
        return n > 0

    @app.workflow(over=view, uses=[helper])
    async def root(ctx: Ctx, row: Row) -> bool:
        return await ctx.call(helper, row.qty or 0)

    job = pb.Invoke(owner="root:k", fn="root", args='{"qty":1}')

    async def run():
        for bad in [
            pb.Fact(fetch=pb.Fetch(fn="root", source="a.v", key="k")),
            pb.Fact(fetch=pb.Fetch(fn="helper", source="a.v", key="k")),
            pb.Fact(repeat=pb.Reference(occurrence="forged")),
            pb.Fact(reread=1),
            pb.Fact(compensate=1),
            pb.Fact(),
        ]:
            relay = Relay(app, job)
            with pytest.raises(ProtocolError):
                await relay.exchange(pb.Batch(first=1, facts=[bad]))
            relay.db.peek.assert_not_called()
        relay = Relay(app, job)
        with pytest.raises(ProtocolError):
            await relay.exchange(pb.Batch(first=2, facts=[pb.Fact(end=pb.End(result="true"))]))
        await relay.exchange(
            pb.Batch(first=1, facts=[pb.Fact(lookup=pb.Lookup(caller="root", fn="helper", args="[1]"))])
        )
        with pytest.raises(ProtocolError):
            await relay.stream.finish(pb.Finish(count=1))
        await relay.exchange(pb.Batch(first=2, facts=[pb.Fact(end=pb.End(result="true"))]))
        with pytest.raises(ProtocolError):
            await relay.exchange(pb.Batch(first=3, facts=[pb.Fact(fetch=pb.Fetch(fn="helper", source="a.v", key="k"))]))

    asyncio.run(run())


def test_unknown_absent_and_present_null() -> None:
    app = App("test")
    v = app.view("a.v", "id", Row)

    @app.workflow(over=v, uses=[v])
    async def root(ctx: Ctx, row: Row) -> bool:
        assert ctx.read(v, "missing") is None
        present = ctx.read(v, "present")
        return present is not None and present.qty is None

    invoke = pb.Invoke(owner="root:1", fn="root", args='{"qty":1}')
    from mz_workflows_runtime.codec import Update

    relay = Relay(app, invoke)
    relay.db.peek.side_effect = lambda name, epoch, key: (
        [Update(key, (0, '{"qty":null}'))] if name == "rows" and key[1] == "present" else []
    )
    asyncio.run(relay.run())
    assert relay.facts[-1].end.result == "true"
    assert relay.values("read") == [
        (0, "a.v", "missing", ReadResult.MISSING()),
        (1, "a.v", "present", ReadResult.PRESENT('{"qty":null}')),
    ]


def test_nested_helpers_cannot_declare_writes() -> None:
    app = App("test")
    view = app.view("a.v", "id", Row)

    @app.action(key="self")
    async def forbidden(target: str) -> str:
        return "sent"

    @app.compute()
    async def unsafe(ctx) -> bool:
        ctx.commit(forbidden, "key")
        return True

    @app.workflow(over=view, uses=[unsafe])
    async def root(ctx: Ctx, row: Row) -> bool:
        return await ctx.call(unsafe)

    async def exchange(request):
        return pb.Frame(found=pb.Found(reference=pb.Reference(occurrence="1")))

    with pytest.raises(ProtocolError, match="commit"):
        asyncio.run(evaluate(app, pb.Invoke(fn="root", args='{"qty":1}'), exchange))


def test_suspension_evidence():
    class Setting(BaseModel):
        name: Literal["same"]
        value: str

    app = App("effects")
    driver = app.view("a.v", "id", Row)

    @app.action(key="name")
    async def set_value(target: Setting) -> str:
        return "ok"

    @set_value.undo
    async def clear(receipt: str) -> None:
        pass

    @app.workflow(over=driver, maintain=[set_value])
    async def root(ctx: Ctx, row: Row) -> str:
        return await ctx.maintain(set_value, Setting(name="same", value="value"))

    app.workflow(over=driver, maintain=[set_value])(second_root)

    invoke = pb.Invoke(fn="root", owner="root:x", args='{"qty":1}')
    relay = Relay(app, invoke, epoch=42)
    asyncio.run(relay.run())
    assert [intent.request.key for intent in relay.values("intent")] == ["same"]
    assert relay.values("use") == [((1, 1), (1, 0, UseResult.UNANSWERED()))]
    assert relay.facts[-1].end.suspended
    assert list(relay.facts[1].fetch.effects) == [1]
    for bad in (
        pb.Fact(fetch=pb.Fetch(fn="root", effects=[1])),
        pb.Fact(end=pb.End(deadline_ms=42)),
        pb.Fact(end=pb.End(step=True)),
    ):
        with pytest.raises(ProtocolError):
            asyncio.run(Relay(app, invoke, epoch=42).exchange(pb.Batch(first=1, facts=[bad])))


async def second_root(ctx: Ctx, row: Row) -> str:
    return "unused"


def test_absolute_timer():
    from datetime import UTC, datetime, timedelta

    app = App("sleep")
    driver = app.view("a.v", "id", Row)
    when = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=41001)

    @app.workflow(over=driver)
    async def root(ctx: Ctx, row: Row) -> bool:
        await ctx.sleep_until(when)
        return True

    async def exchange(_):
        raise AssertionError

    job = pb.Invoke(fn="root", owner="root:i", args='{"qty":1}')
    assert terminal(app, job, 41).deadline_ms == 42
    assert terminal(app, job, 42).result == "true"
    when = when.replace(tzinfo=None)
    with pytest.raises(ValueError, match="timezone"):
        asyncio.run(evaluate(app, job, exchange, 41))


def test_private_observations_and_seal_handles():
    app = App("private")
    driver = app.view("a.v", "id", Row)

    @app.observable(version="v1")
    async def price(tenant: str) -> int:
        return 1

    @app.compute(uses=[price])
    async def private(ctx: Ctx, tenant: str) -> int:
        return await ctx.call(price, tenant)

    @app.workflow(over=driver, uses=[private])
    async def root(ctx: Ctx, row: Row) -> int:
        return await ctx.freeze(private, "a")

    job = pb.Invoke(fn="root", owner="root:i", args='{"qty":1}')

    async def run():
        relay = Relay(app, job)
        with pytest.raises(ProtocolError):
            await relay.exchange(
                pb.Batch(
                    first=1,
                    facts=[pb.Fact(fetch=pb.Fetch(fn="root", observations=[pb.Query(name="price", args='["a"]')]))],
                )
            )
        relay = Relay(app, job)
        await relay.exchange(
            pb.Batch(first=1, facts=[pb.Fact(lookup=pb.Lookup(caller="root", fn="private", args='["a"]', step=True))])
        )
        with pytest.raises(ProtocolError):
            await relay.exchange(
                pb.Batch(
                    first=2, facts=[pb.Fact(lookup=pb.Lookup(caller="private", fn="private", args='["a"]', step=True))]
                )
            )
        relay = Relay(app, job)
        await relay.run()
        assert relay.facts[-1].end.suspended
        assert [c.args[0] for c in relay.db.peek.await_args_list][:1] == ["steps"]

    asyncio.run(run())


def test_policy_validation_and_timeout():
    from mz_workflows.sdk.worker import call_provider

    with pytest.raises(ValueError):
        App("test").action(key="self", timeout=timedelta(milliseconds=0))
    with pytest.raises(ValueError):
        App("test").observable(timeout=timedelta(microseconds=1))
    with pytest.raises(ValueError):
        App("test").pool("calls", limit=True)
    app = App("timeout")

    @app.observable(timeout=timedelta(milliseconds=10))
    async def slow() -> int:
        await asyncio.sleep(1)
        return 0

    assert asyncio.run(call_provider(slow)).unknown


def test_limits_and_backpressure():
    from mz_workflows_contracts.protocol.session import MAX_BATCH, MAX_FACTS

    app = App("bounded")
    source = app.view("a.v", "id", Row)

    @app.workflow(over=source, uses=[source])
    async def read(ctx: Ctx, row: Row) -> bool:
        return True

    invoke = pb.Invoke(fn="read", owner="read:a", args='{"qty":1}')

    async def run():
        relay = Relay(app, invoke)
        stream = relay.stream
        fetch = pb.Fact(fetch=pb.Fetch(fn="read", source="a.v", key="a"))
        with pytest.raises(ProtocolError, match="sequence"):
            await stream.batch(pb.Batch(first=1, facts=[fetch] * (MAX_BATCH + 1)))
        relay.db.peek.assert_not_called()
        stream.events = asyncio.Queue(maxsize=1)
        await stream.batch(pb.Batch(first=1, facts=[fetch]))
        repeat = pb.Fact(reread=1)
        await stream.batch(pb.Batch(first=2, facts=[repeat] * (MAX_BATCH - 1)))
        assert stream.events.full()
        pending = asyncio.create_task(stream.batch(pb.Batch(first=MAX_BATCH + 1, facts=[repeat] * MAX_BATCH)))
        await asyncio.sleep(0)
        assert not pending.done()
        assert len(stream.events.get_nowait().rows) == MAX_BATCH
        await pending
        assert len(stream.events.get_nowait().rows) == MAX_BATCH
        stream.count = MAX_FACTS
        with pytest.raises(ProtocolError, match="too many"):
            await stream.emit("read", ())
        with pytest.raises(ProtocolError, match="data limit"):
            await Relay(app, invoke).stream.emit("read", (), "x" * (8 << 20))

    asyncio.run(run())
