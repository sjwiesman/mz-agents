import asyncio
import json
from decimal import Decimal

import pytest
from pydantic import BaseModel, TypeAdapter

from mz_workflows import App, Ctx
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import same
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime.evidence import Ledger, node_key
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.worker import evaluate
from tests.protocol import fixtures, vectors


class Row(BaseModel):
    qty: int | None


def test_fixtures() -> None:
    assert encode(TypeAdapter(Decimal), Decimal("1.00")) == '"1.00"'
    with pytest.raises(ValueError):
        encode(TypeAdapter(float | None), float("nan"))
    assert fixtures.frames() == fixtures.OUT.read_text()
    assert vectors.vectors() == vectors.OUT.read_text()
    ids = json.loads(vectors.vectors())
    assert len(set(ids.values())) == len(ids)
    assert not same(Decimal("1.0"), Decimal("1.00"))
    assert node_key("a:b", "c", "[]") != node_key("a", "bc", "[]")
    pin = pb.Frame(id="1", read_at="4")
    for msg in (pb.Frame(id="2", read_at="4", values=pb.Values()), pb.Frame(id="1", read_at="5", values=pb.Values())):
        with pytest.raises(ProtocolError, match="snapshot"):
            decode(msg.SerializeToString(), "values", pin=pin)


def test_reject_forged_evidence() -> None:
    app = App("test")
    view = app.view("a.v", "id", Row)

    @app.compute(reads=[view])
    async def helper(ctx: Ctx, n: int) -> bool:
        return n > 0

    @app.workflow(over=view, calls=[helper])
    async def root(ctx: Ctx, row: Row) -> bool:
        return await ctx.compute(helper, row.qty)

    job = pb.Invoke(owner="root:k", fn="root", args='{"qty":1}')
    ledger = Ledger(app, job)
    with pytest.raises(ProtocolError, match="unauthorized source"):
        ledger.check_fetch(pb.Fetch(fn="root", source="a.v", key="k"))
    with pytest.raises(ProtocolError, match="unreachable"):
        ledger.check_fetch(pb.Fetch(fn="helper", source="a.v", key="k"))
    lookup = pb.Lookup(caller="root", fn="helper", args="[1]")
    token = ledger.found(ledger.check_lookup(lookup), ("h", "true")).handle
    for slot in (pb.Slot(cached="h"), pb.Slot(read="invented"), pb.Slot(local=0)):
        with pytest.raises(ProtocolError):
            ledger.verify(pb.RoundResult(nodes=[pb.Trace(fn="root", args=job.args, result="true", slots=[slot])]))
    result = pb.RoundResult(nodes=[pb.Trace(fn="root", args=job.args, result="true", slots=[pb.Slot(cached=token)])])
    assert ledger.verify(result)[0].children == {0: "h"}
    with pytest.raises(ProtocolError):
        Ledger(app, job).verify(result)
    with pytest.raises(ProtocolError):
        ledger.verify(pb.RoundResult(nodes=[pb.Trace(fn="root", args="{}", result="true")]))


def test_unknown_absent_and_present_null() -> None:
    app = App("test")
    v = app.view("a.v", "id", Row)

    @app.workflow(over=v, reads=[v])
    async def root(ctx: Ctx, row: Row) -> bool:
        assert ctx.rows(v).get("missing", "default") == "default"
        return ctx.rows(v)["present"].qty is None

    invoke = pb.Invoke(owner="root:1", fn="root", args='{"qty":1}')
    ledger = Ledger(app, invoke)
    fetched = []

    async def exchange(request):
        fetched.append(request.key)
        payload = None if request.key == "missing" else '{"qty":null}'
        return pb.Frame(values=ledger.supply(ledger.check_fetch(request), payload, False))

    proofs = ledger.verify(asyncio.run(evaluate(app, invoke, exchange)))
    assert fetched == ["missing", "present"]
    assert proofs[0].result == "true"
    assert proofs[0].reads[:2] == [(0, "a.v", "missing", None, False), (1, "a.v", "present", '{"qty":null}', False)]


def test_nested_helpers_cannot_declare_writes() -> None:
    app = App("test")
    view = app.view("a.v", "id", Row)

    @app.action(key=str)
    async def forbidden(target: str) -> str:
        return "sent"

    @app.compute()
    async def unsafe(ctx: Ctx) -> bool:
        ctx.commit(forbidden, "key")
        return True

    @app.workflow(over=view, calls=[unsafe])
    async def root(ctx: Ctx, row: Row) -> bool:
        return await ctx.compute(unsafe)

    async def exchange(request):
        return pb.Frame(found=pb.Found())

    with pytest.raises(ProtocolError, match="commit"):
        asyncio.run(evaluate(app, pb.Invoke(fn="root", args='{"qty":1}'), exchange))


def test_suspension_evidence():
    app = App("effects")
    driver = app.view("a.v", "id", Row)

    @app.action(key=lambda value: "same")
    async def set_value(target: str) -> str:
        return "ok"

    @set_value.undo
    async def clear(receipt: str) -> None:
        pass

    @app.workflow(over=driver, maintain=[set_value])
    async def root(ctx: Ctx, row: Row) -> str:
        return await ctx.maintain(set_value, "value")

    app.workflow(over=driver, maintain=[set_value])(second_root)

    invoke = pb.Invoke(fn="root", owner="root:x", args='{"qty":1}')
    ledger = Ledger(app, invoke, 42)
    d = pb.Declaration(kind="maintain", action="set_value", payload='"value"')
    slot = pb.Slot(declare=d)
    absent = ledger.answer(d, None).handle
    other = ledger.answer(pb.Declaration(action=d.action, payload='"other"'), None).handle
    ok = ledger.answer(d, ("op", '"done"', None, None)).handle

    def verify(**kwargs):
        return ledger.verify(pb.RoundResult(nodes=[pb.Trace(fn="root", args=invoke.args, **kwargs)]))[0]

    assert verify(slots=[slot], waits=[absent]).declarations[0].awaited
    assert verify(slots=[slot, pb.Slot(receipt=ok)], result='"done"').receipts == [(1, "op")]
    assert verify(deadline_ms=43).deadline == 43
    for token in ("forged", other, ok):
        with pytest.raises(ProtocolError):
            verify(slots=[slot], waits=[token])
    for invalid in (
        dict(slots=[slot, slot], result='"ok"'),
        dict(slots=[slot], waits=[absent], deadline_ms=43),
        dict(slots=[slot, pb.Slot(receipt=absent)], result='"ok"'),
        dict(waits=[absent]),
        dict(deadline_ms=42),
    ):
        with pytest.raises(ProtocolError):
            verify(**invalid)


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
    assert asyncio.run(evaluate(app, job, exchange, 41)).nodes[0].deadline_ms == 42
    assert asyncio.run(evaluate(app, job, exchange, 42)).nodes[0].result == "true"
    when = when.replace(tzinfo=None)
    with pytest.raises(ValueError, match="timezone"):
        asyncio.run(evaluate(app, job, exchange, 41))


def test_private_observations_and_seal_handles():
    app = App("private")
    driver = app.view("a.v", "id", Row)

    @app.observable(version="v1")
    async def price(tenant: str) -> int:
        return 1

    @app.compute(observes=[price])
    async def private(ctx: Ctx, tenant: str) -> int:
        return await ctx.observe(price, tenant)

    @app.workflow(over=driver, calls=[private])
    async def root(ctx: Ctx, row: Row) -> int:
        return await ctx.step(private, "a")

    job = pb.Invoke(fn="root", owner="root:i", args='{"qty":1}')
    ledger = Ledger(app, job)
    query = pb.Query(name="price", args='["a"]')
    with pytest.raises(ProtocolError):
        ledger.question("root", query)
    lookup = pb.Lookup(caller="root", fn="private", args=query.args)
    ledger.found(ledger.check_lookup(lookup), None)
    with pytest.raises(ProtocolError, match="seal"):
        ledger.check_lookup(pb.Lookup(caller="private", fn="private", args=query.args, step=True))
    q = ledger.question("private", query)
    other = ledger.question("private", pb.Query(name="price", args='["b"]'))
    assert q.fingerprint != other.fingerprint
    answer = ledger.observed("private", q, (True, "1"))
    with pytest.raises(ProtocolError):
        ledger.verify(
            pb.RoundResult(
                nodes=[pb.Trace(fn="root", args=job.args, result="1", slots=[pb.Slot(observation=answer.handle)])]
            )
        )
    seal = ledger.found(ledger.check_lookup(pb.Lookup(caller="root", fn="private", args=query.args, step=True)), None)
    child = ledger.found(ledger.check_lookup(pb.Lookup(caller="root", fn="private", args='["b"]')), ("other", "1"))
    with pytest.raises(ProtocolError, match="proposal"):
        ledger.verify(
            pb.RoundResult(
                nodes=[pb.Trace(fn="root", args=job.args, slots=[pb.Slot(cached=child.handle)], proposal=seal.handle)]
            )
        )
    with pytest.raises(ProtocolError, match="seal"):
        ledger.verify(
            pb.RoundResult(nodes=[pb.Trace(fn="root", args=job.args, slots=[pb.Slot(sealed=seal.handle)], result="1")])
        )


def test_policy_validation_and_timeout():
    from mz_workflows import Budget
    from mz_workflows.sdk.worker import call_provider

    with pytest.raises(ValueError):
        App("test").action(key=str, timeout_ms=0)
    with pytest.raises(ValueError):
        App("test").observable(timeout_ms=True)
    with pytest.raises(ValueError):
        Budget("calls", True, 100)
    app = App("timeout")

    @app.observable(timeout_ms=10)
    async def slow() -> int:
        await asyncio.sleep(1)
        return 0

    assert asyncio.run(call_provider(slow)).unknown
