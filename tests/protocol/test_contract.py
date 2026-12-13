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
    token = ledger.found(lookup, ("h", "true")).handle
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
        return pb.Frame(values=ledger.supply(request, payload, False))

    proofs = ledger.verify(asyncio.run(evaluate(app, invoke, exchange)))
    assert fetched == ["missing", "present"]
    assert proofs[0].result == "true"
    assert proofs[0].reads[:2] == [(0, "a.v", "missing", None, False), (1, "a.v", "present", '{"qty":null}', False)]


def test_nested_helpers_cannot_declare_writes() -> None:
    app = App("test")
    view = app.view("a.v", "id", Row)

    @app.compute()
    async def unsafe(ctx: Ctx) -> bool:
        ctx.commit("forbidden")  # ty: ignore[missing-attribute]
        return True

    @app.workflow(over=view, calls=[unsafe])
    async def root(ctx: Ctx, row: Row) -> bool:
        return await ctx.compute(unsafe)

    async def exchange(request):
        return pb.Frame(found=pb.Found())

    with pytest.raises(AttributeError, match="commit"):
        asyncio.run(evaluate(app, pb.Invoke(fn="root", args='{"qty":1}'), exchange))
