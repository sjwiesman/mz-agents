"""How the worker drives the core: whose objects it accepts, and how it unwinds user code."""

import asyncio
import logging
from contextlib import suppress
from datetime import UTC, datetime
from typing import assert_type

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Page, ReadCtx, Rows
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, ProtocolError


class Row(BaseModel):
    id: str


def shop():
    """Two calls of this give apps with the same names and different objects."""
    app = App("shop")
    rows = app.view("app.rows", "id", Row)

    @app.action(key="self")
    async def pay(target: str) -> str:
        return target

    @app.observable()
    async def ask(key: str) -> str:
        return key

    @app.compute()
    async def helper(ctx: Ctx, key: str) -> str:
        return key

    return app, rows, pay, ask, helper


def job(name: str) -> pb.Invoke:
    return pb.Invoke(owner=f"{name}:a", fn=name, args='{"id":"a"}')


@pytest.mark.parametrize(
    ("use", "message"),
    [
        ("read", "undeclared view"),
        ("commit", "unauthorized commit"),
        ("ask", "observation"),
        ("call", "undeclared call"),
    ],
)
def test_an_object_of_another_app_has_no_authority(use, message):
    app, rows, pay, ask, helper = shop()
    _, other_rows, other_pay, other_ask, other_helper = shop()

    @app.workflow(over=rows, uses=[rows, ask, helper], commit=[pay])
    async def root(ctx: Ctx, row: Row) -> bool:
        match use:
            case "read":
                ctx.rows(other_rows).get("a")
            case "commit":
                ctx.commit(other_pay, "a")
            case "ask":
                await ctx.call(other_ask, "a")
            case _:
                await ctx.call(other_helper, "a")
        return True

    async def exchange(batch):
        raise AssertionError(batch)

    with pytest.raises(ProtocolError, match=message):
        asyncio.run(evaluate(app, job("root"), exchange))


def test_a_handle_does_not_outlive_its_invocation():
    app, rows, pay, _, _ = shop()
    kept = []

    @app.workflow(over=rows, commit=[pay])
    async def root(ctx: Ctx, row: Row) -> bool:
        kept.append(ctx.commit(pay, "a"))
        await ctx.all(kept[0])
        return True

    async def exchange(batch):
        if batch.facts[-1].HasField("fetch"):
            return pb.Frame(values=pb.Values(answers=[pb.Answer(result='"a"')]))

    asyncio.run(evaluate(app, job("root"), exchange))
    with pytest.raises(ProtocolError, match="different execution"):
        asyncio.run(evaluate(app, job("root"), exchange))


def test_full_batches_leave_before_the_function_returns():
    app, rows, pay, _, _ = shop()
    sent = []

    @app.workflow(over=rows, commit=[pay])
    async def root(ctx: Ctx, row: Row) -> int:
        for i in range(MAX_BATCH + 1):
            ctx.commit(pay, str(i))
        return len(sent)

    async def exchange(batch):
        sent.append(batch)

    finish = asyncio.run(evaluate(app.bindings, job("root"), exchange))
    assert [(batch.first, len(batch.facts)) for batch in sent] == [(1, MAX_BATCH), (MAX_BATCH + 1, 2)]
    assert sent[-1].facts[-1].end.result == "1" and finish.count == MAX_BATCH + 2


@pytest.mark.parametrize("cleanup", ["nothing", "commit", "swallow"])
@pytest.mark.parametrize("error", [ConnectionError("lost"), asyncio.CancelledError()])
def test_the_first_error_stands_and_nothing_is_sent_after_it(cleanup, error, caplog):
    app, rows, pay, _, _ = shop()
    sent, unwound = [], []

    @app.workflow(over=rows, uses=[rows], commit=[pay])
    async def root(ctx: Ctx, row: Row) -> bool:
        try:
            ctx.rows(rows).get("a")
        except BaseException:
            unwound.append(True)
            if cleanup == "commit":
                ctx.commit(pay, "a")
            if cleanup != "swallow":
                raise
        return True

    async def exchange(batch):
        sent.append(batch)
        raise error

    async def run():
        with pytest.raises(type(error)) as raised:
            await evaluate(app, job("root"), exchange)
        assert raised.value is error

    with caplog.at_level(logging.ERROR):
        asyncio.run(run())
    assert unwound == [True] and len(sent) == 1
    assert ("Cleanup in root failed" in caplog.text) == (cleanup != "nothing")


@pytest.mark.parametrize("after", ["return", "commit", "insist", "call"])
@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize(
    ("reply", "message"),
    [
        (None, "missing lookup response"),
        (pb.Frame(values=pb.Values()), "the reply does not answer the question"),
        (pb.Frame(found=pb.Found()), "the reply has no call reference"),
        (pb.Frame(found=pb.Found(result='"a"', sealed=True)), "only a frozen call has a sealed answer"),
    ],
)
def test_code_that_swallows_a_bad_reply_cannot_go_on(reply, message, nested, after):
    app, rows, pay, _, helper = shop()
    sent, caught = [], []

    async def body(ctx: Ctx) -> str:
        try:
            await ctx.call(helper, "a")
        except ProtocolError as exc:
            caught.append(str(exc))
            exc.args = ("changed",)
        match after:
            case "commit":
                ctx.commit(pay, "a")
            case "insist":
                with suppress(BaseException):
                    ctx.commit(pay, "a")
            case "call":
                await ctx.call(helper, "b")
        return "done"

    @app.compute(uses=[helper], commit=[pay])
    async def child(ctx: Ctx) -> str:
        return await body(ctx)

    @app.workflow(over=rows, uses=[helper, child], commit=[pay])
    async def root(ctx: Ctx, row: Row) -> str:
        if not nested:
            return await body(ctx)
        with suppress(ProtocolError):
            await ctx.call(child)
        return "done"

    async def exchange(batch):
        sent.append(batch)
        if nested and len(sent) == 1:
            return pb.Frame(found=pb.Found(reference=pb.Reference(occurrence="1")))
        return reply

    with pytest.raises(ProtocolError, match=message) as raised:
        asyncio.run(evaluate(app, job("root"), exchange))
    # The original reason stands, whatever the user's code did to the exception.
    assert caught == [str(raised.value)]
    # Only the questions left. Nothing follows the one with the bad reply.
    assert [fact.WhichOneof("site") for batch in sent for fact in batch.facts] == ["lookup"] * (1 + nested)


@pytest.mark.parametrize("after", ["return", "commit", "insist", "raise"])
@pytest.mark.parametrize(
    ("stop", "sites", "end"),
    [
        ("read", ["fetch", "end"], pb.End(suspended=True)),
        ("gap", ["lookup", "end", "end"], pb.End(suspended=True)),
        ("child", ["lookup", "fetch", "end", "end"], pb.End(suspended=True)),
        ("freeze", ["lookup", "end"], pb.End(step=True)),
        ("ask", ["fetch", "end"], pb.End(suspended=True)),
        ("sleep", ["end"], pb.End(deadline_ms=1000)),
    ],
)
def test_code_that_swallows_a_suspension_cannot_replace_it(stop, sites, end, after, caplog):
    app, rows, pay, ask, helper = shop()
    facts = []

    @app.compute(uses=[rows])
    async def child(ctx: Ctx, key: str) -> str:
        with suppress(BaseException):
            ctx.rows(rows).get(key)
        return key

    @app.workflow(over=rows, uses=[rows, ask, helper, child], commit=[pay])
    async def root(ctx: Ctx, row: Row) -> bool:
        with suppress(BaseException):
            match stop:
                case "read":
                    ctx.rows(rows).get("a")
                case "gap":
                    await ctx.call(helper, "a")
                case "child":
                    await ctx.call(child, "a")
                case "freeze":
                    await ctx.freeze(helper, "a")
                case "ask":
                    await ctx.call(ask, "a")
                case _:
                    await ctx.sleep_until(datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC))
        match after:
            case "commit":
                ctx.commit(pay, "a")
            case "insist":
                with suppress(BaseException):
                    ctx.commit(pay, "a")
            case "raise":
                raise ValueError("cleanup")
        return True

    async def exchange(batch):
        facts.extend(batch.facts)
        last = batch.facts[-1]
        if last.HasField("lookup"):
            result = '"a"' if stop == "freeze" else None
            return pb.Frame(found=pb.Found(reference=pb.Reference(position=0, occurrence="1"), result=result))
        if last.HasField("fetch"):
            if last.fetch.observations:
                return pb.Frame(values=pb.Values(observations=[pb.Answer()]))
            return pb.Frame(values=pb.Values(read_id=1, blocked=True))

    with caplog.at_level(logging.ERROR):
        finish = asyncio.run(evaluate(app, job("root"), exchange, batch_size=0 if stop == "gap" else 128))
    assert [fact.WhichOneof("site") for fact in facts] == sites
    assert facts[-1].end == end and finish.count == len(facts)
    assert not any(fact.end.HasField("result") for fact in facts if fact.HasField("end"))
    assert ("Cleanup in root failed" in caplog.text) == (after == "raise")


@pytest.mark.parametrize("known", [False, True])
@pytest.mark.parametrize("kind", ["workflow", "decision", "compute"])
def test_a_missing_row_stops_the_function_that_needs_it(kind, known):
    """Code that has already seen that there is none asks nothing again."""
    app, rows, _, _, _ = shop()
    facts, after = [], []

    def need(ctx: ReadCtx) -> str:
        found = ctx.rows(rows)
        assert not known or found.get("a") is None
        with suppress(Exception):
            after.append(found["a"])
        return "yes"

    @app.compute(uses=[rows])
    async def child(ctx: Ctx, key: str) -> str:
        return need(ctx)

    if kind == "decision":

        @app.decision(over=rows, uses=[rows])
        def root(ctx: ReadCtx, row: Row) -> str:
            return need(ctx)
    else:

        @app.workflow(over=rows, uses=[rows, child])
        async def root(ctx: Ctx, row: Row) -> str:
            return await ctx.call(child, "a") if kind == "compute" else need(ctx)

    async def exchange(batch):
        facts.extend(batch.facts)
        if batch.facts[-1].HasField("lookup"):
            return pb.Frame(found=pb.Found(reference=pb.Reference(position=0, occurrence="1")))
        if batch.facts[-1].HasField("fetch"):
            return pb.Frame(values=pb.Values(read_id=1))

    finish = asyncio.run(evaluate(app, job("root"), exchange))
    sites = ["fetch", *(["reread"] if known else []), "end"]
    if kind == "compute":
        sites = ["lookup", *sites, "end"]
        assert facts.pop().end == pb.End(suspended=True)
        sites.pop()
    assert [fact.WhichOneof("site") for fact in facts] == sites
    assert facts[-1].end == pb.End(missing=True) and not after
    assert finish.count == len(facts) + (kind == "compute")


def test_rows_look_up_one_key_and_a_null_result_exists():
    app, rows, _, _, _ = shop()
    seen = []

    @app.decision(over=rows)
    def choose(ctx: ReadCtx, row: Row) -> str | None:
        return None

    @app.workflow(over=rows, uses=[rows, choose])
    async def root(ctx: Ctx, row: Row) -> bool:
        # Only ctx.rows checks that the source belongs to this application.
        with pytest.raises(TypeError, match="Protocols cannot be instantiated"):
            Rows(ctx, rows)  # ty: ignore
        seen.extend([ctx.rows(rows)["a"], ctx.rows(choose)["a"], ctx.rows(choose).get("a")])
        with pytest.raises(TypeError, match="keys must be text"):
            ctx.rows(rows)[0]  # ty: ignore[invalid-argument-type]
        with pytest.raises(TypeError, match="is not None"):
            assert "a" in ctx.rows(rows)
        with pytest.raises(TypeError, match="by key"):
            list(ctx.rows(rows))
        return True

    async def exchange(batch):
        last = batch.facts[-1]
        if last.HasField("fetch"):
            view = last.fetch.source == "app.rows"
            return pb.Frame(values=pb.Values(read_id=1 if view else 2, payload='{"id":"a"}' if view else "null"))

    asyncio.run(evaluate(app, job("root"), exchange))
    assert seen == [Row(id="a"), None, None]


def test_a_decision_that_swallows_a_suspension_proposes_nothing():
    app, rows, _, _, _ = shop()
    facts = []

    @app.decision(over=rows, uses=[rows])
    def choose(ctx: ReadCtx, row: Row) -> str:
        with suppress(BaseException):
            ctx.rows(rows).get("a")
        return "yes"

    async def exchange(batch):
        facts.extend(batch.facts)
        if batch.facts[-1].HasField("fetch"):
            return pb.Frame(values=pb.Values(read_id=1, blocked=True))

    finish = asyncio.run(evaluate(app, job("choose"), exchange))
    assert facts[-1] == pb.Fact(end=pb.End(suspended=True)) and finish.count == len(facts) == 2


def test_code_that_waits_outside_the_sdk_is_unwound():
    app, rows, pay, _, _ = shop()
    unwound = []

    @app.workflow(over=rows, commit=[pay])
    async def root(ctx: Ctx, row: Row) -> bool:
        try:
            await asyncio.sleep(0)
        finally:
            unwound.append(True)
            ctx.commit(pay, "a")
        return True

    async def exchange(batch):
        raise AssertionError(batch)

    with pytest.raises(ProtocolError, match="only through the SDK"):
        asyncio.run(evaluate(app, job("root"), exchange))
    assert unwound == [True]


def test_the_reader_of_a_page_gets_the_value_of_one_record():
    class Item(BaseModel):
        id: str

    class Sheet(BaseModel):
        id: str
        items: list[Item]

    app = App("pages")
    sheets = app.view("app.sheets", "id", Sheet)

    @app.decision(over=sheets, page=Page(items="items", key="id", limit=4))
    def screen(ctx: ReadCtx, sheet: Sheet) -> list[bool]:
        return [True for _ in sheet.items]

    @app.workflow(over=app.view("app.items", "id", Item), uses=[screen, sheets])
    async def passed(ctx: Ctx, item: Item) -> bool:
        # The type checker looks at these lines too.
        assert_type(ctx.rows(sheets), Rows[Sheet])
        assert_type(ctx.rows(screen).get(item.id), bool | None)
        return assert_type(ctx.rows(screen)[item.id], bool)

    assert screen.element and screen.element.validate_json("true") is True
