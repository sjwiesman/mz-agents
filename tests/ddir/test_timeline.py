"""Source progress closes sparse DDIR time, including autonomous assignments."""

import asyncio
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.codec import Tagged, Update
from mz_workflows_runtime.engine import closed_batches, output_batches
from mz_workflows_runtime.inputs import Audience, CallEnd, Operation, Outcome, Question, ReceiptKey, Slot
from mz_workflows_runtime.server import Tail, pulse, server
from tests.ddir.programs import INPUTS, evaluation, program

from .desk import drive


class Item(BaseModel):
    units: Live


def test_reply_fences():
    async def run():
        mirror = AsyncMock()
        mirror.execute.return_value.fetchall.side_effect = [[("105",)], [("115",)], [("115",)]]
        events = asyncio.Queue()
        slot = Slot(1, asyncio.Queue())
        first, second, third = [asyncio.get_running_loop().create_future() for _ in range(3)]
        changed = Cut(105, [("rows", Update(("price", "West"), "5"))])
        for event in (
            slot,
            Cut(100, []),
            first,
            second,
            Cut(100, []),
            Cut(104, []),
            changed,
            Cut(120, []),
            third,
            Cut(120, []),
            Cut(121, []),
        ):
            events.put_nowait(event)
        batches = closed_batches(mirror, events, AsyncMock())
        assert await anext(batches) == (Cut(100, []), [slot])
        assert await anext(batches) == (Cut(104, []), [])
        assert await anext(batches) == (changed, [first])
        assert await anext(batches) == (Cut(120, []), [second])
        assert await anext(batches) == (Cut(121, []), [third])
        await batches.aclose()

    asyncio.run(run())


def test_deadlines_inside_a_frontier_jump():
    async def run():
        async with server(program(3), INPUTS) as db:
            assignments = await db.tail("assigned")
            start = 1_800_000_000_000
            changes = [("bindings", Update("orders", ("quote", "@quote")))]
            changes.extend(("slots", Update(i)) for i in range(3))
            changes.extend(("rows", Update(("orders", k), k)) for k in "abc")
            await db.advance(changes, start)
            jobs = assignments.drain(start)
            assert len(jobs) == 3
            reply = start + 10
            changes = []
            for ticket, job in enumerate(jobs, 1):
                assert isinstance(job.value, tuple)
                kind, _ = job.value
                assert isinstance(kind, Tagged)
                owner = kind.payload
                assert isinstance(owner, tuple)
                due = start + (500 if owner[1] == "a" else 900)
                changes.extend(pulse("done", job.key, (), reply))
                changes.extend(pulse("replies", ticket, owner, reply))
                changes.extend(pulse("returns", ticket, (Question.ROOT("quote"), CallEnd.TIMER(due)), reply))
            await db.advance(changes, reply)
            assert not [r for r in assignments.drain(reply) if r.diff > 0]

            # Closing a million milliseconds in one seal must preserve both
            # assignment pins. A withdrawal exactly at expiry cancels c.
            end = start + 1_000_000
            await db.advance([("rows", Update(("orders", "c"), "c", -1, start + 900))], end)
            assigned = [r for r in assignments.drain(end) if r.diff > 0]
            assert sorted(((r.time, r.value) for r in assigned), key=lambda row: row[0]) == [
                (start + 500, evaluation(("quote", "a"), "a")),
                (start + 900, evaluation(("quote", "b"), "b")),
            ]
            for row in assigned:
                assert isinstance(row.key, tuple) and row.key[1] == row.time
            assert await db.peek("rows", start + 500, ("orders", "c"))
            assert not await db.peek("rows", start + 900, ("orders", "c"))
            with pytest.raises(ValueError, match="reopen"):
                await db.advance([], end)

    asyncio.run(run())


def test_restock_at_receipt_time():
    """A refusal stands until the restock lets the identical request through."""
    app = App("restock")
    stock = app.view("stock", "sku", Item)
    pool = app.pool("stock", over=stock, limit="units")

    async def scenario(desk):
        desk.live(stock, "sku", units=0)
        desk.allocate("a", [pool.take("sku", 1)], target="target")
        assert await desk.cut() == [] and desk.refused == ["a"]
        desk.live(stock, "sku", units=1)
        assert await desk.cut() == ["a"]
        granted = desk.db.epoch
        key = ReceiptKey("a", "target", Operation.MAINTAIN(), Audience.PRIVATE(("claim", "a")))
        await desk.cut()
        for at, outcome in (
            (granted, Outcome.UNFIT("short: stock/sku is 1 short")),
            (granted + 1, Outcome.SUCCESS("target")),
        ):
            [receipt] = await desk.db.peek("receipts", at, key)
            assert isinstance(receipt.value, tuple) and receipt.value[1] == outcome
        assert await desk.balance("stock/sku") == 1

    drive(scenario)


def test_publication_order():
    first = Update(("quote", "a"), "4", 1, 150)
    last = Update(("quote", "a"), "4", -1, 180)
    diagnostic = Update(("quote", "a"), "4", 1, 150)
    tails = {"live": Tail(201, [last, first]), "standing": Tail(201, [diagnostic])}
    assert list(output_batches(tails, 200)) == [
        (150, {"live": [first], "standing": [diagnostic]}),
        (180, {"live": [last]}),
    ]
