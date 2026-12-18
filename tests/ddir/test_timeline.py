"""Source progress closes sparse DDIR time, including autonomous assignments."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from mz_workflows.runtime.bridge import Cut
from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.engine import closed_batches, output_batches
from mz_workflows.runtime.inputs import Slot
from mz_workflows.runtime.server import Tail, pulse, server
from research.ddir.direct import INPUTS, program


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
                owner, _ = job.value
                assert isinstance(owner, tuple)
                due = start + (500 if owner[1] == "a" else 900)
                changes.extend(pulse("done", job.key, (), reply))
                changes.extend(pulse("replies", ticket, owner, reply))
                changes.extend(pulse("returns", ticket, (("quote", ""), ("", due, 0)), reply))
            await db.advance(changes, reply)
            assert not [r for r in assignments.drain(reply) if r.diff > 0]

            # Closing a million milliseconds in one seal must preserve both
            # assignment pins. A withdrawal exactly at expiry cancels c.
            end = start + 1_000_000
            await db.advance([("rows", Update(("orders", "c"), "c", -1, start + 900))], end)
            assigned = [r for r in assignments.drain(end) if r.diff > 0]
            assert sorted((r.time, r.value) for r in assigned) == [
                (start + 500, (("quote", "a"), ("quote", "a"))),
                (start + 900, (("quote", "b"), ("quote", "b"))),
            ]
            for row in assigned:
                assert isinstance(row.key, tuple) and row.key[1] == row.time
            assert await db.peek("rows", start + 500, ("orders", "c"))
            assert not await db.peek("rows", start + 900, ("orders", "c"))
            with pytest.raises(ValueError, match="reopen"):
                await db.advance([], end)

    asyncio.run(run())


def test_restock_at_receipt_time():
    """A refusal arriving with a restock can retry the identical request."""

    async def run():
        async with server(program(1), INPUTS) as db:
            allocations = await db.tail("allocations")
            key = ("stock", "sku")
            await db.advance(
                [
                    ("rows", Update(key, "empty")),
                    ("limits", Update(key, ("", 0, 1))),
                    ("rows", Update(("orders", "a"), "cart")),
                    ("bindings", Update("orders", ("buy", "@buy"))),
                    ("slots", Update(1)),
                    ("local_names", Update("hold")),
                    ("capabilities", Update((0, "hold"), (1, -1))),
                    ("nonce", Update((), ("run", "shortage"))),
                ],
                100,
            )
            q = ("buy", "")
            request = (1, "hold", "item", "target", -1)
            await db.advance(
                [
                    *pulse("done", (1, 100), (), 200),
                    *pulse("replies", 1, ("buy", "a"), 200),
                    *pulse("returns", 1, (q, ("", 0, 0)), 200),
                    *pulse("intents", 1, (q, (1, "r", request, 1, "", 0)), 200),
                    *pulse("quotes", 1, (q, (0, "r", "target", ("", "sku"), 1, "")), 200),
                ],
                200,
            )
            await db.advance(
                [
                    ("rows", Update(key, "empty", -1, 201)),
                    ("rows", Update(key, "restocked", 1, 201)),
                    ("limits", Update(key, ("", 0, 1), -1, 201)),
                    ("limits", Update(key, ("", 1, 1), 1, 201)),
                ],
                300,
            )
            applied = sorted((r.time, r.value) for r in allocations.drain(300) if r.diff > 0)
            assert [t for t, _ in applied] == [200, 201]
            receipt_key = ("r", "target", 1, ("buy", "a"))
            assert not await db.peek("receipts", 200, receipt_key)
            assert not await db.peek("receipts", 201, receipt_key)
            [receipt] = await db.peek("receipts", 202, receipt_key)
            assert isinstance(receipt.value, tuple) and receipt.value[1:3] == (1, "target")
            assert [row.value for row in await db.peek("balances", 300)] == [(1, 1, 1, 0)]

    asyncio.run(run())


def test_publication_order():
    first = Update(("quote", "a"), "4", 1, 150)
    last = Update(("quote", "a"), "4", -1, 180)
    diagnostic = Update(("quote", "a"), "4", 1, 150)
    tails = {"live": Tail(201, [last, first]), "standing": Tail(201, [diagnostic])}
    assert list(output_batches(tails, 200)) == [
        (150, {"live": [first], "standing": [diagnostic]}),
        (180, {"live": [last]}),
    ]
