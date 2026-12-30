"""Source progress closes sparse DDIR time, including autonomous assignments."""

import asyncio

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.engine import Replies, output_batches
from mz_workflows_runtime.inputs import NodeInput, Slot
from mz_workflows_runtime.journal import Idle
from mz_workflows_runtime.server import Tail, pulse, server
from tests.ddir.programs import INPUTS, PROGRAM

from .desk import drive


class Item(BaseModel):
    units: Live


def busy() -> bool:
    return True


def idle() -> bool:
    return False


def test_reply_fences():
    """A reply counts in the first cut that covers its fence, in the order of arrival."""
    replies = Replies()
    slot, first, second, third = Slot(1, "v1", 1), Idle(1), Idle(2), Idle(3)
    changed = Cut(105, [("rows", Update(("price", "West"), "5"))])
    assert replies.add(slot) is None
    replies.cut(Cut(100, []))
    assert replies.ready(idle) == (Cut(100, []), [slot])
    assert [replies.add(first), replies.add(second)] == [1, 2]
    for cut in (Cut(100, []), Cut(104, []), changed, Cut(120, [])):
        replies.cut(cut)
    # Every one of these cuts could cover a fence that has no answer yet.
    assert replies.ready(idle) is None
    replies.fence(1, 105)
    assert replies.ready(idle) is None
    replies.fence(2, 115)
    # The third reply arrives while cuts still wait. They do not wait for its fence.
    assert replies.add(third) == 3
    # Nothing happened in the cut before this one.
    assert replies.ready(idle) == (changed, [first])
    assert replies.ready(idle) == (Cut(120, []), [second])
    assert replies.ready(idle) is None
    replies.fence(3, 115)
    for cut in (Cut(120, []), Cut(121, [])):
        replies.cut(cut)
    assert replies.ready(idle) == (Cut(121, []), [third])
    replies.cut(Cut(121, []))
    assert replies.ready(idle) is None
    replies.cut(Cut(121, changed.rows))
    with pytest.raises(ProtocolError, match="closed timestamp"):
        replies.ready(idle)
    for through in (3, 5):
        with pytest.raises(ProtocolError, match="fence"):
            replies.fence(through, 130)


def test_an_empty_cut_waits_for_a_busy_worker():
    """Without this the reply would wait until Materialize reports progress again, up to a second later."""
    replies = Replies()
    reply = Idle(1)
    replies.cut(Cut(100, []))
    assert replies.ready(busy) is None
    replies.add(reply)
    replies.fence(1, 100)
    assert replies.ready(busy) == (Cut(100, []), [reply])
    # A newer cut closes the one that waits. A timer in the dataflow could be due.
    replies.cut(Cut(101, []))
    assert replies.ready(busy) is None
    replies.cut(Cut(102, []))
    assert replies.ready(busy) == (Cut(101, []), [])
    assert replies.ready(busy) is None
    # Nothing holds back a cut that brings rows, or one without a worker to wait for.
    changed = Cut(103, [("rows", Update(("price", "West"), "5"))])
    replies.cut(changed)
    assert replies.ready(busy) == (changed, [])
    replies.cut(Cut(104, []))
    assert replies.ready(idle) == (Cut(104, []), [])


def test_an_engine_that_is_behind_skips_empty_cuts():
    replies = Replies()
    changed = Cut(103, [("rows", Update(("price", "West"), "5"))])
    early, late = Idle(1), Idle(2)
    replies.add(early)
    replies.fence(1, 101)
    for cut in (Cut(100, []), Cut(101, []), Cut(102, []), changed, Cut(104, []), Cut(105, []), Cut(106, [])):
        replies.cut(cut)
    replies.add(late)
    assert replies.ready(busy) == (changed, [early])
    # A timer could be due, so only the last one stays open.
    assert replies.ready(busy) == (Cut(105, []), [])
    assert replies.ready(busy) is None
    replies.fence(2, 106)
    assert replies.ready(busy) == (Cut(106, []), [late])
    # A cut that may still cover a fence without an answer is not a reason to skip.
    replies.cut(Cut(107, []))
    replies.add(Idle(3))
    for cut in (Cut(108, changed.rows), Cut(109, [])):
        replies.cut(cut)
    assert replies.ready(busy) == (Cut(107, []), [])
    assert replies.ready(busy) is None


def test_an_empty_cut_waits_for_the_results_of_another():
    replies = Replies()
    changed = Cut(103, [("rows", Update(("price", "West"), "5"))])
    for cut in (Cut(100, []), Cut(101, [])):
        replies.cut(cut)
    # Without results on their way, the first one could wake a timer.
    assert replies.ready(busy, flying=True) is None
    replies.add(reply := Idle(1))
    replies.fence(1, 101)
    assert replies.ready(busy, flying=True) == (Cut(101, []), [reply])
    replies.cut(Cut(102, []))
    assert replies.ready(busy, flying=True) is None
    replies.cut(changed)
    assert replies.ready(busy, flying=True) == (changed, [])


def test_one_fence_answers_several_replies():
    replies = Replies()
    assert [replies.add(Idle(n)) for n in (1, 2, 3)] == [1, 2, 3]
    replies.fence(3, 50)
    replies.cut(Cut(49, []))
    replies.cut(Cut(50, []))
    assert replies.ready(idle) == (Cut(49, []), [])
    assert replies.ready(idle) == (Cut(50, []), [Idle(1), Idle(2), Idle(3)])


def test_deadlines_inside_a_frontier_jump():
    async def run():
        async with server(PROGRAM, INPUTS) as db:
            assignments = await db.tail("assigned_now")
            start = 1_800_000_000_000
            changes = [("bindings", Update("orders", ("quote", "@quote")))]
            changes.extend(("slots", Update(i, i)) for i in range(3))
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
                changes.extend(pulse("returns", ticket, (("quote", ""), NodeInput("", due, 0)), reply))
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
        key = ("a", "target", 1, ("claim", "a"))
        await desk.cut()
        for at, outcome in ((granted, (0, "a rule failed: stock/sku is 1 short")), (granted + 1, (1, "target"))):
            [receipt] = await desk.db.peek("receipts", at, key)
            assert isinstance(receipt.value, tuple) and receipt.value[1:3] == outcome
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
        (200, {}),  # A closed cut can publish progress without application changes.
    ]
