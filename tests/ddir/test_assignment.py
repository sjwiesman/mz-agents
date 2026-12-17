"""Compare DDIR matching to an oldest-waiting-first queue."""

import asyncio
from dataclasses import replace
from random import Random

import pytest

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, Active, Assignment, Completion, NodeInput, Question, program
from mz_workflows.ddir.providers import MAINTAIN, DeclarationInput, Intent, Request, Settlement
from mz_workflows.ddir.server import pulse, server
from mz_workflows.protocol.session import ProtocolError


@pytest.mark.parametrize("workers", [1, 4])
def test_parallel_assignment(workers):
    async def check():
        async with server(program(4), INPUTS, workers) as db:
            assignments = await db.tail("assigned")
            rng = Random(2)
            slots = set(range(4))
            owners = [("quote", str(i)) for i in range(16)]
            held = {}
            queue = {}
            values = {}
            seen = set()
            changes = [("bindings", Update("orders", ("quote", "@quote"))), *(("slots", Update(s)) for s in slots)]
            for epoch in range(1, 41):
                # Every completion deliberately leaves its work outstanding.
                # Include repeated and old completions for the same slot.
                for slot, (start, _) in list(held.items()):
                    if rng.random() < 0.7:
                        del held[slot]
                        changes.extend(pulse("done", (slot, start), (), epoch))
                        changes.extend(pulse("done", (slot, start), (), epoch))
                    changes.extend(pulse("done", (slot, 0), (), epoch))
                for owner in owners:
                    if epoch == 1 or rng.random() < 0.1:
                        k = ("orders", owner[1])
                        if owner in values:
                            changes.append(("rows", Update(k, values[owner], -1)))
                        values[owner] = str(epoch)
                        changes.append(("rows", Update(k, values[owner])))
                for owner in owners:
                    if not any(o == owner for _, o in held.values()):
                        queue.setdefault(owner, epoch)
                ready = sorted(queue, key=lambda o: (queue[o], o))
                expected = set()
                for slot, o in zip(sorted(slots - held.keys()), ready, strict=False):
                    del queue[o]
                    held[slot] = (epoch, o)
                    expected.add(Update((slot, epoch), (o, ("quote", values[o])), 1, epoch))
                    seen.add(o)
                await db.advance(changes)
                changes = []
                assert {u for u in assignments.drain(epoch) if u.diff > 0} == expected
            assert seen == set(owners)

    asyncio.run(check())


def test_exact_completion():
    active = Active()
    job = Assignment(1, 3, ("quote", "a"), "price", "4")
    active.start(job)
    for invalid in (
        replace(job, slot=2),
        replace(job, owner=("quote", "b")),
        replace(job, epoch=0, slot=2, owner=("q", "x")),
    ):
        with pytest.raises(ProtocolError):
            active.start(invalid)
    reply = Completion(job, [], {})
    for wrong in (replace(job, epoch=2), replace(job, owner=("quote", "b")), replace(job, slot=2)):
        with pytest.raises(ProtocolError):
            active.finish(Completion(wrong, [], {}), 4)
    with pytest.raises(ProtocolError):
        active.finish(reply, 3)
    with pytest.raises(ProtocolError):
        active.finish(Settlement(1, 3, "4"), 4)

    # Reassignment in the completion cut is legal. A repeated reply
    # cannot publish a second proof or free the slot of its successor.
    active.finish(reply, 4)
    with pytest.raises(ProtocolError):
        active.finish(reply, 4)
    active.start(Assignment(1, 4, ("", "r"), "", "r"))
    with pytest.raises(ProtocolError):
        active.finish(reply, 5)
    with pytest.raises(ProtocolError):
        active.finish(Settlement(1, 4, "other"), 5)
    active.finish(Settlement(1, 4, "r"), 5)
    assert not active.jobs and not active.owners


@pytest.mark.parametrize("workers", [1, 4])
def test_late_connections(workers):
    async def run():
        # One worker stays busy while the rest of the pool connects.
        # Every free slot must get work in the very next cut.
        async with server(program(40), INPUTS, workers) as db:
            assignments = await db.tail("assigned")
            rows = [("bindings", Update("orders", ("quote", "@quote"))), ("slots", Update(40))]
            rows.extend(("rows", Update(("orders", f"{i:02}"), str(i))) for i in range(41))
            await db.advance(rows)
            assert assignments.drain(1) == [Update((40, 1), (("quote", "00"), ("quote", "0")), 1, 1)]
            await db.advance([("slots", Update(i)) for i in range(1, 40)])
            assert {r for r in assignments.drain(2) if r.diff > 0} == {
                Update((i, 2), (("quote", f"{i:02}"), ("quote", str(i))), 1, 2) for i in range(1, 40)
            }
            await db.advance(pulse("done", (40, 1), (), 3))
            assert [r for r in assignments.drain(3) if r.diff > 0] == [
                Update((40, 3), (("quote", "40"), ("quote", "40")), 1, 3)
            ]

    asyncio.run(run())


@pytest.mark.parametrize("workers", [1, 4])
def test_service_wins_age_tie(workers):
    """A service precedes an equally old evaluation, even for a later owner."""

    async def check():
        async with server(program(1), INPUTS, workers) as db:
            owner = ("quote", "Z")
            root = Question("quote", "")
            request = Request(MAINTAIN, "hold", "Z", "42", 0, -1)
            intent = Intent(0, "stock", DeclarationInput(MAINTAIN, "hold", "Z", "42", -1), 1, "")
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "Z"), "42")),
                    ("capabilities", Update((0, "hold"), (0, -1))),
                    ("rows", Update(("orders", "A"), "7")),
                    ("slots", Update(1)),
                    *pulse("done", (1, 0), (), 1),
                    *pulse("replies", 1, owner, 1),
                    *pulse("returns", 1, (root, NodeInput("", 0, 0)), 1),
                    *pulse("intents", 1, (root, intent), 1),
                ]
            )
            assert await db.peek("offers", 1) == [Update("stock", (owner, request, "", "", "", 0))]
            service = ("", "stock")
            assert await db.peek("assigned", 1) == [Update((1, 1), (service, service))]
            await db.advance([*pulse("done", (1, 1), (), 2)])
            assert await db.peek("assigned", 2) == [Update((1, 2), (("quote", "A"), ("quote", "7")))]

    asyncio.run(check())
