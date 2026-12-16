"""Compare DDIR matching to an oldest-waiting-first queue."""

import asyncio
from random import Random

import pytest

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, PROGRAM, NodeInput, Question
from mz_workflows.ddir.providers import MAINTAIN, Intent, Request
from mz_workflows.ddir.server import pulse, server


@pytest.mark.parametrize("workers", [1, 4])
def test_parallel_assignment(workers):
    async def check():
        async with server(PROGRAM, INPUTS, workers) as db:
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
                changes.extend(pulse("tick", (), epoch, epoch))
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


@pytest.mark.parametrize("workers", [1, 4])
def test_service_wins_age_tie(workers):
    """A service precedes an equally old evaluation, even for a later owner."""

    async def check():
        async with server(PROGRAM, INPUTS, workers) as db:
            owner = ("quote", "Z")
            root = Question("quote", "")
            request = Request(MAINTAIN, "hold", "Z", "42", 0, -1)
            intent = Intent(0, "stock", request, 1, "")
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "Z"), "42")),
                    ("rows", Update(("orders", "A"), "7")),
                    ("slots", Update(1)),
                    *pulse("tick", (), 1, 1),
                    *pulse("accesses", (1, owner, 1), (0, 1, "proof"), 1),
                    *pulse("returns", 1, (root, NodeInput("", 0, 0)), 1),
                    *pulse("intents", 1, (root, intent), 1),
                ]
            )
            assert await db.peek("offers", 1) == [Update("stock", (owner, request, "", "", "", 0))]
            service = ("", "stock")
            assert await db.peek("assigned", 1) == [Update((1, 1), (service, service))]
            await db.advance([*pulse("tick", (), 2, 2), *pulse("done", (1, 1), (), 2)])
            assert await db.peek("assigned", 2) == [Update((1, 2), (("quote", "A"), ("quote", "7")))]

    asyncio.run(check())
