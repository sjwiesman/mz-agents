"""Compare DDIR matching to an oldest-waiting-first queue."""

import asyncio
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from random import Random
from typing import Any
from unittest.mock import AsyncMock

import pytest

from mz_workflows.sdk.app import App
from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.engine import Close, Engine, Fence, Send, Worker
from mz_workflows_runtime.inputs import (
    COMMIT,
    MAINTAIN,
    NOTHING,
    OBSERVE,
    SILENT,
    AssignmentId,
    Authorize,
    DeclarationInput,
    Intent,
    Lost,
    NodeInput,
    ProviderReply,
    Question,
    RuleInput,
    Settlement,
    Slot,
)
from mz_workflows_runtime.journal import Gone
from mz_workflows_runtime.providers import History
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.server import pulse, server
from tests.ddir.programs import INPUTS, PROGRAM
from tests.rules import call_policy
from tests.simulation.line import places


def test_parallel_assignment():
    async def check():
        async with server(PROGRAM, INPUTS) as db:
            assignments = await db.tail("assigned_now")
            rng = Random(2)
            slots = set(range(4))
            owners = [("quote", str(i)) for i in range(16)]
            held = {}
            queue = {}
            values = {}
            seen = set()
            changes = [("bindings", Update("orders", ("quote", "@quote"))), *(("slots", Update(s, s)) for s in slots)]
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
                await db.advance(changes)
                changes = []
                started: list[Any] = sorted((u.key, u.value) for u in assignments.drain(epoch) if u.diff > 0)
                # The lowest free slot takes the oldest job. Jobs of one age can go in any order.
                free = sorted(slots - held.keys())[: len(queue)]
                assert [id for id, _ in started] == [(slot, epoch) for slot in free]
                assert [queue[o] for _, (o, _) in started] == sorted(queue.values())[: len(free)]
                for (slot, _), (o, question) in started:
                    assert question == ("quote", values[o])
                    del queue[o]
                    held[slot] = (epoch, o)
                    seen.add(o)
            assert seen == set(owners)

    asyncio.run(check())


def test_the_log_names_the_jobs_of_a_dead_process(caplog):
    async def run():
        app = App("exact")

        @app.observable()
        async def ask(zone: str) -> str:
            return zone

        engine, deployed = Engine(AsyncMock(), "session", 3, 30, AsyncMock()), load(app.build_artifact())
        for number, process in ((1, 5), (2, 5), (3, 6)):
            engine.processes[number] = process
            engine.peers[number] = engine.slots[number] = Worker(number, number, process, deployed)
        command = ("op", ("quote", "a"), OBSERVE, "ask", "", '["West"]', "", "", "", -1)
        await engine.dispatch(4, {"service": [Update((1, 4), "r")]})
        await engine.dispatch(5, {"send": [Update((1, 4), command)]})
        await engine.step(Gone(5))
        assert set(engine.peers) == {3}
        # A process without a job is nothing to worry about.
        await engine.step(Gone(6))

    asyncio.run(run())
    assert caplog.messages == ["Worker process 5 is gone, with these jobs: ask for quote:a"]


def test_exact_completion():
    async def run():
        app = App("exact")

        @app.observable()
        async def ask(zone: str) -> str:
            return zone

        effects = []

        async def emit(effect):
            effects.append(effect)

        engine = Engine(AsyncMock(), "session", 1, 30, emit)
        deployed = load(app.build_artifact())
        engine.processes[7] = 7
        worker = engine.peers[7] = engine.slots[1] = Worker(1, 7, 7, deployed)
        assigned = {"evaluate": [Update((1, 3), (("quote", "a"), ("price", "4")))]}
        with pytest.raises(ProtocolError):
            await engine.dispatch(4, assigned.copy())
        command = Update((1, 4), ("op", ("quote", "a"), OBSERVE, "ask", "", '["West"]', "", "", "", -1))
        await engine.dispatch(4, {"service": [Update((1, 4), "r")]})
        assert worker.epoch == 4 and effects == [Fence(1)]
        [asked] = engine.replies.waiting
        assert isinstance(asked.event, Authorize) and asked.event.id == AssignmentId(1, 4)
        for wrong in (
            {"service": [Update((1, 5), "r")]},
            {"skip": [Update((1, 2))]},
            {"send": [replace(command, key=(1, 2))]},
            {"skip": [Update((2, 4))]},
        ):
            with pytest.raises(ProtocolError):
                await engine.dispatch(5, wrong)
        await engine.dispatch(5, {"send": [command]})
        assert isinstance(effects[-1], Send) and effects[-1].peer == 7
        # One authorization leads to one request.
        with pytest.raises(ProtocolError):
            await engine.dispatch(5, {"send": [command]})
        for epoch, disposition in ((6, "skip"), (7, "transfer")):
            worker.epoch = worker.exchange = None
            await engine.dispatch(epoch, {"service": [Update((1, epoch), "r")]})
            await engine.dispatch(epoch + 1, {disposition: [Update((1, epoch))]})
            assert engine.replies.waiting[-1].event == Settlement(
                AssignmentId(1, epoch), disposition={"skip": "skipped", "transfer": "transferred"}[disposition]
            )
        # The answer to a call that is overdue no longer counts. One that is already in line does.
        worker.epoch = None
        await engine.dispatch(9, {"service": [Update((1, 9), "r")]})
        await engine.dispatch(10, {"send": [replace(command, key=(1, 9))]})
        await engine.dispatch(11, {"overdue": [Update((1, 8))]})
        assert not worker.closed
        await engine.dispatch(11, {"overdue": [Update((1, 9))]})
        assert effects[-2:] == [Close(7, Cause.CAUSE_EXPIRED, "no answer in time"), Fence(engine.replies.asked)]
        silent = ProviderReply(NOTHING, "no answer in time", -1)
        assert [w.event for w in engine.replies.waiting[-2:]] == [
            Slot(1, deployed.fingerprint, 7, open=False),
            Settlement(AssignmentId(1, 9), silent, SILENT),
        ]
        await engine.dispatch(12, {"overdue": [Update((1, 9))]})
        # The dataflow can assign work to a worker that has just left. The job comes back.
        worker.epoch = None
        await engine.dispatch(13, {"service": [Update((1, 13), "r")]})
        assert engine.replies.waiting[-1].event == Settlement(AssignmentId(1, 13))
        worker.epoch = None
        await engine.dispatch(14, {"evaluate": [Update((1, 14), (("quote", "a"), ("price", "4")))]})
        assert engine.replies.waiting[-1].event == Lost(AssignmentId(1, 14), None, "the worker left before it started")

    asyncio.run(run())


def test_workers_that_come_and_go_in_one_cut():
    """A worker that leaves must not take the time of an assignment with it."""

    async def run():
        def slot(number, diff=1):
            return "slots", Update(number, number, diff)

        def job(key):
            return "rows", Update(("orders", key), "1")

        start = ("bindings", Update("orders", ("quote", "@quote")))
        cases = [
            # Slot 1 leaves while a job arrives, and slot 2 is free.
            ([start, slot(1), slot(2)], [slot(1, -1), job("a")], {(2, 5): "a"}),
            # Slot 1 leaves with one of the jobs. The other was waiting for the worker that joins now.
            ([start, slot(1), job("a"), job("b")], [slot(1, -1), slot(2)], {(1, 1): "ab", (2, 5): "ab"}),
            # Everybody leaves and one joins.
            ([start, slot(1), slot(2)], [slot(1, -1), slot(2, -1), slot(3), job("a")], {(3, 5): "a"}),
        ]
        for before, after, expected in cases:
            async with server(PROGRAM, INPUTS) as db:
                assignments = await db.tail("assigned_now")
                await db.advance(before, 1)
                await db.advance(after, 5)
                started: list[Any] = [(u.key, u.value) for u in assignments.drain(5) if u.diff > 0]
                assert dict(started).keys() == expected.keys()
                assert all(owner[1] in expected[id] for id, (owner, *_) in started)
                assert len({owner for _, (owner, *_) in started}) == len(expected)

    asyncio.run(run())


def test_late_connections():
    async def run():
        # One worker stays busy while the rest of the pool connects.
        # Every free slot must get work in the very next cut.
        async with server(PROGRAM, INPUTS) as db:
            assignments = await db.tail("assigned_now")
            rows = [("bindings", Update("orders", ("quote", "@quote"))), ("slots", Update(40, 40))]
            rows.extend(("rows", Update(("orders", f"{i:02}"), str(i))) for i in range(41))
            await db.advance(rows)
            [first] = assignments.drain(1)
            assert first.key == (40, 1)
            await db.advance([("slots", Update(i, i)) for i in range(1, 40)])
            rest = [r for r in assignments.drain(2) if r.diff > 0]
            assert {r.key for r in rest} == {(i, 2) for i in range(1, 40)}
            await db.advance(pulse("done", (40, 1), (), 3))
            [last] = [r for r in assignments.drain(3) if r.diff > 0]
            assert last.key == (40, 3)
            # Everybody got another job.
            questions: list[Any] = [r.value for r in (first, *rest, last)]
            assert sorted(int(args) for _, (_, args) in questions) == list(range(41))

    asyncio.run(run())


# With two bits of hash the jobs of one cut have to share four spots.
@pytest.mark.parametrize("crowded", [False, True])
def test_oldest_first(crowded):
    """Compare the index with a plain list while jobs come, go and change, over any stretch of time.

    The workers belong to a few processes. Each job goes to the one that runs the fewest. If some jobs have to run
    alone, processes are kept free for them.
    """

    async def check(rng: Random, threads: int, solitary: float = 0):
        text = PROGRAM
        if crowded:
            assert text.count("(job hash, 32767) and") == 1
            text = text.replace("(job hash, 32767) and", "(job hash, 3) and")
        slots: set[int] = set()
        homes: dict[int, int] = {}
        held: dict[int, tuple[int, str]] = {}
        waiting: dict[str, int] = {}
        present: set[str] = set()
        alone: set[str] = set()
        connected, epoch, log = 0, 1, []
        # Whether a job ran alone, and whether one had to wait for an empty process.
        reached = Counter[str]()
        async with server(text, INPUTS, threads) as db:
            assignments = await db.tail("assigned_now")
            changes = [("bindings", Update("orders", ("quote", "@quote")))]
            for step in range(60):
                for slot, (start, _) in list(held.items()):
                    if rng.random() < 0.4:
                        del held[slot]
                        changes.extend(pulse("done", (slot, start), (), epoch))
                for slot in sorted(slots):
                    # One that leaves during a job still counts for the others in its process.
                    if rng.random() < 0.1:
                        slots.remove(slot)
                        changes.append(("slots", Update(slot, homes[slot], -1)))
                for _ in range(rng.choice([0, 0, 0, 1, 6])):
                    connected += 1
                    slots.add(connected)
                    homes[connected] = rng.randint(1, 3) if rng.random() < 0.7 else 100 + connected
                    changes.append(("slots", Update(connected, homes[connected])))
                # Now and then most rows arrive at once, or leave at once.
                arrive, leave = {5: (0.9, 0), 6: (0, 0.7)}.get(step % 20, (0.02, 0.02))
                for key in map(str, range(80)):
                    if rng.random() < (leave if key in present else arrive):
                        changes.append(("rows", Update(("orders", key), "1", -1 if key in present else 1)))
                        present ^= {key}
                    # Nobody who runs beside others is ever told to have been alone.
                    change = (rng.random() < solitary) != (key in alone) and rng.random() < 0.3
                    if change and key not in {key for _, key in held.values()}:
                        changes.append(("alone", Update(("quote", key), (), -1 if key in alone else 1)))
                        alone ^= {key}
                ready = present - {key for _, key in held.values()}
                waiting = {key: waiting.get(key, epoch) for key in ready}
                await db.advance(changes, epoch)
                started: list[Any] = sorted((u.key, u.value) for u in assignments.drain(epoch) if u.diff > 0)
                log.append(started)
                lines = [
                    sorted((since, key in alone) for key, since in waiting.items() if (key in alone) == lone)
                    for lone in (True, False)
                ]
                pairs = places(slots, {slot: key in alone for slot, (_, key) in held.items()}, homes, *lines)
                assert [(id, (waiting[owner[1]], owner[1] in alone)) for id, (owner, _) in started] == [
                    ((slot, epoch), turn) for slot, turn in sorted(pairs)
                ]
                for (slot, _), ((_, key), _) in started:
                    del waiting[key]
                    held[slot] = (epoch, key)
                rooms = {}
                for slot, (_, key) in held.items():
                    rooms.setdefault(homes[slot], []).append(key)
                assert all(len(keys) == 1 for keys in rooms.values() if alone & {*keys})
                reached["alone"] += sum(key in alone for _, key in held.values())
                reached["waits"] += bool(alone & waiting.keys() and slots - held.keys())
                # Every level of the index has to tell some of the arrivals apart.
                epoch += rng.choice([1, 1, 2, 300, 70_000, 20_000_000, 5_000_000_000])
                changes = []
        assert connected > 20 and sum(map(len, log)) > 100
        assert not solitary or min(reached["alone"], reached["waits"]) > 5
        return log

    async def run():
        assert await check(Random(1), 1) == await check(Random(1), 3)
        await check(Random(2), 1)
        assert await check(Random(3), 1, 0.1) == await check(Random(3), 3, 0.1)
        await check(Random(4), 1, 0.6)

    asyncio.run(run())


def test_service_wins_age_tie():
    """A service precedes an equally old evaluation, even for a later owner."""

    async def check():
        async with server(PROGRAM, INPUTS) as db:
            owner = ("quote", "Z")
            root = Question("quote", "")
            intent = Intent(0, "stock", DeclarationInput(MAINTAIN, "hold", "Z", "42", -1), 1, "")
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "Z"), "42")),
                    ("capabilities", Update((0, "hold"), (0, -1))),
                    ("rows", Update(("orders", "A"), "7")),
                    ("slots", Update(1, 1)),
                    *pulse("done", (1, 0), (), 1),
                    *pulse("replies", 1, owner, 1),
                    *pulse("returns", 1, (root, NodeInput("", 0, 0)), 1),
                    *pulse("intents", 1, (root, intent), 1),
                ]
            )
            service = ("", "stock")
            assert await db.peek("assigned_now", 1) == [Update((1, 1), (service, service))]
            await db.advance([*pulse("done", (1, 1), (), 2)])
            assert await db.peek("assigned_now", 2) == [Update((1, 2), (("quote", "A"), ("quote", "7")))]

    asyncio.run(check())


def settle(resource: str, start: int, outcome: ProviderReply, epoch: int):
    return [*pulse("done", (1, start), (), epoch), *pulse("settlements", (1, start), outcome, epoch)]


def test_transfer_after_replacement():
    """A replacement retains the hold clock. A transfer retains the replacement ID."""

    async def run():
        async with server(PROGRAM, INPUTS) as db:
            owner = ("quote", "Z")
            root = Question("quote", "")

            def decide(target, t):
                intent = Intent(0, "stock", DeclarationInput(MAINTAIN, "hold", "Z", target, 10), 0, "")
                return [
                    *pulse("done", (1, t - 1), (), t),
                    *pulse("replies", 1, owner, t),
                    *pulse("returns", 1, (root, NodeInput("42", 0, 0)), t),
                    *pulse("intents", 1, (root, intent), t),
                ]

            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "Z"), "42")),
                    ("capabilities", Update((0, "hold"), (1, -1))),
                    ("slots", Update(1, 1)),
                    *decide("42", 1),
                ]
            )
            for start, op in [(1, "first"), (5, "second")]:
                if start == 5:
                    await db.advance(
                        [("rows", Update(("orders", "Z"), "42", -1)), ("rows", Update(("orders", "Z"), "99"))], 4
                    )
                    await db.advance(decide("99", 5), 5)
                key = (1, start)
                await db.advance(pulse("authorize", key, op, start + 1), start + 1)
                [cmd] = await db.peek("delivery", start + 1, key)
                assert isinstance(cmd.value, tuple) and cmd.value[:2] == (op, "stock")
                await db.advance(settle("stock", start, ProviderReply(1, "null", -1), start + 2), start + 2)
                [row] = await db.peek("history", start + 2)
                assert isinstance(row.value, tuple) and row.value[0] == op
            await db.advance([], 13)
            service = ("", "stock")
            assert await db.peek("assigned_now", 13) == [Update((1, 13), (service, service))]
            await db.advance(pulse("authorize", (1, 13), "copy", 14), 14)
            assert not await db.peek("delivery", 14)
            await db.advance(pulse("done", (1, 13), (), 15), 15)
            assert await db.peek("history", 15) == [
                Update("stock", History("copy", owner, "promote", "hold", "Z", "99", "99", "null", "result", 13))
            ]
            key = ("stock", "99", COMMIT, ("", ""))
            expected = [Update(key, ("second", 1, "null", ("", "")))]
            assert await db.peek("receipts", 15, key) == expected
            await db.advance(settle("stock", 5, ProviderReply(0, "late", 0), 17), 17)
            assert not await db.peek("history", 17)
            assert await db.peek("receipts", 17, key) == expected

    asyncio.run(run())


@pytest.mark.parametrize("usage, charged", [(-1, 5), (0, 0), (2, 2)])
def test_reserved_usage(usage, charged):
    """Only an estimate gives back what the provider did not use. Settlement starts its window."""

    async def run():
        app = App("usage")
        limits = {name: app.pool(name, limit=10, window=timedelta(milliseconds=20)) for name in ("fixed", "metered")}

        policy = call_policy([limits["fixed"].take("A", 5), limits["metered"].take("A", 5, estimate=True)])
        spent = (
            "\noutput spent = (opening | filter(((_, side), _) -> (side, 0) eq) | map(((a, _), n) -> (a, n)))"
            "\n    + (call_holds | map((_, v) -> v)) | scale | count;"
        )
        async with server(PROGRAM + spent, INPUTS) as db:
            q = Question("quote", "")
            request = DeclarationInput(MAINTAIN, "hold", "Z", "42", -1)
            rows = [
                ("constants", Update("", 1)),
                ("bindings", Update("orders", ("quote", "@quote"))),
                ("rows", Update(("orders", "Z"), "42")),
                ("slots", Update(1, 1)),
                ("capabilities", Update((0, "hold"), (0, -1))),
                *pulse("done", (1, 0), (), 1),
                *pulse("replies", 1, ("quote", "Z"), 1),
                *pulse("returns", 1, (q, NodeInput("42", 0, 0)), 1),
                *pulse("intents", 1, (q, Intent(0, "stock", request, 0, "")), 1),
            ]
            assert policy
            rows.extend(pulse("rules", 1, (q, RuleInput.of("stock", MAINTAIN, "42", policy)), 1))
            await db.advance(rows)
            await db.advance(pulse("authorize", (1, 1), "send", 2))
            [cmd] = await db.peek("delivery", 2)
            assert isinstance(cmd.value, tuple) and cmd.value[-1] == 5
            await db.advance(settle("stock", 1, ProviderReply(1, "null", usage), 7), 27)
            for name, amount in [("fixed", 5), ("metered", charged)]:
                key = f"{name}/A"
                assert await db.peek("spent", 6, key) == [Update(key, 5)]
                assert sum(r.value for r in await db.peek("spent", 26, key) if isinstance(r.value, int)) == amount
                assert not await db.peek("spent", 27, key)

    asyncio.run(run())


def test_exact_saga_acquisition():
    """An inverse must match the command that earned this particular receipt."""

    async def run():
        async with server(PROGRAM, INPUTS) as db:
            owner = ("trip", "A")
            root = Question("trip", "")
            forward = DeclarationInput(COMMIT, "book", "seat", "42", -1)
            await db.advance(
                [
                    ("bindings", Update("trips", ("trip", "@trip"))),
                    ("sagas", Update("trip")),
                    ("rows", Update(("trips", "A"), "1")),
                    ("capabilities", Update((0, "book"), (0, -1))),
                    ("capabilities", Update((0, "cancel"), (0, -1))),
                    ("inverses", Update("cancel", ("book", "null"))),
                    ("slots", Update(1, 1)),
                    *pulse("done", (1, 0), (), 1),
                    *pulse("replies", 1, owner, 1),
                    *pulse("returns", 1, (root, NodeInput("", 0, 0)), 1),
                    *pulse("intents", 1, (root, Intent(0, "seat", forward, 1, "")), 1),
                ]
            )
            await db.advance(pulse("authorize", (1, 1), "booked", 2))
            assert await db.peek("delivery", 2)
            await db.advance(settle("seat", 1, ProviderReply(1, "null", -1), 3))
            inverse = DeclarationInput(COMMIT, "cancel", "booked", "{}", -1)
            for t, acquired in enumerate(
                [("wrong", "42", "null"), ("booked", "43", "null"), ("booked", "42", "0"), ("booked", "42", "null")], 4
            ):
                changes = [
                    *pulse("replies", 1, owner, t),
                    *pulse("returns", 1, (root, NodeInput("", 0, 0)), t),
                    *pulse("intents", 1, (root, Intent(0, "refund", inverse, 1, "")), t),
                    *pulse("compensations", 1, (root, "refund", "{}", acquired), t),
                ]
                if t == 4:
                    changes.extend(pulse("done", (1, 3), (), t))
                await db.advance(changes)
                service = ("", "refund")
                assert await db.peek("assigned_now", t) == ([Update((1, t), (service, service))] if t == 7 else [])

    asyncio.run(run())
