"""Compare DDIR matching to an oldest-waiting-first queue."""

import asyncio
from datetime import timedelta
from random import Random

import pytest

from mz_workflows.sdk.app import App
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime import inputs
from mz_workflows_runtime.codec import NONE, Tagged, Update, optional, some
from mz_workflows_runtime.engine import dispatch
from mz_workflows_runtime.inputs import (
    COMMIT,
    MAINTAIN,
    AssignmentId,
    CallEnd,
    DeclarationInput,
    Invocation,
    ProviderReply,
    Question,
    RuleInput,
    Slot,
)
from mz_workflows_runtime.providers import History
from mz_workflows_runtime.server import pulse, server
from tests.ddir.programs import INPUTS, Expectation, WireIntent, program, service
from tests.rules import call_policy


def test_parallel_assignment():
    async def check():
        async with server(program(4), INPUTS) as db:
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
                    expected.add(Update((slot, epoch), (o, Invocation.RUN_WORKFLOW(values[o])), 1, epoch))
                    seen.add(o)
                await db.advance(changes)
                changes = []
                assert {u for u in assignments.drain(epoch) if u.diff > 0} == expected
            assert seen == set(owners)

    asyncio.run(check())


def test_exact_completion():
    slot = Slot(1)
    slots = {1: slot}
    assigned = {"evaluate": [Update((1, 3), (("quote", "a"), Invocation.RUN_HELPER(("price", "4"))))]}
    dispatch(slots, 3, assigned.copy())
    job = AssignmentId(1, 3)
    assert slot.epoch == 3 and slot.jobs.get_nowait() == inputs.Evaluation(job, ("quote", "a"), "price", "4")
    dispatch({1: Slot(1)}, 3, {"evaluate": [Update(job, (("quote", "a"), Invocation.RUN_WORKFLOW("4")))]})
    for value in (("quote", "4"), Tagged(2, "4"), Invocation.RUN_WORKFLOW(("price", "4")), Invocation.RUN_HELPER("4")):
        with pytest.raises(ValueError, match="shape"):
            dispatch({1: Slot(1)}, 3, {"evaluate": [Update(job, (("quote", "a"), value))]})
    with pytest.raises(ProtocolError):
        dispatch(slots, 3, assigned.copy())
    with pytest.raises(ProtocolError):
        dispatch(slots, 4, {"skip": [Update((1, 2))]})
    slot.epoch = None
    dispatch(slots, 4, {"service": [Update((1, 4), "r")]})
    assert slot.jobs.get_nowait() == inputs.Service(AssignmentId(1, 4))
    for disposition in ("skip", "transfer"):
        dispatch(slots, 5, {disposition: [Update((1, 4))]})
        assert slot.delivery.get_nowait() == disposition
    slot.closed = True
    with pytest.raises(ProtocolError):
        dispatch(slots, 5, {"transfer": [Update((1, 4))]})


def test_late_connections():
    async def run():
        # One worker stays busy while the rest of the pool connects.
        # Every free slot must get work in the very next cut.
        async with server(program(40), INPUTS) as db:
            assignments = await db.tail("assigned")
            rows = [("bindings", Update("orders", ("quote", "@quote"))), ("slots", Update(40))]
            rows.extend(("rows", Update(("orders", f"{i:02}"), str(i))) for i in range(41))
            await db.advance(rows)
            assert assignments.drain(1) == [Update((40, 1), (("quote", "00"), Invocation.RUN_WORKFLOW("0")), 1, 1)]
            await db.advance([("slots", Update(i)) for i in range(1, 40)])
            assert {r for r in assignments.drain(2) if r.diff > 0} == {
                Update((i, 2), (("quote", f"{i:02}"), Invocation.RUN_WORKFLOW(str(i))), 1, 2) for i in range(1, 40)
            }
            await db.advance(pulse("done", (40, 1), (), 3))
            assert [r for r in assignments.drain(3) if r.diff > 0] == [
                Update((40, 3), (("quote", "40"), Invocation.RUN_WORKFLOW("40")), 1, 3)
            ]

    asyncio.run(run())


def test_service_wins_age_tie():
    """A service precedes an equally old evaluation, even for a later owner."""

    async def check():
        async with server(program(1), INPUTS) as db:
            owner = ("quote", "Z")
            root = Question.ROOT("quote")
            request = DeclarationInput(MAINTAIN, "hold", "Z", "42", -1)
            intent = WireIntent(0, "stock", request, Expectation.WAITING())
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "Z"), "42")),
                    ("capabilities", Update((0, "hold"), (0, -1))),
                    ("rows", Update(("orders", "A"), "7")),
                    ("slots", Update(1)),
                    *pulse("done", (1, 0), (), 1),
                    *pulse("replies", 1, owner, 1),
                    *pulse("returns", 1, (root, CallEnd.STOPPED()), 1),
                    *pulse("intents", 1, (root, intent), 1),
                ]
            )
            assert await db.peek("assigned", 1) == [Update((1, 1), service("stock"))]
            await db.advance([*pulse("done", (1, 1), (), 2)])
            assert await db.peek("assigned", 2) == [Update((1, 2), (("quote", "A"), Invocation.RUN_WORKFLOW("7")))]

    asyncio.run(check())


def settle(resource: str, start: int, outcome: ProviderReply, epoch: int):
    return [*pulse("done", (1, start), (), epoch), *pulse("settlements", (1, start), outcome, epoch)]


def test_transfer_after_replacement():
    """A replacement retains the hold clock. A transfer retains the replacement ID."""

    async def run():
        async with server(program(1), INPUTS) as db:
            owner = ("quote", "Z")
            root = Question.ROOT("quote")

            def decide(target, t):
                intent = WireIntent(0, "stock", DeclarationInput(MAINTAIN, "hold", "Z", target, 10))
                return [
                    *pulse("done", (1, t - 1), (), t),
                    *pulse("replies", 1, owner, t),
                    *pulse("returns", 1, (root, CallEnd.RETURNED("42")), t),
                    *pulse("intents", 1, (root, intent), t),
                ]

            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "Z"), "42")),
                    ("capabilities", Update((0, "hold"), (1, -1))),
                    ("slots", Update(1)),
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
                await db.advance(settle("stock", start, ProviderReply(1, "null", NONE), start + 2), start + 2)
                [row] = await db.peek("history", start + 2)
                assert isinstance(row.value, tuple) and row.value[0] == op
            await db.advance([], 13)
            assert await db.peek("assigned", 13) == [Update((1, 13), service("stock"))]
            await db.advance(pulse("authorize", (1, 13), "copy", 14), 14)
            assert not await db.peek("delivery", 14)
            await db.advance(pulse("done", (1, 13), (), 15), 15)
            assert await db.peek("history", 15) == [
                Update("stock", History("copy", owner, "promote", "hold", "Z", "99", "99", "null", "result", 13))
            ]
            key = ("stock", "99", COMMIT, ("", ""))
            expected = [Update(key, ("second", 1, "null", ("", "")))]
            assert await db.peek("receipts", 15, key) == expected
            await db.advance(settle("stock", 5, ProviderReply(0, "late", some(0)), 17), 17)
            assert not await db.peek("history", 17)
            assert await db.peek("receipts", 17, key) == expected

    asyncio.run(run())


@pytest.mark.parametrize("usage, charged", [(None, 5), (0, 0), (2, 2), (5, 5)])
def test_reserved_usage(usage, charged):
    """Only an estimate gives back what the provider did not use. Settlement starts its window."""

    async def run():
        app = App("usage")
        limits = {name: app.pool(name, limit=10, window=timedelta(milliseconds=20)) for name in ("fixed", "metered")}

        policy = call_policy([limits["fixed"].take("A", 5), limits["metered"].take("A", 5, estimate=True)])
        spent = (
            '\noutput "spent" = (opening | filter(((_, side), _) -> (side, 0) eq) | map(((a, _), n) -> (a, n)))'
            "\n    + (call_holds | map((_, v) -> v)) | sum;"
        )
        async with server(program(1) + spent, INPUTS) as db:
            q = Question.ROOT("quote")
            request = DeclarationInput(MAINTAIN, "hold", "Z", "42", -1)
            rows = [
                ("constants", Update("", 1)),
                ("bindings", Update("orders", ("quote", "@quote"))),
                ("rows", Update(("orders", "Z"), "42")),
                ("slots", Update(1)),
                ("capabilities", Update((0, "hold"), (0, -1))),
                *pulse("done", (1, 0), (), 1),
                *pulse("replies", 1, ("quote", "Z"), 1),
                *pulse("returns", 1, (q, CallEnd.RETURNED("42")), 1),
                *pulse("intents", 1, (q, WireIntent(0, "stock", request)), 1),
            ]
            assert policy
            rows.extend(pulse("rules", 1, (q, RuleInput.of("stock", MAINTAIN, "42", policy)), 1))
            await db.advance(rows)
            await db.advance(pulse("authorize", (1, 1), "send", 2))
            [cmd] = await db.peek("delivery", 2)
            assert isinstance(cmd.value, tuple) and cmd.value[-1] == some(5)
            await db.advance(settle("stock", 1, ProviderReply(1, "null", optional(usage)), 7), 27)
            for name, amount in [("fixed", 5), ("metered", charged)]:
                key = f"{name}/A"
                assert await db.peek("spent", 6, key) == [Update(key, 5)]
                assert sum(r.value for r in await db.peek("spent", 26, key) if isinstance(r.value, int)) == amount
                assert not await db.peek("spent", 27, key)

    asyncio.run(run())


def test_exact_saga_acquisition():
    """An inverse must match the command that earned this particular receipt."""

    async def run():
        async with server(program(1), INPUTS) as db:
            owner = ("trip", "A")
            root = Question.ROOT("trip")
            forward = DeclarationInput(COMMIT, "book", "seat", "42", -1)
            await db.advance(
                [
                    ("bindings", Update("trips", ("trip", "@trip"))),
                    ("sagas", Update("trip")),
                    ("rows", Update(("trips", "A"), "1")),
                    ("capabilities", Update((0, "book"), (0, -1))),
                    ("capabilities", Update((0, "cancel"), (0, -1))),
                    ("inverses", Update("cancel", ("book", "null"))),
                    ("slots", Update(1)),
                    *pulse("done", (1, 0), (), 1),
                    *pulse("replies", 1, owner, 1),
                    *pulse("returns", 1, (root, CallEnd.STOPPED()), 1),
                    *pulse("intents", 1, (root, WireIntent(0, "seat", forward, Expectation.WAITING())), 1),
                ]
            )
            await db.advance(pulse("authorize", (1, 1), "booked", 2))
            assert await db.peek("delivery", 2)
            await db.advance(settle("seat", 1, ProviderReply(1, "null", NONE), 3))
            inverse = DeclarationInput(COMMIT, "cancel", "booked", "{}", -1)
            for t, acquired in enumerate(
                [("wrong", "42", "null"), ("booked", "43", "null"), ("booked", "42", "0"), ("booked", "42", "null")], 4
            ):
                changes = [
                    *pulse("replies", 1, owner, t),
                    *pulse("returns", 1, (root, CallEnd.STOPPED()), t),
                    *pulse("intents", 1, (root, WireIntent(0, "refund", inverse, Expectation.WAITING())), t),
                    *pulse("compensations", 1, (root, "refund", "{}", acquired), t),
                ]
                if t == 4:
                    changes.extend(pulse("done", (1, 3), (), t))
                await db.advance(changes)
                assert await db.peek("assigned", t) == ([Update((1, t), service("refund"))] if t == 7 else [])

    asyncio.run(run())
