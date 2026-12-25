"""The one-shot wait join uses the same retained receipt keys as the relay."""

import asyncio
from dataclasses import replace

import pytest

from mz_workflows_runtime import waits
from mz_workflows_runtime.codec import NONE, Tagged, Update, some
from mz_workflows_runtime.engine import INPUTS, program
from mz_workflows_runtime.inputs import AssignmentId, Audience, Operation, Outcome, ReceiptKey
from mz_workflows_runtime.providers import Answer
from mz_workflows_runtime.server import ServerError, server
from mz_workflows_runtime.waits import WaitResult

# Inject index entries directly, avoiding unrelated workflow and settlement state.
PRODUCER = (
    program(1).replace('output "receipts" =', "let actual_receipts =")
    + """
let fixtures = input "fixtures" : (ReceiptKey, Answer);
output "receipts" = actual_receipts + fixtures;
"""
)
OWNER = ("work", "a")
SHARED, MINE = Audience.SHARED(), Audience.PRIVATE(OWNER)
TARGET = '"charge"'


def answer(r: str, version: int = 0):
    return Answer(r, Outcome.SUCCESS(f'"ok{version}"'), NONE)


def commit(r: str, audience=MINE):
    return ReceiptKey(r, TARGET, Operation.COMMIT(), audience)


def entry(r: str, version: int = 0, diff: int = 1):
    return "fixtures", Update(commit(r, SHARED), answer(r, version), diff)


async def query(db, pin, questions, slot=0):
    return (await waits.query(db.request, AssignmentId(slot, pin), questions)).members


async def temporary(db, pin, keys):
    return await query(db, pin, [commit(r) for r in keys])


def test_ephemeral_group():
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            granted = Answer("buy", Outcome.SUCCESS("null"), some(OWNER))
            denied = Answer("hold", Outcome.REFUSAL(""), NONE)
            observed = Answer("obs", Outcome.SUCCESS('""'), NONE)
            buy = commit("buy")
            hold = ReceiptKey("hold", TARGET, Operation.MAINTAIN(), MINE)
            obs = ReceiptKey("obs", TARGET, Operation.OBSERVE(), MINE)
            foreign = hold._replace(audience=Audience.PRIVATE(("work", "b")))
            await db.advance(
                [
                    ("fixtures", Update(commit("buy", SHARED), granted)),
                    ("fixtures", Update(hold, denied)),
                ],
                10,
            )
            await db.request("trim mw::receipts 10")
            await db.advance([("fixtures", Update(obs, observed))], 12)
            questions = [obs, buy, hold, obs]
            ready = {0: observed, 1: granted, 2: denied, 3: observed}
            current, old = await asyncio.gather(query(db, 12, questions, 0), query(db, 10, questions, 1))
            assert current == ready
            assert old == {0: None, 3: None}
            assert await query(db, 12, [buy, foreign, obs]) == {1: None}
            assert db.epoch == 12
            await db.request("trim mw::receipts 12")
            with pytest.raises(ServerError, match="frontier"):
                await query(db, 10, questions)
            assert await query(db, 12, questions) == ready

    asyncio.run(run())


@pytest.mark.parametrize("duplicate", [True, False])
def test_ambiguous_even_in_partial_group(duplicate):
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            audience = SHARED if duplicate else MINE
            await db.advance([entry("a"), ("fixtures", Update(commit("a", audience), answer("a"))), entry("b")], 10)
            with pytest.raises(ServerError, match="ambiguous"):
                await temporary(db, 10, ["a", "missing"])
            assert await temporary(db, 10, ["b"]) == {0: answer("b")}

    asyncio.run(run())


@pytest.mark.parametrize("command", [b"load ", b"open", b"peek ", b"drop "])
def test_cancel_releases_name(command, monkeypatch):
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            await db.advance([entry("a")], 10)
            write = db.writer.write

            def cancel_after_write(data):
                write(data)
                if data.split(b" ", 1)[1].startswith(command):
                    task = asyncio.current_task()
                    assert task
                    task.cancel()

            with monkeypatch.context() as scope:
                scope.setattr(db.writer, "write", cancel_after_write)
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.create_task(temporary(db, 10, ["a", "missing"]))
            assert await temporary(db, 10, ["a"]) == {0: answer("a")}

    asyncio.run(run())


def test_source_progress_during_load(monkeypatch):
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            await db.advance([entry("a")], 10)
            await db.request("trim mw::receipts 10")
            original = db.request

            async def advance_after_install(command):
                result = await original(command)
                if command.startswith("load "):
                    await db.advance([entry("a", diff=-1), entry("a", 1)], 12)
                return result

            with monkeypatch.context() as scope:
                scope.setattr(db, "request", advance_after_install)
                assert await temporary(db, 10, ["a"]) == {0: answer("a")}
            assert await temporary(db, 12, ["a"]) == {0: answer("a", 1)}

    asyncio.run(run())


def test_slot_reuse_and_split_feed(monkeypatch):
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            await db.advance([entry("a")], 10)
            await db.advance([entry("b")], 12)
            original = db.request
            commands = []

            async def record(command):
                commands.append(command)
                return await original(command)

            monkeypatch.setattr(db, "request", record)
            monkeypatch.setattr(waits, "FEED_BYTES", 1)
            a, b = commit("a"), commit("b")
            assert await waits.resolve(db, AssignmentId(7, 10), [a]) == waits.Group(False, {0: answer("a")})
            assert len(commands) == 2 and all(cmd.startswith("peek mw::receipts ") for cmd in commands)
            commands.clear()
            assert await waits.resolve(db, AssignmentId(7, 10), [a, b]) == waits.Group(True, {1: None})
            assert await waits.resolve(db, AssignmentId(7, 12), [b, a]) == waits.Group(
                False, {0: answer("b"), 1: answer("a")}
            )
            assert [cmd.split()[0] for cmd in commands] == ["load", "open", "open", "peek", "drop"] * 2
            for offset, pin in [(0, 10), (5, 12)]:
                assert commands[offset].startswith("load group7 receipts=mw::receipts begin")
                assert "seal" not in commands[offset + 1]
                assert "seal group7 members []" in commands[offset + 2]
                assert commands[offset + 3] == f"peek group7::result as-of {pin} as corgi"
                assert commands[offset + 4] == "drop group7"
            assert db.epoch == 12

    asyncio.run(run())


@pytest.mark.parametrize(
    "damage", ["empty", "duplicate", "diff", "position", "mixed", "partial", "key", "variant", "payload", "ambiguous"]
)
def test_invalid_group_reply(damage):
    first, second = (Update((), WaitResult.ANSWER_AT((i, answer(r)))) for i, r in enumerate("ab"))
    assert waits.decode([second, first], 2) == waits.Group(False, {0: answer("a"), 1: answer("b")})
    rows = {
        "empty": [],
        "duplicate": [first, first],
        "diff": [first, replace(second, diff=2)],
        "position": [first, Update((), WaitResult.ANSWER_AT((2, answer("b"))))],
        "mixed": [first, Update((), WaitResult.MISSING_AT(1))],
        "partial": [first],
        "key": [first, replace(second, key=1)],
        "variant": [first, Update((), Tagged(3, 1))],
        "payload": [Update((), WaitResult.MISSING_AT((1, answer("b"))))],
        "ambiguous": [first, second, Update((), WaitResult.AMBIGUOUS())],
    }
    with pytest.raises(ServerError):
        waits.decode(rows[damage], 2)


@pytest.mark.parametrize(
    "outcome, acquired",
    [
        (Outcome.SUCCESS("null"), some(OWNER)),
        (Outcome.SUCCESS("null"), NONE),
        (Outcome.REFUSAL(""), NONE),
        (Outcome.UNFIT("a rule failed"), NONE),
        (Outcome.UNKNOWN("timed out"), NONE),
    ],
)
@pytest.mark.parametrize("audience", [SHARED, MINE], ids=["shared", "private"])
def test_one_request_and_a_group_get_the_same_answer(outcome, acquired, audience):
    """Both paths read the same arrangement at the pin of the assignment, before and after a settlement."""

    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            await db.advance([entry("other")], 10)
            found = Answer("op", outcome, acquired)
            await db.advance([("fixtures", Update(commit("r", audience), found))], 12)
            for pin, expected in (10, None), (12, found):
                job = AssignmentId(0, pin)
                alone = await waits.resolve(db, job, [commit("r")])
                twice = await waits.resolve(db, job, [commit("r"), commit("r")])
                assert alone == waits.Group(expected is None, {0: expected})
                assert twice == waits.Group(expected is None, {0: expected, 1: expected})
                stranger = commit("r", Audience.PRIVATE(("work", "b")))
                theirs = expected if audience == SHARED else None
                assert (await waits.resolve(db, job, [stranger])).members == {0: theirs}
                assert (await waits.resolve(db, job, [stranger, stranger])).members == {0: theirs, 1: theirs}

    asyncio.run(run())
