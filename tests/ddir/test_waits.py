"""The one-shot wait join uses the same retained receipt keys as the relay."""

import asyncio

import pytest

from mz_workflows.runtime import waits
from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.engine import INPUTS, program
from mz_workflows.runtime.inputs import COMMIT, MAINTAIN, OBSERVE, AssignmentId
from mz_workflows.runtime.providers import Answer
from mz_workflows.runtime.server import ServerError, server

# Inject index entries directly, avoiding unrelated workflow and settlement state.
PRODUCER = (
    program(1).replace('output "receipts" =', "let actual_receipts =")
    + """
let fixtures = input "fixtures" : ((Text, Text, int, Owner), Answer);
output "receipts" = actual_receipts + fixtures;
"""
)
OWNER = ("work", "a")
SHARED = ("", "")
TARGET = '"charge"'


def answer(r: str, version: int = 0):
    return Answer(r, 1, f'"ok{version}"', SHARED)


def entry(r: str, version: int = 0, diff: int = 1):
    return "fixtures", Update((r, TARGET, COMMIT, SHARED), answer(r, version), diff)


async def query(db, pin, questions, slot=0):
    return (await waits.query(db.request, AssignmentId(slot, pin), questions)).members


async def temporary(db, pin, keys):
    return await query(db, pin, [(r, TARGET, COMMIT, OWNER) for r in keys])


def test_ephemeral_group():
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            granted = Answer("buy", 1, "null", OWNER)
            denied = Answer("hold", 0, "", SHARED)
            observed = Answer("obs", 1, '""', SHARED)
            commit = ("buy", TARGET, COMMIT, OWNER)
            hold = ("hold", TARGET, MAINTAIN, OWNER)
            obs = ("obs", TARGET, OBSERVE, OWNER)
            foreign = ("hold", TARGET, MAINTAIN, ("work", "b"))
            await db.advance(
                [
                    ("fixtures", Update(("buy", TARGET, COMMIT, SHARED), granted)),
                    ("fixtures", Update(hold, denied)),
                ],
                10,
            )
            await db.request("trim mw::receipts 10")
            await db.advance([("fixtures", Update(obs, observed))], 12)
            questions = [obs, commit, hold, obs]
            ready = {0: observed, 1: granted, 2: denied, 3: observed}
            current, old = await asyncio.gather(query(db, 12, questions, 0), query(db, 10, questions, 1))
            assert current == ready
            assert old == {0: None, 3: None}
            assert await query(db, 12, [commit, foreign, obs]) == {1: None}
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
            scope = SHARED if duplicate else OWNER
            await db.advance(
                [entry("a"), ("fixtures", Update(("a", TARGET, COMMIT, scope), answer("a"))), entry("b")], 10
            )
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
            a, b = ("a", TARGET, COMMIT), ("b", TARGET, COMMIT)
            assert await waits.resolve(db, AssignmentId(7, 10), OWNER, [a]) == waits.Group(False, {0: answer("a")})
            assert len(commands) == 2 and all(cmd.startswith("peek mw::receipts ") for cmd in commands)
            commands.clear()
            assert await waits.resolve(db, AssignmentId(7, 10), OWNER, [a, b]) == waits.Group(True, {1: None})
            assert await waits.resolve(db, AssignmentId(7, 12), OWNER, [b, a]) == waits.Group(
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


@pytest.mark.parametrize("damage", ["empty", "duplicate", "diff", "position", "mixed", "partial", "payload"])
def test_invalid_group_reply(damage):
    first = Update(0, (0, answer("a")))
    second = Update(0, (1, answer("b")))
    rows = {
        "empty": [],
        "duplicate": [first, first],
        "diff": [first, Update(0, second.value, 2)],
        "position": [first, Update(0, (2, answer("b")))],
        "mixed": [first, Update(1, (1, ("", 0, "", SHARED)))],
        "partial": [first],
        "payload": [Update(1, second.value)],
    }
    with pytest.raises(ServerError):
        waits.decode(rows[damage], 2)
