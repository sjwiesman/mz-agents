"""The one-shot wait join uses the same retained receipt keys as the relay."""

import asyncio

import pytest

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.engine import INPUTS
from mz_workflows.runtime.inputs import COMMIT, MAINTAIN, OBSERVE
from mz_workflows.runtime.providers import Answer
from mz_workflows.runtime.server import ServerError, server
from research.ddir.ephemeral import OWNER, PRODUCER, SHARED, TARGET, answer, entry, query, temporary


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
            current, old = await asyncio.gather(query(db, 12, questions, [], 0), query(db, 10, questions, [], 1))
            assert current == ready
            assert old == {0: None, 3: None}
            assert await query(db, 12, [commit, foreign, obs], []) == {1: None}
            assert db.epoch == 12
            await db.request("trim mw::receipts 12")
            with pytest.raises(ServerError, match="frontier"):
                await query(db, 10, questions, [])
            assert await query(db, 12, questions, []) == ready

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
                await temporary(db, 10, ["a", "missing"], [])
            assert await temporary(db, 10, ["b"], []) == {0: answer("b")}

    asyncio.run(run())


@pytest.mark.parametrize("command", ["load ", "open", "peek "])
def test_cancel_releases_name(command, monkeypatch):
    async def run():
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            await db.advance([entry("a")], 10)
            reached = asyncio.Event()
            original = db.request

            async def pause(request):
                result = await original(request)
                if request.startswith(command):
                    reached.set()
                    await asyncio.Event().wait()
                return result

            with monkeypatch.context() as scope:
                scope.setattr(db, "request", pause)
                task = asyncio.create_task(temporary(db, 10, ["a"], []))
                await asyncio.wait_for(reached.wait(), 5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert await temporary(db, 10, ["a"], []) == {0: answer("a")}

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
                assert await temporary(db, 10, ["a"], []) == {0: answer("a")}
            assert await temporary(db, 12, ["a"], []) == {0: answer("a", 1)}

    asyncio.run(run())
