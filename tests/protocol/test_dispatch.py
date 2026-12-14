"""Subscription hints confer no authority and must survive races with idle checks."""

import asyncio

from mz_workflows.runtime.dispatch import Dispatch


def test_hints():
    async def run():
        dispatch = Dispatch(1)
        await dispatch.hint("a")
        await dispatch.hint("a")
        assert await dispatch.take() == "a"
        # A positive diff after the last read must survive an idle result.
        await dispatch.hint("a")
        await dispatch.hint("a")
        await dispatch.hint("b")
        await dispatch.hint("c")
        blocked = asyncio.create_task(dispatch.hint("d"))
        await asyncio.sleep(0)
        assert not blocked.done()
        dispatch.finish("a", False)
        assert await dispatch.take() == "b"
        dispatch.finish("b", False)
        assert await dispatch.take() == "c"
        dispatch.finish("c", False)
        await asyncio.wait_for(blocked, 1)
        assert await dispatch.take() == "a"
        dispatch.finish("a", True)
        assert await dispatch.take() == "d"
        dispatch.finish("d", False)
        assert await dispatch.take() == "a"
        dispatch.finish("a", False)
        assert not dispatch.queued and not dispatch.dirty and not dispatch.active

    asyncio.run(run())
