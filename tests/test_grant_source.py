"""Materialize integration for the isolated admission experiment."""

import asyncio

import pytest

from mz_workflows.ddir.server import binary
from research.ddir.grants.source import run


@pytest.mark.skipif(not binary().is_file(), reason="build ddir_server")
def test_grant_at_transient_mark(mz):
    async def check():
        async with asyncio.timeout(30):
            await run(mz)

    asyncio.run(check())
