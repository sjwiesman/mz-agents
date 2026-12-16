"""Drive independent DDIR studies with explicit closed cuts and signed changes."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.server import Server, pulse, server

ROOT = Path(__file__).parent


def program(name: str) -> str:
    return (ROOT / f"{name}.ddp").read_text()


class Cut:
    def __init__(self, db: Server):
        self.db = db

    async def __call__(self, *changes):
        """Input zero carries logical time. The other ports accept (port,key,value[,diff])."""
        t = self.db.epoch + 1
        return await self.db.advance([*pulse(0, (), t, t), *((c, Update(*args)) for c, *args in changes)])

    async def rows(self, name):
        rows = await self.db.peek(name, self.db.epoch)
        assert all(r.diff == 1 for r in rows), rows
        return {(r.key, r.value) for r in rows}


@asynccontextmanager
async def run(source: str, ports: int, workers: int) -> AsyncGenerator[Cut]:
    async with asyncio.timeout(15), server(source, ports + 1, workers) as db:
        yield Cut(db)


def trace(fn):
    @pytest.mark.parametrize("workers", [1, 4])
    def test(workers):
        asyncio.run(fn(workers))

    return test
