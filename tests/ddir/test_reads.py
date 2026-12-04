"""Reads of `current` go to the server as of a pinned epoch: a pin keeps reading its snapshot after later
writes and trims, and once released the server may discard it."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from mz_workflows.ddir import engine as engine_module
from mz_workflows.ddir.codec import NULL
from mz_workflows.ddir.engine import Engine
from mz_workflows.ddir.server import DdirError, DdirServer, server_binary

pytestmark = pytest.mark.skipif(server_binary() is None, reason="set $MZ_WORKFLOWS_DDIR_SERVER")

KEY, OTHER = 11, 12


def test_a_pinned_read_keeps_its_snapshot_through_writes_and_trims(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine_module, "PRUNE_EVERY", 2)  # Trim on every other tick.

    async def run() -> None:
        server = DdirServer()
        try:
            e = Engine(server.port)
            await e.start({})
            await e.write([("world", (KEY,), (100,), 1)])
            pinned = e.pin()
            assert await e.read([KEY, OTHER], pinned) == [100, NULL]
            for i in range(6):
                await e.write([("world", (KEY,), (100 + i,), -1), ("world", (KEY,), (101 + i,), 1)])
            assert await e.read([KEY], e.frontier) == [106]
            assert await e.read([KEY], pinned) == [100], "the pin held the server's history through trims"
            e.unpin(pinned)
            for i in range(4):
                await e.write([("world", (OTHER,), (i,), 1)])
            with pytest.raises(DdirError, match="read floor"):
                await e.read([KEY], pinned)
            await e.close()
        finally:
            server.stop()

    asyncio.run(run())


def test_a_large_write_split_into_frames_lands_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine_module, "FRAME_ROWS", 3)

    async def run() -> None:
        server = DdirServer()
        try:
            e = Engine(server.port)
            await e.start({})
            await e.write([("world", (k,), (k * 10,), 1) for k in range(1, 11)])
            assert await e.read(list(range(1, 11)), e.frontier) == [k * 10 for k in range(1, 11)]
            assert e.ticks == 2, "one tick for the start, one for the write"
            await e.close()
        finally:
            server.stop()

    asyncio.run(run())


def test_a_pin_taken_while_a_trimming_tick_is_in_flight_stays_readable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine_module, "PRUNE_EVERY", 1)  # Every tick trims.

    async def run() -> None:
        server = DdirServer()
        try:
            e = Engine(server.port)
            await e.start({})
            await e.write([("world", (KEY,), (1,), 1)])
            assert e.conn is not None
            send = e.conn.command
            pins: list[int] = []

            async def command(line: str, *args: Any, **kwargs: Any) -> object:
                if line == "open" and not pins:
                    pins.append(e.pin())  # The tick's request is built; the frontier has not moved yet.
                return await send(line, *args, **kwargs)

            monkeypatch.setattr(e.conn, "command", command)
            await e.write([("world", (KEY,), (1,), -1), ("world", (KEY,), (2,), 1)])
            await e.write([("world", (OTHER,), (3,), 1)])
            assert await e.read([KEY], pins[0]) == [1]
            await e.close()
        finally:
            server.stop()

    asyncio.run(run())
