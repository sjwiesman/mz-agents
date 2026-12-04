"""Async Materialize connections for the runtime."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from psycopg.types.json import set_json_dumps, set_json_loads

from mz_workflows.protocol import wire
from mz_workflows.runtime.sqltext import ident


def exact_json(conn: psycopg.Connection[Any] | psycopg.AsyncConnection[Any]) -> None:
    """Makes jsonb in and out of `conn` go through wire.loads/dumps, so numbers stay exact."""
    set_json_loads(wire.loads, conn)
    set_json_dumps(wire.dumps, conn)


# The run's logical time. A transaction whose first statement reads no engine relation (a bare
# `SELECT mz_now()`) runs on mz_catalog_server, so this joins against an empty read of `runs`.
READ_AT_SQL = "SELECT mz_now()::text::bigint FROM (SELECT 1 FROM runs LIMIT 0) RIGHT JOIN (SELECT 1) ON true"


async def logical_now(conn: psycopg.AsyncConnection) -> int:
    """A logical time at or after every write committed before the call (strict serializable reads). The
    runtime stamps the rows it writes with it, so every time a view compares is on Materialize's clock.
    `conn` must not be inside a write transaction."""
    cur = await conn.execute(READ_AT_SQL)
    row = await cur.fetchone()
    assert row is not None  # READ_AT_SQL returns one row.
    return int(row[0])


class Database:
    def __init__(self, url: str, schema: str) -> None:
        self.url = url
        self.schema = schema

    async def connect(self, *, autocommit: bool = True) -> psycopg.AsyncConnection:
        """Opens a connection with exact jsonb and `search_path` set to the engine schema. The caller closes it."""
        conn = await psycopg.AsyncConnection.connect(self.url, autocommit=True)
        exact_json(conn)
        await conn.execute(f"SET search_path = {ident(self.schema)}")
        if not autocommit:
            await conn.set_autocommit(False)
        return conn

    async def now(self, conn: psycopg.AsyncConnection) -> int:
        """A logical time at or after every write this process has committed
        (strict serializable reads)."""
        return await logical_now(conn)


class Pool:
    """At most `size` autocommit connections, opened lazily and handed out one at a time.

    `connection()` waits while all are in use. A connection whose block raises is closed and replaced, and
    one returned inside a transaction is rolled back first."""

    def __init__(self, db: Database, size: int) -> None:
        self.db = db
        self.size = size
        self._idle: asyncio.Queue[psycopg.AsyncConnection] = asyncio.Queue()
        self._made = 0

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[psycopg.AsyncConnection]:
        if self._idle.empty() and self._made < self.size:
            self._made += 1
            try:
                conn = await self.db.connect()
            except BaseException:
                self._made -= 1
                raise
        else:
            conn = await self._idle.get()
        try:
            yield conn
        except BaseException:
            # A connection that failed mid-statement may be unusable: replace it.
            await conn.close()
            self._made -= 1
            raise
        else:
            if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                await conn.rollback()
            self._idle.put_nowait(conn)

    async def close(self) -> None:
        while not self._idle.empty():
            await self._idle.get_nowait().close()
