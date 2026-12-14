"""Optimistic validation of overlapping writes on strict serializable sessions."""

import asyncio
import random
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from uuid import uuid4

from psycopg import AsyncConnection, sql
from psycopg.pq import TransactionStatus

type Keys = set[tuple[str, str]]


async def announce(db: AsyncConnection, ticket: str, keys: Keys) -> None:
    if not keys or not db.autocommit or db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("certification requires keys and an idle autocommit session")
    rows = sql.SQL(",").join(
        sql.SQL("({}, {}, {})").format(sql.Literal(ticket), sql.Literal(scope), sql.Literal(key)) for scope, key in keys
    )
    await db.execute(sql.SQL("INSERT INTO intents VALUES {}").format(rows))


async def close(db: AsyncConnection, ticket: str) -> None:
    await db.execute("INSERT INTO closures VALUES (%s)", (ticket,))


async def eligible(db: AsyncConnection, ticket: str) -> bool:
    # The cut includes our own announcement. If another writer already
    # succeeded and closed, its writes are visible to subsequent reads.
    cursor = await db.execute("SELECT ticket FROM certified WHERE ticket=%s", (ticket,))
    return await cursor.fetchone() is not None


@asynccontextmanager
async def proposal(db: AsyncConnection, keys: Keys) -> AsyncGenerator[str]:
    """Keep the announcement visible until the last write is durable."""
    ticket = uuid4().hex
    try:
        await announce(db, ticket, keys)
        yield ticket
    finally:
        # A broken connection leaves a conservative outstanding intent.
        if not db.closed and db.info.transaction_status == TransactionStatus.IDLE:
            await close(db, ticket)


@asynccontextmanager
async def certify(db: AsyncConnection, keys: Keys) -> AsyncGenerator[None]:
    """Only validation can authorize a write. Recheck all mutable inputs inside."""
    delay = 0.01
    while True:
        async with proposal(db, keys) as ticket:
            if await eligible(db, ticket):
                yield
                return
        await asyncio.sleep(random.uniform(0, delay))
        delay = min(0.5, delay * 2)
