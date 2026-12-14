"""Optimistic validation of overlapping writes on strict serializable sessions."""

import asyncio
import random
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Literal
from uuid import uuid4

from psycopg import AsyncConnection, sql
from psycopg.pq import TransactionStatus

type Keys = set[tuple[str, str]]


class Contended(Exception):
    """An uncommitted step can yield its slot until SQL restores its hint."""


async def announce(db: AsyncConnection, ticket: str, keys: Keys) -> None:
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
    if not keys or not db.autocommit or db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("certification requires keys and an idle autocommit session")
    ticket = uuid4().hex
    try:
        await announce(db, ticket, keys)
        yield ticket
    finally:
        # A broken connection leaves a conservative outstanding intent.
        if not db.closed and db.info.transaction_status == TransactionStatus.IDLE:
            task = asyncio.create_task(close(db, ticket))
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise


@asynccontextmanager
async def certify(
    db: AsyncConnection, keys: Keys, *, phase: Literal["owner", "reserve", "settle", "sweep"]
) -> AsyncGenerator[None]:
    """Only validation can authorize a write. Recheck all mutable inputs inside."""
    if not keys:
        yield
        return
    delay = 0.04
    retry = False
    while True:
        # Only a settlement with a reply in hand or a sweep retries here.
        # An uncommitted owner can relinquish all its tickets instead.
        if retry:
            await asyncio.sleep(random.uniform(0, delay))
            delay = min(0.5, delay * 2)
            occupied = [await present(db, scope, key) for scope, key in keys]
            if any(occupied):
                continue
        async with proposal(db, keys) as ticket:
            # A sweep drains existing owners. Their nested writes may finish.
            if phase == "owner":
                row = await (
                    await db.execute(
                        "SELECT 1 FROM certified WHERE ticket=%s AND NOT EXISTS "
                        "(SELECT 1 FROM outstanding WHERE scope='sweep' AND k='')",
                        (ticket,),
                    )
                ).fetchone()
                valid = row is not None
            else:
                valid = await eligible(db, ticket)
            if valid:
                yield
                return
        if phase in ("owner", "reserve"):
            # Desynchronize peers that observed each other before either
            # could certify. Closure restores the owner's subscription hint.
            await asyncio.sleep(random.uniform(0, delay))
            raise Contended
        retry = True


async def present(db: AsyncConnection, scope: str, key: str = "") -> bool:
    cursor = await db.execute("SELECT 1 FROM outstanding WHERE scope=%s AND k=%s LIMIT 1", (scope, key))
    return await cursor.fetchone() is not None


@asynccontextmanager
async def sweep(db: AsyncConnection) -> AsyncGenerator[None]:
    """Drain writers and invalidate speculative pins older than the last delete."""
    async with certify(db, {("sweep", "")}, phase="sweep"):
        while await (await db.execute("SELECT 1 FROM outstanding WHERE scope <> 'sweep' LIMIT 1")).fetchone():
            await asyncio.sleep(0.05)
        try:
            yield
        finally:
            try:
                await mark_cut(db)
            except BaseException:
                # Until the cut is durable a speculative pre-delete proof
                # could be revived. Leave the sweep visible for recovery.
                await db.close()
                raise


async def mark_cut(db: AsyncConnection) -> None:
    row = await (await db.execute("SELECT mz_now()::text FROM last_sweep")).fetchone()
    assert row
    await db.execute("INSERT INTO sweep_cuts VALUES (%s)", (int(row[0]),))


async def recover_abandoned(db: AsyncConnection, ticket: str) -> bool:
    """Release one abandoned announcement after fencing its writer offline.

    The operator must stop all writers and ensure their database sessions
    have ended. This operation never settles, retries or deletes a request.
    """
    if not ticket or not db.autocommit or db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("recovery requires a ticket and an idle autocommit session")
    rows = await (await db.execute("SELECT scope FROM outstanding WHERE ticket=%s", (ticket,))).fetchall()
    if not rows:
        return False
    if ("sweep",) in rows:
        await mark_cut(db)
    await close(db, ticket)
    return True
