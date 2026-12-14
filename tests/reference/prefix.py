"""Optimistic writes over an uninterrupted Materialize subscription."""

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from psycopg import AsyncConnection, sql

type Key = tuple[str, str]
type Batch = list[tuple[str, int]]


@dataclass(frozen=True)
class Proposal:
    ticket: str
    seen: int
    writes: dict[Key, str]
    reads: frozenset[Key] = frozenset()

    def rows(self):
        if not self.writes:
            raise ValueError("a proposal requires at least one write")
        for key in self.reads | self.writes.keys():
            yield self.ticket, self.seen, *key, key in self.writes, self.writes.get(key)


async def connect(url: str) -> AsyncConnection:
    db = await AsyncConnection.connect(url, autocommit=True)
    try:
        await db.execute("SET transaction_isolation='strict serializable'")
        return db
    except BaseException:
        await db.close()
        raise


async def snapshot(db: AsyncConnection, keys: set[Key]) -> tuple[int, dict[Key, str]]:
    """Pin the visible prefix and application state together, including absences."""
    values = {}
    await db.execute("BEGIN READ ONLY")
    try:
        [(epoch,)] = await (await db.execute("SELECT epoch FROM closed_prefix")).fetchall()
        for key in keys:
            row = await (await db.execute("SELECT val FROM heads WHERE scope=%s AND k=%s", key)).fetchone()
            if row:
                values[key] = row[0]
    finally:
        await db.execute("ROLLBACK")
    return epoch, values


async def submit(db: AsyncConnection, *proposals: Proposal) -> None:
    """One blind insert. No eligibility reads, coordination or decision wait."""
    if not proposals or len({p.ticket for p in proposals}) != len(proposals):
        raise ValueError("expected distinct tickets")
    values = sql.SQL(",").join(
        sql.SQL("({}, {}, {}, {}, {}, {})").format(*map(sql.Literal, row)) for p in proposals for row in p.rows()
    )
    await db.execute(sql.SQL("INSERT INTO accesses VALUES {}").format(values))


async def closed(updates: AsyncIterator[tuple]) -> AsyncGenerator[Batch]:
    """Preserve native timestamps. Progress at t still allows new rows at t."""
    pending: Batch = []
    async for stamp, progress, diff, ticket in updates:
        if not progress:
            if diff > 0:
                pending.append((ticket, int(stamp)))
            continue
        if pending and pending[0][1] < stamp:
            batch = [entry for entry in pending if entry[1] < stamp]
            pending = [entry for entry in pending if entry[1] >= stamp]
            yield batch
    raise ConnectionError("ordering feed ended")


@asynccontextmanager
async def feed(url: str) -> AsyncGenerator[AsyncIterator[Batch]]:
    """Start once on an empty installation, before exposing the writers."""
    db = await connect(url)
    try:
        updates = db.cursor().stream("SUBSCRIBE submitted WITH (SNAPSHOT=false, PROGRESS)")
        _, progress, _, _ = await anext(updates)
        if not progress:
            raise RuntimeError("missing start frontier")
        yield closed(updates)
    finally:
        await db.close()


async def publish(db: AsyncConnection, batch: Batch) -> None:
    """One relay appends whole closed timestamps in order, including the marker."""
    high = max(epoch for _, epoch in batch)
    values = sql.SQL(",").join(
        sql.SQL("({}, {})").format(sql.Literal(ticket), sql.Literal(epoch)) for ticket, epoch in batch
    )
    await db.execute(sql.SQL("INSERT INTO assignments VALUES {},(NULL,{})").format(values, sql.Literal(high)))


async def relay(db: AsyncConnection, stream: AsyncIterator[Batch]) -> None:
    """Consume one uninterrupted feed. Submission and dispatch run independently."""
    async for batch in stream:
        await publish(db, batch)
    raise ConnectionError("ordering feed ended")


async def maintain(db: AsyncConnection, limit: int = 128) -> int:
    """Read indexed retire sets. Keep each delete independent of concurrent inserts."""
    if limit < 1:
        raise ValueError("limit must be positive")
    count = 0
    for view, column, delete in [
        ("retire_tickets", "ticket", sql.SQL("DELETE FROM accesses WHERE ticket IN ({})")),
        ("retire_assignments", "ticket", sql.SQL("DELETE FROM assignments WHERE ticket IN ({})")),
        ("retire_images", "cut", sql.SQL("DELETE FROM checkpoints WHERE cut IN ({})")),
        ("retire_stamps", "epoch", sql.SQL("DELETE FROM assignments WHERE ticket IS NULL AND epoch IN ({})")),
    ]:
        query = sql.SQL("SELECT {} FROM {} LIMIT %s").format(sql.Identifier(column), sql.Identifier(view))
        rows = await (await db.execute(query, (limit,))).fetchall()
        if rows:
            await db.execute(delete.format(sql.SQL(",").join(sql.Literal(r[0]) for r in rows)))
            count += len(rows)
    return count
