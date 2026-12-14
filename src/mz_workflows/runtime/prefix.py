"""Optimistic writes over an uninterrupted Materialize subscription."""

from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from itertools import batched

from psycopg import AsyncConnection, sql

from mz_workflows.runtime.maintenance import maintain as maintain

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
        await db.execute("SET search_path=mw, public")
        await db.execute("SET transaction_isolation='strict serializable'")
        return db
    except BaseException:
        await db.close()
        raise


async def append(db: AsyncConnection, table: str, rows: Iterable[tuple]) -> int:
    """Bind payloads outside the SQL text and publish all chunks atomically."""
    count = 0
    async with db.transaction():
        for batch in batched(rows, 512, strict=False):
            group = sql.SQL("({})").format(sql.SQL(",").join(sql.Placeholder() for _ in batch[0]))
            statement = sql.SQL("INSERT INTO {} VALUES ").format(sql.Identifier(table))
            await db.execute(statement + sql.SQL(",").join([group] * len(batch)), [v for row in batch for v in row])
            count += len(batch)
    return count


async def submit(db: AsyncConnection, *proposals: Proposal) -> None:
    """One atomic blind append. No eligibility reads, coordination or decision wait."""
    if not proposals or len({p.ticket for p in proposals}) != len(proposals):
        raise ValueError("expected distinct tickets")
    await append(db, "accesses", (row for p in proposals for row in p.rows()))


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
    await append(db, "assignments", [*batch, (None, high)])


async def relay(db: AsyncConnection, stream: AsyncIterator[Batch]) -> None:
    """Consume one uninterrupted feed. Submission and dispatch run independently."""
    async for batch in stream:
        await publish(db, batch)
    raise ConnectionError("ordering feed ended")
