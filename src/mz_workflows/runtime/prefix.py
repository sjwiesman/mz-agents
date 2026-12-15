"""Optimistic writes over an uninterrupted Materialize subscription."""

import json
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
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

    # A binding requires absence even when the snapshot includes the key.
    # Shortage may select alternate values for a subset of ordinary writes.
    bind: frozenset[Key] = frozenset()
    on_short: dict[Key, str] = field(default_factory=dict)

    def rows(self):
        if not self.writes:
            raise ValueError("a proposal requires at least one write")
        special = self.bind | self.on_short.keys()
        if not special <= self.writes.keys() or any(scope == "quota" for scope, _ in special):
            raise ValueError("bindings and shortage alternatives require ordinary writes")
        for key in self.reads | self.writes.keys():
            bound = 0 if key in self.bind else self.seen
            yield self.ticket, bound, *key, key in self.writes, self.writes.get(key), self.on_short.get(key)


async def connect(url: str) -> AsyncConnection:
    db = await AsyncConnection.connect(url, autocommit=True)
    try:
        await db.execute("SET search_path=mw, public")
        await db.execute("SET transaction_isolation='strict serializable'")
        return db
    except BaseException:
        await db.close()
        raise


async def _insert(db: AsyncConnection, table: str, rows: Iterable[tuple]) -> int:
    """Bind payloads outside the SQL text inside the caller's transaction."""
    count = 0
    for batch in batched(rows, 512, strict=False):
        group = sql.SQL("({})").format(sql.SQL(",").join(sql.Placeholder() for _ in batch[0]))
        statement = sql.SQL("INSERT INTO {} VALUES ").format(sql.Identifier(table))
        await db.execute(statement + sql.SQL(",").join([group] * len(batch)), [v for row in batch for v in row])
        count += len(batch)
    return count


async def append(db: AsyncConnection, table: str, rows: Iterable[tuple]) -> int:
    async with db.transaction():
        return await _insert(db, table, rows)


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


class GuardedBatch(list[tuple[str, int]]):
    """An assignment batch with input revisions at their native times."""

    def __init__(self):
        super().__init__()
        self.revisions: list[tuple] = []


async def guarded_batches(updates: AsyncIterator[tuple]) -> AsyncGenerator[GuardedBatch]:
    """Consolidate both signs of every change before publishing its timestamp."""
    pending = defaultdict(list)
    async for stamp, progress, diff, kind, key, value in updates:
        if not progress:
            pending[int(stamp)].append((diff, kind, key, value))
            continue
        batch = GuardedBatch()
        for epoch in sorted(t for t in pending if t < stamp):
            touched = set()
            values = {}
            for weight, scope, k, val in pending.pop(epoch):
                if scope == "ticket":
                    if weight > 0:
                        batch.append((k, epoch))
                elif scope == "resolution":
                    if weight > 0:
                        candidate = json.loads(val)
                        ticket = f"!resolve/{epoch}/{k}"
                        # SQL supplies the immutable predecessor and all signed
                        # adjustments. A duplicate loses on the decision key.
                        writes = {
                            ("quota", lane): json.dumps(delta) for lane, delta in candidate["adjustments"].items()
                        }
                        writes["final", candidate["key"]] = candidate["body"]
                        batch.append((ticket, epoch))
                        batch.revisions.extend(Proposal(ticket, candidate["version"], writes).rows())
                else:
                    touched.add((scope, k))
                    if weight > 0:
                        if weight != 1 or (scope, k) in values:
                            raise ValueError("ambiguous guarded input")
                        values[scope, k] = val
            if touched:
                # A single revision precedes all hexadecimal proposal IDs
                # at this time. Every earlier revision is in its read prefix.
                ticket = f"!{epoch}"
                batch.append((ticket, epoch))
                for scope, k in touched:
                    batch.revisions.append((ticket, epoch - 1, scope, k, True, values.get((scope, k)), None))
        if batch:
            yield batch
    raise ConnectionError("ordering feed ended")


@asynccontextmanager
async def feed(url: str, *, guarded: bool = False) -> AsyncGenerator[AsyncIterator[Batch]]:
    """Subscribe before exposing writers. Guarded views may already contain application rows."""
    db = await connect(url)
    try:
        if guarded:
            changes = db.cursor().stream("SUBSCRIBE native_inputs WITH (SNAPSHOT=true, PROGRESS)")
            first = await anext(changes)

            async def rows():
                yield first
                async for row in changes:
                    yield row

            yield guarded_batches(rows())
        else:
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
    async with db.transaction():
        if isinstance(batch, GuardedBatch) and batch.revisions:
            await _insert(db, "accesses", batch.revisions)
        await _insert(db, "assignments", [*batch, (None, high)])


async def relay(db: AsyncConnection, stream: AsyncIterator[Batch]) -> None:
    """Consume one uninterrupted feed. Submission and dispatch run independently."""
    async for batch in stream:
        await publish(db, batch)
    raise ConnectionError("ordering feed ended")
