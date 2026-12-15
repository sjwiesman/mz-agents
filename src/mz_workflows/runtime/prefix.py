"""Proposal contracts and Materialize bridge connections."""

from collections.abc import Iterable
from dataclasses import dataclass, field
from itertools import batched

from psycopg import AsyncConnection, sql

from mz_workflows.runtime.maintenance import maintain as maintain

type Key = tuple[str, str]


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
