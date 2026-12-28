"""Materialize bridge connections and append-only writes."""

from collections.abc import Iterable
from itertools import batched

from psycopg import AsyncConnection, sql


async def connect(url: str) -> AsyncConnection:
    db = await AsyncConnection.connect(url, autocommit=True)
    try:
        await db.execute("SET search_path=mw, public")
        await db.execute("SET transaction_isolation='strict serializable'")
        return db
    except BaseException:
        await db.close()
        raise


async def insert_rows(db: AsyncConnection, table: str, rows: Iterable[tuple], *, schema: str | None = None) -> int:
    """Bind payloads outside the SQL text inside the caller's transaction."""
    count = 0
    for batch in batched(rows, 512, strict=False):
        group = sql.SQL("({})").format(sql.SQL(",").join(sql.Placeholder() for _ in batch[0]))
        statement = sql.SQL("INSERT INTO {} VALUES ").format(
            sql.Identifier(schema, table) if schema else sql.Identifier(table)
        )
        await db.execute(statement + sql.SQL(",").join([group] * len(batch)), [v for row in batch for v in row])
        count += len(batch)
    return count


async def append(db: AsyncConnection, table: str, rows: Iterable[tuple]) -> int:
    async with db.transaction():
        return await insert_rows(db, table, rows)
