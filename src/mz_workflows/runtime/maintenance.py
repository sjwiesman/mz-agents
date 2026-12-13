"""Bounded reclamation between work items of the single runtime writer."""

import asyncio
from weakref import WeakValueDictionary

from psycopg import AsyncConnection, sql

_barriers: WeakValueDictionary[tuple, asyncio.Lock] = WeakValueDictionary()


def barrier(db: AsyncConnection) -> asyncio.Lock:
    """Cover the entire pin, record, admission and response interval."""
    key = (asyncio.get_running_loop(), db.info.host, db.info.port, db.info.dbname)
    return _barriers.setdefault(key, asyncio.Lock())


async def candidates(db: AsyncConnection, view: str, limit: int) -> list[tuple]:
    statement = sql.SQL("SELECT * FROM {} LIMIT %s").format(sql.Identifier(view))
    return await (await db.execute(statement, (limit,))).fetchall()


async def delete_ids(db: AsyncConnection, table: str, columns: tuple[str, ...], rows: list[tuple]) -> None:
    fields = sql.SQL(",").join(map(sql.Identifier, columns))
    keys = sql.SQL(",").join(sql.SQL("({})").format(sql.SQL(",").join(map(sql.Literal, row))) for row in rows)
    await db.execute(sql.SQL("DELETE FROM {} WHERE ({}) IN ({})").format(sql.Identifier(table), fields, keys))


async def maintain(db: AsyncConnection, *, limit: int = 128) -> int:
    """Retire at most limit identities. A zero count ends a pass."""
    if limit <= 0 or not db.autocommit:
        raise ValueError("maintenance requires a positive limit and autocommit")
    async with barrier(db):
        # Resume a previously marked batch before selecting more IDs.
        nodes = await candidates(db, "pruning_nodes", limit)
        if not nodes:
            for table, columns in (
                ("acceptances", ("owner", "seq")),
                ("attempts", ("owner", "seq")),
                ("answers", ("answer_id",)),
                ("reservations", ("attempt",)),
                ("operations", ("operation",)),
                ("outcomes", ("operation",)),
                ("settlements", ("attempt",)),
            ):
                rows = await candidates(db, "retire_" + table, limit)
                if rows:
                    await delete_ids(db, table, columns, rows)
                    return len(rows)
            nodes = await candidates(db, "retire_nodes", limit)
            if not nodes:
                return 0
            values = sql.SQL(",").join(sql.SQL("({})").format(sql.Literal(eid)) for (eid,) in nodes)
            await db.execute(sql.SQL("INSERT INTO pruning VALUES {}").format(values))

        for table in (
            "children",
            "spans",
            "witnesses",
            "observation_reads",
            "receipt_reads",
            "declarations",
            "timers",
            "proposals",
            "evaluations",
            "pruning",
        ):
            await delete_ids(db, table, ("eid",), nodes)
        return len(nodes)
