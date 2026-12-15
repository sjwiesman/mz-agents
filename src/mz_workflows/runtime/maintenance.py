"""One maintainer consumes immutable retirement groups from indexed views."""

from collections import defaultdict
from itertools import batched
from weakref import WeakKeyDictionary

from psycopg import AsyncConnection, errors, sql

# The feature is session-specific. No worker or ordinary writer probes it.
_capabilities: WeakKeyDictionary[AsyncConnection, bool] = WeakKeyDictionary()


async def can_retract(db: AsyncConnection) -> bool:
    """Probe once on the maintenance connection. SHOW cannot see this system flag."""
    if db not in _capabilities:
        try:
            await db.execute("EXPLAIN SELECT 1 FROM mz_catalog.repeat_row(0)")
        except errors.UndefinedFunction:
            enabled = False
        except errors.InternalError_ as exc:
            if "enable_repeat_row" not in (exc.diag.message_detail or ""):
                raise
            enabled = False
        else:
            enabled = True
        _capabilities[db] = enabled
    return _capabilities[db]


# Cast every bind, including all-NULL columns in a batch of markers.
_TYPES = {
    "accesses": "text int8 text text bool text text",
    "assignments": "text int8",
    "checkpoints": "int8 text int8 text text text",
}


async def retract(db: AsyncConnection, rows: list[tuple]) -> None:
    """Apply exact negative copies once. A repeated negative write corrupts multiplicities."""
    groups: dict[str, list[tuple]] = defaultdict(list)
    for _, kind, ticket, ts, scope, key, writes, val, on_short, cut in rows:
        if kind == "accesses":
            groups[kind].append((ticket, ts, scope, key, writes, val, on_short))
        elif kind == "assignments":
            groups[kind].append((ticket, ts))
        elif kind == "checkpoints":
            groups[kind].append((cut, ticket, ts, scope, key, val))
        else:
            raise ValueError(f"unknown retirement kind {kind!r}")

    # Keep every chunk and table in one write-only transaction. Referencing
    # retire_rows inside the INSERT would introduce a read dependency.
    async with db.transaction():
        for table, records in groups.items():
            fields = [sql.SQL("%s::{}").format(sql.Identifier(t)) for t in _TYPES[table].split()]
            group = sql.SQL("({})").format(sql.SQL(",").join(fields))
            for chunk in batched(records, 256, strict=False):
                query = sql.SQL("INSERT INTO {} SELECT v.* FROM (VALUES {}) AS v, mz_catalog.repeat_row(-1)").format(
                    sql.Identifier(table), sql.SQL(",").join([group] * len(chunk))
                )
                await db.execute(query, [value for record in chunk for value in record])


async def delete_groups(db: AsyncConnection, keys: list[str]) -> None:
    """Remove whole tickets before assignments. A leftover assignment remains eligible."""
    tickets = [k[2:] for k in keys if k.startswith("t:")]
    stamps = [int(k[2:]) for k in keys if k.startswith("s:")]
    cuts = [int(k[2:]) for k in keys if k.startswith("i:")]
    if tickets:
        await db.execute("DELETE FROM accesses WHERE ticket = ANY(%s::text[])", (tickets,))
    if tickets or stamps:
        await db.execute(
            "DELETE FROM assignments WHERE ticket = ANY(%s::text[]) OR (ticket IS NULL AND epoch = ANY(%s::bigint[]))",
            (tickets, stamps),
        )
    if cuts:
        await db.execute("DELETE FROM checkpoints WHERE cut = ANY(%s::bigint[])", (cuts,))


async def maintain(db: AsyncConnection, limit: int = 128) -> int:
    """Retire at most limit complete groups. Concurrent submissions use fresh tickets."""
    if limit < 1:
        raise ValueError("limit must be positive")
    blind = await can_retract(db)
    result = await db.execute("SELECT batch_key FROM retire_groups LIMIT %s", (limit,))
    keys = [key for (key,) in await result.fetchall()]
    if not keys:
        return 0
    if blind:
        # Explicit IN values plan as point lookups on the full-row index.
        query = sql.SQL("SELECT * FROM retire_rows WHERE batch_key IN ({})").format(
            sql.SQL(",").join(sql.Placeholder() for _ in keys)
        )
        rows = await (await db.execute(query, keys)).fetchall()
        await retract(db, rows)
    else:
        await delete_groups(db, keys)
    return len(keys)
