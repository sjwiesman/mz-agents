"""Retire superseded mirror versions through an indexed view."""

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


async def maintain(db: AsyncConnection, limit: int = 128) -> int:
    """Retire a bounded page. Run only one blind retractor at a time."""
    if limit < 1:
        raise ValueError("limit must be positive")
    blind = await can_retract(db)
    rows = await (await db.execute("SELECT * FROM obsolete LIMIT %s", (limit,))).fetchall()
    if not rows:
        return 0
    if blind:
        text, number = sql.SQL("%s::text"), sql.SQL("%s::bigint")
        columns = [text, text, text, number, text, text, number, *([text] * 6), *([number] * 5)]
        fields = sql.SQL("({})").format(sql.SQL(",").join(columns))
        query = sql.SQL("INSERT INTO mirror SELECT v.* FROM (VALUES {}) AS v, mz_catalog.repeat_row(-1)")
        values = [value for row in rows for value in row]
    else:
        fields = sql.SQL("(%s::text,%s::text,%s::text,%s::bigint)")
        query = sql.SQL("DELETE FROM mirror WHERE (kind,workflow,row_key,epoch) IN ({})")
        values = [value for row in rows for value in row[:4]]
    await db.execute(query.format(sql.SQL(",").join([fields] * len(rows))), values)
    return len(rows)
