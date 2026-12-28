"""Retire superseded mirror versions and completed scheduler history."""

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
    removed = await retire_mirror(db, limit)
    if removed:
        return removed
    return await retire_diagnostics(db, limit)


async def retire_mirror(db: AsyncConnection, limit: int) -> int:
    """Retire up to limit superseded mirror rows, preserving each key's head."""
    blind = await can_retract(db)
    rows = await (await db.execute("SELECT * FROM obsolete LIMIT %s", (limit,))).fetchall()
    if not rows:
        return 0
    if blind:
        text, number = sql.SQL("%s::text"), sql.SQL("%s::bigint")
        columns = [text, text, text, number, text, text, number, *([text] * 6), *([number] * 2)]
        fields = sql.SQL("({})").format(sql.SQL(",").join(columns))
        query = sql.SQL("INSERT INTO mirror SELECT v.* FROM (VALUES {}) AS v, mz_catalog.repeat_row(-1)")
        values = [value for row in rows for value in row]
    else:
        fields = sql.SQL("(%s::text,%s::text,%s::text,%s::bigint)")
        query = sql.SQL("DELETE FROM mirror WHERE (kind,workflow,row_key,epoch) IN ({})")
        values = [value for row in rows for value in row[:4]]
    await db.execute(query.format(sql.SQL(",").join([fields] * len(rows))), values)
    return len(rows)


async def retire_diagnostics(db: AsyncConnection, limit: int) -> int:
    """Reclaim a page per relation. One maintainer, as for obsolete.

    Materialize executes each DELETE on its own. Remove an attempt before
    its finish, and a slot before its retirement. The closing fact remains
    eligible after an interruption, so a retry never resurrects live work.
    """
    removed = 0
    for name, key, marker in (
        ("evaluation_versions", ("session", "workflow", "driver_key"), "eligible_at"),
        ("service_versions", ("session", "resource"), "eligible_at"),
        ("isolation_versions", ("session", "process"), "phase"),
    ):
        # Only a lone tombstone may retire. Removing a tombstone and
        # leaving some older row behind could bring back a phantom job.
        query = sql.SQL("""
            DELETE FROM mw_internal.{table} WHERE ({key}, epoch) IN (
                SELECT {key}, epoch FROM mw_internal.{table} JOIN (
                    SELECT {key}, max(epoch) AS newest, count(*) AS versions
                    FROM mw_internal.{table} GROUP BY {key}
                ) h USING ({key})
                WHERE epoch < newest OR (versions = 1 AND {marker} IS NULL)
                LIMIT %s
            )
        """).format(
            table=sql.Identifier(name), key=sql.SQL(",").join(map(sql.Identifier, key)), marker=sql.Identifier(marker)
        )
        removed += (await db.execute(query, (limit,))).rowcount

    # Keep the latest progress sample and one hour of completed work.
    # Open assignments, including their slot and lease, have no age limit.
    expired = await (
        await db.execute(
            """
        SELECT session, slot, assigned_at FROM mw_introspection.finishes
        JOIN mw_introspection.progress USING (session)
        WHERE ended_at < published_through - 3600000 LIMIT %s
    """,
            (min(limit, 10000),),
        )
    ).fetchall()
    if expired:
        keys = sql.SQL(",").join([sql.SQL("(%s::text,%s::bigint,%s::bigint)")] * len(expired))
        values = [v for row in expired for v in row]
        for table in (
            "mw_introspection.evaluation_attempts",
            "mw_introspection.service_attempts",
            "mw_introspection.authorizations",
            "mw_internal.lease_starts",
            "mw_introspection.finishes",
        ):
            query = sql.SQL("DELETE FROM {} WHERE (session,slot,assigned_at) IN ({})")
            removed += (await db.execute(query.format(sql.Identifier(*table.split(".")), keys), values)).rowcount

    for statement in (
        """DELETE FROM mw_introspection.worker_events WHERE (session,event_id) IN (
            SELECT session,event_id FROM mw_introspection.worker_events JOIN mw_introspection.progress USING (session)
            WHERE at_ms < published_through - 3600000 LIMIT %s)""",
        """DELETE FROM mw_introspection.slot_history WHERE (session,slot) IN (
            SELECT session,slot FROM mw_internal.retirements JOIN mw_introspection.progress USING (session)
            WHERE retired_at < published_through - 3600000
            EXCEPT SELECT session,slot FROM mw_introspection.assignments LIMIT %s)""",
        """DELETE FROM mw_internal.retirements WHERE (session,slot) IN (
            SELECT session,slot FROM mw_internal.retirements
            EXCEPT SELECT session,slot FROM mw_introspection.slot_history LIMIT %s)""",
        """DELETE FROM mw_internal.samples WHERE (session,sample_no) IN (
            SELECT session,sample_no FROM mw_internal.samples
            EXCEPT SELECT session,sample_no FROM mw_introspection.progress LIMIT %s)""",
    ):
        removed += (await db.execute(statement, (limit,))).rowcount
    return removed
