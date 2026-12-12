"""Audit export: the engine's runs, intents, outbox rows and seals, hot and archived, and operators'
decisions on unknown effects, as JSON lines.

Each line is one row:

    {"table": "runs", "archived_at": null, "row": {"run_id": "...", "at": 1762876800000, ...}}

`table` is `runs`, `intents`, `outbox`, `seals` or `decisions`, and `row` holds its columns, timestamps in epoch
milliseconds and jsonb columns as JSON. `archived_at` is when maintenance moved the row to the archive, null
for a row still in the hot table. A row two maintenance passes both archived, or one left in both tables, is
written once, with its hot or earliest archived copy.

What the export holds of a case follows what maintenance keeps:

- Superseded runs and their intents are deleted, not archived.
- A finished case's reads are deleted once its effects are claimed, so its latest run keeps only its effect,
  child and scope intents.
- A confirmed or failed effect of archived cases keeps one `retired` outbox row in the hot table, a copy of
  its newest row with the same `effect_id`, and its earlier rows are archived.
- Calls, approvals, answers, logs and events are deleted after the retention period, not archived, and are
  not exported.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import IO, Any

import psycopg
from psycopg import sql

from mz_workflows.protocol import wire
from mz_workflows.runtime.db import exact_json
from mz_workflows.runtime.deploy import DEFAULT_SCHEMA, check_format

TABLES = ("runs", "intents", "outbox", "seals", "decisions")
UNARCHIVED = ("decisions",)  # Never archived: an operator's decision is kept as long as the engine.


def _columns(conn: psycopg.Connection, schema: str, table: str) -> list[tuple[str, str]]:
    """The columns of `schema.table` in order, with their types."""
    cur = conn.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_catalog = current_database() AND table_schema = %s AND table_name = %s "
        "ORDER BY ordinal_position",
        [schema, table],
    )
    return [(name, kind) for name, kind in cur.fetchall()]


def _rows(conn: psycopg.Connection, schema: str, table: str, since: int) -> Iterator[tuple[int | None, dict]]:
    """`(archived_at, row)` for each row of `table` at or after `since`, hot rows first, then archived rows
    oldest archived first."""
    columns = _columns(conn, schema, table)
    names = [name for name, _ in columns]
    select = sql.SQL(", ").join(
        sql.SQL("t.{}::text").format(sql.Identifier(name))
        if kind == "mz_timestamp"
        else sql.SQL("t.{}").format(sql.Identifier(name))
        for name, kind in columns
    )
    where = _where(schema, table, since)
    stamps = {name for name, kind in columns if kind == "mz_timestamp"}
    sources = [(table, False)] if table in UNARCHIVED else [(table, False), (f"archive_{table}", True)]
    for source, archived in sources:
        extra = sql.SQL(", t.archived_at::text") if archived else sql.SQL(", NULL::text")
        order = sql.SQL(" ORDER BY t.archived_at") if archived else sql.SQL("")
        query = sql.SQL("SELECT {cols}{extra} FROM {schema}.{source} t WHERE {where}{order}").format(
            cols=select,
            extra=extra,
            schema=sql.Identifier(schema),
            source=sql.Identifier(source),
            where=where,
            order=order,
        )
        for values in conn.execute(query).fetchall():
            row = {
                name: (int(v) if name in stamps and v is not None else v)
                for name, v in zip(names, values, strict=False)
            }
            archived_at = values[-1]
            yield (None if archived_at is None else int(archived_at)), row


def _where(schema: str, table: str, since: int) -> sql.Composable:
    """The rows of `table`, aliased `t`, stamped at or after `since`. An intent goes with its run."""
    at = sql.SQL("{}::text::mz_timestamp").format(sql.Literal(str(since)))
    if table != "intents":
        return sql.SQL("t.at >= {}").format(at)
    return sql.SQL(
        "t.run_id IN (SELECT run_id FROM {s}.runs WHERE at >= {at} "
        "UNION SELECT run_id FROM {s}.archive_runs WHERE at >= {at})"
    ).format(s=sql.Identifier(schema), at=at)


def export(conn: psycopg.Connection, out: IO[str], since: int, schema: str = DEFAULT_SCHEMA) -> int:
    """Writes every run, intent, outbox row and seal stamped at or after `since` (epoch ms) to `out`, as
    JSON lines in the module's format, and returns how many lines it wrote. An intent is written when its
    run is. Raises EngineFormatError when the engine's tables are in another format than this code's."""
    exact_json(conn)
    check_format(conn, schema)
    written = 0
    for table in TABLES:
        seen: set[str] = set()
        for archived_at, row in _rows(conn, schema, table, since):
            text = wire.dumps(row)
            if text in seen:
                continue
            seen.add(text)
            line: dict[str, Any] = {"table": table, "archived_at": archived_at, "row": row}
            out.write(wire.dumps(line) + "\n")
            written += 1
    return written
