"""Deploying the engine into a Materialize schema.

`deploy` is idempotent and keeps state: it creates missing tables, then drops and
recreates every view in the engine schema. Any SUBSCRIBE on an engine view ends
when its view is dropped, so a runtime must restart its loops after a deploy.
"""

from __future__ import annotations

from datetime import timedelta

import psycopg

from mz_agents.runtime.db import READ_AT_SQL
from mz_agents.runtime.schema import DEFAULT_RETENTION, EngineSchema
from mz_agents.runtime.sqltext import ident, statements

DEFAULT_SCHEMA = "agents"  # "mz_" schema prefixes are reserved


def _execute_all(conn: psycopg.Connection, sql: str) -> None:
    """Runs each statement of `sql`. Raises RuntimeError naming the failing statement."""
    for stmt in statements(sql):
        try:
            conn.execute(stmt)
        except psycopg.Error as e:
            raise RuntimeError(f"{e}\n--- while executing:\n{stmt[:800]}") from e


def use_schema(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> None:
    """Points unqualified names at the engine schema."""
    conn.execute(f"SET search_path = {ident(schema)}")


def engine_views(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> list[str]:
    """Names of the views and materialized views in `schema` of the current database, sorted."""
    rows = conn.execute(
        """
        SELECT o.name
        FROM mz_catalog.mz_objects o
        JOIN mz_catalog.mz_schemas s ON o.schema_id = s.id
        JOIN mz_catalog.mz_databases d ON s.database_id = d.id
        WHERE s.name = %s AND d.name = current_database() AND o.type IN ('view', 'materialized-view')
        ORDER BY o.name
        """,
        [schema],
    ).fetchall()
    return [r[0] for r in rows]


def deploy(conn: psycopg.Connection, engine: EngineSchema, schema: str = DEFAULT_SCHEMA) -> None:
    """Creates or updates the engine in `schema`, keeping table contents. `conn` must be in autocommit mode,
    and is left with `search_path` set to `schema`."""
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(schema)}")
    use_schema(conn, schema)
    _execute_all(conn, engine.tables_sql())
    for view in engine_views(conn, schema):
        conn.execute(f"DROP VIEW IF EXISTS {ident(schema)}.{ident(view)} CASCADE")
    _execute_all(conn, engine.views_sql())


def maintain(
    conn: psycopg.Connection,
    engine: EngineSchema,
    schema: str = DEFAULT_SCHEMA,
    retention: timedelta = DEFAULT_RETENTION,
) -> None:
    """Runs the maintenance once, archiving the settled cases sealed over `retention` ago or whose retained
    result expired.
    `conn` must be in autocommit mode, and is left with `search_path` set to `schema`."""
    use_schema(conn, schema)
    (at,) = conn.execute(READ_AT_SQL).fetchone()
    for stmt, params in engine.maintenance_statements(int(at), retention):
        try:
            conn.execute(stmt, params)
        except psycopg.Error as e:
            raise RuntimeError(f"{e}\n--- while executing:\n{stmt[:800]}") from e


def reset(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> None:
    """Drops the engine schema and everything in it, state included."""
    conn.execute(f"DROP SCHEMA IF EXISTS {ident(schema)} CASCADE")
