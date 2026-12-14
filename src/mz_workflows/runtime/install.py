"""Install into an empty mw schema in an application database."""

from pathlib import Path
from typing import LiteralString, cast

import psycopg
from psycopg import sql

from mz_workflows.sdk.app import DEFAULT_COOLDOWN_MS, App
from mz_workflows.sdk.policy import Retry

SQL = Path(__file__).with_name("sql")


def relation(name: str) -> sql.Identifier:
    parts = name.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError("use schema.relation")
    return sql.Identifier(*parts)


def adapter(app: App) -> sql.Composed:
    arms = []
    for v in app.views.values():
        source = sql.Literal(v.name)
        fields = sql.SQL(",").join(
            sql.SQL("{},{}").format(sql.Literal(k), sql.Identifier(k)) for k in v.model.model_fields
        )
        arms.append(
            sql.SQL("SELECT {}::text AS source, {}::text AS k, jsonb_build_object({})::text AS payload FROM {}").format(
                source, sql.Identifier(v.key), fields, relation(v.name)
            )
        )
        if v.readiness:
            arms.append(
                sql.SQL(
                    "SELECT {}::text,NULL::text,'blocked'::text FROM {} "
                    "HAVING count(*) <> 1 OR bool_and(ready) IS NOT TRUE"
                ).format(source, relation(v.readiness))
            )
    if not arms:
        raise ValueError("at least one input is required")
    return sql.SQL("CREATE VIEW input_rows AS ") + sql.SQL(" UNION ALL ").join(arms)


SCRIPTS = ("prefix.sql", "cycle.sql", "nodes.sql", "graph.sql", "requests.sql", "history.sql")


def statements(script: str):
    for statement in (SQL / script).read_text().split(";"):
        if statement.strip():
            yield sql.SQL(cast(LiteralString, statement))


def bootstrap(conn: psycopg.Connection) -> None:
    """Install the shared log before any application projections over it."""
    conn.execute("CREATE SCHEMA mw")
    conn.execute("SET search_path = mw")
    for statement in statements("prefix.sql"):
        conn.execute(statement)


def ddl(app: App) -> list[sql.SQL | sql.Composed]:
    return [adapter(app), *(statement for script in SCRIPTS[1:] for statement in statements(script))]


def install(conn: psycopg.Connection, app: App) -> None:
    if not conn.autocommit:
        raise ValueError("installation requires autocommit")
    for provider in (*app.actions.values(), *app.observables.values()):
        retry = provider.retry
        if retry != Retry(timeout_ms=retry.timeout_ms):
            raise ValueError(f"{provider.name} requires a single definitive provider attempt")
    if any(o.cooldown_ms != DEFAULT_COOLDOWN_MS for o in app.observables.values()):
        raise ValueError("observation cooldown requires retry support")
    drivers = [(fn.name, fn.driver.name) for fn in app.functions.values() if fn.driver]
    if not drivers:
        raise ValueError("at least one workflow is required")
    if not conn.execute("SHOW SCHEMAS LIKE 'mw'").fetchone():
        bootstrap(conn)
    conn.execute("SET search_path = mw")
    for statement in ddl(app):
        conn.execute(statement)
    with conn.transaction():
        for limit in app.limits():
            conn.execute("INSERT INTO limits VALUES (%s,%s,%s)", limit)
        for q in app.observables.values():
            conn.execute("INSERT INTO observation_limits VALUES (%s,%s)", (q.name, q.ttl_ms))
        for name, source in drivers:
            conn.execute("INSERT INTO drivers VALUES (%s,%s)", (name, source))
        conn.execute("INSERT INTO deployment VALUES (%s)", (app.manifest,))
