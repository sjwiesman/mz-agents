"""Install into an empty mw schema in an application database."""

from pathlib import Path
from typing import LiteralString, cast

import psycopg
from psycopg import sql

from mz_workflows.sdk.app import App
from tests.reference.actions import Retry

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


def ddl(app: App) -> list[sql.SQL | sql.Composed]:
    projection = adapter(app)
    statements: list[sql.SQL | sql.Composed] = [sql.SQL("CREATE SCHEMA mw"), sql.SQL("SET search_path = mw")]
    for script in (
        "00_certification.sql",
        "01_facts.sql",
        "01_observations.sql",
        "02_effects.sql",
        "02_graph.sql",
        "03_admission.sql",
        "04_providers.sql",
        "05_retention.sql",
    ):
        if script == "02_graph.sql":
            statements.append(projection)
        for statement in (SQL / script).read_text().split(";"):
            if statement.strip():
                statements.append(sql.SQL(cast(LiteralString, statement)))
    return statements


def policies(app: App):
    retries = getattr(app, "retries", {})
    for a in app.actions.values():
        for kind in ("commit", "maintain"):
            if any(f.allows(a, kind) for f in app.functions.values()):
                yield (kind, a.name, None, None, *vars(retries.get(a, Retry(timeout_ms=a.timeout_ms))).values())
    for o in app.observables.values():
        yield ("observe", o.name, o.ttl_ms, 60_000, *vars(retries.get(o, Retry(timeout_ms=o.timeout_ms))).values())


def install(conn: psycopg.Connection, app: App) -> None:
    if not conn.autocommit:
        raise ValueError("installation requires autocommit")
    drivers = [(fn.name, fn.driver.name) for fn in app.functions.values() if fn.driver]
    if not drivers:
        raise ValueError("at least one workflow is required")
    for statement in ddl(app):
        conn.execute(statement)
    with conn.transaction():
        for policy in policies(app):
            conn.execute("INSERT INTO policies VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", policy)
        for limit in app.limits():
            conn.execute("INSERT INTO budget_limits VALUES (%s,%s,%s)", limit)
        for name, source in drivers:
            conn.execute("INSERT INTO workflows VALUES (%s,%s)", (name, source))
        conn.execute("INSERT INTO deployment VALUES (%s)", (app.manifest,))
