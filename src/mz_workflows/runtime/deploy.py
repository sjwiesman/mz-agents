"""Deploying the engine into a Materialize schema.

`deploy` is idempotent and keeps state: it creates missing tables, records the
manifests and the deployed set, then drops and recreates every view in the engine
schema. Any SUBSCRIBE on an engine view ends when its view is dropped, so a
runtime must restart its loops after a deploy.

The deployed set is the manifests whose workers a runtime accepts. A runtime reads
it at start and builds its registry, its engine SQL and its maintenance from it.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import timedelta

import psycopg
from psycopg import sql

from mz_workflows.protocol import Manifest, manifest_hash
from mz_workflows.runtime.registry import Deployed
from mz_workflows.runtime.schema import DEFAULT_RETENTION, EngineSchema, SchemaError, tables_sql
from mz_workflows.runtime.sqltext import ident, statements

DEFAULT_SCHEMA = "agents"  # "mz_" schema prefixes are reserved

# The format of the engine's tables. A change to what the tables hold, or to how a row is read, that this
# code cannot read in an engine deployed before it takes the next number. An engine deployed before the
# format was recorded is format 1.
ENGINE_FORMAT = 2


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


def _stored(conn: psycopg.Connection) -> list[Deployed]:
    """The manifests of the newest deployed set, oldest first, read from the tables."""
    row = conn.execute("SELECT hashes::text FROM deployed_sets ORDER BY at DESC, hashes::text DESC LIMIT 1").fetchone()
    if row is None:
        return []
    hashes = json.loads(row[0])
    rows = conn.execute(
        "SELECT DISTINCT ON (hash) hash, manifest, at::text FROM deployed_manifests WHERE hash = ANY(%s::text[]) "
        "ORDER BY hash, at",
        [hashes],
    ).fetchall()
    found = [Deployed(Manifest.model_validate_json(m), h, int(at)) for h, m, at in rows]
    return sorted(found, key=lambda d: (d.at, d.manifest.code_version))


def _format(conn: psycopg.Connection, schema: str) -> int | None:
    """The format the tables in `schema` record, 1 for an engine deployed before formats were recorded, or
    None for an engine with nothing deployed."""
    s = sql.Identifier(schema)
    try:
        row = conn.execute(sql.SQL("SELECT max(format) FROM {}.engine_format").format(s)).fetchone()
    except psycopg.errors.UndefinedTable:
        row = None
    if row is not None and row[0] is not None:
        return int(row[0])
    return 1 if conn.execute(sql.SQL("SELECT 1 FROM {}.deployed_sets LIMIT 1").format(s)).fetchone() else None


def check_format(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> None:
    """Raises EngineFormatError when the engine in `schema` has tables in another format than this code's,
    and lets UndefinedTable propagate when no engine is deployed there."""
    found = _format(conn, schema)
    if found is not None and found != ENGINE_FORMAT:
        raise EngineFormatError(schema, found)


def deployed(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> list[Deployed]:
    """The deployed set of the engine in `schema`, oldest first. Raises NotDeployed when no engine is
    deployed there, and EngineFormatError when its tables are in another format than this code's. `conn`
    must be in autocommit mode, and is left with `search_path` set to `schema`."""
    use_schema(conn, schema)
    try:
        check_format(conn, schema)
        return _stored(conn)
    except psycopg.errors.UndefinedTable:
        raise NotDeployed(f"no engine is deployed in schema {schema}: run `mz-workflows deploy` first") from None


class NotDeployed(RuntimeError):
    """The schema holds no engine."""


class EngineFormatError(RuntimeError):
    """The engine's tables are in a format this code does not read."""

    def __init__(self, schema: str, found: int) -> None:
        self.schema, self.found = schema, found
        super().__init__(
            f"the engine in schema {schema} has tables in format {found}, and this code reads format "
            f"{ENGINE_FORMAT}: export what you need to keep (`mz-workflows export`, with code of format {found}), "
            f"then `mz-workflows reset` and deploy again"
        )


class RetireRefused(RuntimeError):
    """A code version is still in use. `uses` counts what names it, by kind: rollout, case, effect, call."""

    def __init__(self, code_version: str, uses: dict[str, int]) -> None:
        self.code_version = code_version
        self.uses = uses
        counts = ", ".join(f"{n} {what}{'s' if n != 1 else ''}" for what, n in sorted(uses.items()))
        super().__init__(f"code version {code_version} is in use by {counts}; `retire --force` removes it anyway")


def _install(conn: psycopg.Connection, schema: str, prior: list[Deployed], now: list[Deployed]) -> EngineSchema:
    """Records `now` as the deployed set and recreates the views from it. Raises SchemaError before
    anything is written when the manifests cannot be deployed together."""
    engine = EngineSchema.from_manifests([d.manifest for d in now])
    now_row = conn.execute("SELECT mz_now()::text").fetchone()
    assert now_row is not None
    at = int(now_row[0])
    last = conn.execute("SELECT max(at)::text FROM deployed_sets").fetchone()
    if last is not None and last[0] is not None:
        at = max(at, int(last[0]) + 1)
    known = {r[0] for r in conn.execute("SELECT hash FROM deployed_manifests").fetchall()}
    for d in now:
        if d.hash not in known:
            conn.execute(
                "INSERT INTO deployed_manifests (hash, code_version, manifest, at) "
                "VALUES (%s, %s, %s, %s::text::mz_timestamp)",
                [d.hash, d.manifest.code_version, d.manifest.model_dump_json(by_alias=True), str(at)],
            )
    if _format(conn, schema) is None:
        conn.execute(
            "INSERT INTO engine_format (format, at) VALUES (%s, %s::text::mz_timestamp)", [ENGINE_FORMAT, str(at)]
        )
    if {d.hash for d in prior} != {d.hash for d in now} or last is None or last[0] is None:
        conn.execute(
            "INSERT INTO deployed_sets (hashes, at) VALUES (%s::jsonb, %s::text::mz_timestamp)",
            [json.dumps(sorted(d.hash for d in now)), str(at)],
        )
    for view in engine_views(conn, schema):
        conn.execute(f"DROP VIEW IF EXISTS {ident(schema)}.{ident(view)} CASCADE")
    _execute_all(conn, engine.views_sql())
    return engine


def deploy(
    conn: psycopg.Connection,
    manifests: Sequence[Manifest],
    schema: str = DEFAULT_SCHEMA,
    *,
    replace: bool = False,
) -> EngineSchema:
    """Creates or updates the engine in `schema`, keeping table contents, and returns its schema.

    The deployed set becomes the current set plus `manifests`, a manifest taking the place of the one
    deployed for its code version. With `replace` it becomes exactly `manifests`. Raises SchemaError,
    writing nothing, when the set's manifests cannot be deployed together, and EngineFormatError when the
    engine's tables are in another format than this code's. `conn` must be in autocommit
    mode, and is left with `search_path` set to `schema`."""
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(schema)}")
    use_schema(conn, schema)
    _execute_all(conn, tables_sql())
    check_format(conn, schema)
    prior = _stored(conn)
    given = {m.code_version: m for m in manifests}
    if len(given) != len(manifests):
        raise SchemaError("two manifests of one deploy have the same code version")
    kept = [] if replace else [d for d in prior if d.manifest.code_version not in given]
    by_hash = {d.hash: d for d in prior}
    new = [by_hash.get(h) or Deployed(m, h, 1 << 62) for m in given.values() for h in [manifest_hash(m)]]
    return _install(conn, schema, prior, sorted(kept + new, key=lambda d: (d.at, d.manifest.code_version)))


def retire(
    conn: psycopg.Connection, code_version: str, schema: str = DEFAULT_SCHEMA, *, force: bool = False
) -> dict[str, int]:
    """Removes `code_version` from the deployed set and returns what still named it, counted by kind.

    Raises RetireRefused, changing nothing, while a rollout names the version live or canary, an unsealed
    case is assigned to it, or an effect in flight or an open call recorded it. With `force` it is removed
    anyway and nothing is undone: its cases park, and what they maintain stays held. Raises LookupError
    when the version is not deployed. `conn` must be in autocommit mode."""
    prior = deployed(conn, schema)
    if all(d.manifest.code_version != code_version for d in prior):
        raise LookupError(f"code version {code_version} is not deployed")
    rows = conn.execute(
        "SELECT what, count(DISTINCT ref) FROM version_uses WHERE code_version = %s GROUP BY what", [code_version]
    ).fetchall()
    uses = {what: int(n) for what, n in rows}
    if uses and not force:
        raise RetireRefused(code_version, uses)
    _install(conn, schema, prior, [d for d in prior if d.manifest.code_version != code_version])
    return uses


def maintain(
    conn: psycopg.Connection,
    schema: str = DEFAULT_SCHEMA,
    retention: timedelta = DEFAULT_RETENTION,
) -> None:
    """Runs the maintenance once, archiving the settled cases sealed over `retention` ago or whose retained
    result expired. The engine SQL comes from the deployed set.
    `conn` must be in autocommit mode, and is left with `search_path` set to `schema`."""
    engine = EngineSchema.from_manifests([d.manifest for d in deployed(conn, schema)])
    _execute_all(conn, engine.maintenance_sql(retention))


def reset(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> None:
    """Drops the engine schema and everything in it, state included."""
    conn.execute(f"DROP SCHEMA IF EXISTS {ident(schema)} CASCADE")
