"""Register the builds of one application with Materialize and with the dataflow.

    install    the views, the first build and its activation
    deploy     another build, which nobody runs yet
    activate   the switch, in one row

The runtime follows all three through its subscription. An activation is an edit with a timestamp, like the edit
of an order. builds.ddp explains what it does to the work at hand.

An engine on a DDIR runtime of Materialize has no connection to SQL. The runtime reads the views and tables itself,
and makes the tables of the results once it knows the program. So the installation has two halves:

    install(durable=True)    the tables that people and deployments write
    create_runtime           a DDIR runtime that reads them and the views of the application
    CREATE CONTAINER         runs the engine, which hands its program to the runtime
    publish                  the public views over the results
"""

import time
from collections.abc import Iterable
from typing import LiteralString, cast

import psycopg
from psycopg import sql

from mz_workflows_contracts.protocol.session import ProtocolError

from .host import OUTPUTS
from .install import adapter, relation
from .registration import genuine
from .registry import Deployed, driver, load
from .server import ROOT
from .sources import layout, sources
from .upgrade import conflicts, orphans

# What people wrote to mw.settlements, as the engine takes it. The action is in the results of the engine. A DDIR
# runtime cannot read its own results through its input, so there the engine finds the action itself.
FINDINGS = """
    CREATE VIEW findings AS
    SELECT 'by_hand' AS channel, action AS source, operation AS k,
           coalesce(receipt::text, refusal, 'it did not happen') AS payload,
           (receipt IS NOT NULL)::int::bigint AS n, (target IS NULL)::int::bigint AS p
    FROM settlements JOIN unknown_outcomes USING (operation)
"""


def _script(conn: psycopg.Connection, name: str):
    for statement in (ROOT / name).read_text(encoding="utf-8").split(";"):
        if statement.strip():
            conn.execute(cast(LiteralString, statement))


def _autocommit(conn: psycopg.Connection):
    if not conn.autocommit:
        raise ValueError("installation requires autocommit")


def prepare(conn: psycopg.Connection):
    """Create the schema mw with the relations that the runtime publishes.

    install does this on its own. Call it first only if a view of the application reads one of these
    relations, and create that view in between.
    """
    _autocommit(conn)
    conn.execute("CREATE SCHEMA mw")
    conn.execute("SET search_path=mw")
    for script in ("deployment.sql", "mirror.sql", "bridge.sql", "introspection.sql", "capacity.sql"):
        _script(conn, script)
    conn.execute(FINDINGS)


def install(conn: psycopg.Connection, artifact: bytes, *, durable: bool = False):
    """Install an encoded application in a database that has its views.

    durable is for an engine on a DDIR runtime, see create_runtime. No view of the application can read the results
    then, because the runtime would have to exist before its own input.
    """
    deployed = load(artifact)
    if not any(map(driver, deployed.functions.values())):
        raise ValueError("expected a workflow")
    _autocommit(conn)
    prepared = conn.execute("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'mw'").fetchall()
    if durable:
        if prepared:
            raise ValueError("the schema mw exists. A durable installation starts without it, and without prepare")
        conn.execute("CREATE SCHEMA mw")
        conn.execute("SET search_path=mw")
        _script(conn, "deployment.sql")
    else:
        if not prepared:
            prepare(conn)
        conn.execute("SET search_path=mw")
        # A missing application view fails here, before any row is written. The same call then works once
        # the view exists. A second installation fails here too.
        conn.execute(adapter(deployed))
        _script(conn, "inputs.sql")
        conn.execute("CREATE VIEW source_events AS SELECT * FROM source_rows")
        conn.execute("CREATE INDEX input_idx ON source_events (source,k)")
    _register(conn, deployed)
    conn.execute("INSERT INTO activations VALUES (0,%s)", (deployed.fingerprint,))


def create_runtime(conn: psycopg.Connection, artifact: bytes, name: str, size: str):
    """Create the DDIR runtime for the engine of a durable installation.

    It reads every view that the application declares, so each must be a materialized view or a table. Another view or
    another column needs another runtime, which starts from nothing.
    """
    _autocommit(conn)
    inputs = sql.SQL(", ").join(
        sql.SQL("{} FROM {}").format(sql.Identifier(label), relation(source.relation))
        for label, source in sources(load(artifact)).items()
    )
    [(database,)] = conn.execute("SELECT current_database()").fetchall()
    conn.execute(
        sql.SQL("CREATE DDIR RUNTIME {} (SIZE {}) INPUTS ({}) OUTPUT DATABASE {}").format(
            relation(name), sql.Literal(size), inputs, sql.Identifier(database)
        )
    )


def publish(conn: psycopg.Connection, *, patience: float = 0):
    """Create the public views over the results of a DDIR runtime, whose tables are in this database.

    The tables appear once the engine has started for the first time. patience says how many seconds to wait.
    """
    _autocommit(conn)
    end = time.monotonic() + patience
    query = """
        SELECT s.name, t.name FROM mz_catalog.mz_objects t JOIN mz_catalog.mz_schemas s ON s.id = t.schema_id
        JOIN mz_catalog.mz_databases d ON d.id = s.database_id WHERE d.name = current_database()
    """
    expected = {(schema, name) for schema, tables in OUTPUTS.items() for name in tables}
    while missing := expected - set(conn.execute(query).fetchall()):
        if time.monotonic() >= end:
            names = ", ".join(".".join(table) for table in sorted(missing))
            raise DeployError([f"these tables do not exist: {names}. Has the engine started?"])
        time.sleep(0.5)
    conn.execute("SET search_path=mw")
    for script in ("runtime.sql", "bridge.sql", "runtime_introspection.sql", "capacity.sql"):
        _script(conn, script)


def _register(conn: psycopg.Connection, deployed: Deployed):
    """Say what this build declares. The build itself goes last, so seeing it means that the rest is there."""
    app, build = deployed.specification, deployed.fingerprint
    # A deployment that was interrupted starts again from nothing.
    for table in ("build_pools", "build_counters", "live_fields", "page_fields"):
        conn.execute(f"DELETE FROM {table} WHERE fingerprint = %s", (build,))
    for pool in app.pools:
        limit = pool.fixed if pool.HasField("fixed") else pool.live.fixed if pool.live.HasField("fixed") else None
        row = build, pool.name, limit, bool(pool.live.price_field)
        conn.execute("INSERT INTO build_pools VALUES (%s,%s,%s,%s)", row)
    for counter in app.counters:
        conn.execute("INSERT INTO build_counters VALUES (%s,%s)", (build, counter.name))
    for view in app.views:
        for field in view.live_fields:
            conn.execute("INSERT INTO live_fields VALUES (%s,%s,%s)", (build, view.name, field))
    for fn in app.functions:
        if fn.decision.HasField("page"):
            page = fn.decision.page
            row = build, fn.name, fn.decision.over, page.items, page.key
            conn.execute("INSERT INTO page_fields VALUES (%s,%s,%s,%s,%s)", row)
    conn.execute("INSERT INTO deployment VALUES (%s,%s)", (deployed.artifact, build))


class DeployError(RuntimeError):
    """This build cannot take over. The message lists every reason."""

    def __init__(self, reasons: Iterable[str]):
        super().__init__("\n".join(reasons))


def builds(conn: psycopg.Connection) -> tuple[dict[str, Deployed], str]:
    """Every build of this database in no particular order, and the one that is active."""
    known = {row[0]: load(row[1]) for row in conn.execute("SELECT fingerprint, artifact FROM mw.deployment")}
    rows = conn.execute("SELECT fingerprint FROM mw.installed").fetchall()
    if len(rows) != 1:
        raise DeployError(["no application is installed in this database"])
    return known, rows[0][0]


def deploy(conn: psycopg.Connection, artifact: bytes) -> str:
    """Add a build, and return its fingerprint. Nothing changes until somebody activates it."""
    new = load(artifact)
    if not any(map(driver, new.functions.values())):
        raise ValueError("expected a workflow")
    _autocommit(conn)
    conn.execute("SET search_path=mw")
    known, _ = builds(conn)
    if new.fingerprint not in known:
        reasons = conflicts(known.values(), new)
        # Only an engine without a DDIR runtime writes its results to this table.
        durable = not conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = 'mw' AND table_name = 'mirror'"
        ).fetchall()
        if durable and any(layout(new) != layout(build) for build in known.values()):
            reasons.append(
                "the DDIR runtime reads other views or columns than this build declares, so create a new one"
            )
        if reasons:
            raise DeployError(reasons)
        _register(conn, new)
    return new.fingerprint


def activate(conn: psycopg.Connection, fingerprint: str, *, force: bool = False):
    """Let another build take over, a newer or an older one.

    This refuses if the build has no worker, because it could do nothing and the old one would not be allowed to.
    It also refuses to leave open operations without the code that can end them. force skips both checks.

    A build that would misread what another one left behind is refused in any case. deploy has compared it only
    with the builds from before. An action that a later build no longer sends again cannot become idempotent
    once more, and two builds that were deployed at the same moment have not seen each other.
    """
    _autocommit(conn)
    conn.execute("SET search_path=mw")
    known, active = builds(conn)
    if fingerprint not in known:
        raise DeployError([f"no build {fingerprint} is deployed here"])
    if fingerprint == active:
        return
    if reasons := conflicts(known.values(), known[fingerprint]):
        raise DeployError(reasons)
    if not force:
        try:
            reasons, workers = orphans(conn, known[active], known[fingerprint]), connected(conn, fingerprint)
        except psycopg.errors.UndefinedTable as error:
            raise DeployError(["the results are not published here, so run mz-workflows publish first"]) from error
        if reasons:
            raise DeployError(reasons)
        if not workers:
            raise DeployError([f"no worker of build {fingerprint} is connected"])
    conn.execute("INSERT INTO activations SELECT max(n) + 1, %s::text FROM activations", (fingerprint,))


def connected(conn: psycopg.Connection, fingerprint: str) -> int:
    """How many workers of this build the runtime has."""
    rows = conn.execute("SELECT workers FROM mw.builds WHERE fingerprint = %s", (fingerprint,)).fetchall()
    return rows[0][0] if rows else 0


async def installed(db: psycopg.AsyncConnection) -> list[Deployed]:
    """Read every build of this database, and check that it is the one that was deployed."""
    if not await (await db.execute("SELECT 1 FROM mw.installed")).fetchall():
        raise ProtocolError("no application is installed in this database")
    rows = await (await db.execute("SELECT fingerprint, artifact FROM mw.deployment")).fetchall()
    return [genuine(fingerprint, artifact) for fingerprint, artifact in rows]
