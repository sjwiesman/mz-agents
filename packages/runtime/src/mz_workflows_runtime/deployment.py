"""Register the builds of one application with Materialize and with the dataflow.

    install    the views, the first build and its activation
    deploy     another build, which nobody runs yet
    activate   the switch, in one row

The runtime follows all three through its subscription. An activation is an edit with a timestamp, like the edit
of an order. builds.ddp explains what it does to the work at hand.
"""

from collections.abc import Iterable
from typing import LiteralString, cast

import psycopg

from mz_workflows_contracts.protocol.session import ProtocolError

from .install import adapter
from .registration import genuine
from .registry import Deployed, driver, load
from .server import ROOT
from .upgrade import conflicts, orphans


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
    _script(conn, "bridge.sql")
    _script(conn, "introspection.sql")


def install(conn: psycopg.Connection, artifact: bytes):
    """Install an encoded application in a database that has its views."""
    deployed = load(artifact)
    if not any(map(driver, deployed.functions.values())):
        raise ValueError("expected a workflow")
    _autocommit(conn)
    if not conn.execute("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'mw'").fetchall():
        prepare(conn)
    conn.execute("SET search_path=mw")
    # A missing application view fails here, before any row is written. The same call then works once
    # the view exists. A second installation fails here too.
    conn.execute(adapter(deployed))
    _script(conn, "inputs.sql")
    conn.execute("CREATE INDEX input_idx ON source_events (source,k)")
    _register(conn, deployed)
    conn.execute("INSERT INTO activations VALUES (0,%s)", (deployed.fingerprint,))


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
        if reasons := conflicts(known.values(), new):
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
        if reasons := orphans(conn, known[active], known[fingerprint]):
            raise DeployError(reasons)
        if not connected(conn, fingerprint):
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
