"""Register one application artifact with Materialize and the private DDIR server."""

from collections.abc import Iterator
from typing import LiteralString, cast

import psycopg

from mz_workflows_contracts import application_id
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.values import digest

from .codec import Change, Update
from .install import adapter
from .registry import Deployed, driver, load
from .rules import UNIT, account, fact
from .server import ROOT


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
    app = deployed.specification
    for pool in app.pools:
        limit = pool.fixed if pool.HasField("fixed") else pool.live.fixed if pool.live.HasField("fixed") else None
        conn.execute("INSERT INTO pools VALUES (%s,%s,%s)", (pool.name, limit, bool(pool.live.price_field)))
    for counter in app.counters:
        conn.execute("INSERT INTO counters VALUES (%s)", (counter.name,))
    for view in app.views:
        for field in view.live_fields:
            conn.execute("INSERT INTO live_fields VALUES (%s,%s)", (view.name, field))
    for fn in app.functions:
        if fn.decision.HasField("page"):
            page = fn.decision.page
            conn.execute(
                "INSERT INTO page_fields VALUES (%s,%s,%s,%s)", (fn.name, fn.decision.over, page.items, page.key)
            )
    # Application views feed one subscription. This row goes last, so seeing it also means that
    # everything above is available.
    conn.execute("INSERT INTO deployment VALUES (%s,%s)", (artifact, deployed.fingerprint))


async def installed(db: psycopg.AsyncConnection) -> Deployed:
    """Read the application of this database, and check that it is the one that was installed."""
    rows = await (await db.execute("SELECT artifact, fingerprint FROM mw.deployment")).fetchall()
    if len(rows) != 1:
        raise ProtocolError("expected one installed application")
    [(artifact, fingerprint)] = rows
    if application_id(artifact) != fingerprint:
        raise ProtocolError("the installed application does not match its fingerprint")
    return load(artifact)


def registration(deployed: Deployed, session: str, timeout: float) -> Iterator[Change]:
    """Persistent inputs installed at the timestamp of the first closed snapshot.

    The nonce tells a refusal by a rule from the refusals of a provider. It differs between sessions.
    """
    app = deployed.specification
    for fn in app.functions:
        if over := driver(fn):
            yield "bindings", Update(over, (fn.name, "@" + fn.name))
        if any(deployed.actions[name].HasField("inverse") for name in fn.commit):
            yield "sagas", Update(fn.name)
    for action in app.actions:
        local = deployed.local(action)
        if local:
            yield "local_names", Update(action.name)
        if action.HasField("inverse"):
            yield "inverses", Update(action.name, (action.inverse.action, "null"))
        if action.provider.lookup_ms:
            yield "lookups", Update(action.name, action.provider.lookup_ms)
        if deployed.resendable(action.name):
            yield "resends", Update(action.name)
        yield "capabilities", Update((0, action.name), (int(local or action.provider.update), -1))
    for obs in app.observables:
        yield "capabilities", Update((1, obs.name), (0, obs.ttl_ms or -1))
    for name, lease in sorted(deployed.leases(timeout).items()):
        yield "leases", Update(name, lease)
    yield "constants", Update(UNIT, 1)
    for source in sorted(deployed.tracked):
        yield "tracked", Update(source)
    for pool in app.pools:
        live = pool.live
        for measure, field in (("limit", live.field), ("price", live.price_field)):
            if field:
                prefixes = account(pool.name, ""), fact(live.view, field, "")
                yield "pools", Update(live.view, (measure, *prefixes))
        if pool.sampled_by:
            yield "sample_sources", Update(pool.name, pool.sampled_by)
    for fn in app.functions:
        if fn.HasField("decision"):
            yield "final_names", Update(fn.name)
            if fn.decision.HasField("page"):
                yield "pages", Update(fn.name, fn.decision.page.limit)
    if app.actions:
        yield "nonce", Update((), (digest("nonce", session)[:32], "a rule failed: "))
