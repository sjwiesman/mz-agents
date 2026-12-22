"""Register one manifest with Materialize and the private DDIR server."""

from collections.abc import Callable, Iterator
from typing import LiteralString, cast
from uuid import uuid4

import psycopg

from mz_workflows.runtime.install import adapter
from mz_workflows.sdk.app import App
from mz_workflows.sdk.rules import UNIT

from .codec import Change, Update
from .server import ROOT


def validate(app: App):
    if not any(fn.driver for fn in app.functions.values()):
        raise ValueError("expected a workflow")


def install(conn: psycopg.Connection, app: App, *, setup: Callable[[psycopg.Connection], None] | None = None):
    validate(app)
    if not conn.autocommit:
        raise ValueError("installation requires autocommit")
    conn.execute("CREATE SCHEMA mw")
    conn.execute("SET search_path=mw")
    for statement in (ROOT / "bridge.sql").read_text().split(";"):
        if statement.strip():
            conn.execute(cast(LiteralString, statement))
    for c in app.capacities.values():
        conn.execute("INSERT INTO registrations VALUES (%s,%s,%s,%s)", (c.prefix, c.over.name, c.limit, c.price))
    for view in app.views.values():
        for field in view.fields:
            conn.execute("INSERT INTO live_fields VALUES (%s,%s)", (view.name, field))
    if setup:
        setup(conn)
        conn.execute("SET search_path=mw")
    # Application views feed one subscription. Install the manifest last so seeing the
    # deployment marker also means those views are available.
    conn.execute(adapter(app))
    for statement in (ROOT / "inputs.sql").read_text().split(";"):
        if statement.strip():
            conn.execute(cast(LiteralString, statement))
    for fn, items, member, _ in app.finalizers():
        if items is not None:
            driver = app.functions[fn].driver
            assert driver
            conn.execute("INSERT INTO page_fields VALUES (%s,%s,%s,%s)", (fn, driver.name, items, member))
    conn.execute("CREATE INDEX input_idx ON source_events (source,k)")
    conn.execute("INSERT INTO deployment VALUES (%s)", (app.manifest,))


def registration(app: App) -> Iterator[Change]:
    """Persistent inputs installed at the timestamp of the first closed snapshot."""
    for fn in app.functions.values():
        if fn.driver:
            yield "bindings", Update(fn.driver.name, (fn.name, fn.source))
        if fn.compensating:
            yield "sagas", Update(fn.name)
    for action in app.actions.values():
        if action.local:
            yield "local_names", Update(action.name)
        if action.inverse_of:
            yield "inverses", Update(action.name, (action.inverse_of.name, "null"))
        yield "capabilities", Update((0, action.name), (int(action.local or action.updater is not None), -1))
    for obs in app.observables.values():
        yield "capabilities", Update((1, obs.name), (0, obs.ttl_ms or -1))
    yield "constants", Update(UNIT, 1)
    for source in app.guarded_sources() | {c.over.name for c in app.capacities.values()}:
        yield "tracked", Update(source)
    for prefix, capacity in app.capacities.items():
        yield "capacities", Update(prefix, capacity.over.name)
        if capacity.limit is None:
            yield "sample_sources", Update(prefix, capacity.over.name)
    for name, items, _, limit in app.finalizers():
        yield "final_names", Update(name)
        if items is not None:
            yield "pages", Update(name, limit)
    if app.capacities:
        yield "nonce", Update((), (uuid4().hex, "insufficient capacity"))
