"""Closed application inputs in, append-only public answers out."""

from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from dataclasses import dataclass
from itertools import batched
from typing import LiteralString, NamedTuple, cast

import psycopg
from psycopg import AsyncConnection, sql
from pydantic import TypeAdapter

from mz_workflows.runtime.install import adapter
from mz_workflows.sdk.app import App

from .admission import Review
from .codec import Update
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


@dataclass
class Cut:
    time: int
    rows: list[tuple[str, Update]]


async def cuts(stream: AsyncIterator[tuple]) -> AsyncGenerator[Cut]:
    """A frontier F closes every native timestamp strictly less than F."""
    pending = defaultdict(list)
    snapshot = None
    upper = 0
    async for stamp, progress, diff, channel, source, key, payload, label, n, p in stream:
        t = int(stamp)
        if t < upper:
            raise ValueError("subscription crossed its closed frontier")
        if not progress:
            # The adapter emits a marker even when all views are empty. Until its timestamp is
            # closed, an empty stream cannot certify that every key is absent.
            if source == "":
                snapshot = t
            elif key is None:
                # A null key signals a source-wide readiness failure. Ignoring it would
                # turn unavailable data into apparent absence.
                pending[t].append(("blocked_sources", Update(source, (), int(diff))))
            else:
                match channel:
                    case "rows":
                        value = payload
                    case "limits" | "members":
                        value = (payload, n, p)
                    case "labels":
                        value = (label, payload)
                    case _:
                        raise ValueError("unknown input channel")
                pending[t].append((channel, Update((source, key), value, int(diff))))
            continue
        if t == upper:
            continue
        upper = t
        if snapshot is None or t <= snapshot:
            continue
        # Close through the frontier even on an idle input. If the last
        # millisecond has rows, that cut already conveys the progress.
        pending.setdefault(t - 1, [])
        # Keep distinct timestamps in order. Collapsing them could hide a temporary withdrawal
        # or the first review that resolved a pending decision.
        for closed in sorted(k for k in pending if k < t):
            yield Cut(closed, pending.pop(closed))
    raise ConnectionError("input subscription ended")


class Binding(NamedTuple):
    id: str
    start: int
    body: tuple[tuple[str, str], Review]
    value: str
    status: str
    proof: str
    end: int


BINDING = TypeAdapter(Binding)
BALANCE = TypeAdapter(tuple[int, int, int, int])


async def publish(db: AsyncConnection, epoch: int, changes: dict[str, list[Update]]):
    """Coalesce a replacement and its retraction into one version per key."""
    batch = {}
    for kind, rows in changes.items():
        for row in rows:
            if row.time != epoch or abs(row.diff) != 1:
                raise ValueError("unexpected mirror delta")
            assert isinstance(row.key, tuple) and len(row.key) == 2
            key = kind, *row.key
            if row.diff > 0:
                if batch.get(key) is not None:
                    raise ValueError("multiple current answers")
                batch[key] = row.value
            elif kind != "releases":
                # Release alternatives are immutable events. Only their
                # insertion is published. Other tails carry replacements.
                batch.setdefault(key, None)
    if not batch:
        return
    records = []
    for (kind, workflow, key), row_value in batch.items():
        binding: tuple = (None,) * 9
        balance: tuple = (None,) * 4
        encoded = None
        if row_value is not None:
            if kind == "bindings":
                admission, start, ((_, driver), (source, accept, request)), encoded, status, proof, end = (
                    BINDING.validate_python(row_value)
                )
                binding = (admission, start, driver, source, accept, request, status, proof, end)
            elif kind == "balances":
                balance = BALANCE.validate_python(row_value)
            else:
                encoded = row_value
        records.append((kind, workflow, key, epoch, encoded, *binding, *balance))
    # Keep large pages below the PostgreSQL parameter count limit.
    for chunk in batched(records, 3000, strict=False):
        values = sql.SQL(",").join([sql.SQL("({})").format(sql.SQL(",").join([sql.Placeholder()] * 18))] * len(chunk))
        await db.execute(sql.SQL("INSERT INTO mirror VALUES ") + values, [v for row in chunk for v in row])
