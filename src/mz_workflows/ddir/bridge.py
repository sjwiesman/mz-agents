"""Closed application inputs in, append-only public answers out."""

from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from dataclasses import dataclass
from typing import LiteralString, cast

import psycopg
from psycopg import AsyncConnection, sql

from mz_workflows.runtime.install import adapter
from mz_workflows.sdk.app import App, Function

from .codec import Update
from .server import ROOT


class UnsupportedWorkflow(ValueError):
    """An application needs an engine feature outside this branch's current coverage."""


def validate(app: App):
    if not app.functions:
        raise ValueError("expected a workflow")
    for fn in app.functions.values():
        if (
            not fn.driver
            or fn.final
            or fn.loops
            or fn.observes
            or fn.maintained
            or fn.committed
            or any(isinstance(v, Function) for v in fn.reads)
        ):
            raise UnsupportedWorkflow(f"{fn.name}: DDIR supports live workflows over application views and timers")


def install(conn: psycopg.Connection, app: App, *, setup: Callable[[psycopg.Connection], None] | None = None):
    validate(app)
    if not conn.autocommit:
        raise ValueError("installation requires autocommit")
    conn.execute("CREATE SCHEMA mw")
    conn.execute("SET search_path=mw")
    for statement in (ROOT / "bridge.sql").read_text().split(";"):
        if statement.strip():
            conn.execute(cast(LiteralString, statement))
    if setup:
        setup(conn)
        conn.execute("SET search_path=mw")
    conn.execute(adapter(app))
    conn.execute("CREATE INDEX input_idx ON input_rows (source,k)")
    conn.execute("INSERT INTO deployment VALUES (%s)", (app.manifest,))


@dataclass
class Cut:
    time: int
    rows: list[tuple[int, Update]]


async def cuts(stream: AsyncIterator[tuple]) -> AsyncGenerator[Cut]:
    """A frontier F closes every native timestamp strictly less than F."""
    pending = defaultdict(list)
    async for stamp, progress, diff, source, key, payload in stream:
        t = int(stamp)
        if not progress:
            if key is None:
                pending[t].append((2, Update(source, (), int(diff))))
            else:
                pending[t].append((1, Update((source, key), payload, int(diff))))
            continue
        for closed in sorted(k for k in pending if k < t):
            yield Cut(closed, pending.pop(closed))
        if t:
            yield Cut(t - 1, [])
    raise ConnectionError("input subscription ended")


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
            else:
                batch.setdefault(key, None)
    if batch:
        values = sql.SQL(",").join([sql.SQL("(%s,%s,%s,%s,%s)")] * len(batch))
        await db.execute(
            sql.SQL("INSERT INTO mirror VALUES ") + values,
            [v for key, value in batch.items() for v in (*key, epoch, value)],
        )
