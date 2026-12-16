"""Closed application inputs in, append-only public answers out."""

import json
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from dataclasses import dataclass
from typing import LiteralString, cast

import psycopg
from psycopg import AsyncConnection, sql

from mz_workflows.runtime.install import adapter, relation
from mz_workflows.sdk.app import App, DecisionView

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
    # A decision driver is a state projection. Very short reviews may
    # resolve before a downstream worker sees them.
    for view in app.views.values():
        if not isinstance(view, DecisionView):
            continue
        projection = (
            sql.SQL("SELECT row_key AS key, review_id, expires_at_ms, request FROM mw.pending_decisions")
            if view.pending
            else sql.SQL("SELECT row_key AS key, row_key, value FROM mw.final_outputs")
        )
        conn.execute(
            sql.SQL("CREATE VIEW {} AS {} WHERE workflow = {}").format(
                relation(view.name), projection, sql.Literal(view.decision)
            )
        )
        conn.execute(sql.SQL("CREATE INDEX ON {} ({})").format(relation(view.name), sql.Identifier(view.key)))
    for c in app.resources.values():
        field = c.limit if c.over else "limit"
        conn.execute("INSERT INTO registrations VALUES (%s,%s,%s,%s)", (c.prefix, c.name, field, c.price))
        if c.over is None:
            conn.execute(
                "INSERT INTO registrations VALUES (%s,%s,%s,%s)", ("/" + c.prefix, "cleanup/" + c.name, field, None)
            )
    if setup:
        setup(conn)
        conn.execute("SET search_path=mw")
    # Application views feed one subscription. Install the manifest last so seeing the
    # deployment marker also means those views are available.
    conn.execute(adapter(app))
    conn.execute("CREATE INDEX input_idx ON input_rows (source,k)")
    conn.execute("INSERT INTO deployment VALUES (%s)", (app.manifest,))


@dataclass
class Cut:
    time: int
    rows: list[tuple[str, Update]]


async def cuts(stream: AsyncIterator[tuple]) -> AsyncGenerator[Cut]:
    """A frontier F closes every native timestamp strictly less than F."""
    pending = defaultdict(list)
    snapshot = None
    async for stamp, progress, diff, source, key, payload in stream:
        t = int(stamp)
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
                pending[t].append(("rows", Update((source, key), payload, int(diff))))
            continue
        if snapshot is None or t <= snapshot:
            continue
        # Keep distinct timestamps in order. Collapsing them could hide a temporary withdrawal
        # or the first review that resolved a pending decision.
        for closed in sorted(k for k in pending if k < t):
            yield Cut(closed, pending.pop(closed))
        if t:
            # Progress without edits can still release replies waiting on a source barrier or
            # wake a workflow whose deadline has arrived.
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
                if kind == "balances":
                    batch[key] = json.dumps(row.value)
                elif kind == "bindings":
                    assert isinstance(row.value, tuple)
                    admission, start, raw, value, pending, proof, end, due = row.value
                    assert isinstance(raw, str) and isinstance(proof, str)
                    body = json.loads(raw)
                    # Review adds evidence to the original admission. A shortage can instead
                    # close a proposed review immediately, in which case no pending request
                    # should remain visible.
                    if proof:
                        body.update(
                            status="resolved",
                            resolution={"outcome": proof} if proof in ("expired", "superseded") else json.loads(proof),
                            review_id=admission,
                            admitted_at=start,
                        )
                    elif not pending and "source" in body:
                        body = {k: body[k] for k in ("workflow", "key", "owner")}
                    body["encoded"] = value
                    batch[key] = json.dumps(
                        dict(
                            id=admission,
                            start=start,
                            end=end,
                            expires_at_ms=due if due or proof == "expired" else None,
                            body=body,
                            completion=f"{epoch}:{admission}" if proof else admission,
                        )
                    )
                else:
                    batch[key] = row.value
            else:
                # A retraction alone publishes a tombstone. In a replacement the positive row
                # wins regardless of which change arrived first.
                batch.setdefault(key, None)
    if batch:
        values = sql.SQL(",").join([sql.SQL("(%s,%s,%s,%s,%s)")] * len(batch))
        await db.execute(
            sql.SQL("INSERT INTO mirror VALUES ") + values,
            [v for key, value in batch.items() for v in (*key, epoch, value)],
        )
