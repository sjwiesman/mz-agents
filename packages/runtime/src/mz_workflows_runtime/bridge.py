"""Closed application inputs in, append-only public answers out."""

import json
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass
from itertools import batched
from typing import NamedTuple

from psycopg import AsyncConnection, sql

from .codec import Change, Update, checked
from .inputs import source_change
from .prefix import insert_rows


@dataclass
class Cut:
    time: int
    rows: list[Change]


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
            else:
                pending[t].append(source_change(int(diff), channel, source, key, payload, label, n, p))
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


# The admission, when it started, its owner, source, accept label and request, the value, the status, the proof and
# when it ended.
BINDING = (str, int, str, str, str, str, str, str, str, str, int)


class Waiting(NamedTuple):
    """One reason why one request is still waiting. waiting.ddp explains the reasons."""

    owner: tuple[str, str]
    action: str
    action_key: str
    reason: str
    name: str
    needs: int
    place: int


class MissingRow(NamedTuple):
    """A call that cannot go on without a row that does not exist. waiting.ddp finds it."""

    owner: tuple[str, str]
    name: str
    args: str
    source: str
    key: str
    since: int


class Failure(NamedTuple):
    """Something that the engine has given up on. failures.ddp says when that happens."""

    kind: str
    owner: tuple[str, str]
    name: str
    args: str
    reason: str
    since: int


FAILURE = (str, str, str, str, str, str, int)
MISSING_ROW = (str, str, str, str, str, str, int)
WAITING = (str, str, str, str, str, str, int, int)


def mirror_rows(epoch: int, changes: dict[str, list[Update]]) -> list[tuple]:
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
    records = []
    for (kind, workflow, key), row_value in batch.items():
        binding: tuple = (None,) * 9
        balance = None
        encoded = None
        if row_value is not None:
            if kind == "bindings":
                admission, start, _, driver, source, accept, request, encoded, status, proof, end = checked(
                    BINDING, row_value
                )
                binding = (admission, start, driver, source, accept, request, status, proof, end)
            elif kind == "balances":
                balance = checked(int, row_value)
            elif kind == "waiting":
                owner, name, *fields = checked(WAITING, row_value)
                encoded = json.dumps(Waiting((owner, name), *fields)._asdict())
            elif kind == "missing_rows":
                owner, name, *fields = checked(MISSING_ROW, row_value)
                encoded = json.dumps(MissingRow((owner, name), *fields)._asdict())
            elif kind == "failures":
                what, owner, name, *fields = checked(FAILURE, row_value)
                failure = Failure(what, (owner, name), *fields)
                if failure.kind == "ambiguous":
                    # The key of a row is plain text. The arguments of the other kinds are JSON already.
                    failure = failure._replace(args=json.dumps(failure.args))
                encoded = json.dumps(failure._asdict())
            else:
                encoded = row_value
        records.append((kind, workflow, key, epoch, encoded, *binding, balance))
    return records


async def insert(db: AsyncConnection, rows: list[tuple], history: list[tuple], diagnostics: dict[str, list[tuple]]):
    """Publish a balance and the operations that changed it atomically."""
    async with db.transaction():
        # Keep large pages below the PostgreSQL parameter count limit.
        for chunk in batched(rows, 3000, strict=False):
            values = sql.SQL(",").join(
                [sql.SQL("({})").format(sql.SQL(",").join([sql.Placeholder()] * 15))] * len(chunk)
            )
            await db.execute(sql.SQL("INSERT INTO mirror VALUES ") + values, [v for row in chunk for v in row])
        if history:
            async with db.cursor() as cur:
                await cur.executemany(
                    "INSERT INTO delivery_log VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", history
                )

        for table, facts in diagnostics.items():
            internal = table.endswith("_versions") or table in ("samples", "retirements", "lease_starts")
            await insert_rows(db, table, facts, schema="mw_internal" if internal else "mw_introspection")
