"""A test-only action adapter for fixed inventory and a single ordered input stream."""

import json
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path

from mz_workflows.runtime.cycle import reserve as remote_reserve
from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import Proposal, connect
from tests.reference.capacity import resolver
from tests.reference.cycle import SCHEMA

HERE = Path(__file__).parent


def schema(tmp: Path, *, priority=False):
    """Install the experimental resolver, receipt semantics and indexed request projections."""
    prefix = Path(resolver(tmp))
    # Keep one negative receipt per identity and target when a woken
    # request loses a second race. Success invalidates every old refusal.
    actions = (
        (SQL / "cycle.sql")
        .read_text()
        .replace(
            "SELECT o.*\nFROM operations o LEFT JOIN confirmed",
            "SELECT DISTINCT ON (o.resource,o.kind,o.owner,o.target) o.*\nFROM operations o LEFT JOIN confirmed",
        )
        .replace(
            "o.epoch > a.epoch);",
            "o.epoch > a.epoch) ORDER BY o.resource,o.kind,o.owner,o.target,o.epoch DESC,o.operation DESC;",
        )
    )
    (tmp / "actions.sql").write_text(actions)
    requests = (SQL / "requests.sql").read_text()
    requests = requests.replace(
        "WHERE f.resource = w.resource",
        "WHERE (w.action <> 'stock' OR w.kind <> 'maintain') AND f.resource = w.resource",
    )
    i = requests.index("CREATE VIEW ready AS")
    j = requests.index("CREATE INDEX ready_idx", i)
    ready = (HERE / "local_ready.sql").read_text()
    if priority:
        ready = ready.replace("CREATE VIEW ready AS", "CREATE VIEW candidates AS")
        ready += (HERE / "local_priority.sql").read_text()
    (tmp / "local.sql").write_text(requests[:i] + ready + requests[j:])
    return (
        SCHEMA[0],
        str(prefix),
        str(tmp / "actions.sql"),
        "local_inputs.sql",
        *SCHEMA[3:5],
        str(tmp / "local.sql"),
        SCHEMA[-1],
    )


@asynccontextmanager
async def inputs(url):
    """On a fresh install, subscribe before the first application writes."""
    async with await connect(url) as db:
        updates = db.cursor().stream("SUBSCRIBE native_inputs WITH (SNAPSHOT=true, PROGRESS)")
        first = await anext(updates)

        async def rows():
            yield first
            async for row in updates:
                yield row

        try:
            yield closed_inputs(rows())
        finally:
            await db.close()


async def closed_inputs(updates):
    # A replacement emits both signs in unspecified order. Normalize a
    # complete timestamp to its final sole value or an absent tombstone.
    pending = defaultdict(list)
    async for epoch, progress, diff, kind, key, value in updates:
        if not progress:
            pending[int(epoch)].append((diff, kind, key, value))
            continue
        for stamp in sorted(s for s in pending if s < epoch):
            batch = []
            keys = set()
            values = {}
            for diff, kind, key, value in pending.pop(stamp):
                if kind == "ticket":
                    if diff > 0:
                        batch.append((key, stamp))
                    continue
                keys.add((kind, key))
                if diff > 0:
                    assert diff == 1 and (kind, key) not in values
                    values[kind, key] = value
            revisions = []
            if keys:
                # Reserved prefix sorts before the normal hexadecimal IDs.
                # The revision is a blind write at its original timestamp.
                ticket = f"!{stamp}"
                batch.append((ticket, stamp))
                revisions = [(ticket, stamp - 1, kind, key, True, values.get((kind, key))) for kind, key in keys]
            if batch:
                yield batch, revisions
    raise ConnectionError("input subscription ended")


async def relay_one(writer, stream):
    batch, revisions = await anext(stream)
    async with writer.transaction(), writer.cursor() as cur:
        if revisions:
            await cur.executemany("INSERT INTO accesses VALUES (%s,%s,%s,%s,%s,%s)", revisions)
        await cur.executemany("INSERT INTO assignments VALUES (%s,%s)", [*batch, (None, batch[0][1])])
    return batch


async def reserve(db, owner, resource):
    """Local actions have no provider interval. The target is the stock receipt."""
    p = await remote_reserve(db, owner, resource)
    if not p:
        return None
    action = json.loads(p.writes["reserve", p.ticket])
    if action["action"] not in ("stock", "stock$compensate"):
        return p
    result = action["target"] if action["action"] == "stock" else None
    writes = dict(p.writes)
    writes["settle", p.ticket] = json.dumps(
        {
            "status": "result",
            "result": result or "null",
            "units": 0,
            "denial": {"status": "refusal", "refusal": "insufficient stock", "units": 0},
        }
    )
    reads = (
        p.reads
        | {("driver", owner)}
        | {("limit", key.removeprefix("stock/")) for scope, key in writes if scope == "quota"}
    )
    return Proposal(p.ticket, p.seen, writes, frozenset(reads))
