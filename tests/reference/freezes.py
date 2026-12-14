"""Compare local copies on the installed resolver in an isolated test database."""

import json
from pathlib import Path
from typing import LiteralString, cast

from psycopg import AsyncConnection, Connection, sql

from mz_workflows import App
from mz_workflows.runtime import cycle, prefix
from mz_workflows.runtime.graph import one
from mz_workflows.runtime.install import SCRIPTS, SQL
from mz_workflows.runtime.prefix import Batch, Proposal
from tests.reference.cycle import install

HERE = Path(__file__).parent


def deploy(db: Connection, app: App) -> None:
    """An unauthorized stamp is an invalid pin on every access of this ticket.

    The resolver already rejects negative pins. Keep the original accesses
    in the tail so a rejection still advances the dispatch attempt token.
    """
    for path in [HERE / "events.sql", *(SQL / f for f in SCRIPTS), HERE / "freezes.sql"]:
        ddl = path.read_text()
        if path.name == "prefix.sql":
            stamp = "CREATE TABLE assignments (ticket text, epoch bigint NOT NULL);"
            pin = "SELECT ticket, epoch, seen, scope, k, writes, val"
            assert ddl.count(stamp) == ddl.count(pin) == 1
            ddl = ddl.replace(
                stamp,
                "CREATE TABLE assignments (ticket text, epoch bigint NOT NULL, allowed bool NOT NULL);",
            )
            ddl = ddl.replace(
                pin, "SELECT ticket, epoch, CASE WHEN allowed THEN seen ELSE -1 END AS seen, scope,k,writes,val"
            )
        for statement in ddl.split(";"):
            if statement.strip():
                db.execute(cast(LiteralString, statement))
    install(db, app)


async def copy(db: AsyncConnection, operation: str) -> Proposal:
    """One ordinary settlement for either local kind. No SDK worker participates."""
    row = await one(db, "SELECT resource,epoch,authorized,value FROM local_copies WHERE operation=%s", operation)
    assert row
    resource, epoch, allowed, value = row
    assert value is not None
    return cycle.settle(
        cycle.Reply(
            operation, resource, epoch, "result" if allowed else "skipped", 0, result=value if allowed else None
        )
    )


async def propose(db: AsyncConnection, owner: str, resource: str, *, guards: bool = True) -> Proposal:
    """Pack the request and answer into one transaction pinned with the dependency keys."""
    await db.execute("BEGIN READ ONLY")
    try:
        p = await cycle.reserve(db, owner, resource)
        assert p
        body = json.loads(p.writes["reserve", p.ticket])
        assert body["kind"] in ("seal", "promote") and not body["budget"] and not body["meter"]
        value = body["target"] if body["kind"] == "seal" else body["receipt"]
        assert value is not None
        reads = set(p.reads)
        if guards:
            cur = await db.execute("SELECT scope,k FROM freeze_reads WHERE proof=%s", (body["proof"],))
            reads.update(await cur.fetchall())
        writes = {**p.writes, ("settle", p.ticket): json.dumps(dict(status="result", units=0, result=value))}
        return Proposal(p.ticket, p.seen, writes, frozenset(reads - writes.keys()))
    finally:
        await db.execute("ROLLBACK")


async def stamp(db: AsyncConnection, batch: Batch, *, recheck: bool = True) -> None:
    """One indexed read per closed batch. Only SQL determines authority and survival."""
    checks = {}
    if recheck:
        query = sql.SQL("SELECT ticket,authorized FROM freeze_checks WHERE ticket IN ({})").format(
            sql.SQL(",").join(sql.Literal(ticket) for ticket, _ in batch)
        )
        checks = dict(await (await db.execute(query)).fetchall())
    stamps = [(ticket, epoch, checks[ticket] if recheck else True) for ticket, epoch in batch]
    await prefix.append(db, "assignments", [*stamps, (None, max(t for _, t in batch), True)])
