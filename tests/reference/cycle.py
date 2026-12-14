"""One live reservation stream and independent workflow evaluators over the prefix resolver."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from uuid import uuid4

from psycopg import AsyncConnection, Connection
from psycopg.rows import dict_row
from websockets.asyncio.server import ServerConnection

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime import engine
from mz_workflows.runtime.engine import header, one
from mz_workflows.runtime.evidence import node_key
from mz_workflows.runtime.install import SQL
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.spans import SPAN
from tests.engine.test_effects import connection
from tests.reference.db import insert
from tests.reference.prefix import Key, Proposal, connect, feed, relay, submit

SCHEMA = ("prefix.sql", "cycle.sql", "nodes.sql", str(SQL / "02_graph.sql"), "requests.sql", "history.sql")


def install(db: Connection, app: App):
    insert(db, "drivers", [(fn.name, fn.driver.name) for fn in app.functions.values() if fn.driver])
    insert(db, "limits", app.limits())
    insert(db, "observation_limits", [(q.name, q.ttl_ms) for q in app.observables.values()])


async def evaluate(db: AsyncConnection, socket: ServerConnection, app: App, owner: str) -> Proposal | None:
    """The driver, dynamic row fetches, receipts and closed prefix share one pin."""
    await db.execute("BEGIN READ ONLY")
    try:
        work = await engine.graph_work(db, socket, app, owner)
        if not work:
            return None
        job, proofs = work
        prefix = await one(db, "SELECT epoch FROM closed_prefix")
        assert prefix and proofs
        ticket = uuid4().hex
        nodes = []
        reads: set[Key] = {("proof", owner)}
        for p in proofs:
            reads.update(("resource", d.resource) for d in p.declarations)
            reads.update(("resource", q.fingerprint) for q in p.observations)
            nodes.append(
                {
                    **vars(p),
                    "key": node_key(owner, p.fn, p.args),
                    "owner": owner,
                    "recorded_at_seq": job.seq,
                    "observations": [q._asdict() for q in p.observations],
                    "declarations": [d._asdict() for d in p.declarations],
                    "children": list(p.children.items()),
                    "span": header(owner, p) if p.fn == SPAN else None,
                }
            )
        # All new evidence shares one write key, regardless of tree size.
        # Standalone child results read the root version without advancing it.
        writes = {("nodes", ticket): json.dumps(nodes, separators=(",", ":"))}
        root = proofs[-1]
        if root.fn == job.workflow:
            reads.remove(("proof", owner))
            writes["proof", owner] = json.dumps(
                dict(eid=root.eid, workflow=job.workflow, key=job.key, departed=job.action == "withdraw")
            )
        return Proposal(ticket, prefix[0], writes, frozenset(reads))
    finally:
        await db.execute("ROLLBACK")


def version_writes(row: dict, operation: str) -> dict[Key, str]:
    """Values are immaterial. These keys advance versions for aggregate reads."""
    keys = {("resource", row["resource"]): operation}
    if row["budget"] is not None:
        keys["business", json.dumps([row["budget"], row["bucket"]])] = operation
    if row["meter"] is not None:
        lane = "provider" if row["target"] is not None else "cleanup"
        keys[lane, json.dumps([row["meter"], row["pool"]])] = operation
    return keys


async def reserve(db: AsyncConnection, owner: str, resource: str) -> Proposal | None:
    """All eligibility, quotes, prior receipts and capacity come from one SQL read."""
    async with db.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT r.*,epoch FROM ready r,closed_prefix WHERE owner=%s AND resource=%s", (owner, resource)
        )
        row = await cur.fetchone()
    if not row:
        return None
    seen = row.pop("epoch")
    op = uuid4().hex
    writes = version_writes(row, op)
    writes["reserve", op] = json.dumps(row)
    return Proposal(op, seen, writes, frozenset({("proof", owner)}))


@dataclass(frozen=True)
class Reply:
    operation: str
    status: str
    units: int
    result: str | None = None
    refusal: str | None = None


async def deliver(db: AsyncConnection, socket: ServerConnection, app: App, operation: str) -> Reply | None:
    """Only the single reservation subscriber may send. This read authorizes the call."""
    async with db.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM delivery WHERE operation=%s", (operation,))
        row = await cur.fetchone()
    if not row:
        return None
    if not row["authorized"]:
        return Reply(operation, "skipped", 0)
    if row["kind"] == "seal":
        return Reply(operation, "result", 0, result=row["target"])
    if row["kind"] == "observe":
        query = pb.Query(name=row["action"], args=row["target"])
        frame = pb.Frame(
            id=operation, observe=pb.Observe(query=query, fingerprint=row["resource"], generation=row["epoch"])
        )
        schema = app.observables[row["action"]].result
    else:
        request = pb.Act(
            operation=operation,
            owner=row["owner"],
            action=row["action"],
            key=row["subkey"],
            target=row["target"],
            previous=row["previous"],
            receipt=row["receipt"],
        )
        frame = pb.Frame(id=operation, act=request)
        schema = app.actions[row["action"]].result
    await socket.send(frame.SerializeToString())
    outcome = decode(await socket.recv(), "outcome", pin=frame).outcome
    status = outcome.WhichOneof("status")
    units = outcome.usage if outcome.HasField("usage") else row["reserve"]
    if units < 0 or (row["meter"] and units > row["reserve"]):
        raise ProtocolError("provider exceeded its declared reservation")
    if status == "refusal":
        return Reply(operation, status, units, refusal=outcome.refusal)
    if status != "result":
        raise ProtocolError("the experiment requires a definitive provider response")
    receipt = encode(schema, schema.validate_json(outcome.result, strict=True))
    return Reply(operation, status, units, result=receipt)


async def settle(db: AsyncConnection, answer: Reply) -> Proposal | None:
    """Bind the reply to its open operation independently of the current workflow."""
    operation = answer.operation
    async with db.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT o.*,p.epoch AS seen FROM operations o,closed_prefix p WHERE operation=%s AND settlement IS NULL",
            (operation,),
        )
        row = await cur.fetchone()
    if not row:
        return None
    writes = version_writes(row, operation)
    writes["settle", operation] = json.dumps(asdict(answer))
    return Proposal(uuid4().hex, row["seen"], writes)


async def checkpoint(db: AsyncConnection) -> int:
    """One maintainer. Copy an indexed image and marker in the same insert."""
    result = await db.execute("""
        INSERT INTO checkpoints
        SELECT p.epoch, i.ticket, i.epoch, i.scope, i.k, i.val
        FROM closed_prefix p, checkpoint_cut h, (
            SELECT * FROM checkpoint_image
            UNION ALL SELECT NULL::text, NULL::bigint, NULL::text, NULL::text, NULL::text
        ) i
        WHERE p.epoch > h.cut
    """)
    return result.rowcount


async def apply(db: AsyncConnection, url: str, proposal: Proposal) -> bool | None:
    """Append blindly. A forgotten verdict requires a fresh eligibility read."""
    await submit(db, proposal)
    return await verdict(url, proposal.ticket)


async def verdict(url: str, ticket: str) -> bool | None:
    # Maintenance can remove the decision before this subscription starts.
    # A submitted ticket is pending, decided or forgotten. Compaction
    # forgets the decision even before physical cleanup removes the log.
    # The operation loop can only retry settlement with its original reply.
    listener = await connect(url)
    try:
        changes = listener.cursor().stream(
            "SUBSCRIBE (SELECT accepted FROM decisions WHERE ticket=%s "
            "UNION ALL SELECT NULL::bool WHERE NOT EXISTS (SELECT 1 FROM pending_tickets WHERE ticket=%s) "
            "AND NOT EXISTS (SELECT 1 FROM decisions WHERE ticket=%s))",
            (ticket, ticket, ticket),
        )
        _, diff, accepted = await anext(changes)
        if diff != 1:
            raise RuntimeError("expected a closed proposal")
        return accepted
    finally:
        await listener.close()


async def workflow_loop(url: str, app: App, shard: int = 0, workers: int = 1):
    # Stable routing avoids duplicate execution for independent work.
    # Correctness still rests on the resolver if subscriptions overlap.
    async with await connect(url) as db, await connect(url) as sub, connection(app) as socket:
        async for _, diff, kind, owner, resource in sub.cursor().stream(
            "SUBSCRIBE (SELECT * FROM hints WHERE mod(crc32(owner || resource)::bigint, %s) = %s)",
            (workers, shard),
        ):
            if diff < 0:
                continue
            # Both a losing reservation and a winning proof with stale
            # external evidence can leave exactly the same work row.
            # Re-read until this hint no longer requires a proposal.
            while True:
                if kind == "evaluate":
                    proposal = await evaluate(db, socket, app, owner)
                else:
                    proposal = await reserve(db, owner, resource)
                if not proposal:
                    break
                await apply(db, url, proposal)
        raise ConnectionError("work subscription ended")


async def execute(url: str, app: App, op: str):
    async with await connect(url) as db, connection(app) as socket:
        answer = await deliver(db, socket, app, op)
        if answer is not None:
            # Only the database proposal repeats. There is one Act per
            # authorized reservation even when the first settlement loses.
            while change := await settle(db, answer):
                if await apply(db, url, change):
                    break


async def provider_loop(url: str, app: App):
    # Subscribe to immutable operations, never to changing authorization.
    # Each positive row starts one independent exchange on its own socket.
    async with await connect(url) as sub, asyncio.TaskGroup() as tasks:
        async for _, diff, op in sub.cursor().stream("SUBSCRIBE (SELECT operation FROM reservations)"):
            if diff > 0:
                tasks.create_task(execute(url, app, op))
        raise ConnectionError("reservation subscription ended")


@asynccontextmanager
async def running(url: str, app: App, workers: int = 1) -> AsyncGenerator[None]:
    """Start on an empty installation. All workers and subscriptions remain live."""
    async with await connect(url) as clock, feed(url) as stream, asyncio.TaskGroup() as group:
        pump = group.create_task(relay(clock, stream))
        tasks = [group.create_task(provider_loop(url, app))]
        tasks.extend(group.create_task(workflow_loop(url, app, i, workers)) for i in range(workers))
        try:
            yield
        finally:
            # Keep the ordering stream available while the producers exit.
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            pump.cancel()
