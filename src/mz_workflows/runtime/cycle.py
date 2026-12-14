"""One live reservation stream and independent workflow evaluators over the prefix resolver."""

import json
from dataclasses import asdict, dataclass
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from websockets.asyncio.server import ServerConnection

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime import graph
from mz_workflows.runtime.evidence import node_key
from mz_workflows.runtime.graph import header, one
from mz_workflows.runtime.prefix import Key, Proposal, append
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.spans import SPAN


async def evaluate(db: AsyncConnection, socket: ServerConnection, app: App, owner: str) -> Proposal | None:
    """The driver, dynamic row fetches, receipts and closed prefix share one pin."""
    await db.execute("BEGIN READ ONLY")
    try:
        work = await graph.graph_work(db, socket, app, owner)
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
    writes = {("resource", resource): op}
    for lane, field in (("business", "cost"), ("provider", "reserve")):
        key = row.pop(lane + "_key")
        ceiling = row.pop(lane + "_ceiling")
        if ceiling is not None:
            writes["quota", key] = json.dumps([row[field], int(ceiling)])
    writes["reserve", op] = json.dumps(row)
    return Proposal(op, seen, writes, frozenset({("proof", owner)}))


@dataclass(frozen=True)
class Reply:
    operation: str
    resource: str
    epoch: int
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
        return Reply(operation, row["resource"], row["epoch"], "skipped", 0)
    if row["kind"] == "promote":
        return Reply(operation, row["resource"], row["epoch"], "result", 0, result=row["receipt"])
    if row["kind"] == "seal":
        return Reply(operation, row["resource"], row["epoch"], "result", 0, result=row["target"])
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
        action = app.actions[row["action"]]
        schema = action.outcome(row["target"] is None)
    await socket.send(frame.SerializeToString())
    outcome = decode(await socket.recv(), "outcome", pin=frame).outcome
    status = outcome.WhichOneof("status")
    units = outcome.usage if outcome.HasField("usage") else row["reserve"]
    if units < 0 or (row["meter"] and units > row["reserve"]):
        raise ProtocolError("provider exceeded its declared reservation")
    if status == "refusal":
        return Reply(operation, row["resource"], row["epoch"], status, units, refusal=outcome.refusal)
    if status != "result":
        raise ProtocolError("the experiment requires a definitive provider response")
    receipt = encode(schema, schema.validate_json(outcome.result, strict=True))
    return Reply(operation, row["resource"], row["epoch"], status, units, result=receipt)


def settle(answer: Reply) -> Proposal:
    """An open reservation exclusively owns its resource until this reply wins.

    Its native epoch is the pin. A duplicate conflicts even if maintenance
    has already collected the old operation. No provider call is repeated.
    """
    writes = {
        ("resource", answer.resource): answer.operation,
        ("settle", answer.operation): json.dumps(asdict(answer)),
    }
    return Proposal(uuid4().hex, answer.epoch, writes)


async def checkpoint(db: AsyncConnection) -> int:
    """One maintainer. Copy an indexed image and marker in the same insert."""
    # Pin the image and its marker together. Writers can advance the tail
    # between this read and publication. The copy never rereads its source.
    image = await db.execute("""
        SELECT p.epoch, i.ticket, i.epoch, i.scope, i.k, i.val
        FROM closed_prefix p, checkpoint_cut h, (
            SELECT * FROM checkpoint_image
            UNION ALL SELECT NULL::text, NULL::bigint, NULL::text, NULL::text, NULL::text
        ) i
        WHERE p.epoch > h.cut
    """)
    return await append(db, "checkpoints", await image.fetchall())
