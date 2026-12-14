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
from mz_workflows.runtime.engine import Work, invoke, one
from mz_workflows.sdk.app import encode
from tests.engine.test_effects import connection
from tests.reference.db import insert
from tests.reference.prefix import Key, Proposal, connect, feed, relay, submit


def install(db: Connection, app: App):
    insert(db, "drivers", [(fn.name, fn.driver.name) for fn in app.functions.values() if fn.driver])
    insert(db, "limits", app.limits())


async def evaluate(db: AsyncConnection, socket: ServerConnection, app: App, owner: str) -> Proposal | None:
    """The driver, dynamic row fetches, receipts and closed prefix share one pin."""
    await db.execute("BEGIN READ ONLY")
    try:
        row = await one(
            db,
            "SELECT workflow,source,k,payload,epoch,mz_now()::text FROM evaluate,closed_prefix WHERE owner=%s",
            owner,
        )
        if not row:
            return None
        fn, source, key, payload, seen, stamp = row
        reads: set[Key] = set()
        if payload is None:
            body = dict(departed=True, reads=[[source, key, None]], receipts=[], declarations=[], result=None)
        else:
            job = Work(owner, fn, key, 0, "invoke", fn, payload, None, stamp)
            [proof] = await invoke(db, socket, app, job)
            if proof.children or proof.observations or proof.deadline is not None or proof.proposal:
                raise ValueError("the cycle reference supports root row reads and actions")
            reads.update(("resource", d.resource) for d in proof.declarations)
            body = dict(
                departed=False,
                reads=[[source, k, val] for _, source, k, val, _ in proof.reads],
                receipts=[op for _, op in proof.receipts],
                declarations=[d._asdict() for d in proof.declarations],
                result=proof.result,
            )
        return Proposal(uuid4().hex, seen, {("proof", owner): json.dumps(body)}, frozenset(reads))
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
    schema = app.actions[row["action"]].result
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


async def apply(db: AsyncConnection, url: str, proposal: Proposal) -> bool:
    """Blind append first. Observe the final verdict including an already closed ticket."""
    await submit(db, proposal)
    listener = await connect(url)
    try:
        changes = listener.cursor().stream(
            "SUBSCRIBE (SELECT accepted FROM decisions WHERE ticket=%s)", (proposal.ticket,)
        )
        _, diff, accepted = await anext(changes)
        if diff != 1:
            raise RuntimeError("expected a closed proposal")
        return accepted
    finally:
        await listener.close()


async def workflow_loop(url: str, app: App):
    async with await connect(url) as db, await connect(url) as sub, connection(app) as socket:
        async for _, diff, kind, owner, resource in sub.cursor().stream("SUBSCRIBE work"):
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
        tasks = [group.create_task(relay(clock, stream)), group.create_task(provider_loop(url, app))]
        tasks.extend(group.create_task(workflow_loop(url, app)) for _ in range(workers))
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
