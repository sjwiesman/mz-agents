"""Serial admission of materialized work. Each notification triggers a fresh indexed lookup."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import LiteralString
from uuid import uuid4

import psycopg
from psycopg import sql
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import Declaration, Ledger, Proof, node_key
from mz_workflows.sdk.app import App, encode

type DB = psycopg.AsyncConnection


@dataclass(frozen=True)
class Work:
    owner: str
    workflow: str
    key: str
    seq: int
    action: str
    fn: str | None
    args: str | None
    eid: str | None
    read_at: str


async def one(db: DB, query: LiteralString, *params) -> tuple | None:
    cursor = await db.execute(query, params)
    return await cursor.fetchone()


async def insert(db: DB, table: str, rows: list[tuple]) -> None:
    if rows:
        values = sql.SQL(",").join(sql.SQL("({})").format(sql.SQL(",").join(map(sql.Literal, row))) for row in rows)
        await db.execute(sql.SQL("INSERT INTO {} VALUES {}").format(sql.Identifier(table), values))


async def append(db: DB, job: Work, proofs: list[Proof]) -> None:
    async with db.transaction():
        await insert(
            db, "evaluations", [(p.eid, node_key(job.owner, p.fn, p.args), p.fn, p.args, p.result) for p in proofs]
        )
        await insert(db, "witnesses", [(p.eid, *r) for p in proofs for r in p.reads])
        await insert(db, "children", [(p.eid, i, c) for p in proofs for i, c in p.children.items()])
        root = proofs[-1]
        if root.fn == job.workflow:
            await insert(db, "declarations", [(root.eid, *d) for d in root.declarations])
            await insert(db, "receipt_reads", [(root.eid, *r) for r in root.receipts])
            if root.deadline is not None:
                await insert(db, "timers", [(root.eid, root.deadline)])
            departed = job.action == "withdraw"
            await insert(db, "attempts", [(job.owner, job.seq + 1, root.eid, job.workflow, job.key, departed)])
            if departed:
                await insert(db, "acceptances", [(job.owner, job.seq + 1)])


async def repair(db: DB, job: Work, blocked: Proof | None = None) -> list[Proof]:
    """Copy the SQL-selected bindings. A blocked child ends its callers' traces."""
    path = await (
        await db.execute("SELECT eid, pos, is_root, replacement FROM repair_path WHERE owner = %s", (job.owner,))
    ).fetchall()
    ids = {eid: uuid4().hex for eid, _, _, _ in path}
    if blocked is not None:
        assert job.eid is not None
        ids[job.eid] = blocked.eid
    proofs = []
    for eid, pos, is_root, replacement in sorted(path, key=lambda r: r[2]):
        if blocked is not None and job.eid == eid:
            continue
        item = await one(db, "SELECT fn,args,result FROM by_id WHERE eid=%s", eid)
        if item is None:
            raise ProtocolError("missing proof")
        p = Proof(*item, eid=ids[eid])
        p.reads = await (
            await db.execute("SELECT pos,source,k,expected,blocked FROM reads_by_node WHERE eid=%s", (eid,))
        ).fetchall()
        p.children = dict(
            await (await db.execute("SELECT pos,child FROM calls_by_node WHERE eid=%s", (eid,))).fetchall()
        )
        p.children[pos] = replacement or ids[p.children[pos]]
        if is_root:
            # Equal helper results preserve the exact decision and its suspension.
            p.receipts = await (
                await db.execute("SELECT pos,operation FROM receipts_by_node WHERE eid=%s", (eid,))
            ).fetchall()
            if blocked is None:
                declarations = await (
                    await db.execute(
                        "SELECT pos,resource,kind,action,subkey,payload,awaited FROM declarations_by_node WHERE eid=%s",
                        (eid,),
                    )
                ).fetchall()
                p.declarations = [Declaration(*d) for d in declarations]
                timer = await one(db, "SELECT deadline_ms FROM timers_by_node WHERE eid=%s", eid)
                p.deadline = timer[0] if timer else None
            else:
                p.receipts = [r for r in p.receipts if r[0] < pos]
        if blocked is not None:
            p.result = None
            p.reads = [read for read in p.reads if read[0] < pos]
            p.children = {i: child for i, child in p.children.items() if i <= pos}
        proofs.append(p)
    return proofs


async def invoke(db: DB, socket: ServerConnection, app: App, job: Work) -> list[Proof]:
    assert job.fn and job.args
    pin = pb.Frame(id=uuid4().hex, read_at=job.read_at, invoke=pb.Invoke(owner=job.owner, fn=job.fn, args=job.args))
    ledger = Ledger(app, pin.invoke, int(job.read_at))
    await socket.send(pin.SerializeToString())
    while True:
        frame = decode(await socket.recv(), "fetch", "lookup", "result", "failure", pin=pin)
        match frame.WhichOneof("message"):
            case "fetch":
                fetch = frame.fetch
                if fetch.effects:
                    if fetch.source or fetch.key:
                        raise ProtocolError("mixed fetch")
                    answers = pb.Values()
                    for declaration in fetch.effects:
                        resource, _, _ = ledger.bind(ledger.function(fetch.fn), declaration)
                        hit = await one(
                            db,
                            "SELECT operation,result,refusal FROM effect_results WHERE resource=%s AND target=%s",
                            resource,
                            declaration.payload,
                        )
                        answers.answers.append(ledger.answer(declaration, hit))
                    await socket.send(reply(pin, values=answers))
                    continue
                ledger.check_fetch(fetch)
                unavailable = await one(db, "SELECT source FROM unavailable_sources WHERE source=%s", fetch.source)
                row = await one(
                    db, "SELECT payload,invalid FROM current_inputs WHERE source=%s AND k=%s", fetch.source, fetch.key
                )
                blocked = unavailable is not None or (row is not None and row[1])
                values = ledger.supply(fetch, row[0] if row else None, blocked)
                await socket.send(reply(pin, values=values))
            case "lookup":
                key = ledger.check_lookup(frame.lookup)
                hit = await one(db, "SELECT eid,result FROM reusable WHERE node_key=%s", key)
                await socket.send(reply(pin, found=ledger.found(frame.lookup, hit)))
            case "failure":
                raise ProtocolError(f"worker failed: {frame.failure}")
            case "result":
                return ledger.verify(frame.result)


async def record(db: DB, app: App, operation: str, action: str, outcome: pb.Outcome, evidence: str) -> None:
    match outcome.WhichOneof("status"):
        case "result":
            schema = app.actions[action].result
            value = encode(schema, schema.validate_json(outcome.result, strict=True))
            await insert(db, "outcomes", [(operation, value, None, evidence)])
        case "refusal":
            await insert(db, "outcomes", [(operation, None, outcome.refusal, evidence)])
        case "unknown":
            # The durable attempt alone already parks this resource.
            return
        case _:
            raise ProtocolError("missing outcome")


async def resolve(db: DB, app: App, operation: str, outcome: pb.Outcome, *, evidence: str) -> None:
    """Append a verified provider answer under exclusive writer access with the runtime stopped."""
    if not evidence.strip() or outcome.WhichOneof("status") not in ("result", "refusal"):
        raise ValueError("resolution requires definitive evidence")
    if await one(db, "SELECT manifest FROM installed") != (app.manifest,):
        raise ProtocolError("deployment mismatch")
    row = await one(db, "SELECT action FROM unresolved WHERE operation=%s", operation)
    if not row:
        raise ValueError("operation is not unresolved")
    await record(db, app, operation, row[0], outcome, evidence)


async def admit(db: DB, socket: ServerConnection, app: App, owner: str) -> bool:
    # The fresh indexed check is the decision point conditional on the insert.
    # No snapshot survives the append. Only its successful writer can send.
    row = await one(db, "SELECT * FROM eligible WHERE owner=%s LIMIT 1", owner)
    if not row:
        return False
    operation = uuid4().hex
    await insert(db, "operations", [(operation, *row)])
    _, seq, _, _, action, key, target, previous, receipt = row
    request = pb.Act(
        owner=owner, action=action, key=key, sequence=seq, target=target, previous=previous, receipt=receipt
    )
    frame = pb.Frame(id=operation, act=request)
    await socket.send(frame.SerializeToString())
    answer = decode(await socket.recv(), "outcome", pin=frame)
    await record(db, app, operation, action, answer.outcome, "worker")
    return True


async def graph_work(db: DB, socket: ServerConnection, app: App, owner: str) -> tuple[Work, list[Proof]] | None:
    """Read the work row and all dynamic inputs at the same pinned timestamp."""
    row = await one(db, "SELECT *, mz_now()::text FROM work WHERE owner=%s", owner)
    if not row:
        return None
    job = Work(*row)
    match job.action:
        case "invoke":
            proofs = await invoke(db, socket, app, job)
            if job.fn != job.workflow and proofs[-1].result is None:
                proofs.extend(await repair(db, job, proofs[-1]))
        case "repair":
            proofs = await repair(db, job)
        case "withdraw":
            assert job.args
            proofs = [Proof(job.workflow, "null", None, reads=[(-1, job.args, job.key, None, False)])]
        case "publish":
            proofs = []
        case _:
            raise ProtocolError("unknown work")
    return job, proofs


async def step(db: DB, socket: ServerConnection, app: App, owner: str) -> bool:
    await db.execute("BEGIN READ ONLY")
    try:
        work = await graph_work(db, socket, app, owner)
    finally:
        await db.execute("ROLLBACK")
    if work is None:
        return await admit(db, socket, app, owner)
    job, proofs = work
    if job.action == "publish":
        await insert(db, "acceptances", [(job.owner, job.seq)])
    else:
        await append(db, job, proofs)
    return True


async def connect(url: str) -> DB:
    db = await psycopg.AsyncConnection.connect(url, autocommit=True)
    try:
        await db.execute("SET search_path=mw")
        await db.execute("SET transaction_isolation='strict serializable'")
        return db
    except BaseException:
        await db.close()
        raise


async def drive(db_url: str, socket: ServerConnection, app: App, timeout: float) -> None:
    async with await connect(db_url) as sub, await connect(db_url) as db, sub.cursor() as cur:
        async for _, diff, owner, *_ in cur.stream("SUBSCRIBE dispatch"):
            if diff > 0:
                # A stale child answer can leave the same work row in place.
                while True:
                    async with asyncio.timeout(timeout):
                        if not await step(db, socket, app, owner):
                            break


@asynccontextmanager
async def listen(
    app: App, db_url: str, host: str = "127.0.0.1", port: int = 0, *, timeout: float = 30
) -> AsyncGenerator[str]:
    """One worker at a time. A replacement starts with a fresh subscription snapshot."""
    manifest = app.manifest
    async with await connect(db_url) as db:
        if await one(db, "SELECT manifest FROM installed") != (manifest,):
            raise ProtocolError("deployment mismatch")
    writer = asyncio.Lock()

    async def handler(socket: ServerConnection) -> None:
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        hello = decode(await asyncio.wait_for(socket.recv(), timeout), "hello")
        if hello.hello.manifest != manifest:
            await socket.close(1008, "manifest mismatch")
            return
        async with writer:
            task = asyncio.create_task(drive(db_url, socket, app, timeout))
            closing = asyncio.create_task(socket.wait_closed())
            try:
                done, _ = await asyncio.wait((task, closing), return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    task.result()
            except ConnectionClosed:
                pass
            finally:
                task.cancel()
                closing.cancel()
                await asyncio.gather(task, closing, return_exceptions=True)

    async with serve(handler, host, port, max_size=8 << 20) as server:
        yield f"ws://{host}:{server.sockets[0].getsockname()[1]}/connect"
