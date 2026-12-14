"""Collect node evidence over one pinned WebSocket exchange."""

from dataclasses import dataclass, replace
from typing import LiteralString
from uuid import uuid4

import psycopg
from websockets.asyncio.server import ServerConnection

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import Declaration, Ledger, Observation, Proof
from mz_workflows.sdk.app import App
from mz_workflows.sdk.spans import SPAN, Boundary, Span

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


def header(owner: str, proof: Proof) -> tuple:
    span = Span.decode(proof.args)
    answer = Boundary.decode(proof.result) if proof.result is not None else None
    return (
        proof.eid,
        digest("scoped", [owner, span.seed]),
        span.lo,
        span.width,
        span.state,
        answer.end if answer else None,
        answer.stopped if answer else None,
        answer.state if answer else None,
        proof.gap,
    )


async def repair(db: DB, job: Work, blocked: Proof | None = None) -> list[Proof]:
    """Copy the SQL-selected bindings. A blocked child ends its callers' traces."""
    path = await (
        await db.execute(
            "SELECT eid,pos,is_root,replacement,fn,args,result,bindings "
            "FROM repair_path WHERE owner=%s ORDER BY is_root",
            (job.owner,),
        )
    ).fetchall()
    ids = {row[0]: uuid4().hex for row in path}
    if blocked is not None:
        assert job.eid is not None
        ids[job.eid] = blocked.eid
    proofs = []
    for eid, pos, is_root, replacement, fn, args, result, bindings in path:
        p = Proof(fn, args, result if blocked is None else None, eid=ids[eid])
        p.children = {int(i): child for i, child in bindings.items() if blocked is None or int(i) <= pos}
        p.children[pos] = replacement or ids[p.children[pos]]
        # An internal range has no local witnesses or declarations.
        if fn == SPAN and Span.decode(args).width > 1:
            proofs.append(p)
            continue
        p.reads = await (
            await db.execute("SELECT pos,source,k,expected,blocked FROM reads_by_node WHERE eid=%s", (eid,))
        ).fetchall()
        observations = await (
            await db.execute(
                "SELECT pos,fingerprint,provider,args,expected,meter,pool,reserve "
                "FROM observations_by_node WHERE eid=%s",
                (eid,),
            )
        ).fetchall()
        p.observations = [Observation(*o) for o in observations if blocked is None or o[0] < pos]
        if is_root or p.fn == SPAN:
            # Equal helper results preserve the exact decision and its suspension.
            p.receipts = await (
                await db.execute("SELECT pos,operation FROM receipts_by_node WHERE eid=%s", (eid,))
            ).fetchall()
            declarations = await (
                await db.execute(
                    "SELECT pos,resource,kind,action,subkey,payload,budget,bucket,cost,meter,pool,"
                    "reserve,awaited,promote_ms,can_update,saga "
                    "FROM declarations_by_node WHERE eid=%s",
                    (eid,),
                )
            ).fetchall()
            p.declarations = [
                Declaration(*d) if blocked is None else Declaration(*d)._replace(awaited=False)
                for d in declarations
                if blocked is None or d[0] < pos
            ]
            if blocked is None:
                proposal = await one(db, "SELECT step_key FROM proposals_by_node WHERE eid=%s", eid)
                p.proposal = proposal[0] if proposal else None
                timer = await one(db, "SELECT deadline_ms FROM timers_by_node WHERE eid=%s", eid)
                p.deadline = timer[0] if timer else None
            else:
                p.receipts = [r for r in p.receipts if r[0] < pos]
        if blocked is not None:
            p.reads = [read for read in p.reads if read[0] < pos]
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
                if fetch.effects or fetch.observations:
                    if fetch.source or fetch.key:
                        raise ProtocolError("mixed fetch")
                    answers = pb.Values()
                    for declaration in fetch.effects:
                        resource, kind, _ = ledger.bind(ledger.function(fetch.fn), declaration)
                        hit = await one(
                            db,
                            "SELECT operation,result,refusal,acquired_by FROM effect_results "
                            "WHERE resource=%s AND target=%s "
                            "AND (reader IS NULL OR reader=%s) AND (mode IS NULL OR mode=%s)",
                            resource,
                            declaration.payload,
                            job.owner,
                            kind,
                        )
                        answers.answers.append(ledger.answer(declaration, hit))
                    for query in fetch.observations:
                        q = ledger.question(fetch.fn, query)
                        answer = await one(
                            db, "SELECT payload FROM current_answers WHERE fingerprint=%s", q.fingerprint
                        )
                        answers.observations.append(ledger.observed(fetch.fn, q, answer))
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
                if frame.lookup.fn == SPAN:
                    seed = digest("scoped", [job.owner, Span.decode(frame.lookup.args).seed])
                    if await one(db, "SELECT seed FROM known_seeds WHERE seed=%s", seed) is None:
                        await socket.send(reply(pin, found=ledger.found(frame.lookup, None, cold=True)))
                        continue
                if frame.lookup.step:
                    hit = await one(db, "SELECT result FROM step_values WHERE step_key=%s", key)
                else:
                    hit = await one(db, "SELECT eid,result FROM reusable WHERE node_key=%s", key)
                await socket.send(reply(pin, found=ledger.found(frame.lookup, hit)))
            case "failure":
                raise ProtocolError(f"worker failed: {frame.failure}")
            case "result":
                return ledger.verify(frame.result)


async def compose(db: DB, socket: ServerConnection, app: App, job: Work) -> list[Proof]:
    """Record the SQL-selected halves, or expand only the first missing range."""
    plan = await one(
        db, "SELECT left_id,right_id,result,right_input FROM span_plan WHERE owner=%s AND eid=%s", job.owner, job.eid
    )
    if not plan or not job.args:
        raise ProtocolError("missing composition")
    left, right, result, incoming = plan
    parent = Proof(SPAN, job.args, result)
    if left:
        parent.children[0] = left
    if right:
        parent.children[1] = right
    if result is not None:
        return [parent]
    span = Span.decode(job.args)
    missing = span.half(Boundary(False, span.lo + span.width // 2, incoming) if left else None)
    proofs = await invoke(db, socket, app, replace(job, fn=SPAN, args=missing.encode()))
    if proofs[-1].result is None:
        parent.children[len(parent.children)] = proofs[-1].eid
        proofs.append(parent)
        proofs.extend(await repair(db, job, parent))
    return proofs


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
        case "compose":
            proofs = await compose(db, socket, app, job)
        case "repair":
            proofs = await repair(db, job)
        case "withdraw":
            assert job.args
            proofs = [Proof(job.workflow, "null", None, reads=[(-1, job.args, job.key, None, False)])]
        case _:
            raise ProtocolError("unknown work")
    return job, proofs
