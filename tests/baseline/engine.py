"""Optimistic publication and admission of materialized work. Each notification triggers a fresh indexed lookup."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import LiteralString
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import Declaration, Ledger, Observation, Proof, node_key
from mz_workflows.sdk.app import App, encode
from mz_workflows.sdk.spans import SPAN, Boundary, Span
from tests.baseline.certification import Contended, Keys, certify
from tests.baseline.dispatch import Dispatch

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
    # A proof batch can exceed the statement limit. Split on row boundaries
    # inside the caller's transaction so every edge appears with its proof.
    prefix = sql.SQL("INSERT INTO {} VALUES ").format(sql.Identifier(table))
    values = []
    size = 0
    for row in rows:
        value = sql.SQL("({})").format(sql.SQL(",").join(map(sql.Literal, row)))
        length = len(value.as_bytes(db)) + 1
        if values and size + length > 900_000:
            await db.execute(prefix + sql.SQL(",").join(values))
            values.clear()
            size = 0
        values.append(value)
        size += length
    if values:
        await db.execute(prefix + sql.SQL(",").join(values))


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


def legacy_lane(quotes, lane):
    return quotes.get(lane, (None, "", 1))


def legacy_declaration(d: Declaration):
    return (*d[:6], *legacy_lane(d.quotes, "business"), *legacy_lane(d.quotes, "provider"), d.awaited)


def lanes(**quotes):
    return {lane: value for lane, value in quotes.items() if value[0] is not None}


async def append(db: DB, job: Work, proofs: list[Proof]) -> None:
    async with db.transaction():
        await insert(
            db, "evaluations", [(p.eid, node_key(job.owner, p.fn, p.args), p.fn, p.args, p.result) for p in proofs]
        )
        await insert(db, "witnesses", [(p.eid, *r) for p in proofs for r in p.reads])
        await insert(db, "children", [(p.eid, i, c) for p in proofs for i, c in p.children.items()])
        await insert(
            db,
            "observation_reads",
            [(p.eid, *r[:5], *legacy_lane(r.quotes, "provider")) for p in proofs for r in p.observations],
        )
        await insert(db, "spans", [(*header(job.owner, p), job.owner, job.seq) for p in proofs if p.fn == SPAN])
        await insert(db, "proposals", [(p.eid, p.proposal) for p in proofs if p.proposal])
        await insert(
            db,
            "declarations",
            [(p.eid, *legacy_declaration(d)) for p in proofs for d in p.declarations],
        )
        await insert(db, "receipt_reads", [(p.eid, *r) for p in proofs for r in p.receipts])
        await insert(db, "timers", [(p.eid, p.deadline) for p in proofs if p.deadline is not None])
        root = proofs[-1]
        if root.fn == job.workflow:
            departed = job.action == "withdraw"
            await insert(db, "attempts", [(job.owner, job.seq + 1, root.eid, job.workflow, job.key, departed)])
            if departed:
                await insert(db, "acceptances", [(job.owner, job.seq + 1)])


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
        p.observations = [
            Observation(*o[:5], lanes(provider=o[5:])) for o in observations if blocked is None or o[0] < pos
        ]
        if is_root or p.fn == SPAN:
            # Equal helper results preserve the exact decision and its suspension.
            p.receipts = await (
                await db.execute("SELECT pos,operation FROM receipts_by_node WHERE eid=%s", (eid,))
            ).fetchall()
            declarations = await (
                await db.execute(
                    "SELECT pos,resource,kind,action,subkey,payload,budget,bucket,cost,meter,pool,reserve,awaited "
                    "FROM declarations_by_node WHERE eid=%s",
                    (eid,),
                )
            ).fetchall()
            p.declarations = [
                Declaration(*d[:6], lanes(business=d[6:9], provider=d[9:12]), awaited=d[12] and blocked is None)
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
                        resource = ledger.bind(ledger.function(fetch.fn), declaration).resource
                        hit = await one(
                            db,
                            "SELECT r.operation,r.result,r.refusal,c.owner FROM effect_results r "
                            "LEFT JOIN confirmed c USING (resource,operation) "
                            "WHERE r.resource=%s AND r.target=%s",
                            resource,
                            declaration.payload,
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


async def record(
    db: DB,
    app: App,
    operation: str,
    action: str,
    outcome: pb.Outcome,
    evidence: str,
    attempt: str | None = None,
    units: int | None = None,
) -> None:
    match outcome.WhichOneof("status"):
        case "result":
            schema = app.actions[action].result
            value = encode(schema, schema.validate_json(outcome.result, strict=True))
            await insert(db, "outcomes", [(operation, value, None, evidence, attempt, units)])
        case "refusal":
            await insert(db, "outcomes", [(operation, None, outcome.refusal, evidence, attempt, units)])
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


async def save_answer(
    db: DB, row: dict, payload: str | None, lifetime: int | None, settlement: tuple | None = None
) -> None:
    """Only a live generation can install an answer. Stale calls still pay their provider bill."""
    due = None
    if payload is not None:
        # The indexed check must precede the insert-only transaction.
        due = await one(db, "SELECT generation,mz_now()::text FROM needed_calls WHERE fingerprint=%s", row["resource"])
    async with db.transaction():
        if settlement:
            await insert(db, "settlements", [settlement])
        if due and due[0] == row["seq"]:
            expiry = int(due[1]) + lifetime if lifetime is not None else None
            await insert(db, "answers", [(uuid4().hex, row["resource"], due[0], payload, expiry)])


async def settle(db: DB, app: App, row: dict, attempt: str, outcome: pb.Outcome) -> None:
    status = outcome.WhichOneof("status")
    if not status:
        raise ProtocolError("missing outcome")
    units = outcome.usage if outcome.HasField("usage") else row["reserve"]
    if units < 0:
        raise ProtocolError("negative usage")
    last = row["attempt_no"] >= row["max_attempts"]
    if row["kind"] == "observe":
        # The answer and settlement survive together. A disconnected read
        # can repeat within its bound even without a provider guarantee.
        payload = lifetime = None
        if status == "result":
            schema = app.observables[row["action"]].result
            payload = "+" + encode(schema, schema.validate_json(outcome.result, strict=True))
            lifetime = row["ttl_ms"]
        elif status == "refusal":
            payload = "-" + outcome.refusal
        elif last:
            payload = "-" + (outcome.retryable or "observation unavailable")
            lifetime = row["cooldown_ms"]
        await save_answer(db, row, payload, lifetime, (attempt, status, units))
        return

    if status == "retryable" and last:
        outcome = pb.Outcome(refusal=outcome.retryable)
        status = "refusal"
    if status == "result" or (status == "refusal" and not row["uncertain"]):
        await record(db, app, row["job"], row["action"], outcome, "worker", attempt, units)
    else:
        await insert(db, "settlements", [(attempt, status, units)])


async def provider(db: DB, owner: str, resource: str | None = None) -> dict | None:
    async with db.cursor(row_factory=dict_row) as cur:
        if resource is None:
            await cur.execute("SELECT * FROM ready_requests WHERE owner=%s LIMIT 1", (owner,))
        else:
            await cur.execute(
                "SELECT *,mz_now()::text AS stamp FROM provider_work WHERE owner=%s AND resource=%s LIMIT 1",
                (owner, resource),
            )
        return await cur.fetchone()


def charges(row: dict) -> Keys:
    keys = set()
    if row["business_key"] is not None:
        keys.add(("business", row["business_key"]))
    if row["meter_key"] is not None:
        keys.add((row["meter_lane"], row["meter_key"]))
    return keys


async def reserve(db: DB, owner: str, hint: dict) -> tuple[dict, str, pb.Frame] | bool:
    """Only a fresh read of the certified resource and buckets can authorize a send."""
    row = await provider(db, owner, hint["resource"])
    if not row or charges(row) != charges(hint):
        return True
    attempt = uuid4().hex
    now = int(row["stamp"])
    reading = row["kind"] == "observe"
    if row["blocked"]:
        exhausted = row["blocked"] == "exhausted"
        reason = "observation unavailable" if exhausted else "request exceeds budget capacity"
        if reading:
            await save_answer(db, row, "-" + reason, row["cooldown_ms"] if exhausted else None)
        else:
            await insert(db, "rejections", [(attempt, row["resource"], row["target"], reason)])
        return True

    if row["job"] is None:
        row["job"] = attempt
        await insert(
            db,
            "operations",
            [
                (
                    attempt,
                    row["resource"],
                    row["seq"],
                    owner,
                    row["kind"],
                    row["action"],
                    row["subkey"],
                    row["target"],
                    row["previous"],
                    row["receipt"],
                    row["budget"],
                    row["bucket"],
                    row["cost"],
                    row["meter"],
                    row["pool"],
                    row["reserve"],
                    now,
                )
            ],
        )
    else:
        await insert(
            db,
            "reservations",
            [
                (
                    attempt,
                    row["job"],
                    row["attempt_no"],
                    now,
                    row["meter"],
                    row["pool"],
                    row["reserve"],
                    row["target"] is None,
                )
            ],
        )

    if reading:
        query = pb.Query(name=row["action"], args=row["target"])
        frame = pb.Frame(
            id=attempt, observe=pb.Observe(query=query, fingerprint=row["resource"], generation=row["seq"])
        )
    else:
        request = pb.Act(
            operation=row["job"],
            owner=owner,
            action=row["action"],
            key=row["subkey"],
            target=row["target"],
            previous=row["previous"],
            receipt=row["receipt"],
        )
        frame = pb.Frame(id=attempt, act=request)
    return row, attempt, frame


async def admit(db: DB, socket: ServerConnection, app: App, owner: str) -> bool:
    hint = await provider(db, owner)
    if not hint:
        return False
    # The executor retains authority over the owner and resource through
    # settlement. A budget bucket only needs exclusion until the durable
    # reservation is visible. Independent providers can overlap their calls.
    async with certify(db, {("owner", owner), ("resource", hint["resource"])}, phase="owner"):
        keys = charges(hint)
        async with certify(db, keys, phase="reserve"):
            reserved = await reserve(db, owner, hint)
        if isinstance(reserved, bool):
            return reserved
        row, attempt, frame = reserved
        if frame.HasField("act") and row["uncertain"]:
            # Both reservation and bucket closure can consume the remaining
            # deduplication window. Check after the final coordination write.
            stamp = await one(db, "SELECT mz_now()::text FROM installed")
            if stamp is None or int(stamp[0]) >= row["until_ms"]:
                return True
        await socket.send(frame.SerializeToString())
        answer = decode(await socket.recv(), "outcome", pin=frame)
        async with certify(db, keys, phase="settle"):
            await settle(db, app, row, attempt, answer.outcome)
        return True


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
        if await one(db, "SELECT 1 FROM sealable WHERE owner=%s LIMIT 1", owner):
            async with certify(db, {("owner", owner)}, phase="owner"):
                seal = await one(db, "SELECT step_key,result FROM sealable WHERE owner=%s LIMIT 1", owner)
                if seal:
                    await insert(db, "seals", [seal])
            return True
        return await admit(db, socket, app, owner)
    job, proofs = work
    # Private evaluation never needs exclusive ownership. A concurrent
    # successor invalidates our predecessor. Proofs for obsolete inputs
    # remain subject to SQL witness validation before publication.
    async with certify(db, {("owner", owner)}, phase="owner"):
        cut = await one(db, "SELECT stamp FROM last_sweep")
        if cut and cut[0] is not None and int(job.read_at) <= cut[0]:
            return True
        if job.action in ("publish", "withdraw"):
            current = await one(db, "SELECT seq,action,eid FROM work WHERE owner=%s", owner)
            if current != (job.seq, job.action, job.eid):
                return True
        else:
            current = await one(db, "SELECT seq FROM latest WHERE owner=%s", owner)
            if (current or (0,))[0] != job.seq:
                return True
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


async def subscribe(db_url: str, dispatch: Dispatch) -> None:
    async with await connect(db_url) as sub, sub.cursor() as cur:
        async for _, diff, owner, *_ in cur.stream("SUBSCRIBE dispatch"):
            if diff > 0:
                await dispatch.hint(owner)
        raise ConnectionError("dispatch subscription ended")


async def drive(db_url: str, socket: ServerConnection, app: App, timeout: float, dispatch: Dispatch) -> None:
    # A socket owns its pin connection. Requeue after one step so a busy
    # owner cannot monopolize a worker or miss stable, unchanged work rows.
    async with dispatch.slots, await connect(db_url) as db:
        while True:
            owner = await dispatch.take()
            revisit = True
            try:
                async with asyncio.timeout(timeout):
                    revisit = await step(db, socket, app, owner)
            except Contended:
                revisit = False
            finally:
                dispatch.finish(owner, revisit)


@asynccontextmanager
async def listen(
    app: App, db_url: str, host: str = "127.0.0.1", port: int = 0, *, timeout: float = 30, workers: int = 1
) -> AsyncGenerator[str]:
    """Admit up to workers matching connections. Each socket serves one owner at a time."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    manifest = app.manifest
    async with await connect(db_url) as db:
        if await one(db, "SELECT manifest FROM installed") != (manifest,):
            raise ProtocolError("deployment mismatch")
    dispatch = Dispatch(workers)

    async def handler(socket: ServerConnection) -> None:
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        hello = decode(await asyncio.wait_for(socket.recv(), timeout), "hello")
        if hello.hello.manifest != manifest:
            await socket.close(1008, "manifest mismatch")
            return
        task = asyncio.create_task(drive(db_url, socket, app, timeout, dispatch))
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

    async with asyncio.TaskGroup() as tasks:
        sub = tasks.create_task(subscribe(db_url, dispatch))
        try:
            async with serve(handler, host, port, max_size=8 << 20) as server:
                yield f"ws://{host}:{server.sockets[0].getsockname()[1]}/connect"
        finally:
            sub.cancel()
