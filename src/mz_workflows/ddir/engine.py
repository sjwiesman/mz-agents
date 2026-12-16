"""Pin a worker to the epoch of its assignment and stream replies into later epochs."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import uuid4

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import FinalProof, Ledger, Proof
from mz_workflows.runtime.prefix import connect

from .admission import decision, internal, project, sampling
from .bridge import Cut, cuts, publish, validate
from .codec import Update
from .providers import MAINTAIN, Check, Settlement, answers, costs, deliver, intents, local_history
from .server import RESOLVER, ROOT, Server, pulse, server

INPUTS = 30


def _load() -> str:
    """Expand one pure fit rule at the three causally ordered decision points."""
    order = (
        "inputs",
        "samples",
        "resources",
        "finals",
        "nodes",
        "receipts",
        "graph",
        "providers",
        "operations",
        "dispatch",
        "assignment",
    )
    parts = [RESOLVER, *((ROOT / f"{part}.ddp").read_text() for part in order)]
    fit = (ROOT / "fit.ddp").read_text()
    for stage in ("final", "local", "service"):
        parts = [s.replace(f"-- FIT {stage}", fit.replace("STAGE", stage)) for s in parts]
    return "\n".join(parts)


_TEMPLATE = _load()
TAILS = ("assigned", "live", "standing", "bindings", "balances", "allocations", "next_timer")
LOOKUPS = ("blocked", "duplicates", "rows", "reuse", "seals", "offers", "receipts", "limits")


def program(workers: int) -> str:
    """Bound both sorted prefixes by the listener's lifetime slot limit."""
    if workers < 1:
        raise ValueError("workers must be positive")
    return _TEMPLATE.replace("limit WORKERS,", f"limit {workers},")


@dataclass(frozen=True)
class Assignment:
    slot: int
    epoch: int
    millis: int
    owner: tuple[str, str]
    fn: str
    args: str


type Question = tuple[str, str]


@dataclass
class Completion:
    job: Assignment
    proofs: list[Proof]
    cached: dict[str, tuple[Question, str]]

    def question(self, node: Proof) -> Question:
        return (node.fn, "" if node.fn == self.job.owner[0] else node.args)

    def changes(self, ticket: int, epoch: int, app: App):
        job = self.job
        yield from pulse(8, (job.slot, job.epoch), (), epoch)
        yield from pulse(14, ticket, job.owner, epoch)

        if isinstance(root := self.proofs[-1], FinalProof):
            yield from decision(app, job, root, ticket, epoch)
            return

        # The ledger validates exact handles. Project them to stable questions
        # only after verification. Repeated calls can share the same answer.
        answers = {**self.cached, **{n.eid: (self.question(n), n.result or "") for n in self.proofs}}
        unique = {}
        for node in self.proofs:
            q = self.question(node)
            if q in unique and unique[q].result != node.result:
                raise ProtocolError("inconsistent results for one question")
            unique[q] = node
        for q, node in unique.items():
            yield from pulse(4, ticket, (q, (node.result or "", node.deadline or 0, int(node.gap))), epoch)
            for pos, source, key, value, blocked in node.reads:
                yield from pulse(5, ticket, (q, (pos, source, key, value or "", int(blocked))), epoch)
            for d in node.declarations:
                for lane, n in (d.allocation or {}).items():
                    if sample := sampling(app, d, lane):
                        yield from pulse(26, ticket, (q, (d.resource, d.payload, lane, n, sample)), epoch)
            for cost in costs(node, app):
                r, kind, target, lane, amount, mode = cost
                yield from internal(app, lane, epoch)
                if kind == MAINTAIN:
                    yield from internal(app, "/" + lane, epoch)
                yield from pulse(13, ticket, (q, (r, target, lane, amount, mode)), epoch)
            for intent in intents(node, app):
                yield from pulse(11, ticket, (q, intent), epoch)
            for pos, child in node.children.items():
                target, result = answers[child]
                seal = node.proposal is not None and pos == max(node.children)
                yield from pulse(10, ticket, (q, (pos, target, result, int(seal))), epoch)


class Active:
    """Only exact assignments may supply a ticket or settle a reservation."""

    def __init__(self):
        self.jobs: dict[int, Assignment] = {}
        self.owners: set[tuple[str, str]] = set()

    def start(self, job: Assignment):
        if job.slot in self.jobs or job.owner in self.owners or job.epoch <= 0:
            raise ProtocolError("duplicate or invalid assignment")
        self.jobs[job.slot] = job
        self.owners.add(job.owner)

    def finish(self, reply: Completion | Settlement, epoch: int):
        if isinstance(reply, Completion):
            job = self.jobs.get(reply.job.slot)
            matches = job == reply.job and bool(reply.job.fn)
        else:
            job = self.jobs.get(reply.slot)
            matches = job is not None and not job.fn and job.epoch == reply.assignment and job.args == reply.resource
        if not matches or job is None or job.epoch >= epoch:
            raise ProtocolError("reply does not match an active assignment")
        del self.jobs[job.slot]
        self.owners.remove(job.owner)


async def invoke(db: Server, socket: ServerConnection, app: App, job: Assignment) -> Completion:
    workflow, key = job.owner
    pin = pb.Frame(
        id=uuid4().hex, read_at=str(job.millis), invoke=pb.Invoke(owner=f"{workflow}:{key}", fn=job.fn, args=job.args)
    )
    ledger = Ledger(app, pin.invoke, job.millis)
    cached = {}
    await socket.send(pin.SerializeToString())
    while True:
        frame = decode(await socket.recv(), "fetch", "lookup", "result", "failure", pin=pin)
        if frame.HasField("failure"):
            raise ProtocolError(f"worker failed: {frame.failure}")
        if frame.HasField("result"):
            return Completion(job, ledger.verify(frame.result), cached)
        if frame.HasField("lookup"):
            lookup = frame.lookup
            ledger.check_lookup(lookup)
            question = (lookup.fn, lookup.args)
            hits = await db.peek("seals" if lookup.step else "reuse", job.epoch, (job.owner, question))
            hit = None
            if hits:
                [row] = hits
                if not isinstance(row.value, str):
                    raise ProtocolError("invalid child result")
                if lookup.step:
                    hit = (row.value,)
                else:
                    eid = uuid4().hex
                    cached[eid] = (question, row.value)
                    hit = (eid, row.value)
            await socket.send(reply(pin, found=ledger.found(lookup, hit)))
            continue
        fetch = frame.fetch
        if fetch.effects or fetch.observations:
            await socket.send(reply(pin, values=await answers(db, job.epoch, ledger, fetch)))
            continue
        ledger.check_fetch(fetch)
        key = (fetch.source, fetch.key)
        unavailable, duplicate, rows = await asyncio.gather(
            db.peek("blocked", job.epoch, fetch.source),
            db.peek("duplicates", job.epoch, key),
            db.peek("rows", job.epoch, key),
        )
        value = rows[0].value if rows else None
        if value is not None and not isinstance(value, str):
            raise ProtocolError("invalid input payload")
        values = ledger.supply(fetch, value, bool(unavailable or duplicate))
        await socket.send(reply(pin, values=values))


@dataclass
class Slot:
    number: int
    jobs: asyncio.Queue[Assignment]


class Drain:
    """Wait for input progress and quiescence in an embedded runtime."""

    events: asyncio.Queue
    server: Server

    async def witnesses(self, source: str):
        rows = await self.server.peek("witnesses", self.server.epoch, source)
        return {v[0]: (v[1], v[2]) for r in rows if isinstance(v := r.value, tuple)}

    async def wait(self):
        done = asyncio.get_running_loop().create_future()
        await self.events.put(done)
        await done


type Event = Cut | Slot | Completion | Check | Settlement | asyncio.Future


async def subscribe(url: str, events: asyncio.Queue[Event]):
    async with await connect(url) as db:
        stream = db.cursor().stream("SUBSCRIBE input_rows WITH (PROGRESS)")
        async for cut in cuts(stream):
            await events.put(cut)


async def pump(app: App, db: Server, mirror: AsyncConnection, events: asyncio.Queue[Event]):
    tails = {name: await db.tail(name) for name in TAILS}
    slots = {}
    active = Active()
    pending = [(3, Update(fn.driver.name, (fn.name, fn.source))) for fn in app.functions.values() if fn.driver]
    pending.extend((22, Update(fn.name)) for fn in app.functions.values() if fn.final)
    pending.extend((23, Update(a.name)) for a in app.actions.values() if a.local)
    pending.extend(
        (28, Update(a.name, (a.inverse_of.name, "null"))) for a in app.actions.values() if a.local and a.inverse_of
    )
    feedback = False
    millis = clock = 0
    due = None
    floor = 0
    replies = []
    drains = []
    barrier = 0
    while True:
        event = Cut(millis, []) if feedback else await events.get()
        if isinstance(event, Cut):
            millis = event.time
            if (
                not feedback
                and not event.rows
                and clock
                and not (due and due <= millis)
                and not (replies and barrier <= millis)
            ):
                continue
            pending.extend(event.rows)
            pending.extend(project(app, event.rows, db.epoch + 1))
        elif isinstance(event, Slot):
            slots[event.number] = event.jobs
            pending.append((7, Update(event.number)))
        else:
            replies.append(event)
            # A returned proof must see all source edits already committed
            # when it arrived. This barrier never changes its read pin.
            cursor = await mirror.execute("SELECT mz_now()::text FROM installed")
            [(stamp,)] = await cursor.fetchall()
            barrier = int(stamp)
            if millis < barrier:
                continue
        if not millis:
            continue
        checks = []
        history = []
        if replies and millis >= barrier:
            for ticket, completion in enumerate(replies, 1):
                if isinstance(completion, Check):
                    checks.append(completion)
                elif isinstance(completion, asyncio.Future):
                    drains.append(completion)
                elif isinstance(completion, Settlement):
                    active.finish(completion, db.epoch + 1)
                    pending.extend(completion.changes(db.epoch + 1, millis))
                    if completion.history:
                        history.append((*completion.history, millis))
                else:
                    active.finish(completion, db.epoch + 1)
                    pending.extend(completion.changes(ticket, db.epoch + 1, app))
            replies.clear()
        if millis != clock:
            if clock:
                pending.append((6, Update((), clock, -1)))
            pending.append((6, Update((), millis)))
            clock = millis
        epoch = db.epoch + 1
        pending.extend(pulse(9, (), epoch, epoch))
        if app.resources:
            pending.extend(pulse(25, (), (uuid4().hex, "insufficient capacity"), epoch))
        await db.advance(pending)
        pending.clear()
        delta = {name: tail.drain(epoch) for name, tail in tails.items()}
        for row in sorted(delta.pop("next_timer"), key=lambda r: r.diff):
            assert isinstance(row.value, int)
            due = row.value if row.diff > 0 else None
        assignments = [r for r in delta.pop("assigned") if r.diff > 0]
        for row in assignments:
            assert isinstance(row.key, tuple) and isinstance(row.value, tuple)
            slot, assigned_at = row.key
            owner, target = row.value
            assert isinstance(slot, int) and isinstance(target, tuple)
            callee, args = target
            assert isinstance(callee, str) and isinstance(args, str)
            assert isinstance(owner, tuple) and len(owner) == 2
            fn, row_key = owner
            assert isinstance(fn, str) and isinstance(row_key, str)
            if assigned_at != epoch or row.time != epoch or row.diff != 1 or slot not in slots:
                raise ProtocolError("invalid assignment")
            job = Assignment(slot, epoch, millis, (fn, row_key), callee, args)
            active.start(job)
            slots[slot].put_nowait(job)
        for check in checks:
            rows = await db.peek("offers", epoch, check.resource)
            if not check.authorized.done():
                check.authorized.set_result(bool(rows and rows[0].value == check.expected))
        feedback = False
        for row in delta.pop("allocations"):
            if row.diff > 0:
                feedback = True
                history.append(local_history(row, epoch, millis))
        if history:
            async with mirror.transaction():
                await publish(mirror, epoch, delta)
                async with mirror.cursor() as cur:
                    await cur.executemany(
                        "INSERT INTO delivery_log VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", history
                    )
        else:
            await publish(mirror, epoch, delta)
        if not feedback and not active.jobs and slots:
            for drain in drains:
                if not drain.done():
                    drain.set_result(None)
            drains.clear()
        # Tails through E are drained and every assignment is registered.
        # Only fetch arrangements need to retain older snapshots.
        oldest = min((job.epoch for job in active.jobs.values()), default=epoch)
        trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "witnesses")]
        if oldest > floor:
            trims.extend(f"trim mw::{name} {oldest}" for name in LOOKUPS)
            floor = oldest
        await db.request("\n".join(["open", *trims, "shut"]))


@asynccontextmanager
async def listen(
    app: App,
    db_url: str,
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    timeout: float = 30,
    workers: int = 1,
    dataflow_workers: int = 1,
    drain: Drain | None = None,
) -> AsyncGenerator[str]:
    validate(app)
    if min(workers, dataflow_workers) < 1:
        raise ValueError("workers must be positive")
    events = asyncio.Queue[Event](maxsize=256)
    connected = 0
    if drain is not None:
        drain.events = events

    async def drive(socket: ServerConnection, slot: Slot):
        await events.put(slot)
        while True:
            job = await slot.jobs.get()
            async with asyncio.timeout(timeout):
                completion = (
                    await invoke(db, socket, app, job) if job.fn else await deliver(db, socket, app, events, job)
                )
            await events.put(completion)

    async def handler(socket: ServerConnection):
        nonlocal connected
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        hello = decode(await asyncio.wait_for(socket.recv(), timeout), "hello")
        if hello.hello.manifest != app.manifest or connected >= workers:
            await socket.close(1008, "manifest mismatch or no slot")
            return
        connected += 1
        task = tasks.create_task(drive(socket, Slot(connected, asyncio.Queue())))
        try:
            await socket.wait_closed()
        finally:
            task.cancel()

    async with await connect(db_url) as mirror:
        if await (await mirror.execute("SELECT manifest FROM installed")).fetchall() != [(app.manifest,)]:
            raise ProtocolError("deployment mismatch")
        async with server(program(workers), INPUTS, dataflow_workers) as db, asyncio.TaskGroup() as tasks:
            if drain is not None:
                drain.server = db
            sub = tasks.create_task(subscribe(db_url, events))
            engine = tasks.create_task(pump(app, db, mirror, events))
            try:
                async with serve(handler, host, port, max_size=8 << 20) as ws:
                    yield f"ws://{host}:{ws.sockets[0].getsockname()[1]}/connect"
            finally:
                sub.cancel()
                engine.cancel()
