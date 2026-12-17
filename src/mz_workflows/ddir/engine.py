"""Pin a worker to the epoch of its assignment and stream replies into later epochs."""

import asyncio
from collections import defaultdict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from uuid import uuid4

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.runtime.prefix import connect
from mz_workflows.sdk.spans import SPAN, Boundary

from .bridge import Cut, cuts, publish
from .codec import Change, Update
from .deployment import registration, validate
from .inputs import Assignment, Check, Completion, Question, Settlement, Slot, WorkerEvent, changes
from .providers import answers, deliver, history_row
from .server import ROOT, Server, Tail, server

# The pump is the only writer to the dataflow. Each input must advance even on a turn with no
# rows for that input. Otherwise a downstream decision could still be waiting for evidence from
# this epoch.
INPUTS = (
    "authorize",
    "bindings",
    "blocked_sources",
    "branches",
    "budget_policy",
    "calls",
    "capabilities",
    "capacities",
    "compensations",
    "costs",
    "done",
    "evidence",
    "final_names",
    "final_reads",
    "intents",
    "inverses",
    "labels",
    "legs",
    "limits",
    "local_handles",
    "local_names",
    "members",
    "nonce",
    "pages",
    "proposals",
    "quotes",
    "ranges",
    "receipt_uses",
    "references",
    "replies",
    "reports",
    "results",
    "returns",
    "rows",
    "sagas",
    "sample_sources",
    "settlements",
    "slots",
    "step_requests",
    "tracked",
)
PARTS = (
    "types",
    "guards",
    "resolver",
    "inputs",
    "samples",
    "admission",
    "nodes",
    "receipts",
    "graph",
    "providers",
    "allocations",
    "budgets",
    "assignment",
    "delivery",
)
_TEMPLATE = "\n".join((ROOT / f"{part}.ddp").read_text() for part in PARTS)

# The pump follows changes to the tails. Workers ask point questions against the lookups,
# sometimes long after the pump has moved on. That difference determines how much history each
# output must retain.
TAILS = ("assigned", "live", "standing", "bindings", "balances", "allocations", "releases", "history", "policy_errors")
LOOKUPS = ("blocked", "rows", "reuse", "seals", "delivery", "receipts", "range_reuse")


def program(workers: int) -> str:
    """Bound both sorted prefixes by the listener's lifetime slot limit."""
    if workers < 1:
        raise ValueError("workers must be positive")
    return _TEMPLATE.replace("limit WORKERS,", f"limit {workers},")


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
        job = reply.job
        if self.jobs.get(job.slot) != job or bool(job.fn) != isinstance(reply, Completion) or job.epoch >= epoch:
            raise ProtocolError("reply does not match an active assignment")
        del self.jobs[job.slot]
        self.owners.remove(job.owner)


async def invoke(db: Server, socket: ServerConnection, app: App, job: Assignment) -> Completion:
    workflow, key = job.owner
    pin = pb.Frame(
        id=uuid4().hex, read_at=str(job.epoch), invoke=pb.Invoke(owner=f"{workflow}:{key}", fn=job.fn, args=job.args)
    )
    # The ledger records exactly what this invocation was told. Only a result that accounts for
    # those reads and calls can become evidence in the dataflow.
    ledger = Ledger(app, pin.invoke, job.epoch)
    cached = {}
    await socket.send(pin.SerializeToString())
    while True:
        frame = decode(await socket.recv(), "fetch", "lookup", "result", "failure", pin=pin)
        if frame.HasField("failure"):
            raise ProtocolError(f"worker failed: {frame.failure}")
        if frame.HasField("result"):
            return Completion(job, ledger.verify(frame.result), cached, ledger.ranges)
        # A seal is a permanent step result. A reusable answer is still a live dependency, so
        # the ledger needs a handle that a parent can cite in its proof.
        if frame.HasField("lookup"):
            lookup = ledger.check_lookup(frame.lookup)
            question = Question(lookup.fn, lookup.args)
            index = "seals" if lookup.step else ("range_reuse" if lookup.fn == SPAN else "reuse")
            hits = await db.peek(index, job.epoch, (job.owner, question))
            hit = None
            if hits:
                [row] = hits
                value = row.value
                if lookup.span:
                    assert isinstance(value, tuple)
                    stopped, end, state = value
                    assert isinstance(end, int) and isinstance(state, str) and stopped in (0, 1)
                    value = Boundary(bool(stopped), end, state)
                elif not isinstance(value, str):
                    raise ProtocolError("invalid child result")
                if lookup.step:
                    hit = (value,)
                else:
                    eid = uuid4().hex
                    cached[eid] = (question, value)
                    hit = (eid, value)
            await socket.send(reply(pin, found=ledger.found(lookup, hit)))
            continue
        fetch = frame.fetch
        if fetch.effects or fetch.observations:
            await socket.send(reply(pin, values=await answers(db, job.epoch, ledger, fetch)))
            continue
        read = ledger.check_fetch(fetch)
        key = (read.source, read.key)
        # Source readiness also governs keys absent from the row index.
        unavailable, rows = await asyncio.gather(
            db.peek("blocked", job.epoch, read.source),
            db.peek("rows", job.epoch, key),
        )
        blocked, value = 0, None
        if rows:
            [row] = rows
            assert isinstance(row.value, tuple)
            blocked, value = row.value
            if not isinstance(value, str):
                raise ProtocolError("invalid input payload")
        values = ledger.supply(read, value, bool(unavailable or blocked))
        await socket.send(reply(pin, values=values))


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


type Reply = WorkerEvent | asyncio.Future
type Event = Cut | Reply


async def subscribe(url: str, events: asyncio.Queue[Event], initial: tuple[Change, ...]):
    async with await connect(url) as db:
        stream = db.cursor().stream("SUBSCRIBE source_events WITH (PROGRESS)")
        async for cut in cuts(stream, initial):
            await events.put(cut)


async def closed_batches(mirror: AsyncConnection, events: asyncio.Queue[Event]):
    """Attach replies to the first new complete cut covering their source fences."""
    closed = 0
    waiting: list[tuple[int, Reply]] = []
    while True:
        event = await events.get()
        if not isinstance(event, Cut):
            fence = 0
            if not isinstance(event, Slot):
                # The subscription may still be behind a committed source
                # edit. Wait for progress through the read following this reply.
                cursor = await mirror.execute("SELECT mz_now()::text FROM installed")
                [(stamp,)] = await cursor.fetchall()
                fence = int(stamp)
            waiting.append((fence, event))
            continue
        if event.time <= closed:
            if event.rows or event.time < closed:
                raise ProtocolError("input arrived at a closed timestamp")
            continue
        closed = event.time
        ready = [r for fence, r in waiting if fence <= closed]
        waiting = [(fence, r) for fence, r in waiting if fence > closed]
        yield event, ready


def output_batches(tails: dict[str, Tail], epoch: int):
    """A single seal can close several transitions, each with its own pins and mirror commit."""
    by_time: dict[int, dict[str, list[Update]]] = defaultdict(lambda: defaultdict(list))
    for name, tail in tails.items():
        for row in tail.drain(epoch):
            by_time[row.time][name].append(row)
    for stamp in sorted(by_time):
        delta = by_time[stamp]
        for error in delta.pop("policy_errors", []):
            if error.diff > 0:
                raise ValueError(f"ticket {error.key} at {stamp}: {error.value}")
        yield stamp, delta


async def publish_batch(mirror: AsyncConnection, epoch: int, delta: dict[str, list[Update]], history: list[tuple]):
    # Publish a balance and the operations that changed it atomically.
    async with mirror.transaction():
        await publish(mirror, epoch, delta)
        if history:
            async with mirror.cursor() as cur:
                await cur.executemany(
                    "INSERT INTO delivery_log VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", history
                )


async def pump(db: Server, mirror: AsyncConnection, events: asyncio.Queue[Event]):
    tails = {name: await db.tail(name) for name in TAILS}
    slots = {}
    active = Active()
    floor = 0
    drains = []
    async for cut, replies in closed_batches(mirror, events):
        epoch = cut.time
        pending = cut.rows.copy()
        checks = []
        for ticket, event in enumerate(replies, 1):
            if isinstance(event, asyncio.Future):
                drains.append(event)
                continue
            if isinstance(event, Slot):
                slots[event.number] = event.jobs
            elif isinstance(event, Check):
                checks.append(event)
            else:
                active.finish(event, epoch)
            pending.extend(changes(event, ticket, epoch))
        await db.advance(pending, epoch)

        pending_receipt = False
        for stamp, delta in output_batches(tails, epoch):
            assignments = [r for r in delta.pop("assigned", []) if r.diff > 0]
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
                if assigned_at != stamp or row.diff != 1 or slot not in slots:
                    raise ProtocolError("invalid assignment")
                job = Assignment(slot, stamp, (fn, row_key), callee, args)
                active.start(job)
                slots[slot].put_nowait(job)
            allocations = [r for r in delta.pop("allocations", []) if r.diff > 0]
            pending_receipt = bool(allocations) and stamp == epoch
            history = [history_row(row) for row in delta.pop("history", []) if row.diff > 0]
            if history or delta:
                await publish_batch(mirror, stamp, delta, history)
        for check in checks:
            rows = await db.peek("delivery", epoch, check.key)
            if not check.authorized.done():
                check.authorized.set_result(rows)
        # A drain covers this cut. Later timers and source edits can create new work.
        if not pending_receipt and not active.jobs and slots:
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

    # A connection supplies one slot for this session. A named function evaluates a workflow or
    # helper. An empty function name dispatches a provider offer.
    async def drive(socket: ServerConnection, slot: Slot):
        await events.put(slot)
        while True:
            job = await slot.jobs.get()
            async with asyncio.timeout(timeout):
                completion = await invoke(db, socket, app, job) if job.fn else await deliver(socket, app, events, job)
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

    # The installed projection, this runtime and each worker must agree on the manifest. The
    # dataflow relies on the same source names and policies on all three sides.
    async with await connect(db_url) as mirror:
        if await (await mirror.execute("SELECT manifest FROM installed")).fetchall() != [(app.manifest,)]:
            raise ProtocolError("deployment mismatch")
        initial = tuple(registration(app))
        async with server(program(workers), INPUTS, dataflow_workers) as db, asyncio.TaskGroup() as tasks:
            if drain is not None:
                drain.server = db
            sub = tasks.create_task(subscribe(db_url, events, initial))
            engine = tasks.create_task(pump(db, mirror, events))
            try:
                async with serve(handler, host, port, max_size=8 << 20) as ws:
                    yield f"ws://{host}:{ws.sockets[0].getsockname()[1]}/connect"
            finally:
                sub.cancel()
                engine.cancel()
