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
from mz_workflows.runtime.evidence import Ledger, Proof
from mz_workflows.runtime.prefix import connect

from .bridge import Cut, cuts, publish, validate
from .codec import Update
from .server import RESOLVER, ROOT, Server, pulse, server

PROGRAM = RESOLVER + (ROOT / "graph.ddp").read_text() + (ROOT / "assignment.ddp").read_text()
TAILS = ("assigned", "live", "standing", "next_timer")
LOOKUPS = ("blocked", "duplicates", "rows")


@dataclass(frozen=True)
class Assignment:
    slot: int
    epoch: int
    millis: int
    owner: tuple[str, str]
    driver: str


@dataclass
class Completion:
    job: Assignment
    proof: Proof

    def changes(self, ticket: int, epoch: int):
        job, proof = self.job, self.proof
        yield from pulse(8, (job.slot, job.epoch), (), epoch)
        yield from pulse(0, (ticket, job.owner, 1), (job.epoch, epoch, proof.eid), epoch)
        yield from pulse(4, ticket, (proof.result or "", proof.deadline or 0), epoch)
        for pos, source, key, value, blocked in proof.reads:
            yield from pulse(5, ticket, (pos, source, key, value or "", int(blocked)), epoch)


async def invoke(db: Server, socket: ServerConnection, app: App, job: Assignment) -> Completion:
    fn, key = job.owner
    # Only the source clock crosses the SDK boundary. The connected worker
    # cannot select a snapshot by changing the time in a Fetch message.
    pin = pb.Frame(
        id=uuid4().hex, read_at=str(job.millis), invoke=pb.Invoke(owner=f"{fn}:{key}", fn=fn, args=job.driver)
    )
    ledger = Ledger(app, pin.invoke, job.millis)
    await socket.send(pin.SerializeToString())
    while True:
        frame = decode(await socket.recv(), "fetch", "result", "failure", pin=pin)
        if frame.HasField("failure"):
            raise ProtocolError(f"worker failed: {frame.failure}")
        if frame.HasField("result"):
            proofs = ledger.verify(frame.result)
            if len(proofs) != 1:
                raise ProtocolError("expected one root")
            return Completion(job, proofs[0])
        fetch = frame.fetch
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


type Event = Cut | Slot | Completion


async def subscribe(url: str, events: asyncio.Queue[Event]):
    async with await connect(url) as db:
        stream = db.cursor().stream("SUBSCRIBE input_rows WITH (PROGRESS)")
        async for cut in cuts(stream):
            await events.put(cut)


async def pump(app: App, db: Server, mirror: AsyncConnection, events: asyncio.Queue[Event]):
    tails = {name: await db.tail(name) for name in TAILS}
    slots = {}
    pins = {}
    pending = [(3, Update(fn.driver.name, fn.name)) for fn in app.functions.values() if fn.driver]
    millis = clock = 0
    due = None
    floor = 0
    replies = []
    barrier = 0
    while True:
        event = await events.get()
        if isinstance(event, Cut):
            millis = event.time
            if not event.rows and clock and not (due and due <= millis) and not (replies and barrier <= millis):
                continue
            pending.extend(event.rows)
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
        if replies and millis >= barrier:
            for ticket, completion in enumerate(replies, 1):
                pending.extend(completion.changes(ticket, db.epoch + 1))
                del pins[completion.job.slot]
            replies.clear()
        while True:
            if millis != clock:
                if clock:
                    pending.append((6, Update((), clock, -1)))
                pending.append((6, Update((), millis)))
                clock = millis
            epoch = db.epoch + 1
            pending.extend(pulse(9, (), epoch, epoch))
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
                owner, driver = row.value
                assert isinstance(slot, int) and isinstance(driver, str)
                assert isinstance(owner, tuple) and len(owner) == 2
                fn, row_key = owner
                assert isinstance(fn, str) and isinstance(row_key, str)
                if assigned_at != epoch or row.time != epoch or slot in pins:
                    raise ProtocolError("invalid assignment")
                pins[slot] = epoch
                slots[slot].put_nowait(Assignment(slot, epoch, millis, (fn, row_key), driver))
            await publish(mirror, epoch, delta)
            # Tails through E are drained and every assignment is registered.
            # Only fetch arrangements need to retain older snapshots.
            oldest = min(pins.values(), default=epoch)
            trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "current", "retry")]
            if oldest > floor:
                trims.extend(f"trim mw::{name} {oldest}" for name in LOOKUPS)
                floor = oldest
            await db.request("\n".join(["open", *trims, "shut"]))
            if not assignments or len(pins) == len(slots):
                break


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
) -> AsyncGenerator[str]:
    validate(app)
    if min(workers, dataflow_workers) < 1:
        raise ValueError("workers must be positive")
    events = asyncio.Queue[Event](maxsize=256)
    connected = 0

    async def drive(socket: ServerConnection, slot: Slot):
        await events.put(slot)
        while True:
            job = await slot.jobs.get()
            async with asyncio.timeout(timeout):
                completion = await invoke(db, socket, app, job)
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
        async with server(PROGRAM, 10, dataflow_workers) as db, asyncio.TaskGroup() as tasks:
            sub = tasks.create_task(subscribe(db_url, events))
            engine = tasks.create_task(pump(app, db, mirror, events))
            try:
                async with serve(handler, host, port, max_size=8 << 20) as ws:
                    yield f"ws://{host}:{ws.sockets[0].getsockname()[1]}/connect"
            finally:
                sub.cancel()
                engine.cancel()
