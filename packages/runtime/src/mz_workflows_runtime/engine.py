"""Pin a worker to the epoch of its assignment and stream replies into later epochs."""

import asyncio
from collections import defaultdict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve

from mz_workflows_contracts.protocol.session import VERSION, ProtocolError, decode

from .bridge import Cut, cuts, publish
from .codec import Change, Update, checked
from .deployment import installed, registration
from .inputs import AssignmentId, Authorize, Command, Evaluation, Service, Slot, Stage, WorkerEvent, changes
from .prefix import connect
from .programs import DEFINITIONS, PARTS, source
from .providers import COMMAND, deliver, finding, history_row
from .registry import Deployed
from .server import Server, Tail, server
from .stream import invoke

# The pump is the only writer to the dataflow. Each input must advance even on a turn with no
# rows for that input. Otherwise a downstream decision could still be waiting for evidence from
# this epoch.
INPUTS = (
    "authorize",
    "bindings",
    "blocked_sources",
    "branch",
    "by_hand",
    "capabilities",
    "constants",
    "end",
    "facts",
    "final_names",
    "finish",
    "hidden",
    "hit",
    "intent",
    "inverses",
    "item",
    "labels",
    "link",
    "local_names",
    "lookups",
    "members",
    "nonce",
    "observation",
    "pages",
    "pools",
    "proposal",
    "read",
    "reports",
    "reread",
    "reverse",
    "rows",
    "rule",
    "sagas",
    "sample_sources",
    "service_done",
    "settlements",
    "slots",
    "stock",
    "tracked",
    "use",
)
_TEMPLATE = source(*DEFINITIONS, *(f"program/{part}" for part in PARTS))

# The pump follows changes to the tails. Workers ask point questions against the lookups,
# sometimes long after the pump has moved on. That difference determines how much history each
# output must retain.
TAILS = (
    "evaluate",
    "service",
    "send",
    "skip",
    "transfer",
    "live",
    "standing",
    "bindings",
    "balances",
    "allocations",
    "releases",
    "history",
    "waiting",
    "invalid",
)
LOOKUPS = ("blocked", "rows", "reuse", "steps", "receipts")
ASSIGNMENT = (int, int)
# The owner, and the function with its arguments.
EVALUATION = ((str, str), (str, str))


def program(workers: int) -> str:
    """Bound both sorted prefixes by the listener's lifetime slot limit."""
    if workers < 1:
        raise ValueError("workers must be positive")
    return _TEMPLATE.replace("limit WORKERS,", f"limit {workers},")


def dispatch(slots: dict[int, Slot], stamp: int, delta: dict[str, list[Update]]):
    for channel in ("send", "skip", "transfer", "evaluate", "service"):
        for row in delta.pop(channel, ()):
            if row.diff < 0:
                continue
            key = AssignmentId(*checked(ASSIGNMENT, row.key))
            slot = slots.get(key.slot)
            if slot is None or slot.closed or row.diff != 1:
                raise ProtocolError("invalid command")
            if channel in ("send", "skip", "transfer"):
                if slot.epoch != key.epoch:
                    raise ProtocolError("delivery for inactive slot")
                slot.delivery.put_nowait(Command(*checked(COMMAND, row.value)) if channel == "send" else channel)
                continue
            if key.epoch != stamp or slot.epoch is not None:
                raise ProtocolError("invalid assignment")
            slot.epoch = stamp
            if channel == "service":
                slot.jobs.put_nowait(Service(key))
            else:
                owner, (fn, args) = checked(EVALUATION, row.value)
                slot.jobs.put_nowait(Evaluation(key, owner, fn, args))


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
type Event = Cut | Reply | Stage


async def subscribe(deployed: Deployed, url: str, events: asyncio.Queue[Event], initial: tuple[Change, ...]):
    async with await connect(url) as db:
        stream = db.cursor().stream("SUBSCRIBE source_events WITH (PROGRESS)")
        async for cut in cuts(stream, initial):
            cut.rows = [row for change in cut.rows if (row := finding(deployed, change))]
            await events.put(cut)


async def closed_batches(mirror: AsyncConnection, events: asyncio.Queue[Event], db: Server):
    """Attach replies to the first new complete cut covering their source fences."""
    closed = 0
    waiting: list[tuple[int, Reply]] = []
    while True:
        event = await events.get()
        if isinstance(event, Stage):
            await db.stage(event.rows)
            continue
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
        for error in delta.pop("invalid", []):
            if error.diff > 0:
                raise ProtocolError(f"invalid invocation facts for ticket {error.key} at {stamp}")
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
    slots: dict[int, Slot] = {}
    floor = 0
    drains = []
    async for cut, replies in closed_batches(mirror, events, db):
        epoch = cut.time
        pending = cut.rows.copy()
        for ticket, event in enumerate(replies, 1):
            if isinstance(event, asyncio.Future):
                drains.append(event)
                continue
            if isinstance(event, Slot):
                slots[event.number] = event
            else:
                slot = slots[event.id.slot]
                if slot.epoch != event.id.epoch or event.id.epoch >= epoch:
                    raise ProtocolError("wrong assignment pin")
                if not isinstance(event, Authorize):
                    slot.epoch = None
            pending.extend(changes(event, ticket, epoch))
        await db.advance(pending, epoch)

        # A local allocation or a new decision reaches its readers one cut later.
        news = False
        for stamp, delta in output_batches(tails, epoch):
            dispatch(slots, stamp, delta)
            changed = delta.pop("allocations", []) + delta.get("bindings", [])
            news = stamp == epoch and any(row.diff > 0 for row in changed)
            history = [history_row(row) for row in delta.pop("history", []) if row.diff > 0]
            if history or delta:
                await publish_batch(mirror, stamp, delta, history)
        pins = [slot.epoch for slot in slots.values() if slot.epoch is not None]
        if not news and not pins and slots:
            for drain in drains:
                if not drain.done():
                    drain.set_result(None)
            drains.clear()
        # Tails through E are drained and every assignment is registered.
        # Only fetch arrangements need to retain older snapshots.
        oldest = min(pins, default=epoch)
        trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "witnesses")]
        if oldest > floor:
            trims.extend(f"trim mw::{name} {oldest}" for name in LOOKUPS)
            floor = oldest
        await db.request("\n".join(["open", *trims, "shut"]))


@asynccontextmanager
async def listen(
    db_url: str,
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    timeout: float = 30,
    workers: int = 1,
    dataflow_workers: int = 1,
    drain: Drain | None = None,
) -> AsyncGenerator[str]:
    """Run the application that is installed in this database, and yield the address for its workers."""
    if min(workers, dataflow_workers) < 1:
        raise ValueError("workers must be positive")
    # An installation never changes, so one read holds for the whole session.
    async with await connect(db_url) as conn:
        deployed = await installed(conn)
    # A provider call gets the time it was registered with, and some more to reply. An inverse has the
    # timeout of its action.
    providers = (*(action.provider for action in deployed.actions.values()), *deployed.observables.values())
    patience = max(timeout, max((p.timeout_ms for p in providers), default=0) / 1000 + 5)
    events = asyncio.Queue[Event](maxsize=64)
    connected = 0
    peers = set()
    if drain is not None:
        drain.events = events

    # A connection supplies one slot for the lifetime of this session.
    async def drive(socket: ServerConnection, slot: Slot):
        await events.put(slot)
        while True:
            job = await slot.jobs.get()
            if slot.closed:
                raise ProtocolError("worker disconnected")
            async with asyncio.timeout(timeout if isinstance(job, Evaluation) else patience):
                if isinstance(job, Evaluation):
                    completion = await invoke(db, socket, deployed, events, job)
                else:
                    completion = await deliver(socket, deployed, events, job, slot)
            await events.put(completion)
            if slot.closed:
                return

    async def handler(socket: ServerConnection):
        nonlocal connected
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        hello = decode(await asyncio.wait_for(socket.recv(), timeout), "hello")
        if hello.hello.version != VERSION:
            await socket.close(1008, "worker protocol mismatch")
            return
        # The dataflow relies on the same names and policies in the database, here and in each worker.
        if hello.hello.manifest != deployed.fingerprint or connected >= workers:
            await socket.close(1008, "application mismatch or no slot")
            return
        connected += 1
        slot = Slot(connected)
        task = tasks.create_task(drive(socket, slot))
        peers.add(task)
        task.add_done_callback(peers.discard)
        try:
            await socket.wait_closed()
        finally:
            # A live exchange propagates its socket error through the
            # task group so the private dataflow is discarded.
            slot.closed = True
            if slot.epoch is None:
                task.cancel()

    async with await connect(db_url) as mirror:
        initial = tuple(registration(deployed))
        async with server(program(workers), INPUTS, dataflow_workers) as db, asyncio.TaskGroup() as tasks:
            if drain is not None:
                drain.server = db
            sub = tasks.create_task(subscribe(deployed, db_url, events, initial))
            engine = tasks.create_task(pump(db, mirror, events))
            try:
                async with serve(handler, host, port, max_size=8 << 20) as ws:
                    yield f"ws://{host}:{ws.sockets[0].getsockname()[1]}/connect"
            finally:
                for task in peers:
                    task.cancel()
                sub.cancel()
                engine.cancel()
