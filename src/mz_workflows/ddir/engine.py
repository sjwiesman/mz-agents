"""Pin a worker to the epoch of its assignment and stream replies into later epochs."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import NamedTuple
from uuid import uuid4

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import FinalProof, Ledger, Proof
from mz_workflows.runtime.prefix import connect

from .admission import decision, project, sampling
from .bridge import Cut, cuts, publish, validate
from .codec import Update
from .providers import Check, Settlement, answers, costs, deliver, intents, local_history
from .server import RESOLVER, ROOT, Server, pulse, server

# The pump is the only writer to the dataflow. Each input must advance even on a turn with no
# rows for that input. Otherwise a downstream decision could still be waiting for evidence from
# this epoch.
INPUTS = (
    "accesses",
    "bindings",
    "blocked_sources",
    "branches",
    "calls",
    "clock",
    "costs",
    "done",
    "evidence",
    "final_names",
    "intents",
    "inverses",
    "labels",
    "legs",
    "limits",
    "local_names",
    "measured",
    "members",
    "negatives",
    "nonce",
    "proposals",
    "quotes",
    "reports",
    "returns",
    "rows",
    "settlements",
    "slots",
    "stock",
    "tick",
)
PARTS = (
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
)
PROGRAM = RESOLVER + "\n".join((ROOT / f"{part}.ddp").read_text() for part in PARTS)

# The pump follows changes to the tails. Workers ask point questions against the lookups,
# sometimes long after the pump has moved on. That difference determines how much history each
# output must retain.
TAILS = ("assigned", "live", "standing", "bindings", "balances", "allocations", "next_timer")
LOOKUPS = ("blocked", "duplicates", "rows", "reuse", "seals", "offers", "receipts", "limits")


# The epoch pins DDIR reads. Millis is the source time the workflow sees as read_at. Replaying a
# fetch must agree on both, even if new inputs arrived in between.
@dataclass(frozen=True)
class Assignment:
    slot: int
    epoch: int
    millis: int
    owner: tuple[str, str]
    fn: str
    args: str


class Question(NamedTuple):
    fn: str
    args: str


class NodeInput(NamedTuple):
    result: str
    deadline: int
    gap: int


class ReadInput(NamedTuple):
    position: int
    source: str
    key: str
    value: str
    blocked: int


class EdgeInput(NamedTuple):
    position: int
    child: Question
    expected: str
    seal: int


@dataclass
class Completion:
    job: Assignment
    proofs: list[Proof]
    cached: dict[str, tuple[Question, str]]

    # Changing the driver changes the root's evidence. Changing a helper argument asks a
    # different question. nodes.ddp uses the empty argument marker to distinguish the two.
    def question(self, node: Proof) -> Question:
        return Question(node.fn, "" if node.fn == self.job.owner[0] else node.args)

    def changes(self, ticket: int, epoch: int, app: App):
        job = self.job
        # Returning the slot is unconditional. Replacing a proof depends on the owner still
        # being at the version the worker could have seen. These two facts travel together even
        # when the ticket loses.
        yield from pulse("done", (job.slot, job.epoch), (), epoch)
        yield from pulse("accesses", (ticket, job.owner, 1), (job.epoch, epoch, self.proofs[-1].eid), epoch)

        # A final workflow proposes permanent business decisions. admission.ddp resolves them
        # against current capacity and any previous claims on the same keys.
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
            yield from pulse(
                "returns", ticket, (q, NodeInput(node.result or "", node.deadline or 0, int(node.gap))), epoch
            )
            for pos, source, key, value, blocked in node.reads:
                yield from pulse("evidence", ticket, (q, ReadInput(pos, source, key, value or "", int(blocked))), epoch)
            for d in node.declarations:
                for lane, n in (d.allocation or {}).items():
                    yield from pulse("quotes", ticket, (q, (d.resource, d.payload, lane, n)), epoch)
                    if sample := sampling(app, d, lane):
                        yield from pulse("stock", ticket, (q, (d.resource, d.payload, lane, n, sample)), epoch)
            for cost in costs(node, app):
                yield from pulse("costs", ticket, (q, cost), epoch)
            for intent in intents(node, app):
                yield from pulse("intents", ticket, (q, intent), epoch)
            # Keep the value that justified the caller alongside the child it came from. A later
            # run of that child can change its dependencies without changing this answer.
            for pos, child in node.children.items():
                target, result = answers[child]
                seal = node.proposal is not None and pos == max(node.children)
                yield from pulse("calls", ticket, (q, EdgeInput(pos, target, result, int(seal))), epoch)


async def invoke(db: Server, socket: ServerConnection, app: App, job: Assignment) -> Completion:
    workflow, key = job.owner
    pin = pb.Frame(
        id=uuid4().hex, read_at=str(job.millis), invoke=pb.Invoke(owner=f"{workflow}:{key}", fn=job.fn, args=job.args)
    )
    # The ledger records exactly what this invocation was told. Only a result that accounts for
    # those reads and calls can become evidence in the dataflow.
    ledger = Ledger(app, pin.invoke, job.millis)
    cached = {}
    await socket.send(pin.SerializeToString())
    while True:
        frame = decode(await socket.recv(), "fetch", "lookup", "result", "failure", pin=pin)
        if frame.HasField("failure"):
            raise ProtocolError(f"worker failed: {frame.failure}")
        if frame.HasField("result"):
            return Completion(job, ledger.verify(frame.result), cached)
        # A seal is a permanent step result. A reusable answer is still a live dependency, so
        # the ledger needs a handle that a parent can cite in its proof.
        if frame.HasField("lookup"):
            lookup = frame.lookup
            ledger.check_lookup(lookup)
            question = Question(lookup.fn, lookup.args)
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
        # Absence is meaningful only at a ready source and an unambiguous key. All three checks
        # use the same epoch so an arriving row cannot split the answer across snapshots.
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
    # A turn closes one epoch. A source cut brings all edits at one timestamp. A worker reply
    # proposes evidence from an older snapshot. Local allocations can require an extra turn at
    # the same source time to make their receipts readable.
    tails = {name: await db.tail(name) for name in TAILS}
    slots = {}
    pins = {}
    # Install the app's naming and policy facts with the first snapshot. They stay in the
    # dataflow for the lifetime of this deployment.
    pending = [("bindings", Update(fn.driver.name, (fn.name, fn.source))) for fn in app.functions.values() if fn.driver]
    pending.extend(("final_names", Update(fn.name)) for fn in app.functions.values() if fn.final)
    pending.extend(("local_names", Update(a.name)) for a in app.actions.values() if a.local)
    pending.extend(
        ("inverses", Update(a.name, (a.inverse_of.name, "null")))
        for a in app.actions.values()
        if a.local and a.inverse_of
    )
    feedback = False
    millis = clock = 0
    due = None
    floor = 0
    replies = []
    drains = []
    barrier = 0
    while True:
        # Publish local receipts to the graph before taking another event. Otherwise a source
        # change could intervene between a local debit and its receipt.
        event = Cut(millis, []) if feedback else await events.get()
        if isinstance(event, Cut):
            # Even a cut with no edits advances source time. After installation we can
            # skip that turn unless a timer, reply barrier or local receipt needs it.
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
            pending.append(("slots", Update(event.number)))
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
            # Ticket order matters only among replies admitted together. Zero is reserved for
            # the source changes in project. Provider results identify their original
            # assignments and need no new ticket.
            for ticket, completion in enumerate(replies, 1):
                if isinstance(completion, Check):
                    checks.append(completion)
                elif isinstance(completion, asyncio.Future):
                    drains.append(completion)
                elif isinstance(completion, Settlement):
                    pending.extend(completion.changes(db.epoch + 1, millis))
                    if completion.history:
                        history.append((*completion.history, millis))
                    del pins[completion.slot]
                else:
                    pending.extend(completion.changes(ticket, db.epoch + 1, app))
                    del pins[completion.job.slot]
            replies.clear()
        if millis != clock:
            if clock:
                pending.append(("clock", Update((), clock, -1)))
            pending.append(("clock", Update((), millis)))
            clock = millis
        epoch = db.epoch + 1
        pending.extend(pulse("tick", (), epoch, epoch))
        if app.capacities:
            pending.extend(pulse("nonce", (), (uuid4().hex, "insufficient capacity"), epoch))
        await db.advance(pending)
        pending.clear()
        delta = {name: tail.drain(epoch) for name, tail in tails.items()}
        # A timer change can retract the old deadline and add its replacement in either order.
        # Keep the new deadline if both arrived.
        for row in sorted(delta.pop("next_timer"), key=lambda r: r.diff):
            assert isinstance(row.value, int)
            due = row.value if row.diff > 0 else None
        # Only new assignments dispatch work. A retraction merely says that an assignment was
        # present in the preceding epoch.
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
            if assigned_at != epoch or row.time != epoch or slot in pins:
                raise ProtocolError("invalid assignment")
            pins[slot] = epoch
            slots[slot].put_nowait(Assignment(slot, epoch, millis, (fn, row_key), callee, args))
        # A service slot was assigned on an older snapshot. Confirm the full offer again after
        # the barrier, before the worker can make an external change.
        for check in checks:
            rows = await db.peek("offers", epoch, check.resource)
            if not check.authorized.done():
                check.authorized.set_result(bool(rows and rows[0].value == check.expected))
        feedback = False
        for row in delta.pop("allocations"):
            if row.diff > 0:
                feedback = True
                history.append(local_history(row, epoch, millis))
        # A reader of the mirror must not see the new balance without the operation that changed
        # it, or the operation without the balance.
        if history:
            async with mirror.transaction():
                await publish(mirror, epoch, delta)
                async with mirror.cursor() as cur:
                    await cur.executemany(
                        "INSERT INTO delivery_log VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", history
                    )
        else:
            await publish(mirror, epoch, delta)
        # A drain witnesses a closed source cut with no jobs in flight or local receipts
        # awaiting feedback. A future timer or source edit can still create more work.
        if not feedback and not pins and slots:
            for drain in drains:
                if not drain.done():
                    drain.set_result(None)
            drains.clear()
        # Tails through E are drained and every assignment is registered.
        # Only fetch arrangements need to retain older snapshots.
        oldest = min(pins.values(), default=epoch)
        trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "current", "retry", "witnesses")]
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

    # The installed projection, this runtime and each worker must agree on the manifest. The
    # dataflow relies on the same source names and policies on all three sides.
    async with await connect(db_url) as mirror:
        if await (await mirror.execute("SELECT manifest FROM installed")).fetchall() != [(app.manifest,)]:
            raise ProtocolError("deployment mismatch")
        async with server(PROGRAM, INPUTS, dataflow_workers) as db, asyncio.TaskGroup() as tasks:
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
