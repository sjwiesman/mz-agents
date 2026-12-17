"""Pin a worker to the epoch of its assignment and stream replies into later epochs."""

import asyncio
from collections import defaultdict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import NamedTuple
from uuid import uuid4

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime.evidence import FinalProof, Ledger, Proof
from mz_workflows.runtime.prefix import connect

from .admission import decision
from .bridge import Cut, cuts, publish, validate
from .codec import Update
from .providers import Check, Settlement, answers, costs, deliver, intents, local_history
from .server import ROOT, Server, Tail, pulse, server

# The pump is the only writer to the dataflow. Each input must advance even on a turn with no
# rows for that input. Otherwise a downstream decision could still be waiting for evidence from
# this epoch.
INPUTS = (
    "bindings",
    "blocked_sources",
    "branches",
    "budget_policy",
    "calls",
    "capabilities",
    "capacities",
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
    "local_names",
    "measured",
    "members",
    "nonce",
    "pages",
    "proposals",
    "quotes",
    "replies",
    "reports",
    "results",
    "returns",
    "rows",
    "sample_sources",
    "settlements",
    "slots",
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
)
_TEMPLATE = "\n".join((ROOT / f"{part}.ddp").read_text() for part in PARTS)

# The pump follows changes to the tails. Workers ask point questions against the lookups,
# sometimes long after the pump has moved on. That difference determines how much history each
# output must retain.
TAILS = ("assigned", "live", "standing", "bindings", "balances", "allocations", "releases")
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
        # A reply returns the slot even if a guarded source changed after
        # assignment and the permanent proposal must be discarded.
        yield from pulse("done", (job.slot, job.epoch), (), epoch)
        yield from pulse("replies", ticket, job.owner, epoch)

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
                if d.allocation:
                    provider = app.actions[d.action].applied_by
                    resource = digest("resource", [provider.name, d.key]) if provider else ""
                    for lane, n in d.allocation.items():
                        yield from pulse("quotes", ticket, (q, (d.resource, d.payload, lane, n, resource)), epoch)
            for cost in costs(node):
                yield from pulse("costs", ticket, (q, cost), epoch)
            for intent in intents(node):
                yield from pulse("intents", ticket, (q, intent), epoch)
            # Keep the value that justified the caller alongside the child it came from. A later
            # run of that child can change its dependencies without changing this answer.
            for pos, child in node.children.items():
                target, result = answers[child]
                seal = node.proposal is not None and pos == max(node.children)
                yield from pulse("calls", ticket, (q, EdgeInput(pos, target, result, int(seal))), epoch)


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


type Reply = Slot | Completion | Check | Settlement | asyncio.Future
type Event = Cut | Reply


async def subscribe(url: str, events: asyncio.Queue[Event]):
    async with await connect(url) as db:
        stream = db.cursor().stream("SUBSCRIBE source_events WITH (PROGRESS)")
        async for cut in cuts(stream):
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


def output_batches(tails: dict[str, Tail], epoch: int, history: list[tuple]):
    """A single seal can close several transitions, each with its own pins and mirror commit."""
    by_time: dict[int, dict[str, list[Update]]] = defaultdict(lambda: defaultdict(list))
    if history:
        by_time[epoch] = defaultdict(list)
    for name, tail in tails.items():
        for row in tail.drain(epoch):
            by_time[row.time][name].append(row)
    for stamp in sorted(by_time):
        yield stamp, by_time[stamp]


async def publish_batch(mirror: AsyncConnection, epoch: int, delta: dict[str, list[Update]], history: list[tuple]):
    # Publish a balance and the operations that changed it atomically.
    async with mirror.transaction():
        await publish(mirror, epoch, delta)
        if history:
            async with mirror.cursor() as cur:
                await cur.executemany(
                    "INSERT INTO delivery_log VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", history
                )


async def pump(app: App, db: Server, mirror: AsyncConnection, events: asyncio.Queue[Event]):
    tails = {name: await db.tail(name) for name in TAILS}
    slots = {}
    active = Active()
    # The first snapshot installs naming and policy facts for the life of the deployment.
    pending = [("bindings", Update(fn.driver.name, (fn.name, fn.source))) for fn in app.functions.values() if fn.driver]
    pending.extend(("final_names", Update(fn.name)) for fn in app.functions.values() if fn.final)
    pending.extend(("local_names", Update(a.name)) for a in app.actions.values() if a.local)
    pending.extend(
        ("inverses", Update(a.name, (a.inverse_of.name, "null")))
        for a in app.actions.values()
        if a.local and a.inverse_of
    )
    pending.extend(
        ("tracked", Update(name)) for name in app.guarded_sources() | {c.over.name for c in app.capacities.values()}
    )
    pending.extend(("budget_policy", Update(name, (cap, window))) for name, cap, window in app.limits())
    for a in app.actions.values():
        pending.append(("capabilities", Update((0, a.name), (int(a.local or a.updater is not None), -1))))
    for obs in app.observables.values():
        pending.append(("capabilities", Update((1, obs.name), (0, obs.ttl_ms or -1))))
    for prefix, capacity in app.capacities.items():
        pending.append(("capacities", Update(prefix, capacity.over.name)))
        if capacity.limit is None:
            pending.append(("sample_sources", Update(prefix, capacity.over.name)))
    for name, items, _, limit in app.finalizers():
        if items is not None:
            pending.append(("pages", Update(name, limit)))
    if app.capacities:
        pending.append(("nonce", Update((), (uuid4().hex, "insufficient capacity"))))
    floor = 0
    drains = []
    async for event, replies in closed_batches(mirror, events):
        epoch = event.time
        pending.extend(event.rows)
        checks = []
        history = []
        for ticket, completion in enumerate(replies, 1):
            if isinstance(completion, Slot):
                slots[completion.number] = completion.jobs
                pending.append(("slots", Update(completion.number)))
            elif isinstance(completion, Check):
                checks.append(completion)
            elif isinstance(completion, asyncio.Future):
                drains.append(completion)
            elif isinstance(completion, Settlement):
                active.finish(completion, epoch)
                pending.extend(completion.changes(epoch))
                if completion.history:
                    history.append((*completion.history, epoch))
            else:
                active.finish(completion, epoch)
                pending.extend(completion.changes(ticket, epoch, app))
        await db.advance(pending, epoch)
        pending.clear()

        pending_receipt = False
        for stamp, delta in output_batches(tails, epoch, history):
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
            history_at = history if stamp == epoch else []
            history_at.extend(local_history(row) for row in allocations)
            await publish_batch(mirror, stamp, delta, history_at)
        # A service slot was assigned on an older snapshot. Confirm the full offer again after
        # the barrier, before the worker can make an external change.
        for check in checks:
            rows = await db.peek("offers", epoch, check.resource)
            if not check.authorized.done():
                check.authorized.set_result(bool(rows and rows[0].value == check.expected))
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
