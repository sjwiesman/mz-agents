"""Decide everything, from one ordered log of inputs.

The engine takes one entry at a time and finishes with it before the next. It never looks at a clock, draws a
random number, starts a task or touches a socket. listener.py does that. It turns what happens into entries
and carries out the effects.

    entry                     what the engine does             effects
    Cut(90, build v1)         learns it and makes it active    .
    Connected(1, 1)           waits for a hello                .
    Received(1, hello of v1)  gives the worker slot 1          Claim
    Cut(100, order A17)       closes 100 and assigns the job   Send(1, invoke at 100)
    Received(1, batch)        reads rows as of 100             Send(1, values)
    Received(1, finish)       queues the answer                Fence(1)
    Fenced(1, 140)            knows when the answer counts     .
    Cut(141, .)               accepts it                       Publish(141, live A17)

Whatever a worker does wrong ends its own session and nothing else. The engine then reports the job as lost,
and failures.ddp and doubts.ddp decide what happens next. An error that leaves step is a defect in the engine
or in the dataflow, and stops the runtime.

The dataflow server is part of the engine. It answers each request with a function of the requests before it,
so waiting for a reply adds nothing to the inputs.

A build is a version of the application, and a cut brings each new one and says which is active. A worker keeps
the build that it came with. builds.ddp decides who gets a job, and everything that the engine checks for a
worker, it checks against the declarations of that worker's build.
"""

import logging
from base64 import b64decode
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field

from mz_workflows_contracts import ContractError
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_contracts.protocol.session import LEAVE, VERSION, ProtocolError, decode, reply
from mz_workflows_contracts.values import digest

from .bridge import Cut, mirror_rows
from .codec import Change, Update, checked
from .inputs import (
    ANSWERED,
    DIED,
    NOTHING,
    SILENT,
    AssignmentId,
    Authorize,
    Command,
    Evaluation,
    Greeting,
    Lost,
    ProviderReply,
    Settlement,
    Slot,
    WorkerEvent,
    changes,
)
from .introspection import TAILS as SCHEDULER_TAILS, Batch, Introspection
from .journal import Connected, Disconnected, Entry, Fenced, Gone, Idle, Received
from .programs import DEFINITIONS, PARTS, source
from .providers import COMMAND, finding, history_row, request, settle, silence, unable
from .registration import genuine, registration, transition
from .registry import Deployed
from .server import Server, Tail
from .stream import Stream

log = logging.getLogger(__name__)

# The engine is the only writer to the dataflow. Each input must advance even on a turn with no
# rows for that input. Otherwise a downstream decision could still be waiting for evidence from
# this epoch.
INPUTS = (
    "active",
    "authorize",
    "bindings",
    "blocked_sources",
    "branch",
    "by_hand",
    "capabilities",
    "constants",
    "end",
    "facts",
    "fates",
    "final_names",
    "finish",
    "hidden",
    "hit",
    "intent",
    "inverses",
    "item",
    "labels",
    "leases",
    "link",
    "live_names",
    "local_names",
    "lookups",
    "lost",
    "members",
    "nonce",
    "observation",
    "pages",
    "pools",
    "proposal",
    "read",
    "reports",
    "reread",
    "resends",
    "retries",
    "reverse",
    "rows",
    "rule",
    "sagas",
    "sample_sources",
    "service_done",
    "settlements",
    "stock",
    "tracked",
    "use",
    "workers",
)
PROGRAM = source(*DEFINITIONS, *(f"program/{part}" for part in PARTS))

# The engine follows changes to the tails. Workers ask point questions against the lookups,
# sometimes long after the engine has moved on. That difference determines how much history each
# output must retain.
TAILS = (
    "evaluate",
    "service",
    "send",
    "skip",
    "transfer",
    "overdue",
    "live",
    "standing",
    "bindings",
    "balances",
    "allocations",
    "releases",
    "history",
    "waiting",
    "missing_rows",
    "failures",
    *SCHEDULER_TAILS,
    "invalid",
)
LOOKUPS = ("blocked", "rows", "reuse", "steps", "receipts")
ASSIGNMENT = (int, int)
# The owner, and the function with its arguments.
EVALUATION = ((str, str), (str, str))


@dataclass(frozen=True)
class Claim:
    """Record in the database that this session has a worker. Nothing else happens before that is done."""

    session: str


@dataclass(frozen=True)
class Send:
    peer: int
    data: bytes


@dataclass(frozen=True)
class Close:
    """End a worker. The cause tells its process whether another one could do better."""

    peer: int
    cause: Cause
    reason: str


@dataclass(frozen=True)
class Fence:
    """Ask Materialize for its time. The answer covers every fence up to this number."""

    number: int


@dataclass(frozen=True)
class Publish:
    """One transaction. A balance and the operations that changed it appear together."""

    epoch: int
    rows: list[tuple]
    history: list[tuple]
    diagnostics: Batch


@dataclass(frozen=True)
class Settled:
    token: int


type Effect = Claim | Send | Close | Fence | Publish | Settled


@dataclass
class Call:
    """A provider call. frame is empty until the dataflow authorizes it."""

    id: AssignmentId
    command: Command | None = None
    frame: pb.Frame | None = None


@dataclass
class Worker:
    """The state of one slot.

    epoch stays set from the assignment until the cut that accepts the reply. exchange ends earlier, with the
    last frame. A closed worker keeps its slot here until its job is settled. The number never comes back.

    A leaving worker gets no new job, and everything it still says counts. It stays open until the dataflow has
    given up the slot and no job is left.
    """

    number: int
    peer: int
    process: int
    deployed: Deployed
    epoch: int | None = None
    exchange: Stream | Call | None = None
    closed: bool = False
    leaving: bool = False
    # The dataflow has given up the slot.
    retired: bool = False

    def slot(self, open: bool = True) -> Slot:
        return Slot(self.number, self.deployed.fingerprint, self.process, open)

    @property
    def job(self) -> str:
        """What the worker is doing, for a person who reads the log."""
        match self.exchange:
            case Stream() as stream:
                return ":".join(stream.job.owner)
            case Call(_, Command() as command):
                return f"{command.name} for {':'.join(command.owner)}"
            case _:
                return ""


@dataclass
class Waiting:
    event: WorkerEvent | Idle
    # A new worker needs no fence, and neither does its end. The next cut takes them in the order they came, so
    # the dataflow never has more slots than there can be workers.
    number: int = 0


@dataclass
class Replies:
    """Attach each reply to the first complete cut that covers its fence.

    The subscription can still be behind a source edit that was committed before the reply. A fence is a read
    of the database clock after the reply, so a cut at or past it shows that edit.

    A cut waits for the fences that were asked for before it arrived. It could cover them.

    The latest cut stays open if it has nothing to bring and a worker is busy. The reply of that worker can
    often still use it. Materialize reports progress after a commit, and otherwise only once a second, so a
    reply that misses the cut of the last commit would wait for the next second.

    A cut that has nothing to bring is skipped if the next one is complete and does not stay open. Whatever it
    covers, the next one covers as well, so an engine that has fallen behind catches up in a few steps.
    """

    asked: int = 0
    covered: int = 0
    closed: int = 0
    times: dict[int, int] = field(default_factory=dict)
    waiting: list[Waiting] = field(default_factory=list)
    cuts: list[tuple[int, Cut]] = field(default_factory=list)
    # The latest cut stays open, and only a new cut, fence or slot can close it. No worker stops being busy without
    # one of them. Looking at everything that waits after each reply would take time that grows with the square of
    # the workers.
    held: bool = False

    def add(self, event: WorkerEvent | Idle) -> int | None:
        """Queue one reply. Return the number of the fence that it needs."""
        if isinstance(event, Slot):
            self.held = False
            self.waiting.append(Waiting(event))
            return None
        self.asked += 1
        self.waiting.append(Waiting(event, self.asked))
        return self.asked

    def fence(self, through: int, time: int):
        if not self.covered < through <= self.asked:
            raise ProtocolError("unexpected fence")
        self.held = False
        self.times.update(dict.fromkeys(range(self.covered + 1, through + 1), time))
        self.covered = through

    def cut(self, cut: Cut):
        self.held = False
        self.cuts.append((self.asked, cut))

    def ready(self, busy: Callable[[], bool]) -> tuple[Cut, list[WorkerEvent | Idle]] | None:
        if self.held:
            return None
        while self.cuts and self.cuts[0][0] <= self.covered:
            _, cut = self.cuts[0]
            if cut.time <= self.closed:
                if cut.rows or cut.time < self.closed:
                    raise ProtocolError("input arrived at a closed timestamp")
                self.cuts.pop(0)
                continue
            if not cut.rows and len(self.cuts) > 1:
                asked, following = self.cuts[1]
                # Skipping a cut for one that stays open could starve a timer in the dataflow.
                if asked <= self.covered and (following.rows or len(self.cuts) > 2):
                    self.cuts.pop(0)
                    continue
            taken, left = [], []
            for w in self.waiting:
                due = not w.number or self.times.get(w.number, cut.time + 1) <= cut.time
                (taken if due else left).append(w)
            if not cut.rows and not taken and len(self.cuts) == 1 and busy():
                self.held = True
                return None
            self.cuts.pop(0)
            self.closed = cut.time
            self.waiting = left
            for w in taken:
                self.times.pop(w.number, None)
            return cut, [w.event for w in taken]
        return None


def output_batches(tails: dict[str, Tail], epoch: int):
    """A single seal can close several transitions, each with its own pins and mirror commit."""
    by_time: dict[int, dict[str, list[Update]]] = defaultdict(lambda: defaultdict(list))
    for name, tail in tails.items():
        for row in tail.drain(epoch):
            by_time[row.time][name].append(row)
    # Progress and worker lifecycle events can occur without a DDIR change.
    by_time.setdefault(epoch, {})
    for stamp in sorted(by_time):
        delta = by_time[stamp]
        for error in delta.pop("invalid", []):
            if error.diff > 0:
                log.warning("The reply with ticket %s at %s contradicts itself", error.key, stamp)
        yield stamp, delta


class Engine:
    def __init__(
        self,
        db: Server,
        session: str,
        workers: int,
        timeout: float,
        emit: Callable[[Effect], Awaitable[None]],
    ):
        self.db, self.session, self.limit, self.timeout = db, session, workers, timeout
        self.emit = emit
        self.builds: dict[str, Deployed] = {}
        # What the dataflow knows about the active build.
        self.registered: list[Change] = []
        # The source that the first worker of each build and language had.
        self.sources: dict[tuple[str, str], str] = {}
        self.tails: dict[str, Tail] = {}
        self.replies = Replies()
        # The workers that the listener knows, by the number that it gave them. One has no slot before its hello,
        # and waits if the engine does not know the build yet.
        self.peers: dict[int, Worker | Greeting | None] = {}
        # The process of each of them.
        self.processes: dict[int, int] = {}
        self.slots: dict[int, Worker] = {}
        self.numbers = 0
        self.floor = 0
        self.published = 0
        self.diagnostics = Introspection(session, workers)
        self.idle: list[Idle] = []
        # What was published when each token was last fenced.
        self.seen: dict[int, int] = {}

    def name(self, purpose: str, *parts: int) -> str:
        """An ID that no other session and no other purpose can have."""
        return digest(purpose, [self.session, *parts])[:32]

    async def start(self):
        self.tails = {name: await self.db.tail(name) for name in TAILS}

    async def step(self, entry: Entry):
        match entry:
            case Cut():
                self.diagnostics.received = entry.time
                self.replies.cut(entry)
            case Fenced(through, time):
                self.replies.fence(through, time)
            case Connected(peer, process):
                self.peers[peer] = None
                self.processes[peer] = process
            case Received(peer, data):
                await self.receive(peer, data)
            case Disconnected(peer):
                # Whatever made it stop, its process is well.
                await self.vanish(peer, "the worker stopped", SILENT)
            case Gone(process):
                self.diagnostics.event(process, None, None, "disconnected")
                peers = [peer for peer, its in self.processes.items() if its == process]
                if jobs := [job for peer in peers if isinstance(w := self.peers[peer], Worker) and (job := w.job)]:
                    log.warning("Worker process %s is gone, with these jobs: %s", process, ", ".join(jobs))
                for peer in peers:
                    await self.vanish(peer, "the connection closed", DIED)
            case Idle(token):
                self.seen[token] = self.published
                await self.queue(entry)
            case _:
                raise ProtocolError("unexpected entry")
        while (ready := self.replies.ready(self.busy)) is not None:
            await self.close(*ready)

    def busy(self) -> bool:
        return any(worker.epoch is not None for worker in self.slots.values())

    async def queue(self, event: WorkerEvent | Idle):
        if (number := self.replies.add(event)) is not None:
            await self.emit(Fence(number))

    # Workers

    async def receive(self, peer: int, data: bytes):
        if peer not in self.peers:
            return  # The engine has ended it. These frames were already on their way.
        match self.peers[peer]:
            case None:
                await self.hello(peer, data)
            case Greeting() if data == LEAVE:
                await self.part(peer)
            case Greeting():
                await self.reject(peer, "a worker spoke out of turn", Cause.CAUSE_FAILED)
            case Worker() as worker if data == LEAVE:
                if not worker.leaving:
                    worker.leaving = True
                    await self.queue(worker.slot(open=False))
            case Worker() as worker:
                try:
                    await self.hear(worker, data)
                except (ProtocolError, ContractError) as exc:
                    await self.expel(worker, str(exc))

    async def hear(self, worker: Worker, data: bytes):
        match worker.exchange:
            case Stream() as stream:
                frame = decode(data, "batch", "finish", "failure", pin=stream.pin)
                if frame.HasField("failure"):
                    raise ProtocolError(f"worker failed: {frame.failure}")
                if frame.HasField("finish"):
                    completion = await stream.finish(frame.finish)
                    worker.exchange = None
                    await self.queue(completion)
                    return
                answer = await stream.batch(frame.batch)
                if isinstance(answer, pb.Values):
                    await self.emit(Send(worker.peer, reply(stream.pin, values=answer)))
                elif isinstance(answer, pb.Found):
                    await self.emit(Send(worker.peer, reply(stream.pin, found=answer)))
            case Call(id, Command() as command, pb.Frame() as frame):
                outcome = decode(data, "outcome", pin=frame).outcome
                worker.exchange = None
                result = settle(worker.deployed, command, outcome)
                retry = (
                    outcome.HasField("retryable") and isinstance(result, ProviderReply) and result.success == NOTHING
                )
                await self.queue(Settlement(id, result, ANSWERED, "retryable" if retry else None))
            case _:
                raise ProtocolError("a worker spoke out of turn")

    async def hello(self, peer: int, data: bytes):
        try:
            hello = decode(data, "hello").hello
        except ProtocolError:
            await self.reject(peer, "expected a hello")
            return
        if hello.version != VERSION:
            await self.reject(peer, "worker protocol mismatch", event="protocol_mismatch")
            return
        greeting = Greeting(peer, hello.manifest, hello.language, hello.code)
        if greeting.build in self.builds:
            if slot := await self.admit(greeting):
                await self.queue(slot)
            return
        # Somebody can deploy a build and start its worker before the subscription shows the build. A cut that
        # covers this fence shows everything that was deployed before the hello.
        self.peers[peer] = greeting
        await self.queue(greeting)

    async def admit(self, greeting: Greeting) -> Slot | None:
        """Give a worker a slot of its own until it ends, or send it away."""
        peer, build = greeting.peer, greeting.build
        source = build, greeting.language
        # The dataflow relies on the same names and policies in the database, here and in each worker.
        if build not in self.builds:
            await self.reject(peer, f"build {build[:12]} is not deployed", event="undeployed")
        # Equal builds must give equal answers. Workers that declare the same and compute something else would
        # change an answer without a reason that anybody can see.
        elif greeting.code and self.sources.setdefault(source, greeting.code) != greeting.code:
            await self.reject(
                peer,
                f"another worker runs other code as build {build[:12]}, so change the build",
                build=build,
                event="code_mismatch",
            )
        elif (
            # A worker that leaves makes room for the one that replaces it.
            sum(
                isinstance(w, Worker) and w.deployed.fingerprint == build and not w.leaving for w in self.peers.values()
            )
            >= self.limit
        ):
            await self.reject(peer, "no slot is free", Cause.CAUSE_FULL, build=build)
        else:
            if not self.numbers:
                await self.emit(Claim(self.session))
            self.numbers += 1
            worker = Worker(self.numbers, peer, self.processes[peer], self.builds[build])
            self.peers[peer] = self.slots[worker.number] = worker
            return worker.slot()
        return None

    async def reject(
        self,
        peer: int,
        reason: str,
        cause: Cause = Cause.CAUSE_REFUSED,
        *,
        build: str | None = None,
        event: str | None = None,
    ):
        member = self.peers[peer]
        slot = member.number if isinstance(member, Worker) else None
        if isinstance(member, Worker):
            build = member.deployed.fingerprint
        code = event or Cause.Name(cause).removeprefix("CAUSE_").lower()
        self.diagnostics.event(self.processes[peer], slot, build, code)
        del self.peers[peer], self.processes[peer]
        await self.emit(Close(peer, cause, reason))

    async def vanish(self, peer: int, reason: str, fate: int):
        """The listener has lost this worker, unless the engine ended it first."""
        self.processes.pop(peer, None)
        if isinstance(worker := self.peers.pop(peer, None), Worker):
            if fate != DIED:
                self.diagnostics.event(worker.process, worker.number, worker.deployed.fingerprint, "worker_lost")
            await self.lose(worker, reason, fate)

    async def part(self, peer: int):
        """End a worker that wanted to leave and has nothing left to do."""
        await self.reject(peer, "goodbye", Cause.CAUSE_LEFT)

    async def expel(self, worker: Worker, reason: str, cause: Cause = Cause.CAUSE_FAILED):
        log.warning("Worker %s of process %s is over: %s", worker.number, worker.process, reason)
        await self.reject(worker.peer, reason, cause)
        await self.lose(worker, reason, SILENT, cause == Cause.CAUSE_EXPIRED)

    async def lose(self, worker: Worker, reason: str, fate: int, timed_out: bool = False):
        """The session is over. Nothing that its worker still says or does counts.

        The fate is DIED if the whole process may be gone, and SILENT if only this worker is at fault.
        """
        worker.closed = True
        if not worker.leaving:
            await self.queue(worker.slot(open=False))
        match worker.exchange:
            case Stream() as stream:
                # The rows that it has read are evidence of what went wrong.
                await stream.flush()
                worker.exchange = None
                await self.queue(Lost(stream.job.id, fate, reason, timed_out))
            case Call(id, Command() as command):
                worker.exchange = None
                await self.queue(Settlement(id, silence(command, reason), fate))
            case _:
                # Without permission nothing was sent. dispatch gives the job back once the dataflow has decided.
                pass

    # Cuts

    def rows(self, cut: Cut) -> Iterator[Change]:
        """What a cut means for the dataflow. A build says a lot about the application, and a person can err."""
        active = None
        for channel, row in cut.rows:
            if channel in ("builds", "active") and row.diff > 0:
                fingerprint, _ = checked((str, str), row.key)
                if channel == "builds":
                    self.builds[fingerprint] = genuine(fingerprint, b64decode(checked(str, row.value)))
                else:
                    active = fingerprint
        if active is not None:
            # Whatever both builds declare stays as it is. The rows for the code always change.
            after = list(registration(self.builds[active], self.session, self.timeout, self.builds.values()))
            yield from transition(self.registered, after)
            self.registered = after
        for change in cut.rows:
            if change[0] == "by_hand":
                if row := finding(self.builds.values(), change):
                    yield row
            elif change[0] not in ("builds", "active"):
                yield change

    async def close(self, cut: Cut, replies: list[WorkerEvent | Idle]):
        epoch = cut.time
        pending = list(self.rows(cut))
        activation = next((r.value for name, r in cut.rows if name == "active" and r.diff > 0), None)
        events: list[WorkerEvent] = []
        for ticket, event in enumerate(replies, 1):
            if isinstance(event, Idle):
                self.idle.append(event)
                continue
            if isinstance(event, Greeting):
                if self.peers.get(event.peer) is not event or not (slot := await self.admit(event)):
                    continue
                event = slot
            if isinstance(event, Slot):
                self.slots[event.number].retired = not event.open
            else:
                worker = self.slots[event.id.slot]
                if worker.epoch != event.id.epoch or event.id.epoch >= epoch:
                    raise ProtocolError("wrong assignment pin")
                if not isinstance(event, Authorize):
                    worker.epoch = None
            events.append(event)
            pending.extend(changes(event, ticket, epoch))
        await self.db.advance(pending, epoch)

        # A local allocation or a new decision reaches its readers one cut later.
        news = False
        for stamp, delta in output_batches(self.tails, epoch):
            diagnostics = self.diagnostics.batch(stamp, delta, events if stamp == epoch else None)
            await self.dispatch(stamp, delta)
            changed = delta.pop("allocations", []) + delta.get("bindings", [])
            news = stamp == epoch and any(row.diff > 0 for row in changed)
            history = [history_row(row) for row in delta.pop("history", []) if row.diff > 0]
            rows = mirror_rows(stamp, delta)
            # Only application publications can change the inputs being drained.
            business = bool(history or rows)
            if business:
                self.published += 1
            applied = activation if stamp == epoch and isinstance(activation, int) else None
            self.diagnostics.sample(diagnostics, stamp, applied, business)
            if diagnostics:
                await self.emit(Publish(stamp, rows, history, diagnostics))
        for worker in self.slots.values():
            # A job can still have reached the worker in the cut before the one that retired its slot.
            if worker.leaving and worker.retired and worker.epoch is None and not worker.closed:
                worker.closed = True
                await self.part(worker.peer)
        self.slots = {n: w for n, w in self.slots.items() if not w.retired or w.epoch is not None}
        pins = [worker.epoch for worker in self.slots.values() if worker.epoch is not None]
        if not news and not pins and self.slots:
            await self.rest()
        # Tails through E are drained and every assignment is registered.
        # Only fetch arrangements need to retain older snapshots.
        oldest = min(pins, default=epoch)
        trims = [f"trim mw::{name} {epoch}" for name in (*TAILS, "witnesses")]
        if oldest > self.floor:
            trims.extend(f"trim mw::{name} {oldest}" for name in LOOKUPS)
            self.floor = oldest
        await self.db.request("\n".join(["open", *trims, "shut"]))

    async def rest(self):
        """Tell whoever asked that nothing is left to do.

        A view can feed what was published back into the inputs. A token that has not seen the last commit
        goes around once more, behind a fence that covers it.
        """
        tokens, self.idle = self.idle, []
        for idle in tokens:
            if self.seen[idle.token] == self.published:
                del self.seen[idle.token]
                await self.emit(Settled(idle.token))
            else:
                self.seen[idle.token] = self.published
                await self.queue(idle)

    async def dispatch(self, stamp: int, delta: dict[str, list[Update]]):
        for channel in ("send", "skip", "transfer", "evaluate", "service", "overdue"):
            for row in delta.pop(channel, ()):
                if row.diff < 0:
                    continue
                key = AssignmentId(*checked(ASSIGNMENT, row.key))
                worker = self.slots.get(key.slot)
                if worker is None or row.diff != 1:
                    raise ProtocolError("invalid command")
                if channel == "overdue":
                    # A reply that is already in line was in time.
                    if worker.epoch == key.epoch and worker.exchange:
                        await self.expel(worker, "no answer in time", Cause.CAUSE_EXPIRED)
                    continue
                if channel in ("evaluate", "service"):
                    if key.epoch != stamp or worker.epoch is not None:
                        raise ProtocolError("invalid assignment")
                    await self.assign(worker, key, None if channel == "service" else row)
                    continue
                call = worker.exchange
                if not isinstance(call, Call) or call.id != key or call.command:
                    raise ProtocolError("delivery for inactive slot")
                if channel == "send" and not worker.closed:
                    command = Command(*checked(COMMAND, row.value))
                    if reason := unable(worker.deployed, command):
                        worker.exchange = None
                        # The worker was not asked, so this says nothing about its process.
                        await self.queue(Settlement(key, reason, SILENT, "unsent"))
                        continue
                    call.command, call.frame = command, request(worker.deployed, key, command)
                    await self.emit(Send(worker.peer, call.frame.SerializeToString()))
                else:
                    # Nothing leaves for a skip, a transfer or a worker that is gone. All need a fresh fence.
                    worker.exchange = None
                    disposition = {"skip": "skipped", "transfer": "transferred"}.get(channel, "unsent")
                    await self.queue(Settlement(key, disposition=disposition))

    async def assign(self, worker: Worker, id: AssignmentId, row: Update | None):
        worker.epoch = id.epoch
        if worker.closed:
            # The dataflow did not know yet. The job goes back as it came.
            gone = "the worker left before it started"
            await self.queue(Settlement(id) if row is None else Lost(id, None, gone))
            return
        if row is None:
            worker.exchange = Call(id)
            await self.queue(Authorize(id, self.name("operation", *id)))
            return
        owner, (fn, args) = checked(EVALUATION, row.value)
        stream = Stream(self.db, worker.deployed, Evaluation(id, owner, fn, args), self.name("proposal", *id))
        worker.exchange = stream
        await self.emit(Send(worker.peer, stream.pin.SerializeToString()))
