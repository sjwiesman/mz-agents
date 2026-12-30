"""Everything that the engine does for the workers of some connections.

A worker stays with one shard, and so does its slot and every job that the dataflow gives to that slot. A shard
reads what its workers ask for, checks what they say, and sends them their next jobs. It takes one entry at a time,
like the engine, and is a function of its entries. messages.py says how the two talk.

    entry                        what the shard does              effects
    Received(1, hello of v1)     passes it on                     Tell(Joining)
    Admitted(1, slot 1)          knows the slot of the worker     .
    Taken(100)                   waits for the outputs            Follow(100)
    Results(100)                 reads what 100 brought           Send(1, invoke at 100), Tell(Finished(100))
    Received(1, batch)           reads rows as of 100             Send(1, values)
    Received(1, finish)          keeps the answer                 .
    Flush                        sends every answer it has        Tell(Answers)

The number of a slot says which shard has it: number % shards. So a shard knows its jobs among all that there are.
"""

import asyncio  # noqa: TID251 - only to read for several workers at once
import logging
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

from mz_workflows_contracts import ContractError
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_contracts.protocol.session import LEAVE, VERSION, ProtocolError, decode, reply
from mz_workflows_contracts.values import digest

from .codec import Change, Term, Update, checked
from .engine import JOBS, Close, Effect, Follow, Send, Tell, output_batches
from .inputs import (
    ANSWERED,
    DIED,
    NOTHING,
    SILENT,
    AssignmentId,
    Command,
    Completion,
    Evaluation,
    Greeting,
    Lost,
    ProviderReply,
    Settlement,
    Slot,
    outcome,
)
from .journal import Connected, Disconnected, Entry, Flush, Gone, Received, Results, Told
from .messages import Admitted, Answers, Finished, Joining, Learned, Message, Rejected, Taken, Withdrawn
from .providers import COMMAND, request, settle, silence, unable
from .registration import genuine
from .registry import Deployed
from .server import Server, Tail
from .stream import Stream

log = logging.getLogger(__name__)
ASSIGNMENT = (int, int)
# The owner, and the function with its arguments.
EVALUATION = ((str, str), (str, str))
# So many facts leave without the reply that they belong to. Their run can still take long.
MAX_ROWS = 4096
# So many replies do not wait until the shard has nothing else to do.
MAX_REPLIES = 256


@dataclass
class Call:
    """A provider call that the worker was asked to make."""

    id: AssignmentId
    command: Command
    frame: pb.Frame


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
    # The cut that told the dataflow to give up the slot.
    retired: int | None = None

    def slot(self, open: bool = True) -> Slot:
        return Slot(self.number, self.deployed.fingerprint, self.process, open)

    @property
    def job(self) -> str:
        """What the worker is doing, for a person who reads the log."""
        match self.exchange:
            case Stream() as stream:
                return ":".join(stream.job.owner)
            case Call(_, command):
                return f"{command.name} for {':'.join(command.owner)}"
            case _:
                return ""


type Answer = pb.Values | pb.Found | Completion | ProtocolError | ContractError | None


async def attempt(stream: Stream, data: bytes) -> Answer:
    """What a frame of a run leads to. Whatever the worker did wrong is a result, so that it stops nobody else."""
    try:
        frame = decode(data, "batch", "finish", "failure", pin=stream.pin)
        if frame.HasField("failure"):
            raise ProtocolError(f"worker failed: {frame.failure}")
        if frame.HasField("finish"):
            return await stream.finish(frame.finish)
        return await stream.batch(frame.batch)
    except (ProtocolError, ContractError) as exc:
        return exc


class Pinned(Server):
    """The dataflow as a run sees it: rows of the past, and a place for its facts."""

    def __init__(self, shard: "Shard"):
        self.shard = shard

    async def peek(self, name: str, epoch: int, key: Term | None = None) -> list[Update]:
        return await self.shard.db.peek(name, epoch, key)

    async def request(self, command: str, *, tail: Tail | None = None) -> list[Update]:
        return await self.shard.db.request(command, tail=tail)

    async def stage(self, rows: Iterable[Change]):
        self.shard.rows.extend(rows)


class Shard:
    def __init__(
        self,
        db: Server,
        session: str,
        index: int,
        shards: int,
        watched: bool,
        emit: Callable[[Effect], Awaitable[None]],
    ):
        """watched says whether the engine publishes what happens to workers and jobs."""
        self.db, self.session, self.index, self.shards = db, session, index, shards
        self.watched, self.emit = watched, emit
        self.builds: dict[str, Deployed] = {}
        self.tails: dict[str, Tail] = {}
        # The workers that the connections know, by the number that they gave them. One has no slot before its hello,
        # and waits until the engine has answered that.
        self.peers: dict[int, Worker | Greeting | None] = {}
        # The process of each of them.
        self.processes: dict[int, int] = {}
        self.slots: dict[int, Worker] = {}
        # The cuts whose outputs it has not read.
        self.flying: deque[int] = deque()
        # What the next batch says.
        self.closed: list[Slot] = []
        self.rows: list[Change] = []
        self.events: list[Completion | Lost | Settlement] = []
        self.notes: list[tuple[int, int | None, str | None, str]] = []
        # What the engine has got and no cut has taken: closed slots, and the jobs of each batch.
        self.closing: deque[int] = deque()
        self.sent: deque[list[AssignmentId]] = deque()
        # What the frames that steps took led to, by peer, until step applies it.
        self.heard: dict[int, Answer] = {}

    async def start(self):
        self.tails = {name: await self.db.tail(name) for name in JOBS}

    @property
    def due(self) -> bool:
        """Whether a batch would tell the engine something that it waits for."""
        return bool(self.closed or self.events or self.notes or len(self.rows) >= MAX_ROWS)

    @property
    def full(self) -> bool:
        return len(self.events) >= MAX_REPLIES

    async def steps(self, entries: list[Received]):
        """Do the same as step for each. The peers differ."""
        streams = {
            entry.peer: (worker.exchange, entry.data)
            for entry in entries
            if isinstance(worker := self.peers.get(entry.peer), Worker)
            and isinstance(worker.exchange, Stream)
            and entry.data != LEAVE
        }
        outcomes = await asyncio.gather(*(attempt(*frame) for frame in streams.values()))
        self.heard = dict(zip(streams, outcomes, strict=True))
        for entry in entries:
            await self.step(entry)
        self.heard = {}

    async def step(self, entry: Entry):
        match entry:
            case Told(None, message) if message:
                await self.told(message)
            case Flush():
                await self.flush()
            case Results(time):
                if not self.flying or time < self.flying[0]:
                    raise ProtocolError("unexpected results")
                while self.flying and self.flying[0] <= time:
                    await self.finish(self.flying.popleft())
            case Connected(peer, process):
                self.peers[peer] = None
                self.processes[peer] = process
            case Received(peer, data):
                await self.receive(peer, data)
            case Disconnected(peer):
                # Whatever made it stop, its process is well.
                await self.vanish(peer, "the worker stopped", SILENT)
            case Gone(process):
                self.note(process, None, None, "disconnected")
                peers = [peer for peer, its in self.processes.items() if its == process]
                if jobs := [job for peer in peers if isinstance(w := self.peers[peer], Worker) and (job := w.job)]:
                    log.warning("Worker process %s is gone, with these jobs: %s", process, ", ".join(jobs))
                for peer in peers:
                    await self.vanish(peer, "the connection closed", DIED)
            case _:
                raise ProtocolError("unexpected entry")

    # The engine

    async def tell(self, message: Message):
        await self.emit(Tell(None, message))

    async def told(self, message: Message):
        match message:
            case Learned(fingerprint, artifact):
                self.builds[fingerprint] = genuine(fingerprint, artifact)
            case Admitted(peer, slot):
                worker = Worker(slot.number, peer, slot.process, self.builds[slot.build])
                self.slots[slot.number] = worker
                if isinstance(self.peers.get(peer), Greeting):
                    self.peers[peer] = worker
                else:
                    # It has gone in the meantime.
                    self.close(worker)
            case Rejected(peer, cause, reason):
                if peer in self.peers:
                    self.forget(peer)
                    await self.emit(Close(peer, cause, reason))
            case Taken(time, closed, batches):
                for _ in range(closed):
                    self.slots[self.closing.popleft()].retired = time
                for _ in range(batches):
                    for id in self.sent.popleft():
                        worker = self.slots[id.slot]
                        if worker.epoch != id.epoch or id.epoch >= time:
                            raise ProtocolError("wrong assignment pin")
                        worker.epoch = None
                self.flying.append(time)
                await self.emit(Follow(time))
            case _:
                raise ProtocolError("unexpected message")

    async def flush(self):
        """Send what the engine does not know yet."""
        rows, self.rows = [*self.rows], []
        for event in self.events:
            rows.extend(outcome(event))
        batch = Answers(
            self.index,
            self.closed,
            self.db.pack(rows),
            [(event.id, event.count) for event in self.events if isinstance(event, Completion)],
            len(self.events),
            self.notes,
            self.events if self.watched else (),
        )
        self.closing.extend(slot.number for slot in self.closed)
        if batch.fenced:
            self.sent.append([event.id for event in self.events])
        self.closed, self.events, self.notes = [], [], []
        await self.tell(batch)

    def queue(self, event: Completion | Lost | Settlement):
        """A job has ended."""
        self.events.append(event)

    def note(self, process: int, slot: int | None, build: str | None, code: str):
        if self.watched:
            self.notes.append((process, slot, build, code))

    # Workers

    async def receive(self, peer: int, data: bytes):
        if peer not in self.peers:
            return  # The shard has ended it. These frames were already on their way.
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
                    self.closed.append(worker.slot(open=False))
            case Worker() as worker:
                try:
                    await self.hear(worker, data)
                except (ProtocolError, ContractError) as exc:
                    await self.expel(worker, str(exc))

    async def hear(self, worker: Worker, data: bytes):
        match worker.exchange:
            case Stream() as stream:
                heard = worker.peer in self.heard
                answer = self.heard.pop(worker.peer) if heard else await attempt(stream, data)
                if isinstance(answer, Exception):
                    raise answer
                if isinstance(answer, Completion):
                    worker.exchange = None
                    self.queue(answer)
                elif isinstance(answer, pb.Values):
                    await self.emit(Send(worker.peer, reply(stream.pin, values=answer)))
                elif isinstance(answer, pb.Found):
                    await self.emit(Send(worker.peer, reply(stream.pin, found=answer)))
            case Call(id, command, frame):
                outcome = decode(data, "outcome", pin=frame).outcome
                worker.exchange = None
                result = settle(worker.deployed, command, outcome)
                retry = (
                    outcome.HasField("retryable") and isinstance(result, ProviderReply) and result.success == NOTHING
                )
                self.queue(Settlement(id, result, ANSWERED, "retryable" if retry else None))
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
        greeting = self.peers[peer] = Greeting(peer, hello.manifest, hello.language, hello.code)
        await self.tell(Joining(self.index, self.processes[peer], greeting))

    async def reject(self, peer: int, reason: str, cause: Cause = Cause.CAUSE_REFUSED, *, event: str | None = None):
        slot = build = None
        match self.peers[peer]:
            case Worker() as worker:
                slot, build = worker.number, worker.deployed.fingerprint
        code = event or Cause.Name(cause).removeprefix("CAUSE_").lower()
        self.note(self.processes[peer], slot, build, code)
        await self.leave(peer)
        await self.emit(Close(peer, cause, reason))

    def forget(self, peer: int) -> Worker | Greeting | None:
        self.processes.pop(peer, None)
        return self.peers.pop(peer, None)

    async def leave(self, peer: int) -> Worker | None:
        """Forget a worker. If the engine still has to answer its hello, it can save itself the work."""
        member = self.forget(peer)
        if isinstance(member, Greeting):
            await self.tell(Withdrawn(self.index, peer))
            return None
        return member

    async def vanish(self, peer: int, reason: str, fate: int):
        """The connection has lost this worker, unless the shard ended it first."""
        if worker := await self.leave(peer):
            if fate != DIED:
                self.note(worker.process, worker.number, worker.deployed.fingerprint, "worker_lost")
            await self.lose(worker, reason, fate)

    async def part(self, peer: int):
        """End a worker that wanted to leave and has nothing left to do."""
        await self.reject(peer, "goodbye", Cause.CAUSE_LEFT)

    async def expel(self, worker: Worker, reason: str, cause: Cause = Cause.CAUSE_FAILED):
        log.warning("Worker %s of process %s is over: %s", worker.number, worker.process, reason)
        await self.reject(worker.peer, reason, cause)
        await self.lose(worker, reason, SILENT, cause == Cause.CAUSE_EXPIRED)

    def close(self, worker: Worker):
        """Nothing that this worker still says or does counts, and it gets no more jobs."""
        worker.closed = True
        if not worker.leaving:
            self.closed.append(worker.slot(open=False))

    async def lose(self, worker: Worker, reason: str, fate: int, timed_out: bool = False):
        """The worker is over.

        The fate is DIED if the whole process may be gone, and SILENT if only this worker is at fault.
        """
        self.close(worker)
        match worker.exchange:
            case Stream() as stream:
                # The rows that it has read are evidence of what went wrong.
                await stream.flush()
                worker.exchange = None
                self.queue(Lost(stream.job.id, fate, reason, timed_out))
            case Call(id, command):
                worker.exchange = None
                self.queue(Settlement(id, silence(command, reason), fate))

    # Jobs

    async def finish(self, time: int):
        """Carry out what the dataflow has made of a cut."""
        started = 0
        for stamp, delta in output_batches(self.tails, time):
            started += await self.dispatch(stamp, delta)
        # A job can still have reached a worker in the cuts before the one that retired its slot.
        over = {n for n, w in self.slots.items() if w.epoch is None and w.retired is not None and w.retired <= time}
        for worker in (self.slots[n] for n in sorted(over)):
            if worker.leaving and not worker.closed:
                worker.closed = True
                await self.part(worker.peer)
        self.slots = {n: w for n, w in self.slots.items() if n not in over}
        starts = [worker.epoch for worker in self.slots.values() if worker.epoch is not None]
        await self.tell(Finished(self.index, time, started, min(starts, default=None), len(self.slots)))

    async def dispatch(self, stamp: int, delta: dict[str, list[Update]]) -> int:
        """Return the number of jobs that have started."""
        started = 0
        for channel in JOBS:
            for row in delta.get(channel, ()):
                if row.diff < 0:
                    continue
                key = AssignmentId(*checked(ASSIGNMENT, row.key))
                if key.slot % self.shards != self.index:
                    continue
                worker = self.slots.get(key.slot)
                if worker is None or row.diff != 1:
                    raise ProtocolError("invalid command")
                if channel == "overdue":
                    # A reply that is already in line was in time.
                    if worker.epoch == key.epoch and worker.exchange:
                        await self.expel(worker, "no answer in time", Cause.CAUSE_EXPIRED)
                    continue
                if key.epoch != stamp or worker.epoch is not None:
                    raise ProtocolError("invalid assignment")
                worker.epoch = key.epoch
                started += 1
                if channel == "transfer":
                    # It needs no worker, only a fresh fence.
                    self.queue(Settlement(key, disposition="transferred"))
                elif channel == "send":
                    await self.call(worker, key, Command(*checked(COMMAND, row.value)))
                else:
                    await self.evaluate(worker, key, row.value)
        return started

    async def call(self, worker: Worker, id: AssignmentId, command: Command):
        if worker.closed:
            # The dataflow did not know yet. Nothing was sent, so the job goes back as it came.
            self.queue(Settlement(id))
        elif reason := unable(worker.deployed, command):
            # The worker was not asked, so this says nothing about its process.
            self.queue(Settlement(id, reason, SILENT, "unsent"))
        else:
            worker.exchange = Call(id, command, request(worker.deployed, id, command))
            await self.emit(Send(worker.peer, worker.exchange.frame.SerializeToString()))

    async def evaluate(self, worker: Worker, id: AssignmentId, job: Term):
        if worker.closed:
            self.queue(Lost(id, None, "the worker left before it started"))
            return
        owner, (fn, args) = checked(EVALUATION, job)
        # No other session and no other purpose can have this ID.
        proposal = digest("proposal", [self.session, *id])[:32]
        worker.exchange = stream = Stream(Pinned(self), worker.deployed, Evaluation(id, owner, fn, args), proposal)
        await self.emit(Send(worker.peer, stream.pin.SerializeToString()))
