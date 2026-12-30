"""Decide everything, from one ordered log of inputs.

The engine takes one entry at a time and finishes with it before the next. It never looks at a clock, draws a
random number, starts a task or touches a socket. listener.py does that. It turns what happens into entries
and carries out the effects.

    entry                     what the engine does             effects
    Cut(90, build v1)         learns it and makes it active    Tell(0, build v1)
    Told(0, Joining)          gives the worker slot 1          Claim, Tell(0, Admitted(slot 1))
    Cut(100, order A17)       closes 100                       Tell(0, Taken(100)), Follow(100)
    Results(100)              reads what 100 brought           .
    Told(0, Finished(100))    knows that slot 1 has a job      .
    Told(0, Answers)           queues the answers in it         Fence(1)
    Fenced(1, 140)            knows when the answers count     .
    Cut(141, .)               passes them on                   Tell(0, Taken(141)), Follow(141)
    Results(141)              reads that they are accepted     .
    Told(0, Finished(141))    knows that no job is left        Publish(141, live A17)

shard.py does the work of each job. There can be several shards. A cut is over when all of them have read its
outputs, and until then it counts as one of those in flight.

Whatever a worker does wrong ends its own session and nothing else. Its shard then reports the job as lost,
and failures.ddp and doubts.ddp decide what happens next. An error that leaves step is a defect in the engine
or in the dataflow, and stops the runtime.

The dataflow server is part of the engine. It answers each request with a function of the requests before it,
so waiting for a reply adds nothing to the inputs. The results of a cut can take long, and the engine goes on
meanwhile. What it does then depends on when they come, so that is an entry. What they hold is not.

A build is a version of the application, and a cut brings each new one and says which is active. A worker keeps
the build that it came with. builds.ddp decides who gets a job, and everything that a shard checks for a
worker, it checks against the declarations of that worker's build.
"""

import logging
from base64 import b64decode
from collections import Counter, defaultdict, deque
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field

from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.values import digest

from .bridge import Cut, mirror_rows
from .codec import Change, Term, Update, checked
from .inputs import Slot, WorkerEvent, worker
from .introspection import TAILS as SCHEDULER_TAILS, Batch, Introspection
from .journal import Entry, Fenced, Idle, Received, Results, Told
from .messages import Admitted, Answers, Finished, Joining, Learned, Message, Rejected, Taken, Withdrawn
from .programs import DEFINITIONS, PARTS, source
from .providers import finding, history_row
from .registration import genuine, registration, transition
from .registry import Deployed
from .server import Server, Tail, pulse

log = logging.getLogger(__name__)

# The engine is the only writer to the dataflow. Each input must advance even on a turn with no
# rows for that input. Otherwise a downstream decision could still be waiting for evidence from
# this epoch.
INPUTS = (
    "active",
    "bindings",
    "blocked_sources",
    "branch",
    "by_hand",
    "capabilities",
    "code_builds",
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
# The jobs that start, and those that take too long. Each shard reads them too, for its own workers.
JOBS = ("send", "transfer", "evaluate", "overdue")
TAILS = (
    *JOBS,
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
# How many cuts can wait for their results. The dataflow can work on one while the engine fills the next. Each cut
# has a cost of its own, so more of them with less in each take longer.
AHEAD = 3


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
class Follow:
    """Say with Results when the outputs are complete through this time."""

    time: int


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


@dataclass(frozen=True)
class Tell:
    """Bring this message to a shard, or to the engine."""

    to: int | None
    message: Message


type Effect = Claim | Send | Close | Fence | Follow | Publish | Settled | Tell


@dataclass(frozen=True)
class Closed:
    """A cut without its results."""

    time: int
    # When the build that this cut makes active was activated.
    activation: Term | None
    events: list[WorkerEvent]


type Reply = Slot | Joining | Answers | Idle


@dataclass
class Waiting:
    event: Reply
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

    A cut that has nothing to bring also waits while an earlier one is without its results. It would only keep the
    dataflow from the next one that has.
    """

    asked: int = 0
    covered: int = 0
    closed: int = 0
    times: dict[int, int] = field(default_factory=dict)
    waiting: list[Waiting] = field(default_factory=list)
    cuts: list[tuple[int, Cut]] = field(default_factory=list)
    # The latest cut stays open, and only a new cut, fence, slot or result can close it. No worker stops being busy
    # without one of them. Looking at everything that waits after each reply would take time that grows with the
    # square of the workers.
    held: bool = False

    def add(self, event: Reply) -> int | None:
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

    def ready(self, busy: Callable[[], bool], flying: bool = False) -> tuple[Cut, list[Reply]] | None:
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
                # Skipping a cut for one that stays open could starve a timer in the dataflow. If there are results on
                # their way, time has just passed for it.
                if asked <= self.covered and (flying or following.rows or len(self.cuts) > 2):
                    self.cuts.pop(0)
                    continue
            taken, left = [], []
            for w in self.waiting:
                due = not w.number or self.times.get(w.number, cut.time + 1) <= cut.time
                (taken if due else left).append(w)
            if not cut.rows and not taken and (flying or (len(self.cuts) == 1 and busy())):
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
        ahead: int,
        shards: int,
        emit: Callable[[Effect], Awaitable[None]],
    ):
        self.db, self.session, self.limit, self.timeout = db, session, workers, timeout
        # It differs between sessions, so no two operations that a provider sees have the same ID.
        self.prefix = digest("nonce", session)[:32]
        self.ahead, self.shards, self.emit = ahead, range(shards), emit
        self.builds: dict[str, Deployed] = {}
        # Builds that the shards do not know yet.
        self.fresh: list[Learned] = []
        # What the dataflow knows about the active build.
        self.registered: list[Change] = []
        # The source that the first worker of each build and language had.
        self.sources: dict[tuple[str, str], str] = {}
        self.tails: dict[str, Tail] = {}
        self.replies = Replies()
        self.flying: deque[Closed] = deque()
        # The outputs are complete through this time.
        self.complete = 0
        # What each shard said about the cuts in flight, from the first one on.
        self.reports: list[deque[Finished]] = [deque() for _ in self.shards]
        # Workers whose build the engine does not know yet.
        self.joining: dict[tuple[int, int], Joining] = {}
        # How many workers each build has, without those that leave.
        self.staying: Counter[str] = Counter()
        # How many slots each shard has had.
        self.numbers = [0 for _ in self.shards]
        # The jobs that have started and whose replies no cut has.
        self.jobs = 0
        self.floor = 0
        self.published = 0
        self.diagnostics = Introspection(session, workers)
        self.idle: list[Idle] = []
        # What was published when each token was last fenced.
        self.seen: dict[int, int] = {}

    # The outputs that the engine reads itself.
    names = TAILS
    # Only a shard has something to flush.
    due = full = False

    async def start(self):
        self.tails = {name: await self.db.tail(name) for name in self.names}

    async def steps(self, entries: list[Received]):
        raise ProtocolError("a worker spoke to the engine")

    async def step(self, entry: Entry):
        match entry:
            case Cut():
                self.diagnostics.received = entry.time
                self.replies.cut(entry)
            case Fenced(through, time):
                self.replies.fence(through, time)
            case Results(time):
                if not self.flying or not self.complete < time <= self.flying[-1].time:
                    raise ProtocolError("unexpected results")
                self.complete = time
                await self.land()
            case Told(int(), message) if message:
                await self.told(message)
            case Idle(token):
                self.seen[token] = self.published
                await self.queue(entry)
            case _:
                raise ProtocolError("unexpected entry")
        while len(self.flying) < self.ahead and (ready := self.replies.ready(self.busy, bool(self.flying))):
            await self.close(*ready)

    def busy(self) -> bool:
        return self.jobs > 0

    async def queue(self, event: Slot | Joining | Answers | Idle):
        if (number := self.replies.add(event)) is not None:
            await self.emit(Fence(number))

    # Shards

    async def told(self, message: Message):
        match message:
            case Joining(shard, _, greeting) if greeting.build in self.builds:
                if slot := await self.admit(message):
                    await self.queue(slot)
            case Joining(shard, _, greeting):
                # Somebody can deploy a build and start its worker before the subscription shows the build. A cut that
                # covers this fence shows everything that was deployed before the hello.
                self.joining[shard, greeting.peer] = message
                await self.queue(message)
            case Withdrawn(shard, peer):
                self.joining.pop((shard, peer), None)
            case Answers(_, closed, notes=notes):
                for note in notes:
                    self.diagnostics.event(*note)
                for slot in closed:
                    self.staying[slot.build] -= 1
                    await self.queue(slot)
                if message.fenced:
                    await self.queue(message)
            case Finished(shard):
                self.reports[shard].append(message)
                await self.land()
            case _:
                raise ProtocolError("unexpected message")

    async def admit(self, joining: Joining) -> Slot | None:
        """Give a worker a slot of its own until it ends, or send it away."""
        shard, greeting = joining.shard, joining.greeting
        build = greeting.build
        source = build, greeting.language
        # The dataflow relies on the same names and policies in the database, here and in each worker.
        if build not in self.builds:
            await self.reject(joining, f"build {build[:12]} is not deployed", event="undeployed")
        # Equal builds must give equal answers. Workers that declare the same and compute something else would
        # change an answer without a reason that anybody can see.
        elif greeting.code and self.sources.setdefault(source, greeting.code) != greeting.code:
            await self.reject(
                joining,
                f"another worker runs other code as build {build[:12]}, so change the build",
                build=build,
                event="code_mismatch",
            )
        # A worker that leaves makes room for the one that replaces it.
        elif self.staying[build] >= self.limit:
            await self.reject(joining, "no slot is free", Cause.CAUSE_FULL, build=build)
        else:
            if not any(self.numbers):
                await self.emit(Claim(self.session))
            self.numbers[shard] += 1
            self.staying[build] += 1
            slot = Slot(self.numbers[shard] * len(self.shards) + shard, build, joining.process)
            await self.emit(Tell(shard, Admitted(greeting.peer, slot)))
            return slot
        return None

    async def reject(
        self,
        joining: Joining,
        reason: str,
        cause: Cause = Cause.CAUSE_REFUSED,
        *,
        build: str | None = None,
        event: str | None = None,
    ):
        code = event or Cause.Name(cause).removeprefix("CAUSE_").lower()
        self.diagnostics.event(joining.process, None, build, code)
        await self.emit(Tell(joining.shard, Rejected(joining.greeting.peer, cause, reason)))

    # Cuts

    def rows(self, cut: Cut) -> Iterator[Change]:
        """What a cut means for the dataflow. A build says a lot about the application, and a person can err."""
        active = None
        for channel, row in cut.rows:
            if channel in ("builds", "active") and row.diff > 0:
                fingerprint, _ = checked((str, str), row.key)
                if channel == "builds":
                    artifact = b64decode(checked(str, row.value))
                    self.builds[fingerprint] = genuine(fingerprint, artifact)
                    self.fresh.append(Learned(fingerprint, artifact))
                else:
                    active = fingerprint
        if active is not None:
            # Whatever both builds declare stays as it is. The rows for the code always change.
            after = list(registration(self.builds[active], self.timeout, self.builds.values()))
            yield from transition(self.registered, after)
            self.registered = after
        for change in cut.rows:
            if change[0] == "by_hand":
                if row := finding(self.builds.values(), change):
                    yield row
            elif change[0] not in ("builds", "active"):
                yield change

    async def close(self, cut: Cut, replies: list[Reply]):
        """Tell the dataflow about a cut and the replies that it covers."""
        epoch = cut.time
        pending = list(self.rows(cut))
        for learned in self.fresh:
            for shard in self.shards:
                await self.emit(Tell(shard, learned))
        self.fresh = []
        activation = next((r.value for name, r in cut.rows if name == "active" and r.diff > 0), None)
        events: list[WorkerEvent] = []
        packs, ticket = [], 0
        closed, batches = [0 for _ in self.shards], [0 for _ in self.shards]
        for event in replies:
            if isinstance(event, Idle):
                self.idle.append(event)
                continue
            if isinstance(event, Joining):
                key = event.shard, event.greeting.peer
                if self.joining.get(key) is not event:
                    continue
                del self.joining[key]
                if not (slot := await self.admit(event)):
                    continue
                event = slot
            if isinstance(event, Slot):
                closed[event.number % len(self.shards)] += not event.open
                events.append(event)
                pending.append(worker(event, self.prefix))
            else:
                batches[event.shard] += 1
                self.jobs -= event.ended
                events.extend(event.events)
                packs.append(event.rows)
                for id, count in event.finishes:
                    ticket += 1
                    pending.extend(pulse("finish", id, (ticket, count), epoch))
        await self.db.commit(pending, epoch, packs)
        self.flying.append(Closed(epoch, activation, events))
        for shard in self.shards:
            await self.emit(Tell(shard, Taken(epoch, closed[shard], batches[shard])))
        await self.emit(Follow(epoch))

    async def land(self):
        """Finish the cuts whose outputs the engine has and all shards have read."""
        while self.flying and self.flying[0].time <= self.complete and all(self.reports):
            cut, reports = self.flying.popleft(), [reports.popleft() for reports in self.reports]
            if any(report.time != cut.time for report in reports):
                raise ProtocolError("a shard has missed a cut")
            # No other entry can close a cut that stays open for these jobs.
            self.replies.held = False
            await self.finish(cut, reports)

    async def finish(self, cut: Closed, reports: list[Finished]):
        """Carry out what the dataflow has made of a cut."""
        epoch = cut.time
        self.jobs += sum(report.started for report in reports)
        # A local allocation or a new decision reaches its readers one cut later.
        news = False
        for stamp, delta in output_batches(self.tails, epoch):
            diagnostics = self.diagnostics.batch(stamp, delta, cut.events if stamp == epoch else None)
            self.read(delta)
            changed = delta.pop("allocations", []) + delta.get("bindings", [])
            news = stamp == epoch and any(row.diff > 0 for row in changed)
            history = [history_row(row) for row in delta.pop("history", []) if row.diff > 0]
            rows = mirror_rows(stamp, delta)
            # Only application publications can change the inputs being drained.
            business = bool(history or rows)
            if business:
                self.published += 1
            applied = cut.activation if stamp == epoch and isinstance(cut.activation, int) else None
            self.diagnostics.sample(diagnostics, stamp, applied, business)
            if diagnostics:
                await self.emit(Publish(stamp, rows, history, diagnostics))
        if not news and not self.jobs and not self.flying and any(report.slots for report in reports):
            await self.rest()
        # Tails through E are drained and every assignment is registered.
        # Only fetch arrangements need to retain older snapshots.
        oldest = min((report.oldest for report in reports if report.oldest is not None), default=epoch)
        floors = dict.fromkeys((*TAILS, "witnesses"), epoch)
        if oldest > self.floor:
            floors.update(dict.fromkeys(LOOKUPS, oldest))
            self.floor = oldest
        await self.db.trim(floors)

    def read(self, delta: dict[str, list[Update]]):
        """Take out what nobody publishes."""
        for name in JOBS:
            delta.pop(name, None)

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
