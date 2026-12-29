"""An engine that can end at any moment, and leave its work to the next one.

A DDIR runtime of Materialize keeps the inputs and the state of the dataflow. The memory of the engine and its
connections are gone after a crash. The next engine starts like this:

    1  commit nothing            an earlier engine that still runs can commit no more
    2  read what is in effect    the registration, the workers and the jobs of durable.ddp
    3  commit the losses         every old worker leaves, and each of its jobs ends
    4  read the first cut        commit only what differs from the events in effect
    5  go on                     as if every worker process had died and come back

Step 3 is one commit, and before it nothing has changed. So an engine that crashes in between leaves the same work
to the next one. How a job ends depends on what may have happened:

    the job                          what the engine records
    an evaluation                    lost, and nobody is to blame. It runs again
    a call without permission        nothing. The offer stands
    a promotion with permission      done. It needs no worker
    any other call with permission   no answer. A question is asked again. An action has an unknown outcome

A worker of the old engine can still be at such a call. That is also so for a worker that lost its connection, and
doubts.ddp covers both.

The pair (slot, start) names a job in every engine. Slots count from 1 again, and the start is the time of a cut,
which only grows. The session is that of the first engine, so an operation gets an ID that no other one has.
"""

from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace

from mz_workflows_contracts.protocol.session import ProtocolError

from .bridge import Cut
from .codec import Change, Update, checked
from .engine import INPUTS, Engine
from .host import Host
from .inputs import PROMOTE, AssignmentId, Command, Lost, Settlement, changes
from .introspection import HEARTBEAT_MS
from .providers import finding, silence
from .registration import transition

# mw.retries goes into the dataflow by itself.
HOST_INPUTS = (*(name for name in INPUTS if name != "retries"), "codes", "engine")
RESTART = "the engine ended before the worker did"

# The job, its owner, the resource, the handler, the kind, the operation and the end of the lease.
OPEN_JOB = (str, str, str, str, str, int, str, int)
IN_DOUBT = (str, range(2))
STATUS = (str, int, int, int, int)


@dataclass
class Found:
    """What an earlier engine has left. All of it is empty in a new runtime."""

    session: str | None = None
    # The rows and the registration, with one copy each.
    rows: list[Change] = field(default_factory=list)
    status: list[Change] = field(default_factory=list)
    # The code of each build and language.
    codes: dict[tuple[str, str], str] = field(default_factory=dict)
    # Each operation with an unknown outcome, with its action and whether it is an undo.
    doubts: dict[str, tuple[str, int]] = field(default_factory=dict)


def copies(rows: Iterable[Change]) -> Iterator[Change]:
    for name, row in rows:
        if row.diff < 0:
            raise ProtocolError(f"{name} holds less than nothing")
        for _ in range(row.diff):
            yield name, Update(row.key, row.value)


def ending(row: Update) -> Lost | Settlement:
    """How a job ends whose engine is gone."""
    id = AssignmentId(*checked((int, int), row.key))
    job, workflow, key, _, name, kind, operation, _ = checked(OPEN_JOB, row.value)
    if job == "evaluation":
        return Lost(id, None, RESTART)
    if not operation:
        return Settlement(id)
    if kind == PROMOTE:
        return Settlement(id, disposition="transferred")
    command = Command(operation, (workflow, key), kind, name, "", "", "", "", "", -1)
    return Settlement(id, silence(command, RESTART))


async def recover(db: Host) -> Found:
    """Take the runtime over, and end what an earlier engine has left running."""
    found = Found()
    losses: list[Change] = []
    for name, row in await db.take_over():
        match name:
            case "workers":
                losses.append((name, replace(row, diff=-row.diff)))
            case "engine":
                found.session = checked(STATUS, row.value)[0]
                found.status.append((name, row))
            case "codes":
                build, language = checked((str, str), row.key)
                found.codes[build, language] = checked(str, row.value)
            case _:
                found.rows.extend(copies([(name, row)]))
    state = await db.contents("open_jobs")
    end = db.epoch + 1
    for row in state["open_jobs"]:
        losses.extend(changes(ending(row), 0, end))
    await db.advance(losses, end)
    # The calls that have just ended are among them.
    doubts = await db.contents("in_doubt")
    found.doubts = {checked(str, row.key): checked(IN_DOUBT, row.value) for row in doubts["in_doubt"]}
    return found


class DurableEngine(Engine):
    """The engine on a DDIR runtime of Materialize.

    It publishes nothing, because the outputs are tables. It feeds the difference between two states where the
    subscription of the other engine brings the changes since the start.
    """

    def __init__(self, db: Host, found: Found, session: str, *rest):
        super().__init__(db, found.session or session, *rest)
        self.found = found
        self.sources = dict(found.codes)
        self.recorded = dict(found.codes)
        self.status = found.status
        self.beat = 0
        self.doubts = dict(found.doubts)
        # What people have written to mw.settlements, and the part of it that the dataflow knows.
        self.written: Counter[tuple[str, tuple[int, str]]] = Counter()
        self.answered: list[Change] = []
        # Each of these rows as the dataflow takes it, or nothing if the receipt has the wrong type.
        self.fits: dict[Change, Change | tuple[()]] = {}
        self.replies.closed = db.epoch

    async def start(self):
        await super().start()
        self.tails["in_doubt"] = await self.db.tail("in_doubt")

    async def dispatch(self, stamp: int, delta: dict[str, list[Update]]):
        for row in sorted(delta.pop("in_doubt", ()), key=lambda row: row.diff):
            operation = checked(str, row.key)
            if row.diff > 0:
                self.doubts[operation] = checked(IN_DOUBT, row.value)
            else:
                self.doubts.pop(operation, None)
        await super().dispatch(stamp, delta)

    def rows(self, cut: Cut) -> Iterator[Change]:
        for name, row in cut.rows:
            if name == "written":
                self.written[checked(str, row.key), checked((int, str), row.value)] += row.diff
        rest = Cut(cut.time, [change for change in cut.rows if change[0] != "written"])
        rows = [*super().rows(rest), *self.answers()]
        if not self.beat:
            if not self.registered:
                raise ProtocolError("no application is installed in this database")
            rows = transition(self.found.rows, copies(rows))
            self.found.rows = []
        yield from rows
        active = next((row.value for name, row in cut.rows if name == "active" and row.diff > 0), None)
        if active is not None or cut.time - self.beat >= HEARTBEAT_MS:
            yield from self.heartbeat(cut.time, active)
        for key, code in self.sources.items():
            # No reply of the first worker with this code can be in an earlier cut.
            if key not in self.recorded:
                self.recorded[key] = code
                yield "codes", Update(key, code)

    def heartbeat(self, time: int, activation) -> Iterator[Change]:
        """Replace the row that says who runs the dataflow, and how far it is."""
        if isinstance(activation, int):
            self.diagnostics.activation = activation
        after = (self.session, self.limit, self.diagnostics.received, time, self.diagnostics.activation)
        before, self.status, self.beat = self.status, [("engine", Update((), after))], time
        yield from transition(before, self.status)

    def answers(self) -> Iterator[Change]:
        """What people have found out about the calls whose outcome is still unknown.

        mw.settlements names only the operation. The action says which type its receipt has. A row about any other
        operation has no effect, and neither has one whose receipt does not fit.
        """
        after = []
        for (operation, (happened, text)), n in self.written.items():
            if n > 0 and operation in self.doubts:
                name, undo = self.doubts[operation]
                change = "by_hand", Update((name, operation), (happened, text, undo), n)
                if (row := self.fits.get(change)) is None:
                    row = self.fits[change] = finding(self.builds.values(), change) or ()
                after.extend(copies([row]) if row else ())
        before, self.answered = self.answered, after
        yield from transition(before, after)
