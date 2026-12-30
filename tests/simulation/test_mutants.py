"""Break the runtime on purpose, and see that a property notices.

A property that no defect can break proves nothing. Each case names the defect, the schedule and what breaks.
"""

import asyncio
import json
import unicodedata
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, replace
from random import Random
from typing import Any
from unittest.mock import patch

import pytest

from mz_workflows import Ctx, Decision
from mz_workflows.sdk.process import Process
from mz_workflows.sdk.worker import Lookups
from mz_workflows_contracts import ContractError, rules
from mz_workflows_runtime import connections, engine, listener, stream
from mz_workflows_runtime.inputs import (
    DONE,
    NOTHING,
    OBSERVE,
    REFUSED,
    SAMPLE,
    Greeting,
    NodeInput,
    ProviderReply,
    Slot,
)
from mz_workflows_runtime.providers import request, settle, silence
from mz_workflows_runtime.registration import registration

from .clock import execute
from .copies import COPIES
from .generate import FAMILIES, PATHS, explore, healthy_control, order, price, rapid_replies, request as ask, stock
from .keys import MARK
from .programs import sharing, sweep
from .run import Result, World, run
from .schedule import Edit, Fault, Mood, Schedule, Switch, Worker


def program(*changes: tuple[str, str]):
    """Change the dataflow. Each piece of text must occur exactly once."""

    text = engine.PROGRAM
    for old, new in changes:
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    return patch.object(listener, "PROGRAM", text)


def silent(success: int):
    """Another reading of a call that has no answer."""

    def broken(command, reason):
        if command.kind in (OBSERVE, SAMPLE):
            return silence(command, reason)
        return ProviderReply(success, '"nobody knows"' if success == DONE else reason, -1)

    return patch.object(engine, "silence", broken)


def agreeable(deployed, command, outcome):
    """Take a refused replacement for done, with the receipt from before."""
    reply = settle(deployed, command, outcome)
    if command.receipt and command.target and isinstance(reply, ProviderReply) and reply.success == REFUSED:
        return reply._replace(success=DONE, value=command.receipt)
    return reply


def queued(keep: Callable[[Any], bool]):
    """Forget some of the events that the engine should tell the dataflow about."""
    real = engine.Engine.queue

    async def broken(self, event):
        if keep(event):
            await real(self, event)

    return patch.object(engine.Engine, "queue", broken)


ADMIT = engine.Engine.admit


async def stop(self, worker, reason):
    raise RuntimeError(reason)


CLOSE = engine.Engine.close


async def hurry(self, *cut):
    """End the connection of a leaving worker without waiting for its job."""
    await CLOSE(self, *cut)
    for worker in self.slots.values():
        if worker.leaving and worker.retired and not worker.closed:
            await self.part(worker.peer)
            await self.lose(worker, "it left", engine.SILENT)


class Polite:
    """A socket that reads only while it has nothing to write."""

    def __init__(self, socket):
        self.socket, self.idle = socket, asyncio.Event()
        self.idle.set()

    def __getattr__(self, name):
        return getattr(self.socket, name)

    async def send(self, data):
        self.idle.clear()
        try:
            await self.socket.send(data)
        finally:
            self.idle.set()

    async def recv(self):
        await self.idle.wait()
        return await self.socket.recv()

    def __aiter__(self):
        return self

    async def __anext__(self):
        await self.idle.wait()
        return await anext(self.socket)


@contextmanager
def politeness():
    """Both ends of a connection let the other one finish first."""
    build, sockets = connections.Connection.__init__, {}

    def connection(self, socket: Any, *rest):
        polite: Any = Polite(socket)
        build(self, polite, *rest)

    def polite(method):
        return lambda self, socket: method(self, sockets.setdefault(self, Polite(socket)))

    with (
        patch.object(connections.Connection, "__init__", connection),
        patch.multiple(Process, _read=polite(Process._read), _write=polite(Process._write)),
    ):
        yield


def anew(deployed, id, command):
    """Send a repeat as if it were another operation."""
    frame = request(deployed, id, command)
    if frame.HasField("act"):
        frame.act.operation = command.operation
    return frame


def unguarded(*args):
    """Leave the code out of what a final decision depends on."""
    return (change for change in registration(*args) if change[1].key != "@code")


MIRROR = engine.mirror_rows


def renamed(change: Callable[[str], str]):
    """Publish balances under other keys."""

    def broken(epoch, changes):
        return [(*row[:2], change(row[2]), *row[3:]) for row in MIRROR(epoch, changes)]

    return patch.object(engine, "mirror_rows", broken)


def answered(result, deadline, gap, failure, missing):
    """Read a call that stopped for a missing row as one that returned null."""
    return NodeInput("null" if missing else result, deadline, gap, failure, 0)


def another(old: str, new: str):
    """Publish another answer for one row."""

    def broken(epoch, changes):
        return [
            (*row[:4], new, *row[5:]) if row[:3] == ("live", "fulfil", "x") and row[4] == old else row
            for row in MIRROR(epoch, changes)
        ]

    return patch.object(engine, "mirror_rows", broken)


def nonempty(key: str):
    if not key:
        raise ContractError("a key cannot be empty")


@contextmanager
def replacing():
    """Take a key with U+0000, and replace the character where PostgreSQL has none."""
    with patch.object(rules, "_key", nonempty), renamed(lambda key: key.replace("\0", "\ufffd")):
        yield


FIRST = engine.Engine.rows


def early(self, cut):
    """Miss every number that comes after the start."""
    started, self.started = getattr(self, "started", False), True
    return [c for c in FIRST(self, cut) if not (started and c[0] == "facts" and c[1].diff > 0)]


async def believe(self, greeting: Greeting):
    return await ADMIT(self, replace(greeting, code=""))


async def stingy(self, greeting: Greeting):
    """Keep one place free for nobody."""
    with patch.object(self, "limit", self.limit - 1):
        return await ADMIT(self, greeting)


async def forgetful(self, cut, replies):
    """Take the next digest of a build after each activation."""
    if any(channel == "active" for channel, _ in cut.rows):
        self.sources.clear()
    await CLOSE(self, cut, replies)


@dataclass(frozen=True)
class Mutant:
    defect: Any
    schedule: Schedule
    breaks: str
    # A healthy runtime is done by then. The unit is a virtual millisecond.
    patience: int = 20_000
    # Events the healthy control must reach for the defect to be observable.
    requires: tuple[str, ...] = ()


def once(path: str, *faults: Fault, **changes) -> Schedule:
    return replace(Schedule(PATHS[path], faults=faults), **changes)


ACTED = Fault(0, "acted", 1, "kill")
FIRST_REPLY = Fault(0, "send", 2, "kill")
POISON = Schedule((price(-2), order("x", "price")), clerk=0)
UNDO = Schedule(PATHS["hold"], moods=(Mood("undo reserve", "x", "refuse"),))
# The order changes once and stays. The provider keeps what it has.
SHORT = Schedule(
    (stock(3), order("x", "hold"), order("x", "hold", 3, at=400)), moods=(Mood("update reserve", "x", "refuse"),)
)
# The first letter is lost. Check for the retry every 5 ms after its one-second pause.
# The slow link keeps the repeat in transit when the person reports no effect.
HASTY = Schedule(
    PATHS["mail"][:1],
    workers=(Worker(), Worker()),
    slots=2,
    moods=(Mood("mail", "x", "hang", 1),),
    jitter=0,
    clerk=1010,
    calm=3000,
    tick=5,
    rate=10,
)

# That letter arrives, but nobody hears of it. The person sees it on the next day and takes the note back.
REGRET = replace(HASTY, moods=(Mood("mail", "x", "hang", 1), Mood("mail", "x", "late", 3)))

# The second build takes over while both have a worker.
NEXT = (Worker(), Worker(code=2, build=2))


def upgrade(path: str, at: int, **changes) -> Schedule:
    return Schedule(PATHS[path], workers=NEXT, switches=(Switch(at, 2, 1000),), jitter=1, tick=20, **changes)


# More orders than workers. The first two arrive alone and the rest in two bursts. Three of them leave the line.
CROWD = Schedule(
    (
        price(3),
        order("a", "price"),
        order("b", "price"),
        *(order(f"c{i}", "price", at=100) for i in range(6)),
        *(order(f"d{i}", "price", at=130) for i in range(6)),
        *(Edit(135, "app.orders", f"d{i}") for i in range(3)),
    ),
    workers=(Worker(), Worker()),
    slots=2,
    tick=20,
)

# Keep the first job in flight across the request to leave. The second worker stays.
SWAP = replace(CROWD, workers=(Worker(until=37), Worker()), rate=10)

# Two processes with two workers each, which get their slots in this order. One order comes while another runs, and
# then two come at once.
PAIRS = Schedule(
    (price(3), *(order(f"o{i}", "price", at=at) for i, at in enumerate((300, 305, 600, 600)))),
    workers=tuple(Worker(at=30 * i, process=1 + i // 2) for i in range(4)),
    slots=4,
    tick=20,
)

# One order crashes its process every time. Others run beside it, and more come whenever it is due again.
KILLER = Schedule(
    (
        price(3),
        *(order(f"y{i}", "fee", at=300) for i in range(3)),
        order("x", "price", at=300),
        *(
            order(f"z{i}", "fee", at=at)
            for i, at in enumerate((1290, 1300, 1310, 1320, 11_300, 11_310, 11_320, 11_330))
        ),
    ),
    workers=tuple(Worker(at=20 * i, process=1 + i % 2) for i in range(6)),
    slots=6,
    moods=(Mood("fulfil", "x", "crash"),),
    tick=20,
    calm=13_000,
    clerk=0,
)

# A letter whose handler crashes three times. When it is due again, both processes are busy and more orders come.
LETTER = replace(
    KILLER,
    edits=(
        price(3),
        order("x", "mail", at=300),
        *(order(f"{at}-{i}", "price", at=at) for at in (2330, 2334, 2338, 2342, 2346) for i in range(5)),
    ),
    moods=(Mood("mail", "x", "crash", 3),),
)

# The worker says nothing instead of its first two replies, and then it is healthy.
SILENT = replace(
    once("price", Fault(0, "send", 2, "stall", 1500), Fault(0, "send", 5, "stall", 1500), calm=8000),
    edits=PATHS["price"][:2],
)

# The worker of the last build is just about to finish.
LATE = upgrade("claim", 40)

# Eight workers behind one slow connection, and more work than it can carry at once.
NARROW = Schedule(
    (price(3), *(order(f"o{i}", "hold", at=300) for i in range(12)), stock(12)),
    workers=tuple(Worker(process=1) for _ in range(8)),
    slots=8,
    rate=2,
    tick=20,
)

# Each account gets one unit, so that a reader who finds one of them for both sees the right number.
ALIKE = Schedule(
    tuple(Edit(0, "app.tickets", f"t{i}", {"key": key, "units": 1}) for i, key in enumerate(("e\u0301", "\xe9"))),
    workload="keys",
)
FORBIDDEN = replace(
    ALIKE,
    edits=tuple(
        Edit(0, "app.tickets", f"t{i}", {"key": f"a{end}", "units": 1}) for i, end in enumerate((MARK, "\ufffd"))
    ),
)

# Three requests for two seats, and one of them asks for something else than its worker wrote.
ASKED = "batch.facts.end.final.rules.rules.take.units.constant replaced 1"
CONTEST = Schedule((ask("x"), ask("y"), ask("z")), faults=(Fault(0, "send", 1, "corrupt", field=ASKED),))
USED = '(used_close | map((a, n) -> (("used", a), n)))\n'
# The first answer is wrong because of a fault, and the second is not.
AGAIN = Schedule(
    (price(3), order("x", "price"), order("x", "price", 2, at=500)),
    faults=(Fault(0, "send", 1, "corrupt", field="batch.facts.fetch.key replaced 1"),),
)

# The first worker of the build runs other code and goes for good, after a loss in its first job. Nobody replaces it.
LONELY = Schedule(
    (price(3), order("x", "price"), order("y", "price")),
    workers=(Worker(code=4, until=1500), Worker(at=100)),
    faults=(FIRST_REPLY,),
    slots=2,
)
# The same, and the other build takes over for a while.
RETURN = replace(
    LONELY,
    workers=(Worker(code=4), Worker(at=100), Worker(code=2, build=2)),
    faults=(),
    switches=(Switch(300, 2, 300), Switch(600, 1)),
)

# A hold without the limit of its pool, which comes later. Another one has all that it needs.
# A call and a hold need a row that comes late and goes away. The call then asks for another one.
LACKING = Schedule(
    (
        Edit(0, "app.coverage", "gate", {"ready": True}),
        Edit(0, "app.needs", "n0", {"how": "call", "keys": ["a"], "units": 1, "revision": 1}),
        Edit(0, "app.needs", "n1", {"how": "hold", "keys": ["b"], "units": 1, "revision": 2}),
        Edit(300, "app.terms", "b", {"value": 3}),
        Edit(600, "app.needs", "n0", {"how": "call", "keys": ["c"], "units": 1, "revision": 3}),
        # This one commits while n0 still has the call of its previous row.
        Edit(600, "app.needs", "n1", {"how": "hold", "keys": ["b"], "units": 2, "revision": 4}),
        Edit(700, "app.terms", "b"),
        Edit(900, "app.terms", "c", {"value": 5}),
        Edit(1000, "app.terms", "b", {"value": 4}),
    ),
    calm=2000,
    workload="needs",
)
# One call holds what a row says, and the next one sleeps while that row goes away.
NAPPING = replace(
    LACKING,
    edits=(
        Edit(0, "app.coverage", "gate", {"ready": True}),
        Edit(0, "app.terms", "a", {"value": 3}),
        Edit(0, "app.needs", "n0", {"how": "nap", "keys": ["a"], "units": 1, "revision": 1, "until": 1800}),
        Edit(600, "app.terms", "a"),
        Edit(1400, "app.terms", "a", {"value": 4}),
    ),
)
# One decision waits for another, whose row comes late.
DECIDING = replace(
    LACKING,
    edits=(
        Edit(0, "app.coverage", "gate", {"ready": True}),
        Edit(0, "app.asks", "q0", {"key": "a"}),
        Edit(600, "app.terms", "a", {"value": 3}),
    ),
)


def needing(how: str, terms: dict[str, int], *later: Edit) -> Schedule:
    """One row that needs its terms, and the terms that are there from the start. The others change later."""
    keys = {"gate": ["x", "z"], "nest": ["x", "y", "z"]}.get(how, ["z"])
    row = {"how": how, "keys": keys, "units": 7, "revision": 1, "until": 1500}
    first = (Edit(0, "app.terms", key, {"value": value}) for key, value in terms.items())
    return replace(
        LACKING,
        edits=(
            Edit(0, "app.coverage", "gate", {"ready": True}),
            Edit(0, "app.needs", "race", row),
            *first,
            *later,
        ),
    )


def term(at: int, key: str, value: int | None = None) -> Edit:
    return Edit(at, "app.terms", key, None if value is None else {"value": value})


def undecided_needed(rows: Lookups, key: str):
    """Look up a decision that is not there as if it said None."""
    return "None" if isinstance(rows._source, Decision) and rows.get(key) is None else REQUIRED(rows, key)


REQUIRED = Lookups.__getitem__
# It asks for a berth and waits for z. Then the call before that goes to sleep.
SLEEPING = needing("gate", {"x": 2}, term(600, "x", 3))
# The workflow asks for a seal of z before its call does. z goes away right after the seal.
CALLER = needing("nest", {"x": 2, "y": 1}, term(600, "y", 10), term(600, "z", 4), term(613, "z"))
# The call can freeze z again while nobody can read x.
AUTHORITY = needing(
    "nest",
    {"x": 2, "y": 10},
    term(600, "z", 4),
    Edit(609, COPIES, "app.terms/x", {}),
    term(609, "z"),
    term(650, "z", 4),
    term(1000, "z", 9),
    Edit(1000, COPIES, "app.terms/x"),
)
# Two pages share a record. The one that cannot decide loses it to the other.
SHARING = replace(
    LACKING,
    edits=(
        Edit(0, "app.coverage", "gate", {"ready": True}),
        Edit(0, "app.crews", "c0", {"key": "a", "items": [{"id": "all"}, {"id": "only0"}]}),
        Edit(0, "app.crews", "c1", {"key": "b", "items": [{"id": "all"}, {"id": "only1"}]}),
        term(600, "b", 5),
    ),
)
BARE = Schedule((order("x", "hold"), order("y", "hold", sku="b"), stock(3, "b"), stock(3, at=500)))
UNKNOWN = "output unknown = (unquoted | map((_, i) -> (i, ()))) + blocked | distinct;"

PAIR = Edit(0, "app.pairs", "p", {"first": "b", "second": "c"})
BOTH = Edit(300, COPIES, "app.prices/b", {}), Edit(300, COPIES, "app.prices/c", {})


def doubled(*edits: Edit) -> Schedule:
    """Rows of the workload copies, some of which are there twice."""
    return Schedule((price(3), price(1, "b"), price(2, "c"), *edits), workload="copies", clerk=0)


MUTANTS = {
    "skip sleep in a generated program": Mutant(
        patch.object(Ctx, "sleep_until", return_value=None),
        healthy_control(explore(22, "programs")),
        "program",
        requires=("a generated program slept",),
    ),
    "report already assigned jobs as waiting": Mutant(
        program(
            ("let unassigned = dated_jobs(job, age) * !matched(job, _) |- (job, age);", "let unassigned = dated_jobs;")
        ),
        CROWD,
        "introspection",
    ),
    "send a lost action again": Mutant(silent(NOTHING), once("ship", ACTED), "one effect"),
    "take a lost action for refused": Mutant(silent(REFUSED), once("ship", ACTED), "no silent call"),
    "take a refused replacement for done": Mutant(
        patch.object(engine, "settle", agreeable),
        SHORT,
        "balanced",
        requires=("a refused replacement left what was there",),
    ),
    "forget that a slot has closed": Mutant(
        queued(lambda event: not (isinstance(event, Slot) and not event.open)),
        once("price", FIRST_REPLY),
        "progress",
        3_000,
    ),
    "forget a lost run": Mutant(
        queued(lambda event: not isinstance(event, engine.Lost)), once("price", FIRST_REPLY), "progress"
    ),
    "let the error of one worker out": Mutant(
        patch.object(engine.Engine, "expel", stop), once("price", Fault(0, "send", 2, "garbage")), "contained"
    ),
    "never give up a row that kills workers": Mutant(
        program(("s : Strike) -> ((s.own, 3) ge, (s.deaths, 3) ge) any)", "s : Strike) -> 0)")), POISON, "progress"
    ),
    "give up without a word": Mutant(
        program(("raised_failures + lost_failures", "raised_failures")), POISON, "progress"
    ),
    "retry evaluations before the pause ends": Mutant(
        program(("1000, (spent, 100000, 10000)", "100, (spent, 10000, 1000)")),
        explore(0, "recovery"),
        "retry delay",
    ),
    "never wake a resting evaluation": Mutant(
        program(("let rested = strikes_now", "let rested = strikes_now | filter((_, _) -> 0)")),
        explore(0, "recovery"),
        "progress",
    ),
    "hide a request that can never be granted": Mutant(
        program(("let causes = (stuck_for_good", "let causes = (stuck_for_good | filter((_, _) -> (0, 1) eq)")),
        Schedule((order("x", "ship", 2), order("x", "ship", 3, at=500))),
        "progress",
    ),
    "hide a row that is there twice": Mutant(
        program(("(ambiguities | map((owner, row)", "(ambiguities | filter((_, _) -> (0, 1) eq) | map((owner, row)")),
        doubled(order("x", "price"), Edit(300, COPIES, "app.orders/x", {})),
        "ambiguous",
    ),
    "hide a read of a row that is there twice": Mutant(
        program(("stopped_drivers + stopped_reads", "stopped_drivers")),
        doubled(PAIR, Edit(300, COPIES, "app.prices/c", {})),
        "ambiguous",
    ),
    "hide a limit that is there twice": Mutant(
        program((" + stopped_requests", "")),
        doubled(stock(9), Edit(0, COPIES, "app.stock/a", {"units": 8}), order("x", "hold")),
        "ambiguous",
    ),
    "hide a limit that is there twice and has no number": Mutant(
        program(
            (
                "let ambiguous_numbers = ambiguous |",
                "let ambiguous_numbers = facts_in(row, (name, _)) * ambiguous(row, _) |- (name, row) | distinct;\n"
                "let unused_numbers = ambiguous |",
            )
        ),
        doubled(Edit(0, "app.stock", "a", {"units": None}), Edit(0, COPIES, "app.stock/a", {}), order("x", "hold")),
        "ambiguous",
    ),
    "grant from a limit that is there twice": Mutant(
        program(
            (
                "(facts_in | join(authoritative, (_, (row, _)) -> row))",
                "(facts_in | min | map((_, row) -> row))",
            )
        ),
        doubled(stock(9), Edit(0, COPIES, "app.stock/a", {"units": 8}), order("x", "hold")),
        "explained",
    ),
    "count one of two votes": Mutant(
        program(
            (
                "let votes = labels | join(authoritative, ((s, id), ((label, body), _)) -> ((s, id, label), body));",
                "let votes = labels | min | map(((s, id), (label, body)) -> ((s, id, label), body));",
            )
        ),
        doubled(
            Edit(0, "app.cases", "c", {}),
            Edit(900, "app.ballots", "c", {"outcome": "yes"}),
            Edit(900, COPIES, "app.ballots/c", {"outcome": "no"}),
        ),
        "first vote",
    ),
    "miss a vote before a second one comes": Mutant(
        program(("let votes = labels |", "let votes = labels | filter((_, _) -> (0, 1) eq) |")),
        doubled(
            Edit(0, "app.cases", "c", {}),
            Edit(900, "app.ballots", "c", {"outcome": "yes"}),
            Edit(950, COPIES, "app.ballots/c", {"outcome": "no"}),
        ),
        "first vote",
        requires=("a vote was the only one",),
    ),
    "start a failure again when its rows change": Mutant(
        program(
            ("let causes_new = causes_at", "let causes_first = causes_at"),
            (
                "var causes_since : (Cause, Epoch);",
                "let causes_new = causes_first + (ambiguities\n"
                "    | map((owner, row) -> (row inject RowRevision, Ambiguity { owner, row } inject Ambiguous))\n"
                "    | join(row_edits, (_, (c, t)) -> (c, t))) | distinct;\n"
                "var causes_since : (Cause, Epoch);",
            ),
        ),
        # The price changes while there are two rows. Then the second one goes, and comes back.
        doubled(
            PAIR,
            Edit(300, COPIES, "app.prices/c", {}),
            price(6, "c", 600),
            Edit(800, COPIES, "app.prices/c"),
            Edit(1000, COPIES, "app.prices/c", {}),
        ),
        "ambiguous",
    ),
    "hide a vote that is there twice": Mutant(
        program((" + stopped_reviews", "")),
        doubled(
            Edit(0, "app.cases", "c", {}),
            Edit(900, "app.ballots", "c", {"outcome": "yes"}),
            Edit(900, COPIES, "app.ballots/c", {"outcome": "no"}),
        ),
        "ambiguous",
    ),
    "blame a read behind the one that stops the call": Mutant(
        program(("ambiguous_sites((n, p), row) * first((n, p), _)", "ambiguous_sites((n, p), row)")),
        doubled(PAIR, *BOTH),
        "ambiguous",
    ),
    "blame a helper that nobody asks any more": Mutant(
        program(("stopped_nodes((o, q), row) * walk::reached((o, q), _)", "stopped_nodes((o, q), row)")),
        doubled(price(4, "b"), PAIR, *BOTH),
        "ambiguous",
    ),
    "blame a second row for a decision that is made": Mutant(
        program(("ambiguous_drivers(o, row) * !answered_drivers(o, _)", "ambiguous_drivers(o, row)")),
        doubled(ask("r"), Edit(600, COPIES, "app.requests/r", {})),
        "ambiguous",
    ),
    "forget the items of a second page": Mutant(
        program(("asked_keys(_, o) * !unanswered_owners(o, _)", "asked_keys(key, o) * bindings_now(key, _)")),
        doubled(
            Edit(0, "app.lots", "l", {"items": [{"id": "x"}]}),
            Edit(600, COPIES, "app.lots/l", {"items": [{"id": "z"}]}),
        ),
        "ambiguous",
    ),
    "blame a source that is still loading": Mutant(
        program(
            (
                "let ambiguous = repeated((s, b), k) * !loading_index::copies((s, b), _) |-",
                "let ambiguous = repeated((s, b), k) |-",
            )
        ),
        doubled(
            order("x", "price"),
            Edit(300, "app.coverage", "orders", {"ready": False}),
            Edit(350, COPIES, "app.orders/x", {}),
            Edit(600, COPIES, "app.orders/x"),
            Edit(700, "app.coverage", "orders"),
        ),
        "ambiguous",
    ),
    "ignore the person who asks for a retry": Mutant(
        program(
            (
                "input retries : (Owner, ());",
                "input retries as asked_retries : (Owner, ());\n"
                "let retries = asked_retries | filter((_, _) -> (0, 1) eq);",
            )
        ),
        once("price", moods=(Mood("fulfil", "x", "raise", 1),)),
        "progress",
    ),
    "repeat a letter as a new operation": Mutant(
        patch.object(engine, "request", anew), once("mail", ACTED, clerk=0), "one effect"
    ),
    "believe a person while a repeat is out": Mutant(
        program((" * !under_way(op, _) |-", " |-")),
        HASTY,
        "no silent call",
        requires=("a person reported no effect", "an idempotent action went out again"),
    ),
    "free a letter while its repeat is out": Mutant(
        program((" * !under_way(op, _) |-", " |-")), explore(1, "settlements"), "right then"
    ),
    "count an answer that a person took back": Mutant(
        program(
            (
                "by_hand_at - (by_hand_at | delay((_, (_, (t))) -> ((t, 1) add)))\n"
                "    | reduce((_, rows) -> rows map ((row, n) -> ((n, 0) gt, (row, 1))) filter)",
                "by_hand_at - (by_hand_at | delay((_, (_, (t))) -> ((t, 1) add)))\n    | distinct",
            )
        ),
        REGRET,
        "no silent call",
        requires=("a person took an answer back",),
    ),
    "hide a hold that cannot be undone": Mutant(program((" + undo_failures\n", "\n")), UNDO, "balanced"),
    "wait forever for a silent worker": Mutant(
        program(("output overdue = leases_now |", "output overdue = leases_now | filter((_, _) -> (0, 1) eq) |")),
        # Worker zero gets the only slot before its replacement arrives. Its second send
        # is a job reply. A rejected worker would stall on a second hello instead.
        once("price", Fault(0, "send", 2, "stall", 10_000_000), workers=(Worker(), Worker(at=100))),
        "progress",
        requires=("an evaluation lease expired",),
    ),
    "keep the answers of the last build": Mutant(
        program(("driver_reads + code_reads +", "driver_reads +")), upgrade("price", 200), "same end"
    ),
    "let the last build decide": Mutant(patch.object(engine, "registration", unguarded), LATE, "right then"),
    "give jobs to every build": Mutant(
        program(
            (
                "\n    | join(active_build, (_, (worker, _)) -> worker);",
                " | map((_, worker) -> worker);",
            )
        ),
        upgrade("price", 200),
        "active build",
    ),
    "believe the name of a build": Mutant(
        patch.object(engine.Engine, "admit", believe),
        Schedule(
            (price(3), order("x", "price"), order("y", "price"), price(4, at=300)),
            workers=(Worker(), Worker(code=2)),
            slots=2,
        ),
        "right then",
    ),
    "admit a worker with another digest": Mutant(patch.object(engine.Engine, "admit", believe), LONELY, "admitted"),
    "refuse a worker while there is room": Mutant(patch.object(engine.Engine, "admit", stingy), PAIRS, "admitted"),
    "leave a job open in a build without a worker": Mutant(
        queued(lambda event: not isinstance(event, engine.Lost)), LONELY, "no leaks"
    ),
    "forget the digest of a build that comes back": Mutant(
        patch.object(engine.Engine, "close", forgetful), RETURN, "admitted"
    ),
    "take a missing limit for zero": Mutant(
        program((UNKNOWN, "output unknown = blocked | distinct;")), BARE, "explained"
    ),
    "miss a limit that comes late": Mutant(patch.object(engine.Engine, "rows", early), BARE, "waits"),
    "wait without a reason": Mutant(
        program(
            (
                "let missing_number = numbers_cited(",
                "let missing_number = numbers_cited | filter((_, _) -> (0, 1) eq) | map((n, p) -> ((p, n), ()));\n"
                "let unused_number = numbers_cited(",
            )
        ),
        replace(BARE, edits=BARE.edits[:-1]),
        "waits",
    ),
    "take waiting for an answer": Mutant(patch.object(stream, "NodeInput", answered), LACKING, "needs"),
    "sleep through the arrival of a row": Mutant(
        program(
            (
                "Missing())) * !occupied_index::indexed(row, _) |-",
                "Missing())) |-",
            )
        ),
        LACKING,
        "progress",
    ),
    "name no row that a call needs": Mutant(
        program(
            (
                "let needs_row = graph | filter((_, node : Node) -> (node.missing, 0) gt)",
                "let needs_row = graph | filter((_, node : Node) -> (node.missing, 0) lt)",
            )
        ),
        # Both still wait at the end.
        replace(LACKING, edits=LACKING.edits[:-2]),
        "needs",
    ),
    "name a row that nobody asks for any more": Mutant(
        program(("* actionable((o, q), _) * ?eligible", "* !invalid_calls((o, q), _) * ?eligible")), LACKING, "needs"
    ),
    "let a later sleep release a hold": Mutant(
        program(
            (
                "let safe_sleep = asleep(n, _) * actionable(n, _) |- (n, ());",
                "let safe_sleep = asleep - (asleep(n, ()) * invalid_calls(n, _) |- (n, ()));",
            )
        ),
        NAPPING,
        "needs",
    ),
    "wait for the rows of a frozen answer": Mutant(
        program(("let relied_on = current_links - had_seal;", "let relied_on = current_links;")),
        # The row goes away between the seal and the next run of its caller.
        CALLER,
        "progress",
    ),
    "forget a freeze whose call had no answer yet": Mutant(
        program(
            (
                "(_, edge : Edge) -> (edge.seal, 1) eq);",
                "(_, edge : Edge) -> ((edge.seal, 1) eq, (edge.expected, () inject Suspended) ne) all);",
            )
        ),
        CALLER,
        "progress",
    ),
    "freeze where the workflow cannot come any more": Mutant(
        program(
            ("let safe = requests(n, r) * actionable(n, _) |-", "let safe = requests(n, r) * !invalid_calls(n, _) |-")
        ),
        AUTHORITY,
        "needs",
    ),
    "ask for what comes after a sleep": Mutant(
        program(("+ (asked_by_now | map(((o, r), req)", "+ (desired | map(((o, r), req)")), SLEEPING, "needs"
    ),
    "wait with a page that has lost its record": Mutant(
        program(("* actionable((o, q), _) * ?eligible(o, _)", "* actionable((o, q), _)")), SHARING, "needs"
    ),
    "change a hold for a row that has gone": Mutant(
        program(("    * actionable((owner, q), _) |- (resource,", "    * reachable((owner, q), _) |- (resource,")),
        needing("hold", {"z": 3}, term(600, "z", 5), term(604, "z")),
        "needs",
    ),
    "try again while a row is still missing": Mutant(
        program(
            (
                "let awake = timers | delay(",
                "let restless = graph | filter((_, node : Node) -> (node.missing, 0) gt)\n"
                "    | join(recorded, (n, (_, at)) -> (n, (at, 500) add));\n"
                "let awake = timers + restless | delay(",
            )
        ),
        needing("plain", {}, term(1800, "z", 5)),
        "needs",
    ),
    "decide without a decision that is needed": Mutant(
        patch.object(Lookups, "__getitem__", undecided_needed), DECIDING, "needs"
    ),
    "wait for a decision that readers see": Mutant(
        program(
            (
                "let still_missing = unmet - (unmet(row, n) * decided_now(row, _) |- (row, n));",
                "let still_missing = unmet;",
            )
        ),
        DECIDING,
        "needs",
    ),
    "leave failures alone after an activation": Mutant(
        program(("let activation = activated + (", "let activation = activated | filter((_, _) -> (0, 1) eq) + (")),
        upgrade("price", 15_000, moods=(Mood("fulfil", "x", "crash", code=1),), clerk=0, calm=16_000),
        "progress",
    ),
    "change the prefix of a local operation": Mutant(
        program(("(id, digits) append", '("local-", digits) append')), once("hold"), "operation identity"
    ),
    "serve the newest job first": Mutant(
        program(
            ("let turn = ((age, 2) mul, kind) add in", "let turn = (((1099511627776, age) sub, 2) mul, kind) add in")
        ),
        CROWD,
        "in order",
    ),
    "fill one process before the next": Mutant(
        program(("((place, (slot, 32) div), slot)", "((0, (slot, 32) div), slot)")), PAIRS, "in order"
    ),
    "forget who is busy in a process": Mutant(
        program(("(process, (0, id.slot))", "(0, (0, id.slot))")), PAIRS, "in order"
    ),
    "take every worker for a process of its own": Mutant(
        patch.object(
            engine.Worker, "slot", lambda w, open=True: Slot(w.number, w.deployed.fingerprint, w.number, open)
        ),
        PAIRS,
        "in order",
    ),
    "forget the ranks of earlier blocks": Mutant(
        program(("let after = (base, end) add in", "let after = end in")), CROWD, "in order"
    ),
    "send two workers to one job": Mutant(
        program(
            ("let ranks = ranked_workers::ranked;", "let ranks = ranked_workers::ranked | map((_, slot) -> (0, slot));")
        ),
        CROWD,
        "in order",
    ),
    "keep a job in line that nobody needs": Mutant(
        program(("queued | join(ready_jobs, (job, (age, _)) -> (job, age))", "queued")),
        CROWD,
        "in order",
    ),
    "lose the second job of a spot": Mutant(
        program(
            ("(job hash, 32767) and", "(job hash, 0) and"),
            ("let job_blocks = spots |", "let job_blocks = spots | min |"),
        ),
        CROWD,
        "in order",
    ),
    "give a job that kills processes company": Mutant(
        program(("filter((_, n) -> (n, 2) ge) | map((job, _)", "filter((_, n) -> (n, 99) ge) | map((job, _)")),
        KILLER,
        "alone",
    ),
    "forget the dead processes while a row rests": Mutant(
        program(("(continuing | map((o, _) -> (o inject Evaluate, ())))", "(demand | map((job, _) -> (job, ())))")),
        KILLER,
        "death history",
    ),
    "discard a process loss during suspension": Mutant(
        program(
            (
                "let counted = one_more + as_before;",
                """
            let requested_evals = evaluations | map((o, _) -> (o inject Evaluate, ()));
            let counted = (one_more(job, n) * requested_evals(job, _) |- (job, n)) + as_before;
        """,
            )
        ),
        explore(0, "isolation"),
        "death history",
    ),
    "forget a previous process loss when demand pauses": Mutant(
        program(
            (
                "let counted = one_more + as_before;",
                """
            let requested_evals = evaluations | map((o, _) -> (o inject Evaluate, ()));
            let counted = one_more + (as_before(job, n) * requested_evals(job, _) |- (job, n));
        """,
            )
        ),
        explore(2, "isolation"),
        "death history",
    ),
    "keep a retired evaluation's process history": Mutant(
        program(("let continuing = retained_owners(", "let continuing = loss_owners(")),
        explore(6, "isolation"),
        "death history",
    ),
    "take a silent worker for a dead process": Mutant(
        program(
            (
                "fates(id, 2) * busy(id, job) |- (job, ());",
                "fates(id, f) * busy(id, job) |- (job, f) | filter((_, f) -> (f, 1) ge) | map((job, _) -> (job, ()));",
            )
        ),
        SILENT,
        "alone",
    ),
    "let others join a job that runs alone": Mutant(
        program(("let closed = lone_rooms + (kept", "let closed = (kept")), LETTER, "alone"
    ),
    "keep no process free for a job that runs alone": Mutant(
        program(("let closed = lone_rooms + (kept | map((process, _) -> (process, ())));", "let closed = lone_rooms;")),
        LETTER,
        "in order",
    ),
    "give a row up after two dead processes": Mutant(
        program(("s : Strike) -> ((s.own, 3) ge, (s.deaths, 3)", "s : Strike) -> ((s.own, 3) ge, (s.deaths, 2)")),
        KILLER,
        "own fault",
    ),
    "close on a leaving worker before its job ends": Mutant(
        patch.object(engine.Engine, "close", hurry), SWAP, "clean leave", requires=("a worker left during a job",)
    ),
    "read only while there is nothing to write": Mutant(politeness(), NARROW, "connected"),
    "lose a charge": Mutant(
        program((USED, '(used_close | filter((_, n) -> (n, 2) lt) | map((a, n) -> (("used", a), n)))\n')),
        replace(CONTEST, faults=()),
        "balanced",
    ),
    "charge twice beside a changed request": Mutant(
        program((USED, '(used_close | map((a, n) -> (("used", a), (n, n) add)))\n')), CONTEST, "balanced"
    ),
    "grant one more than there is": Mutant(
        program(
            (
                "opening + seen::shift | scale | count | filter((_, n) -> (n, 0) gt)",
                "opening + seen::shift | scale | count | filter((_, n) -> (n, 1) gt)",
            )
        ),
        CONTEST,
        "explained",
    ),
    "change a clean answer after a fault": Mutant(another('"6"', '"7"'), AGAIN, "same end"),
    "publish two keys as one": Mutant(renamed(lambda key: unicodedata.normalize("NFC", key)), ALIKE, "published"),
    "replace the NUL of a key": Mutant(replacing(), FORBIDDEN, "published", 60_000),
    "keep the slot of a leaving worker": Mutant(
        queued(lambda event: not (isinstance(event, Slot) and not event.open)), SWAP, "clean leave", 3_000
    ),
}


@pytest.mark.parametrize("schedule", list(rapid_replies()), ids=["driver", "dependency", "page"])
def test_adjacent_replies(schedule):
    """A ticket number and owner can be identical across two different completions."""
    control = run(schedule)
    assert not control.broken, control.broken
    kind = "decision" if schedule.workload == "decisions" else "evaluation"
    assert control.reached[f"adjacent {kind} replies reused a ticket and owner"]
    # Deriving time from a change to the reply loses the second write.
    with (
        program(
            (
                "let ticket_times = closing(id, (t, _, _, _)) * return_times(id, now) |- (t, now);",
                """
        let dated = wire_replies | lift;
        let ticket_times = dated - (dated | delay((_, (_, (t))) -> ((t, 1) add)))
            | reduce((_, rows) -> rows map (((_, (t)), n) -> ((n, 0) gt, (t, 1))) filter);
        """,
            )
        ),
        patch("tests.simulation.run.PATIENCE", 100),
    ):
        assert "reply time" in run(schedule).properties


def test_sweeping_a_generated_seal_exposes_lost_evidence():
    """A successful baseline is insufficient. Withdraw the input just after its observed seal."""
    base = Schedule(tuple(sharing(Random(2))), workload="programs", calm=2000)
    control = run(base)
    assert not control.broken and control.reached["program answered through remember then freeze"]
    ((at, key),) = control.boundaries
    after = next(s for s in sweep(base, control.boundaries, 1) if Edit(at + 1, "app.inputs", key) in s.edits)
    healthy = run(after)
    assert not healthy.broken and healthy.reached["a generated program used a seal after withdrawal"]
    for name in ("forget a freeze whose call had no answer yet", "wait for the rows of a frozen answer"):
        with MUTANTS[name].defect, patch("tests.simulation.run.PATIENCE", 3000):
            assert not run(base).broken, name
            assert "progress" in run(after).properties, name


@pytest.mark.parametrize("name", MUTANTS)
def test_a_defect_breaks_a_property(name):
    mutant = MUTANTS[name]
    with patch("tests.simulation.run.PATIENCE", mutant.patience):
        control = run(mutant.schedule)
        assert not control.broken, control.broken
        missing = set(mutant.requires) - control.reached.keys()
        assert not missing, (name, missing, control.reached)
    with mutant.defect, patch("tests.simulation.run.PATIENCE", mutant.patience):
        assert mutant.breaks in run(mutant.schedule).properties


@pytest.mark.parametrize("family", FAMILIES)
def test_publication_checks(family):
    """Perturb each final publication independently, with the rest of the generated world intact."""
    plan = healthy_control(explore(FAMILIES.index(family), family))

    async def exercise():
        world = World(plan, None)
        control = await world.run()
        assert not control.broken, control.broken
        db = world.db
        # It would notice every change here. The other checks have to see them without it.
        world.publication.check = lambda: None
        tested = set()
        for key, row in list(db.heads.items()):
            kind, name, _ = key
            if kind == "live" and row[4] is not None:
                value = json.loads(row[4])
                if isinstance(value, dict):
                    value["status"] += "!"
                elif value in ("held", "short"):
                    value = "held" if value == "short" else "short"
                else:
                    value += "!"
                changed = (*row[:4], json.dumps(value), *row[5:])
            elif kind == "bindings" and row[4] is not None and key[1:] in world.decided:
                changed = (*row[:4], None, *row[5:])
            elif (
                kind == "balances"
                and name == "used"
                and row[2].split("/")[0]
                in (
                    "stock",
                    "booked",
                    "places",
                    "seats",
                    "inventory",
                    "credit",
                    "tokens",
                    "slots",
                    "desks",
                    "shelves",
                    "granted",
                    "berths",
                    "seats_for_programs",
                )
            ):
                changed = (*row[:14], (row[14] or 0) + 1)
            else:
                continue
            world.result = Result()
            db.heads[key] = changed
            db.versions.append(changed)
            world.check()
            world.end()
            assert world.result.properties, (plan.note, key)
            tested.add(key)
            db.heads[key] = row
            db.versions.append(row)
            world.result = Result()
            world.check()
            world.end()
            assert not world.result.broken, (key, world.result.broken)
        assert any(key[1:] != ("fulfil", "quote") for key in tested)

    execute(exercise)
