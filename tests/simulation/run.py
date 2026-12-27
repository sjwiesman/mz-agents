"""Run one schedule, and report every property that it breaks.

always
  contained      nothing that a worker does stops the runtime
  one effect     no operation is sent twice unless it is idempotent, and no key has two effects at once
  stable         a decision never changes
  in stock       the balance never exceeds the most there ever was
once the faults stop
  progress       every row reaches an answer, a visible failure or an unknown outcome
  same end       answers equal those of the final rows, whatever happened on the way
  no silent call every effect is in the history, or an unknown outcome says that it may exist
  balanced       the balance equals what the provider holds
  no leaks       no job is open, and every healthy worker has a slot
"""

import asyncio
from collections import Counter, defaultdict
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID

from mz_workflows.sdk import worker
from mz_workflows_runtime import listener
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.engine import Engine
from mz_workflows_runtime.inputs import Lost, Slot
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.replay import Fingerprint

from .clock import START, Jitter, direct, execute, now, sleep
from .materialize import Materialize
from .network import Network
from .schedule import Schedule
from .shop import THINGS, Call, Provider, expected, shop

# Virtual milliseconds. A worker that says nothing for this long is lost.
LEASE = 1000
# How long a run may take to finish its work after the last fault.
PATIENCE = 90_000
# What a person writes about a call that did not happen.
NEVER = "it never arrived"
# How often a person tries the same row again before leaving it alone.
RETRIES = 2

# What a search has to come across. Without one of these it proves little about losing workers.
SOMETIMES = frozenset(
    {
        "a worker was lost during a run",
        "a run was assigned to a worker that had left",
        "a worker left in the cut of a change",
        "an unknown outcome had happened",
        "an unknown outcome had not happened",
        "a call took effect after the runtime had given up on it",
        "an idempotent action went out again",
        "a person settled a call",
        "a person retried a failure",
        "a failure was raised",
        "a failure was lost",
        "a failure was unanswered",
        "a failure was refused",
    }
)


@dataclass
class Result:
    broken: list[tuple[str, str]] = field(default_factory=list)
    # Interesting things that happened. A search without them proves little.
    reached: Counter[str] = field(default_factory=Counter)
    answers: dict[tuple[str, str], object] = field(default_factory=dict)
    # Virtual time at the end.
    ended: int = 0
    # How often each kind of event happened at each worker. Every one is a place for a fault.
    events: list[dict[str, int]] = field(default_factory=list)
    fingerprint: str = ""

    @property
    def properties(self) -> set[str]:
        return {name for name, _ in self.broken}

    def broke(self, name: str, detail: str):
        if (name, detail) not in self.broken:
            self.broken.append((name, detail))


def leaves(error: BaseException) -> list[BaseException]:
    if isinstance(error, BaseExceptionGroup):
        return [leaf for part in error.exceptions for leaf in leaves(part)]
    return [error]


class World:
    def __init__(self, schedule: Schedule, journal: Path | None):
        self.schedule, self.journal = schedule, journal
        self.result = Result()
        self.jitter = Jitter(schedule.jitter)
        self.provider = Provider(schedule.moods, self.jitter, self.reach)
        app = shop(self.provider)
        artifact = app.build_artifact()
        live = [(view.name, name) for view in load(artifact).specification.views for name in view.live_fields]
        self.db = Materialize(artifact, load(artifact).fingerprint, live, self.jitter, schedule.tick)
        self.db.watchers.append(self.check)
        self.network = Network(schedule, self.jitter, self.reach)
        self.provider.crash = self.network.crash
        self.asked: set[str] = set()
        # The failures that a person has seen, and how often this person asked to try a row again.
        self.noticed: set[tuple[str, str, int]] = set()
        self.retried: Counter[tuple[str, str]] = Counter()
        self.tasks: list[asyncio.Task] = []
        self.decided: dict[tuple[str, str], object] = {}
        self.left = False
        self.most: dict[str, int] = defaultdict(int)
        self.engine: Engine
        self.fingerprint = Fingerprint()

    def reach(self, what: str):
        self.result.reached[what] += 1

    def watch(self, event: object):
        """Note the situations in SOMETIMES that the dataflow is told about."""
        match event:
            case Slot(open=False):
                self.left = True
            case Lost(started=True):
                self.reach("a worker was lost during a run")
            case Lost(started=False):
                self.reach("a run was assigned to a worker that had left")
            case Cut(rows=rows):
                if self.left and any(channel == "rows" for channel, _ in rows):
                    self.reach("a worker left in the cut of a change")
                self.left = False

    def review(self):
        """Note the situations in SOMETIMES that show in what the provider did."""
        calls: dict[str, list[Call]] = defaultdict(list)
        for call in self.provider.calls:
            calls[call.operation].append(call)
        for row in self.db.log:
            sent = calls[row["operation"]]
            if row["status"] == "unknown":
                acted = [call.acted for call in sent if call.acted is not None]
                self.reach("an unknown outcome had happened" if acted else "an unknown outcome had not happened")
                if acted and row["settled_at"] - START < min(acted):
                    self.reach("a call took effect after the runtime had given up on it")
        if any(len(sent) > 1 for sent in calls.values()):
            self.reach("an idempotent action went out again")

    # What is true at every commit

    def check(self):
        for sku, row in self.db.tables.get("app.stock", {}).items():
            self.most[sku] = max(self.most[sku], row["units"])
            if (used := self.db.balance("used", f"stock/{sku}")) > self.most[sku]:
                self.result.broke("in stock", f"{used} of {self.most[sku]} units of {sku} are taken")
        for key, value in self.db.outputs("bindings").items():
            if self.decided.setdefault(key, value) != value:
                self.result.broke("stable", f"{key} was {self.decided[key]} and is {value}")
        if self.schedule.clerk:
            for operation in self.db.unknown().keys() - self.asked:
                self.asked.add(operation)
                self.tasks.append(asyncio.create_task(self.clerk(operation)))
            for failure in self.db.failures():
                owner = tuple(failure["owner"])
                notice = (*owner, failure["since"])
                if notice in self.noticed:
                    continue
                self.noticed.add(notice)
                self.reach(f"a failure was {failure['kind']}")
                if self.retried[owner] < RETRIES:
                    self.retried[owner] += 1
                    self.tasks.append(asyncio.create_task(self.retry(*owner)))

    async def clerk(self, operation: str):
        """A person finds out what became of a call that can no longer arrive, until their answer counts."""
        while True:
            await sleep(self.schedule.clerk)
            while self.provider.flying(operation):
                await sleep(50)
            if (row := self.db.unknown().get(operation)) is None:
                return
            self.reach("a person settled a call")
            self.answer(operation, row)

    def answer(self, operation: str, row: dict[str, Any]):
        if not self.provider.happened(operation):
            self.db.settle(operation, refusal=NEVER)
        elif row["target"] is None:
            self.db.settle(operation, receipt="null")
        else:
            [call] = [call for call in self.provider.calls if call.operation == operation][:1]
            self.db.settle(operation, receipt=f'"{THINGS[call.action]} for {call.key.split("/")[-1]}"')

    async def retry(self, workflow: str, key: str):
        """A person thinks that it may work now."""
        await sleep(self.schedule.clerk)
        self.reach("a person retried a failure")
        self.db.retry(workflow, key)

    # The run

    async def play(self):
        for edit in sorted(self.schedule.edits, key=lambda edit: edit.at):
            if edit.at:
                await sleep(max(edit.at - now(), 0))
                self.db.edit(edit)

    async def join(self):
        for number, peer in sorted(enumerate(self.schedule.workers), key=lambda item: item[1].at):
            await sleep(max(peer.at - now(), 0))
            faults = tuple(fault for fault in self.schedule.faults if fault.worker == number)
            self.network.start(number, shop(self.provider, peer.code, number), faults)

    async def run(self) -> Result:
        # Rows of time zero exist before the runtime starts.
        for edit in self.schedule.edits:
            if not edit.at:
                self.db.edit(edit)
        try:
            await self.session()
        except BaseExceptionGroup as group:
            for error in leaves(group):
                self.result.broke("contained", f"{type(error).__name__}: {error}")
        if any(fault.action == "corrupt" for fault in self.schedule.faults):
            # A worker that lies can report any answer it likes. It still must not hurt the runtime.
            self.result.broken = [item for item in self.result.broken if item[0] in ("contained", "in stock")]
        self.result.ended = now()
        self.result.answers = {**self.db.outputs(), **self.db.outputs("bindings")}
        self.effects()
        self.review()
        self.result.events = [process.counts for process in self.network.processes]
        self.result.fingerprint = str(self.fingerprint)
        for task in self.tasks + self.network.tasks:
            task.cancel()
        return self.result

    async def session(self):
        drain = listener.Drain()
        start = Engine.__init__

        def watched(engine: Engine, *args):
            *args, emit = args

            async def seen(effect):
                self.fingerprint.see(effect)
                await emit(effect)

            self.engine = engine
            start(engine, *args, seen)

        step, queue = Engine.step, Engine.queue

        async def stepped(engine: Engine, entry: Any):
            self.watch(entry)
            await step(engine, entry)

        async def queued(engine: Engine, event: Any):
            self.watch(event)
            await queue(engine, event)

        name = UUID(int=self.schedule.jitter)
        with (
            patch.multiple(
                listener,
                connect=self.db.connect,
                insert=self.db.insert,
                serve=self.network.serve,
                server=direct,
                uuid4=lambda: name,
            ),
            patch.object(worker, "connect", self.network.connect),
            patch.object(Engine, "__init__", watched),
            patch.multiple(Engine, step=stepped, queue=queued),
        ):
            async with listener.listen(
                "sim", workers=self.schedule.slots, timeout=LEASE / 1000, drain=drain, journal=self.journal
            ):
                play, join = asyncio.create_task(self.play()), asyncio.create_task(self.join())
                self.tasks += [play, join]
                await asyncio.gather(play, join)
                await sleep(max(self.schedule.calm - now(), 0))
                self.network.calm = True
                # Long pauses follow, and a cut every few milliseconds would only slow the run down.
                self.db.tick = max(self.schedule.tick, 1000)
                await self.settle(drain)

    async def settle(self, drain: listener.Drain):
        """Wait until nothing is left to do and what came of it is right.

        Pauses after failures take seconds in which nothing happens, so an early look can be too early.
        """
        begun, before = now(), self.result.broken
        try:
            async with asyncio.timeout(PATIENCE / 1000):
                while True:
                    self.result.broken = before.copy()
                    self.result.broke("progress", f"work is left after {now() - begun} ms: {self.open()}")
                    # A drain on an engine without a worker would wait for one.
                    await drain.wait()
                    self.result.broken = before.copy()
                    self.end()
                    if self.result.broken == before and not self.soon():
                        return
                    await sleep(500)
        except TimeoutError:
            pass

    def soon(self) -> bool:
        """Whether an unknown outcome will still be settled, by a person or by sending the letter again."""
        never = any(mood.site == "mail" and not mood.times for mood in self.schedule.moods)
        return any(self.schedule.clerk or (row["action"] == "mail" and not never) for row in self.db.unknown().values())

    def open(self) -> str:
        jobs = {n: type(w.exchange).__name__ for n, w in self.engine.slots.items() if w.epoch is not None}
        return f"slots {jobs}, refused {sorted(set(self.network.refusals))}"

    # What is true at the end

    def end(self):
        tables, broke = self.db.tables, self.result.broke
        unknown = self.db.unknown()
        blocked = {row["owner"] for row in unknown.values()}
        answers = self.db.outputs()
        failed = {tuple(failure["owner"]) for failure in self.db.failures()}
        for key, right in expected(tables, self.schedule.moods).items():
            if f"fulfil:{key}" in blocked:
                continue
            actual, stuck = answers.get(("fulfil", key)), ("fulfil", key) in failed
            if (actual is None) != stuck:
                broke("progress", f"{key} is {actual!r} and has {'a' if stuck else 'no'} failure")
            action = tables["app.orders"][key]["kind"]
            if action in ("ship", "mail") and right != {None} and key not in self.kept(action):
                # A call that never arrived counts as refused, once a person has said so.
                right = {"refused"}
            elif any(row["subkey"] == key and row["refusal"] == NEVER for row in self.db.log):
                # The same for one that the provider would never have taken.
                right = right | {"refused"}
            if None in right:
                self.reach("a row without an answer")
            if actual not in right:
                broke("progress" if actual is None else "same end", f"{key} is {actual!r} and should be {right}")
        for _, key in answers.keys() - {("fulfil", key) for key in tables.get("app.orders", {})}:
            if key not in tables.get("app.trips", {}):
                broke("same end", f"{key} has an answer and no row")
        requests = tables.get("app.requests", {})
        won = [key for (_, key), value in self.db.outputs("bindings").items() if value == "won"]
        able = [key for key in requests if ("claim", key) not in failed]
        if len(won) > 2 or len(won) < min(2, len(able)):
            broke("same end", f"{won} won one of 2 seats")
        for workflow, table in (("travel", "app.trips"), ("claim", "app.requests")):
            for key in tables.get(table, {}):
                stuck = (workflow, key) in failed
                if (workflow, key) not in {**answers, **self.db.outputs("bindings")} and not stuck:
                    if f"{workflow}:{key}" not in blocked:
                        broke("progress", f"{key} has no answer and no failure")
                elif stuck and not any((m.site, m.key, m.times) == (workflow, key, 0) for m in self.schedule.moods):
                    broke("progress", f"{key} failed for good and its code works")
        self.holds(blocked)
        jobs = [n for n, w in self.engine.slots.items() if w.epoch is not None and not w.closed]
        if jobs:
            broke("no leaks", f"slots {jobs} have a job")
        serving = sum(not worker.closed for worker in self.engine.slots.values())
        if serving < (wanted := min(self.schedule.slots, len(self.schedule.workers))):
            broke("no leaks", f"{serving} of {wanted} workers have a slot. {self.open()}")

    def holds(self, blocked: set[str]):
        """The balance and the answers agree with what the provider keeps."""
        kept = self.kept("reserve")
        left = {failure["owner"][1] for failure in self.db.failures() if failure["kind"] == "refused"}
        orders = self.db.tables.get("app.orders", {})
        totals: dict[str, int] = defaultdict(int)
        for key, units in kept.items():
            row = orders.get(key)
            if row and row["kind"] == "hold":
                totals[row["sku"]] += units
            elif not blocked and key not in left:
                self.result.broke("balanced", f"the provider keeps {key} and nobody wants it")
        if blocked:
            return
        for sku in self.db.tables.get("app.stock", {}):
            used = self.db.balance("used", f"stock/{sku}")
            # An order keeps its room after the shelf in it was refused.
            empty = {row["subkey"] for row in self.db.log if row["action"] == "reserve" and row["status"] == "refusal"}
            spare = sum(row["units"] for key, row in orders.items() if row["sku"] == sku and key in empty - kept.keys())
            if not totals[sku] <= used <= totals[sku] + spare:
                self.result.broke("balanced", f"stock of {sku} is {used} and the provider keeps {totals[sku]}")
        for (_, key), answer in self.db.outputs().items():
            if answer == "held" and key not in kept:
                self.result.broke("balanced", f"{key} is held and the provider has nothing")

    def kept(self, action: str) -> dict[str, int]:
        """What exists at the provider, by key."""
        kept: dict[str, int] = {}
        for call in sorted((c for c in self.provider.calls if c.acted is not None), key=lambda c: c.acted or 0):
            if call.action == action:
                if call.verb != "undo":
                    kept[call.key] = call.units
                else:
                    kept.pop(call.key, None)
        return kept

    def effects(self):
        """These hold even if the runtime has stopped."""
        broke = self.result.broke
        for operation, n in Counter(call.operation for call in self.provider.calls if call.action != "mail").items():
            if n > 1:
                broke("one effect", f"operation {operation[:8]} was sent {n} times")
        there: set[tuple[str, str]] = set()
        for call in sorted((c for c in self.provider.calls if c.acted is not None), key=lambda c: c.acted or 0):
            thing = call.action, call.key
            if call.verb == "do" and thing in there:
                broke("one effect", f"{call.action} {call.key} happened twice")
            (there.discard if call.verb == "undo" else there.add)(thing)
        # The last row counts. An unknown outcome gets a second one when it is settled.
        known = {row["operation"]: row["status"] for row in self.db.log}
        for call in self.provider.calls:
            if call.acted is not None and (status := known.get(call.operation)) not in ("result", "unknown"):
                broke("no silent call", f"{call.verb} {call.action} {call.key} happened, and the history says {status}")


def run(schedule: Schedule, journal: Path | None = None) -> Result:
    if journal is not None:
        with suppress(FileNotFoundError):
            journal.unlink()

    async def main() -> Result:
        return await World(schedule, journal).run()

    return execute(main)
