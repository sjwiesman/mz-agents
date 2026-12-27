"""Run one schedule, and report every property that it breaks.

always
  contained      nothing that a worker does stops the runtime
  one effect     no operation is sent twice, and no key has two effects at once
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
from unittest.mock import patch
from uuid import UUID

from mz_workflows.sdk import worker
from mz_workflows_runtime import listener
from mz_workflows_runtime.engine import Engine
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.replay import Fingerprint

from .clock import Jitter, direct, execute, now, sleep
from .materialize import Materialize
from .network import Network
from .schedule import Schedule
from .shop import Provider, expected, shop

# Virtual milliseconds. A worker that says nothing for this long is lost.
LEASE = 1000
# How long a run may take to finish its work after the last fault.
PATIENCE = 30_000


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
        self.asked: set[str] = set()
        self.tasks: list[asyncio.Task] = []
        self.decided: dict[tuple[str, str], object] = {}
        self.most: dict[str, int] = defaultdict(int)
        self.engine: Engine
        self.fingerprint = Fingerprint()

    def reach(self, what: str):
        self.result.reached[what] += 1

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

    async def clerk(self, operation: str):
        """A person finds out what became of a call, once it can no longer arrive."""
        await sleep(self.schedule.clerk)
        while self.provider.flying(operation):
            await sleep(50)
        row = self.db.unknown().get(operation)
        if row is None:
            return
        self.reach("a person settled a call")
        if not self.provider.happened(operation):
            self.db.settle(operation, refusal="it never arrived")
        elif row["target"] is None:
            self.db.settle(operation, receipt="null")
        else:
            [call] = [call for call in self.provider.calls if call.operation == operation][:1]
            thing = {"ship": "van", "reserve": "shelf", "charge": "charge"}[call.action]
            self.db.settle(operation, receipt=f'"{thing} for {call.key.split("/")[-1]}"')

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
            self.network.start(number, shop(self.provider, peer.code), faults)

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
        self.result.ended = now()
        self.result.answers = {**self.db.outputs(), **self.db.outputs("bindings")}
        self.effects()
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
        ):
            async with listener.listen(
                "sim", workers=self.schedule.slots, timeout=LEASE / 1000, drain=drain, journal=self.journal
            ):
                play, join = asyncio.create_task(self.play()), asyncio.create_task(self.join())
                self.tasks += [play, join]
                await asyncio.gather(play, join)
                await sleep(max(self.schedule.calm - now(), 0))
                self.network.calm = True
                await self.settle(drain)

    async def settle(self, drain: listener.Drain):
        """Wait until nothing is left to do, and look at what came of it."""
        begun = now()
        try:
            async with asyncio.timeout(PATIENCE / 1000):
                while True:
                    # A drain on an engine without a worker would wait for one.
                    await drain.wait()
                    if not self.schedule.clerk or not self.db.unknown():
                        break
                    await sleep(100)
        except TimeoutError:
            self.result.broke("progress", f"work is left after {now() - begun} ms: {self.open()}")
            return
        self.end()

    def open(self) -> str:
        jobs = {n: type(w.exchange).__name__ for n, w in self.engine.slots.items() if w.epoch is not None}
        return f"slots {jobs}, refused {sorted(set(self.network.refusals))}"

    # What is true at the end

    def end(self):
        tables, broke = self.db.tables, self.result.broke
        unknown = self.db.unknown()
        blocked = {row["owner"] for row in unknown.values()}
        answers = self.db.outputs()
        for key, answer in expected(tables, self.schedule.moods).items():
            owner = f"fulfil:{key}"
            actual = answers.get(("fulfil", key))
            ships = tables["app.orders"][key]["kind"] == "ship" and answer is not None
            if ships and not any(call.acted is not None for call in self.shipped(key)):
                # A call that never arrived counts as refused, once a person has said so.
                answer = "refused"
            if owner in blocked:
                continue
            if answer is None:
                self.reach("a row without an answer")
                if actual is not None:
                    broke("same end", f"{key} is {actual!r} and its code fails")
            elif actual is None:
                broke("progress", f"{key} has no answer")
            elif actual != answer:
                broke("same end", f"{key} is {actual!r} and should be {answer!r}")
        for _, key in answers.keys() - {("fulfil", key) for key in tables.get("app.orders", {})}:
            if key not in tables.get("app.trips", {}):
                broke("same end", f"{key} has an answer and no row")
        requests = tables.get("app.requests", {})
        won = [key for (_, key), value in self.db.outputs("bindings").items() if value == "won"]
        if len(won) > 2 or (requests and len(won) < min(2, len(requests))):
            broke("same end", f"{won} won one of 2 seats")
        self.holds(blocked)
        jobs = [n for n, w in self.engine.slots.items() if w.epoch is not None and not w.closed]
        if jobs:
            broke("no leaks", f"slots {jobs} have a job")
        serving = sum(not worker.closed for worker in self.engine.slots.values())
        if serving < (wanted := min(self.schedule.slots, len(self.schedule.workers))):
            broke("no leaks", f"{serving} of {wanted} workers have a slot. {self.open()}")

    def shipped(self, key: str):
        return [c for c in self.provider.calls if c.action == "ship" and c.verb == "do" and c.key == key]

    def holds(self, blocked: set[str]):
        """The balance and the answers agree with what the provider keeps."""
        kept = self.kept("reserve")
        orders = self.db.tables.get("app.orders", {})
        totals: dict[str, int] = defaultdict(int)
        for key, units in kept.items():
            row = orders.get(key)
            if row and row["kind"] == "hold":
                totals[row["sku"]] += units
            elif not blocked:
                self.result.broke("balanced", f"the provider keeps {key} and nobody wants it")
        if blocked:
            return
        for sku in self.db.tables.get("app.stock", {}):
            used = self.db.balance("used", f"stock/{sku}")
            if used != totals[sku]:
                self.result.broke("balanced", f"stock of {sku} is {used} and the provider keeps {totals[sku]}")
        for (_, key), answer in self.db.outputs().items():
            if answer == "held" and key not in kept:
                self.result.broke("balanced", f"{key} is held and the provider has nothing")

    def kept(self, action: str) -> dict[str, int]:
        """What exists at the provider, by key."""
        kept: dict[str, int] = {}
        for call in sorted((c for c in self.provider.calls if c.acted is not None), key=lambda c: c.acted or 0):
            if call.action == action:
                if call.verb == "do":
                    kept[call.key] = call.units
                else:
                    kept.pop(call.key, None)
        return kept

    def effects(self):
        """These hold even if the runtime has stopped."""
        broke = self.result.broke
        for operation, n in Counter(call.operation for call in self.provider.calls).items():
            if n > 1:
                broke("one effect", f"operation {operation[:8]} was sent {n} times")
        there: set[tuple[str, str]] = set()
        for call in sorted((c for c in self.provider.calls if c.acted is not None), key=lambda c: c.acted or 0):
            thing = call.action, call.key
            if call.verb == "do" and thing in there:
                broke("one effect", f"{call.action} {call.key} happened twice")
            (there.add if call.verb == "do" else there.discard)(thing)
        known = {row["operation"] for row in self.db.log}
        for call in self.provider.calls:
            if call.acted is not None and call.operation not in known:
                broke("no silent call", f"nobody knows about {call.verb} {call.action} {call.key}")


def run(schedule: Schedule, journal: Path | None = None) -> Result:
    if journal is not None:
        with suppress(FileNotFoundError):
            journal.unlink()

    async def main() -> Result:
        return await World(schedule, journal).run()

    return execute(main)
