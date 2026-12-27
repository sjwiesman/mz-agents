"""Run one schedule, and report every property that it breaks.

always
  contained      nothing that a worker does stops the runtime
  one effect     no operation is sent twice unless it is idempotent, and no key has two effects at once
  stable         a decision never changes
  in stock       the balance never exceeds the most there ever was
  right then     an answer is right for the rows and the build at the moment that it is from
  in order       the job that has waited longest goes to the process that runs the fewest
  alone          a job that was in two dying processes in a row runs alone, and no other job does
  own fault      a job is given up for three losses that were its own, or for one of a process that it had alone
  connected      a process that reads keeps its connection, however slow that is
once the faults stop
  progress       every row reaches an answer, a visible failure or an unknown outcome
  same end       answers equal those of the final rows, whatever happened on the way
  no silent call every effect is in the history, or an unknown outcome says that it may exist
  balanced       the balance equals what the provider holds
  no leaks       no job is open, and every healthy worker has a slot
  clean leave    a worker that is asked to leave ends its job first and then goes
"""

import asyncio
import json
from collections import Counter, defaultdict
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID

from mz_workflows.sdk import process
from mz_workflows_runtime import connections, listener
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.engine import Engine
from mz_workflows_runtime.inputs import ANSWERED, Completion, Greeting, Lost, Settlement, Slot
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.replay import Fingerprint

from .clock import START, Jitter, direct, execute, now, sleep
from .line import PROBES, Line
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
# How often a person tries a row again after the same failure in the same build before leaving it alone.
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
        "a person took an answer back",
        "a person retried a failure",
        "a failure was raised",
        "a failure was lost",
        "a failure was unanswered",
        "a failure was refused",
        "a failure was stuck",
        "another build took over during a job",
        "another build took over during a call",
        "an earlier build came back during a job",
        "a build undid the hold of another",
        "a worker left during a job",
        "a worker left without a job",
        "a job reached a worker that was leaving",
        "a job left the line before a worker took it",
        "several jobs started at once",
        "a job started while younger ones waited",
        "a job went past a busier process",
        "a process died with several workers",
        "a job ran alone",
        "a process was kept free for a job that runs alone",
        "a job with company was lost twice",
        "a process waited to write",
        "the runtime waited to write",
        "a person settled an undo",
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
        artifact = shop(self.provider).build_artifact()
        live = [(view.name, name) for view in load(artifact).specification.views for name in view.live_fields]
        self.db = Materialize(artifact, live, self.jitter, schedule.tick)
        # The number of each build that is deployed.
        self.numbers = {self.db.active: 1}
        # What the rows and the active build were from each time on.
        self.past: list[tuple[int, dict[str, dict[str, Any]], str]] = []
        # How many published versions have been checked.
        self.judged = 0
        self.db.watchers += [self.remember, self.check]
        self.network = Network(schedule, self.jitter, self.reach, self.result.broke)
        self.provider.crash = self.network.crash
        self.asked: set[str] = set()
        # The failures that a person has seen, and how often this person asked to try a row again.
        self.noticed: set[tuple[str, str, int]] = set()
        self.retried: Counter[tuple] = Counter()
        self.tasks: list[asyncio.Task] = []
        self.decided: dict[tuple[str, str], object] = {}
        self.left = False
        self.most: dict[str, int] = defaultdict(int)
        self.engine: Engine
        self.fingerprint = Fingerprint()
        self.line = Line(self.result.broke, self.reach)

    def reach(self, what: str):
        self.result.reached[what] += 1

    def watch(self, event: object):
        """Note the situations in SOMETIMES that the dataflow is told about."""
        match event:
            case Lost(id, fate) | Settlement(id, _, fate):
                self.line.ended(id, fate)
            case Completion(id):
                self.line.ended(id, ANSWERED)
        match event:
            case Slot(number, open=False):
                self.left = True
                if (slot := self.engine.slots[number]).leaving:
                    self.reach("a worker left " + ("without a job" if slot.epoch is None else "during a job"))
            case Lost(fate=None):
                self.reach("a run was assigned to a worker that had left")
            case Lost():
                self.reach("a worker was lost during a run")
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
        builds = [worker.build for worker in self.schedule.workers]
        makers: dict[tuple[str, str], int] = {}
        for call in self.provider.calls:
            thing, build = (call.action, call.key), builds[call.worker]
            if call.verb == "undo" and makers.get(thing, build) != build:
                self.reach("a build undid the hold of another")
            elif call.verb != "undo":
                makers[thing] = build

    def code(self, fingerprint: str) -> int:
        """The version that this build has. If workers disagree, the first one is right, unless its hello is corrupt."""
        code = self.engine.sources.get((fingerprint, "python"), "")
        return int(code) if code.isdecimal() else 1

    # What is true at every commit

    def remember(self):
        now = deepcopy(self.db.tables), self.db.active
        if self.past:
            self.line.deleted |= self.rows(self.past[-1][1]) - self.rows(now[0])
        if not self.past or self.past[-1][1:] != now:
            self.past.append((self.db.oracle, *now))

    @staticmethod
    def rows(tables: dict[str, dict[str, Any]]) -> set[tuple[str, str]]:
        """The job that every row stands for."""
        names = {"fulfil": "app.orders", "travel": "app.trips", "claim": "app.requests"}
        return {(workflow, key) for workflow, table in names.items() for key in tables.get(table, ())}

    def judge(self):
        """Compare each new answer with the rows and the build at its epoch."""
        new, self.judged = self.db.versions[self.judged :], len(self.db.versions)
        for kind, workflow, key, epoch, encoded, *_ in new:
            if kind not in ("live", "bindings") or encoded is None:
                continue
            _, tables, active = [past for past in self.past if past[0] <= epoch][-1]
            code, value = self.code(active), json.loads(encoded)
            if kind == "bindings":
                if (workflow, key) not in self.decided and value not in (f"won {code}", f"lost {code}"):
                    self.result.broke("right then", f"{key} is {value!r} under code {code}")
            elif workflow == "fulfil" and tables["app.orders"].get(key, {}).get("kind") in ("price", "fee"):
                if value not in (
                    right := expected(tables, self.schedule.moods, code, self.provider.told)[key] | {"no fee"}
                ):
                    self.result.broke("right then", f"{key} was {value!r} at {epoch - START}, which is not in {right}")
            elif workflow == "fulfil" and key not in tables["app.orders"]:
                self.result.broke("right then", f"{key} had an answer at {epoch - START} and no row")

    def check(self):
        self.judge()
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
                # A row can fail in a function of one build and then in another function of the next one.
                cause = (*owner, failure["kind"], failure.get("name"), self.db.active)
                if self.retried[cause] < RETRIES:
                    self.retried[cause] += 1
                    self.tasks.append(asyncio.create_task(self.retry(*owner)))

    async def clerk(self, operation: str):
        """A person finds out what became of a call that can no longer arrive, until their answer counts."""
        while True:
            await sleep(self.schedule.clerk)
            while self.provider.flying(operation):
                await sleep(50)
            if operation not in self.db.unknown():
                return
            if self.provider.happened(operation) and (operation, None, NEVER) in self.db.settlements:
                # The answer did not count, because a repeat was out. That one has arrived since.
                self.reach("a person took an answer back")
                self.db.withdraw(operation)
                await sleep(50)
                if operation not in self.db.unknown():
                    return
            self.reach("a person settled a call")
            self.answer(operation)

    def answer(self, operation: str):
        if not self.provider.happened(operation):
            self.db.settle(operation, refusal=NEVER)
            return
        [call] = [call for call in self.provider.calls if call.operation == operation][:1]
        if call.verb == "undo":
            # The refund of a saga names what it takes back in its target, and has no receipt either.
            self.reach("a person settled an undo")
            self.db.settle(operation, receipt="null")
        else:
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
            self.network.start(number, shop(self.provider, peer.code, number, peer.build), peer, faults)

    async def deploy(self):
        """Somebody deploys and activates builds, whether or not they have workers."""
        steps = [(max(s.at - s.ahead, 0), 0, s.build) for s in self.schedule.switches]
        steps += [(s.at, 1, s.build) for s in self.schedule.switches]
        for at, activates, build in sorted(steps):
            await sleep(max(at - now(), 0))
            fingerprint = self.db.deploy(shop(self.provider, build=build).build_artifact())
            self.numbers[fingerprint] = build
            if activates and fingerprint != self.db.active:
                if any(worker.epoch is not None for worker in self.engine.slots.values()):
                    self.reach("another build took over during a job")
                    if any(active == fingerprint for _, _, active in self.past):
                        self.reach("an earlier build came back during a job")
                if any(call.flying for call in self.provider.calls):
                    self.reach("another build took over during a call")
                self.db.activate(fingerprint)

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
        self.result.events = [peer.counts for peer in self.network.peers]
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

        @asynccontextmanager
        async def followed(program: str, *args):
            async with direct(program + PROBES, *args) as db:
                await self.line.follow(db)
                advance = db.advance

                async def advanced(*args) -> int:
                    epoch = await advance(*args)
                    self.line.check(epoch, self.rows(self.db.tables))
                    return epoch

                with patch.object(db, "advance", advanced):
                    yield db

        step, queue, admit = Engine.step, Engine.queue, Engine.admit

        async def stepped(engine: Engine, entry: Any):
            self.watch(entry)
            await step(engine, entry)

        async def queued(engine: Engine, event: Any):
            self.watch(event)
            await queue(engine, event)

        async def admitted(engine: Engine, greeting: Greeting):
            if slot := await admit(engine, greeting):
                self.line.homes[slot.number] = self.network.homes[greeting.peer]
            return slot

        name = UUID(int=self.schedule.jitter)
        with (
            patch.multiple(
                listener,
                connect=self.db.connect,
                insert=self.db.insert,
                serve=self.network.serve,
                server=followed,
                uuid4=lambda: name,
            ),
            patch.object(connections, "Connected", self.network.connected),
            patch.multiple(
                process,
                connect=self.network.connect,
                # The supervisor of a process and the process itself wait equally long.
                PAUSE=self.schedule.restart / 1000,
                FULL=self.schedule.restart / 1000,
            ),
            patch.object(Engine, "__init__", watched),
            patch.multiple(Engine, step=stepped, queue=queued, admit=admitted),
        ):
            async with listener.listen(
                "sim", workers=self.schedule.slots, timeout=LEASE / 1000, drain=drain, journal=self.journal
            ):
                running = [asyncio.create_task(part) for part in (self.play(), self.join(), self.deploy())]
                self.tasks += running
                await asyncio.gather(*running)
                gone = max(worker.until for worker in self.schedule.workers)
                await sleep(max(max(self.schedule.calm, gone) - now(), 0))
                self.network.calm = True
                # Long pauses follow, and a cut every few milliseconds would only slow the run down.
                self.db.tick = max(self.schedule.tick, 1000)
                await self.settle(drain)

    async def settle(self, drain: listener.Drain):
        """Wait until nothing is left to do and what came of it is right.

        Pauses after failures take seconds in which nothing happens, so an early look can be too early.
        """
        begun = now()
        wrong: list[tuple[str, str]] = []
        try:
            async with asyncio.timeout(PATIENCE / 1000):
                while True:
                    # A drain on an engine without a worker would wait for one.
                    await drain.wait()
                    wrong = self.look()
                    if not wrong and not self.soon():
                        return
                    await sleep(500)
        except TimeoutError:
            # The runtime was idle and wrong. That says more than that it is busy at this moment.
            for name, detail in wrong or [("progress", f"work is left after {now() - begun} ms: {self.open()}")]:
                self.result.broke(name, detail)

    def look(self) -> list[tuple[str, str]]:
        """What is wrong at this moment. It counts only if it stays, unlike what broke at a commit."""
        kept, self.result.broken = self.result.broken, []
        try:
            self.end()
            return self.result.broken
        finally:
            self.result.broken = kept

    def soon(self) -> bool:
        """Whether an unknown outcome will still be settled, by a person or by sending the letter again."""
        never = any(mood.site == "mail" and not mood.times for mood in self.schedule.moods)
        return any(self.schedule.clerk or (row["action"] == "mail" and not never) for row in self.db.unknown().values())

    def open(self) -> str:
        jobs = {n: type(w.exchange).__name__ for n, w in self.engine.slots.items() if w.epoch is not None}
        return f"slots {jobs}, refused {sorted(set(self.network.refusals))}"

    # What is true at the end

    def end(self):
        tables, broke, code = self.db.tables, self.result.broke, self.code(self.db.active)
        unknown = self.db.unknown()
        blocked = {row["owner"] for row in unknown.values()}
        answers = self.db.outputs()
        # A refused undo is about a hold that nobody wants any more. The row has its answer all the same.
        failed = {tuple(failure["owner"]) for failure in self.db.failures() if failure["kind"] != "refused"}
        for key, right in expected(tables, self.schedule.moods, code, self.provider.told).items():
            if f"fulfil:{key}" in blocked:
                continue
            actual, stuck = answers.get(("fulfil", key)), ("fulfil", key) in failed
            if (actual is None) != stuck:
                broke("progress", f"{key} is {actual!r} and has {'a' if stuck else 'no'} failure")
            action = tables["app.orders"][key]["kind"]
            if action in ("ship", "mail") and right == {None} and key in self.kept(action):
                # An earlier build has done it, and the active one could not.
                right = {f"{THINGS[action]} for {key}"}
            elif action in ("ship", "mail") and right != {None} and key not in self.kept(action):
                # A call that never arrived counts as refused, once a person has said so.
                right = {"refused"}
            elif any(row["subkey"] == key and row["refusal"] == NEVER for row in self.db.log):
                # The same for one that the provider would never have taken.
                right = right | {"refused"}
            if action in ("ship", "mail") and self.other(action, key, tables["app.orders"][key]):
                # Nothing takes back what is done, and no other request fits. Somebody has to see that.
                right = {None}
            if None in right:
                self.reach("a row without an answer")
            if actual not in right:
                broke("progress" if actual is None else "same end", f"{key} is {actual!r} and should be {right}")
        for _, key in answers.keys() - {("fulfil", key) for key in tables.get("app.orders", {})}:
            if key not in tables.get("app.trips", {}):
                broke("same end", f"{key} has an answer and no row")
        requests = tables.get("app.requests", {})
        won = [key for (_, key), value in self.db.outputs("bindings").items() if value.startswith("won")]
        able = [key for key in requests if ("claim", key) not in failed]
        if len(won) > 2 or len(won) < min(2, len(able)):
            broke("same end", f"{won} won one of 2 seats")
        for workflow, table in (("travel", "app.trips"), ("claim", "app.requests")):
            for key in tables.get(table, {}):
                stuck = (workflow, key) in failed
                if (workflow, key) not in {**answers, **self.db.outputs("bindings")} and not stuck:
                    if f"{workflow}:{key}" not in blocked:
                        broke("progress", f"{key} has no answer and no failure")
                elif stuck and not any(
                    (m.site, m.key, m.times) == (workflow, key, 0) and m.code in (0, code) for m in self.schedule.moods
                ):
                    broke("progress", f"{key} failed for good and its code works")
        self.holds(blocked)
        for what in self.network.rude:
            broke("clean leave", what)
        for peer in self.network.peers:
            if peer.stop.is_set() and peer.chair:
                broke("clean leave", f"worker {peer.number} was asked to leave and still runs")
        jobs = [n for n, w in self.engine.slots.items() if w.epoch is not None and not w.closed]
        if jobs:
            broke("no leaks", f"slots {jobs} have a job")
        for fingerprint, build in self.numbers.items():
            slots = [w for w in self.engine.slots.values() if w.deployed.fingerprint == fingerprint and not w.closed]
            able = [
                w for w in self.schedule.workers if (w.build, w.code, w.until) == (build, self.code(fingerprint), 0)
            ]
            if len(slots) < (wanted := min(self.schedule.slots, len(able))):
                broke("no leaks", f"{len(slots)} of {wanted} workers of build {build} have a slot. {self.open()}")

    def other(self, action: str, key: str, order: dict[str, Any]) -> bool:
        """Whether this was done or refused for good for an earlier version of the order."""
        ends = [row for row in self.db.log if (row["action"], row["subkey"]) == (action, key)]
        if not ends or ends[-1]["status"] == "unknown":
            return False
        return json.loads(ends[-1]["target"]) != {"order": key, "sku": order["sku"], "units": order["units"]}

    def holds(self, blocked: set[str]):
        """The balance and the answers agree with what the provider keeps."""
        kept = self.kept("reserve")
        failures = self.db.failures()
        left = {failure["owner"][1] for failure in failures if failure["kind"] == "refused"}
        # A run that failed says nothing about what the row held before.
        failed = {failure["owner"][1] for failure in failures if failure["owner"][0] == "fulfil"}
        orders = self.db.tables.get("app.orders", {})
        for key in kept:
            row = orders.get(key)
            wanted = row and (row["kind"] == "hold" or key in failed)
            if not wanted and not blocked and key not in left:
                self.result.broke("balanced", f"the provider keeps {key} and nobody wants it")
        if blocked:
            return
        # The last grant counts. A change that the pool refuses leaves the order with the room that it had.
        rooms: dict[str, dict[str, Any]] = {}
        for row in self.db.log:
            if row["action"] == "room" and row["status"] == "result":
                rooms[row["subkey"]] = json.loads(row["target"]) if row["target"] else {}
        totals: Counter[str] = Counter()
        for room in rooms.values():
            if room:
                totals[room["sku"]] += room["units"]
        for sku in self.db.tables.get("app.stock", {}):
            if (used := self.db.balance("used", f"stock/{sku}")) != totals[sku]:
                self.result.broke("balanced", f"stock of {sku} is {used} and the grants add up to {totals[sku]}")
        for key, units in kept.items():
            if key not in left and units != (room := rooms.get(key, {}).get("units", 0)):
                self.result.broke("balanced", f"the provider keeps {units} for {key}, which has room for {room}")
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
