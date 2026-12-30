"""Run one schedule, and report every property that it breaks.

always
  contained      nothing that a worker does stops the runtime
  one effect     no operation is sent twice unless it is idempotent, and no key has two effects at once
  stable         a decision never changes
  in stock       new grants fit the supply at their epoch
  saga           the result follows the earned receipts and inverses in order
  atomic page    every member of a page binds in one transaction
  first vote     the earliest eligible label or timeout decides each review
  graph          each publication agrees with the source, seal and observation version
  right then     an answer is right for the rows and the build at the moment that it is from
  in order       the job that has waited longest goes to the process that runs the fewest
  death history  each process loss counts until the job answers or retires, even while it waits
  alone          a job that lost two processes runs without neighbors until it answers
  own fault      a job is given up for three losses that were its own, or for one of a process that it had alone
  retry delay    an evaluation waits out the pause after a loss, even when its inputs change
  connected      a process that reads keeps its connection, however slow that is
  admitted       a worker gets a slot exactly if its build is deployed, its digest fits and there is room
  waits          a request that waits names what it lacks, and passes only once that is there
  program        each generated execution follows its live path and its validated freezes and holds
  needs          whoever needs a missing row waits, lets go of nothing, freezes nothing and names it
  explained      the balances, grants and refusals follow from the proposals that the runtime accepted
  published      each commit has exactly the keys, amounts and operations of the ledger at its epoch
once the faults stop
  progress       every row reaches an answer, a visible failure or an unknown outcome
  same end       answers equal those of the final rows, whatever happened on the way
  no silent call every effect is in the history, or an unknown outcome says that it may exist
  balanced       the balance equals what the provider holds
  introspection  published queues, occupied slots and active workers match the scheduler after each cut
  capacity       replaying booking starts and settlements never overdraws the limit
  no leaks       no job is open, and every healthy worker has a slot
  clean leave    a worker that is asked to leave ends its job first and then goes
"""

import asyncio
import json
from collections import Counter, defaultdict
from contextlib import asynccontextmanager, suppress
from copy import deepcopy
from dataclasses import asdict, dataclass, field, replace
from itertools import groupby, product
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID

from mz_workflows.sdk import process
from mz_workflows_runtime import connections, engine as runtime, listener, sides
from mz_workflows_runtime.bridge import Cut
from mz_workflows_runtime.engine import Engine
from mz_workflows_runtime.inbox import Inbox
from mz_workflows_runtime.inputs import ANSWERED, Completion, Lost, Settlement, Slot
from mz_workflows_runtime.journal import Told
from mz_workflows_runtime.messages import Answers, Joining, Message, Rejected
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.replay import Fingerprint
from mz_workflows_runtime.shard import Shard, Worker as Member

from . import checks, copies, needs, programs, supplies
from .builds import Builds, Refusal
from .clock import START, Jitter, direct, execute, now, sleep
from .line import PROBES, Line
from .materialize import Materialize
from .network import Network
from .proposals import PROBES as PROPOSALS, Frame, Proposals, absent
from .publication import Publication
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
        "a failure was ambiguous",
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
        "a worker left on a slow connection",
        "a saga was blocked",
        "a saga was compensated",
        "a saga compensated around a reused receipt",
        "a saga awaited an inverse",
        "a lookup started",
        "a rival waited during doubt",
        "a page bound",
        "a review was expired",
        "a grouped observation reached a reader",
        "a hold was promoted",
        "a refused replacement left what was there",
        "a key with NUL was refused",
        "similar keys had accounts of their own",
        "a changed proposal took something else",
        "an unchanged proposal followed a changed one",
        "rejected a changed message",
        "a request waited for a missing number",
        "a refusal by a person met a repeat",
        "a refusal by a person stood",
        "a request passed once its number was there",
        *(f"a missing row arrived for {how}" for how in needs.WAYS),
        "a holder waited for a missing row",
        "a page with a needed row decided",
        "refused a worker with another digest",
        "a matching worker followed a refused one",
        "a build with a worker became active again",
        "work went on after a build that had no worker",
        "the active build had no worker that fits",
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
    points: list[tuple[int, str, int]] = field(default_factory=list)
    # Observed logical times and input keys for systematic timing sweeps.
    boundaries: set[tuple[int, str]] = field(default_factory=set)
    fingerprint: str = ""
    # How far each changed message got, by the name of the change.
    changes: Counter[tuple[str, str]] = field(default_factory=Counter)
    # Which work rightly waits, and for what.
    blocked: dict[str, str] = field(default_factory=dict)
    # Diagnostics travel back to the search process only for a failure.
    evidence: dict[str, Any] = field(default_factory=dict)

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
        self.provider = Provider(schedule.moods, self.jitter, self.reach, schedule.workload)
        artifact = shop(self.provider).build_artifact()
        live = [(view.name, name) for view in load(artifact).specification.views for name in view.live_fields]
        self.db = Materialize(artifact, live, self.jitter, schedule)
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
        # Whether the session ended because its work was over.
        self.ended = False
        self.used: Counter[str] = Counter()
        self.seals: dict[tuple[str, str], str] = {}
        # When each ambiguity in mw.failures began, by its public key.
        self.since: dict[tuple[str, str], int] = {}
        # The revisions that waited for a row, in the workload with rows that somebody needs.
        self.lacked: set[tuple[str, int]] = set()
        for fault in schedule.faults:
            self.reach(f"scheduled {fault.action} at {fault.event}")
        self.engine: Engine
        self.shards: list[Shard] = []
        self.fingerprint = Fingerprint()
        self.line = Line(self.result.broke, self.reach)
        self.publication = Publication(self)
        self.proposals = Proposals(self)
        self.frozen = needs.Watch(self)
        self.programs = programs.Watch(self)
        self.builds = Builds(self)

    def slots(self) -> dict[int, Member]:
        return {number: worker for shard in self.shards for number, worker in shard.slots.items()}

    def reach(self, what: str):
        self.result.reached[what] += 1

    def watch(self, event: object):
        """Note the situations in SOMETIMES that the dataflow is told about."""
        match event:
            case Lost(id, fate) | Settlement(id, _, fate):
                self.line.outcomes[tuple(id)] = fate
                self.proposals.drop((id.slot, id.epoch))
            case Completion(id):
                self.line.outcomes[tuple(id)] = ANSWERED
        match event:
            case Slot(number, open=False):
                self.left = True
                self.builds.left(number)
                if (slot := self.slots()[number]).leaving:
                    self.reach("a worker left " + ("without a job" if slot.epoch is None else "during a job"))
            case Lost(fate=None):
                self.reach("a run was assigned to a worker that had left")
            case Lost() as loss:
                self.reach("a worker was lost during a run")
                if loss.timed_out:
                    self.reach("an evaluation lease expired")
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
            if row["kind"] == "promote":
                self.reach("a hold was promoted")
            if row["refusal"] == NEVER:
                self.reach("a refusal by a person stood")
            if row["status"] == "unknown":
                if row["action"].endswith("$compensate"):
                    self.reach("an inverse became unknown")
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

    # What is true at every commit

    def remember(self):
        now = deepcopy(self.db.tables), self.db.active
        if not self.past or self.past[-1][1:] != now:
            self.past.append((self.db.oracle, *now))

    def at(self, epoch: int) -> tuple[int, dict[str, dict[str, Any]], str]:
        """The rows and the active build that a cut at this epoch shows."""
        return next(past for past in reversed(self.past) if past[0] <= epoch)

    def judge(self):
        """Compare each new answer with the rows and the build at its epoch."""
        new, self.judged = self.db.versions[self.judged :], len(self.db.versions)
        if new and self.schedule.workload == "needs":
            needs.follow(self, max(row[3] for row in self.db.heads.values()))
        for row in new:
            kind, workflow, key, epoch, encoded, *rest = row
            _, tables, active = self.at(epoch)
            if kind == "balances" and workflow == "used" and key.startswith("stock/"):
                sku = key.removeprefix("stock/")
                used = rest[-1] or 0
                limit = tables.get("app.stock", {}).get(sku, {}).get("units") or 0
                # An existing allocation may outlive a drop in supply.
                if used < 0 or used > max(limit, self.used[sku]):
                    self.result.broke(
                        "in stock", f"{sku} went from {self.used[sku]} to {used} with {limit} at {epoch - START}"
                    )
                self.used[sku] = used
            copies.judge(self, row, tables)
            if kind not in ("live", "bindings") or encoded is None:
                continue
            if self.proposals.bound(row) if kind == "bindings" else self.proposals.changed((workflow, key), epoch):
                continue
            codes, value = self.builds.codes[active], json.loads(encoded)
            if kind == "live" and workflow == "compose":
                self.programs.judge(key, epoch, value, tables)
            if kind == "live" and workflow == "need":
                needs.judge(self, key, epoch, value, tables)
            if kind == "live" and workflow == "wake":
                from . import timers

                timers.judge(self, key, epoch, value, tables)
            if kind == "bindings" and workflow == "claim":
                if (workflow, key) not in self.decided and value not in {
                    f"{how} {code}" for how in ("won", "lost") for code in codes
                }:
                    self.result.broke("right then", f"{key} is {value!r} under code {codes}")
            elif kind == "bindings":
                checks.decision(self, row, tables)
            elif workflow in ("basket", "report"):
                checks.basket(self, row, tables, self.numbers[active])
            elif workflow in ("ride", "park"):
                want = key
                if workflow == "ride":
                    want = f"ticket for {key}" if key in self.kept("book") else "refused"
                if value != want:
                    self.result.broke("right then", f"{workflow}:{key} published {value}, expected {want}")
            elif workflow == "echo":
                if value != tables["app.payloads"][key]["data"]:
                    self.result.broke("right then", f"payload {key} changed at {epoch - START}")
                self.reach("a payload returned")
            elif workflow == "advance":
                action = tables["app.advances"][key]["action"]
                want = (
                    f"{THINGS[action]} for {key}"
                    if any(c.action == action and c.key == key and c.verb == "do" for c in self.acted())
                    else "refused"
                )
                if value != want:
                    self.result.broke("right then", f"advance:{key} published {value}, expected {want}")
            elif workflow == "travel":
                want = checks.saga(self, key)
                if not want or value != want:
                    self.result.broke("saga", f"travel:{key} published {value}, expected {want}")
                else:
                    self.reach("a saga was " + want["status"])
            elif workflow == "fulfil":
                order = tables.get("app.orders", {}).get(key)
                if not order:
                    self.result.broke("right then", f"{key} had an answer at {epoch - START} and no row")
                elif order["kind"] in ("price", "fee"):
                    right = self.expected(tables, active)[key]
                    if value not in right:
                        self.result.broke(
                            "right then", f"{key} was {value!r} at {epoch - START}, which is not in {right}"
                        )
                elif order["kind"] in ("ship", "mail"):
                    action = order["kind"]
                    right = f"{THINGS[action]} for {key}" if key in self.kept(action) else "refused"
                    if value != right:
                        self.result.broke("right then", f"{key} was {value!r} at {epoch - START}, expected {right!r}")

    def expected(self, tables: dict[str, dict[str, Any]], build: str) -> dict[str, set[str | None]]:
        """The right answers under this build. Without a digest its workers can run several versions."""
        answers: dict[str, set[str | None]] = defaultdict(set)
        codes = self.builds.codes[build]
        for code, rate in product(codes, codes):
            for key, right in expected(tables, self.schedule.moods, code, self.provider.told, rate).items():
                answers[key] |= right
        return answers

    def check(self):
        self.publication.check()
        self.judge()
        bindings = {
            k: v for k, v in self.db.outputs("bindings").items() if self.db.heads[("bindings", *k)][11] != "pending"
        }
        for key in self.decided.keys() - bindings.keys():
            self.result.broke("stable", f"{key} disappeared after deciding {self.decided[key]}")
        for key, value in bindings.items():
            if self.decided.setdefault(key, value) != value:
                self.result.broke("stable", f"{key} was {self.decided[key]} and is {value}")
        self.proposals.replay()
        winners = sum(str(value).startswith("won ") for value in bindings.values())
        # A changed claim can take another number of seats, or other seats. The replay says what it should have.
        if self.asked_alike() and (winners > 2 or self.db.balance("used", "seats/all") != winners):
            self.result.broke("balanced", f"{winners} bindings for {self.db.balance('used', 'seats/all')} of 2 seats")
        if self.schedule.workload == "settlements":
            self.unsettled()
        if self.db.unknown():
            if self.db.outputs().get(("fulfil", "quote")):
                self.reach("an independent quote was visible during doubt")
            if any(row["owner"][0] == "ride" for row in self.db.outputs("waiting").values()):
                self.reach("a rival waited during doubt")
        if self.schedule.clerk:
            for operation in sorted(self.db.unknown().keys() - self.asked):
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
            if self.schedule.clerk and self.retried[cause] < RETRIES:
                self.retried[cause] += 1
                self.tasks.append(asyncio.create_task(self.retry(*owner)))

    def unsettled(self):
        """A letter that may still have gone out has no answer, whatever a person says too early."""
        answers = self.db.outputs()
        for operation, row in self.db.unknown().items():
            workflow, _, key = row["owner"].partition(":")
            if (workflow, key) in answers:
                self.result.broke(
                    "no silent call", f"{key} is {answers[workflow, key]!r} while {operation[:8]} is unknown"
                )
        refusals = {operation for operation, receipt, _ in self.db.settlements if receipt is None}
        if any(self.provider.flying(operation) for operation in refusals & self.db.unknown().keys()):
            self.reach("a refusal by a person met a repeat")

    def asked_alike(self) -> bool:
        """Whether every claim that is bound asked for what the application says."""
        return not any(
            kind == "bindings" and workflow == "claim" and self.proposals.bound(row)
            for (kind, workflow, _), row in self.db.heads.items()
        )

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
            self.reach("a person reported no effect")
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
        edits = sorted(self.schedule.edits, key=lambda edit: edit.at)
        for at, batch in groupby(edits, key=lambda edit: edit.at):
            if not at:
                continue
            changes = []
            for edit in batch:
                if not changes or self.schedule.workload == "shop":
                    await sleep(max(at - now(), 0))
                copy, vote = "", edit.key
                if edit.table == copies.COPIES:
                    copy, _, vote = edit.key.partition("/")
                if asked := copies.VOTES.get(copy or edit.table):
                    binding = self.db.heads.get(("bindings", asked, vote))
                    if not binding:
                        continue
                    edit = replace(edit, key=f"{copy}/{binding[5]}" if copy else binding[5])
                if self.schedule.workload == "shop":
                    self.db.edit(edit)
                else:
                    changes.append(edit)
            if changes:
                if len(changes) > 1:
                    self.reach("several edits committed together")
                self.db.edit(*changes)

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
            self.builds.deploy(fingerprint)
            if activates and fingerprint != self.db.active:
                if any(worker.epoch is not None for worker in self.slots().values()):
                    self.reach("another build took over during a job")
                    if any(active == fingerprint for _, _, active in self.past):
                        self.reach("an earlier build came back during a job")
                if any(call.flying for call in self.provider.calls):
                    self.reach("another build took over during a call")
                self.builds.activate(fingerprint)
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
        self.result.ended = now()
        self.result.answers = {**self.db.outputs(), **self.db.outputs("bindings")}
        self.effects()
        self.review()
        if self.ended:
            self.publication.end()
        self.result.events = [peer.counts for peer in sorted(self.network.peers, key=lambda peer: peer.number)]
        self.result.points = self.network.points
        self.result.changes = Counter((frame.change, frame.outcome) for frame in self.network.altered)
        if self.network.fired < {(f.worker, f) for f in self.schedule.faults if f.event not in ("at", "sent")}:
            self.reach("a fault never fired")
        self.result.fingerprint = str(self.fingerprint)
        if self.result.broken:
            self.result.evidence = dict(
                calls=[asdict(c) for c in self.provider.calls],
                history=self.db.log,
                blocked=self.result.blocked,
                versions=self.db.versions,
                proposals=self.proposals.reports,
            )
        for task in self.tasks + self.network.tasks:
            task.cancel()
        return self.result

    async def session(self):
        drain = listener.Drain()
        start, split = Engine.__init__, Shard.__init__

        def watched(part: Engine | Shard, *args):
            *args, emit = args

            async def seen(effect):
                nonlocal refusal
                if isinstance(effect, runtime.Publish):
                    self.line.publication(effect.diagnostics)
                if not isinstance(effect, runtime.Tell):
                    self.fingerprint.see(effect, part.index if isinstance(part, Shard) else None)
                if isinstance(effect, runtime.Tell) and isinstance(effect.message, Rejected):
                    refusal = Refusal(effect.message.cause, effect.message.reason)
                await emit(effect)

            if isinstance(part, Shard):
                self.shards.append(part)
                split(part, *args, seen)
            else:
                self.engine = part
                start(part, *args, seen)

        # When each message arrives that is on its way, by sender and receiver.
        arrivals: dict[tuple[int | None, int | None], float] = defaultdict(float)

        def deliver(sender: int | None, to: int | None, inbox: Inbox, message: Message):
            loop = asyncio.get_running_loop()
            wait = self.jitter.ms("messages", 0, 40) if self.schedule.jitter % 3 else 0
            # Two of them never overtake each other.
            at = arrivals[sender, to] = max(arrivals[sender, to] + 1e-6, loop.time() + wait / 1000)
            loop.call_at(at, inbox.put, Told(sender, message))

        @asynccontextmanager
        async def followed(program: str, *args):
            generated = self.schedule.workload == "programs"
            watch = self.programs if generated else self.frozen
            probes = PROBES + PROPOSALS + needs.PROBE + (programs.PROBE if generated else "")
            async with direct(program + probes, *args) as db:
                await self.line.follow(db)
                await self.proposals.follow(db)
                await watch.follow(db)
                commit, complete = db.commit, db.follow

                async def committed(*args) -> int:
                    epoch = await commit(*args)
                    self.line.check(epoch)
                    self.line.remember(epoch)
                    self.proposals.check(epoch)
                    watch.check(epoch)
                    return epoch

                async def results(epoch: int):
                    # The engine hears of the results at any time after the commit.
                    await sleep(self.jitter.ms("results", 0, 60))
                    await complete(epoch)

                with patch.multiple(db, commit=committed, follow=results):
                    yield db

        step, admit, batches, queue = Engine.step, Engine.admit, runtime.output_batches, Shard.queue
        told = Engine.told

        hear, receive, close, finish = Shard.hear, Shard.receive, Engine.close, Engine.finish
        reading: Frame | None = None
        refusal: Refusal | None = None

        async def received(shard: Shard, peer: int, data: bytes):
            nonlocal reading
            reading = self.network.chairs[peer].heard(data)
            self.builds.hello(peer)
            await receive(shard, peer, data)

        async def closed(engine: Engine, cut: Cut, replies: list):
            for name, row in cut.rows:
                if name == "active" and row.diff > 0:
                    assert isinstance(row.key, tuple) and isinstance(row.key[0], str)
                    self.line.build = row.key[0]
            self.proposals.close(cut.time, [e for reply in replies if isinstance(reply, Answers) for e in reply.events])
            await close(engine, cut, replies)

        async def finished(engine: Engine, cut: runtime.Closed, reports: list):
            await finish(engine, cut, reports)
            self.line.check_publication(cut.time)

        async def heard(shard: Shard, worker: Member, data: bytes):
            assert reading is not None and reading.data == data
            if reading.change:
                self.reach("received an altered frame")
            await self.proposals.hear(worker, reading, lambda: hear(shard, worker, data))

        async def stepped(engine: Engine, entry: Any):
            self.watch(entry)
            await step(engine, entry)

        def queued(shard: Shard, event: Any):
            self.watch(event)
            queue(shard, event)

        async def informed(engine: Engine, message: Message):
            if isinstance(message, Answers):
                for slot in message.closed:
                    self.watch(slot)
            await told(engine, message)

        async def admitted(engine: Engine, joining: Joining):
            nonlocal refusal
            greeting, refusal = joining.greeting, None
            slot = await admit(engine, joining)
            self.builds.admit(greeting, slot, refusal)
            if slot:
                self.line.homes[slot.number] = self.network.homes[greeting.peer]
            return slot

        name = UUID(int=self.schedule.jitter)
        with (
            patch.multiple(
                listener,
                connect=self.db.connect,
                insert=self.db.insert,
                server=followed,
                uuid4=lambda: name,
                deliver=deliver,
            ),
            patch.object(connections, "Connected", self.network.connected),
            patch.object(sides, "serve", self.network.serve),
            patch.multiple(
                process,
                connect=self.network.connect,
                # The supervisor of a process and the process itself wait equally long.
                PAUSE=self.schedule.restart / 1000,
                FULL=self.schedule.restart / 1000,
            ),
            patch.object(runtime, "output_batches", lambda *args: self.publication.follow(batches(*args))),
            patch.object(Engine, "__init__", watched),
            patch.object(Shard, "__init__", watched),
            patch.multiple(Engine, step=stepped, told=informed, admit=admitted, close=closed, finish=finished),
            patch.multiple(Shard, queue=queued, hear=heard, receive=received),
        ):
            async with listener.listen(
                "sim",
                workers=self.schedule.slots,
                ahead=1 + self.schedule.jitter % 4,
                shards=1 + self.schedule.jitter // 4 % 4,
                timeout=LEASE / 1000,
                drain=drain,
                journal=self.journal,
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
                self.ended = True

    async def settle(self, drain: listener.Drain):
        """Wait until nothing is left to do and what came of it is right.

        Pauses after failures take seconds in which nothing happens, so an early look can be too early.
        """
        begun = now()
        wrong: list[tuple[str, str]] = []
        try:
            # Allow the normal patience after the last retry becomes legal.
            # Bound the extension even if workers keep dying forever.
            until = begun
            async with asyncio.timeout_at((until + PATIENCE) / 1000) as limit:
                while True:
                    due = min(begun + 300_000, max(self.line.retry_at.values(), default=0) - START)
                    if due > until:
                        until = due
                        limit.reschedule((until + PATIENCE) / 1000)
                    await self.quiet(drain)
                    wrong = self.look()
                    if not wrong and not self.soon():
                        return
                    await sleep(500)
        except TimeoutError:
            # The runtime was idle and wrong. That says more than that it is busy at this moment.
            for name, detail in wrong or [("progress", f"work is left after {now() - begun} ms: {self.open()}")]:
                self.result.broke(name, detail)

    async def quiet(self, drain: listener.Drain):
        """Wait until the runtime has nothing to do, unless its work waits for a worker that never comes.

        Nobody can tell when a runtime without a worker is done. Then the caller has to look several times.
        """
        done = asyncio.create_task(drain.wait())
        self.tasks.append(done)
        while not done.done() and self.builds.served(self.db.active):
            await asyncio.wait([done], timeout=5)
        await sleep(1 if done.done() else 5000)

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
        codes = self.builds.codes[self.db.active]
        served = self.builds.served(self.db.active)
        for row in self.db.unknown().values():
            if self.schedule.clerk:
                return True
            if not served:
                # A letter needs a worker, and so does a lookup.
                continue
            if row["action"] == "book" and self.schedule.workload == "lookup":
                return True
            if row["action"] == "mail" and not any(
                m.site == "mail" and m.key == row["subkey"] and not m.times and (not m.code or m.code in codes)
                for m in self.schedule.moods
            ):
                return True
        return any(not task.done() for task in self.provider.strays)

    def open(self) -> str:
        jobs = {n: type(w.exchange).__name__ for n, w in self.slots().items() if w.epoch is not None}
        return f"slots {jobs}, refused {sorted(set(self.network.refusals))}"

    # What is true at the end

    def end(self):
        self.result.blocked = {}
        served = self.builds.served(self.db.active)
        for row in self.db.outputs("waiting").values():
            owner = ":".join(row["owner"])
            if row["reason"] == "missing" and not absent(self.db.tables, row["name"]):
                self.result.broke("waits", f"{owner} waits for {row['name']}, which is there")
            elif row["reason"] == "worker" and served:
                self.result.broke("waits", f"{owner} waits for a worker, and there is one")
            self.result.blocked[owner] = f"{row['reason']} {row['name']}"
        if served:
            self.answered()
        else:
            self.waited()
        for what in self.network.rude:
            self.result.broke("clean leave", what)
        for peer in self.network.peers:
            if peer.stop.is_set() and peer.chair:
                self.result.broke("clean leave", f"worker {peer.number} was asked to leave and still runs")
        # A worker that is gone counts too, because the dataflow has to hear of its job.
        jobs = [n for n, w in self.slots().items() if w.epoch is not None]
        if jobs:
            self.result.broke("no leaks", f"slots {jobs} have a job")
        for fingerprint, build in self.numbers.items():
            slots = [w for w in self.slots().values() if w.deployed.fingerprint == fingerprint and not w.closed]
            if len(slots) < (wanted := min(self.schedule.slots, len(self.builds.fit(fingerprint)))):
                self.result.broke(
                    "no leaks", f"{len(slots)} of {wanted} workers of build {build} have a slot. {self.open()}"
                )

    def waited(self):
        """The active build has no worker that fits. What it still has to answer waits, and nothing is made up."""
        self.reach("the active build had no worker that fits")
        digest = self.builds.pins.get((self.db.active, "python"))
        why = f"no worker of build {self.numbers[self.db.active]} has the digest {digest!r}"
        answers = {**self.db.outputs(), **self.db.outputs("bindings")}
        for workflow, table in (("fulfil", "app.orders"), ("travel", "app.trips"), ("claim", "app.requests")):
            for key in self.db.tables.get(table, {}):
                if (workflow, key) not in answers:
                    self.result.blocked[f"{workflow}:{key}"] = why
        for workflow, key in answers:
            if workflow == "fulfil" and key not in self.db.tables.get("app.orders", {}):
                self.result.broke("same end", f"{key} has an answer and no row")

    def answered(self):
        """The active build has a worker, so every row has its answer or a failure that somebody can see."""
        tables, broke, codes = self.db.tables, self.result.broke, self.builds.codes[self.db.active]
        unknown = self.db.unknown()
        blocked = {row["owner"] for row in unknown.values()}
        answers = self.db.outputs()
        # A refused undo is about a hold that nobody wants any more. The row has its answer all the same.
        failed = {tuple(failure["owner"]) for failure in self.db.failures() if failure["kind"] != "refused"}
        twice = copies.owed(self)
        for key, right in self.expected(tables, self.db.active).items():
            if f"fulfil:{key}" in blocked or self.proposals.changed(("fulfil", key)):
                continue
            actual, stuck = answers.get(("fulfil", key)), ("fulfil", key) in failed
            order = tables["app.orders"][key]
            if row := twice.get(("fulfil", key)):
                # copies.check looks for the failure. A pool without a limit also shows as the reason to wait.
                if actual is not None:
                    broke("same end", f"{key} is {actual!r}, and there are two rows for {row}")
                elif row[0] == "app.stock":
                    supplies.missing(self, ("fulfil", key), [f"app.stock.units/{row[1]}"])
                continue
            limit = f"app.stock.units/{order['sku']}"
            # Nobody can say yes or no to a hold without the limit of its pool.
            waits = actual is None and not stuck and order["kind"] == "hold"
            if waits and supplies.missing(self, ("fulfil", key), [limit]):
                continue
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
        for name, key in answers.keys() - {("fulfil", key) for key in tables.get("app.orders", {})}:
            if name == "fulfil":
                broke("same end", f"{key} has an answer and no row")
        requests = tables.get("app.requests", {})
        won = [key for (_, key), value in self.db.outputs("bindings").items() if value.startswith("won")]
        able = [key for key in requests if ("claim", key) not in failed]
        if self.asked_alike() and (len(won) > 2 or len(won) < min(2, len(able))):
            broke("same end", f"{won} won one of 2 seats")
        for workflow, table in (("travel", "app.trips"), ("claim", "app.requests")):
            for key in tables.get(table, {}):
                if self.proposals.changed((workflow, key)) or (workflow, key) in twice:
                    continue
                stuck = (workflow, key) in failed
                if (workflow, key) not in {**answers, **self.db.outputs("bindings")} and not stuck:
                    if f"{workflow}:{key}" not in blocked:
                        broke("progress", f"{key} has no answer and no failure")
                elif stuck and not any(
                    (m.site, m.key, m.times) == (workflow, key, 0) and (not m.code or m.code in codes)
                    for m in self.schedule.moods
                ):
                    broke("progress", f"{key} failed for good and its code works")
        self.holds(blocked)
        for key in tables.get("app.advances", {}):
            if ("advance", key) not in answers and f"advance:{key}" not in blocked:
                broke("progress", f"advance:{key} did not read its receipt")
        checks.complete(self, blocked)

    def other(self, action: str, key: str, order: dict[str, Any]) -> bool:
        """Whether this was done or refused for good for an earlier version of the order."""
        ends = [row for row in self.db.log if (row["action"], row["subkey"]) == (action, key)]
        if not ends or ends[-1]["status"] == "unknown":
            return False
        return json.loads(ends[-1]["target"]) != {"order": key, "sku": order["sku"], "units": order["units"]}

    def rooms(self) -> dict[str, dict]:
        """What each local grant is for, by its order. The replay compares the rules of a grant with its balance."""
        rooms = {}
        for row in self.db.log:
            if row["action"] == "room" and row["status"] == "result":
                rooms[row["subkey"]] = json.loads(row["target"]) if row["target"] else {}
        return rooms

    def stays(self, key: str, shelf: tuple[str, int], room: dict[str, Any] | None) -> bool:
        """Whether a reservation may differ from the local grant, because the provider refused what the grant is for.

        A refusal of a target stands until another change succeeds, so the provider is not asked again. Whatever it
        refused, it has what it had before. Without a grant it has to have refused the undo.
        """
        kept, refused = None, []
        for row in self.db.log:
            if (row["action"], row["subkey"]) == ("reserve", key):
                target = json.loads(row["target"]) if row["target"] else None
                if row["status"] == "result":
                    kept, refused = target, []
                elif row["status"] == "refusal":
                    refused.append(target)
        if kept is None or (kept["sku"], kept["units"]) != shelf or (room or None) not in refused:
            return False
        if room:
            self.reach("a refused replacement left what was there")
        return True

    def holds(self, blocked: set[str]):
        """An unknown provider transition only obscures that particular reservation."""
        rooms = self.rooms()
        orders = self.db.tables.get("app.orders", {})
        answers = self.db.outputs()
        failed = {tuple(f["owner"]) for f in self.db.failures()}
        shelves = {}
        for call in self.acted():
            if call.action == "reserve":
                if call.verb == "undo":
                    shelves.pop(call.key, None)
                else:
                    shelves[call.key] = (call.sku, call.units)
        for key in sorted(orders.keys() | shelves.keys() | rooms.keys()):
            owner = ("fulfil", key)
            if f"fulfil:{key}" in blocked or self.proposals.changed(owner):
                continue
            order = orders.get(key)
            shelf = shelves.get(key)
            room = rooms.get(key)
            if shelf and (not room or shelf != (room["sku"], room["units"])) and not self.stays(key, shelf, room):
                self.result.broke("balanced", f"{key} has reservation {shelf} but grant {room}")
            if order and order["kind"] == "hold":
                target = (order["sku"], order["units"])
                granted = room and (room["sku"], room["units"]) == target
                actual = answers.get(owner)
                if actual is not None and actual != ("held" if granted and shelf == target else "short"):
                    self.result.broke("balanced", f"{key} says {actual}, wants {target}, has {room} and {shelf}")
            elif owner not in failed and (shelf or room):
                self.result.broke("balanced", f"{key} no longer wants {room} or {shelf}")

    def acted(self):
        return sorted((c for c in self.provider.calls if c.acted is not None), key=lambda c: c.acted or 0)

    def kept(self, action: str) -> dict[str, int]:
        """What exists at the provider, by key."""
        kept: dict[str, int] = {}
        for call in self.acted():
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
        for call in self.acted():
            thing = call.action, call.key
            if call.verb == "do" and thing in there:
                broke("one effect", f"{call.action} {call.key} happened twice")
            (there.discard if call.verb == "undo" else there.add)(thing)
        # Check authorizations against physical acquisitions even if a
        # compensation itself was refused or has no history yet.
        owners = {(c.action, c.key): c.owner for c in self.acted() if c.verb == "do"}
        for call in self.provider.calls:
            if (
                call.verb == "undo"
                and call.owner.startswith("travel:")
                and owners.get((call.action, call.key)) != call.owner
            ):
                broke("saga", f"{call.owner} tried to reverse an unearned {call.action} for {call.key}")
        # An unanswered saga can still have sent an unearned inverse.
        for key in self.db.tables.get("app.trips", {}):
            checks.saga(self, key)
        # Every external success must have a corresponding physical effect, even
        # if a different attempt of the same idempotent operation produced it.
        terminal = {}
        promoted = set()
        for row in self.db.log:
            op = row["operation"]
            if row["kind"] == "promote":
                previous = terminal.get(op)
                if (
                    not previous
                    or previous["kind"] != "maintain"
                    or op in promoted
                    or any(previous[k] != row[k] for k in ("owner", "resource", "target", "result"))
                ):
                    broke("one effect", f"invalid promotion of {op}")
                promoted.add(op)
                continue
            if op in terminal:
                broke("one effect", f"{op} has a second settlement")
            if row["status"] != "unknown":
                terminal[op] = row
            if (
                row["status"] == "result"
                and row["action"].removesuffix("$compensate") in THINGS
                and not self.provider.happened(op)
            ):
                broke("no silent call", f"{row['owner']} reports {row['action']} without an effect")
        records = {row["operation"]: row for row in self.db.log}
        for call in self.provider.calls:
            row = records.get(call.operation)
            if row:
                if row["owner"] != call.owner or row["action"].removesuffix("$compensate") != call.action:
                    broke("one effect", f"{call.operation} reached the wrong owner or provider")
                if call.units and row["target"]:
                    target = dict(order=call.key, sku=call.sku, units=call.units)
                    if json.loads(row["target"]) != target:
                        broke("one effect", f"{call.operation} sent {target} but recorded {row['target']}")
            if call.verb != "do" and call.receipt != f"{THINGS[call.action]} for {call.key}":
                broke("one effect", f"{call.action} {call.key} received {call.receipt!r}")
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
