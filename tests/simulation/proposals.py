"""Follow what a worker says from its socket to the ledger, and work out again what the ledger should hold.

    sent        the worker wrote a frame, and a fault may have changed it
    received    the engine took the frame of this very worker
    staged      the message was valid, and its job has not ended
    accepted    the job ended, and its evidence was still current at the cut
    effective   a binding or a grant names this proposal

Each stage can lose a frame. What a worker said before it was lost or refused counts for nothing. The rules of an
accepted proposal say what it may take, whatever the application meant. The balances have to follow from the rules
that won, change or no change, and an unchanged proposal also has to say what the application says.

The runtime cannot tell a wrong request from an unusual one. So a changed proposal is reported as different from what
its worker meant, and only a ledger that does not follow from it is a defect of the runtime.
"""

import json
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from mz_workflows_contracts import ContractError
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_runtime.engine import Stream, Worker
from mz_workflows_runtime.inputs import Completion
from mz_workflows_runtime.server import Server, Tail

from .clock import START
from .copies import twice

if TYPE_CHECKING:
    from .run import World

type Id = tuple[int, int]
type Owner = tuple[str, str]
# What a request takes, by the name of the balance.
type Demand = dict[str, int]
# A function and its arguments.
type Question = tuple[str, str]

PROBES = """
-- Include the assignment so equal (ticket, owner) pairs in adjacent
-- cuts remain separate in the tail, independently of the engine clock.
output line_owners = closing(id, (t, _, _, _)) * owners(t, o) |- (t, (id, o));
-- Every accepted write has one version, every complete proposal one
-- bid. Include even the writes pruned from the graph at this cut.
output line_undated = (touched(n, _) * !fresh_versions(n, _) |- (n, ()));
output line_unbid = whole(t, _) * !new_bids(t, _) |- (t, ());
output line_dates = fresh_versions | map((n, e) -> (e, n));
output line_bids = new_bids | map((t, b : Bid) -> (b.at, t));
"""
SEATS = 2


@dataclass
class Frame:
    """One message of one worker as it was written, and as it left."""

    original: bytes
    data: bytes
    # Which message of this worker it is, and what a fault did to it.
    nth: int
    change: str = ""
    # How far it got. lost, ignored, rejected, dropped, stale, accepted or won.
    outcome: str = "lost"


@dataclass
class Proposal:
    """What one worker said in one job."""

    id: Id
    owner: Owner
    # What the job was asked. It can be a function that the workflow of its owner uses.
    root: Question
    # The admission that a binding has if this proposal wins.
    name: str
    peer: int
    frames: list[Frame] = field(default_factory=list)
    final: pb.Final | None = None
    # The rules of each request, by action and target.
    declared: dict[tuple[str, str], Demand] = field(default_factory=dict)
    # The functions that this job computed, and all whose value it used.
    computed: set[Question] = field(default_factory=set)
    used: set[Question] = field(default_factory=set)
    open: list[Question] = field(default_factory=list)

    @property
    def changes(self) -> list[str]:
        return [frame.change for frame in self.frames if frame.change]

    def add(self, frame: Frame, depth: int):
        """The engine has taken this message. Afterwards it has so many nested calls open."""
        self.frames.append(frame)
        for fact in pb.Frame.FromString(frame.data).batch.facts:
            match fact.WhichOneof("site"):
                case "lookup":
                    question = fact.lookup.fn, fact.lookup.args
                    self.used.add(question)
                    # It has the value already unless it opens a call. Nothing follows a lookup in its batch.
                    if depth > len(self.open):
                        self.open.append(question)
                case "declare":
                    self.declared[fact.declare.action, fact.declare.payload] = demand(fact.declare.rules)
                case "end" if self.open:
                    self.computed.add(self.open.pop())
                case "end" if fact.end.HasField("final"):
                    self.final = fact.end.final

    def reach(self, outcome: str):
        for frame in self.frames:
            frame.outcome = outcome


def demand(rules: Rules) -> Demand:
    """Add up what the takes of a request want. The shop has no other rule."""
    wanted: Counter[str] = Counter()
    for rule in rules.rules:
        if rule.HasField("take"):
            wanted[f"{rule.take.pool}/{rule.take.key}"] += rule.take.units.constant
    return dict(wanted)


def total(demands: Iterable[Demand]) -> Counter[str]:
    found: Counter[str] = Counter()
    for one in demands:
        found.update(one)
    return found


def absent(tables: dict, name: str) -> bool:
    """Whether nobody supplies this number, such as app.stock.units/a. Two rows with the key supply none."""
    source, _, key = name.partition("/")
    table, _, field = source.rpartition(".")
    return twice(tables, table, key) or not isinstance(tables.get(table, {}).get(key, {}).get(field), int)


class Proposals:
    def __init__(self, world: "World"):
        self.world = world
        self.tail: Tail
        self.stamps: dict[str, Tail]
        self.previous: dict[int, tuple[int, Owner]] = {}
        # What each job has said so far, and the jobs that have ended.
        self.staged: dict[Id, Proposal] = {}
        self.ended: dict[Id, Proposal] = {}
        # The same by the ticket that a cut gave them, until the dataflow has decided.
        self.tickets: dict[tuple[int, int], Proposal] = {}
        self.accepted: dict[Owner, list[tuple[int, Proposal]]] = defaultdict(list)
        self.named: dict[str, Proposal] = {}
        # Which jobs computed each value for an owner, and when that counted. Owners share none.
        self.sources: dict[tuple[Owner, Question], list[tuple[int, Proposal]]] = defaultdict(list)
        # What each claim and each room holds, and how much of the tables has been replayed.
        self.claims: dict[str, Demand] = {}
        self.rooms: dict[str, Demand] = {}
        self.logged = self.judged = 0
        # Changed proposals that won, and how they differ from what their worker wrote.
        self.reports: list[dict[str, Any]] = []

    async def follow(self, db: Server):
        self.tail = await db.tail("line_owners")
        self.stamps = {name: await db.tail("line_" + name) for name in ("undated", "unbid", "dates", "bids")}

    # From the socket to the dataflow

    async def hear(self, worker: Worker, frame: Frame, hear: Callable[[], Awaitable[None]]):
        """Let the engine read a message. Nothing of it counts if the engine refuses it."""
        exchange = worker.exchange
        frame.outcome = "rejected"
        try:
            await hear()
        except (ProtocolError, ContractError):
            if frame.change:
                self.world.reach("rejected a changed message")
            raise
        frame.outcome = "staged"
        if isinstance(exchange, Stream):
            id = (exchange.job.id.slot, exchange.job.id.epoch)
            if id not in self.staged:
                job = exchange.job
                self.staged[id] = Proposal(id, job.owner, (job.fn, job.args), exchange.proposal, worker.peer)
            self.staged[id].add(frame, len(exchange.stack) - 1)
            if worker.exchange is None:
                self.ended[id] = self.staged.pop(id)
        elif frame.change:
            # An outcome says what became of a call. There is no second one that could replace it.
            frame.outcome = "accepted"
            self.world.reach("accepted an altered reply")

    def drop(self, id: Id):
        """The job is lost, and everything that it said."""
        if proposal := self.staged.pop(id, None):
            proposal.reach("dropped")
            if proposal.changes:
                self.world.reach("dropped a changed proposal")

    def close(self, epoch: int, replies: list):
        for ticket, event in enumerate(replies, 1):
            if isinstance(event, Completion):
                proposal = self.ended.pop((event.id.slot, event.id.epoch))
                self.tickets[epoch, ticket] = proposal
                if self.previous.get(ticket) == (epoch - 1, proposal.owner):
                    kind = "decision" if proposal.final else "evaluation"
                    self.world.reach(f"adjacent {kind} replies reused a ticket and owner")
                self.previous[ticket] = epoch, proposal.owner

    def check(self, epoch: int):
        """See which replies were still current when the dataflow took them."""
        for name, tail in self.stamps.items():
            for stamp in tail.drain(epoch):
                if stamp.diff > 0 and (name in ("undated", "unbid") or stamp.key != stamp.time or stamp.diff != 1):
                    self.world.result.broke("reply time", f"{name} at {stamp.time} has {stamp}")
        for row in self.tail.drain(epoch):
            if row.diff <= 0:
                continue
            assert isinstance(row.key, int)
            proposal = self.tickets.pop((row.time, row.key))
            if (proposal.id, proposal.owner) != row.value:
                self.world.result.broke("explained", f"{proposal.owner} answered for {row.value}")
            earlier = self.accepted[proposal.owner]
            if proposal.changes:
                self.world.reach("accepted an altered reply")
            elif any(old.changes for _, old in earlier):
                self.world.reach("an unchanged proposal followed a changed one")
            if proposal.root[0] == proposal.owner[0]:
                earlier.append((row.time, proposal))
            else:
                # Its owner still has to run again, and then uses this value.
                self.sources[proposal.owner, proposal.root].append((row.time, proposal))
            proposal.reach("accepted")
            self.named[proposal.name] = proposal
            for question in proposal.computed:
                self.sources[proposal.owner, question].append((row.time, proposal))
        for key in [key for key in self.tickets if key[0] <= epoch]:
            proposal = self.tickets.pop(key)
            proposal.reach("stale")
            if proposal.changes:
                self.world.reach("a changed proposal was out of date")

    # What counts

    @staticmethod
    def latest(history: list[tuple[int, Proposal]], epoch: int | None) -> Proposal | None:
        return next((p for at, p in reversed(history) if epoch is None or at <= epoch), None)

    def behind(self, owner: Owner, epoch: int | None = None) -> list[Proposal]:
        """The jobs on which the answer of an owner rests, its own first."""
        if (own := self.latest(self.accepted[owner], epoch)) is None:
            return []
        found, seen = [own], set(own.used)
        questions = list(own.used)
        while questions:
            source = self.latest(self.sources[owner, questions.pop()], epoch)
            if source is not None and source not in found:
                found.append(source)
                questions += source.used - seen
                seen |= source.used
        return found

    def changed(self, owner: Owner, epoch: int | None = None) -> bool:
        """Whether an answer rests on a message that is not the one its worker wrote. The next attempt ends that."""
        return any(proposal.changes for proposal in self.behind(owner, epoch))

    def bound(self, row: tuple) -> bool:
        """The same for a decision, which nothing replaces."""
        return (proposal := self.named.get(row[5])) is not None and bool(proposal.changes)

    def differ(self, proposal: Proposal, what: str, meant: Demand, got: Demand):
        proposal.reach("won")
        report = dict(owner=proposal.owner, what=what, meant=meant, got=got, changes=proposal.changes)
        if report not in self.reports:
            self.reports.append(report)
            self.world.reach("a changed proposal took something else" if meant != got else "a changed proposal won")

    # The ledger

    def limit(self, name: str, epoch: int) -> int:
        pool, _, key = name.partition("/")
        if pool == "seats":
            return SEATS
        return self.world.at(epoch)[1].get("app.stock", {}).get(key, {}).get("units") or 0

    def unknown(self, name: str, epoch: int) -> bool:
        pool, _, key = name.partition("/")
        return pool == "stock" and absent(self.world.at(epoch)[1], f"app.stock.units/{key}")

    def replay(self):
        """Compare one publication with the proposals that it names. It has one epoch for both tables."""
        db = self.world.db
        versions, self.judged = db.versions[self.judged :], len(db.versions)
        log, self.logged = db.log[self.logged :], len(db.log)
        epochs = {row[3] for row in versions} | {row["settled_at"] for row in log}
        if not epochs:
            return
        epoch, broke = max(epochs), self.world.result.broke
        before = total([*self.claims.values(), *self.rooms.values()])
        # Every request that wants more, with what it asks for on top of what it has.
        won: list[Demand] = []
        lost: list[tuple[str, Demand]] = []
        for row in versions:
            if row[0] != "bindings" or row[1] != "claim" or row[4] is None:
                continue
            key, encoded, proposal = row[2], row[4], self.named.get(row[5])
            if proposal is None or proposal.final is None or proposal.owner != ("claim", key):
                broke("explained", f"{key} is bound to {row[5]}, which nobody proposed")
                continue
            final, wanted = proposal.final, demand(proposal.final.rules)
            if proposal.changes:
                self.differ(proposal, "claim", {"seats/all": 1}, wanted)
            elif wanted != {"seats/all": 1}:
                broke("explained", f"{key} asked for {wanted}, and no fault changed that")
            if encoded == final.result:
                self.claims[key] = wanted
                won.append(wanted)
            elif encoded == final.otherwise:
                lost.append((key, wanted))
            else:
                broke("explained", f"{key} is {encoded}, proposed {final.result} or {final.otherwise}")
        for row in log:
            if row["action"] != "room" or row["kind"] == "promote":
                continue
            key, target, held = row["subkey"], row["target"], self.rooms.get(row["subkey"], {})
            if target is None:
                if row["status"] == "result":
                    self.rooms.pop(key, None)
                continue
            _, _, name = row["owner"].partition(":")
            found = [p for at, p in self.accepted["fulfil", name] if at <= epoch and ("room", target) in p.declared]
            if not found:
                broke("explained", f"room {key} is {row['status']} for {target}, which nobody proposed")
                continue
            wanted = found[-1].declared["room", target]
            parcel = json.loads(target)
            meant = {f"stock/{parcel['sku']}": parcel["units"]}
            if found[-1].changes:
                self.differ(found[-1], f"room {key}", meant, wanted)
            elif wanted != meant:
                broke("explained", f"room {key} asked for {wanted} to get {target}, and no fault changed that")
            more = {name: n - held.get(name, 0) for name, n in wanted.items() if n > held.get(name, 0)}
            if row["status"] == "result":
                self.rooms[key] = wanted
                won.append(more)
            else:
                lost.append((f"room {key}", more))
        after = total([*self.claims.values(), *self.rooms.values()])
        self.balances(after, epoch)
        taken = total(won)
        for name, n in sorted(taken.items()):
            # What was granted before a limit went away stands, and nothing is granted without one.
            if n and self.unknown(name, epoch):
                broke("explained", f"{n} of {name} were granted at {epoch - START} while its limit was missing")
            if n and after[name] > self.limit(name, epoch):
                broke("explained", f"{name} went from {before[name]} to {after[name]} of {self.limit(name, epoch)}")
        for who, wanted in lost:
            if any(self.unknown(name, epoch) for name in wanted):
                broke("explained", f"{who} was refused {wanted} at {epoch - START} while a limit was missing")
            # A refusal needs a pool that is short, at most by what everybody else took in the same cut.
            if all(before[name] + taken[name] + n <= self.limit(name, epoch) for name, n in wanted.items()):
                broke("explained", f"{who} was refused {wanted} at {epoch - START} with {dict(before)} in use")

    def balances(self, expected: Counter[str], epoch: int):
        """The public balances are the sum of the demands that won, key by key."""
        public = {
            name: row[14] or 0
            for (kind, measure, name), row in self.world.db.heads.items()
            if kind == "balances" and measure == "used" and name.split("/")[0] in ("seats", "stock")
        }
        for name in sorted(public.keys() | expected.keys()):
            if public.get(name, 0) != expected[name]:
                self.world.result.broke(
                    "balanced",
                    f"{name} is {public.get(name, 0)} at {epoch - START}, and what won adds up to {expected[name]}",
                )
