"""Drive decisions, allocations and provider calls against one ledger, without a worker or Materialize."""

import asyncio
from itertools import count

from mz_workflows.sdk.app import View
from mz_workflows_runtime.codec import NONE, Items, Tagged, Update, checked, optional, some
from mz_workflows_runtime.evidence import Binding
from mz_workflows_runtime.identities import RuleFact, account_name, fact_name
from mz_workflows_runtime.inputs import (
    DECISION,
    WAITING,
    WAITING_REQUEST,
    Audience,
    CallEnd,
    CountResult,
    Decision,
    DecisionState,
    DeclarationInput,
    Operation,
    Outcome,
    ProviderReply,
    Question,
    ReadResult,
    ReceiptKey,
    Review,
    RuleInput,
    Shortage,
    WaitReason,
)
from mz_workflows_runtime.providers import ANSWER, Answer
from mz_workflows_runtime.server import pulse, server
from tests.ddir.programs import INPUTS, Job, Proposal, WireIntent, program
from tests.rules import allocation_policy, call_policy, decision_policy

ROOT = Question.ROOT("claim")
PROBES = """
output "balances_now" = opening | filter(((_, side), _) -> (side, () inject High) eq) | map(((a, _), n) -> (a, n));
output "granted_now" = (paid_entries | map((_, e : Entry) -> (e.key.key, ()))) + (local_wins | map((r, _) -> (r, ())));
output "refused_now" = (entries | join(losses, (_, (e : Entry, _)) -> (e.key.key, ())))
    + (local_losses | map((r, _) -> (r, ())));
output "unknown_now" = entries | join(unpriced_bids, (_, (e : Entry, _)) -> (e.key.key, ()));
output "settled_now" = selected_local | map((r, offer : Offer) ->
    ((r, offer.owner.key), (offer.request.kind, () inject Undo) eq));
output "won_now" = local_wins | map((r, offer : Offer) ->
    ((r, offer.owner.key), (offer.request.kind, () inject Undo) eq));
output "started_now" = starting_calls | map((k : Applicant, _) -> (k.resource, k.owner.key));
output "refusals" = failures | map((r, record : Record) -> (r, record.request.target));
"""


class Desk:
    """A cut returns the names that went ahead. A call goes ahead when it gets a worker."""

    def __init__(self, db, workers: int):
        self.db, self.tickets, self.running = db, count(1), {}
        # The owner that each running call works for, by resource.
        self.callers: dict[str, str] = {}
        # The operation each call was last sent with, by resource.
        self.operations: dict[str, str] = {}
        self.refused: list[str] = []
        self.rerun: list[str] = []
        # The assignment that each workflow run holds, by owner.
        self.readers: dict[str, tuple] = {}
        self.owners: set[str] = set()
        self.proposed: dict[str, tuple[str, ...]] = {}
        self.fields: dict[tuple[str, str], dict[str, int | None]] = {}
        self.pulses: list[tuple] = []
        self.pending = [
            ("constants", Update(RuleFact.UNIT(), 1)),
            ("nonce", Update((), ("run", "short: "))),
            ("bindings", Update("orders", ("claim", "@claim"))),
            ("bindings", Update("requests", ("book", "@book"))),
            ("final_names", Update("book")),
            ("bindings", Update("pages", ("review", "@review"))),
            ("final_names", Update("review")),
            ("pages", Update("review", 9)),
            ("local_names", Update("seat")),
            ("actions", Update("hold", 0)),
            ("actions", Update("seat", 1)),
            *(("slots", Update(n)) for n in range(1, workers + 1)),
        ]

    def decide(
        self,
        name: str,
        rules,
        *,
        review: tuple[str, ...] = (),
        timeout_ms: int | None = None,
        deadline: int | None = None,
        reads: tuple[tuple[str, str], ...] = (),
        absent: tuple[str, ...] = (),
        page: tuple[str, ...] = (),
        **line,
    ):
        """Propose a final decision. The first review label accepts and the others release.

        The worker read the rows in reads, and saw no decision yet for the names in absent. A page
        decides all of its keys together, and two pages can share a key.
        """
        ticket = next(self.tickets)
        accept, *release = review or ("",)
        if name not in self.proposed:
            self.appear(name, page)
        for key in reads:
            self.pulse("final_reads", ticket, (key, ReadResult.PRESENT("1")))
        for key in absent:
            self.pulse("final_reads", ticket, (("@book", key), ReadResult.MISSING()))
        self.pulse("done", (99, ticket), ())
        self.pulse("replies", ticket, ("review" if page else "book", name))
        shortage = some(Shortage("no", optional(deadline)))
        terms = some(Review("votes", accept, "{}", optional(timeout_ms))) if review else NONE
        self.pulse("proposals", ticket, Proposal(name, self.db.epoch, len(page) or 1, shortage, terms))
        for position in range(1, (len(page) or 1) + 1):
            self.pulse("results", ticket, (position, "yes"))
        for label in release:
            self.pulse("branches", ticket, (label, label))
        if found := decision_policy(rules, accept=accept, release=release, **line):
            self.pulse("decision_rules", ticket, found._replace(terms=Items(found.terms)))

    def appear(self, name: str, page: tuple[str, ...] = ()):
        """Add the row that a decision is about."""
        self.proposed[name] = page
        self.subject(name, page, 1)

    def subject(self, name: str, page: tuple[str, ...], diff: int):
        self.pending.append(("rows", Update(("pages" if page else "requests", name), "1", diff)))
        for position, key in enumerate(page, 1):
            self.pending.append(("members", Update(("review", name), (key, position, len(page)), diff)))

    def forget(self, name: str):
        """Remove the row that a decision is about."""
        self.subject(name, self.proposed.pop(name), -1)

    def vote(self, name: str, label: str, body: str | None = None):
        """Add the row of a vote. Its JSON is the label unless the test gives another."""
        body = label if body is None else body
        self.pending += [
            ("rows", Update(("votes", name), body)),
            ("labels", Update(("votes", name), (label, body))),
        ]

    def allocate(self, name: str, rules, *, resource: str = "", target: str = "1", commit: bool = False, **line):
        kind, resource = Operation.COMMIT if commit else Operation.MAINTAIN, resource or name
        ticket = self.declare(name, "seat", kind, target, resource)
        self.pulse("rules", ticket, (ROOT, RuleInput.of(resource, kind, target, allocation_policy(rules, **line))))

    def bind(self, name: str, binding: Binding):
        """Declare exactly what the runtime would send for one action of a real app."""
        request = binding.intent.request
        ticket = self.declare(name, request.name, Operation.of(request.kind), request.target, binding.intent.resource)
        for kind, policy in binding.policies:
            assert policy
            self.pulse("rules", ticket, (ROOT, RuleInput.of(binding.intent.resource, kind, request.target, policy)))
        for stock in binding.stock:
            self.pulse("stock", ticket, (ROOT, stock))

    def ask(self, name: str, policy, *, resource: str = "", target: str = "1", commit: bool = False, **line) -> int:
        """Declare a provider call. Withdrawing a hold runs its undo. A call runs under the name of its resource."""
        resource = resource or name
        ticket = self.declare(name, "hold", Operation.COMMIT if commit else Operation.MAINTAIN, target, resource)
        for kind, release in (
            ((Operation.COMMIT, False),) if commit else ((Operation.MAINTAIN, False), (Operation.UNDO, True))
        ):
            if found := call_policy(policy(), **line, release=release):
                self.pulse("rules", ticket, (ROOT, RuleInput.of(resource, kind, target, found)))
        return ticket

    def cite(self, name: str, policy, evidence: Tagged, **line):
        """Reply as a run that asked for the same call and went on with this evidence of its outcome."""
        self.pulse("receipt_uses", (self.ask(name, policy, **line), ROOT, 0), (1, evidence))
        if name in self.readers:
            self.pulse("done", self.readers.pop(name), ())

    def declare(self, name: str, action: str, kind: Operation, target: str, resource: str = "") -> int:
        resource = resource or name
        ticket = next(self.tickets)
        if name not in self.owners:
            self.owners.add(name)
            self.pending.append(("rows", Update(("orders", name), "1")))
        self.pulse("replies", ticket, ("claim", name))
        self.pulse("returns", ticket, (ROOT, CallEnd.RETURNED("1")))
        self.pulse(
            "intents", ticket, (ROOT, WireIntent(0, resource, DeclarationInput(kind(), action, resource, target, NONE)))
        )
        return ticket

    def withdraw(self, name: str):
        self.owners.remove(name)
        self.pending.append(("rows", Update(("orders", name), "1", -1)))

    def live(self, view: View, key: str, **fields: int | None):
        """Set live fields of one row. None makes a value missing, and the other fields keep theirs."""
        old = self.fields.get((view.name, key), {})
        new = self.fields[view.name, key] = old | fields
        for values, diff in ((old, -1), (new, 1)):
            if values:
                self.pending.append(("rows", Update((view.name, key), str(values), diff)))
            self.pending += [
                ("facts", Update((view.name, key), (field, value), diff))
                for field, value in values.items()
                if value is not None
            ]

    def settle(self, name: str, ended: Outcome = Outcome.SUCCESS, usage: int | None = None, text: str = "null"):
        slot = self.running.pop(name)
        assert not any(event[:2] == ("authorize", slot) for event in self.pulses), "a call settles after it is sent"
        self.pulse("done", slot, ())
        self.pulse("settlements", slot, ProviderReply(ended(text), optional(usage)))

    def find(self, name: str, ended: Outcome, value: str = "null"):
        """Write down by hand what became of a call with an unknown outcome."""
        self.pending.append(("by_hand", Update(self.operations[name], ended(value))))

    async def answer(self, name: str, owner: str = "", target: str = "1") -> tuple[Outcome, str] | None:
        """How a request ended as a workflow would read it now, with the result or the reason."""
        found = []
        mine = Audience.PRIVATE(("claim", owner or name))
        for kind, audience in (Operation.COMMIT, Audience.SHARED()), (Operation.MAINTAIN, mine):
            key = ReceiptKey(name, target, kind(), audience)
            found += [Answer(*checked(ANSWER, r.value)) for r in await self.db.peek("receipts", self.db.epoch, key)]
        assert len(found) < 2
        return (Outcome.of(found[0].outcome), found[0].outcome.payload) if found else None

    def count(self, account: str, units: int | None):
        """Answer the question the engine asks about a sampled pool. None says that the count failed."""
        slot = self.running.pop(account)
        self.pulse("done", slot, ())
        self.pulse("reports", slot, CountResult.FAILED_COUNT() if units is None else CountResult.COUNTED(units))

    def pulse(self, *event):
        self.pulses.append(event)

    async def names(self, probe: str) -> list[str]:
        return sorted({str(row.key) for row in await self.db.peek(probe, self.db.epoch)})

    async def cut(self, at: int | None = None) -> list[str]:
        t = at or self.db.epoch + 1
        unique = list(dict.fromkeys(self.pulses))
        rows = self.pending + [row for event in unique for row in pulse(*event, t)]
        self.pending, self.pulses = [], []
        await self.db.advance(rows, t)
        ahead = await self.names("granted_now")
        self.refused = await self.names("refused_now")
        self.rerun = []
        self.callers |= {row.key: row.value for row in await self.db.peek("started_now", t)}
        for row in await self.db.peek("assigned", t):
            job, _ = row.value
            if Job.of(job) is Job.EVALUATE:
                self.rerun.append(job.payload[1])
                self.readers[job.payload[1]] = row.key
                continue
            name = job.payload
            self.running[name] = row.key
            self.pulse("authorize", row.key, f"{name}@{t}")
            self.operations.setdefault(name, f"{name}@{t}")
            ahead.append(name)
        return sorted(ahead)

    async def decision(self, name: str) -> Decision | None:
        """One decision as it stands, or None before it is decided."""
        for row in await self.db.peek("bindings", self.db.epoch, ("book", name)):
            return Decision(*checked(DECISION, row.value))
        return None

    async def result(self, name: str) -> tuple[str, str] | None:
        """The value and status of one decision, or None before it is decided."""
        found = await self.decision(name)
        return found and (found.value, status(found))

    async def settled(self) -> list[str]:
        """The resources that this cut wrote to the history, once for each entry."""
        return sorted(str(row.key) for row in await self.db.peek("history", self.db.epoch) for _ in range(row.diff))

    async def why(self) -> dict[str, list[tuple[str, str, int]]]:
        """The reasons each request is still waiting, by the name of its owner.

        The bridge tests check the SQL columns. Here a reason without a name or a quantity has "" and 0.
        """
        found: dict[str, list[tuple[str, str, int]]] = {}
        for row in await self.db.peek("waiting", self.db.epoch):
            _, reason = checked(WAITING, row.key)
            (_, owner), _, _ = checked(WAITING_REQUEST, row.value)
            found.setdefault(owner, []).append(waits_for(reason))
        return {owner: sorted(rows) for owner, rows in found.items()}

    async def balance(self, account: str | Tagged) -> int:
        """The use counted when the last cut opened, including everything held. A name must stand for one account."""
        rows = await self.db.peek("balances_now", self.db.epoch)
        found = [row.value for row in rows if account in (row.key, account_name(row.key))]
        assert len(found) < 2, account
        return sum(found)


def waits_for(reason: Tagged) -> tuple[str, str, int]:
    match WaitReason.of(reason), reason.payload:
        case WaitReason.SHORT_BALANCE, (account, needs):
            return "balance", account_name(account), needs
        case WaitReason.UNMET_FIELD, fact:
            return "field", fact_name(fact), 0
        case WaitReason.MISSING_NUMBER, fact:
            return "missing", fact_name(fact), 0
        case WaitReason.NO_WORKER, _:
            return "worker", "", 0
    return "never", "", 0


def status(decision: Decision) -> str:
    return DecisionState.of(decision.state).name.lower()


def drive(scenario, workers: int = 4, *, threads: int = 1, extra: str = ""):
    """Run a scenario with a number of worker slots. The dataflow itself runs on a number of threads."""

    async def run():
        async with server(program(workers) + PROBES + extra, INPUTS, threads) as db:
            await scenario(Desk(db, workers))

    asyncio.run(run())
