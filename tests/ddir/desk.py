"""Drive decisions, allocations and provider calls against one ledger, without a worker or Materialize."""

import asyncio
from itertools import count

from mz_workflows.sdk.app import View
from mz_workflows_runtime.codec import Items, Update, optional
from mz_workflows_runtime.evidence import Binding
from mz_workflows_runtime.inputs import (
    COMMIT,
    MAINTAIN,
    UNDO,
    CallEnd,
    DeclarationInput,
    ProviderReply,
    Question,
    ReadResult,
    RuleInput,
)
from mz_workflows_runtime.rules import fact
from mz_workflows_runtime.server import pulse, server
from tests.ddir.programs import INPUTS, WireIntent, program
from tests.rules import allocation_policy, call_policy, decision_policy

ROOT = Question.ROOT("claim")
PROBES = """
output "balances_now" = opening | filter(((_, side), _) -> (side, 0) eq) | map(((a, _), n) -> (a, n));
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
        self.owners: set[str] = set()
        self.proposed: dict[str, tuple[str, ...]] = {}
        self.fields: dict[tuple[str, str], dict[str, int | None]] = {}
        self.pulses: list[tuple] = []
        self.pending = [
            ("constants", Update("", 1)),
            ("nonce", Update((), ("run", "short: "))),
            ("bindings", Update("orders", ("claim", "@claim"))),
            ("bindings", Update("requests", ("book", "@book"))),
            ("final_names", Update("book")),
            ("bindings", Update("pages", ("review", "@review"))),
            ("final_names", Update("review")),
            ("pages", Update("review", 9)),
            ("local_names", Update("seat")),
            ("capabilities", Update((0, "hold"), (0, -1))),
            ("capabilities", Update((0, "seat"), (1, -1))),
            *(("slots", Update(n)) for n in range(1, workers + 1)),
        ]

    def decide(
        self,
        name: str,
        rules,
        *,
        review: tuple[str, ...] = (),
        timeout_ms: int = 0,
        deadline: int = 0,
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
        terms = ("votes", accept, "{}") if review else ("", "", "")
        self.pulse("proposals", ticket, (name, self.db.epoch, len(page) or 1, terms, "no", deadline, timeout_ms))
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

    def vote(self, name: str, label: str):
        self.pending += [
            ("rows", Update(("votes", name), label)),
            ("labels", Update(("votes", name), (label, label))),
        ]

    def allocate(self, name: str, rules, *, resource: str = "", target: str = "1", commit: bool = False, **line):
        kind, resource = COMMIT if commit else MAINTAIN, resource or name
        ticket = self.declare(name, "seat", kind, target, resource)
        self.pulse("rules", ticket, (ROOT, RuleInput.of(resource, kind, target, allocation_policy(rules, **line))))

    def bind(self, name: str, binding: Binding):
        """Declare exactly what the runtime would send for one action of a real app."""
        request = binding.intent.request
        ticket = self.declare(name, request.name, request.kind, request.target, binding.intent.resource)
        for kind, policy in binding.policies:
            assert policy
            self.pulse("rules", ticket, (ROOT, RuleInput.of(binding.intent.resource, kind, request.target, policy)))
        for stock in binding.stock:
            self.pulse("stock", ticket, (ROOT, stock))

    def ask(self, name: str, policy, *, resource: str = "", target: str = "1", commit: bool = False, **line):
        """Declare a provider call. Withdrawing a hold runs its undo. A call runs under the name of its resource."""
        resource = resource or name
        ticket = self.declare(name, "hold", COMMIT if commit else MAINTAIN, target, resource)
        for kind, release in ((COMMIT, False),) if commit else ((MAINTAIN, False), (UNDO, True)):
            if found := call_policy(policy(), **line, release=release):
                self.pulse("rules", ticket, (ROOT, RuleInput.of(resource, kind, target, found)))

    def declare(self, name: str, action: str, kind: int, target: str, resource: str = "") -> int:
        resource = resource or name
        ticket = next(self.tickets)
        if name not in self.owners:
            self.owners.add(name)
            self.pending.append(("rows", Update(("orders", name), "1")))
        self.pulse("replies", ticket, ("claim", name))
        self.pulse("returns", ticket, (ROOT, CallEnd.RETURNED("1")))
        self.pulse(
            "intents", ticket, (ROOT, WireIntent(0, resource, DeclarationInput(kind, action, resource, target, -1)))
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
                ("facts", Update((view.name, key), (fact(view.name, field, key), value), diff))
                for field, value in values.items()
                if value is not None
            ]

    def settle(self, name: str, success: int = 1, usage: int | None = None):
        slot = self.running.pop(name)
        assert not any(event[:2] == ("authorize", slot) for event in self.pulses), "a call settles after it is sent"
        self.pulse("done", slot, ())
        self.pulse("settlements", slot, ProviderReply(success, "null", optional(usage)))

    def find(self, name: str, happened: int, value: str = "null"):
        """Write down by hand what became of a call with an unknown outcome."""
        self.pending.append(("by_hand", Update(self.operations[name], (happened, value))))

    async def answer(self, name: str, owner: str = "", target: str = "1") -> tuple[int, str] | None:
        """What a workflow would read now: 1 for a result, 0 for a refusal or 2 for an unknown outcome."""
        found = []
        for kind, scope in (COMMIT, ("", "")), (MAINTAIN, ("claim", owner or name)):
            found += [r.value for r in await self.db.peek("receipts", self.db.epoch, (name, target, kind, scope))]
        assert len(found) < 2
        return (found[0][1], found[0][2]) if found else None

    def count(self, account: str, units: int):
        """Answer the question the engine asks about a sampled pool."""
        slot = self.running.pop(account)
        self.pulse("done", slot, ())
        self.pulse("reports", slot, units)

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
            (workflow, name), _ = row.value
            if workflow:
                self.rerun.append(name)
                continue
            self.running[name] = row.key
            self.pulse("authorize", row.key, f"{name}@{t}")
            self.operations.setdefault(name, f"{name}@{t}")
            ahead.append(name)
        return sorted(ahead)

    async def result(self, name: str) -> tuple[str, str] | None:
        """The value and status of one decision, or None before it is decided."""
        for row in await self.db.peek("bindings", self.db.epoch, ("book", name)):
            _, _, _, value, status, _, _ = row.value
            return value, status
        return None

    async def settled(self) -> list[str]:
        """The resources that this cut wrote to the history, once for each entry."""
        return sorted(str(row.key) for row in await self.db.peek("history", self.db.epoch) for _ in range(row.diff))

    async def why(self) -> dict[str, list[tuple[str, str, int]]]:
        """The reasons each request is still waiting, by the name of its owner."""
        found: dict[str, list[tuple[str, str, int]]] = {}
        for row in await self.db.peek("waiting", self.db.epoch):
            (_, owner), _, _, reason, name, needs, _ = row.value
            found.setdefault(owner, []).append((reason, name, needs))
        return {owner: sorted(rows) for owner, rows in found.items()}

    async def balance(self, account: str) -> int:
        """The use counted when the last cut opened, including everything held."""
        return sum(row.value for row in await self.db.peek("balances_now", self.db.epoch, account))


def drive(scenario, workers: int = 4):
    async def run():
        async with server(program(workers) + PROBES, INPUTS) as db:
            await scenario(Desk(db, workers))

    asyncio.run(run())
