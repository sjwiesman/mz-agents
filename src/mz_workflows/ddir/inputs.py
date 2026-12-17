"""Encode signed source rows and worker events in DDP declaration order."""

import asyncio
from collections.abc import Iterator
from dataclasses import astuple, dataclass, field
from typing import NamedTuple
from uuid import uuid4

from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import FinalProof, Proof
from mz_workflows.runtime.spans import Ranges
from mz_workflows.sdk.policy import Quotes
from mz_workflows.sdk.spans import SPAN, Boundary

from .codec import Change, Term, Update
from .server import pulse

# These tags cross the boundary as the Operation enum in receipts.ddp. Undo appears in
# application history as a maintain operation with no target. Stock samples never enter that
# history.
OBSERVE, MAINTAIN, COMMIT, PROMOTE, UNDO, SAMPLE = range(6)


@dataclass(frozen=True)
class Assignment:
    slot: int
    epoch: int
    owner: tuple[str, str]
    fn: str
    args: str


@dataclass
class Slot:
    number: int
    jobs: asyncio.Queue[Assignment]


@dataclass
class Check:
    key: tuple[int, int]
    authorized: asyncio.Future[list[Update]]


class ProviderReply(NamedTuple):
    success: int
    value: str
    usage: int


@dataclass
class Settlement:
    """A provider reply, a stock count or no outcome for a skipped delivery."""

    job: Assignment
    outcome: ProviderReply | int | None = None


class Question(NamedTuple):
    fn: str
    args: str


@dataclass
class Completion:
    job: Assignment
    proofs: list[Proof]
    cached: dict[str, tuple[Question, str | Boundary]]
    ranges: Ranges = field(default_factory=dict)


type WorkerEvent = Slot | Check | Completion | Settlement
type Fact = tuple[str, Term, Term]


def source_change(
    diff: int, channel: str, source: str, key: str | None, payload: str, label: str | None, n: int | None, p: int | None
) -> Change:
    # A null key blocks the entire source, including keys absent from the snapshot.
    if key is None:
        return "blocked_sources", Update(source, (), diff)
    match channel:
        case "rows":
            value = payload
        case "limits" | "members" if n is not None and p is not None:
            value = (payload, n, p)
        case "labels" if label is not None:
            value = (label, payload)
        case _:
            raise ValueError(f"invalid source event for {channel!r}")
    return channel, Update((source, key), value, diff)


def changes(event: WorkerEvent, ticket: int, epoch: int) -> Iterator[Change]:
    """A slot persists. Each other fact is visible only at the reply cut."""
    if isinstance(event, Slot):
        yield "slots", Update(event.number)
        return
    for channel, key, value in reply_facts(event, ticket):
        yield from pulse(channel, key, value, epoch)


def reply_facts(reply: Check | Completion | Settlement, ticket: int) -> Iterator[Fact]:
    if isinstance(reply, Check):
        yield "authorize", reply.key, uuid4().hex
        return
    job = reply.job
    key = job.slot, job.epoch
    # A discarded proposal or a cancelled delivery still frees its slot.
    yield "done", key, ()
    if isinstance(reply, Settlement):
        if isinstance(reply.outcome, int):
            yield "reports", key, reply.outcome
        elif reply.outcome is not None:
            yield "settlements", key, reply.outcome
        return
    yield "replies", ticket, job.owner
    if isinstance(root := reply.proofs[-1], FinalProof):
        yield from final_facts(job, root, ticket)
    else:
        yield from proof_facts(reply, ticket)


class Review(NamedTuple):
    source: str
    accept: str
    request: str


class Proposal(NamedTuple):
    id: str
    pin: int
    size: int
    review: Review
    shortage: str


class LegInput(NamedTuple):
    position: int
    lane: tuple[str, str]
    units: int
    credit: int


def final_facts(job: Assignment, proof: FinalProof, ticket: int) -> Iterator[Fact]:
    pending = proof.pending
    review = Review(pending.source, pending.accept, job.args) if pending else Review("", "", "")
    yield "proposals", ticket, Proposal(uuid4().hex, job.epoch, len(proof.values), review, proof.otherwise or "")
    for position, value in enumerate(proof.values, 1):
        yield "results", ticket, (position, value)
    for _, source, key, value, _ in proof.reads:
        yield "final_reads", ticket, ((source, key), int(value is None))
    for i, leg in enumerate(proof.terms):
        yield "legs", ticket, LegInput(i, (leg.capacity.prefix, leg.key), leg.units, int(leg.credit))
    if pending:
        for branch in pending.release.items():
            yield "branches", ticket, branch


class NodeInput(NamedTuple):
    result: str
    deadline: int
    gap: int


class ReadInput(NamedTuple):
    position: int
    source: str
    key: str
    value: str
    blocked: int


class QuoteInput(NamedTuple):
    position: int
    resource: str
    target: str
    lane: tuple[str, str]
    units: int
    provider: str


class BoundaryInput(NamedTuple):
    stopped: int
    end: int
    state: str


class Reference(NamedTuple):
    child: Question
    result: str
    boundary: BoundaryInput


class EdgeInput(NamedTuple):
    position: int
    handle: str


def boundary_input(b: Boundary | None) -> BoundaryInput:
    if b is None:
        return BoundaryInput(0, 0, "")
    return BoundaryInput(int(b.stopped), b.end, b.state)


def proof_facts(reply: Completion, ticket: int) -> Iterator[Fact]:
    # Only handles cited by the verified proof become dependencies.
    cited = {handle for n in reply.proofs for handle in n.children.values()}
    for handle, (child, raw) in reply.cached.items():
        if handle in cited:
            result, boundary = (raw, None) if isinstance(raw, str) else ("", raw)
            yield "references", (ticket, handle), Reference(child, result, boundary_input(boundary))

    unique: dict[Question, Proof] = {}
    for node in reply.proofs:
        # The root follows the driver. Only helpers include arguments in their identity.
        q = Question(node.fn, "" if node.fn == reply.job.owner[0] else node.args)
        if node.eid in cited:
            yield "local_handles", (ticket, q), node.eid
        if q in unique and unique[q].result != node.result:
            raise ProtocolError("inconsistent results for one question")
        unique[q] = node
    for q, node in unique.items():
        if q.fn == SPAN:
            span, answer = reply.ranges[node.eid]
            boundary = boundary_input(answer if span.width == 1 else None)
            yield "ranges", ticket, (q, astuple(span), boundary, int(node.gap))
        else:
            yield "returns", ticket, (q, NodeInput(node.result or "", node.deadline or 0, int(node.gap)))
        for position, op in node.receipts:
            yield "receipt_uses", (ticket, q, node.receipt_declarations[position]), (position, op)
        for pos, source, key, value, blocked in node.reads:
            yield "evidence", ticket, (q, ReadInput(pos, source, key, value or "", int(blocked)))
        for channel, value in requests(node, q):
            yield channel, ticket, value
        if node.proposal is not None:
            yield "step_requests", (ticket, q), ()
        for pos, child in node.children.items():
            yield "calls", ticket, (q, EdgeInput(pos, child))


class DeclarationInput(NamedTuple):
    kind: int
    name: str
    key: str
    target: str
    delay: int


class Intent(NamedTuple):
    position: int
    resource: str
    request: DeclarationInput
    awaited: int
    expected: str
    observed: int = 0


class Price(NamedTuple):
    resource: str
    kind: int
    target: str
    lane: tuple[int, str, str]
    units: int


def requests(node: Proof, q: Question) -> Iterator[tuple[str, Term]]:
    def request(intent: Intent, quotes: Quotes) -> Iterator[tuple[str, Term]]:
        yield "intents", (q, intent)
        req = intent.request
        # Only a provider lane can release unused units at settlement.
        for lane, (budget, bucket, units) in quotes.items():
            price = Price(intent.resource, req.kind, req.target, (int(lane == "provider"), budget, bucket), units)
            yield "costs", (q, price)

    for d in node.declarations:
        delay = -1 if d.promote_ms is None else d.promote_ms
        kind = MAINTAIN if d.kind == "maintain" else COMMIT
        req = DeclarationInput(kind, d.action, d.key, d.payload, delay)
        yield from request(Intent(d.pos, d.resource, req, int(d.awaited), ""), d.quotes)
        if acquired := node.acquisitions.get(d.pos):
            evidence = (acquired.operation, acquired.target, acquired.receipt)
            yield "compensations", (q, d.resource, d.payload, evidence)
        for i, term in enumerate(d.allocation or ()):
            lane = term.capacity.prefix, term.key
            yield "quotes", (q, QuoteInput(i, d.resource, d.payload, lane, term.units, d.provider_resource))
    for obs in node.observations:
        req = DeclarationInput(OBSERVE, obs.name, "", obs.args, -1)
        if obs.expected is None:
            intent = Intent(obs.pos, obs.fingerprint, req, 1, "")
        else:
            success, value = obs.expected
            intent = Intent(obs.pos, obs.fingerprint, req, 0, value, 1 if success else 2)
        yield from request(intent, obs.quotes)
