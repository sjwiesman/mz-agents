"""Serve pinned provider reads and deliver one authorized external operation."""

import asyncio
import json
from dataclasses import dataclass
from typing import NamedTuple

from pydantic import TypeAdapter
from websockets.asyncio.server import ServerConnection

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime.evidence import Ledger, Proof
from mz_workflows.sdk.app import encode

from .codec import Update
from .server import Server, pulse

# These tags cross the boundary as the Operation enum in receipts.ddp. Undo appears in
# application history as a maintain operation with no target. Stock samples never enter that
# history.
OBSERVE, MAINTAIN, COMMIT, PROMOTE, UNDO, SAMPLE = range(6)


class Request(NamedTuple):
    kind: int
    name: str
    key: str
    target: str
    update: int
    delay: int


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


class Offer(NamedTuple):
    owner: tuple[str, str]
    request: Request
    old: str
    receipt: str
    prior: str
    since: int


class Price(NamedTuple):
    resource: str
    kind: int
    target: str
    lane: tuple[int, str, str]
    units: int


# A business charge and a provider maximum can apply to the same call. Keep the quotes separate
# so measured usage can release only the unused provider allowance.
def costs(node: Proof):
    for d in node.declarations:
        kind = MAINTAIN if d.kind == "maintain" else COMMIT
        for lane, (budget, bucket, units) in d.quotes.items():
            yield Price(d.resource, kind, d.payload, (int(lane == "provider"), budget, bucket), units)
    for obs in node.observations:
        for budget, bucket, units in obs.quotes.values():
            yield Price(obs.fingerprint, OBSERVE, obs.args, (1, budget, bucket), units)


def intents(node: Proof):
    receipts = dict(node.receipts)
    for d in node.declarations:
        delay = -1 if d.promote_ms is None else d.promote_ms
        kind = MAINTAIN if d.kind == "maintain" else COMMIT
        req = DeclarationInput(kind, d.action, d.key, d.payload, delay)
        # The workflow may ask about a receipt after declaring the action. A changed receipt
        # invalidates the position that depended on its answer.
        pos = node.receipt_slots.get(d.pos, d.pos)
        yield Intent(pos, d.resource, req, int(d.awaited), receipts.get(pos, ""))
    for obs in node.observations:
        req = DeclarationInput(OBSERVE, obs.name, "", obs.args, -1)
        if obs.expected is None:
            yield Intent(obs.pos, obs.fingerprint, req, 1, "")
        else:
            success, value = obs.expected
            yield Intent(obs.pos, obs.fingerprint, req, 0, value, 1 if success else 2)


class History(NamedTuple):
    operation: str
    owner: tuple[str, str]
    kind: str
    name: str
    key: str
    target: str
    old: str
    answer: str
    success: int
    start: int


HISTORY = TypeAdapter(History)
COMMAND = TypeAdapter(tuple[str, str, Offer, int])


class Answer(NamedTuple):
    operation: str
    success: int
    value: str
    acquired_by: tuple[str, str]


ANSWER = TypeAdapter(Answer)


async def answers(db: Server, epoch: int, ledger: Ledger, fetch: pb.Fetch) -> pb.Values:
    if fetch.source or fetch.key:
        raise ProtocolError("mixed fetch")
    values = pb.Values()
    owner = tuple(ledger.invoke.owner.split(":", 1))

    async def lookup(resource, target, kind):
        # The two indexes are disjoint for an exact target and lifecycle.
        # An empty workflow name is reserved for shared answers on the wire.
        shared, private = await asyncio.gather(
            *(db.peek("receipts", epoch, (resource, target, kind, scope)) for scope in (("", ""), owner))
        )
        if not (shared or private):
            return None
        [row] = shared + private
        return ANSWER.validate_python(row.value)

    for d in fetch.effects:
        bound = ledger.bind(ledger.function(fetch.fn), d)
        record = await lookup(bound.resource, bound.payload, COMMIT if bound.kind == "commit" else MAINTAIN)
        hit = None
        if record:
            hit = (
                record.operation,
                record.value if record.success else None,
                None if record.success else record.value,
                ":".join(record.acquired_by),
            )
        values.answers.append(ledger.answer(d, hit))
    for query in fetch.observations:
        q = ledger.question(fetch.fn, query)
        observed = await lookup(q.fingerprint, q.args, OBSERVE)
        values.observations.append(
            ledger.observed(fetch.fn, q, (bool(observed.success), observed.value) if observed else None)
        )
    return values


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
    slot: int
    assignment: int
    resource: str
    reply: ProviderReply | None = None
    sample: int | None = None

    def changes(self, epoch: int):
        key = self.slot, self.assignment
        yield from pulse("done", key, (), epoch)
        if self.sample is not None:
            yield from pulse("reports", key, self.sample, epoch)
        elif self.reply is not None:
            yield from pulse("settlements", key, self.reply, epoch)


async def deliver(socket: ServerConnection, app: App, events: asyncio.Queue, job) -> Settlement:
    check = Check((job.slot, job.epoch), asyncio.get_running_loop().create_future())
    await events.put(check)
    commands = await check.authorized
    if not commands:
        return Settlement(job.slot, job.epoch, job.args)
    [command] = commands
    operation, resource, offer, limit = COMMAND.validate_python(command.value)
    if resource != job.args or command.diff != 1:
        raise ProtocolError("delivery does not match assignment")
    owner, req, old, receipt, _, _ = offer
    who = ":".join(owner)
    usage = -1
    if req.kind in (OBSERVE, SAMPLE):
        frame = pb.Frame(
            id=operation,
            observe=pb.Observe(
                query=pb.Query(
                    name=req.name,
                    args=json.dumps([req.target], ensure_ascii=False) if req.kind == SAMPLE else req.target,
                ),
                fingerprint=resource,
                generation=job.epoch,
            ),
        )
        schema = app.observables[req.name].result
    else:
        frame = pb.Frame(
            id=operation,
            act=pb.Act(
                owner=who,
                action=req.name,
                key=req.key,
                operation=operation,
                target=req.target or None,
                previous=old or None,
                receipt=receipt or None,
            ),
        )
        schema = app.actions[req.name].outcome(req.kind == UNDO)
    await socket.send(frame.SerializeToString())
    outcome = decode(await socket.recv(), "outcome", pin=frame).outcome
    # No usage figure leaves the maximum charge in place. An explicit zero releases all of
    # the provider reservation.
    if outcome.HasField("usage"):
        usage = outcome.usage
        if usage < 0 or (limit >= 0 and usage > limit):
            raise ProtocolError("provider exceeded its declared reservation")
    ok = outcome.HasField("result")
    if ok:
        result = encode(schema, schema.validate_json(outcome.result, strict=True))
    elif outcome.HasField("refusal"):
        result = outcome.refusal
    else:
        raise ProtocolError("provider needs a definitive reply")
    if req.kind == SAMPLE:
        return Settlement(job.slot, job.epoch, resource, sample=int(result) if ok else -1)
    return Settlement(job.slot, job.epoch, resource, ProviderReply(int(ok), result, usage))


def history_row(row: Update):
    h = HISTORY.validate_python(row.value)
    return (
        h.operation,
        ":".join(h.owner),
        row.key,
        h.kind,
        h.name,
        h.key,
        h.target or None,
        h.old or None,
        h.answer if h.success else None,
        None if h.success else h.answer,
        "result" if h.success else "refusal",
        h.start,
        h.start,
        row.time,
    )
