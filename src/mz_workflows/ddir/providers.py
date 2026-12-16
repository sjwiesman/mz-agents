"""Serve pinned provider reads and deliver one authorized external operation."""

import asyncio
from dataclasses import dataclass
from typing import NamedTuple
from uuid import uuid4

from pydantic import TypeAdapter
from websockets.asyncio.server import ServerConnection

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime.evidence import Ledger, Proof
from mz_workflows.sdk.app import encode

from .server import Server, pulse

# These tags cross the boundary as the Operation enum in receipts.ddp. Undo appears in
# application history as a maintain operation with no target. Stock samples never enter that
# history.
OBSERVE, MAINTAIN, COMMIT, PROMOTE, UNDO, SAMPLE = range(6)
KINDS = ("observe", "maintain", "commit", "promote", "maintain")


class Request(NamedTuple):
    kind: int
    name: str
    key: str
    target: str
    update: int
    delay: int


class Intent(NamedTuple):
    position: int
    resource: str
    request: Request
    awaited: int
    expected: str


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
    limit: int
    window: int


# A business charge and a provider maximum can apply to the same call. Keep the quotes separate
# so measured usage can release only the unused provider allowance.
def costs(node: Proof, app: App):
    limits = {name: (cap, span) for name, cap, span in app.limits()}
    for d in node.declarations:
        kind = MAINTAIN if d.kind == "maintain" else COMMIT
        for lane, (budget, bucket, units) in d.quotes.items():
            yield Price(d.resource, kind, d.payload, (int(lane == "provider"), budget, bucket), units, *limits[budget])
    for obs in node.observations:
        for budget, bucket, units in obs.quotes.values():
            yield Price(obs.fingerprint, OBSERVE, obs.args, (1, budget, bucket), units, *limits[budget])


def intents(node: Proof, app: App):
    receipts = dict(node.receipts)
    for d in node.declarations:
        delay = -1 if d.promote_ms is None else d.promote_ms
        kind = MAINTAIN if d.kind == "maintain" else COMMIT
        req = Request(kind, d.action, d.key, d.payload, int(d.can_update), delay)
        # The workflow may ask about a receipt after declaring the action. A changed receipt
        # invalidates the position that depended on its answer.
        pos = node.receipt_slots.get(d.pos, d.pos)
        yield Intent(pos, d.resource, req, int(d.awaited), receipts.get(pos, ""))
    for obs in node.observations:
        req = Request(OBSERVE, obs.name, "", obs.args, 0, app.observables[obs.name].ttl_ms or -1)
        yield Intent(obs.pos, obs.fingerprint, req, int(obs.expected is None), obs.expected or "")


class Record(NamedTuple):
    owner: tuple[str, str]
    request: Request
    operation: str
    answer: str
    success: int
    since: int
    expires: int


RECORD = TypeAdapter(Record)
OFFER = TypeAdapter(Offer)


async def answers(db: Server, epoch: int, ledger: Ledger, fetch: pb.Fetch) -> pb.Values:
    if fetch.source or fetch.key:
        raise ProtocolError("mixed fetch")
    values = pb.Values()
    for d in fetch.effects:
        bound = ledger.bind(ledger.function(fetch.fn), d)
        hit = None
        # Match the evidence rules in receipts.ddp. An exact permanent effect can satisfy
        # another owner. A temporary hold has to belong to the caller, and an unsuccessful
        # update may coexist with the original hold.
        for row in await db.peek("receipts", epoch, bound.resource):
            assert isinstance(row.value, tuple)
            record = RECORD.validate_python(row.value)
            req = Request(*record.request)
            owner = ":".join(record.owner)
            permanent = record.success and req.kind in (COMMIT, PROMOTE)
            if req.target == bound.payload and (
                permanent
                or (req.kind == COMMIT and bound.kind == "commit")
                or (owner == ledger.invoke.owner and KINDS[req.kind] == bound.kind)
            ):
                hit = (
                    record.operation,
                    record.answer if record.success else None,
                    None if record.success else record.answer,
                    owner if permanent else None,
                )
        values.answers.append(ledger.answer(d, hit))
    for query in fetch.observations:
        q = ledger.question(fetch.fn, query)
        rows = await db.peek("receipts", epoch, q.fingerprint)
        observed = None
        if rows:
            [row] = rows
            assert isinstance(row.value, tuple)
            observed = (RECORD.validate_python(row.value).answer,)
        values.observations.append(ledger.observed(fetch.fn, q, observed))
    return values


@dataclass
class Check:
    resource: str
    expected: tuple
    authorized: asyncio.Future[bool]


@dataclass
class Settlement:
    slot: int
    assignment: int
    resource: str
    record: Record | None = None
    history: tuple | None = None
    usage: int = -1
    sample: tuple[int, int] | None = None

    def changes(self, epoch: int, millis: int):
        # Every outcome returns the slot. Only a definitive reply can establish a receipt or
        # charge usage. A stock report has its own lifetime in samples.ddp.
        key = self.slot, self.assignment
        yield from pulse("done", key, (), epoch)
        if self.sample:
            amount, ttl = self.sample
            yield from pulse("reports", key, (self.resource, amount, millis + ttl), epoch)
        if self.record:
            record = self.record
            req = Request(*record.request)
            # Replacing a hold preserves its original promotion clock. A fresh observation gets
            # its full lifetime starting at settlement.
            if req.kind == MAINTAIN and not record.since:
                record = record._replace(since=millis)
            if req.kind == OBSERVE and req.delay > 0 and record.success:
                record = record._replace(expires=millis + req.delay)
            yield from pulse("settlements", key, (self.resource, record), epoch)
            yield from pulse("measured", key, (self.usage, millis), epoch)


async def deliver(db: Server, socket: ServerConnection, app: App, events: asyncio.Queue, job) -> Settlement:
    resource = job.args
    [offer] = await db.peek("offers", job.epoch, resource)
    assert isinstance(offer.value, tuple)
    owner, req, old, receipt, prior, since = OFFER.validate_python(offer.value)
    limit = None
    for cost in await db.peek("limits", job.epoch, resource):
        assert isinstance(cost.value, tuple)
        lane, units, _, _ = cost.value
        assert isinstance(lane, tuple) and isinstance(units, int)
        if lane[0] != 0:
            limit = units
    usage = -1
    # The assignment pins the payload and its spending limit. A newer decision may have
    # withdrawn permission to send it. Ask the pump to compare the exact offer after catching up
    # with source changes.
    check = Check(resource, offer.value, asyncio.get_running_loop().create_future())
    await events.put(check)
    if not await check.authorized:
        return Settlement(job.slot, job.epoch, resource)

    operation = uuid4().hex
    who = ":".join(owner)
    if req.kind == PROMOTE:
        # Transfer an exact existing receipt without calling the provider.
        result, ok = receipt, True
    else:
        if req.kind in (OBSERVE, SAMPLE):
            frame = pb.Frame(
                id=operation,
                observe=pb.Observe(
                    query=pb.Query(name=req.name, args=req.target), fingerprint=resource, generation=job.epoch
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
            if usage < 0 or (limit is not None and usage > limit):
                raise ProtocolError("provider exceeded its declared reservation")
        ok = outcome.HasField("result")
        if ok:
            result = encode(schema, schema.validate_json(outcome.result, strict=True))
        elif outcome.HasField("refusal"):
            result = outcome.refusal
        else:
            raise ProtocolError("provider needs a definitive reply")
    # A failed count gives no evidence about stock. The negative marker delays another attempt
    # without reporting an empty warehouse.
    if req.kind == SAMPLE:
        amount = int(result) if ok else -1
        return Settlement(job.slot, job.epoch, resource, sample=(amount, req.delay))
    history = (
        operation,
        who,
        resource,
        KINDS[req.kind],
        req.name,
        req.key,
        req.target or None,
        old or None,
        result if ok else None,
        None if ok else result,
        "result" if ok else "refusal",
        job.millis,
        job.epoch,
    )
    if req.kind == OBSERVE:
        # An observation is identified by its answer. Keep success and refusal distinct even
        # when they have identical text.
        result = ("+" if ok else "-") + result
    record = Record(owner, req, prior if req.kind == PROMOTE else operation, result, int(ok), since, 0)
    return Settlement(job.slot, job.epoch, resource, record, history, usage)


# Local actions start and settle at the same source time. Their DDIR epoch still orders
# successive actions when source time stands still.
def local_history(row, epoch: int, millis: int):
    record, old = row.value
    owner, req, operation, result, ok, _, _ = RECORD.validate_python(record)
    return (
        operation,
        ":".join(owner),
        row.key,
        KINDS[req.kind],
        req.name,
        req.key,
        req.target or None,
        old or None,
        result if ok else None,
        None if ok else result,
        "result" if ok else "refusal",
        millis,
        epoch,
        millis,
    )
