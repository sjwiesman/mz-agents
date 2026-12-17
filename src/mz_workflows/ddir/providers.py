"""Serve pinned provider reads and deliver one authorized external operation."""

import asyncio
import json
from typing import NamedTuple

from pydantic import TypeAdapter
from websockets.asyncio.server import ServerConnection

from mz_workflows import App
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.app import encode

from .codec import Update
from .inputs import COMMIT, MAINTAIN, OBSERVE, SAMPLE, UNDO, Assignment, Check, ProviderReply, Settlement
from .server import Server


class Request(NamedTuple):
    kind: int
    name: str
    key: str
    target: str
    update: int
    delay: int


class Offer(NamedTuple):
    owner: tuple[str, str]
    request: Request
    old: str
    receipt: str
    prior: str
    since: int


class History(NamedTuple):
    operation: str
    owner: tuple[str, str]
    kind: str
    name: str
    key: str
    target: str
    old: str
    answer: str
    status: str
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


async def deliver(socket: ServerConnection, app: App, events: asyncio.Queue, job: Assignment) -> Settlement:
    check = Check((job.slot, job.epoch), asyncio.get_running_loop().create_future())
    await events.put(check)
    commands = await check.authorized
    if not commands:
        return Settlement(job)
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
        return Settlement(job, int(result) if ok else -1)
    return Settlement(job, ProviderReply(int(ok), result, usage))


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
        h.answer if h.status == "result" else None,
        h.answer if h.status == "refusal" else None,
        h.status,
        h.start,
        h.start,
        row.time,
    )
