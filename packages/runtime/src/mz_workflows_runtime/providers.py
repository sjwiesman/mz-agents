"""Serve pinned provider reads and deliver one authorized external operation."""

import asyncio
import logging
from typing import Literal, NamedTuple

from websockets.asyncio.server import ServerConnection

from mz_workflows_contracts import dumps
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError, decode

from .codec import Change, Update, checked, option, optional, present
from .evidence import canonical
from .inputs import (
    DONE,
    LOOKUP,
    OBSERVE,
    REFUSED,
    SAMPLE,
    UNDO,
    UNKNOWN,
    Authorize,
    ProviderReply,
    Service,
    Settlement,
    Slot,
)
from .registry import Deployed
from .server import Server, point
from .values import from_sql

log = logging.getLogger(__name__)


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


HISTORY = (str, (str, str), str, str, str, str, str, str, str, int)
COMMAND = (str, (str, str), int, str, str, str, str, str, str, option(int))
BY_HAND = ((str, str), (int, str, int))


class Answer(NamedTuple):
    operation: str
    success: Literal[0, 1, 2]
    value: str
    acquired_by: tuple[str, str]


ANSWER = (str, range(3), str, (str, str))


async def receipt(
    db: Server, epoch: int, owner: tuple[str, str], resource: str, target: str, kind: int
) -> Answer | None:
    shared, private = await asyncio.gather(
        *(point(db, "receipts", epoch, (resource, target, kind, scope)) for scope in (("", ""), owner))
    )
    if shared is not None and private is not None:
        raise ProtocolError("ambiguous receipt scope")
    value = private if shared is None else shared
    return None if value is None else Answer(*checked(ANSWER, value))


async def deliver(
    socket: ServerConnection, deployed: Deployed, events: asyncio.Queue, job: Service, slot: Slot
) -> Settlement:
    await events.put(Authorize(job.id))
    command = await slot.delivery.get()
    if isinstance(command, str):
        # Both a skip and a transfer need a fresh acknowledgment fence.
        return Settlement(job.id)
    operation, owner, kind, name, key, target, old, previous, prior, limit = command
    who = ":".join(owner)
    if kind in (OBSERVE, SAMPLE):
        frame = pb.Frame(
            id=operation,
            observe=pb.Observe(query=pb.Query(name=name, args=dumps([target]) if kind == SAMPLE else target)),
        )
        schema = deployed.observables[name].result
    else:
        act = pb.Act(
            owner=who,
            action=name,
            key=key,
            operation=prior if kind == LOOKUP else operation,
            target=target or None,
            previous=old or None,
            receipt=previous or None,
        )
        frame = pb.Frame(id=operation, inquire=act) if kind == LOOKUP else pb.Frame(id=operation, act=act)
        schema = deployed.outcome(name, kind == UNDO)
    frame.assignment.CopyFrom(pb.AssignmentId(slot=job.id.slot, epoch=job.id.epoch))
    await socket.send(frame.SerializeToString())
    outcome = decode(await socket.recv(), "outcome", pin=frame).outcome
    # No usage figure leaves the estimate in place. An explicit zero gives all of it back.
    reported = outcome.usage if outcome.HasField("usage") else None
    bound = present(limit)
    if reported is not None and (reported < 0 or (bound is not None and reported > bound)):
        raise ProtocolError("provider exceeded its declared reservation")
    usage = optional(reported)
    ok = outcome.HasField("result")
    if ok:
        result = outcome.result
        canonical(schema, result, f"result of {name}")
    elif outcome.HasField("refusal"):
        result = outcome.refusal
    elif outcome.HasField("unknown") and kind not in (OBSERVE, SAMPLE):
        # Nothing may send this request again. doubts.ddp waits until somebody finds out.
        return Settlement(job.id, ProviderReply(UNKNOWN, outcome.unknown, usage))
    else:
        raise ProtocolError(f"provider {name} needs a definitive reply")
    if kind == SAMPLE:
        # A count that rules cannot use is no count at all.
        return Settlement(job.id, count if ok and abs(count := int(result)) <= MAX_NUMBER else -1)
    return Settlement(job.id, ProviderReply(DONE if ok else REFUSED, result, usage))


def finding(deployed: Deployed, change: Change) -> Change | None:
    """Check what a person wrote in mw.settlements. A receipt that does not fit leaves the outcome unknown."""
    channel, row = change
    if channel != "by_hand":
        return change
    (name, operation), (happened, text, undo) = checked(BY_HAND, (row.key, row.value))
    if happened:
        try:
            text = from_sql(deployed.outcome(name, bool(undo)), text)
        except ValueError as exc:
            log.error("The receipt in mw.settlements for %s does not fit %s: %s", operation, name, exc)
            return None
    return channel, Update(operation, (happened, text), row.diff)


def history_row(row: Update):
    h = History(*checked(HISTORY, row.value))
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
        h.answer if h.status != "result" else None,
        h.status,
        h.start,
        h.start,
        row.time,
    )
