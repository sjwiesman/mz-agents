"""Serve pinned provider reads and deliver one authorized external operation."""

import asyncio
import logging
from typing import NamedTuple

from websockets.asyncio.server import ServerConnection

from mz_workflows_contracts import dumps
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError, decode

from .codec import Change, Tagged, Update, checked, option, optional, present
from .evidence import canonical
from .inputs import (
    OUTCOME,
    Audience,
    Authorize,
    CountResult,
    Operation,
    Outcome,
    ProviderReply,
    ReceiptKey,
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
    target: Tagged  # an undo has none
    previous: Tagged  # the target of the hold that was there before
    answer: str
    status: str
    start: int


HISTORY = (str, (str, str), str, str, str, option(str), option(str), str, str, int)
# The operation and its action, and then what mw.settlements says: whether it happened, the text, whether it is an undo.
BY_HAND = ((str, str), (int, str, int))


class Answer(NamedTuple):
    operation: str
    outcome: Tagged
    acquired_by: Tagged  # the saga that may give a success back


ANSWER = (str, OUTCOME, option((str, str)))


async def receipt(db: Server, epoch: int, key: ReceiptKey) -> Answer | None:
    """Read one answer. The audience of the key is the asking owner, who can also read shared answers."""
    private, shared = await asyncio.gather(
        *(point(db, "receipts", epoch, k) for k in (key, key._replace(audience=Audience.SHARED())))
    )
    if shared is not None and private is not None:
        raise ProtocolError("ambiguous receipt scope")
    value = private if shared is None else shared
    return None if value is None else Answer(*checked(ANSWER, value))


def settled(name: str, reply: pb.Outcome, *, observing: bool) -> Tagged:
    """Decode how a provider call ended.

    Nothing may send an unknown action again. doubts.ddp waits until somebody finds out. A retryable
    reply stops the runtime, and so does an unknown one to a question that changes nothing.
    """
    match reply.WhichOneof("status"):
        case "result":
            return Outcome.SUCCESS(reply.result)
        case "refusal":
            return Outcome.REFUSAL(reply.refusal)
        case "unknown" if not observing:
            return Outcome.UNKNOWN(reply.unknown)
    raise ProtocolError(f"provider {name} needs a definitive reply")


async def deliver(
    socket: ServerConnection, deployed: Deployed, events: asyncio.Queue, job: Service, slot: Slot
) -> Settlement:
    await events.put(Authorize(job.id))
    command = await slot.delivery.get()
    if isinstance(command, str):
        # Both a skip and a transfer need a fresh acknowledgment fence.
        return Settlement(job.id)
    kind, name = Operation.of(command.kind), command.name
    target, disputed = present(command.target), present(command.disputed)
    # An undo has no new target, and a lookup names the operation it asks about.
    if (target is None) != (kind is Operation.UNDO) or (disputed is None) == (kind is Operation.LOOKUP):
        raise ProtocolError("invalid command")
    observing = kind in (Operation.OBSERVE, Operation.SAMPLE)
    if observing:
        args = dumps([target]) if kind is Operation.SAMPLE else target
        frame = pb.Frame(id=command.operation, observe=pb.Observe(query=pb.Query(name=name, args=args)))
        schema = deployed.observables[name].result
    else:
        act = pb.Act(
            owner=":".join(command.owner),
            action=name,
            key=command.key,
            operation=command.operation if disputed is None else disputed,
            target=target,
            previous=present(command.previous),
            receipt=present(command.receipt),
        )
        frame = pb.Frame(id=command.operation)
        (frame.act if disputed is None else frame.inquire).CopyFrom(act)
        schema = deployed.outcome(name, kind is Operation.UNDO)
    frame.assignment.CopyFrom(pb.AssignmentId(slot=job.id.slot, epoch=job.id.epoch))
    await socket.send(frame.SerializeToString())
    reply = decode(await socket.recv(), "outcome", pin=frame).outcome
    # No usage figure leaves the estimate in place. An explicit zero gives all of it back.
    reported = reply.usage if reply.HasField("usage") else None
    bound = present(command.limit)
    if reported is not None and (reported < 0 or (bound is not None and reported > bound)):
        raise ProtocolError("provider exceeded its declared reservation")
    outcome = settled(name, reply, observing=observing)
    succeeded = Outcome.of(outcome) is Outcome.SUCCESS
    if succeeded:
        canonical(schema, reply.result, f"result of {name}")
    if kind is Operation.SAMPLE:
        # A count that rules cannot use is no count at all.
        usable = succeeded and 0 <= int(reply.result) <= MAX_NUMBER
        return Settlement(job.id, CountResult.COUNTED(int(reply.result)) if usable else CountResult.FAILED_COUNT())
    return Settlement(job.id, ProviderReply(outcome, optional(reported)))


def finding(deployed: Deployed, change: Change) -> Change | None:
    """Check what a person wrote in mw.settlements. A receipt that does not fit leaves the outcome unknown."""
    channel, row = change
    if channel != "by_hand":
        return change
    (name, operation), (happened, text, undo) = checked(BY_HAND, (row.key, row.value))
    if not happened:
        return channel, Update(operation, Outcome.REFUSAL(text), row.diff)
    try:
        text = from_sql(deployed.outcome(name, bool(undo)), text)
    except ValueError as exc:
        log.error("The receipt in mw.settlements for %s does not fit %s: %s", operation, name, exc)
        return None
    return channel, Update(operation, Outcome.SUCCESS(text), row.diff)


def history_row(row: Update):
    h = History(*checked(HISTORY, row.value))
    return (
        h.operation,
        ":".join(h.owner),
        row.key,
        h.kind,
        h.name,
        h.key,
        present(h.target),
        present(h.previous),
        h.answer if h.status == "result" else None,
        h.answer if h.status != "result" else None,
        h.status,
        h.start,
        h.start,
        row.time,
    )
