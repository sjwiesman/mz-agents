"""Serve pinned provider reads, and turn one authorized operation into a frame and its reply into facts."""

import logging
from typing import Literal, NamedTuple

from mz_workflows_contracts import dumps
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError

from .codec import Change, Update, checked
from .evidence import canonical
from .inputs import (
    DONE,
    LOOKUP,
    OBSERVE,
    REFUSED,
    SAMPLE,
    UNDO,
    UNKNOWN,
    AssignmentId,
    Command,
    ProviderReply,
)
from .registry import Deployed
from .server import Server, points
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
COMMAND = (str, (str, str), int, str, str, str, str, str, str, int)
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
    keys = [(resource, target, kind, scope) for scope in (("", ""), owner)]
    shared, private = await points(db, "receipts", epoch, keys)
    if shared is not None and private is not None:
        raise ProtocolError("ambiguous receipt scope")
    value = private if shared is None else shared
    return None if value is None else Answer(*checked(ANSWER, value))


def request(deployed: Deployed, id: AssignmentId, command: Command) -> pb.Frame:
    """The frame that asks a worker for one authorized operation."""
    operation, owner, kind, name, key, target, old, previous, prior, _ = command
    if kind in (OBSERVE, SAMPLE):
        query = pb.Query(name=name, args=dumps([target]) if kind == SAMPLE else target)
        frame = pb.Frame(id=operation, observe=pb.Observe(query=query))
    else:
        act = pb.Act(
            owner=":".join(owner),
            action=name,
            key=key,
            operation=prior if kind == LOOKUP else operation,
            target=target or None,
            previous=old or None,
            receipt=previous or None,
        )
        frame = pb.Frame(id=operation, inquire=act) if kind == LOOKUP else pb.Frame(id=operation, act=act)
    frame.assignment.CopyFrom(pb.AssignmentId(slot=id.slot, epoch=id.epoch))
    return frame


def settle(deployed: Deployed, command: Command, outcome: pb.Outcome) -> ProviderReply | int:
    """What the dataflow records about a reply. A sample becomes a count, or -1 if rules cannot use it."""
    kind, name = command.kind, command.name
    usage = -1
    # No usage figure leaves the estimate in place. An explicit zero gives all of it back.
    if outcome.HasField("usage"):
        usage = outcome.usage
        if usage < 0 or (command.limit >= 0 and usage > command.limit):
            raise ProtocolError("provider exceeded its declared reservation")
    ok = outcome.HasField("result")
    if ok:
        result = outcome.result
        observed = kind in (OBSERVE, SAMPLE)
        schema = deployed.observables[name].result if observed else deployed.outcome(name, kind == UNDO)
        canonical(schema, result, f"result of {name}")
    elif outcome.HasField("refusal"):
        result = outcome.refusal
    elif outcome.HasField("unknown") and kind not in (OBSERVE, SAMPLE):
        # Nothing may send this request again. doubts.ddp waits until somebody finds out.
        return ProviderReply(UNKNOWN, outcome.unknown, usage)
    else:
        raise ProtocolError(f"provider {name} needs a definitive reply")
    if kind == SAMPLE:
        return count if ok and abs(count := int(result)) <= MAX_NUMBER else -1
    return ProviderReply(DONE if ok else REFUSED, result, usage)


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
