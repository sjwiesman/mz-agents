"""Serve pinned provider reads, and turn one authorized operation into a frame and its reply into facts."""

import logging
from collections.abc import Iterable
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
    NOTHING,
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
            # A lookup asks about an earlier operation. An idempotent action does that operation once more.
            operation=prior if kind == LOOKUP else operation,
            target=target or None,
            previous=old or None,
            receipt=previous or None,
        )
        asks = kind == LOOKUP and not deployed.resendable(name)
        frame = pb.Frame(id=operation, inquire=act) if asks else pb.Frame(id=operation, act=act)
    frame.assignment.CopyFrom(pb.AssignmentId(slot=id.slot, epoch=id.epoch))
    return frame


def silence(command: Command, reason: str) -> ProviderReply | int:
    """What the dataflow records about a call that was sent and has no usable answer.

    A question changes nothing, so somebody can ask it again. Nothing may send any other request again.
    doubts.ddp waits until somebody finds out what became of it.
    """
    if command.kind == SAMPLE:
        return -1
    return ProviderReply(NOTHING if command.kind == OBSERVE else UNKNOWN, reason, -1)


def settle(deployed: Deployed, command: Command, outcome: pb.Outcome) -> ProviderReply | int:
    """What the dataflow records about a reply. A sample becomes a count, or -1 if rules cannot use it."""
    kind, name = command.kind, command.name
    usage = -1
    # No usage figure leaves the estimate in place. An explicit zero gives all of it back.
    if outcome.HasField("usage"):
        usage = outcome.usage
        if usage < 0 or (command.limit >= 0 and usage > command.limit):
            return silence(command, "the usage is above what the rules had set aside")
    ok = outcome.HasField("result")
    if ok:
        result = outcome.result
        observed = kind in (OBSERVE, SAMPLE)
        schema = deployed.observables[name].result if observed else deployed.outcome(name, not command.target)
        try:
            canonical(schema, result, "result")
        except ProtocolError as exc:
            return silence(command, str(exc))
    elif outcome.HasField("refusal"):
        result = outcome.refusal
    elif outcome.HasField("retryable") and kind not in (SAMPLE, LOOKUP):
        return ProviderReply(NOTHING, outcome.retryable, usage)
    else:
        return silence(command, outcome.unknown or outcome.retryable or "the reply is empty")
    if kind == SAMPLE:
        return count if ok and abs(count := int(result)) <= MAX_NUMBER else -1
    return ProviderReply(DONE if ok else REFUSED, result, usage)


def unable(deployed: Deployed, command: Command) -> ProviderReply | int | None:
    """What to record if this build has no code for the command. Nothing was sent, so nothing has happened.

    A hold can outlast the build that made it. Another activation brings the code back, and tries again.
    """
    if command.kind in (OBSERVE, SAMPLE):
        able = command.name in deployed.observables
    else:
        action = deployed.actions.get(command.name)
        able = action is not None and (command.kind != UNDO or action.provider.undo)
    if able:
        return None
    reason = f"the active build has no code for {command.name}"
    if command.kind in (SAMPLE, LOOKUP):
        return silence(command, reason)
    return ProviderReply(NOTHING, reason, -1)


def finding(builds: Iterable[Deployed], change: Change) -> Change | None:
    """Check what a person wrote in mw.settlements. A receipt that does not fit leaves the outcome unknown.

    Every build that has the action agrees on its receipt.
    """
    channel, row = change
    (name, operation), (happened, text, undo) = checked(BY_HAND, (row.key, row.value))
    if happened:
        deployed = next(build for build in builds if name in build.actions)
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
        # Only free-form diagnostics can lose a character in PostgreSQL text.
        h.answer.replace("\0", "\ufffd") if h.status != "result" else None,
        h.status,
        h.start,
        h.start,
        row.time,
    )
