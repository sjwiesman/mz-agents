"""Map the worker protocol to the private facts of one invocation, and explain why facts were rejected.

    runtime.proto                          fact
    End.outcome                            CallEnd
    Answer.terminal, Answer.acquired       UseResult for an action, ObservationResult for an observation
    Values.payload, Values.blocked         ReadResult
    Final.otherwise, Final.deadline_ms     an optional Shortage with an optional deadline
    Final.pending                          optional ReviewTerms with an optional timeout

Each choice of the worker or the engine keeps a variant of its own here. Nothing depends on how an SDK
represents it. A oneof without a value is an error, and so is a flag that a worker sets to false.
"""

from collections.abc import Iterable

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError

from .codec import Tagged, Update, checked, optional, present
from .inputs import (
    VALIDATION_ERROR,
    CallEnd,
    DecisionSite,
    FaultSite,
    Handle,
    ObservationResult,
    Outcome,
    ReadResult,
    Reason,
    ReviewTerms,
    RowAnswer,
    Shortage,
    UseResult,
    ValidationError,
)
from .providers import Answer

# One broken reply can fail a check at every site. The first few say what is wrong.
SHOWN = 5


def ending(end: pb.End) -> Tagged:
    match end.WhichOneof("outcome"):
        case "result":
            return CallEnd.RETURNED(end.result)
        case "final":
            return CallEnd.DECIDED()
        case "suspended" if end.suspended:
            return CallEnd.STOPPED()
        case "deadline_ms":
            return CallEnd.TIMER(end.deadline_ms)
        case "gap" if end.gap:
            return CallEnd.WORK_LIMIT()
        case "step" if end.step:
            return CallEnd.FREEZE()
        case "paused" if end.paused:
            return CallEnd.PAUSE()
    raise ProtocolError("invalid terminal fact")


def used(record: Answer | None, owner: tuple[str, str]) -> Tagged:
    """What an action's answer allows the owner to do. Only a success that it acquired can be reversed."""
    if record is None:
        return UseResult.UNANSWERED()
    ended = Outcome.of(record.outcome)
    if present(record.acquired_by) == owner:
        if ended is not Outcome.SUCCESS:
            raise ProtocolError("only a success can be acquired")
        return UseResult.ACQUIRED((record.operation, checked(str, record.outcome.payload)))
    match ended:
        case Outcome.SUCCESS:
            return UseResult.OBTAINED(record.operation)
        case Outcome.REFUSAL | Outcome.UNFIT:
            return UseResult.DECLINED(record.operation)
        case Outcome.UNKNOWN:
            return UseResult.IN_DOUBT(record.operation)


def observed(record: Answer | None) -> Tagged:
    if record is None:
        return ObservationResult.NO_ANSWER()
    if Outcome.of(record.outcome) is Outcome.UNKNOWN:
        # An observation changes nothing, so its provider must give a definitive reply.
        raise ProtocolError("an observation cannot have an unknown outcome")
    return ObservationResult.ANSWERED(record.outcome)


def answer(reply: pb.Answer, record: Answer | None, *, acquired: bool = False):
    """Tell the worker. An answer without a terminal says that the member is not available."""
    if record is None:
        return
    text = checked(str, record.outcome.payload)
    match Outcome.of(record.outcome):
        case Outcome.SUCCESS:
            reply.result = text
        case Outcome.REFUSAL | Outcome.UNFIT:
            reply.refusal = text
        case Outcome.UNKNOWN:
            reply.unknown = text
    if acquired:
        reply.acquired = True


def read(row: RowAnswer | None, *, blocked: bool) -> Tagged:
    """The answer to a read. Without a row, the source says whether absence can be trusted."""
    if row is None:
        return ReadResult.BLOCKED() if blocked else ReadResult.MISSING()
    return ReadResult.BLOCKED() if row.blocked else ReadResult.PRESENT(row.value)


def values(position: int, result: Tagged) -> pb.Values:
    """The same answer as the worker sees it. Its IDs of reads start at 1."""
    found = ReadResult.of(result)
    reply = pb.Values(read_id=position + 1, blocked=found is ReadResult.BLOCKED)
    if found is ReadResult.PRESENT:
        reply.payload = checked(str, result.payload)
    return reply


def decision(admission: str, size: int, final: pb.Final) -> DecisionSite:
    shortage = review = None
    if final.HasField("otherwise"):
        shortage = Shortage(final.otherwise, optional(final.deadline_ms if final.HasField("deadline_ms") else None))
    elif final.HasField("deadline_ms"):
        raise ProtocolError("invalid decision deadline")
    if final.HasField("pending"):
        terms = final.pending
        timeout = optional(terms.timeout_ms if terms.HasField("timeout_ms") else None)
        review = ReviewTerms(terms.source, terms.accept, timeout)
    return DecisionSite(admission, size, optional(shortage), optional(review))


def explain(rejected: Iterable[Update]) -> str:
    """Say which rules a batch of replies broke and where, without anything that a worker wrote.

    A reason is one of ours, and the relay numbers every call and position itself.
    """
    found = []
    for row in rejected:
        error = ValidationError(*checked(VALIDATION_ERROR, row.value))
        found.append((checked(int, row.key), Reason.of(error.reason), _place(error.site)))
    lines = [
        f"ticket {ticket}: {reason.name.lower().replace('_', ' ')}{place}"
        for ticket, reason, place in sorted(found, key=lambda row: (row[0], row[1].value, row[2]))
    ]
    more = len(lines) - SHOWN
    return "; ".join(lines[:SHOWN]) + (f"; and {more} more" if more > 0 else "")


def _place(site: Tagged) -> str:
    match FaultSite.of(site), site.payload:
        case FaultSite.AT_FACT, ordinal:
            return f" at fact {ordinal}"
        case FaultSite.IN_CALL, Tagged() as handle:
            return f" in {_call(handle)}"
        case FaultSite.AT_POSITION, (Tagged() as handle, position):
            return f" in {_call(handle)} at position {position}"
    return ""


def _call(handle: Tagged) -> str:
    if Handle.of(handle) is Handle.ROOT_HANDLE:
        return "the root"
    name = str(handle.payload)
    # The relay names calls with numbers. Any other text did not come from it.
    return f"call {name}" if name.isascii() and name.isdigit() else "a call"
