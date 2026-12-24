"""Decide which handler a request needs, and what the end of that handler says about the outcome.

    command(names, frame)                                   Command(kind="update", receipt=..., target=...)
    outcome("update", Returned('"n2"', usage=3))            result "n2", usage 3
    outcome("update", TimedOut(10000))                      unknown, because the change may have happened
    outcome("update", Raised("Full", "effect_failed", "x")) refusal "x"

The binding decodes the values of a command, runs the handler within the timeout and reports one event.
"""

from dataclasses import dataclass, replace
from typing import Literal

from mz_workflows_contracts.application import MAX_NUMBER, Names
from mz_workflows_contracts.application_pb2 import Provider
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError, decode

type Kind = Literal["apply", "update", "undo", "lookup", "observe"]
# What the SDK tells handlers to raise. Any other error has no meaning here.
type Meaning = Literal["effect_failed", "observation_failed", "retryable", "unknown"]


@dataclass(frozen=True)
class Command:
    """Run this handler. The values are canonical JSON.

    An action gets the receipt and then the target, as far as they are present. An observable gets args,
    which is a tuple. The last three fields identify the request of an action.
    """

    kind: Kind
    name: str
    timeout_ms: int
    args: str = ""
    receipt: str | None = None
    target: str | None = None
    operation: str = ""
    owner: str = ""
    key: str = ""


@dataclass(frozen=True)
class Returned:
    """The handler returned a value of its declared type. No usage differs from a usage of zero.

    A binding reports a usage that is not a whole number as -1, which is out of range.
    """

    value: str
    usage: int | None = None


@dataclass(frozen=True)
class Invalid:
    """The handler returned something else."""

    usage: int | None = None


@dataclass(frozen=True)
class TimedOut:
    timeout_ms: int


@dataclass(frozen=True)
class Raised:
    """The handler failed. The message of an error without a meaning could hold anything, so leave it out."""

    error: str
    meaning: Meaning | None = None
    message: str = ""


type Event = Returned | Invalid | TimedOut | Raised


def assigned(raw: str | bytes) -> pb.Frame:
    """Read the frame that starts a job. Every later frame of the job repeats its ID and assignment."""
    pin = decode(raw, "invoke", "act", "observe", "inquire")
    if pin.assignment.slot <= 0 or pin.assignment.epoch <= 0:
        raise ProtocolError("invalid assignment")
    return pin


def command(names: Names, frame: pb.Frame) -> Command:
    match frame.WhichOneof("message"):
        case "observe":
            query = frame.observe.query
            if query.name not in names.observables:
                raise ProtocolError(f"unknown observable: {query.name}")
            return Command("observe", query.name, names.observables[query.name].timeout_ms, args=query.args)
        case "act":
            return _change(names, frame.act)
        case "inquire":
            return _change(names, frame.inquire, lookup=True)
        case _:
            raise ProtocolError("expected a request for a provider")


def _change(names: Names, request: pb.Act, *, lookup: bool = False) -> Command:
    provider = _provider(names, request.action)
    kind: Kind
    if lookup:
        kind, known = "lookup", provider.lookup_ms > 0
    elif not request.HasField("target"):
        kind, known = "undo", provider.undo
    elif request.HasField("previous"):
        kind, known = "update", provider.update
    else:
        kind, known = "apply", True
    if not known:
        raise ProtocolError(f"{request.action} has no {kind} handler")
    receipt = target = None
    if kind in ("update", "undo"):
        if not request.HasField("receipt"):
            raise ProtocolError(f"{kind} needs a receipt")
        receipt = request.receipt
    if kind != "undo":
        if not request.HasField("target"):
            raise ProtocolError(f"{kind} needs a target")
        target = request.target
    return Command(
        kind,
        request.action,
        provider.timeout_ms,
        receipt=receipt,
        target=target,
        operation=request.operation,
        owner=request.owner,
        key=request.key,
    )


def _provider(names: Names, name: str) -> Provider:
    """An inverse can only be applied, within the timeout of what it reverses."""
    action = names.actions.get(name)
    if action and action.HasField("inverse"):
        original = names.actions.get(action.inverse.action)
        if original and original.HasField("provider"):
            return Provider(timeout_ms=original.provider.timeout_ms)
    elif action and action.HasField("provider"):
        return action.provider
    raise ProtocolError(f"no provider for action: {name}")


def outcome(kind: Kind, event: Event) -> pb.Outcome:
    """What the runtime hears. Only a refusal or a retryable error says that nothing happened."""
    if kind == "lookup" and isinstance(event, Returned | Invalid):
        # The usage was settled with the call, so not even an invalid one matters here.
        event = replace(event, usage=None)
    found = _outcome(kind, event)
    if kind == "lookup" and found.HasField("retryable"):
        # A lookup that could not run is asked again.
        return pb.Outcome(unknown=found.retryable)
    return found


def _outcome(kind: Kind, event: Event) -> pb.Outcome:
    match event:
        case Returned() | Invalid() if event.usage is not None and not 0 <= event.usage <= MAX_NUMBER:
            if kind == "observe":
                raise ProtocolError("expected a usage from 0 to 10**15")
            # The write happened. Without a usage the whole estimate stays spent.
            return pb.Outcome(unknown="the usage was invalid")
        case Returned():
            return pb.Outcome(result=event.value, usage=event.usage)
        case Invalid():
            if kind == "observe":
                raise ProtocolError("the observation was invalid")
            # The write happened, and what came back is not a receipt.
            return pb.Outcome(unknown="the receipt was invalid", usage=event.usage)
        case TimedOut():
            return pb.Outcome(unknown=f"no answer within {_seconds(event.timeout_ms)} seconds")
        case Raised(meaning="retryable"):
            return pb.Outcome(retryable=event.message)
        case Raised(meaning="unknown"):
            return pb.Outcome(unknown=event.message or "the outcome is unknown")
        case Raised():
            if event.meaning == ("observation_failed" if kind == "observe" else "effect_failed"):
                return pb.Outcome(refusal=event.message)
            # Any other failure gives no evidence of non-delivery.
            return pb.Outcome(unknown=event.error)


def _seconds(ms: int) -> str:
    return f"{ms // 1000}.{ms % 1000:03}".rstrip("0").rstrip(".")
