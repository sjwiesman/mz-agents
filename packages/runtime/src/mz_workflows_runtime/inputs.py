"""Encode signed source rows and worker events in DDP declaration order."""

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Literal, NamedTuple

from .codec import Change, Items, Update
from .rules import Compiled, fact
from .server import pulse

# These tags cross the boundary as the Operation enum in receipts.ddp. Undo appears in
# application history as a maintain operation with no target. Stock samples and lookups never
# enter that history.
OBSERVE, MAINTAIN, COMMIT, PROMOTE, UNDO, SAMPLE, LOOKUP = range(7)

# How a provider call ended. An unknown one may have happened. After the last one nothing has changed that
# anybody needs to know about, so it can be asked again.
REFUSED, DONE, UNKNOWN, NOTHING = range(4)


class AssignmentId(NamedTuple):
    slot: int
    epoch: int


@dataclass(frozen=True)
class Evaluation:
    id: AssignmentId
    owner: tuple[str, str]
    fn: str
    args: str


class Command(NamedTuple):
    operation: str
    owner: tuple[str, str]
    kind: int
    name: str
    key: str
    target: str
    old: str
    receipt: str
    prior: str
    limit: int


@dataclass(frozen=True)
class Slot:
    """A worker of this build connected, or its connection is over."""

    number: int
    build: str
    # Workers of one process share its number, and die together.
    process: int
    open: bool = True


@dataclass(frozen=True)
class Greeting:
    """A worker says which build it has. code identifies its source, and is empty if the worker cannot tell."""

    peer: int
    build: str
    language: str
    code: str


@dataclass(frozen=True)
class Completion:
    id: AssignmentId
    count: int


# How a job ended that its worker had started, see blame.ddp.
ANSWERED, SILENT, DIED = range(3)


class ProviderReply(NamedTuple):
    success: int  # REFUSED, DONE, UNKNOWN or NOTHING
    value: str
    usage: int


@dataclass(frozen=True)
class Lost:
    """No reply will come for this evaluation. fate is None if the worker never got it."""

    id: AssignmentId
    fate: int | None
    reason: str
    timed_out: bool = False

    def outcome_code(self) -> str:
        if self.fate is None:
            return "unsent"
        return "timed_out" if self.timed_out else "lost"


@dataclass(frozen=True)
class Settlement:
    """A provider reply, a stock count or no outcome for a call that was never sent."""

    id: AssignmentId
    outcome: ProviderReply | int | None = None
    # None if the job comes back as it was.
    fate: int | None = None
    disposition: str | None = None

    def outcome_code(self) -> str:
        if self.disposition:
            return self.disposition
        if self.outcome is None:
            return "unsent"
        if isinstance(self.outcome, int):
            return "sample_failed" if self.outcome < 0 else "result"
        return ("refusal", "result", "unknown", "no_answer")[self.outcome.success]


class Question(NamedTuple):
    fn: str
    args: str


type WorkerEvent = Slot | Greeting | Completion | Lost | Settlement


def source_change(
    diff: int, channel: str, source: str, key: str | None, payload: str, label: str | None, n: int | None, p: int | None
) -> Change:
    # A null key blocks the entire source, including keys absent from the snapshot.
    if key is None:
        return "blocked_sources", Update(source, (), diff)
    match channel:
        case "rows":
            value = payload
        case "members" if n is not None and p is not None:
            value = (payload, n, p)
        case "facts" if label is not None and n is not None:
            value = (fact(source, label, key), n)
        case "labels" if label is not None:
            value = (label, payload)
        case "builds":
            value = payload
        case "active" if n is not None:
            value = n
        case "retries" | "active":
            value = ()
        case "by_hand" if n is not None and p is not None:
            # providers.finding checks these before they reach the dataflow.
            value = (n, payload, p)
        case "written" if n is not None:
            # recovery.py finds the action of this operation, and makes a row of by_hand.
            return channel, Update(source, (n, payload), diff)
        case _:
            raise ValueError(f"invalid source event for {channel!r}")
    return channel, Update((source, key), value, diff)


def worker(slot: Slot, prefix: str) -> Change:
    """The ID of each operation that this worker carries out begins with the prefix."""
    return "workers", Update(slot.number, (slot.build, slot.process, prefix), 1 if slot.open else -1)


def outcome(event: Completion | Lost | Settlement) -> Iterator[Change]:
    """How a job ended. These rows count only at the time of the cut that takes the event."""
    match event:
        case Lost(key, fate, reason):
            yield "lost", Update(key, (int(fate is not None), reason))
            if fate is not None:
                yield "fates", Update(key, fate)
        case Completion(key):
            yield "fates", Update(key, ANSWERED)
        case Settlement(key, result, fate):
            if fate is not None:
                yield "fates", Update(key, fate)
            yield "service_done", Update(key)
            if isinstance(result, int):
                yield "reports", Update(key, result)
            elif result is not None:
                yield "settlements", Update(key, result)


def changes(event: Completion | Lost | Settlement, ticket: int, epoch: int) -> Iterator[Change]:
    if isinstance(event, Completion):
        yield from pulse("finish", event.id, (ticket, event.count), epoch)
    for name, row in outcome(event):
        yield from pulse(name, row.key, row.value, epoch)


class Review(NamedTuple):
    source: str
    accept: str
    request: str


class NodeInput(NamedTuple):
    result: str
    deadline: int
    gap: int
    failure: str = ""
    # One more than the position of the required read that found no row, or 0.
    missing: int = 0


class StepAnswer(NamedTuple):
    sealed: Literal[0, 1]
    value: str


class RowAnswer(NamedTuple):
    blocked: Literal[0, 1]
    value: str


class WaitGroup(NamedTuple):
    first: int
    size: int


class UseSite(NamedTuple):
    position: int
    declaration: int
    operation: str
    status: int
    receipt: str


class ReadInput(NamedTuple):
    position: int
    source: str
    key: str
    value: str
    blocked: int


class StockInput(NamedTuple):
    """A sampled pool that one allocation takes from, and the provider resource that uses it."""

    resource: str
    target: str
    pool: str
    key: str
    provider: str


class Reference(NamedTuple):
    child: Question
    result: str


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


class RuleInput(NamedTuple):
    resource: str
    kind: int
    target: str
    policy: Compiled

    @classmethod
    def of(cls, resource: str, kind: int, target: str, policy: Compiled):
        return cls(resource, kind, target, policy._replace(terms=Items(policy.terms)))
