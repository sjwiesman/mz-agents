"""Encode signed source rows and worker events in DDP declaration order."""

import asyncio
from dataclasses import dataclass, field
from typing import Any, Literal, NamedTuple, Self
from uuid import uuid4

from .codec import Change, Items, OneOf, Tagged, Update, Variant, checked, option
from .identities import ACCOUNT, RULE_FACT
from .rules import Compiled
from .server import pulse


class Handle(Variant):
    ROOT_HANDLE, CHILD_HANDLE = range(2)


class Question(Variant):
    """What a saved answer belongs to. A root has no arguments, because its driver row can change."""

    ROOT, HELPER = range(2)


class Invocation(Variant):
    """What a worker runs. A workflow gets its current driver row."""

    RUN_WORKFLOW, RUN_HELPER = range(2)


class CallEnd(Variant):
    RETURNED, DECIDED, STOPPED, TIMER, WORK_LIMIT, FREEZE, PAUSE = range(7)


class UseResult(Variant):
    UNANSWERED, ACQUIRED, OBTAINED, DECLINED, IN_DOUBT = range(5)


class Outcome(Variant):
    """How a request ended. UNKNOWN may have happened. The payload is the result or a reason."""

    SUCCESS, REFUSAL, UNFIT, UNKNOWN = range(4)


class Operation(Variant):
    """What an operation does to its resource. Workers declare the first three.

    Undo appears in application history as a maintain operation with no target. Stock samples and
    lookups never enter that history.
    """

    OBSERVE, MAINTAIN, COMMIT, PROMOTE, UNDO, SAMPLE, LOOKUP = range(7)


class Audience(Variant):
    """Who can read a receipt. A private one belongs to an owner."""

    SHARED, PRIVATE = range(2)


class CountResult(Variant):
    """What a stock sample found. A failed one says nothing about the stock, and a count of zero is reliable."""

    FAILED_COUNT, COUNTED = range(2)


class ReceiptKey(NamedTuple):
    resource: str
    target: str
    kind: Tagged  # an Operation
    audience: Tagged


class ObservationResult(Variant):
    NO_ANSWER, ANSWERED = range(2)


class ReadResult(Variant):
    PRESENT, MISSING, BLOCKED = range(3)


class FaultSite(Variant):
    WHOLE_REPLY, AT_FACT, IN_CALL, AT_POSITION = range(4)


class Reason(Variant):
    """Why validation rejected a reply. functions/validation.ddp groups these by the check that finds them."""

    DUPLICATE_FINISH = 0
    SHARED_TICKET = 1
    DUPLICATE_FACT = 2
    WRONG_FACT_COUNT = 3
    FACT_OUT_OF_RANGE = 4
    MISSING_END = 5
    WRONG_ROOT = 6
    UNKNOWN_CALL = 7
    UNFINISHED_CALL = 8
    UNATTACHED_CALL = 9
    CONFLICTING_ANSWERS = 10
    WRONG_GROUP_SIZE = 11
    MISPLACED_MEMBER = 12
    REPEATED_MEMBER = 13
    WORK_AFTER_WAIT = 14
    PARTIAL_ANSWER = 15
    NEEDLESS_HIDING = 16
    UNPAIRED_ACTION = 17
    UNEARNED_REVERSAL = 18
    ACTION_AFTER_REFUSAL = 19
    WRONG_REVERSAL_ORDER = 20
    SKIPPED_REVERSAL = 21
    REVERSAL_AFTER_REFUSAL = 22
    MISSING_REVERSAL = 23
    REPEATED_RESOURCE = 24
    UNKNOWN_DECLARATION = 25
    EARLY_USE = 26
    REPEATED_WAIT = 27
    WORK_AFTER_STOP = 28
    UNEXPLAINED_STOP = 29
    SEVERAL_STOPS = 30
    UNREPORTED_STOP = 31
    INVALID_TIMER = 32
    FREEZE_WITHOUT_CALL = 33
    PAUSE_WITHOUT_DOUBT = 34
    UNKNOWN_READ = 35


class ValidationError(NamedTuple):
    reason: Tagged
    site: Tagged


HANDLE = OneOf(((), str))
OUTCOME = OneOf((str,) * len(Outcome))
OPERATION = OneOf(((),) * len(Operation))
VALIDATION_ERROR = (OneOf(((),) * len(Reason)), OneOf(((), int, HANDLE, (HANDLE, int))))


class AssignmentId(NamedTuple):
    slot: int
    epoch: int


# The owner, and either the driver row or a helper with its arguments.
EVALUATION = ((str, str), OneOf((str, (str, str))))


@dataclass(frozen=True)
class Evaluation:
    """One run, as the worker sees it. A workflow has the name in its owner and its driver row as arguments."""

    id: AssignmentId
    owner: tuple[str, str]
    fn: str
    args: str

    @classmethod
    def assigned(cls, key: AssignmentId, value: Any) -> Self:
        owner, invocation = checked(EVALUATION, value)
        if Invocation.of(invocation) is Invocation.RUN_WORKFLOW:
            return cls(key, owner, owner[0], invocation.payload)
        return cls(key, owner, *invocation.payload)


@dataclass(frozen=True)
class Service:
    id: AssignmentId


class Command(NamedTuple):
    """One authorized operation. Every field after the key is an option."""

    operation: str
    owner: tuple[str, str]
    kind: Tagged  # an Operation
    name: str
    key: str
    target: Tagged  # an undo has none
    previous: Tagged  # the target of the hold to change or remove
    receipt: Tagged  # the receipt of that hold
    disputed: Tagged  # the operation that a lookup asks about
    limit: Tagged  # the usage a provider may report, if the call made an estimate


COMMAND = (
    str,
    (str, str),
    OPERATION,
    str,
    str,
    option(str),
    option(str),
    option(str),
    option(str),
    option(int),
)


@dataclass
class Slot:
    number: int
    jobs: asyncio.Queue[Evaluation | Service] = field(default_factory=asyncio.Queue)
    delivery: asyncio.Queue[Command | str] = field(default_factory=lambda: asyncio.Queue(1))
    epoch: int | None = None
    closed: bool = False


@dataclass
class Authorize:
    id: AssignmentId


@dataclass
class Stage:
    rows: list[Change]


@dataclass
class Completion:
    id: AssignmentId
    count: int


class ProviderReply(NamedTuple):
    outcome: Tagged  # an Outcome
    usage: Tagged  # what the provider reported, if anything


@dataclass
class Settlement:
    """A provider reply, a stock count or no outcome for a skipped delivery."""

    id: AssignmentId
    outcome: ProviderReply | Tagged | None = None  # a stock count is a CountResult


type WorkerEvent = Slot | Authorize | Completion | Settlement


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
            value = (label, n)
        case "labels" if label is not None:
            value = (label, payload)
        case "by_hand" if n is not None and p is not None:
            # providers.finding checks these before they reach the dataflow.
            value = (n, payload, p)
        case _:
            raise ValueError(f"invalid source event for {channel!r}")
    return channel, Update((source, key), value, diff)


def changes(event: WorkerEvent, ticket: int, epoch: int):
    match event:
        case Slot(number):
            yield "slots", Update(number)
        case Authorize(key):
            yield from pulse("authorize", key, uuid4().hex, epoch)
        case Completion(key, count):
            yield from pulse("finish", key, (ticket, count), epoch)
        case Settlement(key, outcome):
            yield from pulse("service_done", key, (), epoch)
            if isinstance(outcome, Tagged):
                yield from pulse("reports", key, outcome, epoch)
            elif outcome is not None:
                yield from pulse("settlements", key, outcome, epoch)


class Shortage(NamedTuple):
    """What a decision binds if a rule refuses it, or once its optional deadline comes."""

    answer: str
    deadline: Tagged


class ReviewTerms(NamedTuple):
    """The review that a worker asked for: the source of the vote, the label that accepts and an optional timeout."""

    source: str
    accept: str
    timeout: Tagged


class Review(NamedTuple):
    """The same terms with the driver row that the reviewer sees."""

    source: str
    accept: str
    request: str
    timeout: Tagged


class ResolutionEvidence(Variant):
    """How a review ended. A vote has its JSON row, whichever label it selected."""

    VOTED, EXPIRED = range(2)


class DecisionState(Variant):
    """A pending decision has its review. A resolved one also has the evidence."""

    DIRECT, PENDING, RESOLVED = range(3)


class Decision(NamedTuple):
    id: str
    start: int
    owner: tuple[str, str]
    value: str
    state: Tagged
    end: int


REVIEW = (str, str, str, option(int))
EVIDENCE = OneOf((str, ()))
DECISION = (str, int, (str, str), str, OneOf(((), REVIEW, (REVIEW, EVIDENCE))), int)


class EndSite(NamedTuple):
    question: Tagged
    end: Tagged  # a CallEnd
    size: int


class DecisionSite(NamedTuple):
    """The terms of a decision. The worker can leave out the shortage, the review or both."""

    id: str
    size: int
    shortage: Tagged  # a Shortage
    review: Tagged  # ReviewTerms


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
    result: Tagged  # a UseResult


class Read(NamedTuple):
    position: int
    source: str
    key: str
    result: Tagged  # a ReadResult


class StockInput(NamedTuple):
    """A sampled pool that one allocation takes from, and the provider resource that uses it."""

    resource: str
    target: str
    pool: str
    key: str
    provider: str


class WaitReason(Variant):
    """Why a request is still waiting. waiting.ddp explains the reasons."""

    SHORT_BALANCE, UNMET_FIELD, MISSING_NUMBER, NO_WORKER, IMPOSSIBLE = range(5)


class WaitBalance(NamedTuple):
    """The balance that stops a request, and what the request would take from it. That is 0 if it only reads."""

    account: Tagged  # an Account
    needs: int


class ActionName(NamedTuple):
    name: str
    key: str


class WaitingRequest(NamedTuple):
    owner: tuple[str, str]
    action: Tagged  # an ActionName. A decision has none
    place: Tagged  # a call without rules is not in line


# The lasting name of a request with one reason, and whose request it is.
WAITING = (str, OneOf(((ACCOUNT, int), RULE_FACT, RULE_FACT, (), ())))
WAITING_REQUEST = ((str, str), option((str, str)), option(int))


class PoolBinding(NamedTuple):
    """The field of a view that gives a pool its limit or price. A row of the view supplies the key of both."""

    measure: Literal["limit", "price"]
    pool: str
    field: str


class Reference(NamedTuple):
    child: Tagged  # a Question
    result: str


class DeclarationInput(NamedTuple):
    kind: Tagged  # an Operation
    name: str
    key: str
    target: str
    promote_after: Tagged  # the age in milliseconds at which a hold becomes permanent


class DeclarationSite(NamedTuple):
    position: int
    resource: str
    request: DeclarationInput


class ObservationSite(NamedTuple):
    position: int
    resource: str
    request: DeclarationInput
    result: Tagged  # an ObservationResult


class RuleInput(NamedTuple):
    resource: str
    kind: Tagged  # an Operation
    target: str
    policy: Compiled

    @classmethod
    def of(cls, resource: str, kind: Operation, target: str, policy: Compiled):
        return cls(resource, kind(), target, policy._replace(terms=Items(policy.terms)))
