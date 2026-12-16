"""Experiment-only workflow surface. A replay ends at the first unanswered operation."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field

from mz_workflows.sdk.app import Claim as Demand


class Request(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)
    id: int = Field(gt=0, le=2**63 - 1)
    priority: int = Field(ge=0, le=2**63 - 1)
    valid_until: int = Field(ge=0, le=2**63 - 1)

    def freeze(self, prices: dict[str, int]) -> Self:
        return self


@dataclass(frozen=True)
class Interval:
    dock: str
    start: int
    end: int

    def __post_init__(self):
        if (
            not self.dock
            or type(self.start) is not int
            or type(self.end) is not int
            or not 0 <= self.start < self.end < 2**63
        ):
            raise ValueError("expected a dock and a nonempty half-open interval")


type Claim = Interval | Demand


@dataclass(frozen=True)
class Wait:
    until: int


@dataclass(frozen=True)
class Granted:
    request: Any
    generation: int
    prices: tuple[tuple[str, int], ...]
    expired: Literal[False] = field(default=False, init=False)


@dataclass(frozen=True)
class Expired:
    expired: Literal[True] = field(default=True, init=False)


class Execution(BaseModel):
    """The provider confirms the complete request or definitively refuses it."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid")
    id: int
    rejected: bool


class Receipt(BaseModel):
    id: int
    status: str
    price: int | None = None


class Phase(IntEnum):
    WAITING = 0
    HELD = 1
    SENT = 2
    FILLED = 3
    REFUSED = 4
    BOOKED = 5
    REJECTED = 6
    TIMEOUT = 7
    CANCELED = 8
    EXPIRED = 9


class Suspend(Exception):
    """Emit a blind request or a dispatch proposal."""


@dataclass(frozen=True)
class Finish:
    value: Receipt
    requires: Granted | None


type Provider = Callable[[Any], Awaitable[Execution]]


@dataclass(frozen=True)
class Workflow:
    over: type[Request]
    claims: Callable[[Any], tuple[Claim, ...]]
    action: Provider | None
    body: Callable[..., Awaitable[Finish]]


def workflow(*, over: type[Request], admission: Callable[[Any], tuple[Claim, ...]], commit: tuple[Provider, ...] = ()):
    """Register the trusted claim projection and at most one full-or-refused provider."""
    if len(commit) > 1:
        raise ValueError("only one execution per grant")

    def register(body: Callable[..., Awaitable[Finish]]) -> Workflow:
        return Workflow(over, admission, commit[0] if commit else None, body)

    return register


class Ctx:
    def __init__(self, run: Workflow, row: Request, phase: Phase, grant: Granted | None):
        self.run, self.row, self.phase, self.grant = run, row, phase, grant
        self.admitted = False
        self.committed = False

    async def admit(self, *claims: Claim, wait: Wait) -> Granted | Expired:
        if self.admitted or wait.until != self.row.valid_until or claims != self.run.claims(self.row):
            raise ValueError("expected one exact authorized bundle and deadline")
        self.admitted = True
        if self.phase == Phase.WAITING:
            raise Suspend
        if self.phase == Phase.TIMEOUT:
            return Expired()
        if self.grant is None:
            raise ValueError("no grant")
        return self.grant

    async def commit(self, action: Provider, request: Request) -> Execution:
        if (
            not self.admitted
            or self.committed
            or action is not self.run.action
            or self.grant is None
            or request is not self.grant.request
        ):
            raise ValueError("execution must use the granted request")
        self.committed = True
        if self.phase == Phase.HELD:
            raise Suspend
        if self.phase not in (Phase.FILLED, Phase.REFUSED):
            raise ValueError("missing definitive provider result")
        return Execution(id=request.id, rejected=self.phase == Phase.REFUSED)

    def finalize(self, value: Receipt, *, requires: Granted | None = None) -> Finish:
        return Finish(value, requires)


async def replay(run: Workflow, row: Request, phase: Phase, grant: Granted | None) -> tuple[Phase, str]:
    ctx = Ctx(run, row, phase, grant)
    try:
        result = await run.body(ctx, row)
    except Suspend:
        if phase == Phase.WAITING and ctx.admitted and not ctx.committed:
            return phase, ""
        if phase == Phase.HELD and ctx.committed:
            return Phase.SENT, ""
        raise
    if not ctx.admitted or not isinstance(result, Finish) or result.value.id != row.id:
        raise ValueError("must finalize this decision")
    if phase == Phase.TIMEOUT:
        expected = Phase.EXPIRED
    elif phase == Phase.HELD and run.action is None:
        expected = Phase.BOOKED
    elif phase in (Phase.FILLED, Phase.REFUSED) and ctx.committed:
        expected = Phase.REJECTED if phase == Phase.REFUSED else Phase.BOOKED
    else:
        raise ValueError("cannot finalize before execution")
    if (
        result.requires is not (grant if expected == Phase.BOOKED else None)
        or result.value.status != expected.name.lower()
    ):
        raise ValueError("receipt or reservation disagrees with settlement")
    return expected, result.value.model_dump_json()
