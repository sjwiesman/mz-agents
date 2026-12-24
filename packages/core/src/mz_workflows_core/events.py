"""What the core tells a binding to do next. Every field is plain data."""

from dataclasses import dataclass

from mz_workflows_core.tools import Effect


@dataclass(frozen=True)
class Enter:
    """Run this function on these arguments. The command that ends the call returns the caller's event."""

    call: int
    fn: str
    args: str


@dataclass(frozen=True)
class Row:
    """The answer to a read. A missing row has no payload, and JSON null is a payload."""

    payload: str | None


@dataclass(frozen=True)
class Returned:
    """The answer of a compute."""

    value: str


@dataclass(frozen=True)
class Answered:
    """One receipt or observation for each handle, in the order of the handles."""

    results: tuple[str, ...]


@dataclass(frozen=True)
class Refused:
    """The first handle without a result was refused. All of them have answers."""

    reason: str
    observation: bool


@dataclass(frozen=True)
class Unknown:
    """Nobody knows whether the action of the first handle without a result happened."""

    reason: str


@dataclass(frozen=True)
class Left:
    """The tool is over, and everything that the run has asked for has an outcome.

    unknown and refusal are the first outcomes of their kind that the tool never looked at.
    """

    effects: dict[str, Effect]
    unknown: str | None = None
    refusal: str | None = None


@dataclass(frozen=True)
class Blocked:
    """The call cannot go on in this invocation. Unwind its code and suspend it. The core refuses anything else."""


@dataclass(frozen=True)
class Finished:
    """The assigned call has ended after this many facts."""

    count: int


type Event = Enter | Row | Returned | Answered | Refused | Unknown | Left | Blocked | Finished
