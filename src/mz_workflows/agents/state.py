"""What one step of an agent hands to the next, as the types that the artifact describes.

The Rust core reads and changes this state. The SDK only carries it from step to step. The names of the
classes and their fields are part of the artifact. Values of the type Any are plain JSON.
"""

from dataclasses import asdict, dataclass, field
from typing import Any

from mz_workflows.agents.model import Stopped
from mz_workflows_host.planning import Plan, PlanError


@dataclass(frozen=True)
class Limits:
    """When to stop a run.

    Args:
        turns: How often the model is asked. The run then stops with limit.
        calls: How many tool calls it can make. After that the model is told to answer.
        proposals: How many targets it can propose.
        request_bytes: The size of one request as canonical JSON. A larger one stops the run with limit.
    """

    turns: int = 12
    calls: int = 24
    proposals: int = 4
    request_bytes: int = 262_144

    def __post_init__(self):
        try:
            Plan("agent", limits=asdict(self))
        except PlanError as exc:
            raise ValueError(str(exc)) from None


@dataclass
class Call:
    id: str
    tool: str
    arguments: Any


@dataclass
class Result:
    id: str
    tool: str
    content: Any
    error: bool = False


@dataclass
class Reply:
    calls: list[Call] = field(default_factory=list)
    output: Any = None
    stopped: Stopped | None = None
    detail: str = ""
    raw: Any = None


@dataclass
class Exchange:
    reply: Reply
    results: list[Result] = field(default_factory=list)
    note: str = ""


@dataclass(frozen=True)
class Effect:
    """Something the run asked for, and what came of it."""

    kind: str
    target: str
    promote_after_ms: int | None = None
    result: str | None = None
    refusal: str | None = None
    unknown: str | None = None


@dataclass
class Proposed:
    action: str
    target: Any


@dataclass
class State:
    """Two equal states continue in the same way."""

    history: list[Exchange] = field(default_factory=list)
    calls: int = 0
    effects: dict[str, Effect] = field(default_factory=dict)
    proposals: dict[str, Proposed] = field(default_factory=dict)
    output: Any = None
    stopped: Stopped | None = None
    detail: str = ""
