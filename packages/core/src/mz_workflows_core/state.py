"""What the core remembers about each call on the stack, and about the question it has open."""

from dataclasses import dataclass, field

from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_core.tools import Scope

MEMO = 128


def remember[K, V](cache: dict[K, V], key: K, value: V):
    """Keep a bounded number of answers. The oldest goes first, and asking for it again is only slower."""
    if len(cache) >= MEMO:
        del cache[next(iter(cache))]
    cache[key] = value


@dataclass(frozen=True)
class Read:
    source: str
    key: str


@dataclass(frozen=True)
class Call:
    fn: str
    args: str
    freeze: bool


@dataclass(frozen=True)
class Group:
    """The handles of one wait, and each distinct answer that they still need."""

    handles: tuple[int, ...]
    declarations: tuple[int, ...]
    questions: tuple[tuple[str, str], ...]
    # Whether the tool ends with the answers.
    leaves: bool = False


type Question = Read | Call | Group


@dataclass
class Handle:
    """A declaration by its ordinal, or an observation by its name and arguments."""

    declaration: int = 0
    question: tuple[str, str] | None = None
    answer: pb.Answer | None = None
    # Whether a wait has told the call about the answer.
    seen: bool = False


@dataclass
class Frame:
    """One running call. Its handles and remembered answers go away when it ends."""

    id: int
    fn: Function
    args: str
    # How the caller asked, and the reference it repeats. The assigned call has neither.
    asked: Call | None = None
    reference: pb.Reference | None = None
    reads: dict[tuple[str, str], pb.Values] = field(default_factory=dict)
    calls: dict[tuple[str, str], tuple[pb.Reference, str]] = field(default_factory=dict)
    handles: dict[int, Handle] = field(default_factory=dict)
    # How the call ends if it cannot go on. A timer, a step or a pause replaces this.
    end: pb.End = field(default_factory=lambda: pb.End(suspended=True))
    # Whether the call has to stop. It can then only be suspended, so nothing replaces the reason in `end`.
    stopped: bool = False
    # Whether the call has seen an unknown outcome. Only then can it pause.
    doubted: bool = False
    # The tool that is running, if the call is a step of an agent.
    scope: Scope | None = None

    @property
    def grants(self) -> Function:
        """The declarations that count now. A running tool has only its own."""
        return self.fn if self.scope is None else self.scope.grants
