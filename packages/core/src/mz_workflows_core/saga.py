"""Decide whether a saga goes on, goes back or waits. A binding reports the outcome of each action.

    saga = Saga()
    saga.committed("charge", 2, Answer(result=..., acquired=True))  Proceed()
    saga.committed("send", 4, Answer(refusal="closed"))             Reverse(action="charge", handle=2)
    saga.reversed(Answer(result="null"))                            Compensated("send", "closed")

Handles are the numbers that the invocation gave out. Once the saga does not proceed, its body cannot
commit anything more, and what the body returns does not count.
"""

from dataclasses import dataclass

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError


@dataclass(frozen=True)
class Proceed:
    """The body goes on. If it has returned, the saga has succeeded."""


@dataclass(frozen=True)
class Reverse:
    """Compensate the commit with this handle and report the outcome."""

    action: str
    handle: int


@dataclass(frozen=True)
class Pause:
    """Neither the next step nor an inverse is safe until somebody settles this outcome."""

    reason: str


@dataclass(frozen=True)
class Compensated:
    """An action was refused, and everything before it is reversed."""

    failed_action: str
    reason: str


@dataclass(frozen=True)
class Blocked:
    """An action was refused, and so was a compensation. The commits before that one stay."""

    failed_action: str
    compensation: str
    reason: str


type Next = Proceed | Reverse | Pause | Compensated | Blocked


class Saga:
    """`next` is what to do now. The commands return it too."""

    def __init__(self):
        self.next: Next = Proceed()
        # What this saga obtained itself, the latest last.
        self.earned: list[Reverse] = []
        # The result once everything earned is reversed.
        self.failure: Compensated | None = None

    def committed(self, action: str, handle: int, answer: pb.Answer) -> Next:
        """Take the outcome of a commit that the body asked for."""
        if not isinstance(self.next, Proceed):
            raise ProtocolError("the saga has stopped")
        match answer.WhichOneof("terminal"):
            case "result":
                # Another workflow owns a commit that this one did not acquire.
                if answer.acquired:
                    self.earned.append(Reverse(action, handle))
            case "refusal":
                self.failure = Compensated(action, answer.refusal)
                self.next = self._back(self.failure)
            case "unknown":
                self.next = Pause(answer.unknown)
            case _:
                raise ProtocolError("the commit has no outcome yet")
        return self.next

    def reversed(self, answer: pb.Answer) -> Next:
        """Take the outcome of the compensation in `next`."""
        if self.failure is None or not isinstance(self.next, Reverse):
            raise ProtocolError("nothing is being reversed")
        match answer.WhichOneof("terminal"):
            case "result":
                self.next = self._back(self.failure)
            case "refusal":
                self.next = Blocked(self.failure.failed_action, self.next.action, answer.refusal)
            case "unknown":
                self.next = Pause(answer.unknown)
            case _:
                raise ProtocolError("the compensation has no outcome yet")
        return self.next

    def _back(self, failure: Compensated) -> Next:
        return self.earned.pop() if self.earned else failure
