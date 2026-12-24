"""Plan which calls make up a loop. A binding makes each call and passes back where it ended.

    walk = Walk("0", "8")               the whole loop, from step 0 until a step stops it
    walk.next                           Step(position=0, state="0", inputs="8")
    walk.resume(Reached(False, 1, "3")) Step(position=1, state="3", inputs="8")
    walk.resume(Reached(False, 2, "5")) Range(first=2, width=2, state="5", inputs="8")
    walk.resume(Reached(True, 3, "9"))  Reached(stopped=True, position=3, state="9")

Each part of a whole loop is as wide as everything before it, so the caller of a long loop makes few
calls. A range is a walk over its two halves. State and inputs are text that only the steps read.
"""

from dataclasses import dataclass
from typing import NamedTuple

from mz_workflows_contracts.protocol.session import ProtocolError


class Reached(NamedTuple):
    """Whether the loop stopped, the next position and the state there. Steps and ranges return this."""

    stopped: bool
    position: int
    state: str


@dataclass(frozen=True)
class Step:
    """Run the body once."""

    position: int
    state: str
    inputs: str


@dataclass(frozen=True)
class Range:
    """Run a stretch of steps. Its width is a power of two above one."""

    first: int
    width: int
    state: str
    inputs: str


type Next = Step | Range | Reached


def range_name(step: str) -> str:
    """The function that runs the ranges of a step."""
    return f"{step}$range"


def after(position: int, stopped: bool, state: str) -> Reached:
    """What a step at this position returns."""
    return Reached(stopped, position + 1, state)


class Walk:
    """The parts of a whole loop, or of one range if there is a width. `next` is what to do now."""

    def __init__(self, state: str, inputs: str, first: int = 0, width: int | None = None):
        if width is not None and (width < 2 or width & (width - 1)):
            raise ProtocolError("the width of a range is a power of two above one")
        self.inputs = inputs
        self.half = None if width is None else width // 2
        self.end = None if width is None else first + width
        self.next: Next = self._part(first, state)

    def resume(self, reached: Reached) -> Next:
        """Go on from where the part in `next` ended."""
        match self.next:
            case Step(position=first):
                end = first + 1
            case Range(first=first, width=width):
                end = first + width
            case _:
                raise ProtocolError("the loop has ended")
        if not first < reached.position <= end or not (reached.stopped or reached.position == end):
            raise ProtocolError("a part of a loop ended at the wrong position")
        done = reached.stopped or reached.position == self.end
        self.next = reached if done else self._part(reached.position, reached.state)
        return self.next

    def _part(self, first: int, state: str) -> Step | Range:
        width = self.half or max(first, 1)
        return Step(first, state, self.inputs) if width == 1 else Range(first, width, state, self.inputs)
