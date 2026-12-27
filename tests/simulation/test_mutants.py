"""Break the runtime on purpose, and see that a property notices.

A property that no defect can break proves nothing. Each case names the defect, the schedule and what breaks.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any
from unittest.mock import patch

import pytest

from mz_workflows_runtime import engine, listener
from mz_workflows_runtime.inputs import DONE, NOTHING, OBSERVE, REFUSED, SAMPLE, ProviderReply, Slot
from mz_workflows_runtime.providers import request, silence

from .generate import PATHS, order, price
from .run import run
from .schedule import Fault, Mood, Schedule, Worker


def program(*changes: tuple[str, str]):
    """Change the dataflow. Each piece of text must occur exactly once."""

    def broken(workers: int) -> str:
        text = engine.program(workers)
        for old, new in changes:
            assert text.count(old) == 1, old
            text = text.replace(old, new)
        return text

    return patch.object(listener, "program", broken)


def silent(success: int):
    """Another reading of a call that has no answer."""

    def broken(command, reason):
        if command.kind in (OBSERVE, SAMPLE):
            return silence(command, reason)
        return ProviderReply(success, '"nobody knows"' if success == DONE else reason, -1)

    return patch.object(engine, "silence", broken)


def queued(keep: Callable[[Any], bool]):
    """Forget some of the events that the engine should tell the dataflow about."""
    real = engine.Engine.queue

    async def broken(self, event):
        if keep(event):
            await real(self, event)

    return patch.object(engine.Engine, "queue", broken)


async def stop(self, worker, reason):
    raise RuntimeError(reason)


def anew(deployed, id, command):
    """Send a repeat as if it were another operation."""
    frame = request(deployed, id, command)
    if frame.HasField("act"):
        frame.act.operation = command.operation
    return frame


@dataclass(frozen=True)
class Mutant:
    defect: Any
    schedule: Schedule
    breaks: str
    # A healthy runtime is done by then. The unit is a virtual millisecond.
    patience: int = 20_000


def once(path: str, *faults: Fault, **changes) -> Schedule:
    return replace(Schedule(PATHS[path], faults=faults), **changes)


ACTED = Fault(0, "acted", 1, "kill")
FIRST_REPLY = Fault(0, "send", 2, "kill")
POISON = Schedule((price(-2), order("x", "price")), clerk=0)
UNDO = Schedule(PATHS["hold"], moods=(Mood("undo reserve", "x", "refuse"),))
# The first letter is lost. A person sees that, and writes it down just after the next one has left.
HASTY = Schedule(
    PATHS["mail"][:1],
    workers=(Worker(), Worker()),
    slots=2,
    moods=(Mood("mail", "x", "hang", 1),),
    jitter=0,
    clerk=1006,
    calm=3000,
    tick=20,
)

MUTANTS = {
    "send a lost action again": Mutant(silent(NOTHING), once("ship", ACTED), "one effect"),
    "take a lost action for refused": Mutant(silent(REFUSED), once("ship", ACTED), "no silent call"),
    "forget that a slot has closed": Mutant(
        queued(lambda event: not (isinstance(event, Slot) and not event.open)),
        once("price", FIRST_REPLY),
        "progress",
        3_000,
    ),
    "forget a lost run": Mutant(
        queued(lambda event: not isinstance(event, engine.Lost)), once("price", FIRST_REPLY), "progress"
    ),
    "let the error of one worker out": Mutant(
        patch.object(engine.Engine, "expel", stop), once("price", Fault(0, "send", 2, "garbage")), "contained"
    ),
    "never give up a row that kills workers": Mutant(
        program(("(s.losses, 3) ge) | map((o, _)", "0) | map((o, _)")), POISON, "progress"
    ),
    "give up without a word": Mutant(
        program(("raised_failures + lost_failures", "raised_failures")), POISON, "progress"
    ),
    "ignore the person who asks for a retry": Mutant(
        program(
            (
                'let retries = input "retries" : (Owner, ());',
                'let retries = input "retries" : (Owner, ()) | filter((_, _) -> (0, 1) eq);',
            )
        ),
        once("price", moods=(Mood("fulfil", "x", "raise", 1),)),
        "progress",
    ),
    "repeat a letter as a new operation": Mutant(
        patch.object(engine, "request", anew), once("mail", ACTED, clerk=0), "one effect"
    ),
    "believe a person while a repeat is out": Mutant(
        program((" * !under_way(op, _) |-", " |-")), HASTY, "no silent call"
    ),
    "hide a hold that cannot be undone": Mutant(program((" + undo_failures | min", " | min")), UNDO, "balanced"),
    "wait forever for a silent worker": Mutant(
        program(('output "overdue" = leases_now |', 'output "overdue" = leases_now | filter((_, _) -> (0, 1) eq) |')),
        once("price", Fault(0, "send", 2, "stall", 10_000_000), workers=(Worker(), Worker())),
        "progress",
    ),
}


@pytest.mark.parametrize("name", MUTANTS)
def test_a_defect_breaks_a_property(name):
    mutant = MUTANTS[name]
    with patch("tests.simulation.run.PATIENCE", mutant.patience):
        assert not run(mutant.schedule).broken
    with mutant.defect, patch("tests.simulation.run.PATIENCE", mutant.patience):
        assert mutant.breaks in run(mutant.schedule).properties
