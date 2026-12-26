"""Programs that tests run in place of the installed one.

The direct program takes prevalidated ticket rows below the worker intake. The general resolver keeps
winning values as well as versions. The guards run the installed resolver by itself.
"""

from pathlib import Path
from typing import NamedTuple

from mz_workflows_runtime.codec import NONE, Tagged
from mz_workflows_runtime.inputs import DeclarationInput, Invocation, Variant
from mz_workflows_runtime.programs import DEFINITIONS, PARTS, source

ROOT = Path(__file__).parent
GENERAL = source("types") + (ROOT / "general.ddp").read_text()
GUARDS = source("types") + (ROOT / "guards.ddp").read_text() + source("program/resolver")
GUARD_INPUTS = ("checks", "edits", "replies")

INPUTS = (
    "actions",
    "authorize",
    "bindings",
    "blocked_sources",
    "branches",
    "by_hand",
    "calls",
    "compensations",
    "constants",
    "decision_rules",
    "done",
    "evidence",
    "facts",
    "final_names",
    "final_reads",
    "intents",
    "inverses",
    "labels",
    "local_handles",
    "local_names",
    "lookups",
    "members",
    "nonce",
    "observables",
    "pages",
    "pools",
    "proposals",
    "receipt_uses",
    "references",
    "replies",
    "reports",
    "results",
    "returns",
    "rows",
    "rules",
    "sagas",
    "sample_sources",
    "settlements",
    "slots",
    "step_requests",
    "stock",
    "tracked",
)


class Evidence(Variant):
    APPLIED, DISPUTED, OBSERVED = range(3)


class Task(Variant):
    """What a job is about. A call has its resource and owner, and an evaluation has its invocation."""

    DELIVER, RUN = range(2)


class HoldBefore(Variant):
    NO_HOLD, HAD_HOLD = range(2)


class Context(Variant):
    CREATING, HOLDING, SAMPLING, INQUIRING = range(4)


class Job(Variant):
    SERVICE, EVALUATE = range(2)


class Expectation(Variant):
    DECLARED, WAITING, CONSUMED = range(3)


class WireIntent(NamedTuple):
    """A request as intake passes it on. Only the direct program reads one from outside."""

    position: int
    resource: str
    request: DeclarationInput
    expectation: Tagged = Expectation.DECLARED()


class Proposal(NamedTuple):
    """A decision as intake passes it on. Its review already has the driver row."""

    id: str
    pin: int
    size: int
    shortage: Tagged = NONE  # a Shortage
    review: Tagged = NONE  # a Review


def service(resource: str, owner: tuple[str, str]):
    """How the direct program shows a call that got a worker."""
    return Job.SERVICE(resource), Task.DELIVER((resource, owner))


def evaluation(owner: tuple[str, str], row: str):
    """How it shows a workflow that got one."""
    return Job.EVALUATE(owner), Task.RUN(Invocation.RUN_WORKFLOW(row))


def program(workers: int):
    core = (f"program/{name}" for name in PARTS if name not in ("intake", "validation", "dispatch"))
    adapter = (ROOT / "direct.ddp").read_text()
    return (source(*DEFINITIONS, *core) + "\n" + adapter).replace("limit WORKERS,", f"limit {workers},")
