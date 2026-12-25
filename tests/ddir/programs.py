"""Programs that tests run in place of the installed one.

The direct program takes prevalidated ticket rows below the worker intake. The general resolver keeps
winning values as well as versions. The guards run the installed resolver by itself.
"""

from pathlib import Path
from typing import NamedTuple

from mz_workflows_runtime.codec import Tagged
from mz_workflows_runtime.inputs import DeclarationInput, Invocation, Variant
from mz_workflows_runtime.programs import DEFINITIONS, PARTS, source

ROOT = Path(__file__).parent
GENERAL = source("types") + (ROOT / "general.ddp").read_text()
GUARDS = source("types") + (ROOT / "guards.ddp").read_text() + source("program/resolver")
GUARD_INPUTS = ("checks", "edits", "replies")

INPUTS = (
    "authorize",
    "bindings",
    "blocked_sources",
    "branches",
    "by_hand",
    "calls",
    "capabilities",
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
    APPLIED, OBSERVED = range(2)


class Expectation(Variant):
    DECLARED, WAITING, CONSUMED = range(3)


class WireIntent(NamedTuple):
    """A request as intake passes it on. Only the direct program reads one from outside."""

    position: int
    resource: str
    request: DeclarationInput
    expectation: Tagged = Expectation.DECLARED()


def service(resource: str):
    """How the direct program shows a call that got a worker, where an evaluation has its owner and invocation."""
    return ("", resource), Invocation.RUN_HELPER(("", resource))


def program(workers: int):
    core = (f"program/{name}" for name in PARTS if name not in ("intake", "validation", "dispatch"))
    adapter = (ROOT / "direct.ddp").read_text()
    return (source(*DEFINITIONS, *core) + "\n" + adapter).replace("limit WORKERS,", f"limit {workers},")
