"""Programs that tests run in place of the installed one.

The direct program takes prevalidated ticket rows below the worker intake. The general resolver keeps
winning values as well as versions. The guards run the installed resolver by itself.
"""

from pathlib import Path

from mz_workflows_runtime.codec import Change, Update
from mz_workflows_runtime.programs import DEFINITIONS, PARTS, source

ROOT = Path(__file__).parent
GENERAL = source("types") + (ROOT / "general.ddp").read_text()
GUARDS = source("types") + (ROOT / "guards.ddp").read_text() + source("program/resolver")
GUARD_INPUTS = ("checks", "edits", "replies")

INPUTS = (
    "activated",
    "alone",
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
    "resends",
    "resting",
    "resting_calls",
    "results",
    "retries_new",
    "returns",
    "revived",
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


PROGRAM = "\n".join(
    (
        source(
            *DEFINITIONS,
            *(
                f"program/{name}"
                for name in PARTS
                if name not in ("builds", "blame", "intake", "failures", "validation", "dispatch")
            ),
        ),
        (ROOT / "direct.ddp").read_text(),
    )
)


def serving(*functions: str) -> list[Change]:
    """One worker of the only build, which has these functions. The registration of a real build says the same."""
    return [
        ("active", Update((), "v1")),
        ("workers", Update(1, ("v1", 1))),
        *(("rows", Update(("@code", fn), "v1")) for fn in functions),
    ]
