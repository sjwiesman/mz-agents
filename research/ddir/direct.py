"""Exercise operators below the worker intake with prevalidated ticket rows."""

from pathlib import Path

from mz_workflows.runtime.programs import DEFINITIONS, PARTS, source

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
    "ranges",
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


def program(workers: int):
    core = (f"program/{name}" for name in PARTS if name not in ("intake", "validation", "dispatch"))
    adapter = Path(__file__).with_suffix(".ddp").read_text()
    return (source(*DEFINITIONS, *core) + "\n" + adapter).replace("limit WORKERS,", f"limit {workers},")
