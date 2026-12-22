"""Exercise operators below the worker intake with prevalidated ticket rows."""

from pathlib import Path

from mz_workflows.runtime.programs import DEFINITIONS, PARTS, source

INPUTS = (
    "authorize",
    "bindings",
    "blocked_sources",
    "branches",
    "calls",
    "capabilities",
    "capacities",
    "compensations",
    "constants",
    "done",
    "evidence",
    "facts",
    "final_names",
    "final_reads",
    "intents",
    "inverses",
    "labels",
    "legs",
    "limits",
    "local_handles",
    "local_names",
    "members",
    "nonce",
    "pages",
    "proposals",
    "quotes",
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
    "tracked",
)


def program(workers: int):
    core = (f"program/{name}" for name in PARTS if name not in ("intake", "validation", "dispatch"))
    adapter = Path(__file__).with_suffix(".ddp").read_text()
    return (source(*DEFINITIONS, *core) + "\n" + adapter).replace("limit WORKERS,", f"limit {workers},")
