"""Exercise operators below the worker intake with prevalidated ticket rows."""

from pathlib import Path

from mz_workflows.runtime.engine import PARTS
from mz_workflows.runtime.server import ROOT

INPUTS = (
    "authorize",
    "bindings",
    "blocked_sources",
    "branches",
    "budget_policy",
    "calls",
    "capabilities",
    "capacities",
    "compensations",
    "costs",
    "done",
    "evidence",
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
    "sagas",
    "sample_sources",
    "settlements",
    "slots",
    "step_requests",
    "tracked",
)


def program(workers: int):
    parts = [(ROOT / f"{part}.ddp").read_text() for part in PARTS if part not in ("intake", "validation", "dispatch")]
    parts.append(Path(__file__).with_suffix(".ddp").read_text())
    return "\n".join(parts).replace("limit WORKERS,", f"limit {workers},")
