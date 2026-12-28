"""Check what a decision waits for. A worker checks its own proposal, and the runtime checks every worker's."""

from collections.abc import Mapping

from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.application_pb2 import Function, View
from mz_workflows_contracts.protocol.runtime_pb2 import Until
from mz_workflows_contracts.values import alternatives, definitions, only

# The label that the engine selects when a review times out.
EXPIRED = "expired"


def allows_pending(views: Mapping[str, View], fn: Function, pending: Until) -> bool:
    """Only a single final result can wait on a declared view with a text outcome.

    A review that can time out needs a result to release for the label expired.
    """
    return (
        not fn.decision.HasField("page")
        and pending.source in fn.views
        and _has_outcome(views[pending.source])
        and bool(pending.accept.strip())
        and "\0" not in pending.accept
        and all("\0" not in label and label.strip() and label != pending.accept for label in pending.release)
        and (
            not pending.HasField("timeout_ms") or (0 < pending.timeout_ms <= MAX_NUMBER and EXPIRED in pending.release)
        )
    )


def _has_outcome(view: View) -> bool:
    """Whether the view has a text field named outcome."""
    known = definitions(view.row)
    for field in only(view.row.root, known, "record").fields:
        if field.name == "outcome":
            return [of.WhichOneof("kind") for of in alternatives(field.type, known)] == ["text"]
    return False
