"""Check the shape of a decision's result against what the application declares for it."""

from mz_workflows_contracts.application import Names
from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_contracts.decision import allows_pending
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError


def check_final(names: Names, fn: Function, final: pb.Final):
    ruled = fn.decision.HasField("rules")
    if final.HasField("otherwise") != ruled:
        raise ProtocolError("return a Proposal with otherwise exactly when the decision has rules")
    if final.HasField("deadline_ms") and not ruled:
        raise ProtocolError("a deadline needs rules to wait for")
    if final.HasField("pending") and not allows_pending(names.views, fn, final.pending):
        raise ProtocolError(
            "expected a Review with an outcome view listed in uses= and distinct labels on a decision "
            "without a page, and a result for expired if it has a timeout"
        )
