"""What Python gets from the core when it refuses an artifact or an event of a plan."""

import pytest

from mz_workflows_host import _native, host_pb2
from mz_workflows_host.planning import Plan, PlanError


def test_an_invalid_artifact_has_no_session():
    session, raw = _native.open(b"\xff")
    assert session is None
    assert host_pb2.Output.FromString(raw).closed.code == host_pb2.Closed.CODE_INVALID_ARTIFACT


def test_a_refused_event_leaves_the_plan_as_it_was():
    plan = Plan("saga")
    with pytest.raises(PlanError, match="nothing is being reversed"):
        plan.send("reversed", answer={"result": "null"})
    assert plan.next == {"proceed": {}}
    ended = plan.send("committed", action="book", handle=1, answer={"refusal": "full"})
    assert ended == {"compensated": {"failed_action": "book", "reason": "full"}}
