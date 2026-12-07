from typing import Any

import pytest
from pydantic import ValidationError

from mz_workflows.protocol import PROTOCOL_VERSION, SUBPROTOCOL, InvokeResponse, Manifest, Read, Snapshot, WorkflowDecl
from mz_workflows.protocol.models import Effect, Held
from mz_workflows.protocol.verify import sleeps_until

FP = "a" * 32


def resp(**kw) -> InvokeResponse:
    return InvokeResponse.model_validate(kw)


def test_needs_carries_only_missing() -> None:
    resp(status="needs", missing=["row:t/1/f"])
    with pytest.raises(ValidationError):
        resp(status="needs", missing=[])
    with pytest.raises(ValidationError):
        resp(status="needs", missing=["row:t/1/f"], reads=[{"key": "row:t/1/f"}])


def test_status_rules() -> None:
    with pytest.raises(ValidationError, match="finished"):
        resp(status="pending", finished=True)
    with pytest.raises(ValidationError, match="error"):
        resp(status="failed")
    with pytest.raises(ValidationError, match="output"):
        resp(status="pending", output={"x": 1})
    with pytest.raises(ValidationError, match="only reads"):
        resp(status="failed", error={"type": "E"}, effects=[{"effect_id": FP, "action": "a", "key": "[1]", "args": {}}])
    resp(status="failed", error={"type": "ValueError", "message": "boom"}, reads=[{"key": "row:t/1/f"}])


def test_calls_and_approvals_must_be_awaited() -> None:
    call = {
        "fingerprint": FP,
        "kind": "observe",
        "request": {"kind": "observe", "observable": "carrier.track", "version": "1", "args": ["T-1"]},
    }
    with pytest.raises(ValidationError, match="not read"):
        resp(status="pending", calls=[call], suspended_on=["row:t/1/f"], reads=[{"key": "row:t/1/f"}])
    resp(status="pending", calls=[call], reads=[{"key": f"result:{FP}"}], suspended_on=[f"result:{FP}"])
    # A race read whose ref is the result also counts as awaiting it.
    approval = {"fingerprint": FP, "name": "refund", "queue": "q", "show": {}, "material": {}}
    resp(
        status="pending",
        approvals=[approval],
        suspended_on=["race:wf/c/refund"],
        reads=[{"key": "race:wf/c/refund", "fire_at": 5, "ref": f"result:{FP}"}],
    )


def test_suspended_on_goes_with_pending() -> None:
    """A pending run names the read keys it waits on, and only a pending run does."""
    with pytest.raises(ValidationError, match="suspended_on is required"):
        resp(status="pending", reads=[{"key": "row:t/1/f"}])
    with pytest.raises(ValidationError, match="suspended_on is required"):
        resp(status="done", reads=[{"key": "row:t/1/f"}], suspended_on=["row:t/1/f"])
    with pytest.raises(ValidationError, match="not read"):
        resp(status="pending", reads=[{"key": "row:t/1/f"}], suspended_on=["row:t/1/g"])
    with pytest.raises(ValidationError, match="only missing"):
        resp(status="needs", missing=["row:t/1/f"], suspended_on=["row:t/1/f"])
    resp(status="pending", reads=[{"key": "row:t/1/f"}], suspended_on=["row:t/1/f"])


def test_sleeps_until_goes_with_pending() -> None:
    timer = [{"key": "after:wf/c/n", "fire_at": 10}]
    resp(status="pending", reads=timer, suspended_on=["after:wf/c/n"], sleeps_until=10)
    with pytest.raises(ValidationError, match="sleeps_until"):
        resp(status="done", reads=timer, sleeps_until=10)


def test_sleeps_until_marks_a_wait_on_future_timers_alone() -> None:
    """Set exactly when every key waited on is an `after:` key whose deadline is after `read_at`: the least
    deadline. Refused with any other key waited on, a race, a deadline already due, or another status."""
    a, b = Read(key="after:wf/c/a", fire_at=10), Read(key="after:wf/c/b", fire_at=20)
    race = Read(key="race:wf/c/r", fire_at=30, ref=f"result:{FP}")
    row = Read(key="row:t/1/f")
    assert sleeps_until("pending", ["after:wf/c/a", "after:wf/c/b"], [a, b], read_at=5) == 10
    assert sleeps_until("pending", ["after:wf/c/b"], [a, b], read_at=5) == 20
    assert sleeps_until("pending", ["after:wf/c/a", "row:t/1/f"], [a, row], read_at=5) is None
    assert sleeps_until("pending", ["race:wf/c/r"], [race], read_at=5) is None
    assert sleeps_until("pending", ["after:wf/c/a"], [a], read_at=10) is None
    assert sleeps_until("pending", ["after:wf/c/a", "after:wf/c/b"], [a, b], read_at=15) is None
    assert sleeps_until("done", [], [a], read_at=5) is None


def test_a_peek_is_a_row_key_no_wait_names() -> None:
    Read(key="row:t/1/f", premise=False)
    with pytest.raises(ValidationError, match="only a row: key"):
        Read(key=f"result:{FP}", premise=False)
    with pytest.raises(ValidationError, match="only peeked"):
        resp(status="pending", reads=[{"key": "row:t/1/f", "premise": False}], suspended_on=["row:t/1/f"])
    with pytest.raises(ValidationError, match="both read and peeked"):
        resp(status="done", reads=[{"key": "row:t/1/f"}, {"key": "row:t/1/f", "premise": False}])


def test_a_key_is_peeked_once_per_scope() -> None:
    resp(
        status="done",
        reads=[{"key": "row:t/1/f", "premise": False}, {"key": "row:t/1/f", "premise": False, "scope": "each:turns:1"}],
    )
    with pytest.raises(ValidationError, match="duplicate peek"):
        resp(status="done", reads=[{"key": "row:t/1/f", "premise": False}, {"key": "row:t/1/f", "premise": False}])


def test_a_held_peek_is_a_row_key_once_per_scope() -> None:
    Held(key="row:t/1/f", value=1)
    Held(key="row:t/1/f", absent=True)
    with pytest.raises(ValidationError, match="only a row: key"):
        Held(key=f"result:{FP}", value=1)
    with pytest.raises(ValidationError, match="no value"):
        Held(key="row:t/1/f", value=1, absent=True)


def test_timed_reads() -> None:
    Read(key="after:wf/c/n", fire_at=1)
    with pytest.raises(ValidationError):
        Read(key="after:wf/c/n")
    with pytest.raises(ValidationError):
        Read(key="row:t/1/f", fire_at=1)
    with pytest.raises(ValidationError):
        Read(key="race:wf/c/n", fire_at=1)  # race needs ref


def test_snapshot_present_xor_absent() -> None:
    Snapshot(values={"row:t/1/f": None}, absent=["result:" + FP])
    with pytest.raises(ValidationError):
        Snapshot(values={"row:t/1/f": 1}, absent=["row:t/1/f"])


def test_virtual_workflows_are_named_for_what_they_mark() -> None:
    with pytest.raises(ValidationError, match="hold:a"):
        WorkflowDecl(name="other", check={"kind": "hold", "action": "a"})
    with pytest.raises(ValidationError, match="undo:a"):
        WorkflowDecl(name="other", undo={"action": "a"})


def test_grace_needs_a_case_relation() -> None:
    with pytest.raises(ValidationError, match="grace_ms needs a case relation"):
        WorkflowDecl(name="w", grace_ms=1000)
    decl = WorkflowDecl(name="w", cases={"relation": "s.t", "key": "id", "columns": []}, grace_ms=1000)
    assert decl.grace_ms == 1000


def test_effect_commit_times() -> None:
    base: dict[str, Any] = {"effect_id": FP, "action": "a", "key": "[]", "args": {}}
    assert Effect(**base).mode == "maintain"
    with pytest.raises(ValidationError, match="exclude each other"):
        Effect(**base, commit_after_ms=1, commit_at_ms=1)
    with pytest.raises(ValidationError, match="no commit time"):
        Effect(**base, mode="commit", commit_after_ms=1)


def test_manifest_references() -> None:
    base = {"protocol": 2, "sdk": {"name": "s", "version": "1"}, "code_version": "v", "build": "b"}
    with pytest.raises(ValidationError, match="undeclared action"):
        Manifest.model_validate({**base, "workflows": [{"name": "w", "uses": {"actions": ["x"]}}]})
    with pytest.raises(ValidationError, match="case relation"):
        Manifest.model_validate(
            {**base, "workflows": [{"name": "w", "cases": {"relation": "s.t", "key": "id", "columns": ["a"]}}]}
        )


def test_unknown_fields_rejected() -> None:
    with pytest.raises(ValidationError):
        resp(status="pending", surprise=1)


def test_protocol_version_is_2() -> None:
    assert PROTOCOL_VERSION == 2 and SUBPROTOCOL == "mz-workflows.v2"
