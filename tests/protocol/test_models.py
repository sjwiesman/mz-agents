import pytest
from pydantic import ValidationError

from mz_agents.protocol import SUPPORTED_VERSIONS, InvokeResponse, Manifest, Read, Snapshot, WorkflowDecl

FP = "a" * 32


def resp(**kw) -> InvokeResponse:
    return InvokeResponse.model_validate({"protocol": 1, **kw})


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
        "kind": "model",
        "request": {"kind": "model", "model": "default", "model_version": "m1", "messages": []},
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
    with pytest.raises(ValidationError, match="revisit:w"):
        WorkflowDecl(name="other", revisit={"workflow": "w"})
    with pytest.raises(ValidationError, match="hold:a"):
        WorkflowDecl(name="other", check={"kind": "hold", "action": "a"})
    WorkflowDecl(name="revisit:w", revisit={"workflow": "w"})


def test_manifest_references() -> None:
    base = {"protocol": 1, "sdk": {"name": "s", "version": "1"}, "code_version": "v"}
    with pytest.raises(ValidationError, match="undeclared action"):
        Manifest.model_validate({**base, "workflows": [{"name": "w", "uses": {"actions": ["x"]}}]})
    with pytest.raises(ValidationError, match="case relation"):
        Manifest.model_validate(
            {**base, "workflows": [{"name": "w", "cases": {"relation": "s.t", "key": "id", "columns": ["a"]}}]}
        )


def test_unknown_fields_rejected() -> None:
    with pytest.raises(ValidationError):
        resp(status="pending", surprise=1)


def test_protocol_version_is_1() -> None:
    assert SUPPORTED_VERSIONS == (1,)
