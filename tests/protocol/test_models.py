import pytest
from pydantic import ValidationError

from mz_agents.protocol import InvokeResponse, Manifest, Read, Snapshot, WorkflowDecl

FP = "a" * 32


def resp(**kw) -> InvokeResponse:
    return InvokeResponse.model_validate({"protocol": 0, **kw})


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
    with pytest.raises(ValidationError, match="only reads and logs"):
        resp(status="failed", error={"type": "E"},
             effects=[{"effect_id": FP, "action": "a", "key": "[1]", "args": {}}])
    resp(status="failed", error={"type": "ValueError", "message": "boom"}, reads=[{"key": "row:t/1/f"}])


def test_calls_and_approvals_must_be_awaited() -> None:
    call = {"fingerprint": FP, "kind": "model",
            "request": {"kind": "model", "model": "default", "model_version": "m1", "messages": []}}
    with pytest.raises(ValidationError, match="not read"):
        resp(status="pending", calls=[call])
    resp(status="pending", calls=[call], reads=[{"key": f"result:{FP}"}])
    # A race read whose ref is the result also counts as awaiting it.
    approval = {"fingerprint": FP, "name": "refund", "queue": "q", "show": {}, "material": {}}
    resp(status="pending", approvals=[approval],
         reads=[{"key": "race:wf/c/s/refund", "fire_at": 5, "ref": f"result:{FP}"}])


def test_writes_need_their_effect() -> None:
    with pytest.raises(ValidationError, match="undeclared effect"):
        resp(status="pending", writes=[{"effect_id": FP, "key": "row:t/1/f", "val": None}])


def test_timed_reads() -> None:
    Read(key="after:wf/c/s/n", fire_at=1)
    with pytest.raises(ValidationError):
        Read(key="after:wf/c/s/n")
    with pytest.raises(ValidationError):
        Read(key="row:t/1/f", fire_at=1)
    with pytest.raises(ValidationError):
        Read(key="race:wf/c/s/n", fire_at=1)  # race needs ref


def test_snapshot_present_xor_absent() -> None:
    Snapshot(values={"row:t/1/f": None}, absent=["result:" + FP])
    with pytest.raises(ValidationError):
        Snapshot(values={"row:t/1/f": 1}, absent=["row:t/1/f"])


def test_steps_form_a_tree() -> None:
    with pytest.raises(ValidationError, match="exactly one"):
        WorkflowDecl(name="w", steps=[{"name": "a"}, {"name": "b"}])
    with pytest.raises(ValidationError, match="not a step"):
        WorkflowDecl(name="w", steps=[{"name": "a"}, {"name": "b", "after": "zz"}])
    with pytest.raises(ValidationError, match="cycle"):
        WorkflowDecl(name="w", steps=[{"name": "a"}, {"name": "b", "after": "c"}, {"name": "c", "after": "b"}])
    WorkflowDecl(name="w", steps=[{"name": "a"}, {"name": "b", "after": "a"}, {"name": "c", "after": "a"}])


def test_manifest_references() -> None:
    base = {"protocol": 0, "sdk": {"name": "s", "version": "1"}, "code_version": "v"}
    with pytest.raises(ValidationError, match="undeclared action"):
        Manifest.model_validate({**base, "workflows": [
            {"name": "w", "steps": [{"name": "a"}], "uses": {"actions": ["x"]}}]})
    with pytest.raises(ValidationError, match="no workflow using it declares"):
        Manifest.model_validate({**base, "workflows": [
            {"name": "w", "steps": [{"name": "a"}], "uses": {"actions": ["x"]}}],
            "actions": [{"name": "x", "key": ["k"], "args_schema": {}, "idempotency": {"kind": "not_idempotent"},
                         "writes": [{"relation": "t", "key_arg": "k", "field": "f"}]}]})


def test_unknown_fields_rejected() -> None:
    with pytest.raises(ValidationError):
        resp(status="pending", surprise=1)
