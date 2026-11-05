"""Identity derivations (protocol §7). Both sides use these exact functions."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from mz_agents.protocol.canonical import canonical, identity_hash
from mz_agents.protocol.models import ModelCallRequest, ToolCallRequest


def call_fingerprint(workflow: str, case_id: str, request: ModelCallRequest | ToolCallRequest) -> str:
    """§7.1. The request with every field present, minus `fresh_for_ms`."""
    doc = request.model_dump(mode="json")
    doc.pop("fresh_for_ms", None)
    return identity_hash("call", {"workflow": workflow, "case": case_id, "request": doc})


def approval_fingerprint(workflow: str, case_id: str, step: str, name: str, material: Any) -> str:
    """§7.2. Identity is (workflow, case, step, name) plus the material fields only."""
    return identity_hash(
        "approval",
        {"workflow": workflow, "case": case_id, "step": step, "name": name, "material": material},
    )


def material_of(show: Any, fields: Sequence[str] | None) -> Any:
    """The material part of `show`: the named fields, or all of `show`."""
    if fields is None:
        return show
    if not isinstance(show, dict):
        raise TypeError("material fields require `show` to be an object")
    return {f: show.get(f) for f in fields}


def effect_key(key_fields: Sequence[str], args: dict[str, Any]) -> str:
    """§7.3. The business key as text: JCS of the key fields' values, in order."""
    return canonical([args[f] for f in key_fields])


def effect_id(action: str, key: str, args: Any, issue: int = 0) -> str:
    """§7.3. Also the idempotency key passed to the action body."""
    return identity_hash("effect", {"action": action, "key": key, "args": args, "issue": issue})
