"""Identity derivations for calls, approvals and effects.

The SDK computes each identity and the runtime recomputes it from the request in the response, so both sides
must use these exact functions. A mismatch is a protocol error.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from mz_agents.protocol.canonical import canonical, identity_hash
from mz_agents.protocol.models import ModelCallRequest, ToolCallRequest


def call_fingerprint(workflow: str, case_id: str, request: ModelCallRequest | ToolCallRequest) -> str:
    """Fingerprint of a model or tool call, which is also its `result:` key component.

    Hashes the request with every field present (defaults included), minus `fresh_for_ms`, which only sets
    the answer's expiry. Calls are scoped to a case but not to a step: two steps of one case making the same
    request share one answer."""
    doc = request.model_dump(mode="json")
    doc.pop("fresh_for_ms", None)
    return identity_hash("call", {"workflow": workflow, "case": case_id, "request": doc})


def keyed_call_fingerprint(workflow: str, case_id: str, key: str) -> str:
    """Fingerprint of a call made with `key=`: (workflow, case, key) only, so a
    changed request keeps the identity and its recorded answer. The call also
    carries its request's call_fingerprint as `digest`, which tells the SDK the
    request changed."""
    return identity_hash("keyed_call", {"workflow": workflow, "case": case_id, "key": key})


def step_args_hash(args: Any) -> str:
    """The case ID component of a step called without `key=`: the first 16 hex
    characters of H("step", args), where `args` is the JSON list of its args."""
    return identity_hash("step", args)[:16]


def approval_fingerprint(workflow: str, case_id: str, step: str, name: str, material: Any) -> str:
    """Fingerprint of an approval request: (workflow, case, step, name) plus `material` only.

    `material` comes from material_of. The rest of `show` is not part of the identity, so a re-run that only
    rewords it keeps the fingerprint and any answer already given still counts."""
    return identity_hash(
        "approval",
        {"workflow": workflow, "case": case_id, "step": step, "name": name, "material": material},
    )


def material_of(show: Any, fields: Sequence[str] | None) -> Any:
    """The material part of `show`: the named fields (missing ones as None), or all of `show` when `fields`
    is None. Raises TypeError when `fields` is given and `show` is not a dict."""
    if fields is None:
        return show
    if not isinstance(show, dict):
        raise TypeError("material fields require `show` to be an object")
    return {f: show.get(f) for f in fields}


def effect_key(key_fields: Sequence[str], args: dict[str, Any], compensates: str | None = None) -> str:
    """The effect's business key as text: JCS of the key fields' values, in `key_fields` order, followed
    by the effect ID it compensates when it is a compensating effect. So each compensated effect gets its own
    undo, with its own key and ID, even when the undo's args are equal.

    Raises KeyError when `args` lacks a key field, and CanonicalizationError when a value has no
    canonical form."""
    values = [args[f] for f in key_fields]
    return canonical(values if compensates is None else [*values, compensates])


def effect_id(action: str, key: str, args: Any, issue: int = 0) -> str:
    """The effect ID, which is also the idempotency key passed to the action body.

    `key` is effect_key's output and `args` the JSON-mode arguments. The ID is not scoped to a case: equal
    arguments under one key are one effect, whoever emits them. `issue` is bumped to give a deliberate
    re-issue a fresh ID."""
    return identity_hash("effect", {"action": action, "key": key, "args": args, "issue": issue})
