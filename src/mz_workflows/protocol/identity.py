"""Identity derivations for calls, approvals and effects.

The SDK computes each identity and the runtime recomputes it from the request in the response, so both sides
must use these exact functions. A mismatch is a protocol error.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from mz_workflows.protocol.canonical import canonical, identity_hash
from mz_workflows.protocol.models import ObserveCall


def _where(workflow: str, case_id: str, scope: str | None) -> dict[str, Any]:
    """The part of an identity that places it in a case, and in a step or iteration of it when `scope` is
    set. An unscoped identity hashes no `scope` member."""
    doc: dict[str, Any] = {"workflow": workflow, "case": case_id}
    if scope is not None:
        doc["scope"] = scope
    return doc


def call_fingerprint(workflow: str, case_id: str, request: ObserveCall, scope: str | None = None) -> str:
    """Fingerprint of an observation, which is also its `result:` key component.

    Hashes the request with every field present (defaults included), minus `expire_after_ms`, which only sets
    the answer's expiry. Calls are scoped to a case, and to the step or iteration `scope` that makes them:
    two runs of one case making the same request there share one answer."""
    doc = request.model_dump(mode="json")
    doc.pop("expire_after_ms", None)
    return identity_hash("call", {**_where(workflow, case_id, scope), "request": doc})


def step_args_hash(args: Any) -> str:
    """The label of a step called without `key=`, in its scope `step:<fn>:<label>`: the first 16 hex
    characters of H("step", args), where `args` is the JSON list of its args."""
    return identity_hash("step", args)[:16]


def each_chain(prev: str, item: Any) -> str:
    """The chain digest of an iteration of `ctx.each`: H("each", [prev, item]), where `prev` is the
    previous iteration's chain, or for iteration 0 `each_seed`. An iteration's seal holds it, so a sealed
    iteration is reused only while every item up to it, and the loop's start, are unchanged."""
    return identity_hash("each", [prev, item])


def each_seed(body_input: Any, init: Any) -> str:
    """The chain before iteration 0: H("each_seed", [input, init]) over the body's input and the loop's
    initial state, as JSON."""
    return identity_hash("each_seed", [body_input, init])


def approval_fingerprint(workflow: str, case_id: str, name: str, material: Any, scope: str | None = None) -> str:
    """Fingerprint of an approval request: (workflow, case, scope, name) plus `material` only.

    `material` comes from material_of. The rest of `show` is not part of the identity, so a re-run that only
    rewords it keeps the fingerprint and any answer already given still counts."""
    return identity_hash("approval", {**_where(workflow, case_id, scope), "name": name, "material": material})


def material_of(show: Any, fields: Sequence[str] | None) -> Any:
    """The material part of `show`: the named fields (missing ones as None), or all of `show` when `fields`
    is None. Raises TypeError when `fields` is given and `show` is not a dict."""
    if fields is None:
        return show
    if not isinstance(show, dict):
        raise TypeError("material fields require `show` to be an object")
    return {f: show.get(f) for f in fields}


def effect_key(key_fields: Sequence[str], args: dict[str, Any], compensates: str | None = None) -> str:
    """The effect's business key as text: the canonical JSON of the key fields' values, in `key_fields` order, followed
    by the effect ID it compensates when it is a compensating effect. So each compensated effect gets its own
    undo, with its own key and ID, even when the undo's args are equal.

    Raises KeyError when `args` lacks a key field, and EncodingError when a value has no
    canonical form."""
    values = [args[f] for f in key_fields]
    return canonical(values if compensates is None else [*values, compensates])


def budget_part(per: Sequence[str], args: dict[str, Any]) -> str:
    """The partition an effect spends in under a budget `per` the args fields `per`: the canonical JSON of
    those fields' values, in `per` order. A budget with no `per` has one partition, `[]`.

    Raises KeyError when `args` lacks a field, and EncodingError when a value has no canonical form."""
    return canonical([args[f] for f in per])


def effect_id(action: str, key: str, args: Any, issue: int = 0) -> str:
    """The effect ID, which is also the idempotency key passed to the action body.

    `key` is effect_key's output and `args` the JSON-mode arguments. The ID is not scoped to a case: equal
    arguments under one key are one effect, whoever emits them. `issue` is bumped to give a deliberate
    re-issue a fresh ID."""
    return identity_hash("effect", {"action": action, "key": key, "args": args, "issue": issue})


def obligation_id(action: str, key: str, scope: dict[str, str] | None) -> str:
    """The commit obligation of (action, business key) in `scope`: what `ctx.commit` does once.

    `scope` is `{"workflow", "row"}` for `once_per="row"` (every stay of a row; for a case started by
    `Client.start` or `ctx.child`, the row is the case), `{"workflow", "case"}` for `once_per="case"` (one
    stay), or None for `once_per="key"` (every case of every workflow)."""
    return identity_hash("obligation", {"action": action, "key": key, "scope": scope})


def obligation_scope(once_per: str, workflow: str, row: str, case_id: str) -> dict[str, str] | None:
    """The scope `obligation_id` hashes for `once_per` ("row", "case" or "key")."""
    if once_per == "row":
        return {"workflow": workflow, "row": row}
    if once_per == "case":
        return {"workflow": workflow, "case": case_id}
    return None


def commit_effect_id(obligation: str, issue: int = 0) -> str:
    """The ID of a committed effect a case declares fresh for its obligation: one per obligation and issue,
    whatever its args. A commit declared again with other args declares the same effect. `issue` is bumped
    for the reissue of a failed commit, and for the reissue an operator chose of an `unknown` one."""
    return identity_hash("commit", {"obligation": obligation, "issue": issue})
