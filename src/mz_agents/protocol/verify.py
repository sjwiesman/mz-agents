"""Cross-message checks the runtime applies to every /invoke response.

Model validators cover one message at a time. These checks need the request and the manifest too. Any problem
is a protocol error: the runtime records nothing for the invocation and alerts.
"""

from __future__ import annotations

from mz_agents.protocol.identity import approval_fingerprint, call_fingerprint, effect_id, effect_key
from mz_agents.protocol.keys import row_id_text, row_key
from mz_agents.protocol.models import InvokeRequest, InvokeResponse, Manifest, ModelCallRequest


def verify_invoke(manifest: Manifest, request: InvokeRequest, response: InvokeResponse) -> list[str]:
    """Checks `response` against the `request` it answers and the endpoint's `manifest`.

    Recomputes every call fingerprint, approval fingerprint, effect key and effect ID, and checks that the
    workflow declares each tool, action and child it uses, that model versions match the request and that
    each effect's predicted writes match its action's declared writes and were read first. Returns every
    problem found as a message. An empty list means the response may be recorded."""
    problems: list[str] = []
    wf = manifest.workflow(request.workflow)
    if wf is None:
        return [f"workflow {request.workflow!r} is not in the manifest"]
    if wf.step(request.step) is None:
        problems.append(f"step {request.step!r} is not a step of {wf.name}")
    if request.code_version != manifest.code_version:
        problems.append(f"code_version {request.code_version!r} != manifest {manifest.code_version!r}")

    snap = request.snapshot
    if response.status == "needs":
        known = [k for k in response.missing if snap.knows(k)]
        if known:
            problems.append(f"needs names keys already in the snapshot: {known}")
        return problems

    # Every read must have been answered by the snapshot. Otherwise the answer should have been `needs`.
    for r in response.reads:
        if not snap.knows(r.key):
            problems.append(f"read {r.key} is not in the snapshot")

    for c in response.calls:
        if isinstance(c.request, ModelCallRequest):
            expected = request.models.get(c.request.model)
            if expected is None:
                problems.append(f"call {c.fingerprint}: model alias {c.request.model!r} is not in request.models")
            elif c.request.model_version != expected:
                problems.append(f"call {c.fingerprint}: model_version {c.request.model_version!r} != {expected!r}")
        else:
            if c.request.tool not in wf.uses.tools:
                problems.append(f"call {c.fingerprint}: workflow does not use tool {c.request.tool!r}")
            tool = manifest.tool(c.request.tool)
            if tool is not None and tool.version != c.request.version:
                problems.append(f"call {c.fingerprint}: tool version {c.request.version!r} != {tool.version!r}")
        fp = call_fingerprint(request.workflow, request.case_id, c.request)
        if fp != c.fingerprint:
            problems.append(f"call fingerprint {c.fingerprint} != recomputed {fp}")

    for a in response.approvals:
        fp = approval_fingerprint(request.workflow, request.case_id, request.step, a.name, a.material)
        if fp != a.fingerprint:
            problems.append(f"approval {a.name}: fingerprint {a.fingerprint} != recomputed {fp}")

    read_keys = {r.key for r in response.reads}
    for e in response.effects:
        action = manifest.action(e.action)
        if action is None or e.action not in wf.uses.actions:
            problems.append(f"effect {e.effect_id}: workflow does not use action {e.action!r}")
            continue
        if not isinstance(e.args, dict):
            problems.append(f"effect {e.effect_id}: args must be an object")
            continue
        missing = [f for f in action.key if f not in e.args]
        if missing:
            problems.append(f"effect {e.effect_id}: args lack key fields {missing}")
            continue
        key = effect_key(action.key, e.args)
        if key != e.key:
            problems.append(f"effect {e.effect_id}: key {e.key!r} != recomputed {key!r}")
        eid = effect_id(e.action, key, e.args, e.issue)
        if eid != e.effect_id:
            problems.append(f"effect id {e.effect_id} != recomputed {eid}")
        if action.budget is not None and action.budget.value_limit is not None and e.value is None:
            problems.append(f"effect {e.effect_id}: {e.action} has a value budget but the effect carries no value")
        # One predicted write per declared write, and its base value must be a read (a premise), so a change to
        # it before admission rolls the run back.
        expected = {row_key(w.relation, row_id_text(e.args.get(w.key_arg)), w.field) for w in action.writes}
        got = {w.key for w in response.writes if w.effect_id == e.effect_id}
        if got != expected:
            problems.append(f"effect {e.effect_id}: writes {sorted(got)} != declared {sorted(expected)}")
        for k in expected - read_keys:
            problems.append(f"effect {e.effect_id}: predicted write {k} was not read first")

    for c in response.children:
        if c.workflow not in wf.uses.children:
            problems.append(f"child {c.workflow}/{c.case_id}: workflow does not use child {c.workflow!r}")

    return problems
