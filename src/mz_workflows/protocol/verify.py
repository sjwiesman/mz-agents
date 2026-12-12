"""Cross-message checks the runtime applies to every answer to an invocation.

Model validators cover one message at a time. These checks need the request and the manifest too. Any problem
is a protocol error: the runtime records nothing for the invocation and alerts.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from mz_workflows.protocol.identity import (
    approval_fingerprint,
    budget_part,
    call_fingerprint,
    commit_effect_id,
    effect_id,
    effect_key,
)
from mz_workflows.protocol.keys import is_timed, parse_key, split_stay
from mz_workflows.protocol.models import InvokeRequest, InvokeResponse, Manifest, Read

if TYPE_CHECKING:
    from mz_workflows.protocol.v2.codec import SentInvoke


def sleeps_until(status: str, suspended_on: list[str], reads: list[Read], read_at: int) -> int | None:
    """The deadline of a timed wait: for a `pending` run whose every `suspended_on` key is an `after:` key
    read with a `fire_at` above `read_at`, the least of those `fire_at`. None for any other run."""
    if status != "pending" or not suspended_on:
        return None
    fire = {r.key: r.fire_at for r in reads}
    deadlines = [fire.get(k) for k in suspended_on]
    if any(not k.startswith("after:") for k in suspended_on):
        return None
    if any(d is None or d <= read_at for d in deadlines):
        return None
    return min(d for d in deadlines if d is not None)


def verify_invoke(manifest: Manifest, request: InvokeRequest | SentInvoke, response: InvokeResponse) -> list[str]:
    """Checks `response` against the `request` it answers and the `manifest` of the code version that ran it.

    Recomputes every call fingerprint, approval fingerprint, effect key, effect ID and `sleeps_until`, and
    checks that the workflow declares each observable, action and child it uses.
    Returns every problem found as a message. An empty list means the response may be recorded."""
    problems: list[str] = []
    wf = manifest.workflow(request.workflow)
    if wf is None:
        return [f"workflow {request.workflow!r} is not in the manifest"]
    if request.code_version != manifest.code_version:
        problems.append(f"code_version {request.code_version!r} != manifest {manifest.code_version!r}")

    snap = request.snapshot
    wait = sleeps_until(response.status, response.suspended_on, response.reads, request.read_at)
    if response.sleeps_until != wait:
        problems.append(f"sleeps_until {response.sleeps_until} != recomputed {wait}")

    # Every read must have been answered by the snapshot: the values sent with the request or fetched for it.
    held = {(h.key, h.scope) for h in request.held}
    for r in response.reads:
        if not snap.knows(r.key) and (r.premise or (r.key, r.scope) not in held):
            problems.append(f"read {r.key} is not in the snapshot")
        # A body reads only its own case's timers and races: their deadlines are the case's.
        if is_timed(r.key) and parse_key(r.key).components[:2] != (request.workflow, request.case_id):
            problems.append(f"read {r.key} is a timer of another case")

    # Observable answers are shared by every stay of a row: calls are scoped to the row key.
    row_case = split_stay(request.case_id)[0] if wf.cases is not None else request.case_id
    for c in response.calls:
        if c.request.observable not in wf.uses.observables:
            problems.append(f"call {c.fingerprint}: workflow does not use observable {c.request.observable!r}")
        observable = manifest.observable(c.request.observable)
        if observable is not None and observable.version != c.request.version:
            problems.append(f"call {c.fingerprint}: observable version {c.request.version!r} != {observable.version!r}")
        fp = call_fingerprint(request.workflow, row_case, c.request, c.scope)
        if fp != c.fingerprint:
            problems.append(f"call fingerprint {c.fingerprint} != recomputed {fp}")

    for a in response.approvals:
        fp = approval_fingerprint(request.workflow, request.case_id, a.name, a.material, a.scope)
        if fp != a.fingerprint:
            problems.append(f"approval {a.name}: fingerprint {a.fingerprint} != recomputed {fp}")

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
        key = effect_key(action.key, e.args, e.compensates)
        if key != e.key:
            problems.append(f"effect {e.effect_id}: key {e.key!r} != recomputed {key!r}")
        # The ID leaves out the action's detail fields: they are carried, and are no part of what the effect is.
        ident = {k: v for k, v in e.args.items() if k not in action.detail}
        ids = {effect_id(e.action, key, ident, e.issue)}
        if e.mode == "commit" and e.compensates is None:
            # A commit declares its obligation's effect for its issue, or keeps the ID of a maintained
            # effect it converts or of the effect already recorded for its obligation.
            if e.obligation is None:
                problems.append(f"effect {e.effect_id}: a commit names no obligation")
            else:
                ids.add(commit_effect_id(e.obligation, e.issue))
        if e.effect_id not in ids:
            problems.append(f"effect id {e.effect_id} != recomputed {sorted(ids)}")
        if e.reissue_of is not None and (e.issue == 0 or e.reissue_of == e.effect_id):
            # The reissue of a `failed` effect, or the one an operator chose of an `unknown` effect: an
            # earlier issue of the key, possibly with other args, which the engine checks against its state.
            problems.append(f"effect {e.effect_id}: reissue_of {e.reissue_of} is not an earlier issue")
        spend = {s.budget: s for s in e.spend}
        for b in action.budgets:
            s = spend.pop(b.name, None)
            missing = [f for f in b.per if f not in e.args]
            if s is None or missing:
                what = "a value budget" if b.value_limit is not None else "a budget"
                problems.append(f"effect {e.effect_id}: {e.action} has {what} {b.name!r} the effect spends nothing on")
            elif s.part != budget_part(b.per, e.args):
                problems.append(f"effect {e.effect_id}: budget {b.name!r} part {s.part!r} != recomputed")
            elif b.value_limit is not None and s.value is None:
                problems.append(f"effect {e.effect_id}: {e.action} has a value budget {b.name!r} but no value")
        for name in spend:
            problems.append(f"effect {e.effect_id}: {e.action} has no budget {name!r}")

    for c in response.children:
        if c.workflow not in wf.uses.children:
            problems.append(f"child {c.workflow}/{c.case_id}: workflow does not use child {c.workflow!r}")

    return problems
