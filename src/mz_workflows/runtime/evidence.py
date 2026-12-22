"""Validate application values and compute trusted terms for one authorized site."""

import json
from typing import Any, NamedTuple

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import Action, App, Demand, FinalPage, Function, encode
from mz_workflows.sdk.rules import CallPolicy

from .inputs import COMMIT, MAINTAIN, OBSERVE, UNDO, DeclarationInput, Intent

# The operation that each policy applies to.
type Policies = list[tuple[int, CallPolicy]]


class Binding(NamedTuple):
    intent: Intent
    policies: Policies
    allocation: tuple[Demand, ...] | None = None
    provider_resource: str = ""


class Observation(NamedTuple):
    fingerprint: str
    name: str
    args: str
    policies: Policies


def canonical_result(fn: Function, raw: str):
    value = fn.result.validate_json(raw, strict=True)
    if encode(fn.result, value) != raw:
        raise ProtocolError("noncanonical result")
    return value


def final_values(fn: Function, final: pb.Final, driver_args: str) -> list[str]:
    """All possible terminal alternatives must use the declared result schema."""
    fallback = final.otherwise if final.HasField("otherwise") else None
    if (fallback is not None) != (fn.allocation is not None):
        raise ProtocolError("missing or unauthorized allocation fallback")
    pending = final.pending if final.HasField("pending") else None
    alternatives = [] if fallback is None else [fallback]
    if pending is not None:
        if not fn.allows_pending(pending.source, pending.accept, pending.release):
            raise ProtocolError("invalid pending contract")
        alternatives.extend(pending.release.values())
    for raw in alternatives:
        canonical_result(fn, raw)
    typed = canonical_result(fn, final.result)
    values = [final.result]
    if isinstance(page := fn.final, FinalPage):
        # DDIR only assigns complete pages with distinct keys. A custom
        # SDK decoder must preserve the order of those pinned identities.
        assert fn.element
        keys = [item[page.key] for item in json.loads(driver_args)[page.items]]
        (driver,) = fn.arguments(driver_args)
        if keys != [getattr(item, page.key) for item in getattr(driver, page.items)]:
            raise ProtocolError("driver changed final identities")
        if len(typed) != len(keys):
            raise ProtocolError("expected one final value per input")
        values = [encode(fn.element, result) for result in typed]
    return values


class Policy:
    """Only active execution frames can invoke registered callbacks."""

    def __init__(self, app: App, owner: str):
        self.app, self.owner = app, owner

    def bind(self, fn: Function, declaration: pb.Declaration, pos: int = 0) -> Binding:
        action = self.app.actions.get(declaration.action)
        if not fn.driver or not action:
            raise ProtocolError("unauthorized action")
        kind = declaration.kind
        if not fn.allows(action, kind):
            raise ProtocolError("unauthorized lifecycle")
        if declaration.HasField("promote_after_ms") and (
            kind != "maintain" or not fn.allows(action, "commit") or declaration.promote_after_ms <= 0
        ):
            raise ProtocolError("unauthorized promotion")
        delay = declaration.promote_after_ms if declaration.HasField("promote_after_ms") else -1
        resource, key, value = action.bind(declaration.payload)
        request = DeclarationInput(
            MAINTAIN if kind == "maintain" else COMMIT, action.name, key, declaration.payload, delay
        )
        return Binding(
            Intent(pos, resource, request, 0, ""),
            self.policies(action, value, request.kind),
            allocation=self.app.requirements(action, declaration.payload),
            provider_resource=digest("resource", [action.applied_by.name, key]) if action.applied_by else "",
        )

    def policies(self, action: Action, value: Any, kind: int) -> Policies:
        """A hold brings the rules for releasing it, because the release can outlive the workflow.

        A saga's inverse follows the rules of the action it undoes. Both draw on balances of
        their own, so a pool that is used up cannot block them.
        """
        if forward := action.inverse_of:
            target = forward.payload.validate_json(value.target, strict=True)
            found = [(kind, self.app.call_policy(forward, target, release=True))]
        else:
            found = [(kind, self.app.call_policy(action, value))]
            if kind == MAINTAIN:
                found.append((UNDO, self.app.call_policy(action, value, release=True)))
        return [(kind, policy) for kind, policy in found if policy]

    def question(self, caller: Function, query: pb.Query) -> Observation:
        obs = self.app.observables.get(query.name)
        if not obs or obs not in caller.observes:
            raise ProtocolError("unauthorized observation")
        args = obs.args.validate_json(query.args, strict=True)
        if encode(obs.args, args) != query.args:
            raise ProtocolError("noncanonical observation")
        key = digest("observe", [self.app.build, self.owner, obs.name, obs.version, query.args])
        policy = self.app.call_policy(obs, *args)
        return Observation(key, obs.name, query.args, [(OBSERVE, policy)] if policy else [])
