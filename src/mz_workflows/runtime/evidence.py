"""Validate application values and compile the rules that a worker sent for one authorized site."""

import json
from typing import NamedTuple

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import App, Function, Page, encode
from mz_workflows_contracts.application_pb2 import Allocation, Decision, Observable, Provider
from mz_workflows_contracts.rules_pb2 import Rules

from .inputs import COMMIT, MAINTAIN, OBSERVE, UNDO, DeclarationInput, Intent, StockInput
from .rules import FACT, Compiled, Compiler

# The operation that each policy applies to. None says that the rules came out empty.
type Policies = list[tuple[int, Compiled | None]]


class Binding(NamedTuple):
    intent: Intent
    policies: Policies
    stock: list[StockInput]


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
    if (fallback is not None) != (fn.rules.policy is not None):
        raise ProtocolError("missing or unauthorized fallback")
    if final.HasField("deadline_ms") and (fallback is None or final.deadline_ms < 1):
        raise ProtocolError("invalid decision deadline")
    pending = final.pending if final.HasField("pending") else None
    alternatives = [] if fallback is None else [fallback]
    if pending is not None:
        timeout_ms = pending.timeout_ms if pending.HasField("timeout_ms") else None
        if not fn.allows_pending(pending.source, pending.accept, pending.release, timeout_ms):
            raise ProtocolError("invalid pending contract")
        alternatives.extend(pending.release.values())
    for raw in alternatives:
        canonical_result(fn, raw)
    typed = canonical_result(fn, final.result)
    values = [final.result]
    if isinstance(page := fn.final, Page):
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


def supplied(
    message: pb.Declaration | pb.Query | pb.Final, declared: Provider | Allocation | Observable | Decision
) -> Rules | None:
    """The rules of a request. A worker sends them, even if empty, exactly when the application says so."""
    if message.HasField("rules") != declared.HasField("rules"):
        raise ProtocolError("missing rules" if declared.HasField("rules") else "unexpected rules")
    return message.rules if message.HasField("rules") else None


class Policy:
    """What one owner may ask for, and the rules it must meet. The application code of a rule never runs here."""

    def __init__(self, app: App, compiler: Compiler, owner: str):
        self.app, self.compiler, self.owner = app, compiler, owner

    def bind(
        self, fn: Function, declaration: pb.Declaration, pos: int = 0, forward: pb.Declaration | None = None
    ) -> Binding:
        """Authorize a declaration. A compensation comes with the forward declaration it reverses."""
        action = self.app.actions.get(declaration.action)
        if not action:
            raise ProtocolError("unauthorized action")
        if (action.inverse_of.name if action.inverse_of else None) != (forward.action if forward else None):
            raise ProtocolError("expected a compensation reference")
        kind = declaration.kind
        if not fn.allows(action, kind):
            raise ProtocolError("unauthorized lifecycle")
        if declaration.HasField("promote_after_ms") and (
            kind != "maintain" or not fn.allows(action, "commit") or declaration.promote_after_ms <= 0
        ):
            raise ProtocolError("unauthorized promotion")
        delay = declaration.promote_after_ms if declaration.HasField("promote_after_ms") else -1
        resource, key, _ = action.bind(declaration.payload)
        request = DeclarationInput(
            MAINTAIN if kind == "maintain" else COMMIT, action.name, key, declaration.payload, delay
        )
        policies = self.release(forward) if forward else self.policies(declaration, request.kind)
        stock = []
        if provider := action.applied_by:
            # The engine counts again once this provider call has settled.
            applied = digest("resource", [provider.name, key])
            terms = [term for _, policy in policies if policy for term in policy.terms]
            for name in sorted({term.name for term in terms if term.part == FACT and term.name.startswith("@")}):
                pool, _, part = name[1:].partition("/")
                stock.append(StockInput(resource, declaration.payload, pool, part, applied))
        return Binding(Intent(pos, resource, request, 0, ""), policies, stock)

    def policies(self, declaration: pb.Declaration, kind: int) -> Policies:
        """A hold brings the rules for releasing it, because the release can outlive the workflow.

        Both come from the same rules. The release draws on balances of its own, so a pool that is
        used up cannot block it. The engine remembers what each allocation holds, so releasing one
        needs no rules.
        """
        action = self.compiler.names.actions[declaration.action]
        if action.HasField("allocation"):
            allocation = action.allocation
            rules = supplied(declaration, allocation)
            assert rules is not None, "every allocation has rules"
            applied = bool(allocation.applied_by)
            return [(kind, self.compiler.allocation(rules, allocation.rules, applied=applied))]
        rules, settings = supplied(declaration, action.provider), action.provider.rules
        if rules is None:
            return []
        found: Policies = [(kind, self.compiler.call(rules, settings))]
        if kind == MAINTAIN:
            found.append((UNDO, self.compiler.call(rules, settings, release=True)))
        return found

    def release(self, forward: pb.Declaration) -> Policies:
        """A saga's inverse follows the rules that this invocation declared for the action it undoes."""
        action = self.compiler.names.actions[forward.action]
        if not action.provider.HasField("rules"):
            return []
        return [(COMMIT, self.compiler.call(forward.rules, action.provider.rules, release=True))]

    def question(self, caller: Function, query: pb.Query) -> Observation:
        obs = self.app.observables.get(query.name)
        if not obs or obs not in caller.observes:
            raise ProtocolError("unauthorized observation")
        args = obs.args.validate_json(query.args, strict=True)
        if encode(obs.args, args) != query.args:
            raise ProtocolError("noncanonical observation")
        key = digest("observe", [self.app.build, self.owner, obs.name, obs.version, query.args])
        declared = self.compiler.names.observables[obs.name]
        rules = supplied(query, declared)
        policies: Policies = []
        if rules is not None:
            policies.append((OBSERVE, self.compiler.call(rules, declared.rules, firm=False)))
        return Observation(key, obs.name, query.args, policies)

    def decision(self, fn: Function, final: pb.Final) -> Compiled | None:
        declared = self.compiler.names.functions[fn.name].decision
        rules = supplied(final, declared)
        if rules is None:
            return None
        return self.compiler.decision(rules, declared.rules, accept=final.pending.accept, release=final.pending.release)
