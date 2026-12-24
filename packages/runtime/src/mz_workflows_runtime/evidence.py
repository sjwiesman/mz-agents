"""Validate application values and compile the rules that a worker sent for one authorized site."""

import json
from typing import Any, NamedTuple

from mz_workflows_contracts import ContractError, decode, digest, dumps, identify
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.application_pb2 import Allocation, Decision, Function, Observable, Provider, View
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_contracts.schema_pb2 import Schema
from mz_workflows_contracts.values import alternatives, definitions, only

from .inputs import COMMIT, MAINTAIN, OBSERVE, UNDO, DeclarationInput, Intent, StockInput
from .registry import Deployed
from .rules import FACT, Compiled

# The operation that each policy applies to. None says that the rules came out empty.
type Policies = list[tuple[int, Compiled | None]]

# The label that the engine selects when a review times out.
EXPIRED = "expired"


class Binding(NamedTuple):
    intent: Intent
    policies: Policies
    stock: list[StockInput]


class Observation(NamedTuple):
    fingerprint: str
    name: str
    args: str
    policies: Policies


def canonical(schema: Schema, raw: str, what: str) -> Any:
    """Read a value that a worker sent. Reuse compares text, so only the canonical text counts."""
    try:
        return decode(schema, raw)
    except ContractError as exc:
        raise ProtocolError(f"invalid {what}: {exc}") from exc


def canonical_result(fn: Function, raw: str) -> Any:
    return canonical(fn.result, raw, "result")


def resource(action: str, key: str) -> str:
    """The name of what one key of an action changes, across all workflows."""
    return digest("resource", [action, key])


def _has_outcome(view: View) -> bool:
    known = definitions(view.row)
    fields = {field.name: field.type for field in only(view.row.root, known, "record").fields}
    found = alternatives(fields["outcome"], known) if "outcome" in fields else ()
    return [of.WhichOneof("kind") for of in found] == ["text"]


def allows_pending(deployed: Deployed, fn: Function, pending: pb.Until) -> bool:
    """Only a single final result can wait on a declared view with a text outcome.

    A review that can time out needs a result to release for the label expired.
    """
    return (
        not fn.decision.HasField("page")
        and pending.source in fn.views
        and _has_outcome(deployed.views[pending.source])
        and bool(pending.accept.strip())
        and all(label.strip() and label != pending.accept for label in pending.release)
        and (
            not pending.HasField("timeout_ms") or (0 < pending.timeout_ms <= MAX_NUMBER and EXPIRED in pending.release)
        )
    )


def final_values(deployed: Deployed, fn: Function, final: pb.Final, driver_args: str) -> list[str]:
    """All possible terminal alternatives must use the declared result schema."""
    fallback = final.otherwise if final.HasField("otherwise") else None
    if (fallback is not None) != fn.decision.HasField("rules"):
        raise ProtocolError("missing or unauthorized fallback")
    if final.HasField("deadline_ms") and (fallback is None or final.deadline_ms < 1):
        raise ProtocolError("invalid decision deadline")
    others = [] if fallback is None else [fallback]
    if final.HasField("pending"):
        if not allows_pending(deployed, fn, final.pending):
            raise ProtocolError("invalid pending contract")
        others.extend(final.pending.release.values())
    for raw in others:
        canonical_result(fn, raw)
    value = canonical_result(fn, final.result)
    if not fn.decision.HasField("page"):
        return [final.result]
    # DDIR only assigns complete pages with distinct keys. The SDK keeps the results in their order.
    # The row is as Materialize wrote it.
    if len(value) != len(json.loads(driver_args)[fn.decision.page.items]):
        raise ProtocolError("expected one final value per input")
    return [dumps(result) for result in value]


def supplied(
    message: pb.Declaration | pb.Query | pb.Final, declared: Provider | Allocation | Observable | Decision
) -> Rules | None:
    """The rules of a request. A worker sends them, even if empty, exactly when the application says so."""
    if message.HasField("rules") != declared.HasField("rules"):
        raise ProtocolError("missing rules" if declared.HasField("rules") else "unexpected rules")
    return message.rules if message.HasField("rules") else None


class Policy:
    """What one owner may ask for, and the rules it must meet. The application code of a rule never runs here."""

    def __init__(self, deployed: Deployed, owner: str):
        self.deployed, self.compiler, self.owner = deployed, deployed.compiler, owner

    def bind(
        self, fn: Function, declaration: pb.Declaration, pos: int = 0, forward: pb.Declaration | None = None
    ) -> Binding:
        """Authorize a declaration. A compensation comes with the forward declaration it reverses."""
        action = self.deployed.actions.get(declaration.action)
        if action is None:
            raise ProtocolError("unauthorized action")
        if action.inverse.action != (forward.action if forward else ""):
            raise ProtocolError("expected a compensation reference")
        kind = declaration.kind
        if action.name not in (fn.maintain if kind == "maintain" else fn.commit if kind == "commit" else ()):
            raise ProtocolError("unauthorized lifecycle")
        if declaration.HasField("promote_after_ms") and (
            kind != "maintain" or action.name not in fn.commit or declaration.promote_after_ms <= 0
        ):
            raise ProtocolError("unauthorized promotion")
        delay = declaration.promote_after_ms if declaration.HasField("promote_after_ms") else -1
        key = identify(action.identity, canonical(action.target, declaration.payload, "target"))
        name = resource(action.name, key)
        request = DeclarationInput(
            MAINTAIN if kind == "maintain" else COMMIT, action.name, key, declaration.payload, delay
        )
        policies = self.release(forward) if forward else self.policies(declaration, request.kind)
        stock = []
        if provider := action.allocation.applied_by:
            # The engine counts again once this provider call has settled.
            applied = resource(provider, key)
            terms = [term for _, policy in policies if policy for term in policy.terms]
            for sampled in sorted({term.name for term in terms if term.part == FACT and term.name.startswith("@")}):
                pool, _, part = sampled[1:].partition("/")
                stock.append(StockInput(name, declaration.payload, pool, part, applied))
        return Binding(Intent(pos, name, request, 0, ""), policies, stock)

    def policies(self, declaration: pb.Declaration, kind: int) -> Policies:
        """A hold brings the rules for releasing it, because the release can outlive the workflow.

        Both come from the same rules. The release draws on balances of its own, so a pool that is
        used up cannot block it. The engine remembers what each allocation holds, so releasing one
        needs no rules.
        """
        action = self.deployed.actions[declaration.action]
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
        action = self.deployed.actions[forward.action]
        if not action.provider.HasField("rules"):
            return []
        return [(COMMIT, self.compiler.call(forward.rules, action.provider.rules, release=True))]

    def question(self, caller: Function, query: pb.Query) -> Observation:
        if query.name not in caller.observes:
            raise ProtocolError("unauthorized observation")
        obs = self.deployed.observables[query.name]
        canonical(obs.args, query.args, "observation")
        build = self.deployed.specification.build
        key = digest("observe", [build, self.owner, obs.name, obs.version, query.args])
        rules = supplied(query, obs)
        policies: Policies = []
        if rules is not None:
            policies.append((OBSERVE, self.compiler.call(rules, obs.rules, firm=False)))
        return Observation(key, obs.name, query.args, policies)

    def decision(self, fn: Function, final: pb.Final) -> Compiled | None:
        rules = supplied(final, fn.decision)
        if rules is None:
            return None
        pending = final.pending
        return self.compiler.decision(rules, fn.decision.rules, accept=pending.accept, release=pending.release)
