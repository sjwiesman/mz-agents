"""What the runtime knows about an application, read from its artifact alone."""

from mz_workflows_contracts import ContractError, application_id, decode_application
from mz_workflows_contracts.application_pb2 import Action, Function
from mz_workflows_contracts.schema_pb2 import Schema, Type

from .rules import Compiler

NULL = Schema(root=Type(scalar=Type.NULL))


def driver(fn: Function) -> str:
    """The view whose rows start a function. A compute has none."""
    return fn.workflow.over or fn.decision.over


class Deployed:
    """The declarations of one checked artifact by name. They hold no code and no reference to any."""

    def __init__(self, artifact: bytes):
        self.specification = decode_application(artifact)
        self.fingerprint = application_id(artifact)
        self.compiler = Compiler(self.specification)
        names = self.compiler.names
        self.functions, self.actions = names.functions, names.actions
        self.views, self.observables = names.views, names.observables
        # The action that reverses each action of a saga.
        self.inverses = {a.inverse.action: a.name for a in self.actions.values() if a.HasField("inverse")}
        self.tracked = self._tracked()

    def local(self, action: Action) -> bool:
        """The engine carries out an allocation itself, and so its inverse."""
        return action.HasField("allocation") or (
            action.HasField("inverse") and self.actions[action.inverse.action].HasField("allocation")
        )

    def outcome(self, name: str, undo: bool) -> Schema:
        """The schema of what a provider returns. Reversing something returns null."""
        action = self.actions[name]
        return NULL if undo or action.HasField("inverse") else action.provider.receipt

    def _tracked(self) -> set[str]:
        """Every view that can authorize a decision or a local settlement.

        The engine settles those without asking a worker again, so it has to notice each change to
        what they depend on. It cannot do that for the result of a workflow or an answer that expires.
        """
        found = set()
        for root in self.functions.values():
            acts = any(self.local(self.actions[name]) for name in (*root.maintain, *root.commit))
            # The caller of a compute lists its allocations, so the workflow covers them.
            if not driver(root) or not (acts or root.HasField("decision")):
                continue
            found.add(driver(root))
            pending, seen = [root.name], set()
            while pending:
                name = pending.pop()
                if name in seen:
                    continue
                seen.add(name)
                fn = self.functions[name]
                if any(not self.functions[output].HasField("decision") for output in fn.outputs):
                    raise ContractError(
                        f"{root.name}: allocations require direct views or final outputs, including in computes"
                    )
                if any(self.observables[observed].ttl_ms for observed in fn.observes):
                    raise ContractError(f"{root.name}: allocations cannot depend on expiring observations")
                found.update(fn.views)
                pending.extend(fn.calls)
        return found


def load(artifact: bytes) -> Deployed:
    """Check an artifact and index its declarations. It may lack a workflow, which only an installation needs."""
    return Deployed(artifact)
