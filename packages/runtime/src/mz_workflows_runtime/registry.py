"""What the runtime knows about an application, read from its artifact alone."""

from mz_workflows_contracts import application_id, decode_application
from mz_workflows_contracts.application import tracked_views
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
        self.artifact = artifact
        self.specification = decode_application(artifact)
        self.fingerprint = application_id(artifact)
        self.compiler = Compiler(self.specification)
        names = self.compiler.names
        self.functions, self.actions = names.functions, names.actions
        self.views, self.observables = names.views, names.observables
        # The action that reverses each action of a saga.
        self.inverses = {a.inverse.action: a.name for a in self.actions.values() if a.HasField("inverse")}
        self.tracked = tracked_views(names)

    def leases(self, timeout: float) -> dict[str, int]:
        """How long a worker may take in milliseconds, by action and observable. The key "" is for running code.

        A provider call gets the time it was registered with, and some more to reply. An inverse has the
        timeout of its action.
        """
        base, extra = int(timeout * 1000), 5000
        leases = {"": base}
        for name, observable in self.observables.items():
            leases[name] = max(base, observable.timeout_ms + extra)
        for name, action in self.actions.items():
            provider = self.actions[action.inverse.action].provider if action.HasField("inverse") else action.provider
            leases[name] = max(base, provider.timeout_ms + extra)
        return leases

    def local(self, action: Action) -> bool:
        return self.compiler.names.local(action)

    def resendable(self, name: str) -> bool:
        """Whether the service recognizes an operation that it has seen. An inverse goes to the same service."""
        action = self.actions[name]
        if action.HasField("inverse"):
            action = self.actions[action.inverse.action]
        return action.provider.idempotent

    def outcome(self, name: str, undo: bool) -> Schema:
        """The schema of what a provider returns. Reversing something returns null."""
        action = self.actions[name]
        return NULL if undo or action.HasField("inverse") else action.provider.receipt


def load(artifact: bytes) -> Deployed:
    """Check an artifact and index its declarations. It may lack a workflow, which only an installation needs."""
    return Deployed(artifact)
