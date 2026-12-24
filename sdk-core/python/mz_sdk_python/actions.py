"""Run the policy and the handlers of an action, and describe how each handler ended.

The core chooses the handler and decides what its end means for the request. This module has the user's
code, its types and the clock.
"""

import inspect
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from threading import TIMEOUT_MAX, Thread
from time import monotonic

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import TypeAdapter

from mz_workflows_contracts import rules_pb2

from .codec import encode
from .declarations import Action, Pool, Take

log = logging.getLogger(__name__)


class EffectRefused(Exception):
    """An action was refused, and nothing happened.

    A workflow catches it and returns another result. A handler raises it only if the service refused for
    certain. The reason is stored with the request, so it must not contain secrets.
    """


class EffectUnknown(Exception):
    """An action may or may not have happened.

    Let it leave a workflow, which then pauses until the outcome is known. A lookup raises it if the
    service cannot tell yet. The reason is stored with the request, so it must not contain secrets.
    """


@dataclass(frozen=True)
class ActionContext:
    """What identifies a request. Send the id to the service as its idempotency key.

    A lookup gets the id that the request was sent with.
    """

    id: str
    owner: str
    key: str


type Handler[T, R] = Callable[[ActionContext, T], R]
type Policy[T] = Callable[[T], Iterable[Take]]


class BoundAction[T, R]:
    """An action with the code that this worker has for it."""

    def __init__(
        self,
        action: Action[T, R],
        apply: Handler[T, R],
        lookup: Handler[T, R] | None,
        policy: Policy[T] | None,
    ):
        if (lookup is None) != (action.lookup_every is None):
            raise ValueError(f"action {action.name}: bind lookup exactly if it declares lookup_every")
        if (policy is None) != (not action.limited_by):
            raise ValueError(f"action {action.name}: bind rules exactly if it declares limited_by")
        require_plain(apply)
        if lookup is not None:
            require_plain(lookup)
        self.action, self.apply, self.lookup, self.policy = action, apply, lookup, policy
        self.target: TypeAdapter[T] = TypeAdapter(action.target)
        self.receipt: TypeAdapter[R] = TypeAdapter(action.receipt)

    def rules(self, payload: str) -> bytes:
        """Evaluate the policy on a target of its own, and return serialized Rules."""
        if self.policy is None:
            raise LookupError(f"action {self.action.name} has no policy")
        takes = self.policy(self.target.validate_json(payload, strict=True))
        return serialize_rules(f"action {self.action.name}", takes, self.action.limited_by)

    def perform(self, run: pb.RunProvider) -> pb.ProviderResult:
        """Run the handler that the core chose, and wait for it no longer than the core allows."""
        handler = {pb.RunProvider.APPLY: self.apply, pb.RunProvider.LOOKUP: self.lookup}.get(run.kind)
        if handler is None:
            raise LookupError(f"action {self.action.name} has no handler of kind {run.kind}")
        context = ActionContext(run.operation, run.owner, run.key)
        target = self.target.validate_json(run.target, strict=True)
        # Python cannot stop a thread, so a handler can go on after its timeout. Its result does not count,
        # and a daemon does not keep the process alive.
        deadline = monotonic() + run.timeout_ms / 1000
        result = pb.ProviderResult(token=run.token, timed_out=True)

        def execute() -> None:
            nonlocal result
            try:
                answer = self._handle(handler, context, target)
            except BaseException:  # noqa: BLE001
                # A handler can exit its thread without returning, for example via SystemExit.
                answer = pb.ProviderResult(failed=True)
            answer.token = run.token
            if monotonic() <= deadline:
                result = answer

        thread = Thread(target=execute, daemon=True)
        thread.start()
        while thread.is_alive() and (remaining := deadline - monotonic()) > 0:
            thread.join(min(remaining, TIMEOUT_MAX))
        return result

    def _handle(self, handler: Handler[T, R], context: ActionContext, target: T) -> pb.ProviderResult:
        try:
            receipt = handler(context, target)
        except EffectRefused as refused:
            return pb.ProviderResult(refusal=str(refused))
        except EffectUnknown as unknown:
            return pb.ProviderResult(unknown=str(unknown))
        except Exception:
            # The message could hold anything, so only the log gets it.
            log.exception("Action %s failed", self.action.name)
            return pb.ProviderResult(failed=True)
        try:
            return pb.ProviderResult(returned=encode(self.receipt, receipt))
        except Exception:
            log.exception("Action %s returned an invalid receipt", self.action.name)
            return pb.ProviderResult(invalid=True)


def serialize_rules(where: str, takes: Iterable[Take], limited_by: tuple[Pool, ...]) -> bytes:
    """Turn what a policy returns into serialized Rules."""
    found = rules_pb2.Rules()
    for take in takes:
        # The artifact does not say which pools a policy uses, so the core cannot check this.
        if take.pool not in limited_by:
            raise ValueError(f"{where}: limited_by does not list pool {take.pool.name}")
        units = rules_pb2.Amount(constant=take.units)
        found.rules.add(take=rules_pb2.Take(pool=take.pool.name, key=take.key, units=units))
    return found.SerializeToString(deterministic=True)


def require_plain(body: Callable) -> None:
    """Reject a coroutine or generator function, because calling one does not run its body."""
    if inspect.iscoroutinefunction(body) or inspect.isgeneratorfunction(body) or inspect.isasyncgenfunction(body):
        raise TypeError("a callback is a plain function")
