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
from typing import Any

from mz_workflows_host import host_pb2 as pb
from pydantic import TypeAdapter

from mz_workflows_contracts import loads, rules_pb2

from .codec import encode
from .declarations import Action, Pool, Take, action_message
from .values import identify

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


class ObservationFailed(Exception):
    """A question has no answer, and asking again does not help.

    The code that asks a model raises it. The run of the agent then stops with failed. The reason is
    stored with the question, so it must not contain secrets.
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
# Reverses an action. It takes the receipt.
type Compensator[R] = Callable[[ActionContext, R], None]
# Releases a hold. It takes the latest receipt.
type Undo[R] = Callable[[ActionContext, R], None]
# Changes a hold in place. It takes the latest receipt and the new target, and returns the new receipt.
type Update[T, R] = Callable[[ActionContext, R, T], R]

NOTHING: TypeAdapter[None] = TypeAdapter(type(None))


class BoundAction[T, R]:
    """An action with the code that this worker has for it."""

    def __init__(
        self,
        action: Action[T, R],
        apply: Handler[T, R],
        lookup: Handler[T, R] | None,
        policy: Policy[T] | None,
        compensator: Compensator[R] | None = None,
        undo: Undo[R] | None = None,
        update: Update[T, R] | None = None,
    ):
        if (lookup is None) != (action.lookup_every is None):
            raise ValueError(f"action {action.name}: bind lookup exactly if it declares lookup_every")
        if (policy is None) != (not action.limited_by):
            raise ValueError(f"action {action.name}: bind rules exactly if it declares limited_by")
        if (compensator is not None) != action.compensate:
            raise ValueError(f"action {action.name}: bind compensate exactly if it declares compensate")
        if (undo is not None) != action.undo:
            raise ValueError(f"action {action.name}: bind undo exactly if it declares undo")
        if (update is not None) != action.update:
            raise ValueError(f"action {action.name}: bind update exactly if it declares update")
        for handler in (apply, lookup, compensator, undo, update):
            if handler is not None:
                require_plain(handler)
        self.action, self.apply, self.lookup, self.policy = action, apply, lookup, policy
        self.compensator, self.undo, self.update = compensator, undo, update
        self.target: TypeAdapter[T] = TypeAdapter(action.target)
        self.receipt: TypeAdapter[R] = TypeAdapter(action.receipt)
        # Only the inverse derives a key here. Any other request arrives with its key.
        self.keyed_by = _keyed_by(action) if action.compensate else None

    def rules(self, payload: str) -> bytes:
        """Evaluate the policy on a target of its own, and return serialized Rules."""
        if self.policy is None:
            raise LookupError(f"action {self.action.name} has no policy")
        takes = self.policy(self.target.validate_json(payload, strict=True))
        return serialize_rules(f"action {self.action.name}", takes, self.action.limited_by)

    def perform(self, run: pb.RunProvider) -> pb.ProviderResult:
        """Run the handler that the core chose, and wait for it no longer than the core allows."""
        context = ActionContext(run.operation, run.owner, run.key)
        if run.kind == pb.RunProvider.UNDO and (undo := self.undo) is not None:
            # The job has no target, because nothing is wanted any more.
            held = self.receipt.validate_json(run.receipt, strict=True)
            return attempt(run, lambda: undo(context, held), NOTHING)
        if run.kind == pb.RunProvider.UPDATE and (update := self.update) is not None:
            held = self.receipt.validate_json(run.receipt, strict=True)
            wanted = self.target.validate_json(run.target, strict=True)
            return attempt(run, lambda: update(context, held, wanted), self.receipt)
        handler = {pb.RunProvider.APPLY: self.apply, pb.RunProvider.LOOKUP: self.lookup}.get(run.kind)
        if handler is None:
            raise LookupError(f"action {self.action.name} has no handler of kind {run.kind}")
        target = self.target.validate_json(run.target, strict=True)
        return attempt(run, lambda: handler(context, target), self.receipt)

    def reverse(self, run: pb.RunProvider) -> pb.ProviderResult:
        """Run the compensator for a commit, which the target of the job describes."""
        if self.compensator is None or self.keyed_by is None:
            raise LookupError(f"action {self.action.name} has no compensator")
        compensator, acquired = self.compensator, loads(run.target)
        # The key of the job names the operation to reverse. The handler gets the key of the action.
        key = identify(*self.keyed_by, acquired["target"])
        context = ActionContext(run.operation, run.owner, key)
        receipt = self.receipt.validate_json(acquired["receipt"], strict=True)
        return attempt(run, lambda: compensator(context, receipt), NOTHING)


def _keyed_by(action: Action[Any, Any]) -> tuple[bytes, bytes]:
    """Keep the declaration bytes. The core orders fields and checks the key."""
    declaration = action_message(action)
    return declaration.target.SerializeToString(deterministic=True), declaration.identity.SerializeToString(
        deterministic=True
    )


def attempt[R](run: pb.RunProvider, handler: Callable[[], R], returns: TypeAdapter[R]) -> pb.ProviderResult:
    """Run a handler no longer than the core allows, and describe how it ended."""
    # Python cannot stop a thread, so a handler can go on after its timeout. Its result does not count,
    # and a daemon does not keep the process alive.
    deadline = monotonic() + run.timeout_ms / 1000
    result = pb.ProviderResult(token=run.token, timed_out=True)

    def execute() -> None:
        nonlocal result
        try:
            answer = _handle(run.name, handler, returns)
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


def _handle[R](name: str, handler: Callable[[], R], returns: TypeAdapter[R]) -> pb.ProviderResult:
    try:
        value = handler()
    except EffectRefused as refused:
        return pb.ProviderResult(refusal=str(refused))
    except EffectUnknown as unknown:
        return pb.ProviderResult(unknown=str(unknown))
    except Exception:
        # The message could hold anything, so only the log gets it.
        log.exception("%s failed", name)
        return pb.ProviderResult(failed=True)
    try:
        return pb.ProviderResult(returned=encode(returns, value))
    except Exception:
        log.exception("%s returned an invalid value", name)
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
