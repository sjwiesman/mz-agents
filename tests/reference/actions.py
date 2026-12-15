"""Operation-based fixtures for comparative engine traces and benchmarks."""

import inspect
from dataclasses import dataclass
from typing import get_args, get_origin, get_type_hints

from pydantic import TypeAdapter

from mz_workflows.protocol.framed import digest
from mz_workflows.sdk.app import Action, App as SDK
from mz_workflows.sdk.policy import Quotes, integer, receipt_type


@dataclass(frozen=True)
class Operation[T, R]:
    """Use id to deduplicate retries and return the original receipt."""

    id: str
    owner: str
    key: str
    target: T | None
    previous: T | None
    receipt: R | None


@dataclass(frozen=True)
class Retry:
    max_attempts: int = 1
    backoff_ms: int = 1000
    timeout_ms: int = 10000
    dedup_ms: int = 0

    def __post_init__(self):
        for n in (self.max_attempts, self.backoff_ms, self.timeout_ms):
            integer(n, minimum=1)
        integer(self.dedup_ms)
        if self.dedup_ms and self.dedup_ms <= self.timeout_ms:
            raise ValueError("the deduplication window must fit a full attempt")


class FixtureAction(Action):
    async def invoke(self, ctx, target, previous, receipt):
        assert self.body
        return await self.body(Operation(ctx.id, ctx.owner, ctx.key, target, previous, receipt))

    kind: str

    def bind(self, owner: str, raw: str) -> tuple[str, str, Quotes]:
        _, key, charges = super().bind(owner, raw)
        scope = owner if self.kind == "maintain" else None
        return digest(self.kind, [self.name, scope, key]), key, charges

    def outcome(self, clearing: bool) -> TypeAdapter:
        return self.result


class App(SDK):
    def __init__(self, build):
        super().__init__(build)
        self.retries = {}

    def observable(self, *, timeout_ms=10_000, retry=None, **kwargs):
        retry = retry or Retry(timeout_ms=timeout_ms)
        register = super().observable(timeout_ms=retry.timeout_ms, **kwargs)

        def wrap(body):
            obs = register(body)
            self.retries[obs] = retry
            return obs

        return wrap

    def action(self, kind=None, *, key, budget=None, calls=None, timeout_ms=10_000, retry=None):
        retry = retry or Retry(timeout_ms=timeout_ms)
        if kind is None:
            return super().action(key=key, budget=budget, calls=calls, timeout_ms=retry.timeout_ms)

        def register(body):
            name = body.__name__
            params = list(inspect.signature(body).parameters.values())
            if (
                kind not in ("maintain", "commit")
                or not callable(key)
                or name in self.actions
                or not inspect.iscoroutinefunction(body)
                or len(params) != 1
                or params[0].kind != params[0].POSITIONAL_OR_KEYWORD
            ):
                raise ValueError("expected a unique async action with one Operation argument")
            hints = get_type_hints(body)
            annotation = hints.get(params[0].name)
            if get_origin(annotation) is not Operation:
                raise ValueError("expected Operation[Target, Receipt]")
            payload, receipt = get_args(annotation)
            if receipt_type(hints.get("return", object())) != receipt:
                raise ValueError("action must return the declared receipt type")
            action = FixtureAction(
                name, key, body, TypeAdapter(payload), TypeAdapter(receipt), budget, calls, retry.timeout_ms
            )
            self.retries[action] = retry
            action.kind = kind
            if kind == "maintain":
                action.remover = action.updater = body
            self.actions[name] = action
            return action

        return register

    def workflow(self, *, over, actions=(), maintain=(), commit=(), **kwargs):
        held = tuple(a for a in actions if a.kind == "maintain")
        for action in held:
            if any(action in f.maintained for f in self.functions.values()):
                raise ValueError("maintain requires one owning workflow")
        sent = tuple(a for a in actions if a.kind == "commit")
        return super().workflow(over=over, maintain=(*maintain, *held), commit=(*commit, *sent), **kwargs)
