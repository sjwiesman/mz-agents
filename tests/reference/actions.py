"""Operation-based fixtures for comparative engine traces and benchmarks."""

import inspect
from typing import get_args, get_origin, get_type_hints

from pydantic import TypeAdapter

from mz_workflows.protocol.framed import digest
from mz_workflows.sdk.app import DEFAULT_RETRY, Action, App as SDK, Operation
from mz_workflows.sdk.policy import receipt_type


class FixtureAction(Action):
    kind: str

    def bind(self, owner: str, raw: str) -> tuple[str, str]:
        _, key = super().bind(owner, raw)
        scope = owner if self.kind == "maintain" else None
        return digest(self.kind, [self.name, scope, key]), key

    def outcome(self, clearing: bool) -> TypeAdapter:
        return self.result


class App(SDK):
    def action(self, kind=None, *, key, budget=None, calls=None, retry=DEFAULT_RETRY):
        if kind is None:
            return super().action(key=key, budget=budget, calls=calls, retry=retry)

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
            action = FixtureAction(name, key, body, TypeAdapter(payload), TypeAdapter(receipt), budget, calls, retry)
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
