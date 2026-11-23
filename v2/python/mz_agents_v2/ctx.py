"""Python awaitables and callback execution. State transitions belong to Rust."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Generator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Generic, TypeVar

from ._core import Invocation
from .declarations import Action, Step, Tool, View, Workflow, params, result_type
from .errors import EffectFailedError, RoundStop, UsageError, from_core
from .values import decode, dumps, loads, milliseconds, normalize, schema, timestamp

T = TypeVar("T")


def failure(error: Exception) -> dict:
    return {"status": "failed", "error": {"type": type(error).__name__, "message": str(error)}}


def drive(value: Any) -> Any:
    if not inspect.iscoroutine(value):
        return value
    try:
        value.send(None)
    except StopIteration as stop:
        return stop.value
    finally:
        value.close()
    raise UsageError("workflow bodies may only await SDK operations")


class Pending(Generic[T]):
    def __init__(self, ctx: Ctx, evaluate: Callable[[], dict], output: Any = Any, *, required: bool = True) -> None:
        self.ctx, self.evaluate, self.output = ctx, evaluate, output
        self.awaited, self.required = False, required
        self.convert: Callable[[Any], Any] = lambda value: decode(self.output, value)
        ctx.pending.append(self)

    def __await__(self) -> Generator[Any, None, T]:
        self.awaited = True
        return self.convert(self.ctx.unwrap(self.evaluate()))
        yield  # The host coroutine resolves synchronously from its invocation snapshot.


class EffectHandle(Pending[T]):
    def __init__(self, ctx: Ctx, descriptor: dict, output: Any, timeout: timedelta | None) -> None:
        self.descriptor = descriptor
        self.effect_id, self.issue, self.action = (descriptor[k] for k in ("effect_id", "issue", "action"))
        super().__init__(
            ctx,
            lambda: ctx.send("await_effect", **descriptor, timeout_ms=milliseconds(timeout)),
            output,
            required=False,
        )


@dataclass
class Iteration:
    item: Any
    index: int
    state: Any
    stopped: bool = False

    def stop(self) -> None:
        self.stopped = True


class Iterations:
    def __init__(self, ctx: Ctx, command: dict, init: Any) -> None:
        self.ctx, self.command, self.initial = ctx, command, init
        self.token: int | None = None
        self.current: Iteration | None = None
        self.state = init

    def __aiter__(self) -> Iterations:
        return self

    async def __anext__(self) -> Iteration:
        if self.token is None:
            self.token = self.ctx.unwrap(self.ctx.send(**self.command))["token"]
        if self.current is not None:
            self.ctx.unwrap(
                self.ctx.send(
                    "close_iteration", token=self.token, state=normalize(self.current.state), stop=self.current.stopped
                )
            )
            self.current = None
        next_ = self.ctx.unwrap(self.ctx.send("next_iteration", token=self.token))
        self.state = (
            decode(type(self.initial), next_["state"])
            if hasattr(type(self.initial), "model_fields")
            else next_["state"]
        )
        if next_["done"]:
            raise StopAsyncIteration
        self.current = Iteration(next_["item"], next_["index"], self.state)
        return self.current


@dataclass(frozen=True)
class Events:
    ctx: Ctx
    name: str

    def values(self) -> list[Any]:
        return self.ctx.unwrap(self.ctx.send("events", name=self.name))

    def __iter__(self):
        return iter(self.values())


class Ctx:
    def __init__(self, core: Invocation, workflow: Workflow, request: dict) -> None:
        self.core, self.workflow, self.request = core, workflow, request
        self.key = request["case_id"]
        self.now = datetime.fromtimestamp(request["read_at"] / 1000, tz=UTC)
        self.reason = request["reason"]
        self.pending: list[Pending] = []
        self.control: dict | None = None
        self.actions: dict[str, Action] = {}

    def send(self, op: str, **fields: Any) -> dict:
        return loads(self.core.dispatch(dumps({"op": op, **fields})))

    def unwrap(self, outcome: dict) -> Any:
        match outcome["status"]:
            case "ready":
                return outcome["value"]
            case "failed":
                raise from_core(outcome["error"])
            case "needs" | "waiting":
                self.control = self.control or outcome
                raise RoundStop(outcome)
            case _:
                raise UsageError("host operation not completed")

    def capture(self, fn: Callable[[], Any]) -> dict:
        parent, self.control = self.control, None
        try:
            try:
                value = drive(fn())
                result = {"status": "ready", "value": normalize(value)}
            except RoundStop as stop:
                result = stop.outcome
            except Exception as error:  # noqa: BLE001 - serialize user failures at the host boundary
                result = failure(error)
            return self.control or result
        finally:
            self.control = parent

    def _pending(self, op: str, output: Any = Any, **fields: Any) -> Pending:
        return Pending(self, lambda: self.send(op, **fields), output)

    def read(self, view: View[T], key: Any = None, *, fields: Sequence[str] | None = None) -> T | None:
        value = self.unwrap(self.send("read", relation=view.relation, key=key, fields=fields))
        if value is None:
            return None
        if fields is None or set(fields) == set(view.columns):
            return decode(view.row, value)
        data = {name: decode(view.row.model_fields[name].annotation, item) for name, item in value.items()}
        model = view.row.model_construct(_fields_set=set(data), **data)
        for name in view.columns:
            if name not in data:
                model.__dict__.pop(name, None)
        return model

    def get(self, view: View[T], key: Any = None, *, fields: Sequence[str] | None = None) -> T:
        row = self.read(view, key, fields=fields)
        if row is None:
            self.unwrap(self.send("until", relation=view.relation, key=key, fields=fields, name="get"))
        return row

    def model(
        self,
        prompt: str | list,
        *,
        output: Any = Any,
        model: str = "default",
        key: str | None = None,
        timeout: timedelta | None = None,
        params: dict | None = None,
        salt: str | None = None,
    ) -> Pending:
        messages = [{"role": "user", "content": prompt}] if isinstance(prompt, str) else prompt
        return self._pending(
            "model",
            output,
            messages=normalize(messages, identity=True),
            output_schema=schema(output) or None,
            model=model,
            key=key,
            timeout_ms=milliseconds(timeout),
            params=normalize(params or {}, identity=True),
            salt=salt,
        )

    def tool(
        self, tool: Tool[T], *args: Any, timeout: timedelta | None = None, fresh_for: timedelta | None = None
    ) -> Pending[T]:
        return self._pending(
            "tool",
            result_type(tool.fn),
            name=tool.name,
            args=normalize(args, identity=True),
            timeout_ms=milliseconds(timeout),
            fresh_for_ms=milliseconds(fresh_for),
        )

    def approval(
        self,
        name: str,
        *,
        show: Any,
        material: Sequence[str] | None = None,
        queue: str = "default",
        timeout: timedelta | None = None,
    ) -> Pending:
        return self._pending(
            "approval",
            name=name,
            show=normalize(show, identity=True),
            material=material,
            queue=queue,
            timeout_ms=milliseconds(timeout),
        )

    def act(
        self,
        action: Action,
        args: Any,
        *,
        timeout: timedelta | None = None,
        reissue: EffectFailedError | None = None,
        compensates: str | None = None,
    ) -> EffectHandle:
        args = action.decode(normalize(args))
        descriptor = self.unwrap(
            self.send(
                "declare_effect",
                action=action.name,
                args=normalize(args, identity=True, keep=action.key),
                value=None if action.value is None else action.value(args),
                reissue=None if reissue is None else reissue.data,
                compensates=compensates,
            )
        )
        return EffectHandle(self, descriptor, action.output_type, timeout)

    def undo(self) -> Pending:
        def compensate(entry: dict) -> Pending:
            def evaluate() -> dict:
                original = self.actions[entry["action"]]
                args = original.decode(entry["args"])
                result = decode(original.output_type, entry["result"])
                mapped = args if original.undo_args is None else original.undo_args(args, result)
                handle = self.act(original.undo, mapped, compensates=entry["effect_id"])
                return handle.evaluate()

            return Pending(self, evaluate)

        def evaluate() -> dict:
            plan = self.send("undo_plan")
            if plan["status"] != "ready":
                return plan
            group = self._group("sequence", [compensate(entry) for entry in plan["value"]])
            group.awaited = True
            return group.evaluate()

        return Pending(self, evaluate)

    def child(
        self,
        workflow: str | Workflow,
        case_id: str,
        input: Any = None,
        *,
        output: Any = Any,
        timeout: timedelta | None = None,
        retain: timedelta | None = None,
    ) -> Pending:
        return self._pending(
            "child",
            output,
            workflow=workflow if isinstance(workflow, str) else workflow.name,
            case_id=case_id,
            input=normalize(input),
            timeout_ms=milliseconds(timeout),
            retain_ms=milliseconds(retain),
        )

    def step(self, step: Step[T], *args: Any, key: Any = None, timeout: timedelta | None = None) -> Pending[T]:
        def evaluate() -> dict:
            if step.workflow is not self.workflow:
                return failure(UsageError("step belongs to another workflow"))
            types = params(step.fn)[1:]
            if len(types) != len(args):
                return failure(UsageError("wrong step argument count"))
            started = self.send(
                "begin_step",
                name=step.name,
                args=normalize(args, identity=True),
                key=key,
                timeout_ms=milliseconds(timeout),
            )
            if started["status"] != "execute":
                return started
            outcome = self.capture(
                lambda: step.fn(self, *(decode(tp, normalize(arg)) for tp, arg in zip(types, args, strict=True)))
            )
            return self.send("complete_step", token=started["token"], outcome=outcome)

        return Pending(self, evaluate, result_type(step.fn))

    def _group(self, kind: str, items: Sequence[Pending | None], name: str | None = None) -> Pending:
        for item in items:
            if item is not None:
                item.awaited = True

        def evaluate() -> dict:
            started = self.send("begin_group", kind=kind, count=len(items), name=name)
            if started["status"] != "execute":
                return started
            token, index = started["token"], 0
            while True:
                item = items[index]
                try:
                    result = {"status": "ready", "value": None} if item is None else item.evaluate()
                except Exception as error:  # noqa: BLE001 - user callbacks can fail during preparation
                    result = failure(error)
                result = self.send("advance_group", token=token, outcome=result)
                if result["status"] != "next":
                    return result
                index = result["index"]

        return Pending(self, evaluate)

    def all(self, *items: Pending | None) -> Pending:
        pending = self._group("all", items)
        pending.convert = lambda values: tuple(
            None if item is None else item.convert(value) for item, value in zip(items, values, strict=True)
        )
        return pending

    def first(self, *items: Pending, name: str) -> Pending:
        pending = self._group("first", items, name)
        pending.convert = lambda value: (value[0], items[value[0]].convert(value[1]))
        return pending

    def sleep(self, duration: timedelta, *, name: str) -> Pending:
        return self._pending("sleep", name=name, duration_ms=milliseconds(duration))

    def sleep_until(self, until: datetime, *, name: str) -> Pending:
        return self._pending("sleep", name=name, until_ms=timestamp(until))

    def signal(self, name: str, *, timeout: timedelta | None = None) -> Pending:
        return self._pending("signal", name=name, timeout_ms=milliseconds(timeout))

    def until(
        self, view: View, key: Any, predicate: Callable, *, name: str = "until", timeout: timedelta | None = None
    ) -> Pending:
        def evaluate() -> dict:
            captured = self.capture(lambda: self.read(view, key))
            if captured["status"] != "ready":
                return captured
            row = decode(view.row, captured["value"]) if captured["value"] is not None else None
            if row is not None and predicate(row):
                return {"status": "ready", "value": normalize(row)}
            return self.send("until", relation=view.relation, key=key, name=name, timeout_ms=milliseconds(timeout))

        return Pending(self, evaluate, view.row | None)

    def keep_open(self, duration: timedelta | None = None, *, until: datetime | None = None) -> None:
        self.unwrap(
            self.send(
                "keep_open", duration_ms=milliseconds(duration), until_ms=None if until is None else timestamp(until)
            )
        )

    def events(self, name: str) -> Events:
        return Events(self, name)

    def each(self, name: str, items: Sequence | Events, *, init: Any) -> Iterations:
        return Iterations(
            self,
            {
                "op": "begin_each",
                "name": name,
                "items": None if isinstance(items, Events) else normalize(items),
                "events": items.name if isinstance(items, Events) else None,
                "init": normalize(init),
            },
            init,
        )

    def loop(self, name: str, *, init: Any) -> Iterations:
        return Iterations(self, {"op": "begin_loop", "name": name, "init": normalize(init)}, init)

    def log(self, msg: str, *, level: str = "info", **fields: Any) -> None:
        self.unwrap(self.send("log", msg=msg, level=level, fields=normalize(fields)))
