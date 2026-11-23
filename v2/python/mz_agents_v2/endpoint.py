"""Declaration registration, native execution, and HTTP transport for v2."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Sequence
from typing import Any

from ._core import Invocation, protocol
from .ctx import Ctx
from .declarations import Action, Tool, View, Workflow, params
from .errors import from_core
from .values import decode, dumps, loads, normalize


class Endpoint:
    def __init__(
        self,
        workflows: Sequence[Workflow],
        *,
        actions: Sequence[Action] = (),
        tools: Sequence[Tool] = (),
        views: Sequence[View] = (),
        code_version: str,
        secret: str | None = None,
    ) -> None:
        self.workflows = {w.name: w for w in workflows}
        self.actions, self.tools = {a.name: a for a in actions}, {t.name: t for t in tools}
        if len(self.workflows) != len(workflows) or len(self.actions) != len(actions) or len(self.tools) != len(tools):
            raise ValueError("duplicate declaration name")
        if any(w.body is None for w in workflows):
            raise ValueError("every workflow needs a body")
        self.code_version, self.secret = code_version, secret
        self.views = list(views)
        for wf in workflows:
            if wf.cases is not None and wf.cases not in self.views:
                self.views.append(wf.cases)
        self._manifest = {
            "protocol": 1,
            "sdk": {"name": "mz-agents-python-v2", "version": "0.0.1"},
            "code_version": code_version,
            "workflows": [self._workflow_decl(wf) for wf in workflows],
            "views": [v.decl() for v in self.views],
            "actions": [a.decl() for a in actions],
            "tools": [t.decl() for t in tools],
        }

        self._manifest = _protocol(
            "prepare_manifest",
            manifest=self._manifest,
            checks=[a.name for a in actions if a.check is not None],
            revisits=[w.name for w in workflows if w.revisit_body is not None],
        )
        self._virtual_bodies()

    def _virtual_bodies(self) -> None:
        for decl in self._manifest["workflows"]:
            if decl["name"] in self.workflows:
                continue
            wf = Workflow(decl["name"])
            if decl["check"] is not None:
                action = self.actions[decl["check"]["action"]]
                wf.run(_check_body(action))
            elif decl["undo"] is not None:
                wf.run(_undo_body(self.actions[decl["undo"]["action"]]))
            else:
                original = self.workflows[decl["revisit"]["workflow"]]
                wf.run(original.revisit_body)
            self.workflows[wf.name] = wf

    def _workflow_decl(self, wf: Workflow) -> dict:
        children = (
            [name for name in self.workflows if name != wf.name]
            if wf.children is None
            else [c if isinstance(c, str) else c.name for c in wf.children]
        )
        return {
            "name": wf.name,
            "cases": None if wf.cases is None else wf.cases.decl(),
            "check": None,
            "undo": None,
            "revisit": None,
            "uses": {"actions": list(self.actions), "tools": list(self.tools), "children": children},
        }

    def manifest(self) -> dict:
        # Return an owned copy so callers cannot mutate the registered declarations.
        return loads(dumps(self._manifest))

    def invoke(self, request: dict | str) -> dict:
        request_json = request if isinstance(request, str) else dumps(request)
        request = loads(request_json)
        try:
            core = Invocation(request_json, dumps(self._manifest))
        except ValueError as error:
            raise from_core(loads(str(error))) from error
        wf = self.workflows[request["workflow"]]
        ctx = Ctx(core, wf, request)
        ctx.actions = self.actions

        def run() -> Any:
            inp = decode(wf.input_type, ctx.unwrap(ctx.send("input")))
            result = wf.body(ctx, inp)
            return result

        result = ctx.capture(run)
        if result["status"] == "ready" and any(p.required and not p.awaited for p in ctx.pending):
            result = {
                "status": "failed",
                "error": {"type": "UsageError", "message": "an SDK operation was never awaited"},
            }
        if result["status"] != "ready":
            ctx.send("stop", outcome=result)
        return ctx.unwrap(ctx.send("finish", output=result.get("value")))

    async def execute(self, kind: str, request: dict) -> dict:
        """Only native I/O execution stays here; decoding failures cannot run the body."""
        _protocol("validate_body_request", kind=kind, request=request)
        declaration = (self.actions if kind == "act" else self.tools).get(
            request.get("action" if kind == "act" else "tool")
        )
        if declaration is None:
            raise LookupError("unknown action or tool")
        try:
            if kind == "act":
                args = [declaration.decode(request["args"]), request["idempotency_key"]]
            else:
                if request["version"] != declaration.version:
                    raise LookupError("tool version mismatch")
                types, args = params(declaration.fn), request["args"]
                if len(types) != len(args):
                    raise ValueError("wrong tool argument count")
                args = [decode(tp, arg) for tp, arg in zip(types, args, strict=True)]
        except Exception as error:  # noqa: BLE001 - invalid input is permanent
            return _failure(error, _classification(kind, "decode", error, declaration.decl()))
        try:
            if inspect.iscoroutinefunction(declaration.fn):
                result = await declaration.fn(*args)
            else:
                result = await asyncio.to_thread(declaration.fn, *args)
                if inspect.isawaitable(result):
                    result = await result
        except Exception as error:  # noqa: BLE001 - unclassified body failure
            cls = _classification(kind, "body", error, declaration.decl())
            return _failure(error, cls)
        try:
            return {"status": "ok", "result": normalize(result)}
        except Exception as error:  # noqa: BLE001 - never retry a successful action for an invalid result
            return {"status": "ok", "result": None} if kind == "act" else _failure(error, "permanent")

    def app(self):
        from .transport import build_app

        return build_app(self)


def _failure(error: Exception, classification: str) -> dict:
    return {
        "status": "error",
        "class": classification,
        "error": {"type": type(error).__name__, "message": str(error), "traceback": None},
    }


def serve(endpoint: Endpoint, *, host: str = "127.0.0.1", port: int = 8765) -> None:
    import uvicorn

    uvicorn.run(endpoint.app(), host=host, port=port)


def _protocol(op: str, **fields: Any) -> Any:
    result = loads(protocol(dumps({"op": op, **fields})))
    if result["status"] == "failed":
        raise ValueError(result["error"]["message"])
    return result["value"]


def _classification(kind: str, stage: str, error: Exception, declaration: dict) -> str:
    return _protocol(
        "classify_failure",
        kind=kind,
        stage=stage,
        error_kind=type(error).__name__,
        idempotent=declaration.get("idempotency", {}).get("kind") == "idempotent",
    )


def _check_body(action: Action):
    async def check(ctx: Ctx, inp: Any) -> bool:
        result = action.check(ctx, action.decode(inp["args"]))
        if inspect.isawaitable(result):
            result = await result
        if not isinstance(result, bool):
            raise TypeError("hold_while must return bool")
        return result

    return check


def _undo_body(action: Action):
    async def undo(ctx: Ctx, inp: Any) -> None:
        args, result = action.decode(inp["args"]), decode(action.output_type, inp["result"])
        undo_args = args if action.undo_args is None else action.undo_args(args, result)
        await ctx.act(action.undo, undo_args, compensates=inp["effect_id"])

    return undo
