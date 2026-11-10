"""The SDK endpoint: an HTTP service hosting workflow code.

    endpoint = Endpoint([wf], actions=[refund], tools=[track], views=[orders], code_version="v1")
    serve(endpoint, port=8765)

It never connects to Materialize: the runtime calls it. `GET /manifest` returns
the declarations, `POST /invoke` runs one round of a workflow's body, `POST /tool` and
`POST /act` run tool and action bodies, and `GET /healthz` answers liveness.
Every route but /healthz requires the protocol version header, and the bearer
secret when one is set.
"""

from __future__ import annotations

import hmac
from collections.abc import Sequence
from importlib.metadata import PackageNotFoundError, version
from typing import Any

from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from mz_agents.protocol import wire
from mz_agents.protocol.canonical import PROTOCOL_VERSION
from mz_agents.protocol.models import (
    PROTOCOL_HEADER,
    SUPPORTED_VERSIONS,
    ActRequest,
    InvokeRequest,
    Manifest,
    SdkInfo,
    ToolRequest,
)
from mz_agents.sdk.declarations import Action, Tool, View, Workflow
from mz_agents.sdk.errors import UsageError
from mz_agents.sdk.virtual import (
    check_workflows,
    each_workflow,
    handler_workflows,
    step_workflows,
    undo_workflows,
    world_views,
)
from mz_agents.sdk.invoke import NotFound, VersionMismatch, handle_invoke, run_act, run_tool
from mz_agents.sdk.timescale import scale


def _sdk_version() -> str:
    try:
        return version("mz-agents")
    except PackageNotFoundError:  # pragma: no cover - running from a source tree
        return "0.0.0"


class Endpoint:
    """The workflows, actions, tools and views one code version serves.

    Every action, tool and view a workflow uses must be listed here. `code_version`
    names this build of the code: the runtime records it on every run, and the
    endpoint refuses invocations for any other version. Change it whenever
    workflow behavior changes. With `secret`, requests must carry `Authorization: Bearer
    <secret>`.

    Raises UsageError at construction if a workflow does not have exactly one
    `@wf.run` body, two views key a relation differently, an action's `undo=`
    is not served, or an annotation cannot be resolved, rather than on the
    first request that needs it.
    """

    def __init__(self, workflows: Sequence[Workflow], *, actions: Sequence[Action] = (), tools: Sequence[Tool] = (),
                 views: Sequence[View] = (), code_version: str, secret: str | None = None) -> None:
        self.workflows = list(workflows)
        self.actions = list(actions)
        self.views = list(dict.fromkeys(views))
        # Raises at startup, not on the first read, if two views key a relation differently.
        self.relations = world_views(self.views, self.workflows)
        self.tools = list(tools)
        # By name. The first declaration of a name wins.
        self._actions = {a.name: a for a in reversed(self.actions)}
        self._tools = {t.name: t for t in reversed(self.tools)}
        unserved = sorted(f"{a.name} -> {a.undo.name}" for a in self.actions
                          if a.undo is not None and a.undo.name not in self._actions)
        if unserved:
            raise UsageError(f"undo actions are not served: {unserved}; pass them in actions=")
        self.check_workflows = [c for a in self.actions for c in check_workflows(a)]
        self.check_workflows += undo_workflows([self._actions[n] for n in dict.fromkeys(a.name for a in self.actions)])
        self.check_workflows += [h for w in self.workflows for h in handler_workflows(w, self._actions)]
        self.derived_workflows = [d for w in self.workflows for d in [*step_workflows(w), each_workflow(w)]]
        served = [*self.workflows, *self.check_workflows, *self.derived_workflows]
        self._workflows = {w.name: w for w in reversed(served)}
        clash = sorted({w.name for w in served if sum(v.name == w.name for v in served) > 1})
        if clash:
            raise UsageError(f"workflow names {clash} are declared twice, or collide with a step's derived "
                             f"workflow <workflow>.<step>")
        self.code_version = code_version
        self.secret = secret
        self._manifests: dict[float, Manifest] = {}
        # Resolve every body and annotation now, so a workflow without exactly one
        # body or a type that cannot be resolved fails at startup rather than in
        # the first request that needs it.
        for w in self._workflows.values():
            _ = w.input_type
        for a in self.actions:
            _ = a.args_type
        for t in self.tools:
            _ = t.param_types, t.result_type

    def workflow(self, name: str) -> Workflow | None:
        return self._workflows.get(name)

    def children_of(self, wf: Workflow) -> list[str]:
        """The workflows `wf` may start as children: those `ctx.child` may start,
        and the derived workflows of its user workflow's steps."""
        root = wf.origin
        derived = [d.name for d in self.derived_workflows if d.origin is root]
        if wf.is_check or wf._undo_of is not None:
            return []
        return [*root.children(self.workflows), *derived]

    def action(self, name: str) -> Action | None:
        return self._actions.get(name)

    def tool(self, name: str) -> Tool | None:
        return self._tools.get(name)

    def manifest(self) -> Manifest:
        """The declarations the runtime deploys from, built once per time scale
        (durations in it scale under Simulation)."""
        manifest = self._manifests.get(scale())
        if manifest is None:
            manifest = self._manifests[scale()] = Manifest(
                protocol=PROTOCOL_VERSION,
                sdk=SdkInfo(name="mz-agents-python", version=_sdk_version()),
                code_version=self.code_version,
                workflows=[w.decl(actions=self.actions, tools=self.tools, children=self.children_of(w))
                           for w in [*self.workflows, *self.check_workflows, *self.derived_workflows]],
                views=self.relations,
                actions=[a.decl() for a in self.actions],
                tools=[t.decl() for t in self.tools],
            )
        return manifest

    def app(self) -> Starlette:
        """The endpoint as an ASGI app, to host under a server of your choice."""
        return build_app(self)


def _error(status: int, type_: str, message: str = "", **extra: Any) -> JSONResponse:
    return JSONResponse({"error": {"type": type_, "message": message, **extra}}, status_code=status)


def _text(model: Any) -> str:
    # Python mode keeps Decimals, which wire.dumps writes as exact numbers.
    return wire.dumps(model.model_dump(by_alias=True))


def build_app(endpoint: Endpoint) -> Starlette:
    def gate(request: Request) -> JSONResponse | None:
        if request.headers.get(PROTOCOL_HEADER) not in {str(v) for v in SUPPORTED_VERSIONS}:
            return _error(426, "protocol_version", f"send {PROTOCOL_HEADER}: {PROTOCOL_VERSION}", supported=list(SUPPORTED_VERSIONS))
        if endpoint.secret is not None:
            given = request.headers.get("authorization", "")
            if not hmac.compare_digest(given, f"Bearer {endpoint.secret}"):
                return _error(401, "unauthorized")
        return None

    async def parse(request: Request, model: Any) -> Any:
        try:
            return model.model_validate(wire.loads(await request.body()))
        except (ValidationError, ValueError) as e:
            raise _BadRequest(str(e)) from e

    def handler(fn: Any) -> Any:
        async def wrapped(request: Request) -> Response:
            if (refusal := gate(request)) is not None:
                return refusal
            try:
                return Response(await fn(request), media_type="application/json")
            except _BadRequest as e:
                return _error(400, "bad_request", str(e))
            except NotFound as e:
                return _error(404, "not_found", str(e))
            except VersionMismatch as e:
                return _error(409, "code_version", str(e))

        return wrapped

    async def manifest(request: Request) -> str:
        return _text(endpoint.manifest())

    async def invoke(request: Request) -> str:
        req = await parse(request, InvokeRequest)
        # Body code is synchronous (ctx never really awaits), and a response can be
        # large, so run and serialize it off the event loop.
        return await run_in_threadpool(lambda: _text(handle_invoke(endpoint, req)))

    async def tool(request: Request) -> str:
        return _text(await run_tool(endpoint, await parse(request, ToolRequest)))

    async def act(request: Request) -> str:
        return _text(await run_act(endpoint, await parse(request, ActRequest)))

    async def healthz(request: Request) -> JSONResponse:
        return JSONResponse({"ok": True})

    return Starlette(routes=[
        Route("/manifest", handler(manifest), methods=["GET"]),
        Route("/invoke", handler(invoke), methods=["POST"]),
        Route("/tool", handler(tool), methods=["POST"]),
        Route("/act", handler(act), methods=["POST"]),
        Route("/healthz", healthz, methods=["GET"]),
    ])


class _BadRequest(Exception):
    pass


def serve(endpoint: Endpoint, *, host: str = "127.0.0.1", port: int = 8765) -> None:
    """Serves the endpoint over HTTP with uvicorn until interrupted. Binds to
    localhost by default. Pass `host="0.0.0.0"` (and set a `secret`) to accept
    connections from a runtime on another machine."""
    import uvicorn

    uvicorn.run(endpoint.app(), host=host, port=port, log_level="warning")
