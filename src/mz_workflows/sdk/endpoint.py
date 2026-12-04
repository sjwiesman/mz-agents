"""The HTTP server that runs your workflow code for the runtime.

    endpoint = Endpoint([wf], actions=[refund], observables=[track], views=[orders], code_version="v1")
    serve(endpoint, port=8765)

It never connects to Materialize: the runtime calls it. `GET /manifest` returns
the declarations, `POST /invoke` runs one round of each workflow body in a batch,
`POST /observe` runs a batch of observable bodies, `POST /act` runs one action body, and
`GET /healthz` answers liveness. A batch is `{"protocol", "deadline_ms",
"requests": [...]}`, answered `{"protocol", "results": [...]}` in order.
Every route but /healthz requires the protocol version header, and the bearer
secret when one is set.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import hmac
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from importlib.metadata import PackageNotFoundError, version
from typing import Any

from pydantic import BaseModel, ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from mz_workflows.protocol import wire
from mz_workflows.protocol.canonical import PROTOCOL_VERSION
from mz_workflows.protocol.models import (
    MAX_BATCH,
    PROTOCOL_HEADER,
    SUPPORTED_VERSIONS,
    ActRequest,
    Manifest,
    SdkInfo,
)
from mz_workflows.sdk.declarations import _UNTYPED, Action, Observable, View, Workflow
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.invoke import NotFound, VersionMismatch, invoke_batch, observe_batch, run_act
from mz_workflows.sdk.timescale import scale
from mz_workflows.sdk.virtual import check_workflows, undo_workflows, world_views


def _sdk_version() -> str:
    try:
        return version("mz-workflows")
    except PackageNotFoundError:  # pragma: no cover - running from a source tree
        return "0.0.0"


class Endpoint:
    """The workflows, actions, observables and views that one version of your code offers.

    Every action, observable and view a workflow uses must be listed here. `code_version`
    names this build of the code: the runtime records it on every run, and the
    endpoint refuses invocations for any other version. Change it whenever
    workflow behavior changes. With `secret`, requests must carry `Authorization: Bearer
    <secret>`.

    Raises UsageError at construction if a workflow does not have exactly one
    `@wf.run` body, two views key a relation differently, an action's `undo=`
    is not served, or an annotation cannot be resolved, rather than on the
    first request that needs it.
    """

    def __init__(
        self,
        workflows: Sequence[Workflow],
        *,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        code_version: str,
        secret: str | None = None,
    ) -> None:
        self.workflows = list(workflows)
        self.actions = list(actions)
        self.views = list(dict.fromkeys(views))
        # Raises at startup, not on the first read, if two views key a relation differently.
        self.relations = world_views(self.views, self.workflows)
        self.observables = list(observables)
        # By name. The first declaration of a name wins.
        self._actions = {a.name: a for a in reversed(self.actions)}
        self._observables = {t.name: t for t in reversed(self.observables)}
        unserved = sorted(
            f"{a.name} -> {a.undo.name}"
            for a in self.actions
            if a.undo is not None and a.undo.name not in self._actions
        )
        if unserved:
            raise UsageError(f"undo actions are not served: {unserved}; pass them in actions=")
        unserved = sorted(
            f"{a.name} -> {a.update.name}"
            for a in self.actions
            if a.update is not None and a.update.name not in self._actions
        )
        if unserved:
            raise UsageError(f"update actions are not served: {unserved}; pass them in actions=")
        mismatched = sorted(
            f"{a.name} -> {a.update.name}"
            for a in self.actions
            if a.update is not None
            and _UNTYPED not in (a.result_type, a.update.result_type)
            and a.result_type != a.update.result_type
        )
        if mismatched:
            raise UsageError(
                f"update actions return another type than the action they update: {mismatched}; an update's "
                f"result becomes the effect's, which a later update or undo is built from"
            )
        checks = [c for a in self.actions for c in check_workflows(a)]
        unique_actions = [self._actions[name] for name in dict.fromkeys(a.name for a in self.actions)]
        undos = undo_workflows(unique_actions)
        self.virtual_workflows = [*checks, *undos]
        served = [*self.workflows, *self.virtual_workflows]
        self._workflows = {w.name: w for w in reversed(served)}
        counts = Counter(w.name for w in served)
        clash = sorted(name for name, count in counts.items() if count > 1)
        if clash:
            raise UsageError(f"workflow names {clash} are declared twice")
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
        for t in self.observables:
            _ = t.param_types, t.result_type

    def workflow(self, name: str) -> Workflow | None:
        return self._workflows.get(name)

    def children_of(self, wf: Workflow) -> list[str]:
        """The workflows `wf` may start with `ctx.child`."""
        if wf.is_check or wf._undo_of is not None:
            return []
        return wf.origin.children(self.workflows)

    def action(self, name: str) -> Action | None:
        return self._actions.get(name)

    def observable(self, name: str) -> Observable | None:
        return self._observables.get(name)

    def manifest(self) -> Manifest:
        """The declarations the runtime deploys from, built once per time scale
        (durations in it scale under Simulation)."""
        manifest = self._manifests.get(scale())
        if manifest is None:
            manifest = self._manifests[scale()] = Manifest(
                protocol=PROTOCOL_VERSION,
                sdk=SdkInfo(name="mz-workflows-python", version=_sdk_version()),
                code_version=self.code_version,
                workflows=[
                    w.decl(actions=self.actions, observables=self.observables, children=self.children_of(w))
                    for w in [*self.workflows, *self.virtual_workflows]
                ],
                views=self.relations,
                actions=[a.decl() for a in self.actions],
                observables=[t.decl() for t in self.observables],
            )
        return manifest

    def app(self) -> Starlette:
        """The endpoint as an ASGI app, to host under a server of your choice."""
        return build_app(self)


def _error(status: int, type_: str, message: str = "", **extra: Any) -> JSONResponse:
    return JSONResponse({"error": {"type": type_, "message": message, **extra}}, status_code=status)


def _text(model: BaseModel) -> str:
    # Python mode keeps Decimals, which wire.dumps writes as exact numbers.
    return wire.dumps(model.model_dump(by_alias=True))


def _gate(endpoint: Endpoint, request: Request) -> JSONResponse | None:
    if request.headers.get(PROTOCOL_HEADER) not in {str(v) for v in SUPPORTED_VERSIONS}:
        return _error(
            426,
            "protocol_version",
            f"send {PROTOCOL_HEADER}: {PROTOCOL_VERSION}",
            supported=list(SUPPORTED_VERSIONS),
        )
    if endpoint.secret is not None:
        given = request.headers.get("authorization", "")
        if not hmac.compare_digest(given, f"Bearer {endpoint.secret}"):
            return _error(401, "unauthorized")
    return None


async def _parse[M: BaseModel](request: Request, model: type[M]) -> M:
    try:
        return model.model_validate(wire.loads(await request.body()))
    except (ValidationError, ValueError) as e:
        raise _BadRequest(str(e)) from e


async def _batch(request: Request) -> tuple[list[Any], float | None]:
    """A batch's requests, still JSON (each is validated as its item runs), and
    its deadline as a `time.monotonic()` instant."""
    try:
        body = wire.loads(await request.body())
    except ValueError as e:
        raise _BadRequest(str(e)) from e
    if not isinstance(body, dict) or set(body) - {"protocol", "deadline_ms", "requests"}:
        raise _BadRequest("a batch is {protocol, deadline_ms, requests}")
    requests, deadline_ms = body.get("requests"), body.get("deadline_ms")
    if body.get("protocol") not in SUPPORTED_VERSIONS or not isinstance(requests, list):
        raise _BadRequest("a batch needs a supported protocol and a list of requests")
    if deadline_ms is not None and (type(deadline_ms) is not int or deadline_ms < 0):
        raise _BadRequest("deadline_ms must be a count of milliseconds")
    if len(requests) > MAX_BATCH:
        raise _TooLarge(f"{len(requests)} requests; a batch carries at most {MAX_BATCH}")
    return requests, None if deadline_ms is None else time.monotonic() + deadline_ms / 1000


def _results(results: list[dict[str, Any]]) -> str:
    return wire.dumps({"protocol": PROTOCOL_VERSION, "results": results})


def _handler(
    endpoint: Endpoint,
    fn: Callable[[Request], Awaitable[str]],
) -> Callable[[Request], Awaitable[Response]]:
    async def wrapped(request: Request) -> Response:
        if (refusal := _gate(endpoint, request)) is not None:
            return refusal
        try:
            return Response(await fn(request), media_type="application/json")
        except _BadRequest as e:
            return _error(400, "bad_request", str(e))
        except _TooLarge as e:
            return _error(413, "too_large", str(e))
        except NotFound as e:
            return _error(404, "not_found", str(e))
        except VersionMismatch as e:
            return _error(409, "code_version", str(e))

    return wrapped


def build_app(endpoint: Endpoint) -> Starlette:
    async def manifest(request: Request) -> str:
        return _text(endpoint.manifest())

    async def invoke(request: Request) -> str:
        reqs, deadline = await _batch(request)
        # Body code is synchronous (ctx never really awaits), and responses can be
        # large, so run and serialize the batch off the event loop, in one hop, in
        # this request's context (the time scale is a context variable).
        work = functools.partial(
            contextvars.copy_context().run, lambda: _results(invoke_batch(endpoint, reqs, deadline))
        )
        return await asyncio.get_running_loop().run_in_executor(None, work)

    async def observe(request: Request) -> str:
        reqs, deadline = await _batch(request)
        return _results(await observe_batch(endpoint, reqs, deadline))

    async def act(request: Request) -> str:
        return _text(await run_act(endpoint, await _parse(request, ActRequest)))

    async def healthz(request: Request) -> JSONResponse:
        return JSONResponse({"ok": True})

    return Starlette(
        routes=[
            Route("/manifest", _handler(endpoint, manifest), methods=["GET"]),
            Route("/invoke", _handler(endpoint, invoke), methods=["POST"]),
            Route("/observe", _handler(endpoint, observe), methods=["POST"]),
            Route("/act", _handler(endpoint, act), methods=["POST"]),
            Route("/healthz", healthz, methods=["GET"]),
        ]
    )


class _BadRequest(Exception):
    """A request the endpoint cannot read."""

    pass


class _TooLarge(Exception):
    """A request that is too big."""

    pass


def serve(endpoint: Endpoint, *, host: str = "127.0.0.1", port: int = 8765) -> None:
    """Serves the endpoint over HTTP with uvicorn until interrupted. Binds to
    localhost by default. Pass `host="0.0.0.0"` (and set a `secret`) to accept
    connections from a runtime on another machine."""
    import uvicorn

    uvicorn.run(endpoint.app(), host=host, port=port, log_level="warning")
