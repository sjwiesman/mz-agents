"""ASGI transport; protocol evaluation remains inside the Rust-backed endpoint."""

from __future__ import annotations

import hmac
from functools import partial
from typing import TYPE_CHECKING

from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from .errors import MzAgentsError
from .values import dumps, loads

if TYPE_CHECKING:
    from .endpoint import Endpoint


def _error(status: int, kind: str, message: str = "", **extra) -> Response:
    return Response(
        dumps({"error": {"type": kind, "message": message, **extra}}), status_code=status, media_type="application/json"
    )


def _gate(endpoint: Endpoint, request: Request) -> Response | None:
    if request.headers.get("Mz-Agents-Protocol") != "1":
        return _error(426, "protocol_version", supported=[1])
    if endpoint.secret is not None and not hmac.compare_digest(
        request.headers.get("authorization", ""), f"Bearer {endpoint.secret}"
    ):
        return _error(401, "unauthorized")
    return None


async def _dispatch(endpoint: Endpoint, request: Request):
    if request.url.path == "/manifest":
        return endpoint.manifest()
    text = (await request.body()).decode()
    if request.url.path == "/invoke":
        return await run_in_threadpool(endpoint.invoke, text)
    return await endpoint.execute(request.url.path[1:], loads(text))


async def _handle(endpoint: Endpoint, request: Request) -> Response:
    refusal = _gate(endpoint, request)
    if refusal is not None:
        return refusal
    try:
        value = await _dispatch(endpoint, request)
        return Response(dumps(value), media_type="application/json")
    except MzAgentsError as error:
        status, kind = {"VersionMismatch": (409, "code_version"), "NotFound": (404, "not_found")}.get(
            error.kind, (400, "bad_request")
        )
        return _error(status, kind, str(error))
    except (ValueError, TypeError, KeyError) as error:
        return _error(400, "bad_request", str(error))
    except LookupError as error:
        return _error(404, "not_found", str(error))


async def _healthz(request: Request) -> Response:
    return Response(dumps({"ok": True}), media_type="application/json")


def build_app(endpoint: Endpoint) -> Starlette:
    handler = partial(_handle, endpoint)
    routes = [Route("/healthz", _healthz, methods=["GET"])]
    routes.extend(
        Route(path, handler, methods=[method])
        for path, method in [("/manifest", "GET"), ("/invoke", "POST"), ("/act", "POST"), ("/tool", "POST")]
    )
    return Starlette(routes=routes)
