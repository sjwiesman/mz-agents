"""The runtime's WebSocket listener: where workers connect.

A worker opens `GET /connect` with the subprotocol `mz-workflows.v2` and, when the runtime has a token,
`Authorization: Bearer <token>`. Both are checked before the upgrade, so a request that fails either gets
an HTTP status and no connection. An accepted connection is handed to the dispatcher, which reads its
`Hello`.
"""

from __future__ import annotations

import hmac
import http
import logging
import ssl as ssl_module
from typing import Any

from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.http11 import Request, Response

from mz_workflows.protocol import SUBPROTOCOL
from mz_workflows.protocol.session import WebSocketChannel
from mz_workflows.runtime.dispatch import Dispatcher

log = logging.getLogger("mz_workflows.runtime")

SIZE_SLACK = 64 * 1024  # Above the message limit, so the library's own limit never fires first.
PATH = "/connect"


def is_loopback(host: str) -> bool:
    import ipaddress

    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def _offered(request: Request) -> list[str]:
    return [p.strip() for value in request.headers.get_all("Sec-WebSocket-Protocol") for p in value.split(",")]


async def listen(
    dispatcher: Dispatcher,
    host: str,
    port: int,
    *,
    token: str | None = None,
    ssl: ssl_module.SSLContext | None = None,
) -> Server:
    """Starts accepting workers on `host:port` (port 0 picks a free one) and returns the server. With a
    `token`, a worker must present it as a bearer token. Raises ValueError for a host that is not loopback
    with no token: anyone who could reach the port could serve the deployed code versions."""
    if token is None and not is_loopback(host):
        raise ValueError(
            f"listening on {host} needs a token: a worker that connects is sent snapshots and action "
            f"arguments, and its answers are recorded. Set MZ_WORKFLOWS_TOKEN"
        )
    expected = None if token is None else f"Bearer {token}".encode()

    def check(connection: ServerConnection, request: Request) -> Response | None:
        if request.path.split("?", 1)[0] != PATH:
            return connection.respond(http.HTTPStatus.NOT_FOUND, f"workers connect at {PATH}\n")
        if SUBPROTOCOL not in _offered(request):
            return connection.respond(
                http.HTTPStatus.BAD_REQUEST, f"this runtime speaks the subprotocol {SUBPROTOCOL}\n"
            )
        if expected is not None:
            given = request.headers.get("Authorization", "").encode()
            if not hmac.compare_digest(given, expected):
                log.warning("refused a worker at %s: bad or missing token", connection.remote_address)
                return connection.respond(http.HTTPStatus.UNAUTHORIZED, "bad or missing bearer token\n")
        return None

    async def handler(ws: ServerConnection) -> None:
        peer: Any = ws.remote_address
        await dispatcher.serve(WebSocketChannel(ws), peer=f"{peer[0]}:{peer[1]}" if peer else "")

    return await serve(
        handler,
        host,
        port,
        subprotocols=[SUBPROTOCOL],  # ty: ignore[invalid-argument-type]
        process_request=check,
        compression=None,
        max_size=dispatcher.max_message_bytes + SIZE_SLACK,
        ping_interval=dispatcher.ping_interval,
        ping_timeout=dispatcher.ping_interval,
        ssl=ssl,
    )


def port_of(server: Server) -> int:
    """The port `server` listens on."""
    return next(iter(server.sockets)).getsockname()[1]
