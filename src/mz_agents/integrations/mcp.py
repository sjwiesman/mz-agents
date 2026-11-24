"""Calling tools served by an MCP server from a workflow. Needs `mz-agents[mcp]`.

An MCP server's read-only tools become `@tool`s, called with `ctx.tool` and
memoized per case by their arguments. Its side-effecting tools are called from
the bodies of `@action`s you write, so each effect goes through the gate with a
business key, a settle window and an idempotency key.

    helpdesk = McpServer("helpdesk", "http://127.0.0.1:8000/mcp")
    reads = helpdesk.read_tools()            # lists the server's tools now, at import


    @action("helpdesk.create_ticket", key=("order_id",), idempotency=Idempotent(ttl=timedelta(days=1)),
            undo=close_ticket, undo_args=lambda t, opened: Close(ticket_id=opened["ticket_id"]))
    async def create_ticket(args: Ticket, idempotency_key: str) -> dict:
        return await helpdesk.call("create_ticket", {**args.model_dump(), "idempotency_key": idempotency_key})


    @wf.run
    async def body(ctx: Ctx, order: Order) -> str:
        customer = await ctx.tool(reads["get_customer"], {"customer_id": order.customer_id})
        ctx.maintain(create_ticket, Ticket(order_id=ctx.key, ...))

The endpoint holds one MCP client per event loop, opened on first use and
reopened after a transport error. A server that speaks the 2026-07-28 protocol
needs no session state between calls, so the held client only saves a
connection. A stdio server is a subprocess of the endpoint process, started on
first use.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import json
import weakref
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import mcp
from mcp import types
from mcp.server.mcpserver import MCPServer

from mz_agents.protocol.models import ToolDecl
from mz_agents.sdk.declarations import Retry, Tool
from mz_agents.sdk.errors import UsageError


class McpToolError(Exception):
    """The server answered a tool call with an error result (`isError`).

    MCP does not say whether a failed call changed anything, or whether trying
    again can help. A tool body that lets this propagate is retried under its
    `retry=`. An action body decides for itself: raise OutcomeUnknownError for a
    call that may have taken effect, PermanentError for one that cannot have."""


@dataclass
class _Held:
    client: mcp.Client
    stop: asyncio.Event


class McpServer:
    """One MCP server, by Streamable HTTP URL, by `mcp.StdioServerParameters`, or, in tests, an
    in-process `MCPServer`.

    `name` prefixes the names of the tools `read_tools` declares,
    `mcp.<name>.<tool>`. `options` are passed to `mcp.Client`, for example
    `read_timeout_seconds`. Response caching is off: a call should reach the
    server only when the case has no recorded answer."""

    def __init__(self, name: str, server: str | mcp.StdioServerParameters | MCPServer, **options: Any) -> None:
        self.name = name
        self.server = server
        self.options = {"cache": None, **options}
        self._held: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Future[_Held]] = (
            weakref.WeakKeyDictionary()
        )
        self._listing: list[types.Tool] | None = None
        self._holders: set[asyncio.Task[None]] = set()  # Referenced so a held client is not collected.

    async def call(self, tool: str, arguments: dict[str, Any], *, meta: dict[str, Any] | None = None) -> Any:
        """Calls `tool` and returns its structured content, or its text when it has none.
        Raises McpToolError when the server answers with an error result. A transport
        error propagates, and the next call opens a new client."""
        client = await self._client()
        try:
            result = await client.call_tool(tool, arguments, meta=meta)
        except Exception:
            await self.aclose()
            raise
        text = "\n".join(c.text for c in result.content if isinstance(c, types.TextContent))
        if result.is_error:
            raise McpToolError(f"{self.name}.{tool}: {text}")
        return result.structured_content if result.structured_content is not None else text

    def tools(self) -> list[types.Tool]:
        """The server's tools, listed once, on first use, from a client of its own.
        Blocks, so call it at import or startup, not from a request."""
        if self._listing is None:
            with concurrent.futures.ThreadPoolExecutor(1) as pool:
                self._listing = pool.submit(asyncio.run, self._list()).result()
        return self._listing

    def read_tools(
        self, *, only: Sequence[str] | None = None, version: str = "1", retry: Retry | None = None
    ) -> dict[str, Tool[..., Any]]:
        """Declares a `@tool` for each read-only tool of the server, by MCP tool name.

        A tool is read-only when the server marks it `readOnlyHint`, or when it is
        named in `only`, which also limits the result to those names. Each takes
        one argument, the MCP arguments object, and returns what `call` returns.
        Its version is `version` and a digest of the tool's input and output
        schemas, so recorded answers stop being reused when the server changes
        what a tool takes or gives. Pass every tool to `Endpoint(tools=...)`.
        Raises UsageError for a name in `only` the server does not serve."""
        listing = {t.name: t for t in self.tools()}
        if only is not None:
            missing = sorted(set(only) - set(listing))
            if missing:
                raise UsageError(f"MCP server {self.name} serves no tools named {missing}")
            chosen = [listing[n] for n in only]
        else:
            chosen = [t for t in listing.values() if t.annotations is not None and t.annotations.read_only_hint]
        return {t.name: McpTool(self, t, version=version, retry=Retry() if retry is None else retry) for t in chosen}

    async def aclose(self) -> None:
        """Closes this event loop's client. The next call opens another."""
        held = self._held.pop(asyncio.get_running_loop(), None)
        if held is not None and held.done() and held.exception() is None:
            held.result().stop.set()

    async def _client(self) -> mcp.Client:
        loop = asyncio.get_running_loop()
        held = self._held.get(loop)
        if held is None or (held.done() and held.exception() is not None):
            held = self._held[loop] = loop.create_future()
            task = loop.create_task(self._hold(held), name=f"mcp:{self.name}")
            self._holders.add(task)
            task.add_done_callback(self._holders.discard)
        return (await asyncio.shield(held)).client

    async def _hold(self, held: asyncio.Future[_Held]) -> None:
        """Owns one client for its life: the transport is entered and exited in this task."""
        stop = asyncio.Event()
        try:
            async with mcp.Client(self.server, **self.options) as client:
                held.set_result(_Held(client, stop))
                await stop.wait()
        except Exception as e:  # noqa: BLE001
            if not held.done():
                held.set_exception(e)

    async def _list(self) -> list[types.Tool]:
        found: list[types.Tool] = []
        cursor = None
        async with mcp.Client(self.server, **self.options) as client:
            while True:
                page = await client.list_tools(cursor=cursor)
                found.extend(page.tools)
                if (cursor := page.next_cursor) is None:
                    return found


class McpTool(Tool[..., Any]):
    """A `@tool` that calls one read-only tool of an MCP server, as `McpServer.read_tools` declares it.
    `spec` is the tool as the server listed it."""

    def __init__(self, server: McpServer, spec: types.Tool, *, version: str, retry: Retry) -> None:
        async def call(arguments: dict[str, Any]) -> Any:
            return await server.call(spec.name, arguments)

        call.__name__ = call.__qualname__ = spec.name
        call.__doc__ = spec.description
        schemas = json.dumps([spec.input_schema, spec.output_schema], sort_keys=True)
        digest = hashlib.sha256(schemas.encode()).hexdigest()[:12]
        super().__init__(call, f"mcp.{server.name}.{spec.name}", version=f"{version}+{digest}", retry=retry)
        self.spec = spec

    def decl(self) -> ToolDecl:
        return (
            super()
            .decl()
            .model_copy(
                update={
                    "args_schema": {"type": "array", "prefixItems": [self.spec.input_schema]},
                    "result_schema": self.spec.output_schema or {},
                }
            )
        )
