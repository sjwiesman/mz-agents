"""Call the tools an MCP server serves from a materialized agent. Needs `mz-workflows[mcp]`.

An MCP server's read-only tools become `@observable`s, called with `ctx.observe` and
recorded per case by their arguments. Its side-effecting tools are called from
the bodies of `@action`s you write, so each effect goes through the gate with a
business key, a settle window and an idempotency key.

    helpdesk = McpServer("helpdesk", "http://127.0.0.1:8931/mcp")
    READS = helpdesk.observables()  # Lists the server's tools now, at import.

    @action("helpdesk.create_ticket", key=("order_id",), idempotency=Idempotent(ttl=timedelta(days=1)), ...)
    async def create_ticket(args: Ticket, idempotency_key: str) -> dict:
        return await helpdesk.call("create_ticket", {**args.model_dump(), "idempotency_key": idempotency_key})

    @wf.run
    async def body(ctx: Ctx, order: Order) -> str:
        customer = await ctx.observe(READS["get_customer"], {"customer_id": order.customer_id})
        ctx.maintain(create_ticket, Ticket(order_id=ctx.key, ...))

    ENDPOINT = Endpoint([wf], actions=[create_ticket], observables=[*READS.values()], ...)

Each call opens a client of its own, so nothing is held between calls. A stdio
server is started as a subprocess for each call.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import mcp
from mcp import types
from mcp.server.mcpserver import MCPServer

from mz_workflows.protocol.models import ObservableDecl
from mz_workflows.sdk import Observable, Retry, UsageError

__all__ = ["McpObservable", "McpServer", "McpToolError"]


class McpToolError(Exception):
    """The server answered a tool call with an error result (`isError`).

    MCP does not say whether a failed call changed anything. An observable body that lets
    this propagate is retried under its `retry=`. An action body decides for itself:
    raise OutcomeUnknownError for a call that may have taken effect, PermanentError
    for one that cannot have."""


class McpServer:
    """One MCP server, by Streamable HTTP URL, by `mcp.StdioServerParameters`, or, in tests,
    an in-process `MCPServer`. `name` prefixes the names of the observables `observables` declares,
    `mcp.<name>.<tool>`."""

    def __init__(self, name: str, server: str | mcp.StdioServerParameters | MCPServer) -> None:
        self.name = name
        self.server = server

    async def call(self, tool: str, arguments: dict[str, Any]) -> Any:
        """Calls `tool` and returns its structured content, or its text when it has none.
        Raises McpToolError when the server answers with an error result."""
        async with mcp.Client(self.server) as client:
            result = await client.call_tool(tool, arguments)
        text = "\n".join(c.text for c in result.content if isinstance(c, types.TextContent))
        if result.is_error:
            raise McpToolError(f"{self.name}.{tool}: {text}")
        return result.structured_content if result.structured_content is not None else text

    def observables(
        self, *, only: list[str] | None = None, version: str = "1", retry: Retry | None = None
    ) -> dict[str, McpObservable]:
        """Declares an `@observable` for each read-only tool of the server, by MCP tool name.
        Blocks while it lists them, so call it at import, not from a request.

        A tool is read-only when the server marks it `readOnlyHint`, or when it is
        named in `only`, which also limits the result to those names. Each takes one
        argument, the MCP arguments object, and returns what `call` returns. Its
        version is `version` plus a digest of the tool's input and output schemas, so
        recorded answers stop being reused when the server changes what a tool takes
        or gives. Pass every one to `Endpoint(observables=...)`."""

        async def listing() -> list[types.Tool]:
            async with mcp.Client(self.server) as client:
                return (await client.list_tools()).tools

        with ThreadPoolExecutor(1) as pool:  # The caller may be inside an event loop.
            served = {t.name: t for t in pool.submit(asyncio.run, listing()).result()}
        if only is not None:
            if missing := sorted(set(only) - set(served)):
                raise UsageError(f"MCP server {self.name} serves no tools named {missing}")
            chosen = [served[n] for n in only]
        else:
            chosen = [t for t in served.values() if t.annotations and t.annotations.read_only_hint]
        return {t.name: McpObservable(self, t, version=version, retry=retry or Retry()) for t in chosen}


class McpObservable(Observable[..., Any]):
    """An `@observable` that calls one read-only tool of an MCP server, as `McpServer.observables`
    declares it. `spec` is the tool as the server listed it."""

    def __init__(self, server: McpServer, spec: types.Tool, *, version: str, retry: Retry) -> None:
        async def call(arguments: dict[str, Any]) -> Any:
            return await server.call(spec.name, arguments)

        schemas = json.dumps([spec.input_schema, spec.output_schema], sort_keys=True)
        digest = hashlib.sha256(schemas.encode()).hexdigest()[:12]
        super().__init__(
            call,
            f"mcp.{server.name}.{spec.name}",
            version=f"{version}+{digest}",
            retry=retry,
            description=spec.description,
        )
        self.spec = spec

    def decl(self) -> ObservableDecl:
        schemas = {"args_schema": {"type": "array", "prefixItems": [self.spec.input_schema]}}
        return super().decl().model_copy(update={**schemas, "result_schema": self.spec.output_schema or {}})
