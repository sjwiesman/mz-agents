"""McpServer against an in-process MCP server: which tools become observations, their versions, and calls."""

import asyncio

import pytest

pytest.importorskip("mcp")

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel

from mz_agents.integrations.mcp import McpObservation, McpServer, McpToolError
from mz_agents.sdk import UsageError


class Stock(BaseModel):
    sku: str
    on_hand: int


def inventory(count_type: type = int) -> MCPServer:
    """An inventory server. `count_type` is the type of `count`'s argument, so two servers can
    differ in one tool's schema. The module has no `from __future__ import annotations`, so the
    annotation is the type itself."""
    server = MCPServer("inventory", log_level="WARNING")

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def get_stock(sku: str) -> Stock:
        """Units on hand."""
        if sku == "missing":
            raise ToolError("no such sku")
        return Stock(sku=sku, on_hand=3)

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def count(sku: count_type) -> str:  # type: ignore[valid-type]
        return f"count {sku}"

    @server.tool()
    def reserve(sku: str) -> str:
        return f"reserved {sku}"

    return server


def test_observations_take_read_only_tools_by_default() -> None:
    reads = McpServer("inventory", inventory()).observations()
    assert sorted(reads) == ["count", "get_stock"]
    assert reads["get_stock"].name == "mcp.inventory.get_stock"
    assert isinstance(reads["get_stock"], McpObservation)


def test_only_names_tools_and_rejects_unknown_ones() -> None:
    server = McpServer("inventory", inventory())
    assert list(server.observations(only=["reserve"])) == ["reserve"]
    with pytest.raises(UsageError, match="nope"):
        server.observations(only=["nope"])


def test_version_follows_the_schemas() -> None:
    before = McpServer("inventory", inventory(int)).observations(version="2")
    after = McpServer("inventory", inventory(str)).observations(version="2")
    assert before["get_stock"].version == after["get_stock"].version
    assert before["count"].version != after["count"].version
    assert before["count"].version.startswith("2+")


def test_decl_carries_the_mcp_schemas() -> None:
    decl = McpServer("inventory", inventory()).observations()["get_stock"].decl()
    assert decl.args_schema["prefixItems"][0]["required"] == ["sku"]
    assert decl.result_schema["required"] == ["sku", "on_hand"]


def test_calls_return_structured_content_and_raise_on_error_results() -> None:
    server = McpServer("inventory", inventory())
    get_stock = server.observations()["get_stock"]

    async def go() -> None:
        assert await get_stock({"sku": "a-1"}) == {"sku": "a-1", "on_hand": 3}
        assert await server.call("reserve", {"sku": "a-1"}) == {"result": "reserved a-1"}
        with pytest.raises(McpToolError, match="no such sku"):
            await get_stock({"sku": "missing"})

    asyncio.run(go())
