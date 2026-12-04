"""McpServer against an in-process MCP server: which tools become `@observable`s, their versions, and calls."""

import asyncio

import pytest

pytest.importorskip("mcp")

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel

from mz_workflows import UsageError
from mz_workflows.agents.mcp import McpObservable, McpServer, McpToolError


class Stock(BaseModel):
    sku: str
    on_hand: int


def inventory(count_type: type = int) -> MCPServer:
    """An inventory server. `count_type` is the type of `count`'s argument, so two servers can
    differ in one tool's schema. The module has no `from __future__ import annotations`, so the
    annotation is the type itself."""
    server = MCPServer("inventory", log_level="WARNING")

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    def get_stock(sku: str) -> Stock:
        """Units on hand."""
        if sku == "missing":
            raise ToolError("no such sku")
        return Stock(sku=sku, on_hand=3)

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    def count(sku: count_type) -> str:  # ty: ignore[invalid-type-form]
        return f"count {sku}"

    @server.tool()
    def reserve(sku: str) -> str:
        return f"reserved {sku}"

    return server


def test_observables_takes_read_only_tools_by_default() -> None:
    reads = McpServer("inventory", inventory()).observables()
    assert sorted(reads) == ["count", "get_stock"]
    assert reads["get_stock"].name == "mcp.inventory.get_stock"
    assert isinstance(reads["get_stock"], McpObservable)


def test_only_names_tools_and_rejects_unknown_ones() -> None:
    server = McpServer("inventory", inventory())
    assert list(server.observables(only=["reserve"])) == ["reserve"]
    with pytest.raises(UsageError, match="nope"):
        server.observables(only=["nope"])


def test_version_follows_the_schemas() -> None:
    before = McpServer("inventory", inventory(int)).observables(version="2")
    after = McpServer("inventory", inventory(str)).observables(version="2")
    assert before["get_stock"].version == after["get_stock"].version
    assert before["count"].version != after["count"].version
    assert before["count"].version.startswith("2+")


def test_decl_carries_the_mcp_schemas() -> None:
    decl = McpServer("inventory", inventory()).observables()["get_stock"].decl()
    items = decl.args_schema["prefixItems"]
    assert isinstance(items, list) and isinstance(items[0], dict)
    assert items[0]["required"] == ["sku"]
    assert decl.result_schema["required"] == ["sku", "on_hand"]


def test_calls_return_structured_content_and_raise_on_error_results() -> None:
    server = McpServer("inventory", inventory())
    get_stock = server.observables()["get_stock"]

    async def go() -> None:
        assert await get_stock({"sku": "a-1"}) == {"sku": "a-1", "on_hand": 3}
        assert await server.call("reserve", {"sku": "a-1"}) == {"result": "reserved a-1"}
        with pytest.raises(McpToolError, match="no such sku"):
            await get_stock({"sku": "missing"})

    asyncio.run(go())


def test_an_mcp_tool_is_an_entry_whose_arguments_can_be_bound() -> None:
    from mz_workflows.agents import Observe, Toolbox

    reads = McpServer("inventory", inventory()).observables()
    bare, bound = Observe(reads["get_stock"]), Observe(reads["get_stock"], bind={"sku": "blender"}, name="this_stock")
    specs = {s["name"]: s for s in Toolbox([bare, bound]).specs()}
    assert specs["get_stock"]["description"] == "Units on hand."
    assert specs["get_stock"]["input_schema"]["required"] == ["sku"]
    assert specs["this_stock"]["input_schema"]["properties"] == {}
    assert specs["this_stock"]["input_schema"]["required"] == []
    assert reads["get_stock"].spec.input_schema["required"] == ["sku"]  # The server's listing is left as it was.
    with pytest.raises(UsageError, match="not arguments of the MCP tool"):
        Observe(reads["get_stock"], bind={"warehouse": "DEN"})
