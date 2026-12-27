"""Check which declarations the Python SDK makes of a loop, a saga and an agent."""

import json
from typing import Any

from google.protobuf.json_format import MessageToDict
from pydantic import BaseModel

from mz_workflows import App, Continue, Ctx, Iteration, Saga
from mz_workflows.agents.testing import Scripted
from mz_workflows_contracts import decode_application
from mz_workflows_contracts.application_pb2 import Application
from tests.conformance import fixture

# The fields that hold a schema.
SCHEMAS = {"row", "args", "result", "target", "receipt"}


class Order(BaseModel):
    id: str


class Plan(BaseModel):
    note: str


def application() -> App:
    app = App("generated")
    orders = app.view("app.orders", "id", Order)
    model = app.model("model", Scripted([]))

    @app.action(key="self")
    async def charge(order: str) -> str:
        return order

    @charge.compensate
    async def refund(receipt: str) -> None:
        pass

    @app.allocation(key="self")
    def reserve(order: str):
        yield from ()

    @app.loop(uses=[orders], maintain=[reserve])
    async def climb(ctx: Ctx, i: int, total: int, order: str) -> Iteration[int]:
        return Continue(total)

    @app.saga(over=orders, actions=[charge, reserve])
    async def sell(saga: Saga, order: Order) -> str:
        return await saga.commit(charge, order.id)

    @app.tool(uses=[orders], maintain=[reserve])
    async def hold(ctx: Ctx, case: Order) -> str:
        """Hold the order."""
        return "Held."

    @app.tool(proposes=charge)
    def suggest(case: Order) -> str:
        """Suggest a charge."""
        return case.id

    app.agent(
        "buyer",
        over=orders,
        prompt=lambda order: order.id,
        model=model,
        output=Plan,
        instructions="Hold the order, then suggest a charge.",
        tools=[hold, suggest],
        maintain=[reserve],
    )
    return app


def concise(value: Any) -> Any:
    """Leave out every schema."""
    if isinstance(value, dict):
        return {key: concise(item) for key, item in value.items() if key not in SCHEMAS}
    return [concise(item) for item in value] if isinstance(value, list) else value


def selected(settings: str) -> dict[str, Any]:
    """The settings of a step without its schemas, with a name for each part of an agent."""
    body = json.loads(settings)["body"]
    if body is None:
        return {"body": None}
    model, instructions, tools, _, limits, permissions = body
    return {
        "body": {
            "model": model,
            "instructions": instructions,
            "tools": [tool["name"] for tool in tools],
            "limits": limits,
            "permissions": {
                tool: {grant: names for grant, names in allowed.items() if names}
                for tool, allowed in permissions.items()
            },
        }
    }


def check_declarations(built: Application) -> None:
    found = concise(MessageToDict(built, preserving_proto_field_name=True))
    for function in found["functions"]:
        if "settings" in function:
            function["settings"] = selected(function["settings"])
    assert found == fixture("generated")


def test_generated_declarations():
    check_declarations(decode_application(application().build_artifact()))
