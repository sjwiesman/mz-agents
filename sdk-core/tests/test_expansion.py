"""Describe loops, sagas and agents to the core, and compare what it writes with the Python SDK.

The async SDK and a hand-written description both use the Rust expander. The comparisons check that
the SDK translates its declarations correctly. generated.json separately pins the names and grants.

    bash scripts/check_sdk_core.sh
"""

import json
from collections.abc import Callable
from importlib import import_module
from typing import Any

import pytest
from pydantic import BaseModel, TypeAdapter

from mz_workflows import App, Continue, Ctx, Iteration, Saga
from mz_workflows.agents import Limits
from mz_workflows.agents.testing import Scripted
from mz_workflows.sdk.schemas import wire
from mz_workflows_contracts import application_id, application_pb2 as pb, decode_application
from tests.conformance.replay import fixture, result
from tests.conformance.test_registration import Order, Plan, application, concise, selected

NO_ARGUMENTS = '{"type": "object", "properties": {}, "additionalProperties": false}'


@pytest.fixture(scope="module")
def expansion(host):
    return import_module("mz_workflows_host.expansion_pb2")


@pytest.fixture(scope="module")
def core(host, engines) -> Callable[[str, bytes], Any]:
    def call(name: str, data: bytes) -> Any:
        native, wasm = (getattr(engine, name)(data) for engine in engines)
        assert native == wasm
        return host.BuildResult.FromString(native)

    return call


def written(app: App, *names: str, models: tuple[str, ...] = ("model",)) -> pb.Application:
    """The declarations that a host describes itself, with only these functions."""
    found = pb.Application()
    found.CopyFrom(app.specification)
    kept = {
        "functions": [fn for fn in found.functions if fn.name in names],
        "actions": [action for action in found.actions if not action.HasField("inverse")],
        "observables": [observable for observable in found.observables if observable.name not in models],
    }
    for field, items in kept.items():
        found.ClearField(field)
        getattr(found, field).extend(items)
    return found


def schema(of: Any):
    return wire(TypeAdapter(of))


def same(core, app: App, request) -> pb.Application:
    """Expand the request, and check that it gives the artifact of the app."""
    reference = core("build", app.build_artifact())
    assert not reference.error, reference.error
    found = core("expand", request.SerializeToString())
    assert not found.error, found.error
    built = decode_application(found.artifact)
    assert built == decode_application(reference.artifact)
    assert found == reference
    assert found.fingerprint == application_id(found.artifact)
    return built


def described(expansion) -> Any:
    """The application of tests/conformance/test_registration.py."""
    grants = expansion.Grants(views=["app.orders"], maintain=["reserve"])
    return expansion.Expansion(
        application=written(application()),
        models=[expansion.Model(name="model", version="scripted")],
        loops=[expansion.Loop(name="climb", state=schema(int), inputs=schema(str), grants=grants)],
        sagas=[expansion.Saga(name="sell", over="app.orders", value=schema(str), actions=["charge", "reserve"])],
        agents=[
            expansion.Agent(
                name="buyer",
                over="app.orders",
                model="model",
                instructions="Hold the order, then suggest a charge.",
                output=schema(Plan),
                output_json_schema=json.dumps(Plan.model_json_schema()),
                tools=[
                    expansion.Tool(
                        name="hold", description="Hold the order.", parameters_json_schema=NO_ARGUMENTS, grants=grants
                    ),
                    expansion.Tool(
                        name="suggest",
                        description="Suggest a charge.",
                        parameters_json_schema=NO_ARGUMENTS,
                        proposes="charge",
                    ),
                ],
                maintain=["reserve"],
            )
        ],
    )


def test_the_conformance_application(expansion, core):
    built = same(core, application(), described(expansion))
    found = concise(result(built))
    for function in found["functions"]:
        if "settings" in function:
            function["settings"] = selected(function["settings"])
    assert found == fixture("generated")


class Line(BaseModel):
    sku: str
    units: int


class Blocked(BaseModel):
    """It has the name of a type of the SDK."""

    lines: list[Line]


def nested() -> App:
    """An agent with a case, whose tool runs a loop, and a workflow that calls the agent."""
    app = App("nested")
    orders = app.view("app.orders", "id", Order)
    model = app.model("model", Scripted([]))

    @app.action(key="sku")
    async def buy(line: Line) -> Line:
        return line

    @buy.compensate
    async def cancel(receipt: Line) -> None:
        pass

    @app.loop(uses=[orders], commit=[buy])
    async def fill(ctx: Ctx, i: int, state: Line, inputs: list[str]) -> Iteration[Line]:
        return Continue(state)

    @app.tool(uses=[fill], commit=[buy])
    async def restock(ctx: Ctx, case: Order, units: int) -> str:
        """Buy units."""
        return "Bought."

    advisor = app.agent(
        "advisor",
        case=Order,
        model=model,
        output=Blocked,
        instructions="Restock « once ».",
        tools=[restock],
        limits=Limits(turns=3, proposals=0),
    )

    @app.workflow(over=orders, uses=[advisor, fill], commit=[buy])
    async def supply(ctx: Ctx, order: Order) -> str:
        return order.id

    @app.saga(over=orders, actions=[buy])
    async def sell(saga: Saga, order: Order) -> Blocked:
        return Blocked(lines=[])

    @app.saga(over=orders, actions=[buy])
    async def resell(saga: Saga, order: Order) -> None:
        pass

    return app


def test_nested_descriptions(expansion, core):
    app = nested()
    base = written(app, "supply")
    # A host knows only the name of the loop.
    base.functions[0].calls[:] = ["fill", "advisor"]
    parameters = {
        "type": "object",
        "required": ["units"],
        "properties": {"units": {"type": "integer", "title": "Units"}},
        "additionalProperties": False,
    }
    tool = expansion.Tool(
        name="restock",
        description="Buy units.",
        parameters_json_schema=json.dumps(parameters),
        grants=expansion.Grants(calls=["fill"], commit=["buy"]),
    )
    request = expansion.Expansion(
        application=base,
        models=[expansion.Model(name="model", version="scripted")],
        loops=[
            expansion.Loop(
                name="fill",
                state=schema(Line),
                inputs=schema(list[str]),
                grants=expansion.Grants(views=["app.orders"], commit=["buy"]),
            )
        ],
        sagas=[
            expansion.Saga(name="sell", over="app.orders", value=schema(Blocked), actions=["buy"]),
            expansion.Saga(name="resell", over="app.orders", value=schema(type(None)), actions=["buy"]),
        ],
        agents=[
            expansion.Agent(
                name="advisor",
                case=schema(Order),
                model="model",
                instructions="Restock « once ».",
                output=schema(Blocked),
                output_json_schema=json.dumps(Blocked.model_json_schema()),
                tools=[tool],
                limits=expansion.Limits(turns=3, proposals=0),
            )
        ],
    )
    same(core, app, request)


def test_nested_loop_settings_are_independent_of_host_type_names():
    class Purchase(BaseModel):
        sku: str
        units: int

    def build(item):
        app = App("basket")

        @app.loop()
        async def add(ctx: Ctx, i: int, state: list[item], inputs: item) -> Iteration[list[item]]:
            return Continue([*state, inputs])

        return app.build_artifact()

    assert build(Line) == build(Purchase)


def test_an_application_without_descriptions(expansion, core):
    app = application().specification
    assert core("expand", expansion.Expansion(application=app).SerializeToString()) == core(
        "build", app.SerializeToString(deterministic=True)
    )


def test_mistakes(expansion, core):
    request = described(expansion)
    request.loops.add().CopyFrom(request.loops[0])
    assert core("expand", request.SerializeToString()).error == "duplicate functions: climb"
    assert core("expand", b"\xff").error == "the request is not an expansion"
