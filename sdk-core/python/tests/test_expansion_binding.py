"""Expand the shipping example with a loop, a saga and an agent through the native extension.

Set MZ_TEST_EXPANDED_PATH to keep the artifact, so that it can be compared with that of another language.
"""

import os
import runpy
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from mz_sdk_python import _native
from mz_sdk_python.declarations import build
from mz_workflows_host import expansion_pb2, host_pb2  # ty: ignore[import-not-found]

from mz_workflows_contracts import application_id, schema_pb2
from mz_workflows_contracts.application import decode_application

SHIPPING = runpy.run_path(str(Path(__file__).resolve().parents[1] / "example" / "shipping.py"))

TEXT = schema_pb2.Schema(root=schema_pb2.Type(text=schema_pb2.Text()))
INTEGER = schema_pb2.Schema(root=schema_pb2.Type(integer=schema_pb2.Integer()))


def described() -> Any:
    application = decode_application(build(SHIPPING["APPLICATION"]).data)
    # A saga needs an action that it can reverse, and the example declares no compensation.
    (book,) = application.actions
    book.provider.compensate = True
    return expansion_pb2.Expansion(
        application=application,
        models=[expansion_pb2.Model(name="model", version="scripted")],
        loops=[expansion_pb2.Loop(name="climb", state=INTEGER, inputs=TEXT)],
        sagas=[expansion_pb2.Saga(name="sell", over="app.orders", value=TEXT, actions=["book"])],
        agents=[
            expansion_pb2.Agent(
                name="buyer",
                over="app.orders",
                model="model",
                instructions="Suggest a booking.",
                output=TEXT,
                output_json_schema='{"type":"string"}',
                tools=[
                    expansion_pb2.Tool(
                        name="suggest",
                        description="Suggest a booking.",
                        parameters_json_schema='{"type":"object","properties":{},"additionalProperties":false}',
                        proposes="book",
                    )
                ],
            )
        ],
    )


def expand(request: Any) -> Any:
    return host_pb2.BuildResult.FromString(_native.expand(request.SerializeToString(deterministic=True)))


def test_expansion():
    result = expand(described())
    assert not result.error, result.error
    assert result.artifact
    assert result.fingerprint == application_id(result.artifact)
    assert [function.name for function in decode_application(result.artifact).functions] == [
        "buyer",
        "buyer$turn",
        "buyer$turn$range",
        "climb",
        "climb$range",
        "quote",
        "sell",
        "ship",
    ]
    if path := os.environ.get("MZ_TEST_EXPANDED_PATH"):
        Path(path).write_bytes(result.artifact)


def duplicate_loop(request: Any) -> None:
    request.loops.append(request.loops[0])


def invalid_json_schema(request: Any) -> None:
    request.agents[0].output_json_schema = "{"


def missing_saga_action(request: Any) -> None:
    request.sagas[0].actions[:] = ["missing"]


def unknown_call(request: Any) -> None:
    (ship,) = (function for function in request.application.functions if function.name == "ship")
    ship.calls.append("missing")


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (duplicate_loop, "duplicate functions: climb"),
        (invalid_json_schema, "agent buyer: output schema: "),
        (missing_saga_action, "action missing$compensate: an inverse needs an action that can be reversed"),
        (unknown_call, "function ship: unknown calls: missing"),
    ],
)
def test_mistakes(change: Callable[[Any], None], message: str):
    request = described()
    change(request)
    result = expand(request)
    assert message in result.error
    assert not result.artifact
    assert not result.fingerprint
