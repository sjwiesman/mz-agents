"""The JSON values and keys that the Rust core checks for Python.

The fixtures of the contracts say what every implementation accepts.
"""

import json
from pathlib import Path
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict
from mz_sdk_python import ActionContext, Worker
from mz_sdk_python.declarations import Action
from mz_sdk_python.values import canonicalize, identify, validate
from mz_workflows_host import host_pb2 as pb
from pydantic import BaseModel
from test_actions import IDLE, drive

from mz_workflows_contracts import ContractError, dumps, schema_pb2

FIXTURES = Path(__file__).parents[3] / "tests" / "contracts"
VALUES = json.loads((FIXTURES / "values.json").read_text(encoding="utf-8"))
IDENTITIES = json.loads((FIXTURES / "identities.json").read_text(encoding="utf-8"))
TEXT = schema_pb2.Schema(root=schema_pb2.Type(text=schema_pb2.Text())).SerializeToString()
SELF = schema_pb2.Identity().SerializeToString()


def schema(data: Any) -> bytes:
    return ParseDict(data, schema_pb2.Schema()).SerializeToString(deterministic=True)


def key(case: Any, target: str) -> str:
    identity = schema_pb2.Identity(fields=case["fields"]).SerializeToString()
    return identify(schema(IDENTITIES["schemas"][case["schema"]]), identity, target)


@pytest.mark.parametrize(
    ("text", "canonical"),
    [
        ('{"b": 1e0, "a": -0}', '{"a":0,"b":1.0}'),
        ('"\\u00e9"', '"é"'),
        (" [1, null] ", "[1,null]"),
        ('""', '""'),
    ],
)
def test_a_value_has_one_text(text, canonical):
    assert canonicalize(text) == canonical
    assert canonicalize(canonical) == canonical


@pytest.mark.parametrize("value", [1e-05, 0.0001, 1e16, 1e15, -0.0, 5e-324, 1.7976931348623157e308, "\x7f\u2028😀"])
def test_the_core_spells_a_value_like_python(value):
    assert canonicalize(dumps(value)) == dumps(value)


@pytest.mark.parametrize(
    "text",
    ["", "nope", '{"a":1,"a":2}', "9223372036854775808", "NaN", "[" * 101 + "]" * 101, '"\ud800"'],
    ids=["empty", "word", "repeated key", "65 bits", "NaN", "too deep", "surrogate"],
)
def test_text_without_a_value_is_an_error(text):
    with pytest.raises(ContractError):
        canonicalize(text)


@pytest.mark.parametrize("case", VALUES.values(), ids=VALUES)
def test_validation_follows_the_contract(case):
    of = schema(case["schema"])
    for text in case["valid"]:
        assert validate(of, text) == text
    for text in case["invalid"]:
        with pytest.raises(ContractError):
            validate(of, text)
            pytest.fail(f"accepted {text}")


def test_an_error_names_the_part_that_does_not_fit():
    of = schema({"root": {"list": {"item": {"integer": {}}}}})
    with pytest.raises(ContractError, match=r"^value\[1\]: not a valid integer$"):
        validate(of, '[1,"2"]')


@pytest.mark.parametrize("of", [b"", b"\xff"])
def test_a_broken_schema_is_an_error(of):
    with pytest.raises(ContractError):
        validate(of, "1")


def test_keys_follow_the_contract():
    for case in IDENTITIES["valid"]:
        assert key(case, case["target"]) == case["key"]
    for case in IDENTITIES["empty"]:
        with pytest.raises(ContractError, match="empty"):
            key(case, case["target"])
    # An identity that does not fit its schema is refused before the target is read.
    for case in IDENTITIES["invalid"]:
        with pytest.raises(ContractError, match="identity"):
            key(case, "null")
            pytest.fail(f"accepted {case}")


def test_a_key_needs_canonical_text_that_fits():
    assert identify(TEXT, SELF, '"a/b~c"') == "a/b~c"
    with pytest.raises(ContractError, match="canonical"):
        identify(TEXT, SELF, ' "a"')
    with pytest.raises(ContractError, match="not a valid text"):
        identify(TEXT, SELF, "1")


class Seat(BaseModel):
    """Fields are deliberately out of order so the core must sort them before checking the key."""

    row: str
    number: int
    kind: str


def test_a_compensator_gets_the_key_of_the_action():
    book = Action("book", Seat, str, key=("row", "number"), compensate=True)
    seen: list[ActionContext] = []

    def cancel(ctx: ActionContext, receipt: str) -> None:
        assert receipt == "r1"
        seen.append(ctx)

    worker = Worker()
    worker.action(book, apply=lambda ctx, seat: "r1", compensate=cancel)
    target = dumps({"kind": "aisle", "number": 7, "row": "a/b~c"})
    job = pb.RunProvider(
        token=3,
        name="book$compensate",
        kind=pb.RunProvider.APPLY,
        operation="undo-1",
        owner="trip",
        key="op-1",
        target=dumps({"operation": "op-1", "receipt": '"r1"', "target": target}),
        timeout_ms=1000,
    )
    (ended,) = drive(worker, pb.Output(provider=job), IDLE)
    assert ended.provider_result.returned == "null"
    assert seen == [ActionContext("undo-1", "trip", "a~1b~0c/7")]
