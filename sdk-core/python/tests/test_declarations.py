"""Build declarations with the native core.

cargo has to build the extension first. The README of the host has the commands.
"""

import runpy
import subprocess
from dataclasses import FrozenInstanceError, replace
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import pytest
from google.protobuf.json_format import ParseDict
from mz_sdk_python.declarations import Action, Application, Compute, Pool, View, Workflow, build
from pydantic import BaseModel, Field

from mz_workflows_contracts import (
    ContractError,
    application_id,
    application_pb2 as pb,
    encode_application,
    schema_pb2,
)
from mz_workflows_contracts.application import decode_application

HERE = Path(__file__).resolve().parents[1]
SHIPPING = runpy.run_path(str(HERE / "example" / "shipping.py"))

TEXT, INTEGER = {"text": {}}, {"integer": {}}


def test_repeating_a_grant_does_not_change_the_artifact():
    quote = SHIPPING["QUOTE"]
    repeated = replace(quote, reads=quote.reads * 2)
    assert build(Application("test", (quote,))) == build(Application("test", (repeated,)))


def record(**fields: Any) -> dict[str, Any]:
    return {"record": {"fields": [{"name": name, "type": of} for name, of in fields.items()]}}


ORDER = record(boxes=INTEGER, id=TEXT, zone=TEXT)
# What Shipping.java exports. Its schemas have no named definitions.
EXPECTED = {
    "version": 1,
    "build": "shipping-1",
    "views": [
        {"name": "app.orders", "key_column": "id", "row": {"root": ORDER}},
        {"name": "app.rates", "key_column": "zone", "row": {"root": record(price=INTEGER)}},
    ],
    "functions": [
        {
            "name": "quote",
            "compute": {"args": {"root": {"tuple": {"items": [ORDER]}}}},
            "result": {"root": INTEGER},
            "views": ["app.rates"],
        },
        {
            "name": "ship",
            "workflow": {"over": "app.orders"},
            "result": {"root": TEXT},
            "calls": ["quote"],
            "commit": ["book"],
        },
    ],
    "actions": [
        {
            "name": "book",
            "target": {"root": ORDER},
            "identity": {"fields": ["id"]},
            "provider": {
                "receipt": {"root": TEXT},
                "timeout_ms": 5000,
                "lookup_ms": 30000,
                "rules": {"reserve_after_ms": 0},
            },
        }
    ],
    "pools": [{"name": "trucks", "fixed": 5}],
}


class Row(BaseModel):
    id: str


class Opaque:
    """Pydantic has no JSON for this."""


ROWS = View("app.rows", Row, "id")
POOL = Pool("trucks", 5)
SEND = Action("send", Row, str, key="id")


def compiled(*parts: Any) -> pb.Application:
    return decode_application(build(Application("test-1", parts)).data)


def result(of: type) -> schema_pb2.Schema:
    return compiled(Compute("f", str, of)).functions[0].result


def test_shipping_matches_java():
    artifact = build(SHIPPING["APPLICATION"])
    expected = encode_application(ParseDict(EXPECTED, pb.Application()))
    assert decode_application(artifact.data) == decode_application(expected)
    assert artifact.data == expected
    assert artifact.fingerprint == application_id(expected)


def test_export_writes_the_artifact(tmp_path: Path):
    path = tmp_path / "shipping.pb"
    done = subprocess.run(["bash", HERE / "export.sh", path], check=True, capture_output=True, text=True)
    artifact = build(SHIPPING["APPLICATION"])
    assert path.read_bytes() == artifact.data
    assert done.stdout.strip() == artifact.fingerprint


def test_the_order_of_declarations_does_not_matter():
    first = Compute("a", str, str, reads=(ROWS,))
    second = Compute("b", str, str, reads=(ROWS,))
    assert build(Application("test-1", (first, second))) == build(Application("test-1", (second, first)))


def test_declarations_are_immutable():
    with pytest.raises(FrozenInstanceError):
        POOL.limit = 6  # ty: ignore[invalid-assignment]


def test_types():
    class Values(BaseModel):
        amount: Decimal
        at: datetime
        flag: bool
        kind: Literal["paid", "open"]
        note: str | None
        ratio: float
        size: int = Field(gt=0, le=9)
        tags: list[str]

    fields = {field.name: field.type for field in result(Values).root.record.fields}
    assert list(fields) == sorted(fields)
    kinds = {name: of.WhichOneof("kind") for name, of in fields.items()}
    assert [name for name, kind in kinds.items() if kind == "scalar"] == ["amount", "at", "flag", "ratio"]
    assert list(fields["kind"].literal.values) == ['"open"', '"paid"']
    assert (fields["size"].integer.minimum, fields["size"].integer.maximum) == (1, 9)
    assert (kinds["note"], kinds["tags"]) == ("union", "list")


def test_settings_follow_the_pools_and_the_lookup():
    provider = compiled(Workflow("w", ROWS, str, commits=(SEND,))).actions[0].provider
    assert (provider.timeout_ms, provider.lookup_ms, provider.HasField("rules")) == (10_000, 0, False)
    limited = compiled(Workflow("w", ROWS, str, commits=(replace(SEND, limited_by=(POOL,)),)))
    assert limited.actions[0].provider.rules.HasField("reserve_after_ms")
    assert [pool.name for pool in limited.pools] == ["trucks"]


@pytest.mark.parametrize(
    ("part", "message"),
    [
        (Compute("f", str, Opaque), "compute f: output"),
        (replace(SEND, timeout=timedelta(microseconds=1500)), "action send: timeout"),
        (replace(SEND, lookup_every=timedelta(0)), "action send: lookup_every"),
    ],
    ids=["type without a portable form", "fraction of a millisecond", "lookup without a wait"],
)
def test_python_rejects_what_the_contract_cannot_say(part: Any, message: str):
    with pytest.raises(ContractError, match=message):
        build(Application("test-1", (part,)))


@pytest.mark.parametrize(
    ("parts", "message"),
    [
        ((Compute("a/b", str, str),), "function a/b: invalid name"),
        ((View("rows", Row, "id"),), "view rows: use schema.relation"),
        ((Compute("f", str, str), Compute("f", str, str)), "duplicate functions: f"),
        ((replace(SEND, key="missing"),), "action send: an identity needs text or an integer: missing"),
        ((Pool("trucks", -1),), "pool trucks: expected a whole number from 0"),
        (
            (Workflow("w", ROWS, str, calls=(Compute("f", str, str, commits=(SEND,)),)),),
            "function w: list the actions of f",
        ),
    ],
    ids=["name", "relation", "two definitions with one name", "key", "limit", "action of a call"],
)
def test_the_core_rejects_an_invalid_application(parts: tuple[Any, ...], message: str):
    with pytest.raises(ContractError, match=message):
        build(Application("test-1", parts))


def test_the_core_requires_a_build_id():
    with pytest.raises(ContractError, match="a build is required"):
        build(Application("", (Compute("f", str, str),)))
