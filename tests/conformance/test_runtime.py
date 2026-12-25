"""Check what the runtime makes of an artifact and of the rules that a worker sends.

This needs the contracts and the runtime. It imports no SDK and no worker core.
"""

import json
import re
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import ContractError, dumps
from mz_workflows_contracts.application_pb2 import RuleSettings
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_contracts.schema_pb2 import Schema
from mz_workflows_runtime.codec import NONE, Update, some
from mz_workflows_runtime.deployment import load, registration
from mz_workflows_runtime.evidence import canonical
from mz_workflows_runtime.rules import ACCOUNT, FACT, POST, Compiled, Term
from tests.conformance.runtime_rows import Rows
from tests.contracts.vectors import fixture as contract

HERE = Path(__file__).parent
ARTIFACT = contract("vectors")["application"]
DEPLOYED = load(bytes.fromhex(ARTIFACT["bytes"]))
ROWS = Rows(DEPLOYED.specification)


def fixture(name: str) -> Any:
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))


POLICIES = fixture("policies")


def test_registration():
    assert DEPLOYED.fingerprint == ARTIFACT["id"]
    found = []
    for name, update in registration(DEPLOYED):
        fact = ROWS.installed(name, update)
        if "deployment" in fact:
            # Each installation draws its own.
            assert re.fullmatch("[0-9a-f]{32}", fact["deployment"]["nonce"])
            fact["deployment"]["nonce"] = "$nonce"
        found.append({"time": update.time, "diff": update.diff, "fact": fact})
    expected = fixture("registration")
    stamp = {"time": expected["time"], "diff": expected["diff"]}
    assert Counter(map(dumps, found)) == Counter(dumps({**stamp, "fact": fact}) for fact in expected["facts"])


def unordered(policy: Any) -> Any:
    """Sort the parts of a policy whose order means nothing. The conditions keep theirs."""
    if policy is None:
        return None

    def amounts(items: list[Any]) -> list[Any]:
        return [{**item, "amount": sorted(item["amount"], key=dumps)} for item in items]

    return {
        **policy,
        "conditions": amounts(policy["conditions"]),
        "sizes": sorted(amounts(policy["sizes"]), key=dumps),
        "postings": sorted(amounts(policy["postings"]), key=dumps),
    }


def compiled(kind: str, request: dict[str, Any]) -> Compiled | None:
    named = request["rules"]
    rules = ParseDict(contract("rules")["valid"][named] if isinstance(named, str) else named, Rules())
    settings = ParseDict(request["settings"], RuleSettings())
    options = {key: value for key, value in request.items() if key not in ("rules", "settings")}
    match kind:
        case "call":
            return DEPLOYED.compiler.call(rules, settings, **options)
        case "decision":
            return DEPLOYED.compiler.decision(rules, settings, **options)
        case "allocation":
            return DEPLOYED.compiler.allocation(rules, settings, **options)
    raise ValueError(f"unknown request: {kind}")


@pytest.mark.parametrize("steps", POLICIES.values(), ids=POLICIES)
def test_policies(steps):
    for number, step in enumerate(steps, 1):
        [(kind, request)] = [(key, value) for key, value in step.items() if key not in ("gives", "error")]
        assert ("gives" in step) != ("error" in step), f"step {number} needs one of gives and error"
        if "error" in step:
            with pytest.raises(ContractError) as caught:
                compiled(kind, request)
            assert {"contract": str(caught.value)} == step["error"], f"step {number}: {kind}"
            continue
        found = unordered(ROWS.policy(compiled(kind, request)))
        # Compare text, because 1, 1.0 and true are equal in Python.
        assert dumps(found) == dumps(unordered(step["gives"])), f"step {number}: {kind}"


VALUES = [
    pytest.param(case["schema"], text, text in case["valid"], id=f"{name}: {text}")
    for name, case in contract("values").items()
    for text in (*case["valid"], *case["invalid"])
]
JSON = {"root": {"scalar": "JSON"}}


@pytest.mark.parametrize(
    ("schema", "text", "valid"),
    [
        *VALUES,
        # U+FF61 is below U+1F69A by code point and by UTF-8 bytes, but above it by UTF-16 units.
        pytest.param(JSON, '{"｡":1,"🚚":2}', True, id="keys by code point"),
        pytest.param(JSON, '{"🚚":2,"｡":1}', False, id="keys by UTF-16 unit"),
    ],
)
def test_the_runtime_accepts_only_canonical_text(schema, text, valid):
    of = ParseDict(schema, Schema())
    if valid:
        assert dumps(canonical(of, text, "value")) == text
        return
    with pytest.raises(ProtocolError, match="invalid value"):
        canonical(of, text, "value")


TAKE = Term(ACCOUNT, 0, "gpus/a", 1)


@pytest.mark.parametrize(
    "row",
    [
        Term(5, 0, "gpus/a", 1),
        Term(ACCOUNT, 0, "other/a", 1),
        Term(ACCOUNT, 0, "gpus/", 1),
        Term(ACCOUNT, 0, "release:bought/a", 1),
        Term(ACCOUNT, 0, "gpus/a", 1, "size"),
        Term(ACCOUNT, 0, "gpus/a", 1, "done"),
        Term(ACCOUNT, 0, "gpus/a", 1, "", "bought/a"),
        Term(FACT, 0, "app.orders.units/a", 1),
        Term(FACT, 0, "@bought/a", 1),
        Term(FACT, 0, "", 1, lasts=5),
        Term(POST, 0, "gpus/a", 1),
        Term(POST, 1, "gpus/a", 1, "grant"),
    ],
)
def test_a_row_outside_the_format_is_an_error(row):
    assert ROWS.policy(Compiled(0, NONE, (TAKE,)))
    with pytest.raises(ValueError, match="no place"):
        ROWS.policy(Compiled(0, NONE, (row,)))


def test_a_reserve_delay_is_an_option():
    found = [ROWS.policy(Compiled(0, delay, (TAKE,))) for delay in (NONE, some(0), some(5))]
    assert [policy and policy["reserve_ms"] for policy in found] == [None, 0, 5]
    for delay in (-1, some(-1), some("5")):
        with pytest.raises(ValueError):
            ROWS.policy(Compiled(0, delay, (TAKE,)))  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize(
    ("name", "update"),
    [
        ("other", Update("a")),
        ("bindings", Update("app.orders", ("admit", "@sell"))),
        ("actions", Update("charge", 2)),
        ("observables", Update("model", some("5"))),
        ("observables", Update("model", some(0))),
        ("constants", Update("", 2)),
        ("pools", Update("app.orders", ("limit", "credit/", "app.accounts.limit_cents/"))),
    ],
)
def test_an_input_outside_the_format_is_an_error(name, update):
    with pytest.raises(ValueError, match="no place"):
        ROWS.installed(name, update)
