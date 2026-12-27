"""Check what the runtime makes of an artifact and of the rules that a worker sends."""

import json
import re
from typing import Any

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import ContractError
from mz_workflows_contracts.application_pb2 import RuleSettings
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_runtime.registration import registration
from mz_workflows_runtime.registry import load
from tests.conformance import fixture
from tests.contracts.vectors import fixture as contract

ARTIFACT = contract("vectors")["application"]
DEPLOYED = load(bytes.fromhex(ARTIFACT["bytes"]))


def test_registration():
    assert DEPLOYED.fingerprint == ARTIFACT["id"]
    rows: list[Any] = []
    for name, update in registration(DEPLOYED, "test", 30):
        assert (update.diff, update.time) == (1, 0)
        value: Any = update.value
        if name == "nonce":
            # Each installation draws its own.
            [nonce, prefix] = value
            assert re.fullmatch("[0-9a-f]{32}", nonce)
            value = ["$nonce", prefix]
        rows.append([name, update.key, value])
    # All rows arrive at one timestamp, so their order means nothing.
    assert sorted(map(json.dumps, rows)) == sorted(map(json.dumps, fixture("registration")))


@pytest.mark.parametrize("steps", fixture("policies").values(), ids=fixture("policies"))
def test_policies(steps):
    for step in steps:
        [method] = step.keys() - {"error", "gives"}
        fields = dict(step[method])
        rules = fields.pop("rules")
        if isinstance(rules, str):
            rules = contract("rules")["valid"][rules]
        settings = ParseDict(fields.pop("settings"), RuleSettings())
        compile_rules = getattr(DEPLOYED.compiler, method)
        try:
            result = compile_rules(ParseDict(rules, Rules()), settings, **fields)
        except ContractError as exc:
            assert step["error"] == {"contract": str(exc)}
        else:
            assert "error" not in step
            # Compiled terms are tuples on the runtime side and arrays in the fixture.
            value = None if result is None else {"compiled": result._asdict()}
            assert json.loads(json.dumps(value)) == step.get("gives")
