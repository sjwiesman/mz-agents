"""Check logical policy output on both targets and feed it to the independent runtime validator."""

import pytest
from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import check_rules, encode_application
from mz_workflows_contracts.rules_pb2 import Rules
from tests.contracts.test_contracts import RULES
from tests.contracts.vectors import application


def normalize(host, engines, data):
    rules = ParseDict(data, Rules()).SerializeToString()
    request = host.RuleRequest(artifact=encode_application(application()), rules=rules)
    native, wasm = (engine.rules(request.SerializeToString()) for engine in engines)
    assert native == wasm
    return host.RuleResult.FromString(native)


@pytest.mark.parametrize("data", RULES["valid"].values(), ids=RULES["valid"])
def test_logical_rules(host, engines, data):
    result = normalize(host, engines, data)
    assert result.HasField("rules"), result.error
    rules = Rules.FromString(result.rules)
    check_rules(rules, application())
    assert rules == ParseDict(data, Rules())


@pytest.mark.parametrize("case", RULES["invalid"], ids=lambda case: case["error"])
def test_invalid_logical_rules(host, engines, case):
    result = normalize(host, engines, {"rules": [case["rule"]]})
    # A policy can multiply by zero or add two amounts that mention the same term.
    # These expressions must reach the runtime in normalized form.
    original = ParseDict(case["rule"], Rules().rules.add())
    terms = original.check.amount.terms
    if case["error"] == "each value once":
        original.check.amount.terms[0].times = 3
        del terms[1:]
    elif len(terms) == 1 and terms[0].HasField("left") and terms[0].times == 0:
        del terms[:]
    else:
        assert result.error, case
        return
    assert result.HasField("rules"), result.error
    rules = Rules.FromString(result.rules)
    check_rules(rules, application())
    assert rules == Rules(rules=[original])
